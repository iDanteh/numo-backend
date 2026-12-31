'use strict';

/**
 * visor/controllers/periodoFiscal.controller.js
 * ─────────────────────────────────────────────────────────────────────────────
 * CRUD de períodos fiscales.
 *
 * Arquitectura mixta:
 *   • PeriodoFiscal → PostgreSQL (via periodo-fiscal.repository)
 *   • Estadísticas (comparaciones, discrepancias, CFDIs) → MongoDB aggregation
 *
 * El join entre ambas fuentes se realiza en la capa de aplicación
 * usando el par (ejercicio, periodo) como clave común.
 */

const { validationResult } = require('express-validator');
const periodoRepo          = require('../repositories/periodo-fiscal.repository');
const cierreMesRepo        = require('../repositories/cierre-mes-historico.repository');
const Comparison           = require('../models/Comparison');
const Discrepancy          = require('../models/Discrepancy');
const CFDI                 = require('../models/CFDI');
const { asyncHandler }     = require('../../shared/middleware/error-handler');
const { buildCierreMesWorkbook } = require('./report.controller');
const cacheCompartido      = require('../../shared/utils/cache-compartido');

const ESTADISTICAS_TTL_MS = 10 * 60_000;

/** Estadísticas por periodo (comparaciones, discrepancias, CFDIs) desde MongoDB. */
async function calcularEstadisticas() {
  const [compStats, discStats, cfdiStats] = await Promise.all([
    Comparison.aggregate([
      // `$gt: 0` (y no recorrer todo): se resuelve solo con el índice
      // ejercicio+periodo+status, sin leer los millones de documentos.
      { $match: { ejercicio: { $gt: 0 } } },
      {
        $group: {
          _id: { ejercicio: '$ejercicio', periodo: '$periodo' },
          total:       { $sum: 1 },
          match:       { $sum: { $cond: [{ $eq: ['$status', 'match'] },       1, 0] } },
          discrepancy: { $sum: { $cond: [{ $eq: ['$status', 'discrepancy'] }, 1, 0] } },
          not_in_sat:  { $sum: { $cond: [{ $eq: ['$status', 'not_in_sat'] },  1, 0] } },
          cancelled:   { $sum: { $cond: [{ $eq: ['$status', 'cancelled'] },   1, 0] } },
          error:       { $sum: { $cond: [{ $eq: ['$status', 'error'] },       1, 0] } },
        },
      },
    ]),
    Discrepancy.aggregate([
      { $match: { status: { $in: ['open', 'in_review', 'escalated'] } } },
      {
        $group: {
          _id: { ejercicio: '$ejercicio', periodo: '$periodo' },
          openDiscrepancies: { $sum: 1 },
        },
      },
    ]),
    CFDI.aggregate([
      { $match: { isActive: true, ejercicio: { $gt: 0 }, periodo: { $gt: 0 } } },
      {
        $group: {
          _id:   { ejercicio: '$ejercicio', periodo: '$periodo', source: '$source' },
          count: { $sum: 1 },
        },
      },
    ]),
  ]);
  return { compStats, discStats, cfdiStats };
}

/**
 * GET /api/periodos-fiscales
 * Lista todos los períodos enriquecidos con estadísticas de MongoDB.
 */
const list = asyncHandler(async (_req, res) => {
  const periodos = await periodoRepo.findAll();
  if (!periodos.length) return res.json({ data: [] });

  // Los periodos (y si están cerrados) siempre se leen al momento; solo se guardan
  // 10 min las estadísticas, que recorren las colecciones completas.
  const { compStats, discStats, cfdiStats } =
    await cacheCompartido.obtener('dashboard', 'periodos-fiscales', ESTADISTICAS_TTL_MS, calcularEstadisticas);

  // Indexar para acceso O(1)
  const compMap = Object.fromEntries(
    compStats.map((s) => [`${s._id.ejercicio}-${s._id.periodo ?? 'null'}`, s]),
  );
  const discMap = Object.fromEntries(
    discStats.map((s) => [`${s._id.ejercicio}-${s._id.periodo ?? 'null'}`, s]),
  );

  const cfdiMap = {};
  for (const s of cfdiStats) {
    const key = `${s._id.ejercicio}-${s._id.periodo}`;
    if (!cfdiMap[key]) cfdiMap[key] = { erp: 0, sat: 0, total: 0 };
    cfdiMap[key].total += s.count;
    if (s._id.source === 'ERP')               cfdiMap[key].erp += s.count;
    if (['SAT', 'MANUAL'].includes(s._id.source)) cfdiMap[key].sat += s.count;
  }

  // Merge: PG + MongoDB en la capa de aplicación
  const data = periodos.map((p) => {
    const pPlain = p.toJSON();
    const key    = `${p.ejercicio}-${p.periodo ?? 'null'}`;
    const cfdiKey = `${p.ejercicio}-${p.periodo}`;
    const cs = compMap[key] ?? {};
    const ds = discMap[key] ?? {};
    const cf = p.periodo != null ? (cfdiMap[cfdiKey] ?? {}) : {};

    return {
      ...pPlain,
      cfdis: {
        erp:   cf.erp   ?? 0,
        sat:   cf.sat   ?? 0,
        total: cf.total ?? 0,
      },
      stats: {
        total:             cs.total       ?? 0,
        match:             cs.match       ?? 0,
        discrepancy:       cs.discrepancy ?? 0,
        not_in_sat:        cs.not_in_sat  ?? 0,
        cancelled:         cs.cancelled   ?? 0,
        error:             cs.error       ?? 0,
        openDiscrepancies: ds.openDiscrepancies ?? 0,
      },
    };
  });

  res.json({ data });
});

/**
 * GET /api/periodos-fiscales/simple
 * Solo ejercicio/periodo/label, sin las 3 agregaciones de MongoDB de `list()`
 * (comparaciones, discrepancias, CFDIs sobre la colección completa). Para
 * selectores de ejercicio/periodo que no muestran esas estadísticas (pólizas,
 * visor CFDIs, descarga manual, modal de selección de periodo) — `list()`
 * puede tardar segundos en bases grandes y esos consumidores solo usan 3
 * campos triviales.
 */
const listSimple = asyncHandler(async (_req, res) => {
  const periodos = await periodoRepo.findAll();
  res.json({ data: periodos.map((p) => p.toJSON()) });
});

/**
 * POST /api/periodos-fiscales
 */
const create = asyncHandler(async (req, res) => {
  const errors = validationResult(req);
  if (!errors.isEmpty()) return res.status(400).json({ errors: errors.array() });

  const { ejercicio, periodo = null, label } = req.body;

  const exists = await periodoRepo.findByEjercicioPeriodo(ejercicio, periodo ?? null);
  if (exists) return res.status(409).json({ error: 'Este periodo ya existe' });

  const doc = await periodoRepo.create({
    ejercicio,
    periodo: periodo ?? null,
    label,
    createdBy: req.user?.dbId ? parseInt(req.user.dbId, 10) : null,
  });

  res.status(201).json(doc);
});

/**
 * DELETE /api/periodos-fiscales/:id
 */
const remove = asyncHandler(async (req, res) => {
  const doc = await periodoRepo.findById(req.params.id);
  if (!doc) return res.status(404).json({ error: 'Periodo no encontrado' });

  // Verificar que no haya CFDIs activos asociados antes de eliminar
  if (doc.periodo != null) {
    const cfdiCount = await CFDI.countDocuments({
      ejercicio: doc.ejercicio,
      periodo:   doc.periodo,
      isActive:  true,
    });
    if (cfdiCount > 0) {
      return res.status(409).json({
        error: `No se puede eliminar: este periodo tiene ${cfdiCount} CFDIs asociados. Elimínalos primero.`,
        code:  'PERIODO_CON_CFDIS',
        cfdiCount,
      });
    }
  }

  await periodoRepo.remove(req.params.id);
  res.json({ message: 'Eliminado' });
});

/**
 * POST /api/periodos-fiscales/:id/cerrar
 * Cierre de mes: genera el reporte completo (dashboard + conciliación) con
 * los datos al momento exacto del cierre, y marca el periodo como cerrado.
 * No se puede volver a cerrar un periodo ya cerrado — solo revertirlo primero.
 */
const cerrar = asyncHandler(async (req, res) => {
  const doc = await periodoRepo.findById(req.params.id);
  if (!doc) return res.status(404).json({ error: 'Periodo no encontrado' });

  if (doc.cerrado) {
    return res.status(409).json({
      error: 'Este periodo ya está cerrado. Para volver a cerrarlo, primero debe revertirse el cierre.',
      code:  'PERIODO_YA_CERRADO',
    });
  }

  const query = {
    ejercicio: String(doc.ejercicio),
    ...(doc.periodo != null ? { periodo: String(doc.periodo) } : {}),
    ...(req.body?.rfcEmisor ? { rfcEmisor: req.body.rfcEmisor } : {}),
  };

  const { workbook, filename, periodoLabel } = await buildCierreMesWorkbook(query);
  const fileData = Buffer.from(await workbook.xlsx.writeBuffer());

  const userId = req.user?.dbId ? parseInt(req.user.dbId, 10) : null;
  await periodoRepo.cerrar(doc.id, userId);

  // Se guarda el reporte generado en este cierre para poder redescargarlo
  // después desde Reportes → Cierre de Mes, aunque el período se reabra y
  // se vuelva a cerrar (cada cierre queda como un registro histórico aparte).
  await cierreMesRepo.create({
    periodoFiscalId: doc.id,
    ejercicio:       doc.ejercicio,
    periodo:         doc.periodo,
    periodoLabel:    periodoLabel ?? doc.label ?? null,
    rfcEmisor:       req.body?.rfcEmisor || null,
    filename,
    fileData,
    fileSize:        fileData.length,
    cerradoPorId:    userId,
  });

  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
  res.send(fileData);
});

/**
 * GET /api/periodos-fiscales/cierres
 * Historial de reportes de Cierre de Mes generados (sin el binario del archivo).
 */
const listCierres = asyncHandler(async (_req, res) => {
  const cierres = await cierreMesRepo.findAll();
  res.json({ data: cierres });
});

/**
 * GET /api/periodos-fiscales/cierres/:id/descargar
 * Redescarga el .xlsx generado en un cierre de mes anterior, tal cual quedó
 * en ese momento (no se regenera con datos actuales).
 */
const descargarCierre = asyncHandler(async (req, res) => {
  const cierre = await cierreMesRepo.findById(req.params.id);
  if (!cierre) return res.status(404).json({ error: 'Cierre no encontrado' });

  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="${cierre.filename}"`);
  res.send(cierre.fileData);
});

/**
 * POST /api/periodos-fiscales/:id/revertir-cierre
 * Revierte el cierre de un periodo. Restringido a PERMISSIONS.VISOR_CIERRE_MES_REVERTIR
 * (ver rbac.js) — a propósito distinto de VISOR_WRITE, para que solo se asigne
 * a quien deba tener la capacidad de reabrir un mes ya cerrado.
 */
const revertirCierre = asyncHandler(async (req, res) => {
  const doc = await periodoRepo.findById(req.params.id);
  if (!doc) return res.status(404).json({ error: 'Periodo no encontrado' });

  if (!doc.cerrado) {
    return res.status(409).json({ error: 'Este periodo no está cerrado.', code: 'PERIODO_NO_CERRADO' });
  }

  const userId = req.user?.dbId ? parseInt(req.user.dbId, 10) : null;
  const updated = await periodoRepo.revertirCierre(doc.id, userId);
  // Refleja quién revirtió también en el historial de Reportes > Cierre de
  // Mes (2026-09-21) — marca el cierre vigente de este período, no el estado
  // de PeriodoFiscal (que ya lo guarda, pero se sobrescribe en el próximo cierre).
  await cierreMesRepo.marcarRevertido(doc.id, userId);
  res.json(updated);
});

module.exports = { list, listSimple, create, remove, cerrar, revertirCierre, listCierres, descargarCierre };
