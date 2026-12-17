'use strict';

/**
 * ficha-efectivo-candidatas.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * arquitectura-erp-modal-fichas-efectivo (2026-12-17): búsqueda de Fichas de
 * efectivo (reportes-por-facturar, feature de Daniel) VIGENTES para vincularlas
 * a un movimiento bancario desde "Vincular CxC del ERP" (erp-modal). Vive en el
 * dominio `erp`, no en `reportes-por-facturar`, a propósito — no toca el código
 * de Daniel; solo lee su modelo FichaEfectivo.
 *
 * Deliberadamente NO reusa listar() (reportes-por-facturar.fichas-guardadas.js):
 * ese mezcla vigentes + canceladas y filtra por texto libre (remisión/factura).
 * Acá se necesita SOLO vigentes.
 *
 * Simplificación explícita del usuario (2026-12-17, tras probar el buscador):
 * "no nos compliquemos para buscar las fichas, recuperemos las vigentes, vamos
 * a listarlas y relacionarlas al depósito, no dependamos de filtrar Sucursal,
 * Folio y año" — el frontend ya NO manda centroCostoId/folio/anio/fechaDesde/
 * fechaHasta, pero se dejan como parámetros opcionales (sin costo de mantener)
 * por si una reutilización futura los necesita.
 */

const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const { BadRequestError } = require('../../shared/errors/AppError');

const LIMITE_MAX = 500;

/**
 * Candidatas vigentes para vincular a un depósito bancario. Proyección SIN
 * `detalle` (ventas) a propósito — esa info se expone en una fase posterior
 * ("ver ventas que conforman la ficha"), con su propio gate de permiso.
 */
async function buscarCandidatas({
  rfc, centroCostoId, folio, anio, fechaDesde, fechaHasta, limite = 100,
}) {
  if (!rfc) throw new BadRequestError('RFC requerido');

  const filtro = { rfc, estado: 'vigente' };
  if (centroCostoId != null && centroCostoId !== '') filtro.centroCostoId = Number(centroCostoId);

  // Folio+año exactos (el folio de FichaEfectivo solo es único dentro del año —
  // sin año, un folio numérico podría traer resultados de años distintos).
  // Fix (2026-12-17): `anio` vivía ANIDADO dentro de este `if`, así que mandar año
  // SIN folio lo ignoraba en silencio — corregido aunque ya no se use desde el
  // frontend, por si algo más vuelve a llamar esta función con año suelto.
  if (folio != null && folio !== '') {
    filtro.folio = Number(folio);
  }
  if (anio != null && anio !== '') filtro.anio = Number(anio);

  if (fechaDesde || fechaHasta) {
    filtro.createdAt = {};
    if (fechaDesde) filtro.createdAt.$gte = new Date(`${fechaDesde}T00:00:00`);
    if (fechaHasta) filtro.createdAt.$lte = new Date(`${fechaHasta}T23:59:59.999`);
  }

  const docs = await FichaEfectivo.find(filtro)
    .sort({ createdAt: -1 })
    .limit(Math.min(Number(limite) || 100, LIMITE_MAX))
    .select('folio anio sucursal centroCostoId fechaInicio fechaFin totales.totalEntregar estado createdAt')
    .lean();

  return docs.map(d => ({
    id:            String(d._id),
    folio:         d.folio,
    anio:          d.anio,
    sucursal:      d.sucursal,
    centroCostoId: d.centroCostoId,
    importe:       d.totales?.totalEntregar ?? null,
    fechaInicio:   d.fechaInicio,
    fechaFin:      d.fechaFin,
    createdAt:     d.createdAt,
  }));
}

module.exports = { buscarCandidatas };
