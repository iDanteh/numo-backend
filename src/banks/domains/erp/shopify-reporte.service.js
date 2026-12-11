'use strict';

// shopify-reporte.service.js — design.md "Shopify Payments payout reconciliation": a
// diferencia de NetpayReporte (matching 1-a-N, buckets por marca, folios, Kore), acá la
// conciliación es SIEMPRE 1:1 contra UN BankMovement — el payout ya trae el monto exacto
// depositado (`montoNeto`, suma de `Net`), sin comisión de por medio que reconciliar vía Kore.
// Sin folios, sin buckets, sin jobs en background (el upload es síncrono — CSVs pequeños, sin
// llamadas a Kore). Los payouts de un mismo archivo se procesan SECUENCIALMENTE (`for...of`),
// mismo criterio que netpay-reporte.service.js: el payout #2 ya ve el erpLink que el #1 dejó.

const BankMovement = require('../banks/BankMovement.model');
const ShopifyReporte = require('./ShopifyReporte.model');
const { setErpIds, ERP_TOLERANCE } = require('../banks/bank.service');
const { parseShopifyReporte } = require('./shopify-reporte-parser.service');
const { ventanaFechasShopify } = require('./shopify-date-window.util');
const { NotFoundError, BadRequestError, ConflictError } = require('../../shared/errors/AppError');
const { emitToBanco, emitToAll } = require('../../shared/socket');
const { logger } = require('../../../shared/utils/logger');

const PREFIJO_ERP_ID_REPORTE = 'SHOPIFYRPT-';

// Estados desde los que rechazarReporte YA NO puede actuar — mismo criterio EXACTO que
// netpay-reporte.service.js#ESTATUS_TERMINALES.
const ESTATUS_TERMINALES = new Set(['rechazado', 'resuelto_manual']);

// Estados/condiciones desde los que evaluarReporte NUNCA re-decide — design.md "evaluarReporte
// returns early for: eliminado, resuelto_*, rechazado, and motivo=revertido (never
// re-auto-resolves)".
const ESTATUS_NO_REEVALUABLES = new Set(['confirmado_automatico', 'resuelto_manual', 'rechazado']);

function _erpIdReporte(payoutId) {
  return `${PREFIJO_ERP_ID_REPORTE}${payoutId}`;
}

function _montosIguales(a, b) {
  return Math.abs((a ?? 0) - (b ?? 0)) <= ERP_TOLERANCE;
}

// Usuario sintético para las escrituras automáticas de evaluarReporte — mismo patrón EXACTO
// que netpay-reporte.service.js#USUARIO_MOTOR_REPORTE.
const USUARIO_MOTOR_REPORTE = Object.freeze({
  _id: 'motor-shopify-reporte', role: 'admin', nombre: 'Motor de Evaluación de Reportes Shopify (automático)',
});

// Candidatos para el payout — design.md "1:1 Bank Matching": concepto `/shopify/i`, monto
// dentro de ERP_TOLERANCE, ventana de días HÁBILES alrededor de `payoutDate`, SIN filtro de
// banco (design.md "Bank filter: none").
async function _buscarCandidatosParaReporte(reporte) {
  const { desde, hasta } = await ventanaFechasShopify(reporte.payoutDate);

  const pool = await BankMovement.find({
    deposito: { $ne: null }, erpLinks: { $size: 0 }, status: { $ne: 'identificado' },
    fecha: { $gte: desde, $lte: hasta }, concepto: /shopify/i,
  }).lean();

  return pool.filter(m => _montosIguales(m.deposito, reporte.montoNeto));
}

// design.md "modo=ventana: drops the concept and amount filters, sorts by |diff|, and adds
// conceptoShopify:boolean. This covers the case where the bank concept lacks 'Shopify'." —
// exclusivo del diálogo de resolver manual.
async function _buscarCandidatosEnVentana(reporte) {
  const { desde, hasta } = await ventanaFechasShopify(reporte.payoutDate);

  const pool = await BankMovement.find({
    deposito: { $ne: null }, erpLinks: { $size: 0 }, status: { $ne: 'identificado' },
    fecha: { $gte: desde, $lte: hasta },
  }).lean();

  return pool
    .map(m => ({
      ...m,
      diferencia: (m.deposito ?? 0) - (reporte.montoNeto ?? 0),
      conceptoShopify: /shopify/i.test(m.concepto ?? ''),
    }))
    .sort((a, b) => Math.abs(a.diferencia) - Math.abs(b.diferencia));
}

// evaluarReporte — design.md "Data Flow": decide (o re-decide, ej. tras Reevaluar) el estatus
// de un payout YA persistido.
//   eliminado | confirmado_automatico | resuelto_manual | rechazado | motivo=revertido -> no-op
//   montoNeto<=0                     -> discrepancia/monto_no_positivo (nunca busca candidatos)
//   1 candidato libre                -> confirmado_automatico (crea el erpLink)
//   0 candidatos                     -> discrepancia/sin_candidato
//   >1 candidatos                    -> discrepancia/multiples_candidatos
async function evaluarReporte(reporteId) {
  const reporte = await ShopifyReporte.findById(reporteId);
  if (!reporte) throw new NotFoundError('Reporte Shopify');

  if (reporte.eliminado || ESTATUS_NO_REEVALUABLES.has(reporte.estatus) || reporte.motivoDiscrepancia === 'revertido') {
    return { reporte: reporte.toObject(), candidatos: [] };
  }

  if ((reporte.montoNeto ?? 0) <= 0) {
    reporte.estatus = 'discrepancia';
    reporte.motivoDiscrepancia = 'monto_no_positivo';
    await reporte.save();
    return { reporte: reporte.toObject(), candidatos: [] };
  }

  const candidatos = await _buscarCandidatosParaReporte(reporte);

  if (candidatos.length === 1) {
    const mov = candidatos[0];
    const erpId = _erpIdReporte(reporte.payoutId);
    // "Identificado por" (mismo criterio que netpay-reporte.service.js): quien aparece en
    // Bancos es la persona real que cargó el reporte, role:'admin' se conserva para el bypass
    // de permisos de esta escritura automática.
    const usuarioParaIdentificar = {
      _id: reporte.cargadoPor?.userId ?? USUARIO_MOTOR_REPORTE._id,
      role: 'admin',
      nombre: reporte.cargadoPor?.nombre || USUARIO_MOTOR_REPORTE.nombre,
    };
    const movActualizado = await setErpIds(mov._id, [{
      erpId, origen: 'shopify-reporte',
      saldoPagadoTotal: mov.deposito, saldoPagado: mov.deposito, total: mov.deposito,
    }], usuarioParaIdentificar, { guardSinVinculos: true });

    reporte.estatus = 'confirmado_automatico';
    reporte.motivoDiscrepancia = null;
    reporte.movementIdConfirmado = mov._id;
    reporte.confirmadoPor = { userId: null, nombre: USUARIO_MOTOR_REPORTE.nombre };
    reporte.confirmadoEn = new Date();
    await reporte.save();

    emitToBanco(movActualizado.banco, 'bank:movement:updated', movActualizado);
    emitToAll('bank:ficha-pendiente:changed', { movementId: mov._id });

    return { reporte: reporte.toObject(), candidatos };
  }

  reporte.estatus = 'discrepancia';
  reporte.motivoDiscrepancia = candidatos.length === 0 ? 'sin_candidato' : 'multiples_candidatos';
  await reporte.save();
  return { reporte: reporte.toObject(), candidatos };
}

// _crearYEvaluar — create -> evaluarReporte, sin capturar errores (se propagan tal cual).
async function _crearYEvaluar(payout, nombreArchivo, user) {
  const reporte = await ShopifyReporte.create({
    payoutId: payout.payoutId, payoutDate: payout.payoutDate,
    montoBruto: payout.montoBruto, feeTotal: payout.feeTotal, montoNeto: payout.montoNeto,
    tieneFeeEstimado: payout.tieneFeeEstimado, huella: payout.huella, moneda: payout.moneda,
    items: payout.items,
    estatus: 'discrepancia',
    cargadoPor: { userId: user?._id ?? null, nombre: user?.nombre || user?.email || null },
    cargadoEn: new Date(),
    nombreArchivoOriginal: nombreArchivo ?? null,
  });

  const { reporte: reporteEvaluado, candidatos } = await evaluarReporte(reporte._id);
  return { reporte: reporteEvaluado, candidatos, reporteId: reporte._id };
}

// _procesarPayout — design.md "Idempotency": misma huella -> ya_cargado; huella distinta ->
// conflicto, nunca sobreescribe. Nunca lanza — clasifica el resultado, un payout con error
// nunca aborta el resto del archivo.
async function _procesarPayout(payout, nombreArchivo, user) {
  const base = { payoutId: payout.payoutId, payoutDate: payout.payoutDate, montoNeto: payout.montoNeto };

  const existente = await ShopifyReporte.findOne({ payoutId: payout.payoutId }).lean();
  if (existente) {
    if (existente.huella === payout.huella) {
      return { ...base, estatusCarga: 'ya_cargado', reporteId: existente._id };
    }
    return { ...base, estatusCarga: 'conflicto', reporteId: existente._id, existente: true };
  }

  let creado;
  try {
    creado = await _crearYEvaluar(payout, nombreArchivo, user);
  } catch (err) {
    if (err.code === 11000) {
      // Carrera con otra carga casi simultánea del mismo payoutId.
      const original = await ShopifyReporte.findOne({ payoutId: payout.payoutId }).lean();
      return { ...base, estatusCarga: 'ya_cargado', reporteId: original?._id ?? null };
    }
    return { ...base, estatusCarga: 'error', error: err.message };
  }

  return {
    ...base, estatusCarga: 'creado', reporte: creado.reporte, candidatos: creado.candidatos, reporteId: creado.reporteId,
  };
}

// cargarReporte — parsea el CSV (síncrono: sin llamadas a Kore, archivos pequeños) y procesa
// cada payout SECUENCIALMENTE (`for...of`, nunca Promise.all — mismo motivo que
// netpay-reporte.service.js: dos payouts con el mismo monto en la misma ventana podrían
// disputar el mismo BankMovement si corrieran en paralelo).
async function cargarReporte(buffer, nombreArchivo, user) {
  let parsed;
  try {
    parsed = await parseShopifyReporte(buffer);
  } catch (err) {
    if (err instanceof BadRequestError) throw err;
    throw new BadRequestError(`Error al leer el archivo: ${err.message}`);
  }

  const payouts = [];
  for (const payout of parsed.payouts) {
    // eslint-disable-next-line no-await-in-loop
    payouts.push(await _procesarPayout(payout, nombreArchivo, user));
  }

  const resumen = {
    total: payouts.length,
    creados: payouts.filter(p => p.estatusCarga === 'creado').length,
    yaCargados: payouts.filter(p => p.estatusCarga === 'ya_cargado').length,
    conflictos: payouts.filter(p => p.estatusCarga === 'conflicto').length,
    errores: payouts.filter(p => p.estatusCarga === 'error').length,
    // De los "creados", cuántos evaluarReporte dejó auto-resueltos (confirmado_automatico) vs.
    // en discrepancia (sin_candidato/multiples_candidatos/monto_no_positivo) — observabilidad
    // explícita (hallazgo de revisión): sin esto, un regex de concepto que deje de matchear o
    // una ventana de días hábiles mal configurada solo se nota abriendo el panel a mano.
    creadosAutoResueltos: payouts.filter(p => p.estatusCarga === 'creado' && p.reporte?.estatus === 'confirmado_automatico').length,
    creadosEnDiscrepancia: payouts.filter(p => p.estatusCarga === 'creado' && p.reporte?.estatus === 'discrepancia').length,
  };

  logger.info(`[ShopifyReporte] carga de "${nombreArchivo}": ${JSON.stringify(resumen)}`);

  return { payouts, pendientes: parsed.pendientes, resumen };
}

async function listar({ estatus, incluirEliminados = false, dateFrom, dateTo, search } = {}) {
  const filter = {};
  if (estatus) filter.estatus = estatus;
  if (!incluirEliminados) filter.eliminado = { $ne: true };
  if (dateFrom) {
    const desde = new Date(`${dateFrom}T00:00:00.000Z`);
    if (isNaN(desde.getTime())) throw new BadRequestError(`dateFrom inválido: ${dateFrom}`);
    filter.payoutDate = { ...(filter.payoutDate ?? {}), $gte: desde };
  }
  if (dateTo) {
    const hasta = new Date(`${dateTo}T23:59:59.999Z`);
    if (isNaN(hasta.getTime())) throw new BadRequestError(`dateTo inválido: ${dateTo}`);
    filter.payoutDate = { ...(filter.payoutDate ?? {}), $lte: hasta };
  }
  if (search) {
    const esc = String(search).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    filter.payoutId = new RegExp(esc, 'i');
  }

  const reportes = await ShopifyReporte.find(filter).sort({ payoutDate: -1 }).lean();
  return { reportes };
}

async function obtenerDetalle(id) {
  const reporte = await ShopifyReporte.findById(id).lean();
  if (!reporte) throw new NotFoundError('Reporte Shopify');
  return { reporte };
}

async function buscarCandidatos(reporteId, modo) {
  const reporte = await ShopifyReporte.findById(reporteId).lean();
  if (!reporte) throw new NotFoundError('Reporte Shopify');

  const candidatos = modo === 'ventana'
    ? await _buscarCandidatosEnVentana(reporte)
    : await _buscarCandidatosParaReporte(reporte);
  return { candidatos };
}

// resolverReporte — design.md "Manual Resolution Requires Justification": justificación
// obligatoria, a lo sumo 1 movementId (el modelo solo tiene UN campo movementIdConfirmado —
// 1 payout == a lo sumo 1 depósito). GUARD DE DISEÑO: este camino JAMÁS escribe
// estatus:'confirmado_automatico' — el único resultado posible es 'resuelto_manual'.
async function resolverReporte(id, { justificacion, movementIds } = {}, user) {
  const justificacionLimpia = justificacion ? String(justificacion).trim() : '';
  if (!justificacionLimpia) throw new BadRequestError('Se requiere una justificación.');

  const ids = [...new Set((movementIds ?? []).map(String))];
  if (ids.length > 1) throw new BadRequestError('Se permite a lo sumo 1 movementId para un reporte.');

  const reporte = await ShopifyReporte.findById(id);
  if (!reporte) throw new NotFoundError('Reporte Shopify');
  if (reporte.estatus !== 'discrepancia') {
    throw new ConflictError(`Este reporte no está en discrepancia (estatus=${reporte.estatus}).`);
  }

  const actualizados = [];
  if (ids.length > 0) {
    const movimientos = await BankMovement.find({ _id: { $in: ids } });
    if (movimientos.length !== ids.length) throw new NotFoundError('Uno o más movimientos bancarios');
    for (const mov of movimientos) {
      if ((mov.erpLinks ?? []).length > 0) {
        throw new ConflictError(`El movimiento ${mov._id} ya tiene un ID ERP vinculado — puede que otro usuario ya lo haya usado.`);
      }
    }
    const erpId = `${_erpIdReporte(reporte.payoutId)}-MANUAL`;
    for (const mov of movimientos) {
      // eslint-disable-next-line no-await-in-loop
      const actualizado = await setErpIds(mov._id, [{
        erpId, origen: 'shopify-reporte-manual',
        saldoPagadoTotal: mov.deposito, saldoPagado: mov.deposito, total: mov.deposito,
      }], user);
      actualizados.push(actualizado);
    }
  }

  reporte.estatus = 'resuelto_manual';
  reporte.motivoDiscrepancia = null;
  reporte.justificacion = justificacionLimpia;
  reporte.resueltoManualPor = { userId: user?._id ?? null, nombre: user?.nombre || user?.email || null };
  reporte.resueltoManualEn = new Date();
  if (ids.length > 0) reporte.movementIdConfirmado = ids[0];
  await reporte.save();

  for (const actualizado of actualizados) {
    emitToBanco(actualizado.banco, 'bank:movement:updated', actualizado);
    emitToAll('bank:ficha-pendiente:changed', { movementId: actualizado._id });
  }

  return { reporte: reporte.toObject(), movimientos: actualizados };
}

// rechazarReporte — spec.md "Manual Resolution Requires Justification" aplica a AMBAS
// acciones (resolver Y rechazar) — a diferencia de netpay-reporte.service.js#rechazarReporte
// (motivo opcional ahí), acá `motivo` es OBLIGATORIO. Permitido desde cualquier estado NO
// terminal, nunca vincula nada.
async function rechazarReporte(id, { motivo } = {}, user) {
  const motivoLimpio = motivo ? String(motivo).trim() : '';
  if (!motivoLimpio) throw new BadRequestError('Se requiere un motivo.');

  const reporte = await ShopifyReporte.findById(id);
  if (!reporte) throw new NotFoundError('Reporte Shopify');
  if (ESTATUS_TERMINALES.has(reporte.estatus)) {
    throw new ConflictError(`Este reporte ya está en un estado terminal (estatus=${reporte.estatus}).`);
  }

  reporte.estatus = 'rechazado';
  reporte.descartadoMotivo = motivoLimpio;
  reporte.descartadoPor = { userId: user?._id ?? null, nombre: user?.nombre || user?.email || null };
  reporte.descartadoEn = new Date();
  await reporte.save();

  return { reporte: reporte.toObject() };
}

// eliminarReporte — soft-delete: oculta el payout de listados/cierres SIN tocar su
// estatus/links.
async function eliminarReporte(id, motivo, user) {
  const reporte = await ShopifyReporte.findById(id);
  if (!reporte) throw new NotFoundError('Reporte Shopify');

  reporte.eliminado = true;
  reporte.eliminadoPor = { userId: user?._id ?? null, nombre: user?.nombre || user?.email || null };
  reporte.eliminadoEn = new Date();
  reporte.eliminadoMotivo = motivo ? String(motivo).trim() || null : null;
  await reporte.save();

  return { reporte: reporte.toObject() };
}

// restaurarReporte — limpia eliminado/eliminadoPor/En/Motivo; nunca toca estatus ni links.
async function restaurarReporte(id) {
  const reporte = await ShopifyReporte.findById(id);
  if (!reporte) throw new NotFoundError('Reporte Shopify');

  reporte.eliminado = false;
  reporte.eliminadoPor = null;
  reporte.eliminadoEn = null;
  reporte.eliminadoMotivo = null;
  await reporte.save();

  return { reporte: reporte.toObject() };
}

module.exports = {
  cargarReporte,
  listar,
  obtenerDetalle,
  buscarCandidatos,
  evaluarReporte,
  resolverReporte,
  rechazarReporte,
  eliminarReporte,
  restaurarReporte,
  PREFIJO_ERP_ID_REPORTE,
  _erpIdReporte,
  _montosIguales,
  _buscarCandidatosParaReporte,
  _buscarCandidatosEnVentana,
};
