'use strict';

/**
 * Fuera de plazo (2026-12-17, pedido del usuario): una venta RETIRADA de una ficha que no se agregó a
 * otra dentro del periodo de Alertas de efectivo (días de "Agregar") queda FUERA DE PLAZO y BLOQUEA a su
 * sucursal: no se puede generar ni guardar ninguna ficha de esa sucursal hasta que alguien con el permiso
 * reportes:fichas-efectivo:fuera-plazo la AUTORICE (sección "Fuera de plazo" de Fichas de efectivo) con
 * el motivo por el que venció el plazo. Autorizada, se desbloquea la sucursal y la venta DEBE ir agregada
 * en la siguiente ficha que se guarde (la pantalla la mete sola). Se avisa por correo el bloqueo y el
 * desbloqueo (Alertas de efectivo).
 *
 * El bloqueo es por sucursal: las demás sucursales siguen normal.
 */
const mongoose = require('mongoose');
const { BadRequestError, ConflictError } = require('../../shared/errors/AppError');
const VentaQuitada = require('./VentaQuitadaFicha.model');
const alertas = require('./reportes-por-facturar.fichas-alertas');

const _dinero = n => `$${(Number(n) || 0).toLocaleString('es-MX', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
const _folio = n => (n != null && n !== '' ? String(n).padStart(5, '0') : null);
const _usuario = user => ({ id: String(user?.dbId ?? user?._id ?? ''), nombre: user?.nombre ?? user?.email ?? 'Sin nombre' });
const _sinAutorizar = { $or: [{ 'fueraPlazo.autorizadaEn': null }, { 'fueraPlazo.autorizadaEn': { $exists: false } }] };
const _autorizada = { 'fueraPlazo.autorizadaEn': { $ne: null } };

/** Día desde el que se puede agregar (null = sin límite, nunca hay fuera de plazo). */
async function _desde() {
  return alertas.diaMinimoAgregar((await alertas.obtenerConfig()).diasAgregar);
}

function _vista(d, desde) {
  const dias = desde ? Math.round((new Date(`${desde}T00:00:00Z`) - new Date(`${d.dia}T00:00:00Z`)) / 86400000) : 0;
  return {
    id: String(d._id), centroCostoId: d.centroCostoId, sucursal: d.sucursal, serie: d.serie, dia: d.dia, concepto: d.concepto,
    remision: d.remision, factura: d.factura, cobro: d.cobro, cliente: d.cliente, importe: d.importe,
    motivo: d.motivo, quitadaPor: d.quitadaPor?.nombre ?? null, quitadaEn: d.quitadaEn,
    fichaQuitaFolio: _folio(d.fichaQuitaFolio), diasVencida: Math.max(dias, 0),
    autorizada: d.fueraPlazo?.autorizadaEn ? {
      por: d.fueraPlazo.autorizadaPor?.nombre ?? null, en: d.fueraPlazo.autorizadaEn, motivo: d.fueraPlazo.motivo,
    } : null,
  };
}

/**
 * Ventas retiradas fuera de plazo que siguen sin agregarse (autorizadas o no).
 * centroCostoIds: null = todas; Set/array = solo esas sucursales.
 */
async function listar({ rfc, centroCostoIds = null }) {
  if (!rfc) throw new BadRequestError('RFC requerido');
  const desde = await _desde();
  const filtroSuc = centroCostoIds ? { centroCostoId: { $in: [...centroCostoIds].map(Number) } } : {};
  const docs = await VentaQuitada.find({
    rfc, estado: 'quitada', ...filtroSuc,
    $or: [...(desde ? [{ dia: { $lt: desde } }] : []), _autorizada],
  }).sort({ sucursal: 1, dia: 1 }).lean();
  return { desde, ventas: docs.map(d => _vista(d, desde)) };
}

/** Las que bloquean la sucursal: fuera de plazo y SIN autorizar. */
async function _bloqueantes({ rfc, centroCostoId }) {
  const desde = await _desde();
  if (!desde) return [];
  return VentaQuitada.find({ rfc, centroCostoId: Number(centroCostoId), estado: 'quitada', dia: { $lt: desde }, ..._sinAutorizar }).sort({ dia: 1 }).lean();
}

/** Autorizadas que todavía no se agregan: deben ir en la siguiente ficha de la sucursal. */
async function autorizadasPendientes({ rfc, centroCostoId }) {
  const desde = await _desde();
  const docs = await VentaQuitada.find({ rfc, centroCostoId: Number(centroCostoId), estado: 'quitada', ..._autorizada }).sort({ dia: 1 }).lean();
  return docs.map(d => _vista(d, desde));
}

/**
 * Lanza 409 (code FICHA_BLOQUEADA_FUERA_PLAZO) si la sucursal tiene ventas fuera de plazo sin
 * autorizar; antes avisa por correo el bloqueo (una vez por venta).
 */
async function exigirSinBloqueo({ rfc, centroCostoId }) {
  const bloq = await _bloqueantes({ rfc, centroCostoId });
  if (!bloq.length) return;
  await avisarBloqueo(bloq).catch(() => {});
  const total = bloq.reduce((s, v) => s + (Number(v.importe) || 0), 0);
  const err = new ConflictError(
    `Fichas bloqueadas: ${bloq[0].sucursal ?? 'la sucursal'} tiene ${bloq.length === 1 ? '1 venta retirada' : `${bloq.length} ventas retiradas`} `
    + `fuera de plazo (${_dinero(total)}) sin agregar a ninguna ficha. Quien tenga el permiso "Fuera de plazo" debe autorizarlas `
    + 'en Fichas de efectivo › Fuera de plazo para poder generar la ficha.');
  err.code = 'FICHA_BLOQUEADA_FUERA_PLAZO';
  throw err;
}

/** Correo de bloqueo para las ventas que aún no se avisaron (agrupado por sucursal). */
async function avisarBloqueo(docs) {
  const pendientes = docs.filter(d => !d.bloqueoAvisadoEn);
  if (!pendientes.length) return 0;
  const ahora = new Date();
  // Se marca antes de enviar para que dos procesos no avisen dos veces; si falla, se desmarca.
  const ids = pendientes.map(d => d._id);
  const r = await VentaQuitada.updateMany({ _id: { $in: ids }, bloqueoAvisadoEn: null }, { $set: { bloqueoAvisadoEn: ahora } });
  if (!r.modifiedCount) return 0;
  const marcadas = await VentaQuitada.find({ _id: { $in: ids }, bloqueoAvisadoEn: ahora }).lean();
  const desde = await _desde();
  let enviados = 0;
  for (const [, grupo] of _porSucursal(marcadas)) {
    const ok = await alertas.notificarBloqueo({ sucursal: grupo[0].sucursal, ventas: grupo.map(d => _vista(d, desde)), desde });
    if (ok) enviados++;
    else await VentaQuitada.updateMany({ _id: { $in: grupo.map(d => d._id) }, bloqueoAvisadoEn: ahora }, { $set: { bloqueoAvisadoEn: null } });
  }
  return enviados;
}

function _porSucursal(docs) {
  const m = new Map();
  for (const d of docs) {
    const k = String(d.centroCostoId);
    if (!m.has(k)) m.set(k, []);
    m.get(k).push(d);
  }
  return m;
}

/** Revisión diaria (cron): avisa los bloqueos nuevos de todas las sucursales. */
async function avisarBloqueosNuevos() {
  const desde = await _desde();
  if (!desde) return 0;
  const docs = await VentaQuitada.find({ estado: 'quitada', dia: { $lt: desde }, bloqueoAvisadoEn: null, ..._sinAutorizar }).lean();
  return avisarBloqueo(docs);
}

/**
 * Autoriza (desbloquea) ventas fuera de plazo con el motivo del vencimiento. Solo de las sucursales del
 * usuario (centroCostoIds null = todas). Quedan obligatorias para la siguiente ficha de su sucursal.
 */
async function autorizar({ rfc, ids, motivo, centroCostoIds = null }, user) {
  if (!rfc) throw new BadRequestError('RFC requerido');
  const lista = (Array.isArray(ids) ? ids : []).map(String).filter(id => mongoose.isValidObjectId(id));
  if (!lista.length) throw new BadRequestError('Selecciona las ventas a autorizar');
  const m = String(motivo ?? '').trim();
  if (m.length < 10) throw new BadRequestError('Escribe por qué venció el plazo (al menos 10 letras)');
  const desde = await _desde();
  const docs = await VentaQuitada.find({ rfc, _id: { $in: lista } }).lean();
  if (docs.length !== lista.length) throw new BadRequestError('Alguna venta ya no existe; actualiza la lista');
  for (const d of docs) {
    if (centroCostoIds && !new Set([...centroCostoIds].map(Number)).has(Number(d.centroCostoId))) throw new BadRequestError(`No tienes acceso a la sucursal ${d.sucursal ?? ''}`);
    if (d.estado !== 'quitada') throw new BadRequestError(`La venta ${d.remision ?? ''} ya se agregó a una ficha`);
    if (d.fueraPlazo?.autorizadaEn) throw new BadRequestError(`La venta ${d.remision ?? ''} ya está autorizada`);
    if (!desde || d.dia >= desde) throw new BadRequestError(`La venta ${d.remision ?? ''} todavía está dentro del plazo`);
  }
  const quien = _usuario(user);
  const en = new Date();
  await VentaQuitada.updateMany({ _id: { $in: docs.map(d => d._id) }, estado: 'quitada', ..._sinAutorizar },
    { $set: { fueraPlazo: { autorizadaPor: quien, autorizadaEn: en, motivo: m.slice(0, 500) } } });
  const hechas = await VentaQuitada.find({ _id: { $in: docs.map(d => d._id) } }).lean();
  for (const [, grupo] of _porSucursal(hechas)) {
    const restantes = await _bloqueantes({ rfc, centroCostoId: grupo[0].centroCostoId });
    alertas.notificarDesbloqueo({
      sucursal: grupo[0].sucursal, ventas: grupo.map(d => _vista(d, desde)), motivo: m, usuario: quien.nombre, siguenBloqueadas: restantes.length,
    }).catch(() => {});
  }
  return { autorizadas: hechas.map(d => _vista(d, desde)) };
}

module.exports = { listar, autorizadasPendientes, exigirSinBloqueo, avisarBloqueo, avisarBloqueosNuevos, autorizar };
