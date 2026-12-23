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
const Counter = require('../../shared/models/Counter');
const historial = require('./reportes-por-facturar.fichas-historial');

/**
 * Liberar sin agregar (2026-12-17, pedido del usuario): quien desbloquea decide si las ventas se agregan
 * (autorizar) o NO; si no, llena un formato en una ventana con un número de autorización, se guarda y se
 * desbloquea. Las liberadas ya no están pendientes ni bloquean, y siguen fuera de la ficha de su día.
 */
const DESTINOS = Object.freeze({
  deposito_otro_medio: 'El efectivo se depositó por otro medio',
  faltante_responsable: 'Faltante a cargo de un responsable',
  venta_cancelada: 'La venta se canceló o se devolvió',
  otro: 'Otro',
});
const _anioMx = (ahora = new Date()) => new Date(ahora.getTime() - 6 * 3600000).getUTCFullYear();
const _claveLib = anio => `fichaLiberacion_${anio}`;
const _numeroLib = (anio, seq) => `AUT-${String(anio).slice(-2)}-${String(seq).padStart(4, '0')}`;

/** Número que tendrá la siguiente autorización (vista previa; el definitivo se asigna al guardar). */
async function siguienteNumeroLiberacion(ahora = new Date()) {
  const anio = _anioMx(ahora);
  const c = await Counter.findById(_claveLib(anio)).lean();
  return { numero: _numeroLib(anio, (c?.seq ?? 0) + 1), destinos: DESTINOS };
}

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
    liberacion: d.estado === 'liberada' && d.liberacion?.numero ? {
      numero: d.liberacion.numero, en: d.liberacion.en, por: d.liberacion.por?.nombre ?? null,
      destino: d.liberacion.destino, destinoTexto: DESTINOS[d.liberacion.destino] ?? d.liberacion.destino,
      responsable: d.liberacion.responsable, referencia: d.liberacion.referencia, explicacion: d.liberacion.explicacion,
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
  const liberadas = await VentaQuitada.find({ rfc, estado: 'liberada', ...filtroSuc })
    .sort({ 'liberacion.en': -1 }).limit(300).lean();
  return { desde, ventas: docs.map(d => _vista(d, desde)), liberadas: liberadas.map(d => _vista(d, desde)) };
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
  await historial.registrarBloqueo(bloq);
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
  await historial.registrarBloqueo(docs);
  return avisarBloqueo(docs);
}

/**
 * Autoriza (desbloquea) ventas fuera de plazo con el motivo del vencimiento. Solo de las sucursales del
 * usuario (centroCostoIds null = todas). Quedan obligatorias para la siguiente ficha de su sucursal.
 */
/** Valida la selección (común a autorizar y liberar). */
async function _validarSeleccion({ rfc, ids, motivo, centroCostoIds }) {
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
    if (d.estado === 'liberada') throw new BadRequestError(`La venta ${d.remision ?? ''} ya se liberó (autorización ${d.liberacion?.numero ?? ''})`);
    if (d.estado !== 'quitada') throw new BadRequestError(`La venta ${d.remision ?? ''} ya se agregó a una ficha`);
    if (d.fueraPlazo?.autorizadaEn) throw new BadRequestError(`La venta ${d.remision ?? ''} ya está autorizada`);
    if (!desde || d.dia >= desde) throw new BadRequestError(`La venta ${d.remision ?? ''} todavía está dentro del plazo`);
  }
  return { docs, m, desde };
}

async function autorizar({ rfc, ids, motivo, centroCostoIds = null }, user) {
  const { docs, m, desde } = await _validarSeleccion({ rfc, ids, motivo, centroCostoIds });
  const quien = _usuario(user);
  const en = new Date();
  await VentaQuitada.updateMany({ _id: { $in: docs.map(d => d._id) }, estado: 'quitada', ..._sinAutorizar },
    { $set: { fueraPlazo: { autorizadaPor: quien, autorizadaEn: en, motivo: m.slice(0, 500) } } });
  const hechas = await VentaQuitada.find({ _id: { $in: docs.map(d => d._id) } }).lean();
  await historial.registrar(hechas);
  for (const [, grupo] of _porSucursal(hechas)) {
    const restantes = await _bloqueantes({ rfc, centroCostoId: grupo[0].centroCostoId });
    alertas.notificarDesbloqueo({
      sucursal: grupo[0].sucursal, ventas: grupo.map(d => _vista(d, desde)), motivo: m, usuario: quien.nombre, siguenBloqueadas: restantes.length,
    }).catch(() => {});
  }
  return { autorizadas: hechas.map(d => _vista(d, desde)) };
}

/**
 * Libera SIN agregar: guarda la autorización numerada con el formato y desbloquea. Una autorización es
 * de una sola sucursal.
 * formato: { destino (clave de DESTINOS), responsable, referencia?, explicacion, confirmo: true }
 */
async function liberar({ rfc, ids, motivo, formato, centroCostoIds = null }, user) {
  const { docs, m, desde } = await _validarSeleccion({ rfc, ids, motivo, centroCostoIds });
  if (new Set(docs.map(d => String(d.centroCostoId))).size > 1) throw new BadRequestError('Una autorización es de una sola sucursal: selecciona ventas de la misma sucursal');
  const f = formato ?? {};
  const destino = String(f.destino ?? '');
  if (!DESTINOS[destino]) throw new BadRequestError('Elige qué pasó con el efectivo');
  const responsable = String(f.responsable ?? '').trim();
  if (responsable.length < 3) throw new BadRequestError('Escribe el nombre del responsable');
  const explicacion = String(f.explicacion ?? '').trim();
  if (explicacion.length < 20) throw new BadRequestError('Explica por qué no se agregan estas ventas (al menos 20 letras)');
  const referencia = String(f.referencia ?? '').trim();
  if (destino === 'deposito_otro_medio' && !referencia) throw new BadRequestError('Escribe la referencia o folio del depósito');
  if (f.confirmo !== true) throw new BadRequestError('Confirma que estas ventas no se agregarán a ninguna ficha');
  const quien = _usuario(user);
  const en = new Date();
  const anio = _anioMx(en);
  const { seq } = await Counter.nextSeq(_claveLib(anio));
  const numero = _numeroLib(anio, seq);
  const r = await VentaQuitada.updateMany({ _id: { $in: docs.map(d => d._id) }, estado: 'quitada', ..._sinAutorizar }, { $set: {
    estado: 'liberada',
    fueraPlazo: { autorizadaPor: quien, autorizadaEn: en, motivo: m.slice(0, 500) },
    liberacion: { numero, en, por: quien, destino, responsable: responsable.slice(0, 120), referencia: referencia.slice(0, 120) || null, explicacion: explicacion.slice(0, 1000) },
  } });
  if (r.modifiedCount !== docs.length) {
    // Otro usuario la tocó al mismo tiempo: se regresan las que sí se liberaron con este número.
    await VentaQuitada.updateMany({ 'liberacion.numero': numero }, { $set: { estado: 'quitada', fueraPlazo: { autorizadaEn: null }, liberacion: { numero: null } } });
    throw new ConflictError('Alguna venta cambió mientras llenabas el formato; actualiza la lista y vuelve a intentarlo');
  }
  const hechas = await VentaQuitada.find({ _id: { $in: docs.map(d => d._id) } }).lean();
  await historial.registrar(hechas);
  const vistas = hechas.map(d => _vista(d, desde));
  const restantes = await _bloqueantes({ rfc, centroCostoId: hechas[0].centroCostoId });
  alertas.notificarDesbloqueo({
    sucursal: hechas[0].sucursal, ventas: vistas, motivo: m, usuario: quien.nombre, siguenBloqueadas: restantes.length,
    liberacion: vistas[0].liberacion,
  }).catch(() => {});
  return { numero, liberadas: vistas, siguenBloqueadas: restantes.length };
}

/**
 * Revierte una autorización de liberación (2026-12-18, pedido del usuario): sus ventas regresan a
 * "Por autorizar" (estado 'quitada', sin autorizar) y, si siguen fuera de plazo, la sucursal se vuelve a
 * bloquear hasta que alguien las autorice o las libere otra vez. El número queda anulado (no se reutiliza)
 * y la autorización revertida se guarda en liberacionesRevertidas. Se vuelve a avisar el bloqueo.
 */
async function revertirLiberacion({ rfc, numero, motivo, centroCostoIds = null }, user) {
  if (!rfc) throw new BadRequestError('RFC requerido');
  const num = String(numero ?? '').trim();
  if (!num) throw new BadRequestError('Falta el número de autorización');
  const m = String(motivo ?? '').trim();
  if (m.length < 10) throw new BadRequestError('Escribe por qué se revierte la autorización (al menos 10 letras)');
  const docs = await VentaQuitada.find({ rfc, estado: 'liberada', 'liberacion.numero': num }).lean();
  if (!docs.length) throw new BadRequestError(`La autorización ${num} no existe o ya se revirtió`);
  if (centroCostoIds) {
    const permitidas = new Set([...centroCostoIds].map(Number));
    const ajena = docs.find(d => !permitidas.has(Number(d.centroCostoId)));
    if (ajena) throw new BadRequestError(`No tienes acceso a la sucursal ${ajena.sucursal ?? ''}`);
  }
  const quien = _usuario(user);
  const en = new Date();
  const r = await VentaQuitada.collection.bulkWrite(docs.map(d => ({
    updateOne: {
      filter: { _id: d._id, estado: 'liberada', 'liberacion.numero': num },
      update: {
        $set: {
          estado: 'quitada', bloqueoAvisadoEn: null,
          fueraPlazo: { autorizadaPor: { id: null, nombre: null }, autorizadaEn: null, motivo: null },
          liberacion: { numero: null, en: null, por: { id: null, nombre: null }, destino: null, responsable: null, referencia: null, explicacion: null },
          updatedAt: en,
        },
        $push: { liberacionesRevertidas: { ...d.liberacion, motivoPlazo: d.fueraPlazo?.motivo ?? null, revertidaEn: en, revertidaPor: quien, motivo: m.slice(0, 500) } },
      },
    },
  })));
  await historial.registrar(await VentaQuitada.find({ _id: { $in: docs.map(d => d._id) } }).lean());
  const desde = await _desde();
  const restantes = await _bloqueantes({ rfc, centroCostoId: docs[0].centroCostoId });
  return { numero: num, revertidas: r.modifiedCount, sucursal: docs[0].sucursal, bloqueada: restantes.length > 0, bloqueantes: restantes.length, desde };
}

module.exports = { listar, autorizadasPendientes, exigirSinBloqueo, avisarBloqueo, avisarBloqueosNuevos, autorizar, liberar, revertirLiberacion, siguienteNumeroLiberacion, DESTINOS };
