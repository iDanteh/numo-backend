'use strict';

/**
 * Historial de una venta retirada (2026-12-23, pedido del usuario): retirada → bloqueo → autorización o
 * liberación (AUT) → reversión → ficha donde entró → cancelaciones, con quién, cuándo y por qué.
 *
 * Los movimientos que constan en la propia retirada se DERIVAN de ella (`eventosDe`), así también salen los
 * anteriores a esta función; `registrar` los guarda y repetirlo no duplica (huella). Guardar el historial
 * nunca detiene la operación: si falla, solo queda en el log.
 */
const { BadRequestError } = require('../../shared/errors/AppError');
const VentaQuitada = require('./VentaQuitadaFicha.model');
const Historial = require('./VentaQuitadaHistorial.model');

const MAX_VENTAS = 50;
const claveDe = d => [d.rfc, d.serie, d.dia, d.concepto, d.remision ?? '', d.cobro ?? ''].join('|');
const _iso = f => new Date(f).toISOString();

function _evento(d, tipo, en, datos = {}, marca = null) {
  const clave = claveDe(d);
  return {
    huella: `${clave}|${tipo}|${marca ?? _iso(en)}`, clave,
    rfc: d.rfc, centroCostoId: d.centroCostoId ?? null, sucursal: d.sucursal ?? null, serie: d.serie, dia: d.dia, concepto: d.concepto,
    remision: d.remision ?? null, factura: d.factura ?? null, cobro: d.cobro ?? null, cliente: d.cliente ?? null, importe: d.importe,
    tipo, en: new Date(en), por: null, motivo: null, fichaFolio: null, autorizacion: null, ...datos,
  };
}

const _aut = l => ({ numero: l.numero, destino: l.destino ?? null, responsable: l.responsable ?? null, referencia: l.referencia ?? null, explicacion: l.explicacion ?? null });

/** Movimientos que constan en el registro de la retirada. */
function eventosDe(d) {
  const ev = [];
  if (d.quitadaEn) ev.push(_evento(d, 'retirada', d.quitadaEn, { por: d.quitadaPor?.nombre ?? null, motivo: d.motivo ?? null, fichaFolio: d.fichaQuitaFolio ?? null }));
  for (const r of d.liberacionesRevertidas ?? []) {
    if (r.en) ev.push(_evento(d, 'liberada', r.en, { por: r.por?.nombre ?? null, motivo: r.motivoPlazo ?? null, autorizacion: _aut(r) }));
    if (r.revertidaEn) ev.push(_evento(d, 'revertida', r.revertidaEn, { por: r.revertidaPor?.nombre ?? null, motivo: r.motivo ?? null, autorizacion: { numero: r.numero } }));
  }
  if (d.estado === 'liberada' && d.liberacion?.en) {
    ev.push(_evento(d, 'liberada', d.liberacion.en, { por: d.liberacion.por?.nombre ?? null, motivo: d.fueraPlazo?.motivo ?? null, autorizacion: _aut(d.liberacion) }));
  } else if (d.fueraPlazo?.autorizadaEn) {
    ev.push(_evento(d, 'autorizada', d.fueraPlazo.autorizadaEn, { por: d.fueraPlazo.autorizadaPor?.nombre ?? null, motivo: d.fueraPlazo.motivo ?? null }));
  }
  if (d.estado === 'agregada' && d.agregadaEn) {
    ev.push(_evento(d, 'agregada', d.agregadaEn, { por: d.agregadaPor?.nombre ?? null, motivo: d.agregadaMotivo ?? null, fichaFolio: d.fichaAgregaFolio ?? null }));
  }
  return ev;
}

async function _guardar(eventos) {
  if (!eventos.length) return;
  try {
    await Historial.bulkWrite(eventos.map(e => ({ updateOne: { filter: { huella: e.huella }, update: { $setOnInsert: e }, upsert: true } })), { ordered: false });
  } catch (err) {
    require('../../../shared/utils/logger').logger.warn(`[FichasHistorial] No se pudo guardar el historial: ${err.message}`);
  }
}

/** Guarda lo que consta en las retiradas (llamar DESPUÉS de cada cambio y ANTES de borrar o limpiar datos). */
const registrar = docs => _guardar((docs ?? []).flatMap(eventosDe));

/** La venta bloqueó su sucursal: una vez por ciclo (al revertir una liberación empieza otro). */
const registrarBloqueo = (docs, en = new Date()) => _guardar((docs ?? []).map(d => _evento(d, 'bloqueo', en, {}, `ciclo${(d.liberacionesRevertidas ?? []).length}`)));

/** Ficha cancelada: las que retiró vuelven a sumar en su día; las que agregó regresan a pendientes. */
async function registrarCancelacion({ ficha, usuario, motivo, vuelvenASumar = [], regresanAPendientes = [] }) {
  const datos = { por: usuario ?? null, motivo: motivo ?? null, fichaFolio: ficha.folio ?? null };
  const en = ficha.canceladaEn ?? new Date();
  await _guardar([
    ...[...vuelvenASumar, ...regresanAPendientes].flatMap(eventosDe),
    ...vuelvenASumar.map(d => _evento(d, 'cancelada_retiro', en, datos)),
    ...regresanAPendientes.map(d => _evento(d, 'cancelada_agregado', en, datos)),
  ]);
}

/** La venta regresó a la ficha de su día (Mover a otra ficha, 2026-12-28): ya no queda registro de retirada. */
const registrarRegreso = ({ ventas, usuario, motivo, fichaFolio, en = new Date() }) => _guardar([
  ...(ventas ?? []).flatMap(eventosDe),
  ...(ventas ?? []).map(d => _evento(d, 'regresada', en, { por: usuario ?? null, motivo: motivo ?? null, fichaFolio: fichaFolio ?? null })),
]);

const _escRe = s => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

/**
 * Historial de una venta (`ventaId`) o de las que coincidan con `q` (remisión, factura o cobro).
 * centroCostoIds: null = todas; Set/array = solo esas sucursales.
 */
async function consultar({ rfc, ventaId = null, q = null, centroCostoIds = null }) {
  if (!rfc) throw new BadRequestError('RFC requerido');
  const suc = centroCostoIds ? { centroCostoId: { $in: [...centroCostoIds].map(Number) } } : {};
  let filtro;
  if (ventaId) {
    if (!/^[0-9a-f]{24}$/i.test(String(ventaId))) throw new BadRequestError('Venta inválida');
    filtro = { _id: String(ventaId) };
  } else {
    const texto = String(q ?? '').trim();
    if (texto.length < 4) throw new BadRequestError('Escribe al menos 4 caracteres de la remisión, factura o cobro');
    const re = new RegExp(_escRe(texto.slice(0, 60)), 'i');
    filtro = { $or: [{ remision: re }, { factura: re }, { cobro: re }] };
  }
  let docs = await VentaQuitada.find({ rfc, ...suc, ...filtro }).sort({ quitadaEn: -1 }).limit(MAX_VENTAS + 1).lean();
  const claves = new Set(docs.map(claveDe));
  if (!ventaId) for (const c of await Historial.distinct('clave', { rfc, ...suc, ...filtro })) claves.add(c);
  const elegidas = [...claves].slice(0, MAX_VENTAS);
  docs = docs.filter(d => elegidas.includes(claveDe(d)));
  const guardados = elegidas.length ? await Historial.find({ rfc, ...suc, clave: { $in: elegidas } }).lean() : [];

  const { DESTINOS } = require('./reportes-por-facturar.fichas-fuera-plazo');
  const ventas = elegidas.map(clave => {
    const doc = docs.find(d => claveDe(d) === clave) ?? null;
    const porHuella = new Map(guardados.filter(e => e.clave === clave).map(e => [e.huella, e]));
    for (const e of doc ? eventosDe(doc) : []) if (!porHuella.has(e.huella)) porHuella.set(e.huella, e);
    const eventos = [...porHuella.values()].sort((a, b) => new Date(a.en) - new Date(b.en));
    const v = doc ?? eventos[eventos.length - 1];
    if (!v) return null;
    return {
      sucursal: v.sucursal, serie: v.serie, dia: v.dia, concepto: v.concepto, remision: v.remision, factura: v.factura,
      cobro: v.cobro, cliente: v.cliente, importe: v.importe,
      // Sin registro de retirada = se canceló la ficha que la retiró: vuelve a sumar en la ficha de su día.
      estado: !doc ? 'sin_retirar' : doc.estado === 'quitada' && doc.fueraPlazo?.autorizadaEn ? 'autorizada' : doc.estado,
      eventos: eventos.map(e => ({
        tipo: e.tipo, en: e.en, por: e.por, motivo: e.motivo,
        fichaFolio: e.fichaFolio != null ? String(e.fichaFolio).padStart(5, '0') : null,
        autorizacion: e.autorizacion ? { ...e.autorizacion, destinoTexto: DESTINOS[e.autorizacion.destino] ?? null } : null,
      })),
    };
  }).filter(Boolean);
  return { ventas, hayMas: claves.size > MAX_VENTAS };
}

module.exports = { claveDe, eventosDe, registrar, registrarBloqueo, registrarCancelacion, registrarRegreso, consultar };
