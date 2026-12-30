'use strict';

/**
 * reportes-por-facturar.fichas-pago-mixto.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Leyenda de los pagos MIXTOS en la ficha de efectivo (2026-12-30, pedido del usuario): si la venta
 * de un cobro en efectivo también se pagó con transferencia, depósito, tarjeta o cheque, su renglón
 * lleva `pagoMixto` con cada pago (forma, importe y fecha), el depósito de Bancos (ID NUMO, total y su
 * día), las bonificaciones / devoluciones con su fecha y cuándo quedó saldada. Solo informa: no
 * cambia importes ni conceptos.
 *
 * Los movimientos salen de la memoria kore_remisiones. A Kore solo se le preguntan las ventas que se
 * sabe que son mixtas (tienen un depósito ligado en Bancos o su cobro trae varias formas) y cuya
 * memoria no trae todavía ese cobro.
 */

const { formaDeNombre } = require('../cfdi-mapping/mostrador.service');

const MAX_KORE = 40;
const ETIQUETA = { transferencia: 'TRANSFERENCIA', depositoEfectivo: 'DEPÓSITO EN EFECTIVO', tarjeta: 'TARJETA', cheque: 'CHEQUE', efectivo: 'EFECTIVO', otras: 'SALDO A FAVOR / OTRAS' };
const NO_EFECTIVO = new Set(['transferencia', 'depositoEfectivo', 'tarjeta', 'cheque']);
const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;
const _clave = remision => String(remision ?? '').replace('-', '|');
const _diaMx = f => (f ? new Date(new Date(f).getTime() - 6 * 3600000).toISOString().slice(0, 10) : null);
const _sinCeros = v => String(v ?? '').trim().replace(/^0+/, '');

/** Depósitos de Bancos ligados a cada remisión: Map 'A0-2608…' → [{ folio, fecha, importe, concepto }]. */
async function _depositosDe(remisiones) {
  const BankMovement = require('../banks/BankMovement.model');
  const pedidas = new Set(remisiones);
  const movs = await BankMovement.find({ isActive: { $ne: false }, deposito: { $gt: 0 }, 'erpLinks.folioExterno': { $in: [...new Set(remisiones.map(r => r.slice(r.indexOf('-') + 1)))] } })
    .select('folio fecha deposito concepto erpLinks.serie erpLinks.folioExterno').lean();
  const de = new Map();
  for (const m of movs ?? []) {
    const suyas = new Set((m.erpLinks ?? []).map(l => `${String(l.serie ?? '').trim().toUpperCase()}-${String(l.folioExterno ?? '').trim()}`).filter(r => pedidas.has(r)));
    for (const r of suyas) {
      if (!de.has(r)) de.set(r, []);
      de.get(r).push({ folio: m.folio ?? null, fecha: m.fecha ? new Date(m.fecha).toISOString().slice(0, 10) : null, importe: _r2(m.deposito), concepto: String(m.concepto ?? '') });
    }
  }
  return de;
}

// Kore guarda como ID NUMO el folio de Numo o la referencia del banco, que viene en el concepto.
function _depositoDe(mov, depositos) {
  const id = _sinCeros(mov.idNumo);
  if (id) {
    const d = depositos.find(x => _sinCeros(x.folio) === id || (id.length >= 6 && (x.concepto.match(/\d+/g) ?? []).some(n => _sinCeros(n) === id)));
    if (d) return d;
  }
  const mismos = depositos.filter(x => Math.abs(x.importe - mov.importe) <= 1);
  return mismos.length === 1 ? mismos[0] : null;
}

/**
 * @param {object[]} abonos     movimientos de la remisión en Kore
 * @param {object[]} depositos  depósitos de Bancos ligados a ella
 * @param {Map<string, object[]>} formasDeCobro  cobro → [{ forma, importe }] si Kore lo trajo con varias formas
 * @returns {{ pagos, ajustes, saldadaEl } | null}  null si no es mixto
 */
function armarPagoMixto(abonos, depositos = [], formasDeCobro = new Map()) {
  const movs = [...(abonos ?? [])].filter(a => Number(a.importe)).sort((a, b) => String(a.fecha ?? '').localeCompare(String(b.fecha ?? '')));
  // Un cargo igual a un movimiento anterior lo cancela.
  const quedan = [];
  for (const a of movs) {
    const importe = _r2(a.importe);
    if (importe < 0) {
      const i = quedan.findLastIndex(x => Math.abs(x.importe + importe) < 0.005);
      if (i >= 0) quedan.splice(i, 1);
      continue;
    }
    quedan.push({ ...a, importe });
  }
  const pagos = [];
  const ajustes = [];
  for (const a of quedan) {
    const dia = _diaMx(a.fecha);
    // La memoria guarda el origen (BON-334859) aparte, con la forma en null; el historial, como 'DE BON-334859'.
    const origen = a.origen ?? /^DE\s+(\S+)/i.exec(a.forma ?? '')?.[1] ?? null;
    if (origen || !a.forma) {
      if (/^(BON|BN)/i.test(origen ?? '')) ajustes.push({ tipo: 'Bonificación', folio: origen, fecha: dia, importe: a.importe });
      else if (/^(DEV|CAC)/i.test(origen ?? '')) ajustes.push({ tipo: 'Devolución', folio: origen, fecha: dia, importe: a.importe });
      else ajustes.push({ tipo: 'Otro abono', folio: origen ?? a.movimiento ?? null, fecha: dia, importe: a.importe });
      continue;
    }
    const partes = formasDeCobro.get(a.movimiento) ?? [{ forma: null, importe: a.importe }];
    for (const p of partes) {
      const formas = p.forma ? [p.forma] : [...new Set(a.forma.split(' + ').map(formaDeNombre))];
      const deposito = formas.some(f => f === 'transferencia' || f === 'depositoEfectivo' || f === 'cheque')
        ? _depositoDe({ idNumo: a.idNumo, importe: p.importe }, depositos) : null;
      pagos.push({
        formas, forma: formas.map(f => ETIQUETA[f] ?? ETIQUETA.otras).join(' + '), importe: _r2(p.importe),
        // El día del depósito es el del banco; Kore puede registrarlo después.
        fecha: deposito?.fecha ?? dia, movimiento: a.movimiento ?? null,
        ...(deposito ? { idNumo: deposito.folio, totalDeposito: deposito.importe } : {}),
      });
    }
  }
  const formas = new Set(pagos.flatMap(p => p.formas));
  if (!formas.has('efectivo') || ![...formas].some(f => NO_EFECTIVO.has(f))) return null;
  const ultimo = movs.at(-1);
  return {
    pagos: pagos.map(({ formas: _, ...p }) => p),
    ajustes,
    saldadaEl: ultimo.saldo != null && Math.abs(Number(ultimo.saldo)) < 0.005 ? _diaMx(ultimo.fecha) : null,
  };
}

/**
 * Agrega `pagoMixto` a los renglones (los modifica). Nunca lanza: sin la leyenda la ficha sale igual.
 * @param {object} p
 * @param {object[]} p.filas  renglones de cobros en efectivo (no salidas)
 * @param {boolean} [p.soloMemoria]  no pregunta a Kore
 * @returns {Promise<string[]>} avisos informativos
 */
async function agregarPagoMixto({ rfc, filas, soloMemoria = false }) {
  const suyas = (filas ?? []).filter(d => d.remision && d.cobro && !d.saldoFavorDe);
  if (!suyas.length) return [];
  try {
    const remisiones = [...new Set(suyas.map(d => d.remision))];
    const depositos = await _depositosDe(remisiones);
    const formasDeCobro = new Map(suyas.filter(d => d._formasCobro?.length > 1).map(d => [d.cobro, d._formasCobro]));
    const mixta = d => depositos.has(d.remision) || formasDeCobro.has(d.cobro);

    const KoreRemision = require('../erp/KoreRemision.model');
    const abonosDe = new Map();
    for (let i = 0; i < remisiones.length; i += 500) {
      const pares = remisiones.slice(i, i + 500).map(r => ({ serie: r.slice(0, r.indexOf('-')), folio: r.slice(r.indexOf('-') + 1) }));
      const docs = await KoreRemision.find({ rfc, $or: pares }).select('serie folio abonos').lean();
      for (const g of docs ?? []) if (Array.isArray(g.abonos)) abonosDe.set(`${g.serie}-${g.folio}`, g.abonos);
    }
    const falta = d => !abonosDe.get(d.remision)?.some(a => a.movimiento === d.cobro);
    const avisos = [];
    const pedir = new Map(suyas.filter(d => mixta(d) && falta(d) && d._fechaCreacion).map(d => [d.remision, d._fechaCreacion]));
    if (!soloMemoria && pedir.size) {
      const lista = [...pedir].slice(0, MAX_KORE);
      if (pedir.size > MAX_KORE) avisos.push(`${pedir.size - MAX_KORE} ventas con pago mixto pueden salir sin su leyenda (solo se consultan ${MAX_KORE} en Kore por ficha); los importes no cambian.`);
      const { infoRemisiones } = require('../erp/kore-remisiones.service');
      const { info } = await infoRemisiones({
        rfc, remisiones: lista.map(([r, fechaCreacion]) => ({ serie: r.slice(0, r.indexOf('-')), folio: r.slice(r.indexOf('-') + 1), fechaCreacion })),
        necesitaSaldo: () => true,
      });
      for (const [r] of lista) { const a = info?.get(_clave(r))?.abonos; if (Array.isArray(a)) abonosDe.set(r, a); }
    }
    for (const d of suyas) {
      const pm = falta(d) ? null : armarPagoMixto(abonosDe.get(d.remision), depositos.get(d.remision), formasDeCobro);
      if (pm) d.pagoMixto = pm; else delete d.pagoMixto;
    }
    return avisos;
  } catch (e) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn(`[FichasEfectivo] leyenda de pago mixto no disponible (${e.message})`);
    return [];
  }
}

module.exports = { agregarPagoMixto, armarPagoMixto };
