'use strict';

/**
 * reportes-por-facturar.formas-deposito.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Forma de pago PROPIA de cada depósito de Bancos (2026-12-29, pedido del
 * usuario; caso ABRAHAM MOISES VASQUEZ GARCIA, 049722): `formasPago` son las
 * formas de TODA la venta, así que un SPEI de $13,000 en una venta que además
 * tuvo $5,586.72 en caja salía repartido en proporción ($3,907.49 de efectivo y
 * $9,092.51 de transferencia) y el efectivo de caja no salía completo en
 * ningún renglón. Ahora:
 *   1. cada depósito lleva solo la forma de los movimientos de Kore que son
 *      suyos (mismo ID NUMO; si Kore no lo trae, los que suman su importe);
 *   2. el efectivo de caja que no es de ningún depósito sale en su propio
 *      renglón S/R, uno por remisión y una sola vez aunque la venta tenga
 *      varios depósitos (solo en las secciones sin factura: en las globales ya
 *      lo pone cobros-caja.js). Excepción: si el depósito también es de efectivo,
 *      lo cobrado días antes sigue en su columna ABONOS ANTERIORES.
 *
 * Trabaja con `historialAbonos`, ya guardado en el reporte: no consulta nada y
 * corrige también los reportes anteriores. Los renglones de un pago mixto llevan
 * `pagoMixto` para que sigan diciendo MIXTO (2026-12-30, pedido del usuario), y
 * el efectivo dice la caja que lo cobró y el ID NUMO del depósito de su venta. Si no se puede saber qué movimientos
 * son de cada depósito, ese grupo de ventas se deja como estaba.
 */

const { formaDeNombre } = require('../cfdi-mapping/mostrador.service');

const TOLERANCIA = 1;
const MAX_COMBINAR = 12;
const EFECTIVO = new Set(['efectivo', 'abonos']);
const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;
const _suma = ms => _r2(ms.reduce((s, m) => s + m.importe, 0));
const _id = v => { const s = String(v ?? '').trim(); return s === 'S/R' ? '' : s; };
// Kore guarda como ID NUMO el folio de Numo o, muchas veces, la referencia del banco (049722: "140204436",
// que viene en el concepto "…/ 0140204436 137 …").
const _esSuId = (id, d) => !!id && (id === _id(d.idNumo)
  || (/^\d{6,}$/.test(id) && (String(d.descripcion ?? '').match(/\d+/g) ?? []).some(n => n.replace(/^0+/, '') === id.replace(/^0+/, ''))));
const _esDeBancos = d => !d.deKore && !!_id(d.idNumo);
// Bancos = día del estado de cuenta (medianoche UTC); Kore = instante real → día de México.
const _dia = (f, instante = false) => (f ? new Date(new Date(f).getTime() - (instante ? 6 * 3600000 : 0)).toISOString().slice(0, 10) : '');
const _cerca = (a, b) => Math.abs(a - b) <= TOLERANCIA;

// Movimientos de dinero de la remisión. Si uno trae varias formas juntas
// ("EFECTIVO + TRANSFERENCIA") el historial no dice cuánto fue de cada una: sale
// de `formasVenta` (las formas de esa sola remisión) menos lo de los demás
// movimientos. null si no se sabe o no cuadra.
function _movimientos(h, formasVenta) {
  const pagos = [];
  const cargos = [];
  const juntos = [];
  for (const a of h.abonos ?? []) {
    const importe = _r2(a.importe);
    // Bonificación o devolución cancelada: tampoco es dinero.
    if (importe < 0) { if (!/^DE\s+(BON|DEV)/i.test(a.forma ?? '')) cargos.push(-importe); continue; }
    // Sin forma, o "DE BON-…" / "DE DEV-…": bonificación o devolución, no es dinero.
    if (!importe || !a.forma || /^DE\s/i.test(a.forma)) continue;
    if (a.forma.includes(' + ')) { juntos.push({ ...a, importe }); continue; }
    const forma = formaDeNombre(a.forma);
    pagos.push({
      remision: h.remision, movimiento: a.movimiento, fecha: a.fecha, importe, idNumo: _id(a.idNumo),
      forma: forma === 'efectivo' && /^ABO-/i.test(a.movimiento ?? '') ? 'abonos' : forma,
    });
  }
  if (juntos.length > 1 || (juntos.length && !formasVenta)) return null;
  for (const a of juntos) {
    const partes = [...new Set(a.forma.split(' + ').map(formaDeNombre))].map(forma => ({
      remision: h.remision, movimiento: a.movimiento, fecha: a.fecha, idNumo: '', forma,
      importe: _r2((Number(formasVenta[forma]) || 0) - _suma(pagos.filter(p => p.forma === forma))),
    }));
    if (partes.some(p => p.importe <= 0) || Math.abs(_suma(partes) - a.importe) > 0.05) return null;
    pagos.push(...partes);
  }
  // Un cargo igual a un pago lo cancela (abono cancelado, cheque devuelto); lo demás resta del efectivo.
  let resta = 0;
  const cancelados = [];
  for (const c of cargos) {
    const i = pagos.findIndex(p => Math.abs(p.importe - c) < 0.005);
    if (i >= 0) cancelados.push(...pagos.splice(i, 1)); else resta = _r2(resta + c);
  }
  return { pagos, resta, cancelados };
}

// Los movimientos que suman el importe: todos, los de un mismo día, uno solo o la combinación más corta.
function _queSuman(ms, importe) {
  if (!ms.length) return null;
  if (_cerca(_suma(ms), importe)) return ms;
  for (const dia of new Set(ms.map(m => _dia(m.fecha, true)))) {
    const del = ms.filter(m => _dia(m.fecha, true) === dia);
    if (_cerca(_suma(del), importe)) return del;
  }
  const solo = ms.find(m => _cerca(m.importe, importe));
  if (solo) return [solo];
  if (ms.length > MAX_COMBINAR) return null;
  let mejor = null;
  for (let mascara = 1; mascara < 1 << ms.length; mascara++) {
    const parte = ms.filter((_, i) => mascara & (1 << i));
    if ((!mejor || parte.length < mejor.length) && _cerca(_suma(parte), importe)) mejor = parte;
  }
  return mejor;
}

// Grupos de depósitos que comparten alguna remisión.
function _grupos(depositos) {
  const grupos = [];
  for (const d of depositos) {
    const propias = new Set(d.remisiones);
    const tocan = grupos.filter(g => [...propias].some(r => g.remisiones.has(r)));
    const nuevo = { depositos: [...tocan.flatMap(g => g.depositos), d], remisiones: new Set([...tocan.flatMap(g => [...g.remisiones]), ...propias]) };
    for (const g of tocan) grupos.splice(grupos.indexOf(g), 1);
    grupos.push(nuevo);
  }
  return grupos;
}

// Movimientos de cada depósito del grupo y el efectivo que sobra; null si no se puede saber.
function _resolver(grupo) {
  const historial = new Map(grupo.depositos.flatMap(d => (d.historialAbonos ?? []).map(h => [h.remision, h])));
  if ([...grupo.remisiones].some(r => !historial.has(r))) return null;
  const libres = [];
  const restas = new Map();
  const cancelados = [];
  for (const [r, h] of historial) {
    const m = _movimientos(h, grupo.depositos.find(d => d.remisiones.length === 1 && d.remisiones[0] === r)?.formasPago);
    if (!m) return null;
    libres.push(...m.pagos);
    restas.set(r, m.resta);
    cancelados.push(...m.cancelados);
  }
  const tomar = ms => ms.forEach(m => libres.splice(libres.indexOf(m), 1));
  const de = new Map();
  // Primero los que Kore ya trae con su ID NUMO; después, por importe.
  for (const d of grupo.depositos) {
    const ms = libres.filter(m => _esSuId(m.idNumo, d) && d.remisiones.includes(m.remision));
    if (ms.length) { de.set(d, ms); tomar(ms); }
  }
  // El folio de otro depósito de la venta no se toma por importe; una referencia que no se reconoce, sí.
  const deOtro = (m, d) => grupo.depositos.some(x => x !== d && _esSuId(m.idNumo, x));
  const faltan = [];
  for (const d of grupo.depositos.filter(x => !de.has(x))) {
    const suyos = libres.filter(m => !deOtro(m, d) && d.remisiones.includes(m.remision));
    const importes = [...new Set([d.aplicado, d.importe].map(Number).filter(n => n > 0))];
    // Formas de banco antes que las de caja; nunca se mezclan dos formas para llegar al importe.
    const formas = [...new Set(suyos.map(m => m.forma))].sort((a, b) => EFECTIVO.has(a) - EFECTIVO.has(b));
    let ms = null;
    for (const f of formas) for (const imp of importes) ms ??= _queSuman(suyos.filter(m => m.forma === f), imp);
    if (ms) { de.set(d, ms); tomar(ms); } else faltan.push(d);
  }
  if (faltan.length) {
    // Varios depósitos de la misma venta que Kore registró en un solo cobro ($3,300 + $16,500 = $19,800).
    const total = _r2(faltan.reduce((s, d) => s + (Number(d.aplicado) || Number(d.importe) || 0), 0));
    const cobro = faltan.length > 1 && libres.find(m => !EFECTIVO.has(m.forma) && _cerca(m.importe, total)
      && faltan.every(d => d.remisiones.includes(m.remision)));
    if (!cobro) return null;
    for (const d of faltan) de.set(d, [cobro]);
    tomar([cobro]);
  }
  // Con ID NUMO o referencia: es dinero del banco, no de caja.
  return { de, efectivo: libres.filter(m => EFECTIVO.has(m.forma) && !m.idNumo), restas, cancelados };
}

// Más de una forma de pago en la venta: el renglón decía MIXTO antes de separarla.
const _esMixto = d => Object.entries(d.formasPago ?? {}).filter(([f, n]) => f !== 'mixto' && Number(n) > 0.005).length > 1;

function _formasDe(d, ms) {
  const total = _suma(ms);
  const formas = {};
  for (const m of ms) formas[m.forma] = (formas[m.forma] ?? 0) + m.importe;
  for (const f of Object.keys(formas)) formas[f] = _r2((Number(d.importe) || 0) * formas[f] / total);
  return formas;
}

/**
 * @param {object[][]} listas  renglones de una o varias secciones (no se modifican). Van juntas las que
 *   pueden compartir ventas, para que el efectivo de una venta no salga en las dos.
 * @param {{ conEfectivo?: boolean, cajaDe?: Function }} opciones  conEfectivo: agrega los renglones del efectivo de caja
 *   cajaDe: (movimiento, remision) => texto de la caja que lo cobró ("CAJA CEDIS")
 * @returns {object[][]} las mismas listas, ya separadas
 */
function separarFormas(listas, { conEfectivo = false, cajaDe = () => 'S/R' } = {}) {
  const depositos = listas.flatMap(l => l ?? []);
  const deBancos = depositos.filter(d => _esDeBancos(d) && d.remisiones?.length);
  const formas = new Map();
  const despuesDe = new Map();
  const enRenglon = new Map();
  const conEfectivoAparte = new Set();
  // Remisiones que ya tienen su renglón de Kore (S/R): su efectivo no se repite.
  const conRenglonKore = new Set(depositos.filter(d => !_esDeBancos(d)).flatMap(d => d.remisiones ?? []));
  for (const g of _grupos(deBancos)) {
    const r = _resolver(g);
    if (!r) continue;
    for (const [d, ms] of r.de) formas.set(d, _formasDe(d, ms));
    if (!conEfectivo) continue;
    // Lo que ya es de un depósito del reporte no es ABONO ANTERIOR de otro (Kore no siempre trae el ID NUMO);
    // un cobro cancelado, tampoco.
    const deDepositos = [...[...r.de.values()].flat(), ...r.cancelados].map(m => m.movimiento);
    for (const x of g.depositos) enRenglon.set(x, deDepositos);
    for (const remision of new Set(r.efectivo.map(m => m.remision))) {
      if (conRenglonKore.has(remision)) continue;
      const suyos = g.depositos.filter(x => x.remisiones.includes(remision));
      // Si sus depósitos también son de efectivo, el de días anteriores ya va en ABONOS ANTERIORES (misma clave 01).
      const primerDia = suyos.every(x => Object.keys(formas.get(x)).every(f => EFECTIVO.has(f))) ? suyos.map(x => _dia(x.fecha)).sort()[0] : '';
      const ms = r.efectivo.filter(m => m.remision === remision && !(_dia(m.fecha, true) < primerDia));
      if (!ms.length) continue;
      const importe = _r2(_suma(ms) - r.restas.get(remision));
      if (importe <= 0.005) continue;
      const [d] = suyos;
      const movimientos = ms.map(m => m.movimiento);
      for (const x of suyos) conEfectivoAparte.add(x);
      const porForma = {};
      for (const m of ms) porForma[m.forma] = _r2((porForma[m.forma] ?? 0) + m.importe);
      for (const x of g.depositos) enRenglon.set(x, [...(enRenglon.get(x) ?? []), ...movimientos]);
      despuesDe.set(d, [...(despuesDe.get(d) ?? []), {
        fecha:           ms.map(m => m.fecha).filter(Boolean).sort().at(-1) ?? d.fecha,
        descripcion:     `COBRO EN EFECTIVO EN CAJA (${movimientos.join(', ')})`,
        importe, aplicado: importe,
        banco:           [...new Set(movimientos.map(m => cajaDe(m, remision)))].join(' / '),
        formasPago:      porForma,
        remisiones:      [remision],
        cliente:         d.cliente,
        idNumo:          [...new Set(suyos.map(x => x.idNumo))].join(', '),
        estatus:         d.estatus,
        ppdPorFacturar:  d.ppdPorFacturar,
        historialAbonos: d.historialAbonos.filter(h => h.remision === remision),
        deKore:          true,
        efectivoDeVenta: movimientos,
        pagoMixto:       true,
      }]);
    }
  }
  return listas.map(l => (l ?? []).flatMap(d => [
    formas.has(d) ? { ...d, formasPago: formas.get(d), ...(_esMixto(d) || conEfectivoAparte.has(d) ? { pagoMixto: true } : {}), ...(enRenglon.has(d) ? { movimientosEnRenglon: enRenglon.get(d) } : {}) } : d,
    ...(despuesDe.get(d) ?? []),
  ]));
}

module.exports = { separarFormas };
