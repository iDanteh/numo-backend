'use strict';

/**
 * Plan de reparto de los depósitos de una ficha de efectivo (2026-12-24, pedido del usuario).
 *
 * El banco no dice qué ventas trae cada depósito, así que se asigna por GRUPO de la ficha:
 *  1. un depósito por el importe exacto de un grupo;
 *  2. un depósito que junta varios grupos (12015: 066893 = cobranza + ventas agregadas);
 *  3. varios depósitos que suman exactamente un grupo;
 *  4. varios depósitos que suman exactamente varios grupos (12016: lo cobrado en otra sucursal no se
 *     depositó y lo demás sí): se sabe que esos grupos están completos, no cuál depósito es de cada uno;
 *  5. lo que quede, en orden (si queda más de un grupo por cubrir, el reparto es ESTIMADO).
 *
 * El plan depende SOLO de la ficha y sus depósitos, nunca de la póliza que lo pide: Ingreso y
 * Cobranza leen el mismo reparto y ningún depósito se usa dos veces.
 */

const TOLERANCIA = 1;      // un depósito contra un importe (redondeos), igual que "cuadra" de la ficha
const MAX_DEPOSITOS = 12;  // tope para buscar sumas
const r2 = n => Math.round((Number(n) || 0) * 100) / 100;

const NOMBRE_GRUPO = {
  consignacionFacturada: 'Consignación facturada', efectivoFacturado: 'Contado facturado',
  cobroOtraSucursal: 'Cobro de otra sucursal', cobranzaEfectivo: 'Cobranza', abonosEfectivo: 'Abonos', ventaAgregada: 'Ventas agregadas',
};
const ORDEN_GRUPO = Object.keys(NOMBRE_GRUPO);
const nombreGrupo = c => NOMBRE_GRUPO[c] ?? (c || 'Otros');
/** Grupos cuyas ventas van todas en la póliza de Ingreso del día de la ficha: se toman por grupo. */
const GRUPOS_DEL_DIA = new Set(['consignacionFacturada', 'efectivoFacturado']);

const igual = (a, b) => Math.abs(Number(a) - Number(b)) <= TOLERANCIA;

function* subconjuntos(lista, minimo) {
  for (let mascara = 1; mascara < (1 << lista.length); mascara++) {
    const parte = lista.filter((_, i) => mascara & (1 << i));
    if (parte.length >= minimo) yield parte;
  }
}

/** Toma `importe` de los tramos `[{dep, monto}]` (los va gastando) → `{partes, falta}`. */
function _tomar(tramos, importe) {
  let falta = r2(importe);
  const partes = [];
  for (const t of tramos) {
    if (falta <= 0.005) break;
    const monto = r2(Math.min(t.monto, falta));
    if (monto <= 0.005) continue;
    t.monto = r2(t.monto - monto);
    falta = r2(falta - monto);
    partes.push({ dep: t.dep, monto });
  }
  return { partes, falta };
}

/**
 * @param {object} p
 * @param {object[]} p.ventas      `ficha.deposito.ventas`
 * @param {object[]} p.depositos   los que tienen folio de Numo y cuenta contable, en orden
 * @param {number}  p.diferencia   faltante real de la ficha (0 si cuadra)
 * @returns {{grupos: Map<string, object>, porVenta: Map<object, object>}}
 *  grupo: `{total, partes, faltante, otro, estimado, sinDeposito}`; venta: `{partes, faltante, otro, estimado}`.
 *  `faltante` = no hay depósito; `otro` = va en un cargo/cheque o depósito sin folio (no es faltante).
 */
function planFicha({ ventas, depositos, diferencia = 0 }) {
  const porGrupo = new Map();
  for (const v of ventas ?? []) {
    if (!(Number(v.importe) > 0)) continue;
    const c = v.concepto ?? '';
    if (!porGrupo.has(c)) porGrupo.set(c, []);
    porGrupo.get(c).push(v);
  }
  const pos = c => (ORDEN_GRUPO.includes(c) ? ORDEN_GRUPO.indexOf(c) : ORDEN_GRUPO.length);
  const grupos = new Map([...porGrupo].sort(([a], [b]) => pos(a) - pos(b)).map(([c, vs]) => [c, {
    concepto: c, ventas: vs, total: r2(vs.reduce((s, v) => s + Number(v.importe), 0)),
    partes: null, estimado: false, sinDeposito: null,
  }]));
  let libres = depositos.map(dep => ({ dep, monto: r2(dep.deposito) }));
  const pendientes = () => [...grupos.values()].filter(g => !g.partes);
  const usar = (gs, tramos) => {
    libres = libres.filter(t => !tramos.includes(t));
    const copia = tramos.map(t => ({ ...t }));
    for (const g of gs) g.partes = _tomar(copia, g.total).partes;
  };

  for (const g of pendientes()) {
    const t = libres.find(x => igual(x.monto, g.total));
    if (t) usar([g], [t]);
  }
  // Un depósito para varios grupos: la combinación de menos grupos y, a igual importe, el último
  // depósito (el mostrador se deposita primero).
  for (;;) {
    let mejor = null;
    for (const gs of subconjuntos(pendientes(), 2)) {
      if (mejor && gs.length >= mejor.gs.length) continue;
      const total = r2(gs.reduce((s, g) => s + g.total, 0));
      const t = [...libres].reverse().find(x => igual(x.monto, total));
      if (t) mejor = { gs, t };
    }
    if (!mejor) break;
    usar(mejor.gs, [mejor.t]);
  }
  for (const g of pendientes()) {
    if (libres.length > MAX_DEPOSITOS) break;
    let mejor = null;
    for (const ts of subconjuntos(libres, 2)) {
      if (mejor && ts.length >= mejor.length) continue;
      if (Math.abs(r2(ts.reduce((s, t) => s + t.monto, 0)) - g.total) <= 0.015) mejor = ts;
    }
    if (mejor) usar([g], mejor);
  }
  if (pendientes().length > 1 && libres.length > 1 && libres.length <= MAX_DEPOSITOS) {
    const sumas = [...subconjuntos(libres, 2)].map(ts => ({ ts, suma: r2(ts.reduce((s, t) => s + t.monto, 0)) }));
    let mejor = null;
    for (const gs of subconjuntos(pendientes(), 2)) {
      if (mejor && gs.length <= mejor.gs.length) continue; // la que explica más grupos
      const total = r2(gs.reduce((s, g) => s + g.total, 0));
      const x = sumas.find(y => Math.abs(y.suma - total) <= 0.015);
      if (x) mejor = { gs, ts: x.ts };
    }
    if (mejor) {
      usar(mejor.gs, mejor.ts);
      for (const g of mejor.gs) g.estimado = true;
    }
  }
  const resto = pendientes();
  // Con un solo grupo pendiente se sabe por descarte; sin depósitos libres, que ninguno se depositó.
  const seguro = resto.length === 1 || !libres.length;
  for (const g of resto) {
    g.partes = _tomar(libres, g.total).partes;
    g.estimado = !seguro;
  }

  // Lo que no alcanzó: primero lo que está en cargos o depósitos sin folio, el resto es faltante.
  const sinCubrir = g => r2(g.total - g.partes.reduce((s, p) => s + p.monto, 0));
  const totalSin = r2([...grupos.values()].reduce((s, g) => s + sinCubrir(g), 0));
  let otroPorRepartir = Math.max(0, r2(totalSin - Math.max(0, Number(diferencia) || 0)));
  const porVenta = new Map();
  for (const g of grupos.values()) {
    const falta = sinCubrir(g);
    g.otro = r2(Math.min(otroPorRepartir, falta));
    otroPorRepartir = r2(otroPorRepartir - g.otro);
    g.faltante = r2(falta - g.otro);
    let orden = g.ventas;
    // ¿Una sola venta por el importe que falta? Es la que no se depositó.
    if (g.faltante > 0.005 && !g.estimado && !g.otro) {
      const cands = g.ventas.filter(v => Math.abs(Number(v.importe) - g.faltante) < 0.015);
      if (cands.length === 1) { [g.sinDeposito] = cands; orden = [...g.ventas.filter(v => v !== cands[0]), cands[0]]; }
    }
    const tramos = g.partes.map(p => ({ ...p }));
    let otro = g.otro;
    for (const v of orden) {
      const t = _tomar(tramos, Number(v.importe));
      const o = r2(Math.min(otro, t.falta));
      otro = r2(otro - o);
      porVenta.set(v, { partes: t.partes, otro: o, faltante: r2(t.falta - o), estimado: g.estimado });
    }
  }
  return { grupos, porVenta };
}

/**
 * Lo que le toca a una póliza por las ventas de la ficha que contiene.
 * @param {object[]} casados `[{v, monto}]`
 * @param {boolean} porVenta true si la ficha es de varios días (sus grupos van en varias pólizas)
 * @returns {{depositos: {dep, monto, grupos: string[]}[], faltante: Map<string, number>, cubierto: number, estimado: boolean}}
 */
function tomarDePlan(plan, casados, porVenta = false) {
  const montos = new Map();
  const faltante = new Map();
  let estimado = false;
  const sumar = (c, partes, falta) => {
    for (const p of partes) {
      const k = String(p.dep.folio);
      const m = montos.get(k) ?? { dep: p.dep, monto: 0, grupos: [] };
      m.monto = r2(m.monto + p.monto);
      if (!m.grupos.includes(c)) m.grupos.push(c);
      montos.set(k, m);
    }
    if (falta > 0.005) faltante.set(c, r2((faltante.get(c) ?? 0) + falta));
  };
  const delDia = new Map();
  for (const { v, monto } of casados) {
    const c = v.concepto ?? '';
    if (GRUPOS_DEL_DIA.has(c) && !porVenta) { delDia.set(c, r2((delDia.get(c) ?? 0) + Number(monto))); continue; }
    const x = plan.porVenta.get(v);
    if (!x) continue;
    if (x.estimado) estimado = true;
    sumar(c, x.partes, x.faltante);
  }
  for (const [c, monto] of delDia) {
    const g = plan.grupos.get(c);
    if (!g) continue;
    if (g.estimado) estimado = true;
    const t = _tomar(g.partes.map(p => ({ ...p })), monto);
    sumar(c, t.partes, Math.min(t.falta, g.faltante));
  }
  const depositos = [...montos.values()];
  return { depositos, faltante, estimado, cubierto: r2(depositos.reduce((s, d) => s + d.monto, 0)) };
}

module.exports = { planFicha, tomarDePlan, nombreGrupo, GRUPOS_DEL_DIA };
