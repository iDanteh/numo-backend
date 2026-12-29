'use strict';

/**
 * Venta sugerida SOLO por el importe (2026-12-29, pedido del usuario: BBVA 067722 "monomandos"
 * $723,106.37 = saldo de G1-261200016, y ningún dato del depósito decía de quién era).
 * Para depósitos sin cliente probable: si UNA sola cuenta pendiente de TODO Kore tiene ese saldo
 * exacto, se sugiere. Es solo una pista ("ojo, solo debe sugerirlo"): no liga, no toca Bancos y no
 * enseña rastro de cuentas. Ante cualquier duda (dos ventas, dos depósitos iguales, Kore
 * incompleto) no se sugiere nada.
 */

const TIPO = 'importe_unico';
// Al centavo: con ±5 centavos las coincidencias por casualidad subían de 0.27 % a 2.1 % (medido con
// 29,103 depósitos de ene–jul contra 5,007 cuentas pendientes de oct–dic).
const MIN_IMPORTE = 100;
const MESES = 6;
const VENTANA_DIAS = 30; // Kore no acepta rangos de más de 31 días
const TTL = 10 * 60 * 1000;

const _cent = n => Math.round((Number(n) || 0) * 100);
const _r2 = n => _cent(n) / 100;

/** Depósitos que pueden llevar esta sugerencia: de cliente, sin cliente probable y sin nada ligado. */
const aplica = d => !d.candidatos?.length && d.clase === 'cliente' && !d.yaLigado;

const _folio = (s, f) => (s && f ? `${String(s).trim()}-${String(f).trim()}` : null);

/** Cuenta cruda de Kore → lo que guarda la venta sugerida. */
function _cuenta(c) {
  return {
    id: String(c.id ?? _folio(c.serieExterna, c.folioExterno)),
    remision: _folio(c.serieExterna, c.folioExterno), factura: _folio(c.serieFactura, c.folioFactura),
    folioFiscal: c.folioFiscal || null, fecha: c.fechaCreacion ? String(c.fechaCreacion) : null,
    total: _r2(c.total), saldo: _r2(c.saldoActual), almacen: c.almacen ?? null,
    cliente: String(c.nombrePersona ?? '').trim().replace(/\s+/g, ' ') || null,
  };
}

/**
 * @param {{id, monto, fecha}[]} depositos los que buscan venta
 * @param {{id, monto}[]} todos todos los depósitos sin identificar (para ver si otro trae el mismo importe)
 * @param {object[]} cuentas cuentas con saldo de todos los clientes
 * @returns {Map<string, object>} id del depósito → su única cuenta
 */
function emparejar(depositos, todos, cuentas) {
  const out = new Map();
  const porSaldo = new Map();
  for (const c of cuentas) {
    const k = _cent(c.saldo);
    if (!porSaldo.has(k)) porSaldo.set(k, []);
    porSaldo.get(k).push(c);
  }
  const veces = new Map();
  for (const d of todos) veces.set(_cent(d.monto), (veces.get(_cent(d.monto)) ?? 0) + 1);
  for (const d of depositos) {
    const k = _cent(d.monto);
    if (k < MIN_IMPORTE * 100) continue;
    const posibles = porSaldo.get(k) ?? [];
    if (posibles.length !== 1) continue;
    // Otro depósito sin identificar con el mismo importe: no se sabe cuál de los dos la pagó.
    if (veces.get(k) > 1) continue;
    // La venta tiene que existir ya el día del depósito.
    const creada = posibles[0].fecha ? new Date(posibles[0].fecha).getTime() : NaN;
    if (!(creada <= new Date(d.fecha).getTime() + 86400000)) continue;
    out.set(d.id, posibles[0]);
  }
  return out;
}

let _cache = null;

/**
 * Cuentas con saldo de TODOS los clientes (6 meses), una ventana a la vez para no saturar Kore.
 * Lanza si falla una sola: con la lista incompleta, "la única" podría no serlo.
 */
async function cuentasConSaldo() {
  if (_cache && Date.now() - _cache.en < TTL) return _cache.cuentas;
  const { sincronizarCuentasPendientes } = require('../erp/erp-sync.service');
  const hoy = Date.now();
  const vistas = new Map();
  for (let v = 0; v < MESES; v++) {
    const hasta = hoy - v * VENTANA_DIAS * 86400000;
    const dia = ms => new Date(ms).toISOString().slice(0, 10);
    const { raw } = await sincronizarCuentasPendientes({
      fechaDesde: `${dia(hasta - (VENTANA_DIAS - 1) * 86400000)}T00:00:00-06:00`, fechaHasta: `${dia(hasta)}T23:59:59-06:00`, estadoCobro: 'pendiente',
    });
    // Un mes reciente sin NINGUNA cuenta pendiente no existe: Kore contestó mal.
    if (!raw?.length && v < 2) throw new Error('Kore no devolvió cuentas pendientes recientes');
    for (const c of raw ?? []) if (Number(c.saldoActual) > 0.009) { const x = _cuenta(c); vistas.set(x.id, x); }
  }
  _cache = { en: Date.now(), cuentas: [...vistas.values()] };
  return _cache.cuentas;
}

/** Operación para guardar el resultado (con o sin venta). `porImporte` la distingue de las de un cliente probable. */
function op(d, monto, cuenta) {
  return { updateOne: { filter: { movId: d.id }, update: { $set: {
    deposito: monto, rfc: null, nombre: cuenta?.cliente ?? null, tipo: cuenta ? TIPO : null, porImporte: true,
    cuentas: cuenta ? [{ id: cuenta.id, remision: cuenta.remision, factura: cuenta.factura, fecha: cuenta.fecha,
      total: cuenta.total, saldo: cuenta.saldo, almacen: cuenta.almacen, conDescuento: null }] : [],
    aproximadas: [], alternativas: 0, plataforma: null, advertencia: null, sinPendientes: false, calculadoEn: new Date(),
  } }, upsert: true } };
}

/**
 * Al abrir el depósito: ¿la venta sugerida sigue pendiente con ese saldo? Pregunta a Kore solo por ella.
 * Lanza si Kore no responde (la pantalla lo avisa y deja la última guardada).
 */
async function siguePendiente(cuenta, monto) {
  const [, serie, folio] = /^([^-]+)-(.+)$/.exec(cuenta?.remision ?? '') ?? [];
  if (!serie) return false;
  const { obtenerCuentaPorSerieFolio } = require('../erp/erp-sync.service');
  const k = await obtenerCuentaPorSerieFolio({ serie, folio });
  return !!k && _cent(k.saldoActual) === _cent(monto);
}

module.exports = { TIPO, aplica, emparejar, cuentasConSaldo, op, siguePendiente, _cuenta, _limpiarCache: () => { _cache = null; } };
