'use strict';
const CFDI = require('../../../visor/models/CFDI');

/**
 * FACTURA CANCELADA en la ficha de efectivo (2026-12-28, pedido del usuario: venta A0-261104704, ficha 12003
 * CEDIS 12-dic, $11,684.49). Kore sigue ligando la venta a su factura A0-261203833 aunque esté cancelada, y la
 * ficha la sumaba como facturada. Antes de marcarla se busca si la venta está facturada en OTRA factura vigente:
 *  1. la copia de Kore del CFDI que trae la remisión en `documentosRelacionados` (individual o global);
 *  2. la que sustituye (relación 04) al UUID cancelado;
 *  3. si no hay, se bajan de Kore las facturas de ayer y hoy y se vuelve a buscar.
 * Con otra factura, la cuenta queda ligada a esa y sigue las reglas de siempre (suma el día en que se timbró).
 * Sin otra, queda sin factura y con `facturaCancelada`: no suma, pero se ve en su propio renglón.
 */
const _s = v => String(v ?? '').trim().toUpperCase();
const _clave = (serie, folio) => `${_s(serie)}-${String(folio ?? '').trim()}`;
const _par = clave => { const i = clave.indexOf('-'); return { serie: clave.slice(0, i), folio: clave.slice(i + 1) }; };
const DIA_MS = 86400000;
// La otra factura casi siempre es posterior; se revisa también un poco antes de la cancelada.
const DIAS_ANTES_CANCELADA = 15;
// Cuánto atrás se buscan ventas con factura cancelada en las fichas guardadas.
const DIAS_FICHAS_GUARDADAS = 120;
const CAMPOS = 'uuid serie folio fecha total receptor global informacionGlobal documentosRelacionados cfdiRelacionados satStatus erpStatus source timbreFiscalDigital.fechaTimbrado';

const _fichas = () => require('./reportes-por-facturar.fichas');

/** Cancelada de verdad: en el SAT, o en Kore sin que el SAT la dé vigente ("Cancelacion Pendiente" no cuenta). */
const _estaCancelada = c => c?.satStatus === 'Cancelado' || (c?.erpStatus === 'Cancelado' && c?.satStatus !== 'Vigente');

/** Facturas de la lista ('SERIE-FOLIO') que están canceladas y sin copia vigente: Map clave → CFDI. */
async function facturasCanceladas(rfc, claves) {
  const unicas = [...new Set(claves)];
  const canceladas = new Map();
  if (!unicas.length) return canceladas;
  const docs = await CFDI.find({ 'emisor.rfc': rfc, tipoDeComprobante: 'I', $or: unicas.map(_par) }).select(CAMPOS).lean();
  const buscadas = new Set(unicas);
  const vigentes = new Set(_fichas()._vigentesPorUuid(docs ?? []).map(([, c]) => _clave(c.serie, c.folio)));
  for (const c of docs ?? []) {
    const k = _clave(c.serie, c.folio);
    if (buscadas.has(k) && !vigentes.has(k) && _estaCancelada(c)) canceladas.set(k, c);
  }
  return canceladas;
}

/**
 * Facturas vigentes que amparan cada remisión, timbradas en el rango: Map remisión → [CFDI] (la más reciente
 * primero). `canceladaDe` (remisión → CFDI cancelado) agrega las que sustituyen a la cancelada.
 */
async function facturasDeRemisiones({ rfc, remisiones, desde, hasta, canceladaDe = new Map() }) {
  const buscadas = new Set(remisiones);
  const mapa = new Map();
  if (!buscadas.size) return mapa;
  const { _vigentesPorUuid, _diaFactura } = _fichas();
  const base = { 'emisor.rfc': rfc, fecha: { $gte: desde, $lte: hasta }, tipoDeComprobante: 'I', source: 'ERP' };
  // Una global cancelada no se sigue por la relación 04: la nueva puede no traer esta remisión.
  const porUuid = new Map();
  for (const [remision, c] of canceladaDe) if (c?.uuid && c.global !== true) porUuid.set(String(c.uuid).toUpperCase(), remision);
  const uuids = [...porUuid.keys()];
  // Dos consultas (no $or): así Mongo usa el índice emisor + fecha en las dos.
  const [conRemision, sustitutas] = await Promise.all([
    CFDI.find({ ...base, 'documentosRelacionados.Folio': { $in: [...buscadas].map(r => _par(r).folio) } }).select(CAMPOS).lean(),
    uuids.length ? CFDI.find({ ...base, 'cfdiRelacionados.uuids': { $in: [...uuids, ...uuids.map(u => u.toLowerCase())] } }).select(CAMPOS).lean() : [],
  ]);
  const agregar = (remision, uuid, c) => {
    if (!mapa.has(remision)) mapa.set(remision, new Map());
    mapa.get(remision).set(uuid, c);
  };
  for (const [uuid, c] of _vigentesPorUuid(conRemision ?? [])) {
    for (const dr of c.documentosRelacionados ?? []) {
      const k = _clave(dr.Serie, dr.Folio);
      if (buscadas.has(k)) agregar(k, uuid, c);
    }
  }
  for (const [uuid, c] of _vigentesPorUuid(sustitutas ?? [])) {
    if (c.documentosRelacionados?.length) continue; // ya se revisó por remisión
    for (const rel of c.cfdiRelacionados ?? []) {
      if (String(rel.tipoRelacion ?? '') !== '04') continue;
      for (const u of rel.uuids ?? []) {
        const remision = porUuid.get(String(u).toUpperCase());
        if (remision) agregar(remision, uuid, c);
      }
    }
  }
  const orden = c => `${_diaFactura(c) ?? ''}|${new Date(c.fecha ?? 0).toISOString()}`;
  return new Map([...mapa].map(([r, m]) => [r, [...m.values()].sort((a, b) => orden(b).localeCompare(orden(a)))]));
}

/** Facturas vigentes por el mismo total que la cancelada y sin remisión: no se ligan solas, solo se avisa. */
async function _mismoImporte(rfc, cancelada) {
  if (cancelada.global === true || !(Number(cancelada.total) > 0) || !cancelada.fecha) return [];
  const docs = await CFDI.find({
    'emisor.rfc': rfc, tipoDeComprobante: 'I', source: 'ERP', total: cancelada.total, serie: _s(cancelada.serie),
    fecha: { $gte: new Date(new Date(cancelada.fecha).getTime() - DIA_MS) },
  }).select(CAMPOS).lean();
  return _fichas()._vigentesPorUuid(docs ?? [])
    .filter(([, c]) => Number(c.total) === Number(cancelada.total) && !c.documentosRelacionados?.length)
    .map(([, c]) => _clave(c.serie, c.folio));
}

/**
 * Revisa las cuentas de Kore cuya factura está cancelada. Regresa copias: ligadas a la otra factura vigente
 * (`facturaCanceladaPrevia`) o sin factura (`facturaCancelada: { folio, uuid, posibles }`). Las demás, igual.
 * `rango` = { desde, hasta } fijo (cobros de días anteriores: solo interesa la timbrada ese día).
 */
async function resolverCanceladas({ rfc, cuentas, asegurarRecientes = null, rango = null }) {
  const lista = cuentas ?? [];
  const conFactura = lista.filter(c => c.serieFactura && c.serieVenta && c.folioVenta);
  const canceladas = await facturasCanceladas(rfc, conFactura.map(c => _clave(c.serieFactura, c.folioFactura)));
  if (!canceladas.size) return lista;
  const canceladaDe = new Map();
  let desde = Infinity;
  for (const c of conFactura) {
    const cancelada = canceladas.get(_clave(c.serieFactura, c.folioFactura));
    if (!cancelada) continue;
    canceladaDe.set(_clave(c.serieVenta, c.folioVenta), cancelada);
    const porFactura = new Date(cancelada.fecha ?? Date.now()).getTime() - DIAS_ANTES_CANCELADA * DIA_MS;
    const porVenta = c.fechaCreacion ? new Date(c.fechaCreacion).getTime() - DIA_MS : 0;
    desde = Math.min(desde, Math.max(porFactura, porVenta));
  }
  const manana = new Date(Date.now() + DIA_MS);
  const otras = await facturasDeRemisiones({
    rfc, remisiones: [...canceladaDe.keys()], canceladaDe,
    desde: rango?.desde ?? new Date(desde), hasta: rango?.hasta ?? manana,
  });
  const faltan = [...canceladaDe.keys()].filter(r => !otras.has(r));
  if (faltan.length && asegurarRecientes && await asegurarRecientes()) {
    const nuevas = await facturasDeRemisiones({
      rfc, remisiones: faltan, canceladaDe: new Map(faltan.map(r => [r, canceladaDe.get(r)])),
      desde: new Date(Date.now() - 3 * DIA_MS), hasta: manana,
    });
    for (const [r, fs] of nuevas) otras.set(r, fs);
  }
  const posibles = new Map();
  if (!rango) for (const r of faltan) if (!otras.has(r)) posibles.set(r, await _mismoImporte(rfc, canceladaDe.get(r)));
  return lista.map(c => {
    const remision = _clave(c.serieVenta, c.folioVenta);
    const factura = _clave(c.serieFactura, c.folioFactura);
    if (!c.serieFactura || !canceladas.has(factura) || !canceladaDe.has(remision)) return c;
    const otra = otras.get(remision)?.[0];
    if (otra) return { ...c, serieFactura: _s(otra.serie), folioFactura: String(otra.folio ?? '').trim(), facturaCanceladaPrevia: factura };
    return {
      ...c, serieFactura: null, folioFactura: null,
      facturaCancelada: { folio: factura, uuid: String(canceladas.get(factura).uuid ?? '').toUpperCase() || null, posibles: posibles.get(remision) ?? [] },
    };
  });
}

/**
 * Ventas que quedaron como FACTURA CANCELADA en una ficha guardada vigente de esta caja y se volvieron a
 * facturar `dia`: cuentas con el cobro de ese renglón, para sumarlas hoy con el día en que se cobraron. Hace
 * falta porque a Kore solo se le piden los cobros de los últimos 15 días (la 12003 es del 12-dic).
 */
async function canceladasRefacturadasHoy({ rfc, serie, dia }) {
  const FichaEfectivo = require('./FichaEfectivo.model');
  const { _diaFactura } = _fichas();
  const limite = new Date(new Date(`${dia}T00:00:00Z`).getTime() - DIAS_FICHAS_GUARDADAS * DIA_MS).toISOString().slice(0, 10);
  const docs = await FichaEfectivo.find({ rfc, estado: 'vigente', 'detalle.concepto': 'facturaCancelada' }).select('detalle').lean();
  const pendientes = new Map();
  for (const f of docs ?? []) for (const d of f.detalle ?? []) {
    if (d.concepto !== 'facturaCancelada' || _s(d.serie) !== _s(serie) || !(d.dia < dia && d.dia >= limite) || !d.remision || !d.cobro) continue;
    pendientes.set(`${d.remision}|${d.cobro}`, d);
  }
  if (!pendientes.size) return [];
  const t = new Date(`${dia}T00:00:00Z`).getTime();
  const facturas = await facturasDeRemisiones({
    rfc, remisiones: [...pendientes.values()].map(d => d.remision),
    canceladaDe: new Map([...pendientes.values()].map(d => [d.remision, { uuid: d.facturaCanceladaUuid }])),
    desde: new Date(t - DIA_MS), hasta: new Date(t + 2 * DIA_MS),
  });
  const salida = [];
  for (const d of pendientes.values()) {
    const f = facturas.get(d.remision)?.find(x => _diaFactura(x) === dia);
    if (!f) continue;
    const venta = _par(d.remision);
    const cobro = _par(d.cobro);
    salida.push({
      serieVenta: venta.serie, folioVenta: venta.folio, serieFactura: _s(f.serie), folioFactura: String(f.folio ?? '').trim(),
      fechaCreacion: d.remisionCreada ?? d.fecha,
      cobros: [{ serieOrigen: cobro.serie, folioOrigen: cobro.folio, claveCentro: _s(serie), fecha: d.fecha, monto: -d.importe,
        formasPago: [{ claveSat: '01', nombre: 'EFECTIVO', monto: d.importe }] }],
    });
  }
  return salida;
}

/** Aviso de cada venta con la factura cancelada (no impide guardar la ficha). */
function avisoCancelada(d, posibles = []) {
  const importe = Number(d.importe || 0).toLocaleString('es-MX', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  return `FACTURA CANCELADA: la venta ${d.remision} (cobro ${d.cobro}, $${importe} en efectivo) tenía la factura ${d.facturaCanceladaFolio}, está cancelada y no se encontró otra factura vigente. No suma en el total a depositar: aclara dónde está el efectivo o si se vuelve a facturar.${
    posibles.length ? ` Hay otra factura por el mismo importe (${posibles.join(', ')}) sin remisión: revisa si es de esta venta.` : ''}`;
}

module.exports = { resolverCanceladas, facturasCanceladas, facturasDeRemisiones, canceladasRefacturadasHoy, avisoCancelada, _estaCancelada };
