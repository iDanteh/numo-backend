'use strict';

/**
 * posibles-proveedores.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Reportes › Cuentas y clientes › Posibles proveedores (2026-12-16, pedido del usuario).
 *
 * Depósitos sin identificar (No identificados / Por conciliar) que no son cobro a un cliente
 * sino dinero que nos regresa un PROVEEDOR: cuadran con notas de crédito (CFDI de egreso, tipo E)
 * de los CFDI RECIBIDOS — las que el proveedor nos emitió —, una sola o la suma de 2–3 del mismo
 * proveedor, de hasta 30 días antes del depósito.
 *   • VALVULAS URREA: bonificación por pronto pago. Le pagamos antes de tiempo, emite la nota con
 *     "Fecha de pago" = día de nuestro pago y unos días después nos transfiere el importe (SPEI de
 *     CITI "CAR CMERCIALIZADORA"); 34 de 40 depósitos así cuadran con sus notas.
 *   • T A 2000: "T A DEV SALDO" = nota "Devolución de saldo" de una factura que le pagamos de más.
 *
 * Solo el monto no basta (muchas notas chicas suman cualquier cosa), así que se muestra únicamente
 * con algo más que lo respalde:
 *   1. el nombre del proveedor en el concepto del banco o en el estado de cuenta en PDF;
 *   2. el mismo tipo de depósito (concepto con los números quitados) ya cuadró con notas de ese
 *      proveedor ≥ 3 veces y en al menos la mitad de los depósitos así;
 *   3. el concepto dice devolución / reembolso / bonificación y cuadra exacto con UNA nota.
 * Solo lectura: la identificación se sigue haciendo en Bancos.
 */

const RFC_EMPRESA = process.env.EMPRESA_RFC || 'CCO011113663';
const TOL = 0.025;           // diferencia máxima (Urrea redondea 1–2 centavos)
const DIAS_ANTES = 30;
const MIN_PATRON = 3;
const MIN_PROPORCION = 0.5; // y al menos la mitad de esos depósitos ("6 de 145" es casualidad)
const CACHE_MS = 10 * 60 * 1000;
const STATUS_PENDIENTE = ['no_identificado', 'nuevo', 'reclasificado'];
const RE_EFECTIVO = /DEPOSITO EN EFECTIVO|PRACTICAJA|EFECTIVO/i;
const RE_DEVOLUCION = /\bDEV\b|DEVOL|REEMB|BONIF|REINTEGR|SALDO A FAVOR|NOTA DE CREDITO|NOTA CREDITO/i;
const PALABRAS_COMUNES = new Set(('GRUPO COMERCIAL COMERCIALIZADORA DISTRIBUIDORA INDUSTRIAS INDUSTRIAL SOCIEDAD MEXICO MEXICANA '
  + 'CAPITAL VARIABLE SERVICIOS INTERNACIONAL NACIONAL PRODUCTOS TUBOS CONEXIONES').split(' '));

let _cache = null;

const _r2 = n => Math.round(n * 100) / 100;
const _sinAcentos = s => String(s ?? '').normalize('NFD').replace(/[̀-ͯ]/g, '').toUpperCase();

/** Concepto sin números: "SPEI RECIBIDOCITI MEXICO / 0196261390 124 0149637 CAR…" → "SPEI RECIBIDOCITI MEXICO / # # # CAR…". */
function firma(concepto) {
  return _sinAcentos(concepto).replace(/\d+/g, '#').replace(/\s+/g, ' ').trim();
}

/** Palabra que distingue al proveedor (para buscarla en el concepto del banco): "VALVULAS URREA" → "URREA". */
function palabrasProveedor(nombre) {
  return _sinAcentos(nombre).replace(/[^A-Z0-9 ]/g, ' ').split(/\s+/)
    .filter(w => w.length >= 5 && !PALABRAS_COMUNES.has(w));
}

/**
 * Notas (ya filtradas al proveedor y a la ventana) que suman el monto: una, dos o tres.
 * Devuelve la combinación con menos notas, o null.
 */
function combinacion(notas, monto, tol = TOL) {
  const c = notas.filter(n => n.total <= monto + tol);
  const uno = c.find(n => Math.abs(n.total - monto) < tol);
  if (uno) return [uno];
  for (let i = 0; i < c.length; i++) for (let j = i + 1; j < c.length; j++) {
    if (Math.abs(c[i].total + c[j].total - monto) < tol) return [c[i], c[j]];
  }
  if (c.length > 60) return null;
  for (let i = 0; i < c.length; i++) for (let j = i + 1; j < c.length; j++) {
    const s = c[i].total + c[j].total;
    if (s > monto + tol) continue;
    for (let k = j + 1; k < c.length; k++) if (Math.abs(s + c[k].total - monto) < tol) return [c[i], c[j], c[k]];
  }
  return null;
}

function _enVentana(notas, fecha) {
  const f = new Date(fecha).getTime();
  return notas.filter(n => n.t <= f + 864e5 && n.t >= f - DIAS_ANTES * 864e5);
}

async function posiblesProveedores({ refrescar = false } = {}) {
  if (!refrescar && _cache && Date.now() - _cache.en < CACHE_MS) return _cache.datos;
  const BankMovement = require('../banks/BankMovement.model');
  const CFDI = require('../../../visor/models/CFDI');
  const inicio = Date.now();

  const pend = (await BankMovement.find({ deposito: { $gt: 0 }, isActive: { $ne: false }, status: { $in: STATUS_PENDIENTE } })
    .select('banco fecha deposito concepto folio numeroAutorizacion status ordenantePdf').lean())
    .filter(m => !RE_EFECTIVO.test(m.concepto ?? ''));
  if (!pend.length) return _guardar({ depositos: [], total: 0, revisados: 0 }, inicio);
  const desde = new Date(Math.min(...pend.map(m => new Date(m.fecha).getTime())) - (DIAS_ANTES + 1) * 864e5);

  const notas = await _notasRecibidas(CFDI, { fecha: { $gte: desde } });
  const porProv = new Map();
  for (const n of notas) {
    if (!porProv.has(n.rfc)) porProv.set(n.rfc, []);
    porProv.get(n.rfc).push(n);
  }

  // 1) Coincidencias por monto
  const cand = [];
  for (const m of pend) {
    for (const [rfc, ns] of porProv) {
      const comb = combinacion(_enVentana(ns, m.fecha), m.deposito);
      if (comb) cand.push({ m, rfc, nombre: comb[0].nombre, comb });
    }
  }

  // 2) Lo que lo respalda
  const patrones = new Map(); // `${banco}|${firma}|${rfc}` → veces que ese tipo de depósito cuadró con notas del proveedor
  const lista = [];
  for (const c of cand) {
    const { m, rfc, comb } = c;
    const motivos = [];
    const texto = _sinAcentos(`${m.concepto ?? ''} ${m.ordenantePdf?.nombre ?? ''}`);
    const pal = palabrasProveedor(c.nombre).find(w => texto.includes(w));
    if (pal) motivos.push(m.ordenantePdf?.nombre && _sinAcentos(m.ordenantePdf.nombre).includes(pal)
      ? `El estado de cuenta dice que pagó ${m.ordenantePdf.nombre}`
      : `El concepto del banco menciona "${pal}"`);
    const fm = firma(m.concepto);
    if (fm.replace(/[#\s/]/g, '').length >= 8) {
      const k = `${m.banco}|${fm}|${rfc}`;
      if (!patrones.has(k)) patrones.set(k, await _vecesPatron(BankMovement, CFDI, m, fm, rfc));
      const p = patrones.get(k);
      if (p.veces >= MIN_PATRON && p.veces >= p.total * MIN_PROPORCION) motivos.push(`Este mismo tipo de depósito ya cuadró ${p.veces} de ${p.total} veces con notas de crédito de este proveedor`);
    }
    const suma = _r2(comb.reduce((a, n) => a + n.total, 0));
    const dif = _r2(m.deposito - suma);
    if (comb.length === 1 && Math.abs(dif) < 0.005 && RE_DEVOLUCION.test(m.concepto ?? '')) {
      motivos.push('El concepto del banco dice devolución / reembolso y cuadra exacto con una nota');
    }
    if (!motivos.length) continue;
    lista.push({
      id: String(m._id), banco: m.banco, fecha: m.fecha, folio: m.folio ?? null, numeroAutorizacion: m.numeroAutorizacion ?? null,
      deposito: m.deposito, status: m.status, concepto: m.concepto ?? '',
      ordenante: m.ordenantePdf?.nombre ?? null,
      proveedor: { rfc, nombre: c.nombre },
      notas: comb.map(n => ({ uuid: n.uuid, serie: n.serie, folio: n.folio, fecha: n.fecha, total: n.total, concepto: n.concepto, relacionadas: n.relacionadas })),
      sumaNotas: suma, dif, motivos,
      confianza: motivos.some(x => !x.startsWith('El concepto del banco dice devolución')) ? 'alta' : 'media',
    });
  }
  // Un depósito con más de un proveedor posible: se quedan todos (se marcan)
  const veces = new Map();
  for (const d of lista) veces.set(d.id, (veces.get(d.id) ?? 0) + 1);
  for (const d of lista) d.varios = veces.get(d.id) > 1;
  lista.sort((a, b) => new Date(b.fecha) - new Date(a.fecha));
  return _guardar({ depositos: lista, total: _r2(lista.reduce((a, d) => a + (d.varios ? 0 : d.deposito), 0)), revisados: pend.length }, inicio);
}

function _guardar(datos, inicio) {
  datos.calculadoEn = new Date();
  datos.segundos = Math.round((Date.now() - inicio) / 1000);
  _cache = { en: Date.now(), datos };
  return datos;
}

async function _notasRecibidas(CFDI, extra = {}) {
  const docs = await CFDI.find({
    source: 'SAT', tipoDeComprobante: 'E', 'receptor.rfc': RFC_EMPRESA, 'emisor.rfc': { $ne: RFC_EMPRESA },
    satStatus: 'Vigente', total: { $gt: 0 }, ...extra,
  }).select('uuid serie folio fecha total emisor.rfc emisor.nombre conceptos.descripcion cfdiRelacionados').lean();
  return docs.map(d => ({
    uuid: d.uuid, serie: d.serie ?? '', folio: d.folio ?? '', fecha: d.fecha, t: new Date(d.fecha).getTime(), total: d.total,
    rfc: d.emisor?.rfc, nombre: d.emisor?.nombre ?? d.emisor?.rfc,
    concepto: (d.conceptos ?? []).map(c => c.descripcion).filter(Boolean)[0]?.slice(0, 200) ?? '',
    relacionadas: (d.cfdiRelacionados ?? []).map(r => ({ tipoRelacion: r.tipoRelacion, uuids: r.uuids ?? [] })),
  }));
}

/** ¿Cuántos depósitos (de cualquier estatus) con el mismo tipo de concepto cuadraron con notas de ese proveedor? */
async function _vecesPatron(BankMovement, CFDI, m, fm, rfc) {
  const re = new RegExp(`^${fm.split('#').map(p => p.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('\\d+')}$`, 'i');
  // Texto antes del primer número ("SPEI RECIBIDOCITI MEXICO / "): acota la búsqueda sin cortarla.
  const prefijo = String(m.concepto ?? '').split(/\d/)[0].replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const otros = (await BankMovement.find({ banco: m.banco, deposito: { $gt: 0 }, isActive: { $ne: false }, concepto: new RegExp(`^${prefijo}`) })
    .select('fecha deposito concepto').limit(20000).lean())
    .filter(x => String(x._id) !== String(m._id) && re.test(_sinAcentos(x.concepto).replace(/\s+/g, ' ').trim()));
  if (!otros.length) return { veces: 0, total: 0 };
  const ns = await _notasRecibidas(CFDI, { 'emisor.rfc': rfc });
  let veces = 0;
  for (const x of otros) if (combinacion(_enVentana(ns, x.fecha), x.deposito)) veces++;
  return { veces, total: otros.length };
}

/**
 * Detalle de un CFDI (nota de crédito o factura) para la ventana flotante (2026-12-16, pedido del
 * usuario): datos, conceptos, CFDI a los que se relaciona y los que lo relacionan. Solo CFDI donde
 * la empresa es emisor o receptor. Prefiere la copia del SAT.
 */
async function detalleCfdi(uuid) {
  const CFDI = require('../../../visor/models/CFDI');
  const u = String(uuid ?? '').trim().toUpperCase();
  if (!/^[0-9A-F-]{36}$/.test(u)) return null;
  const empresa = { $or: [{ 'emisor.rfc': RFC_EMPRESA }, { 'receptor.rfc': RFC_EMPRESA }] };
  const docs = await CFDI.find({ uuid: u, ...empresa })
    .select('uuid source serie folio fecha tipoDeComprobante subTotal descuento total moneda tipoCambio metodoPago formaPago '
      + 'condicionesDePago lugarExpedicion emisor receptor conceptos impuestos cfdiRelacionados satStatus erpStatus timbreFiscalDigital.fechaTimbrado')
    .lean();
  const d = docs.find(x => x.source === 'SAT') ?? docs[0];
  if (!d) return null;
  const resumen = x => ({ uuid: x.uuid, serie: x.serie ?? '', folio: x.folio ?? '', fecha: x.fecha, tipo: x.tipoDeComprobante, total: x.total,
    emisor: x.emisor?.nombre ?? x.emisor?.rfc, receptor: x.receptor?.nombre ?? x.receptor?.rfc, satStatus: x.satStatus ?? null });
  const relUuids = [...new Set((d.cfdiRelacionados ?? []).flatMap(r => (r.uuids ?? []).map(x => String(x).toUpperCase())))];
  const rel = relUuids.length ? await CFDI.find({ uuid: { $in: relUuids }, ...empresa })
    .select('uuid source serie folio fecha tipoDeComprobante total emisor.nombre emisor.rfc receptor.nombre receptor.rfc satStatus').lean() : [];
  const porUuid = new Map();
  for (const x of rel) if (!porUuid.has(x.uuid) || x.source === 'SAT') porUuid.set(x.uuid, x);
  // Mismo emisor y receptor y fecha posterior: usa el índice emisor.rfc+fecha (sin él recorre toda la colección).
  const loRelacionan = await CFDI.find({ 'emisor.rfc': d.emisor?.rfc, 'receptor.rfc': d.receptor?.rfc, fecha: { $gte: d.fecha },
    'cfdiRelacionados.uuids': { $in: [u, u.toLowerCase()] } })
    .select('uuid source serie folio fecha tipoDeComprobante total emisor.nombre emisor.rfc receptor.nombre receptor.rfc satStatus cfdiRelacionados').limit(60).lean();
  const unicos = new Map();
  for (const x of loRelacionan) if (!unicos.has(x.uuid) || x.source === 'SAT') unicos.set(x.uuid, x);
  return {
    uuid: d.uuid, serie: d.serie ?? '', folio: d.folio ?? '', fecha: d.fecha, fechaTimbrado: d.timbreFiscalDigital?.fechaTimbrado ?? null,
    tipo: d.tipoDeComprobante, recibido: d.receptor?.rfc === RFC_EMPRESA,
    emisor: { rfc: d.emisor?.rfc, nombre: d.emisor?.nombre ?? null, regimenFiscal: d.emisor?.regimenFiscal ?? null },
    receptor: { rfc: d.receptor?.rfc, nombre: d.receptor?.nombre ?? null, usoCFDI: d.receptor?.usoCFDI ?? null },
    subTotal: d.subTotal, descuento: d.descuento ?? 0, total: d.total, moneda: d.moneda ?? 'MXN', tipoCambio: d.tipoCambio ?? 1,
    iva: d.impuestos?.totalImpuestosTrasladados ?? 0, retenciones: d.impuestos?.totalImpuestosRetenidos ?? 0,
    metodoPago: d.metodoPago ?? null, formaPago: d.formaPago ?? null, condicionesDePago: d.condicionesDePago ?? null, lugarExpedicion: d.lugarExpedicion ?? null,
    satStatus: d.satStatus ?? null, erpStatus: d.erpStatus ?? null,
    conceptos: (d.conceptos ?? []).slice(0, 200).map(c => ({ cantidad: c.cantidad, claveProdServ: c.claveProdServ, noIdentificacion: c.noIdentificacion ?? null,
      unidad: c.unidad ?? c.claveUnidad ?? null, descripcion: c.descripcion, valorUnitario: c.valorUnitario, importe: c.importe, descuento: c.descuento ?? 0 })),
    totalConceptos: (d.conceptos ?? []).length,
    relacionados: (d.cfdiRelacionados ?? []).map(r => ({ tipoRelacion: r.tipoRelacion,
      cfdis: (r.uuids ?? []).map(x => { const y = porUuid.get(String(x).toUpperCase()); return y ? resumen(y) : { uuid: String(x).toUpperCase(), noEncontrado: true }; }) })),
    loRelacionan: [...unicos.values()].map(x => ({ ...resumen(x),
      tipoRelacion: (x.cfdiRelacionados ?? []).find(r => (r.uuids ?? []).some(y => String(y).toUpperCase() === u))?.tipoRelacion ?? null })),
  };
}

module.exports = { posiblesProveedores, detalleCfdi, firma, palabrasProveedor, combinacion };
