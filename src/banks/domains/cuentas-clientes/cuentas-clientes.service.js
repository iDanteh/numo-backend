'use strict';

/**
 * cuentas-clientes.service.js — Reportes › Cuentas y clientes (2026-12-10, pedido del usuario)
 * ─────────────────────────────────────────────────────────────────────────────
 * 1) reconstruir(): rastro cuenta → cliente con TODOS los depósitos ya ligados a
 *    facturas (erpLinks[].folioFiscal → receptor de la factura). Upsert, nunca borra.
 * 2) listar(): cuentas / CLABEs / emisores y los clientes que han pagado desde ahí.
 * 3) sugerencias(): depósitos NO identificados cuya huella ya pagó a algún cliente.
 * 4) pendientesCliente(): cuentas por cobrar con saldo en Kore de ese cliente
 *    (decisión del usuario: "Kore (saldo real)"). Solo sugiere — la liga se sigue
 *    haciendo en Bancos.
 */

const OrdenanteCliente = require('./OrdenanteCliente.model');
const { extraerHuella, mismoCliente, palabraBusqueda } = require('./huella-ordenante');
const { BadRequestError } = require('../../shared/errors/AppError');

const RFC_PUBLICO_GENERAL = 'XAXX010101000';
const MAX_FACTURAS = 30;
const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;

let _reconstruyendo = null;

/** Rastro completo desde los depósitos ligados. Una sola corrida a la vez. */
function reconstruir() {
  if (!_reconstruyendo) _reconstruyendo = _reconstruir().finally(() => { _reconstruyendo = null; });
  return _reconstruyendo;
}

async function _reconstruir() {
  const BankMovement = require('../banks/BankMovement.model');
  const CFDI = require('../../../visor/models/CFDI');
  const inicio = Date.now();

  // clave → { huella, banco, porUuid: Map(uuid → [{ movId, fecha, deposito, factura }]) }
  const porClave = new Map();
  let movimientos = 0;
  const cursor = BankMovement.find(
    { deposito: { $gt: 0 }, 'erpLinks.folioFiscal': { $nin: [null, ''] } },
    { banco: 1, concepto: 1, fecha: 1, deposito: 1, 'erpLinks.folioFiscal': 1, 'erpLinks.serie': 1, 'erpLinks.folioExterno': 1 },
  ).lean().cursor();
  for await (const m of cursor) {
    const h = extraerHuella(m.banco, m.concepto);
    if (!h) continue;
    movimientos++;
    if (!porClave.has(h.clave)) porClave.set(h.clave, { huella: h, banco: m.banco, links: [] });
    const g = porClave.get(h.clave);
    for (const l of m.erpLinks ?? []) {
      if (!l.folioFiscal) continue;
      g.links.push({ uuid: String(l.folioFiscal).toUpperCase(), movId: String(m._id), fecha: m.fecha, deposito: Number(m.deposito) || 0,
        factura: l.serie && l.folioExterno ? `${l.serie}-${l.folioExterno}` : null });
    }
  }

  // Receptor de cada factura (vigente o no: el rastro es de quién pagó).
  const uuids = [...new Set([...porClave.values()].flatMap(g => g.links.map(l => l.uuid)))];
  const receptor = new Map();
  for (let i = 0; i < uuids.length; i += 2000) {
    const lote = uuids.slice(i, i + 2000);
    const docs = await CFDI.find({ uuid: { $in: [...lote, ...lote.map(u => u.toLowerCase())] }, tipoDeComprobante: 'I' })
      .select('uuid serie folio receptor.rfc receptor.nombre').lean();
    for (const c of docs) {
      const rfc = String(c.receptor?.rfc ?? '').trim().toUpperCase();
      if (!rfc || rfc === RFC_PUBLICO_GENERAL) continue;
      receptor.set(String(c.uuid).toUpperCase(), { rfc, nombre: c.receptor?.nombre ?? null, factura: c.serie && c.folio ? `${c.serie}-${c.folio}` : null });
    }
  }

  const ahora = new Date();
  const ops = [];
  for (const [clave, g] of porClave) {
    const porRfc = new Map();
    for (const l of g.links) {
      const r = receptor.get(l.uuid);
      if (!r) continue;
      if (!porRfc.has(r.rfc)) porRfc.set(r.rfc, { nombre: r.nombre, movs: new Map(), facturas: new Map() });
      const x = porRfc.get(r.rfc);
      x.movs.set(l.movId, { fecha: l.fecha, deposito: l.deposito });
      const f = r.factura || l.factura;
      if (f) x.facturas.set(f, l.fecha);
    }
    for (const [rfc, x] of porRfc) {
      const movs = [...x.movs.values()];
      const fechas = movs.map(m => new Date(m.fecha).getTime()).filter(Number.isFinite);
      ops.push({ updateOne: {
        filter: { clave, rfc },
        update: { $set: {
          tipo: g.huella.tipo, valor: g.huella.valor, banco: g.banco, nombre: x.nombre,
          depositos: movs.length, total: _r2(movs.reduce((s, m) => s + m.deposito, 0)),
          primerPago: fechas.length ? new Date(Math.min(...fechas)) : null,
          ultimoPago: fechas.length ? new Date(Math.max(...fechas)) : null,
          facturas: [...x.facturas.entries()].sort((a, b) => new Date(b[1]) - new Date(a[1])).slice(0, MAX_FACTURAS).map(([f]) => f),
          actualizadoEn: ahora,
        } },
        upsert: true,
      } });
    }
  }
  for (let i = 0; i < ops.length; i += 1000) await OrdenanteCliente.bulkWrite(ops.slice(i, i + 1000), { ordered: false });
  return { movimientos, huellas: porClave.size, relaciones: ops.length, segundos: Math.round((Date.now() - inicio) / 1000), actualizadoEn: ahora };
}

/** Cuentas / CLABEs / emisores con sus clientes. `q`: cuenta, CLABE, nombre o RFC. */
async function listar({ q, tipo, limite = 200 } = {}) {
  const filtro = {};
  if (tipo) filtro.tipo = tipo;
  const texto = String(q ?? '').trim();
  if (texto) {
    const re = new RegExp(texto.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'i');
    filtro.$or = [{ valor: re }, { nombre: re }, { rfc: re }];
  }
  const docs = await OrdenanteCliente.find(filtro).sort({ ultimoPago: -1 }).limit(5000).lean();
  const grupos = new Map();
  for (const d of docs) {
    if (!grupos.has(d.clave)) grupos.set(d.clave, { clave: d.clave, tipo: d.tipo, valor: d.valor, banco: d.banco, ultimoPago: d.ultimoPago, clientes: [] });
    const g = grupos.get(d.clave);
    g.clientes.push({ rfc: d.rfc, nombre: d.nombre, depositos: d.depositos, total: d.total, primerPago: d.primerPago, ultimoPago: d.ultimoPago, facturas: d.facturas });
    if (d.ultimoPago && (!g.ultimoPago || d.ultimoPago > g.ultimoPago)) g.ultimoPago = d.ultimoPago;
  }
  const lista = [...grupos.values()];
  for (const g of lista) g.clientes.sort((a, b) => b.depositos - a.depositos);
  const tope = Math.min(Number(limite) || 200, 1000);
  const ultima = await OrdenanteCliente.findOne().sort({ actualizadoEn: -1 }).select('actualizadoEn').lean();
  return { total: lista.length, cuentas: lista.slice(0, tope), actualizadoEn: ultima?.actualizadoEn ?? null };
}

/** Depósitos no identificados cuya cuenta / CLABE / emisor ya pagó a algún cliente. */
async function sugerencias({ banco } = {}) {
  const BankMovement = require('../banks/BankMovement.model');
  const filtro = { status: 'no_identificado', deposito: { $gt: 0 }, isActive: { $ne: false } };
  if (banco) filtro.banco = banco;
  const movs = await BankMovement.find(filtro).select('banco fecha deposito concepto folio numeroAutorizacion').sort({ fecha: -1 }).lean();
  const conHuella = [];
  for (const m of movs) {
    const h = extraerHuella(m.banco, m.concepto);
    if (h) conHuella.push({ m, h });
  }
  const claves = [...new Set(conHuella.map(x => x.h.clave))];
  const rel = claves.length ? await OrdenanteCliente.find({ clave: { $in: claves } }).lean() : [];
  const porClave = new Map();
  for (const r of rel) {
    if (!porClave.has(r.clave)) porClave.set(r.clave, []);
    porClave.get(r.clave).push({ rfc: r.rfc, nombre: r.nombre, depositos: r.depositos, total: r.total, ultimoPago: r.ultimoPago, facturas: r.facturas.slice(0, 10) });
  }
  const lista = [];
  for (const { m, h } of conHuella) {
    const candidatos = porClave.get(h.clave);
    if (!candidatos?.length) continue;
    candidatos.sort((a, b) => b.depositos - a.depositos);
    lista.push({
      id: String(m._id), banco: m.banco, fecha: m.fecha, deposito: m.deposito, concepto: m.concepto,
      folio: m.folio ?? null, numeroAutorizacion: m.numeroAutorizacion ?? null,
      huella: { tipo: h.tipo, valor: h.valor }, candidatos,
    });
  }
  return {
    resumen: {
      noIdentificados: movs.length,
      conHuella: conHuella.length,
      conSugerencia: lista.length,
      montoConSugerencia: _r2(lista.reduce((s, x) => s + x.deposito, 0)),
    },
    depositos: lista,
  };
}

const MESES_PENDIENTES = 6;
const VENTANA_DIAS = 30; // Kore no acepta rangos de más de 31 días
const _cachePendientes = new Map(); // nombre normalizado → { en, r }
const TTL_PENDIENTES = 10 * 60 * 1000;

/**
 * Cuentas por cobrar con saldo del cliente en Kore (últimos 6 meses, ventanas de
 * 30 días). Kore filtra por palabra del nombre, así que se pide la palabra más
 * distintiva y se quedan solo las del mismo cliente (todas las palabras).
 */
async function pendientesCliente({ nombre, meses = MESES_PENDIENTES }) {
  const n = String(nombre ?? '').trim();
  if (!n) throw new BadRequestError('Falta el nombre del cliente');
  const clave = `${n.toUpperCase()}|${meses}`;
  const c = _cachePendientes.get(clave);
  if (c && Date.now() - c.en < TTL_PENDIENTES) return c.r;

  const { sincronizarCuentasPendientes } = require('../erp/erp-sync.service');
  const palabra = palabraBusqueda(n);
  const hoy = new Date();
  const ventanas = [];
  const totalDias = Math.min(Number(meses) || MESES_PENDIENTES, 12) * 30;
  for (let fin = 0; fin < totalDias; fin += VENTANA_DIAS) {
    const hasta = new Date(hoy.getTime() - fin * 86400000);
    const desde = new Date(hasta.getTime() - (VENTANA_DIAS - 1) * 86400000);
    ventanas.push([desde.toISOString().slice(0, 10), hasta.toISOString().slice(0, 10)]);
  }
  const vistas = new Map();
  let fallidas = 0;
  for (let i = 0; i < ventanas.length; i += 2) {
    const resp = await Promise.all(ventanas.slice(i, i + 2).map(([d, h]) =>
      sincronizarCuentasPendientes({ fechaDesde: `${d}T00:00:00-06:00`, fechaHasta: `${h}T23:59:59-06:00`, estadoCobro: 'pendiente', nombrePersona: palabra })
        .catch(() => { fallidas++; return { raw: [] }; })));
    for (const { raw } of resp) {
      for (const cta of raw ?? []) {
        if (!(Number(cta.saldoActual) > 0.009) || !mismoCliente(cta.nombrePersona, n)) continue;
        const id = cta.id ?? `${cta.serieExterna}-${cta.folioExterno}`;
        vistas.set(id, {
          id, remision: cta.serieExterna && cta.folioExterno ? `${cta.serieExterna}-${cta.folioExterno}` : null,
          factura: cta.serieFactura && cta.folioFactura ? `${cta.serieFactura}-${cta.folioFactura}` : null,
          folioFiscal: cta.folioFiscal || null, fecha: cta.fechaCreacion ?? null,
          total: _r2(cta.total), saldo: _r2(cta.saldoActual), tipoPago: cta.tipoPago ?? null,
          almacen: cta.almacen ?? null, cliente: String(cta.nombrePersona ?? '').trim(),
        });
      }
    }
  }
  const cuentas = [...vistas.values()].sort((a, b) => String(b.fecha).localeCompare(String(a.fecha)));
  const r = { nombre: n, palabra, meses: totalDias / 30, cuentas, saldoTotal: _r2(cuentas.reduce((s, x) => s + x.saldo, 0)),
    advertencia: fallidas ? `Kore no respondió ${fallidas} de ${ventanas.length} consultas; puede faltar alguna cuenta.` : null };
  if (!fallidas) _cachePendientes.set(clave, { en: Date.now(), r });
  return r;
}

module.exports = { reconstruir, listar, sugerencias, pendientesCliente };
