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
const { textoSpei, extraerHuella, huellasDe, bancoOrigen, mismoCliente, palabraBusqueda, extraerFolios, extraerFoliosCortos } = require('./huella-ordenante');
const porImporte = require('./venta-por-importe');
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
  // 2026-12-14: también los ligados a REMISIONES sin factura (MARIELA MARCIAL MARTINEZ pagó
  // A0-260803869 / A0-260901283 / A0-260903828 de OLGA PEREZ MARTINEZ y la cuenta salía "nunca ligada").
  const cursor = BankMovement.find(
    { deposito: { $gt: 0 }, $or: [{ 'erpLinks.folioFiscal': { $nin: [null, ''] } }, { 'erpLinks.serie': { $nin: [null, ''] } }] },
    { banco: 1, concepto: 1, ordenantePdf: 1, fecha: 1, deposito: 1, 'erpLinks.folioFiscal': 1, 'erpLinks.serie': 1, 'erpLinks.folioExterno': 1 },
  ).lean().cursor();
  for await (const m of cursor) {
    const hs = huellasDe(m.banco, m.concepto, m.ordenantePdf);
    if (!hs.length) continue;
    movimientos++;
    for (const h of hs) {
    if (!porClave.has(h.clave)) porClave.set(h.clave, { huella: h, banco: m.banco, links: [] });
    const g = porClave.get(h.clave);
    for (const l of m.erpLinks ?? []) {
      const rem = l.serie && l.folioExterno ? `${String(l.serie).trim().toUpperCase()}-${String(l.folioExterno).trim()}` : null;
      if (!l.folioFiscal && !rem) continue;
      // La remisión también cuando tiene factura (2026-12-15): si la factura es a Público en general
      // (global), el cliente sale de la remisión (BBVA 050881 "AZTECA 2512013 ABONO" = JOSE DIAZ MARTINEZ,
      // 17 notas suyas facturadas en globales).
      g.links.push({ uuid: l.folioFiscal ? String(l.folioFiscal).toUpperCase() : null, rem,
        movId: String(m._id), fecha: m.fecha, deposito: Number(m.deposito) || 0, factura: rem });
    }
    }
  }

  // Receptor de cada factura (vigente o no: el rastro es de quién pagó).
  const uuids = [...new Set([...porClave.values()].flatMap(g => g.links.map(l => l.uuid).filter(Boolean)))];
  const deRemision = await _clientesDeRemisiones([...porClave.values()].flatMap(g => g.links.map(l => l.rem).filter(Boolean)));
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
      const r = (l.uuid ? receptor.get(l.uuid) : null) ?? (l.rem ? deRemision.get(l.rem) : null);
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

const _nombreNorm = n => String(n ?? '').trim().replace(/\s+/g, ' ').toUpperCase();

/**
 * Cliente de remisiones SIN factura (2026-12-14): el nombre de la memoria kore_remisiones (sin
 * preguntar a Kore) y el RFC del catálogo de clientes si ese nombre tiene uno solo; si no,
 * "NOMBRE:<nombre>" (identifica al cliente en el rastro; la búsqueda en Kore va por nombre).
 * @param {string[]} rems  'A0-260803869', …
 * @returns {Promise<Map<string, {rfc, nombre, factura: null}>>}
 */
/**
 * Cliente de lo que el depósito YA tiene ligado en Bancos, cuando aún le sobra (2026-12-14, pedido del
 * usuario: BBVA 063439 MINI ABASTOS $195,671.48 ligado a B0-261101069, el sobrante $1,508.51 es su
 * B0-261100535). movId → [{ rfc, nombre, factura, deLigado }]. Sin Público en general.
 */
async function _clientesDeLoLigado(movs) {
  const out = new Map();
  const conResta = movs.filter(m => { const y = _yaLigado(m); return y && y.resta > VARIACION_MAX; });
  if (!conResta.length) return out;
  const uuids = [...new Set(conResta.flatMap(m => (m.erpLinks ?? []).map(l => l.folioFiscal && String(l.folioFiscal).toUpperCase()).filter(Boolean)))];
  const rem = l => (l.serie && l.folioExterno ? `${String(l.serie).trim().toUpperCase()}-${String(l.folioExterno).trim()}` : null);
  const porUuid = new Map();
  if (uuids.length) {
    const CFDI = require('../../../visor/models/CFDI');
    const docs = await CFDI.find({ uuid: { $in: [...uuids, ...uuids.map(u => u.toLowerCase())] }, tipoDeComprobante: 'I' })
      .select('uuid serie folio receptor.rfc receptor.nombre').lean();
    for (const c of docs) {
      const rfc = String(c.receptor?.rfc ?? '').trim().toUpperCase();
      if (!rfc || rfc === RFC_PUBLICO_GENERAL) continue;
      porUuid.set(String(c.uuid).toUpperCase(), { rfc, nombre: c.receptor?.nombre ?? null, factura: c.serie && c.folio ? `${c.serie}-${c.folio}` : null });
    }
  }
  const deRemision = await _clientesDeRemisiones(conResta.flatMap(m => (m.erpLinks ?? []).filter(l => !l.folioFiscal).map(rem).filter(Boolean)));
  for (const m of conResta) {
    const lista = [];
    for (const l of m.erpLinks ?? []) {
      const r = l.folioFiscal ? porUuid.get(String(l.folioFiscal).toUpperCase()) : deRemision.get(rem(l));
      if (!r || lista.some(x => x.rfc === r.rfc)) continue;
      const f = r.factura || rem(l);
      lista.push({ rfc: r.rfc, nombre: r.nombre, factura: f, deLigado: f });
    }
    if (lista.length) out.set(String(m._id), lista);
  }
  // 2026-12-15 (pedido del usuario, BBVA 055323 $1,025 ligado a A0-260904555 de ROMEO LOPEZ TORRES):
  // la factura de la cuenta está timbrada a PUBLICO EN GENERAL y la remisión no está en
  // kore_remisiones → el cliente sale de la cuenta en Kore (PersonaId → catálogo de clientes).
  const sinCliente = conResta.filter(m => !out.has(String(m._id)));
  const porPersona = await _clientesDeCuentasKore(sinCliente.flatMap(m => (m.erpLinks ?? []).map(l => l.erpId).filter(Boolean)));
  for (const m of sinCliente) {
    const lista = [];
    for (const l of m.erpLinks ?? []) {
      const r = porPersona.get(String(l.erpId));
      if (!r || lista.some(x => x.rfc === r.rfc)) continue;
      const f = r.factura || rem(l);
      lista.push({ rfc: r.rfc, nombre: r.nombre, factura: f, deLigado: f });
    }
    if (lista.length) out.set(String(m._id), lista);
  }
  return out;
}

// erpId de cuenta Kore → { rfc, nombre, factura } | null. El cliente de una cuenta no cambia: sin vencimiento.
const _cacheClienteCuenta = new Map();

/** Cliente de cuentas de Kore por su id (PersonaId → catálogo "Clientes-ids"); Kore solo para las no vistas. */
async function _clientesDeCuentasKore(ids) {
  const out = new Map();
  const lista = [...new Set(ids.map(String))];
  const faltan = lista.filter(id => !_cacheClienteCuenta.has(id));
  if (faltan.length) {
    try {
      const { obtenerDetalleCuentasSistema } = require('../erp/kore-caja.service');
      const raws = await obtenerDetalleCuentasSistema(faltan);
      const kids = [...new Set(raws.map(r => String(r.PersonaId ?? '').trim()).filter(Boolean))];
      const { ClienteCatalogo } = require('./ClienteCatalogo.model');
      const porKid = new Map((kids.length ? await ClienteCatalogo.find({ kid: { $in: kids } }).select('kid nombre rfc').lean() : [])
        .map(c => [String(c.kid), c]));
      for (const r of raws) {
        const c = porKid.get(String(r.PersonaId ?? '').trim());
        const nombre = c ? _nombreNorm(c.nombre) : '';
        let rfc = String(c?.rfc ?? '').trim().toUpperCase();
        if (!nombre || /P[UÚ]BLICO EN GENERAL|MOSTRADOR/.test(nombre)) { _cacheClienteCuenta.set(String(r.Id), null); continue; }
        if (!rfc || /^X[AE]XX/.test(rfc)) rfc = `NOMBRE:${nombre}`;
        const factura = r.SerieFactura && r.FolioFactura ? `${r.SerieFactura}-${r.FolioFactura}` : null;
        _cacheClienteCuenta.set(String(r.Id), { rfc, nombre, factura });
      }
      // Ids que Kore no regresó: se vuelven a pedir la próxima vez (no se guardan).
    } catch (err) {
      console.warn(`[CuentasClientes] No se pudo leer el cliente de cuentas en Kore: ${err.message}`);
    }
  }
  for (const id of lista) { const v = _cacheClienteCuenta.get(id); if (v) out.set(id, v); }
  return out;
}

async function _clientesDeRemisiones(rems) {
  const out = new Map();
  const porSerie = new Map();
  for (const r of new Set(rems)) {
    const i = r.indexOf('-'); if (i < 1) continue;
    const serie = r.slice(0, i);
    if (!porSerie.has(serie)) porSerie.set(serie, []);
    porSerie.get(serie).push(r.slice(i + 1));
  }
  if (!porSerie.size) return out;
  const KoreRemision = require('../erp/KoreRemision.model');
  const nombreDe = new Map();
  for (const [serie, folios] of porSerie) {
    for (let i = 0; i < folios.length; i += 5000) {
      const docs = await KoreRemision.find({ serie, folio: { $in: folios.slice(i, i + 5000) } }).select('serie folio nombre').lean();
      for (const d of docs) {
        const n = _nombreNorm(d.nombre);
        if (n && !/P[UÚ]BLICO EN GENERAL|MOSTRADOR/.test(n)) nombreDe.set(`${serie}-${String(d.folio).trim()}`, n);
      }
    }
  }
  const nombres = [...new Set(nombreDe.values())];
  const rfcsDe = new Map();
  if (nombres.length) {
    const { ClienteCatalogo } = require('./ClienteCatalogo.model');
    for (let i = 0; i < nombres.length; i += 5000) {
      const docs = await ClienteCatalogo.find({ nombre: { $in: nombres.slice(i, i + 5000) } }).select('nombre rfc').lean().catch(() => []);
      for (const c of docs) {
        const rfc = String(c.rfc ?? '').trim().toUpperCase();
        if (!rfc || /^X[AE]XX/.test(rfc)) continue;
        const n = _nombreNorm(c.nombre);
        if (!rfcsDe.has(n)) rfcsDe.set(n, new Set());
        rfcsDe.get(n).add(rfc);
      }
    }
  }
  for (const [rem, n] of nombreDe) {
    const rfcs = rfcsDe.get(n);
    out.set(rem, { rfc: rfcs?.size === 1 ? [...rfcs][0] : `NOMBRE:${n}`, nombre: n, factura: null });
  }
  return out;
}

/**
 * Huellas (cuentas que pagaron) de los depósitos que coinciden con el texto: autorización, referencia
 * numérica o folio de Bancos (exactos), o la nota ligada ('M0-260300927' o '260300927'). Máx. 50 depósitos.
 */
async function _clavesDeDeposito(texto) {
  const t = String(texto ?? '').trim().toUpperCase();
  if (t.length < 3) return [];
  const BankMovement = require('../banks/BankMovement.model');
  const or = [{ numeroAutorizacion: t }, { referenciaNumerica: t }, { folio: t }];
  const nota = t.match(/^([A-Z]\d)-?(\d{6,})$/);
  if (nota) or.push({ 'erpLinks.serie': nota[1], 'erpLinks.folioExterno': nota[2] });
  else if (/^\d{6,}$/.test(t)) or.push({ 'erpLinks.folioExterno': t });
  const movs = await BankMovement.find({ deposito: { $gt: 0 }, $or: or }).select('banco concepto ordenantePdf').limit(50).lean();
  return [...new Set(movs.flatMap(m => huellasDe(m.banco, m.concepto, m.ordenantePdf).map(h => h.clave)))];
}

/** Cuentas / CLABEs / emisores con sus clientes. `q`: cuenta, CLABE, nombre, RFC, nota / factura o depósito (autorización, folio). */
async function listar({ q, tipo, limite = 200, pagina = 1 } = {}) {
  const filtro = {};
  if (tipo) filtro.tipo = tipo;
  const texto = String(q ?? '').trim();
  if (texto) {
    const re = new RegExp(texto.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'), 'i');
    // También por nota / factura del rastro y por el depósito (autorización, referencia o folio de
    // Bancos, o la nota ligada) → la cuenta que pagó (2026-12-16, pedido del usuario: buscar las ventas
    // ligadas a otro cliente con el número de autorización del Excel).
    const claves = await _clavesDeDeposito(texto);
    filtro.$or = [{ valor: re }, { nombre: re }, { rfc: re }, { facturas: re }, ...(claves.length ? [{ clave: { $in: claves } }] : [])];
  }
  const docs = await OrdenanteCliente.find(filtro).sort({ ultimoPago: -1 }).limit(50000).lean();
  const grupos = new Map();
  for (const d of docs) {
    if (!grupos.has(d.clave)) grupos.set(d.clave, { clave: d.clave, tipo: d.tipo, valor: d.valor, banco: d.banco, ultimoPago: d.ultimoPago, clientes: [] });
    const g = grupos.get(d.clave);
    g.clientes.push({ rfc: d.rfc, nombre: d.nombre, depositos: d.depositos, total: d.total, primerPago: d.primerPago, ultimoPago: d.ultimoPago, facturas: d.facturas });
    if (d.ultimoPago && (!g.ultimoPago || d.ultimoPago > g.ultimoPago)) g.ultimoPago = d.ultimoPago;
  }
  const lista = [...grupos.values()];
  for (const g of lista) _marcarParticipacion(g.clientes);
  const tope = limite === Infinity ? lista.length : Math.min(Number(limite) || 200, 1000);
  // Paginación (2026-12-15, pedido del usuario): antes solo se veían las primeras 200 cuentas.
  const pag = limite === Infinity ? 1 : Math.max(Number(pagina) || 1, 1);
  const ultima = await OrdenanteCliente.findOne().sort({ actualizadoEn: -1 }).select('actualizadoEn').lean();
  return { total: lista.length, pagina: pag, limite: tope, cuentas: lista.slice((pag - 1) * tope, pag * tope), actualizadoEn: ultima?.actualizadoEn ?? null };
}

/**
 * Ordena los clientes de una cuenta por depósitos y marca qué parte de los pagos
 * de esa cuenta fueron para cada uno. Cuando una cuenta paga a varios clientes,
 * el `principal` es el que tiene ≥ 80 % de los depósitos (los demás son pagos
 * ocasionales: un familiar, otra empresa del mismo dueño, o una liga equivocada).
 */
function _marcarParticipacion(clientes) {
  clientes.sort((a, b) => b.depositos - a.depositos);
  const total = clientes.reduce((s, c) => s + (c.depositos || 0), 0) || 1;
  for (const c of clientes) {
    c.participacion = Math.round((c.depositos || 0) * 1000 / total) / 10;
    c.principal = clientes.length === 1 || c.participacion >= 80;
  }
  return clientes;
}

/**
 * Lo que el depósito ya tiene ligado en Bancos aunque siga "no identificado"
 * (p. ej. 057614: $19,989.58 ligado a una factura de $19,982.62, sobran $6.96).
 */
// Sobrante chico de un depósito ya ligado = "con variación" (centavos/redondeos/comisiones),
// no algo por aplicar (pedido 2026-12-10: autorización 558894 sobran $3.31).
const VARIACION_MAX = 50;

function _yaLigado(m) {
  const ls = (m.erpLinks ?? []).filter(l => l.serie || l.folioExterno);
  if (!ls.length) return null;
  const aplicado = _r2(ls.reduce((s, l) => s + (Number(l.saldoPagado ?? l.total) || 0), 0));
  const resta = _r2(Math.max(0, (m.deposito || 0) - aplicado));
  // Tipo de las ventas ligadas (2026-12-16): el sobrante de una venta PPD se sugiere como otros
  // ingresos; el de una de contado (PUE), como posible anticipo. Mezcladas o sin dato: ninguno.
  const tipos = [...new Set(ls.map(l => String(l.tipoPago ?? '').trim().toUpperCase()).filter(t => t === 'PPD' || t === 'PUE'))];
  return {
    facturas: ls.map(l => `${l.serie ?? ''}-${l.folioExterno ?? ''}`),
    // "Liquida con": con cuánto se liquidó cada factura contra su total (menos = descuento o abono).
    detalle: ls.map(l => ({ erpId: l.erpId ?? null, remision: `${l.serie ?? ''}-${l.folioExterno ?? ''}`, total: l.total != null ? _r2(l.total) : null,
      liquidaCon: _r2(l.saldoPagado ?? l.total) })),
    aplicado, resta,
    variacion: resta > TOL && resta <= VARIACION_MAX,
    sobranteDe: resta > VARIACION_MAX && tipos.length === 1 ? (tipos[0] === 'PPD' ? 'ppd' : 'contado') : null,
  };
}

/** Importe que falta aplicar del depósito (todo, si no tiene ligas). */
function _montoPorAplicar(m) {
  const y = m.yaLigado !== undefined ? m.yaLigado : _yaLigado(m);
  return y ? y.resta : m.deposito;
}

/**
 * Depósitos no identificados cuya cuenta / CLABE / emisor ya pagó a algún cliente.
 * Con `todos` también regresa los demás no identificados con su motivo:
 * 'sin_dato' (el concepto no trae quién pagó) o 'sin_historial' (la cuenta nunca
 * se ha ligado a una factura).
 */
// Qué depósitos entran (2026-12-15, pedido del usuario): los "Por conciliar" de Bancos (status
// 'reclasificado') tienen su propia pestaña; el cálculo de ventas sugeridas y abrir un depósito usan 'ambos'.
const STATUS_POR_ESTATUS = {
  no_identificados: ['no_identificado', 'nuevo'],
  por_conciliar: ['reclasificado'],
  ambos: ['no_identificado', 'nuevo', 'reclasificado'],
};

async function sugerencias({ banco, todos = false, estatus = 'no_identificados' } = {}) {
  const BankMovement = require('../banks/BankMovement.model');
  // 'nuevo' = recién cargado y aún sin identificar (2026-12-10: también se sugiere; son los más recientes).
  const filtro = { status: { $in: STATUS_POR_ESTATUS[estatus] ?? STATUS_POR_ESTATUS.no_identificados }, deposito: { $gt: 0 }, isActive: { $ne: false } };
  if (banco) filtro.banco = banco;
  const movs = await BankMovement.find(filtro)
    .select('banco fecha deposito concepto ordenantePdf folio numeroAutorizacion status erpLinks.erpId erpLinks.serie erpLinks.folioExterno erpLinks.folioFiscal erpLinks.saldoPagado erpLinks.total erpLinks.tipoPago')
    .sort({ fecha: -1 }).lean();
  const porLigado = await _clientesDeLoLigado(movs);
  const conHuella = [];
  const sinDato = [];
  for (const m of movs) {
    const h = extraerHuella(m.banco, m.concepto, m.ordenantePdf);
    if (h) conHuella.push({ m, h, hs: huellasDe(m.banco, m.concepto, m.ordenantePdf) }); else sinDato.push(m);
  }
  const claves = [...new Set(conHuella.flatMap(x => x.hs.map(h => h.clave)))];
  const rel = claves.length ? await OrdenanteCliente.find({ clave: { $in: claves } }).lean() : [];
  const porClave = new Map();
  for (const r of rel) {
    if (!porClave.has(r.clave)) porClave.set(r.clave, []);
    porClave.get(r.clave).push({ rfc: r.rfc, nombre: r.nombre, depositos: r.depositos, total: r.total, primerPago: r.primerPago, ultimoPago: r.ultimoPago, facturas: r.facturas.slice(0, 10) });
  }
  // Con varias huellas (concepto y PDF), la que ya tenga rastro (2026-12-16).
  for (const x of conHuella) x.h = x.hs.find(h => porClave.has(h.clave)) ?? x.h;
  const VentaSugerida = require('./VentaSugerida.model');
  const ventas = new Map((await VentaSugerida.find({ movId: { $in: movs.map(m => String(m._id)) } }).lean()).map(v => [v.movId, v]));
  const lista = [];
  const _base = m => ({ id: String(m._id), banco: m.banco, fecha: m.fecha, deposito: m.deposito, concepto: m.concepto,
    folio: m.folio ?? null, numeroAutorizacion: m.numeroAutorizacion ?? null, status: m.status ?? null, yaLigado: _yaLigado(m),
    bancoOrigen: bancoOrigen(m.banco, m.concepto),
    // Quién pagó según el estado de cuenta en PDF (2026-12-16).
    ordenante: m.ordenantePdf ? { nombre: m.ordenantePdf.nombre ?? null, cuenta: m.ordenantePdf.cuenta ?? null, rfc: m.ordenantePdf.rfc ?? null } : null,
    // Trae un folio con serie (factura o nota): al abrirlo se busca la nota en Kore (2026-12-15).
    folioEnConcepto: (folios.get(String(m._id)) ?? []).some(f => f.serie) });
  const otros = [];
  // Además del rastro (2026-12-11): folio de factura escrito en el concepto y, para
  // emisores de Banamex nunca identificados, el catálogo de clientes por nombre.
  const folios = new Map(movs.map(m => [String(m._id), extraerFolios(m.concepto)]));
  const porFolio = await _clientesPorFolios([...folios.values()].flat());
  // 2026-12-15 (pedido del usuario, "pago nota A0261005401"): el folio que no es factura puede ser
  // una NOTA (remisión sin facturar): su cliente sale de lo ya guardado de Kore (kore_remisiones;
  // las que faltan se piden a Kore de noche / al abrir el depósito, ver _traerNotasDeConceptos).
  const porNota = await _clientesDeRemisiones([...folios.values()].flat()
    .filter(f => f.serie && !porFolio.has(f.folio)).map(f => `${f.serie}-${f.folio}`));
  // Folio corto ("AO 5735") solo si el concepto no trae el folio completo (2026-12-14).
  const porTerminacion = await _clientesPorTerminacion(movs
    .filter(m => !(folios.get(String(m._id)) ?? []).length)
    .map(m => ({ id: String(m._id), deposito: _montoPorAplicar(m), cortos: extraerFoliosCortos(m.concepto) })));
  const catalogo = require('./catalogo-clientes.service');
  const sinDatoFinal = [];
  const _conCliente = async (m, h) => {
    const hist = (porClave.get(h?.clave) ?? []).map(c => (h?.tipo === 'referencia' ? { ...c, deReferencia: true } : c));
    if (hist.length) _marcarParticipacion(hist);
    // 2026-12-14 (pedido del usuario): si uno tiene ≥ 80 % de los pagos, los demás son "de pocos pagos"
    // (se ocultan tras "+N más" y no entran a la venta sugerida).
    if (hist.length > 1 && hist[0].participacion >= 80) for (const c of hist.slice(1)) c.menor = true;
    const rfcs = new Set(hist.map(c => c.rfc));
    const deFolio = [];
    for (const f of folios.get(String(m._id)) ?? []) {
      const c = porFolio.get(f.folio);
      if (c && !rfcs.has(c.rfc)) { rfcs.add(c.rfc); deFolio.push({ ...c, depositos: 0, total: 0, ultimoPago: null, facturas: [c.factura], principal: true }); }
      const nota = !c && f.serie ? `${f.serie}-${f.folio}` : null;
      const cn = nota ? porNota.get(nota) : null;
      if (cn && !rfcs.has(cn.rfc)) {
        rfcs.add(cn.rfc);
        deFolio.push({ ...cn, factura: nota, deFolio: `nota ${nota}`, depositos: 0, total: 0, ultimoPago: null, facturas: [nota], principal: true });
      }
    }
    for (const ct of porTerminacion.get(String(m._id)) ?? []) {
      if (!rfcs.has(ct.rfc)) { rfcs.add(ct.rfc); deFolio.push({ ...ct, depositos: 0, total: 0, ultimoPago: null, facturas: [ct.factura], principal: true }); }
    }
    for (const cl of porLigado.get(String(m._id)) ?? []) {
      if (!rfcs.has(cl.rfc)) { rfcs.add(cl.rfc); deFolio.push({ ...cl, depositos: 0, total: 0, ultimoPago: null, facturas: [cl.factura], principal: true }); }
    }
    let deCatalogo = [];
    if (!hist.length && !deFolio.length && h?.tipo === 'emisor') {
      deCatalogo = (await catalogo.clientesPorEmisor(h.valor).catch(() => []))
        .map(c => ({ rfc: c.rfc, nombre: c.nombre, depositos: 0, total: 0, ultimoPago: null, facturas: [], deCatalogo: true }));
    }
    // 2026-12-16: sin rastro, el nombre de quien pagó según el estado de cuenta en PDF, contra el
    // catálogo de clientes (BBVA 050501 "JOSE LUIS MARTINEZ DOLORES").
    if (!hist.length && !deFolio.length && !deCatalogo.length && m.ordenantePdf?.nombre) {
      deCatalogo = (await catalogo.clientesPorEmisor(m.ordenantePdf.nombre).catch(() => []))
        .map(c => ({ rfc: c.rfc, nombre: c.nombre, depositos: 0, total: 0, ultimoPago: null, facturas: [], deCatalogo: true, deEstadoCuenta: true }));
    }
    // 2026-12-29 (pedido del usuario): sin nada de lo anterior, el nombre que escribió quien paga en el
    // concepto del SPEI ("pago se materialea Naldi Calle" = NALDI CALLEJA), contra el catálogo.
    const texto = !hist.length && !deFolio.length && !deCatalogo.length ? textoSpei(m.banco, m.concepto) : null;
    if (texto) {
      deCatalogo = (await catalogo.clientesPorConcepto(texto).catch(() => []))
        .map(c => ({ rfc: c.rfc, nombre: c.nombre, depositos: 0, total: 0, ultimoPago: null, facturas: [], deCatalogo: true, deConcepto: true }));
    }
    return [...deFolio, ...hist, ...deCatalogo];
  };
  const _fila = (m, h, candidatos) => ({
    ..._base(m), huella: h ? { tipo: h.tipo, valor: h.valor } : null, candidatos,
    // La calculada solo por importe era de cuando no tenía cliente probable: se vuelve a calcular.
    ventaSugerida: ventas.get(String(m._id))?.porImporte ? null : _ventaParaPantalla(ventas.get(String(m._id)), _montoPorAplicar(m)),
  });
  for (const { m, h } of conHuella) {
    const candidatos = await _conCliente(m, h);
    if (!candidatos.length) {
      // La referencia SPEI sin historial sale siempre (en Otros, "Sin rastreabilidad").
      if (todos || h.tipo === 'referencia') otros.push({ ..._base(m), huella: { tipo: h.tipo, valor: h.valor }, candidatos: [], ventaSugerida: null, motivo: 'sin_historial' });
      continue;
    }
    lista.push(_fila(m, h, candidatos));
  }
  for (const m of sinDato) {
    const candidatos = await _conCliente(m, null);
    if (candidatos.length) lista.push(_fila(m, null, candidatos)); else sinDatoFinal.push(m);
  }
  lista.sort((a, b) => new Date(b.fecha) - new Date(a.fecha));
  const todosLos = [...lista, ...otros, ...sinDatoFinal.map(m => ({ ..._base(m), huella: null, candidatos: [], ventaSugerida: null, motivo: 'sin_dato' }))];
  // Clase (2026-12-11, sin tocar Bancos): con variación / efectivo / plataforma / otros / cliente.
  for (const d of todosLos) Object.assign(d, clasificar(d));
  // Shopify / Stripe: la venta en línea que explica el depósito también se marca como venta sugerida.
  for (const d of todosLos) {
    if (!d.candidatos.length && d.clase === 'plataforma' && CLIENTE_PLATAFORMA[d.claseDetalle]) {
      d.ventaSugerida = _ventaParaPantalla(ventas.get(d.id), _montoPorAplicar(d));
    }
  }
  // Sin cliente probable: la única venta pendiente con ese importe exacto (2026-12-29, solo sugerencia).
  for (const d of todosLos) {
    const v = porImporte.aplica(d) ? ventas.get(d.id) : null;
    if (v?.porImporte) d.ventaSugerida = _ventaParaPantalla(v, _montoPorAplicar(d));
  }
  await _quitarImporteYaLigado(todosLos.filter(d => d.ventaSugerida?.tipo === porImporte.TIPO));
  await _pegarFichasEfectivo(todosLos.filter(d => d.clase === 'efectivo'));
  // Otros ingresos / posible anticipo cuando ninguna venta cuadra (2026-12-16).
  const sinPend = todosLos.filter(d => d.candidatos.length && d.ventaSugerida?.sinPendientes && !d.ventaSugerida?.tipo && !d.ventaSugerida?.aproximadas?.length);
  const principal = d => d.candidatos.find(c => !c.menor) ?? d.candidatos[0];
  const tipoCli = await _tipoDeClientes(sinPend.map(principal)).catch(() => new Map());
  for (const d of todosLos) {
    const sg = sugerenciaSinVenta(d, d.candidatos.length ? tipoCli.get(principal(d).nombre) ?? null : null);
    if (sg) d.sugerencia = sg;
  }
  const porClase = {};
  for (const d of todosLos) {
    const c = (porClase[d.clase] ??= { n: 0, monto: 0 });
    c.n++; c.monto = _r2(c.monto + d.deposito);
  }
  // Vista normal: los que tienen cliente probable y los ya clasificados (no son de un cliente
  // o ya están ligados con variación). "Ver todos" agrega los que no traen dato ni historial.
  const visibles = todosLos.filter(d => todos || d.candidatos.length || d.clase !== 'cliente' || d.claseDetalle === 'Sin rastreabilidad' || d.ventaSugerida?.tipo)
    .sort((a, b) => new Date(b.fecha) - new Date(a.fecha));
  return {
    resumen: {
      noIdentificados: movs.length,
      conHuella: conHuella.length,
      conSugerencia: lista.length,
      montoConSugerencia: _r2(lista.reduce((s, x) => s + x.deposito, 0)),
      conVenta: todosLos.filter(x => x.ventaSugerida?.tipo).length,
      // Por número, no .sort() (ordenaba "Thu Dec 10…" después de "Fri Dec 11…" y daba una hora vieja).
      ventasCalculadasEn: _masReciente(todosLos.map(x => x.ventaSugerida?.calculadoEn)),
      porClase,
    },
    depositos: visibles,
  };
}

const RE_EFECTIVO = /EFECTIVO|PRACTIC/i;
// Solo Shopify y Stripe (2026-12-11: AMEX y Mercado Pago regresan a "de cliente", como antes).
const PLATAFORMAS = [['Shopify', /SHOPIFY/i], ['Stripe', /STRIPE/i]];

/**
 * Qué es el depósito, para no perseguir como "cliente" lo que no lo es (2026-12-11):
 * - variacion: ya ligado en Bancos y solo sobran ≤ $50 (centavos/redondeo).
 * - otros: intereses del banco, transferencias de prueba, centavos (< $1).
 * - plataforma: liquidación de Shopify / Stripe (no es un cliente pagando).
 * - efectivo: depósito en efectivo (ventanilla o practicaja), normalmente de una sucursal.
 * - cliente: lo demás.
 */
/**
 * Qué sugerir cuando ninguna venta cuadra (2026-12-16, pedido del usuario: "que cuando venga de ventas
 * PPD te sugiera como otros ingresos y que cuando venga de cliente contado venga como posible anticipo",
 * en los dos casos):
 * - ligado en Bancos con sobrante > $50: según la venta ligada (PPD → otros ingresos; contado → anticipo);
 * - con cliente probable sin cuentas pendientes en Kore: según el cliente (PPD → otros ingresos;
 *   contado o sin dato → posible anticipo, como antes).
 */
function sugerenciaSinVenta(d, tipoCliente) {
  const v = d.ventaSugerida;
  if (v?.tipo || v?.aproximadas?.length) return null;
  const y = d.yaLigado;
  if (y && !y.variacion && y.sobranteDe) {
    const que = `sobran ${y.resta.toFixed(2)} de ${y.facturas.join(', ')}`;
    return y.sobranteDe === 'ppd' ? { tipo: 'otros_ingresos', motivo: `${que} (venta PPD)` } : { tipo: 'anticipo', motivo: `${que} (venta de contado)` };
  }
  if (d.candidatos?.length && v?.sinPendientes) {
    if (tipoCliente === 'PPD') return { tipo: 'otros_ingresos', motivo: 'cliente de crédito (PPD) sin cuentas pendientes en Kore' };
    return { tipo: 'anticipo', motivo: tipoCliente === 'PUE' ? 'cliente de contado sin cuentas pendientes en Kore' : 'sin cuentas pendientes en Kore' };
  }
  return null;
}

/**
 * PPD / PUE de cada cliente por sus remisiones guardadas (kore_remisiones, por nombre); si no tiene,
 * por las ventas ya ligadas en Bancos de sus facturas del rastro. La mayoría; empate o sin dato → null.
 */
async function _tipoDeClientes(clientes) {
  const out = new Map();
  if (!clientes.length) return out;
  const mayoria = (ppd, pue) => (ppd > pue ? 'PPD' : pue > ppd ? 'PUE' : null);
  const KoreRemision = require('../erp/KoreRemision.model');
  const g = await KoreRemision.aggregate([
    { $match: { nombre: { $in: [...new Set(clientes.map(c => c.nombre).filter(Boolean))] } } },
    { $group: { _id: { nombre: '$nombre', t: '$tipoPago' }, n: { $sum: 1 } } },
  ]);
  const cuenta = new Map();
  for (const x of g) { const c = cuenta.get(x._id.nombre) ?? { PPD: 0, PUE: 0 }; if (x._id.t in c) c[x._id.t] += x.n; cuenta.set(x._id.nombre, c); }
  const BankMovement = require('../banks/BankMovement.model');
  for (const c of clientes) {
    const k = cuenta.get(c.nombre);
    if (k && (k.PPD || k.PUE)) { out.set(c.nombre, mayoria(k.PPD, k.PUE)); continue; }
    const pares = (c.facturas ?? []).slice(0, 10).map(f => String(f).match(/^([A-Z0-9]+)-(\d+)$/i)).filter(Boolean);
    if (!pares.length) continue;
    const movs = await BankMovement.find({ erpLinks: { $elemMatch: { $or: pares.map(([, se, fo]) => ({ serie: se.toUpperCase(), folioExterno: fo })) } } })
      .select('erpLinks.tipoPago erpLinks.serie erpLinks.folioExterno').limit(20).lean();
    const claves = new Set(pares.map(([, se, fo]) => `${se.toUpperCase()}-${fo}`));
    const t = { PPD: 0, PUE: 0 };
    for (const m of movs) for (const l of m.erpLinks ?? []) if (claves.has(`${l.serie}-${l.folioExterno}`) && l.tipoPago in t) t[l.tipoPago]++;
    out.set(c.nombre, mayoria(t.PPD, t.PUE));
  }
  return out;
}

function clasificar(d) {
  const t = String(d.concepto ?? '');
  if (d.yaLigado?.variacion) return { clase: 'variacion', claseDetalle: `sobran ${d.yaLigado.resta.toFixed(2)}` };
  if (/INTERESES/i.test(t)) return { clase: 'otros', claseDetalle: 'Intereses del banco' };
  if (/PRUEBA/i.test(t)) return { clase: 'otros', claseDetalle: 'Transferencia de prueba' };
  if ((d.deposito ?? 0) < 1) return { clase: 'otros', claseDetalle: 'Centavos' };
  const p = PLATAFORMAS.find(([, re]) => re.test(t));
  if (p) return { clase: 'plataforma', claseDetalle: p[0] };
  if (RE_EFECTIVO.test(t) && !d.candidatos?.length) return { clase: 'efectivo', claseDetalle: /PRACTIC/i.test(t) ? 'Practicaja' : 'Ventanilla' };
  // 2026-12-14 (pedido del usuario): sin quién pagó (o solo la referencia de un SPEI que nunca se
  // ha ligado) → "Otros ingresos · Sin rastreabilidad", pero se queda en "De cliente" (no en Otros)
  // y en la vista normal. Al ligarlo en Bancos, la referencia SPEI empieza a dar rastro.
  if (!d.candidatos?.length && (d.motivo === 'sin_dato' || d.huella?.tipo === 'referencia')) return { clase: 'cliente', claseDetalle: 'Sin rastreabilidad' };
  return { clase: 'cliente', claseDetalle: null };
}

const _dia = f => new Date(new Date(f).getTime() - 6 * 3600000).toISOString().slice(0, 10);
const _sumaDias = (dia, n) => new Date(Date.parse(`${dia}T12:00:00Z`) + n * 86400000).toISOString().slice(0, 10);

// Ventas en línea en Kore (mismo criterio que la póliza "VENTAS SHOPIFY", 2026-11-06): el
// cliente de Kore dice por qué plataforma se cobró. Palabra = la que Kore busca en el nombre.
const CLIENTE_PLATAFORMA = {
  Shopify: { cliente: 'MOSTRADOR ECOMMERCE CLIENTE', palabra: 'ECOMMERCE', procesador: 'Shopify Payments' },
  Stripe:  { cliente: 'CLIENTE MOSTRADOR SHOPIFY', palabra: 'SHOPIFY', procesador: 'Stripe' },
};
const DIAS_PLATAFORMA = 10;
const COMISION_MAX = 0.06;
const _cachePlataforma = new Map();

/**
 * Para un depósito de Shopify / Stripe: las ventas en línea de Kore de los 10 días previos,
 * por día, y los tramos de días seguidos cuya venta, menos la comisión (0–6 %), da el depósito.
 * La plataforma deposita la suma de varios días ya sin su comisión, así que no cuadra exacto.
 */
async function ventasPlataforma(id) {
  const { depositos } = await sugerencias({ todos: true, estatus: 'ambos' });
  const d = depositos.find(x => x.id === String(id));
  const r = d ? await _calcPlataforma(d) : null;
  if (!r) return null;
  // Al abrirlo se guarda como venta sugerida (así sale en la tabla y en "Solo con venta sugerida").
  const VentaSugerida = require('./VentaSugerida.model');
  const op = _opPlataforma(d, r);
  await VentaSugerida.bulkWrite([op]);
  const v = await VentaSugerida.findOne({ movId: d.id }).lean();
  return { ...r, ventaSugerida: _ventaParaPantalla(v, _montoPorAplicar(d)) };
}

/**
 * Venta sugerida de un depósito de Shopify / Stripe: la mejor combinación de 1 a 3 ventas
 * en línea (o, si no hay, el mejor tramo de días seguidos) menos la comisión.
 */
function _opPlataforma(d, r) {
  const mejor = r.porVenta[0] ?? null;
  const tramo = mejor ? null : (r.tramos[0] ?? null);
  const set = {
    deposito: _montoPorAplicar(d), rfc: null, nombre: r.clienteKore,
    tipo: mejor || tramo ? 'plataforma' : null,
    cuentas: (mejor?.ventas ?? []).map(v => ({ id: v.remision, remision: v.remision, factura: null, fecha: v.dia,
      total: v.total, saldo: v.saldo, almacen: v.almacen, conDescuento: null })),
    aproximadas: [],
    alternativas: mejor ? Math.max(0, r.opcionesPorVenta - 1) : Math.max(0, r.tramos.length - 1),
    plataforma: { procesador: r.procesador, total: (mejor ?? tramo)?.total ?? null, comision: (mejor ?? tramo)?.comision ?? null,
      pct: (mejor ?? tramo)?.pct ?? null, tramo: tramo ? { desde: tramo.desde, hasta: tramo.hasta, ventas: tramo.ventas } : null },
    advertencia: null, calculadoEn: new Date(),
  };
  return { updateOne: { filter: { movId: d.id }, update: { $set: set }, upsert: true } };
}

async function _calcPlataforma(d) {
  const cfg = d.clase === 'plataforma' ? CLIENTE_PLATAFORMA[d.claseDetalle] : null;
  if (!cfg) return null;
  const deposito = _montoPorAplicar(d);
  const dia = _dia(d.fecha);
  const desde = _sumaDias(dia, -DIAS_PLATAFORMA);
  const clave = `${cfg.palabra}|${desde}|${dia}`;
  let raw = _cachePlataforma.get(clave);
  if (!raw || Date.now() - raw.en > TTL_PENDIENTES) {
    const { sincronizarCuentasPendientes } = require('../erp/erp-sync.service');
    const r = await sincronizarCuentasPendientes({ fechaDesde: `${desde}T00:00:00-06:00`, fechaHasta: `${dia}T23:59:59-06:00`, nombrePersona: cfg.palabra });
    raw = { en: Date.now(), cuentas: r.raw ?? [] };
    _cachePlataforma.set(clave, raw);
  }
  const porDia = new Map();
  const ventas = [];
  for (const c of raw.cuentas) {
    if (String(c.nombrePersona ?? '').trim().replace(/\s+/g, ' ').toUpperCase() !== cfg.cliente) continue;
    if (!c.fechaCreacion) continue;
    const k = _dia(c.fechaCreacion);
    ventas.push({ remision: c.serieExterna && c.folioExterno ? `${c.serieExterna}-${c.folioExterno}` : null,
      dia: k, total: _r2(c.total), saldo: _r2(c.saldoActual), almacen: c.almacen ?? null });
    const x = porDia.get(k) ?? { dia: k, ventas: 0, total: 0 };
    x.ventas++; x.total = _r2(x.total + (Number(c.total) || 0));
    porDia.set(k, x);
  }
  const dias = [...porDia.values()].sort((a, b) => a.dia.localeCompare(b.dia));
  const tramos = [];
  for (let i = 0; i < dias.length; i++) {
    let suma = 0, ventas = 0;
    for (let j = i; j < dias.length && j < i + 5; j++) {
      suma = _r2(suma + dias[j].total); ventas += dias[j].ventas;
      if (dias[j].dia > dia) break;
      const comision = suma > 0 ? (suma - deposito) / suma : null;
      if (comision != null && comision >= -0.001 && comision <= COMISION_MAX) {
        tramos.push({ desde: dias[i].dia, hasta: dias[j].dia, ventas, total: suma, comision: _r2(suma - deposito), pct: Math.round(comision * 10000) / 100 });
      }
    }
  }
  tramos.sort((a, b) => a.pct - b.pct);
  // Ventas sueltas (1 a 3) cuyo total menos la comisión da el depósito: la plataforma paga por
  // pedido, no el día completo (el cliente de Kore también tiene ventas con otras formas de pago).
  const xs = ventas.filter(v => v.total >= deposito * 0.3 && v.total <= deposito / (1 - COMISION_MAX) + TOL)
    .sort((a, b) => b.dia.localeCompare(a.dia)).slice(0, 60);
  const combos = [];
  const prueba = sel => {
    const total = _r2(sel.reduce((s2, v) => s2 + v.total, 0));
    const pct = total > 0 ? (total - deposito) / total : -1;
    if (pct >= -0.0005 && pct <= COMISION_MAX) combos.push({ ventas: sel, total, comision: _r2(total - deposito), pct: Math.round(pct * 10000) / 100 });
  };
  for (let i = 0; i < xs.length; i++) {
    prueba([xs[i]]);
    for (let j = i + 1; j < xs.length; j++) {
      if (xs[i].total + xs[j].total > deposito / (1 - COMISION_MAX) + TOL) continue;
      prueba([xs[i], xs[j]]);
      for (let k = j + 1; k < xs.length && combos.length < 400; k++) {
        if (xs[i].total + xs[j].total + xs[k].total > deposito / (1 - COMISION_MAX) + TOL) continue;
        prueba([xs[i], xs[j], xs[k]]);
      }
    }
  }
  combos.sort((a, b) => a.ventas.length - b.ventas.length || a.pct - b.pct);
  return { plataforma: d.claseDetalle, procesador: cfg.procesador, clienteKore: cfg.cliente, desde, hasta: dia, dias,
    tramos: tramos.slice(0, 5), porVenta: combos.slice(0, 5), opcionesPorVenta: combos.length };
}

/**
 * Para cada depósito en efectivo: fichas de efectivo vigentes de los 7 días previos (la
 * sucursal deposita al día siguiente o después) y si alguna cuadra con el depósito o con la
 * suma de los depósitos en efectivo de ese día en ese banco.
 */
async function _pegarFichasEfectivo(efectivo) {
  if (!efectivo.length) return;
  const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
  const dias = efectivo.map(d => _dia(d.fecha)).sort();
  const desde = new Date(new Date(dias[0]).getTime() - 7 * 86400000).toISOString().slice(0, 10);
  const fichas = await FichaEfectivo.find({ estado: 'vigente', fechaFin: { $gte: desde, $lte: dias[dias.length - 1] } })
    .select('folio sucursal fechaFin totales.totalEntregar bancos').lean();
  const sumaDia = new Map();
  for (const d of efectivo) { const k = `${d.banco}|${_dia(d.fecha)}`; sumaDia.set(k, _r2((sumaDia.get(k) ?? 0) + d.deposito)); }
  for (const d of efectivo) {
    const dia = _dia(d.fecha);
    const min = new Date(new Date(dia).getTime() - 7 * 86400000).toISOString().slice(0, 10);
    const suma = sumaDia.get(`${d.banco}|${dia}`);
    const cerca = fichas.filter(f => f.fechaFin >= min && f.fechaFin <= dia).map(f => {
      const total = _r2(f.totales?.totalEntregar);
      const enBanco = (f.bancos ?? []).find(b => b.banco === d.banco && b.importe != null);
      const objetivo = enBanco ? _r2(enBanco.importe) : total;
      return { folio: f.folio, sucursal: f.sucursal, dia: f.fechaFin, total, objetivo,
        cuadra: Math.abs(objetivo - d.deposito) <= 1 ? 'deposito' : (Math.abs(objetivo - suma) <= 1 ? 'suma_dia' : null) };
    }).sort((a, b) => (b.cuadra ? 1 : 0) - (a.cuadra ? 1 : 0) || b.dia.localeCompare(a.dia));
    d.efectivo = { sumaDia: suma, fichas: cerca.slice(0, 4) };
  }
}

let _seriesCfdi = null;
let _seriesEn = 0;

/**
 * Cliente de cada folio escrito en el concepto: la factura emitida (CFDI de ingreso) con
 * esa serie/folio. Las facturas a público en general no dicen de quién es: se ignoran.
 */
async function _clientesPorFolios(lista) {
  const out = new Map();
  const folios = [...new Set(lista.map(x => x.folio))];
  if (!folios.length) return out;
  const CFDI = require('../../../visor/models/CFDI');
  if (!_seriesCfdi || Date.now() - _seriesEn > 3600000) {
    _seriesCfdi = (await CFDI.distinct('serie')).filter(x => /^[A-Z]0$/.test(String(x)));
    _seriesEn = Date.now();
  }
  const docs = await CFDI.find({ serie: { $in: _seriesCfdi }, folio: { $in: folios }, tipoDeComprobante: 'I' })
    .select('serie folio receptor.rfc receptor.nombre').lean();
  const pedido = new Map(lista.map(x => [x.folio, x.serie]));
  for (const d of docs) {
    const rfc = d.receptor?.rfc;
    if (!rfc || rfc === RFC_PUBLICO_GENERAL) continue;
    const serie = pedido.get(d.folio);
    if (serie && serie !== d.serie) continue;
    const prev = out.get(d.folio);
    // Sin serie y el mismo folio en otra serie con otro cliente: no se sabe cuál es.
    if (prev && prev.rfc !== rfc) { out.set(d.folio, { ...prev, ambiguo: true }); continue; }
    if (!prev) out.set(d.folio, { rfc, nombre: d.receptor?.nombre ?? null, factura: `${d.serie}-${d.folio}`, deFolio: `${d.serie}-${d.folio}` });
  }
  for (const [k, v] of out) if (v.ambiguo) out.delete(k);
  return out;
}

// Pronto pago: el depósito puede venir hasta 7 % abajo del total de la factura.
const DESC_MAX_TERMINACION = 0.07;
const MESES_TERMINACION = 6;

/**
 * Cliente por folio CORTO en el concepto (2026-12-14, pedido del usuario: BBVA 064984 $3,093.19
 * "Pago fact AO 5735" = A0-261205735 $3,254.62 con 4.96 % de pronto pago). Facturas de esa serie
 * de los últimos 6 meses que terminan en esos dígitos y cuyo total explica el depósito (igual, o
 * hasta 7 % más por descuento); solo si queda UNA (si no, no se sabe cuál es).
 * @param {{id: string, deposito: number, cortos: {serie, terminacion}[]}[]} lista
 * @returns {Promise<Map<string, object>>} id del depósito → candidato
 */
async function _clientesPorTerminacion(lista) {
  const out = new Map();
  const conCortos = lista.filter(x => x.cortos.length);
  if (!conCortos.length) return out;
  const CFDI = require('../../../visor/models/CFDI');
  const desde = new Date(Date.now() - MESES_TERMINACION * 31 * 86400000);
  for (const x of conCortos) {
    const hallados = new Map();
    // Por serie e importe (rápido) y la terminación se revisa aquí (una regex sobre folio no usa índice).
    const docs = await CFDI.find({ serie: { $in: [...new Set(x.cortos.map(c => c.serie))] }, tipoDeComprobante: 'I', fecha: { $gte: desde },
      total: { $gte: x.deposito - TOL, $lte: x.deposito / (1 - DESC_MAX_TERMINACION) + TOL } })
      .select('serie folio total receptor.rfc receptor.nombre').lean();
    for (const c of x.cortos) {
      for (const d of docs) {
        if (d.serie !== c.serie || !String(d.folio ?? '').endsWith(c.terminacion)) continue;
        const rfc = d.receptor?.rfc;
        if (!rfc || rfc === RFC_PUBLICO_GENERAL) continue;
        const total = Number(d.total) || 0;
        if (!(total > 0) || x.deposito > total + TOL || x.deposito < total * (1 - DESC_MAX_TERMINACION) - TOL) continue;
        hallados.set(`${d.serie}-${d.folio}`, { rfc, nombre: d.receptor?.nombre ?? null, factura: `${d.serie}-${d.folio}`, deFolio: `${d.serie}-${d.folio}` });
      }
    }
    if (hallados.size === 1) { out.set(x.id, [[...hallados.values()][0]]); continue; }
    if (x.cortos.length > 1) {
      const c = await _clientePorVariasTerminaciones(CFDI, x, desde);
      if (c) out.set(x.id, [c]);
      continue;
    }
    // Pago del RESTO de una factura ("Pago dif AO 4312" $73.10 de A0-261204312 $8,581.60, 2026-12-14):
    // ninguna cuadra por total → las facturas más recientes con esa terminación que alcanzan el depósito
    // (hasta 3 clientes); la venta sugerida revisa su saldo real en Kore.
    if (!hallados.size) {
      const c = x.cortos[0];
      const docs = await CFDI.find({ serie: c.serie, folio: { $in: _foliosConTerminacion(c.terminacion, desde) }, tipoDeComprobante: 'I',
        total: { $gte: x.deposito - TOL } }).select('serie folio fecha total receptor.rfc receptor.nombre').sort({ fecha: -1 }).lean();
      const porRfc = new Map();
      for (const d of docs) {
        const rfc = d.receptor?.rfc;
        if (!rfc || rfc === RFC_PUBLICO_GENERAL || porRfc.has(rfc)) continue;
        porRfc.set(rfc, { rfc, nombre: d.receptor?.nombre ?? null, factura: `${d.serie}-${d.folio}`, deFolio: `${d.serie}-${d.folio}` });
      }
      if (porRfc.size) out.set(x.id, [...porRfc.values()].slice(0, 3));
    }
  }
  return out;
}

/** Folios completos (AAMM + consecutivo de 5 dígitos) de los meses desde `desde` que terminan en `terminacion`. */
function _foliosConTerminacion(terminacion, desde) {
  const meses = new Set();
  for (const d = new Date(Date.UTC(desde.getUTCFullYear(), desde.getUTCMonth(), 1)); d <= new Date(); d.setUTCMonth(d.getUTCMonth() + 1)) {
    meses.add(`${String(d.getUTCFullYear()).slice(2)}${String(d.getUTCMonth() + 1).padStart(2, '0')}`);
  }
  meses.add(`${String(new Date().getUTCFullYear()).slice(2)}${String(new Date().getUTCMonth() + 1).padStart(2, '0')}`);
  const libres = 5 - terminacion.length;
  if (libres < 0) return [];
  const folios = [];
  for (const mm of meses) for (let i = 0; i < 10 ** libres; i++) folios.push(`${mm}${libres ? String(i).padStart(libres, '0') : ''}${terminacion}`);
  return folios;
}

/**
 * Varias terminaciones en el concepto ("AO 5706 5728", 2026-12-14): el cliente que tiene una factura
 * de cada una (de los últimos 6 meses) y cuyas facturas suman al menos el depósito; solo si es UNO.
 * Los folios se arman completos (AAMM + consecutivo de 5 dígitos) para buscar por índice.
 */
async function _clientePorVariasTerminaciones(CFDI, x, desde) {
  const porRfc = new Map(); // rfc → { nombre, porTerm: Map(term → total máx), facturas: [] }
  for (const c of x.cortos) {
    const folios = _foliosConTerminacion(c.terminacion, desde);
    if (!folios.length) continue;
    const docs = await CFDI.find({ serie: c.serie, folio: { $in: folios }, tipoDeComprobante: 'I' }).select('serie folio total receptor.rfc receptor.nombre').lean();
    for (const d of docs) {
      const rfc = d.receptor?.rfc;
      if (!rfc || rfc === RFC_PUBLICO_GENERAL) continue;
      if (!porRfc.has(rfc)) porRfc.set(rfc, { nombre: d.receptor?.nombre ?? null, porTerm: new Map(), facturas: new Set() });
      const r = porRfc.get(rfc);
      r.porTerm.set(c.terminacion, Math.max(r.porTerm.get(c.terminacion) ?? 0, Number(d.total) || 0));
      r.facturas.add(`${d.serie}-${d.folio}`);
    }
  }
  const ok = [...porRfc.entries()].filter(([, r]) => r.porTerm.size === x.cortos.length
    && [...r.porTerm.values()].reduce((s, t) => s + t, 0) + TOL >= x.deposito);
  if (ok.length !== 1) return null;
  const [rfc, r] = ok[0];
  const facturas = [...r.facturas];
  return { rfc, nombre: r.nombre, factura: facturas[0], deFolio: facturas.join(', ') };
}

/** Regex tolerante a acentos para una palabra ya normalizada (sin acentos, mayúsculas). */
function _reSinAcentos(palabra) {
  const m = { A: '[AÁÀ]', E: '[EÉÈ]', I: '[IÍÌ]', O: '[OÓÒ]', U: '[UÚÜÙ]', N: '[NÑ]' };
  return palabra.replace(/[.*+?^${}()|[\]\\]/g, '\\$&').replace(/[AEIOUN]/g, ch => m[ch]);
}

const MAX_HISTORIAL = 300;

/**
 * Historial de una cuenta / CLABE / emisor: TODOS sus depósitos (ligados o no),
 * con la factura y el cliente a los que se ligó cada uno. Se busca en vivo en
 * Bancos (solo lectura), así que también salen los no identificados.
 */
async function historial({ clave }) {
  const k = String(clave ?? '').trim();
  const [, tipoClave, valor] = k.match(/^(BBVA-CTA|CLABE|EMISOR|SPEI|NETCASH|ORDENANTE):(.+)$/) ?? [];
  if (!valor) throw new BadRequestError('Clave de cuenta no válida');
  // También los depósitos cuya huella sale del estado de cuenta en PDF (2026-12-16).
  const dePdf = { 'ordenantePdf.clave': k, deposito: { $gt: 0 }, isActive: { $ne: false } };
  const BankMovement = require('../banks/BankMovement.model');
  const CFDI = require('../../../visor/models/CFDI');

  const filtro = { deposito: { $gt: 0 }, isActive: { $ne: false } };
  if (tipoClave === 'BBVA-CTA') { filtro.banco = 'BBVA'; filtro.concepto = new RegExp(`BNET\\s+${valor}`); }
  else if (tipoClave === 'NETCASH') { filtro.banco = 'BBVA'; filtro.concepto = new RegExp(`REF${valor}\\b`, 'i'); }
  else if (tipoClave === 'SPEI') {
    filtro.banco = 'BBVA';
    const ref = valor.split(' ').find(p => /^\d{7}$/.test(p));
    // Sin referencia (era la fecha, 2026-12-15): se busca por la palabra más larga del texto.
    const larga = ref ? null : valor.split(' ').slice(1).sort((a, b) => b.length - a.length)[0];
    filtro.concepto = ref ? new RegExp(`^SPEI RECIBIDO.* \\d{3} ${ref}`) : new RegExp(`^SPEI RECIBIDO.*${_reSinAcentos(larga ?? '')}`, 'i');
  }
  else if (tipoClave === 'CLABE') { filtro.banco = 'Santander'; filtro.concepto = new RegExp(`${valor}\\s*$`); }
  else if (tipoClave === 'ORDENANTE') {
    filtro.banco = 'BBVA';
    const larga = valor.split(' ').sort((a, b) => b.length - a.length)[0];
    filtro.concepto = new RegExp(`^SITC.*${_reSinAcentos(larga)}`, 'i');
  }
  else {
    filtro.banco = 'Banamex';
    const larga = valor.split(' ').sort((a, b) => b.length - a.length)[0];
    filtro.concepto = new RegExp(`Emisor:[^|]*${_reSinAcentos(larga)}`, 'i');
  }
  const movs = (await BankMovement.find({ $or: [filtro, dePdf] })
    .select('banco fecha deposito concepto ordenantePdf folio numeroAutorizacion status erpLinks.folioFiscal erpLinks.serie erpLinks.folioExterno erpLinks.saldoPagado erpLinks.total erpLinks.tipoPago')
    .sort({ fecha: -1 }).limit(MAX_HISTORIAL * 3).lean())
    .filter(m => huellasDe(m.banco, m.concepto, m.ordenantePdf).some(h => h.clave === k))
    .slice(0, MAX_HISTORIAL);

  const uuids = [...new Set(movs.flatMap(m => (m.erpLinks ?? []).map(l => l.folioFiscal).filter(Boolean)))];
  const receptor = new Map();
  if (uuids.length) {
    const docs = await CFDI.find({ uuid: { $in: [...uuids, ...uuids.map(u => u.toLowerCase()), ...uuids.map(u => u.toUpperCase())] } })
      .select('uuid serie folio receptor.rfc receptor.nombre').lean();
    for (const c of docs) receptor.set(String(c.uuid).toUpperCase(), c);
  }
  // Remisiones sin factura (2026-12-14): cliente de kore_remisiones.
  const deRemision = await _clientesDeRemisiones(movs.flatMap(m => (m.erpLinks ?? [])
    .filter(l => !l.folioFiscal && l.serie && l.folioExterno).map(l => `${String(l.serie).trim().toUpperCase()}-${String(l.folioExterno).trim()}`)));
  const depositos = movs.map(m => ({
    id: String(m._id), banco: m.banco, fecha: m.fecha, deposito: m.deposito, folio: m.folio ?? null,
    numeroAutorizacion: m.numeroAutorizacion ?? null, status: m.status ?? null,
    ligas: (m.erpLinks ?? []).map(l => {
      const c = l.folioFiscal ? receptor.get(String(l.folioFiscal).toUpperCase()) : null;
      const r = !l.folioFiscal && l.serie && l.folioExterno ? deRemision.get(`${String(l.serie).trim().toUpperCase()}-${String(l.folioExterno).trim()}`) : null;
      return {
        factura: c?.serie && c?.folio ? `${c.serie}-${c.folio}` : (l.serie && l.folioExterno ? `${l.serie}-${l.folioExterno}` : null),
        rfc: c?.receptor?.rfc ?? (r && !r.rfc.startsWith('NOMBRE:') ? r.rfc : null), cliente: c?.receptor?.nombre ?? r?.nombre ?? null,
        monto: l.saldoPagado != null ? _r2(l.saldoPagado) : null,
        total: l.total != null ? _r2(l.total) : null,
      };
    }),
  }));
  return {
    clave: k, depositos,
    ligados: depositos.filter(d => d.ligas.length).length,
    sinLigar: depositos.filter(d => !d.ligas.length).length,
    total: _r2(depositos.reduce((s, d) => s + d.deposito, 0)),
    truncado: movs.length >= MAX_HISTORIAL,
  };
}

/**
 * A cada cuenta por cobrar de Kore le pega los depósitos de Bancos que ya están
 * ligados a ella (por id de la cuenta Kore o por el UUID de su factura).
 */
async function _pegarDepositosLigados(cuentas) {
  if (!cuentas.length) return;
  const BankMovement = require('../banks/BankMovement.model');
  const ids = cuentas.map(c => String(c.id));
  const uuids = cuentas.map(c => c.folioFiscal).filter(Boolean);
  const movs = await BankMovement.find({
    isActive: { $ne: false },
    $or: [{ erpIds: { $in: ids } }, ...(uuids.length ? [{ 'erpLinks.folioFiscal': { $in: [...uuids, ...uuids.map(u => u.toUpperCase()), ...uuids.map(u => u.toLowerCase())] } }] : [])],
  }).select('banco fecha deposito folio erpLinks.erpId erpLinks.folioFiscal erpLinks.saldoPagado').lean();
  for (const c of cuentas) {
    const uuid = c.folioFiscal ? c.folioFiscal.toUpperCase() : null;
    c.depositosLigados = [];
    for (const m of movs) {
      const l = (m.erpLinks ?? []).find(x => String(x.erpId) === String(c.id) || (uuid && String(x.folioFiscal ?? '').toUpperCase() === uuid));
      if (l) c.depositosLigados.push({ banco: m.banco, fecha: m.fecha, folio: m.folio ?? null, deposito: m.deposito, aplicado: l.saldoPagado != null ? _r2(l.saldoPagado) : null });
    }
  }
}

const TOL = 0.05;

// 2026-12-14 (pedido del usuario): "PAGO VARIAS FACT" de GAS MILENIUM = 8 remisiones; antes hasta 4.
const MAX_CUENTAS_SUMA = 8;
const MAX_NODOS_SUMA = 300000; // tope de trabajo por depósito

/**
 * Combinaciones de 2 a 8 cuentas cuyos saldos suman el monto (±5 centavos), las de MENOS
 * cuentas primero (se busca con 2, luego 3…, y se para en el primer tamaño que cuadra).
 * Se corta en `max` resultados; con más de 25 cuentas solo se usan las 25 más recientes.
 */
function _combinaciones(cuentas, monto, max = 5, { hasta = null, maxCuentas = MAX_CUENTAS_SUMA, tolPorCuenta = 0 } = {}) {
  // Tolerancia: ±5 centavos, o `tolPorCuenta` por cada cuenta si es mayor (descuento vencido: el
  // cliente redondea el descuento factura por factura).
  const tolK = k => Math.max(TOL, tolPorCuenta * k);
  // De mayor a menor saldo: con las que faltan, lo más que se puede sumar desde i es xs[i..i+faltan-1].
  const todas = cuentas.filter(c => c.saldo > 0 && c.saldo < monto + tolK(maxCuentas)).slice(0, 25).sort((a, b) => b.saldo - a.saldo);
  // Con 3 o más cuentas, solo las que ya existían al depositar (2026-12-14: si no, salen sumas por
  // casualidad con remisiones de días después; RED DE SERVICIOS A INMUEBLES 061974).
  const previas = hasta == null ? todas : todas.filter(c => !c.fecha || new Date(c.fecha).getTime() <= hasta);
  let nodos = 0;
  for (let k = 2; k <= Math.min(maxCuentas, todas.length); k++) {
    const xs = k >= 3 ? previas : todas;
    const tol = tolK(k);
    if (xs.length < k) break;
    const acum = [0];
    for (const x of xs) acum.push(acum[acum.length - 1] + x.saldo);
    const maxDesde = (i, n) => acum[Math.min(xs.length, i + n)] - acum[i];
    const res = [];
    const rec = (inicio, elegidas, suma) => {
      if (res.length >= max || ++nodos > MAX_NODOS_SUMA) return;
      if (elegidas.length === k) { if (Math.abs(suma - monto) <= tol) res.push([...elegidas]); return; }
      const faltan = k - elegidas.length;
      for (let i = inicio; i <= xs.length - faltan; i++) {
        if (suma + maxDesde(i, faltan) < monto - tol) break; // ni con las más grandes que quedan alcanza
        if (suma + xs[i].saldo > monto + tol) continue;
        elegidas.push(xs[i]); rec(i + 1, elegidas, suma + xs[i].saldo); elegidas.pop();
      }
    };
    rec(0, [], 0);
    if (res.length) return res;
    if (nodos > MAX_NODOS_SUMA) break;
  }
  return [];
}

// Aproximadas (pedido del usuario 2026-12-10): sin coincidencia exacta, las 3 cuentas cuyo saldo
// queda más cerca del depósito. 2026-12-14 (pedido del usuario): SIEMPRE se sugieren las más
// cercanas aunque estén lejos (antes solo a ≤ 10 % y ≤ $2,000; APROX_PCT/APROX_MAX quedan
// exportadas solo por compatibilidad).
const APROX_PCT = 0.10;
const APROX_MAX = 2000;
const APROX_CUANTAS = 3;

function _aproximadas(cuentas, monto) {
  // Contra el saldo o, si queda más cerca, contra el saldo con pronto pago (2026-12-14, "Pago dif AO 4312"
  // $73.10 = A0-261204312 saldo $498.04, con 4.96 % $72.39 → sobran $0.71).
  return cuentas
    .filter(c => c.saldo > 0 && Math.abs(c.saldo - monto) > TOL)
    .map(c => {
      const dif = _r2(monto - c.saldo);
      const difDesc = c.conDescuento ? _r2(monto - c.conDescuento.saldo) : null;
      return difDesc != null && Math.abs(difDesc) < Math.abs(dif) ? { cuenta: c, dif: difDesc, porDescuento: true } : { cuenta: c, dif };
    })
    .sort((a, b) => Math.abs(a.dif) - Math.abs(b.dif))
    .slice(0, APROX_CUANTAS);
}

/** Mejor coincidencia entre un depósito y las cuentas con saldo de un cliente. */
function _mejorCoincidencia(cuentas, monto, { fechaDeposito = null } = {}) {
  const hasta = fechaDeposito ? new Date(fechaDeposito).getTime() + 86400000 : null;
  const porSaldo = cuentas.filter(c => Math.abs(c.saldo - monto) <= TOL);
  if (porSaldo.length) return { tipo: 'saldo', cuentas: [porSaldo[0]], alternativas: porSaldo.length - 1 };
  const porTotal = cuentas.filter(c => Math.abs(c.total - monto) <= TOL);
  if (porTotal.length) return { tipo: 'total', cuentas: [porTotal[0]], alternativas: porTotal.length - 1 };
  // Pronto pago (pedido 2026-12-11, A0-261201314 $1,467.47 −4% = $1,408.77 BBVA 063893)
  const porDesc = cuentas.filter(c => c.conDescuento && Math.abs(c.conDescuento.saldo - monto) <= TOL);
  if (porDesc.length) return { tipo: 'descuento', cuentas: [porDesc[0]], alternativas: porDesc.length - 1 };
  const combos = _combinaciones(cuentas, monto, 5, { hasta });
  if (combos.length) {
    combos.sort((a, b) => a.length - b.length);
    return { tipo: 'suma', cuentas: combos[0], alternativas: combos.length - 1 };
  }
  // Varias cuentas pagadas con su pronto pago (2026-12-14, BBVA 064915 = A0-261205706 + A0-261205728 −4.96 %).
  const conDesc = cuentas.filter(c => c.conDescuento).map(c => ({ ...c, saldo: c.conDescuento.saldo, _orig: c }));
  const combosDesc = _combinaciones(conDesc, monto, 5, { hasta });
  if (combosDesc.length) {
    combosDesc.sort((a, b) => a.length - b.length);
    return { tipo: 'descuento', cuentas: combosDesc[0].map(c => c._orig), alternativas: combosDesc.length - 1 };
  }
  // Pronto pago a TODAS, también a las que ya no lo tienen (2026-12-18, pedido del usuario: BBVA 065849
  // FERREMAT GARCIA $89,339.77 = 9 facturas −4 %, dos del 24/25-oct ya sin pronto pago en Kore).
  const vencido = _coincidenciaDescuentoVencido(cuentas, monto, hasta);
  if (vencido) return vencido;
  return { tipo: null, cuentas: [], alternativas: 0, aproximadas: _aproximadas(cuentas, monto) };
}

// Descuento vencido: hasta 12 facturas y ±3 centavos por factura (redondeo del cliente).
const MAX_CUENTAS_VENCIDO = 12;
const TOL_VENCIDO_POR_CUENTA = 0.03;

/** % de pronto pago del cliente: el que más se repite entre sus cuentas que hoy lo tienen (null si ninguna). */
function _porcentajeProntoPago(cuentas) {
  const veces = new Map();
  for (const c of cuentas) {
    if (!c.conDescuento || !(c.saldo > TOL)) continue;
    const p = c.conDescuento.porcentaje != null ? Number(c.conDescuento.porcentaje)
      : _r2((1 - c.conDescuento.saldo / c.saldo) * 100);
    if (!(p > 0 && p < 100)) continue;
    veces.set(p, (veces.get(p) ?? 0) + 1);
  }
  let mejor = null;
  for (const [p, n] of veces) if (!mejor || n > mejor.n) mejor = { p, n };
  return mejor?.p ?? null;
}

/**
 * Sin coincidencia: el cliente pudo tomar el pronto pago en TODAS las facturas, aun en las que ya
 * se le venció. Con el % que el cliente tiene en sus otras cuentas se busca una factura o una
 * combinación (hasta 12) que cuadre; las que ya no tenían descuento salen con conDescuento.vencido.
 * Solo si al menos una de las elegidas tiene el descuento vencido (si no, ya se habría encontrado antes).
 */
function _coincidenciaDescuentoVencido(cuentas, monto, hasta) {
  const p = _porcentajeProntoPago(cuentas);
  if (p == null || !cuentas.some(c => c.saldo > TOL && !c.conDescuento)) return null;
  const xs = cuentas.filter(c => c.saldo > TOL).map(c => {
    let cd = c.conDescuento;
    if (!cd) {
      const saldo = _r2(c.saldo * (1 - p / 100));
      cd = { saldo, monto: _r2(c.saldo - saldo), porcentaje: p, politica: null, vencido: true };
    }
    return { ...c, saldo: cd.saldo, _orig: { ...c, conDescuento: cd } };
  });
  const conVencida = combo => combo.some(c => c._orig.conDescuento.vencido);
  const solas = xs.filter(c => Math.abs(c.saldo - monto) <= TOL && conVencida([c]));
  if (solas.length) return { tipo: 'descuento_vencido', cuentas: [solas[0]._orig], alternativas: solas.length - 1 };
  const combos = _combinaciones(xs, monto, 5, { hasta, maxCuentas: MAX_CUENTAS_VENCIDO, tolPorCuenta: TOL_VENCIDO_POR_CUENTA })
    .filter(conVencida);
  if (!combos.length) return null;
  combos.sort((a, b) => a.length - b.length);
  return { tipo: 'descuento_vencido', cuentas: combos[0].map(c => c._orig), alternativas: combos.length - 1 };
}

/** La fecha más reciente (Date o texto ISO), o null. */
function _masReciente(fechas) {
  const ms = fechas.filter(Boolean).map(f => new Date(f).getTime()).filter(Number.isFinite);
  return ms.length ? new Date(Math.max(...ms)) : null;
}

function _ventaParaPantalla(v, deposito) {
  if (!v) return null;
  if (Math.abs((v.deposito ?? 0) - deposito) > TOL) return null; // el depósito cambió: recalcular
  return { tipo: v.tipo, rfc: v.rfc, nombre: v.nombre, cuentas: v.cuentas ?? [], alternativas: v.alternativas ?? 0,
    aproximadas: v.aproximadas ?? [], plataforma: v.plataforma ?? null, sinPendientes: !!v.sinPendientes,
    advertencia: v.advertencia ?? null, calculadoEn: v.calculadoEn };
}

let _calculandoVentas = null;

/**
 * Precalcula la venta sugerida de cada depósito no identificado con cliente
 * probable: busca en las cuentas con saldo en Kore de sus clientes probables
 * (el habitual primero). Una corrida a la vez.
 *
 * Para no cargar Kore (~6 consultas por cliente): `soloNuevos` (de día, cada 2 h
 * y al recalcular) calcula únicamente los depósitos que aún no tienen cálculo o
 * cuyo importe cambió; el recálculo completo es de noche.
 */
function calcularVentasSugeridas({ soloNuevos = false } = {}) {
  if (!_calculandoVentas) _calculandoVentas = _calcularVentas({ soloNuevos }).finally(() => { _calculandoVentas = null; });
  return _calculandoVentas;
}

/**
 * Tras subir un estado de cuenta en Bancos (2026-12-14, pedido del usuario): calcula en segundo
 * plano la venta sugerida de los depósitos nuevos, para que no queden "Por calcular" hasta la
 * siguiente vuelta de cada 2 h. Si ya hay un cálculo corriendo, espera a que termine y vuelve a
 * correr (el que corría pudo empezar antes de que existieran los depósitos nuevos).
 */
function calcularTrasCarga(origen = 'tras cargar estado de cuenta') {
  const previo = _calculandoVentas ? _calculandoVentas.catch(() => {}) : Promise.resolve();
  return previo
    .then(() => calcularVentasSugeridas({ soloNuevos: true }))
    .then(r => { console.log(`[CuentasClientes] ventas sugeridas ${origen}: ${r.conVenta} de ${r.depositos} depósitos (${r.clientes} clientes, ${r.segundos}s)`); return r; })
    .catch(err => { console.error(`[CuentasClientes] Error en ventas sugeridas ${origen}: ${err.message}`); return null; });
}

// Notas pedidas a Kore que no están (ya liquidadas o folio mal escrito): no se vuelven a pedir en 1 día.
const _notaNoEnKore = new Map();
const MAX_NOTAS_KORE = 40;

/**
 * Cliente de las NOTAS escritas en el concepto de los depósitos pendientes ("pago nota A0261005401",
 * 2026-12-15) que no son factura ni están guardadas en kore_remisiones: se piden a Kore UNA a la
 * vez (máx. 40 por corrida) y se guardan para siempre (cliente y tipo no cambian). Corre en el
 * cálculo de ventas sugeridas y al abrir un depósito (`ids`), nunca al listar.
 * @returns {Promise<number>} notas nuevas guardadas
 */
async function _traerNotasDeConceptos({ ids = null } = {}) {
  const BankMovement = require('../banks/BankMovement.model');
  const KoreRemision = require('../erp/KoreRemision.model');
  const filtro = { status: { $in: STATUS_POR_ESTATUS.ambos }, deposito: { $gt: 0 }, isActive: { $ne: false } };
  if (ids) filtro._id = { $in: ids };
  const movs = await BankMovement.find(filtro).select('concepto').lean();
  const pares = new Map();
  for (const m of movs) for (const f of extraerFolios(m.concepto)) if (f.serie) pares.set(`${f.serie}-${f.folio}`, f);
  if (!pares.size) return 0;
  const facturas = await _clientesPorFolios([...pares.values()]);
  const guardadas = await KoreRemision.find({ $or: [...pares.values()].map(f => ({ serie: f.serie, folio: f.folio })) })
    .select('serie folio').lean();
  const yaGuardada = new Set(guardadas.map(g => `${g.serie}-${g.folio}`));
  const pedir = [...pares.entries()]
    .filter(([k, f]) => !facturas.has(f.folio) && !yaGuardada.has(k) && !(Date.now() - (_notaNoEnKore.get(k) ?? 0) < 86400000))
    .slice(0, MAX_NOTAS_KORE);
  if (!pedir.length) return 0;
  const rfc = (await KoreRemision.findOne().select('rfc').lean())?.rfc;
  if (!rfc) return 0;
  const { obtenerCuentaPorSerieFolio } = require('../erp/erp-sync.service');
  let nuevas = 0;
  for (const [k, f] of pedir) {
    let c;
    try { c = await obtenerCuentaPorSerieFolio(f); } catch (err) {
      console.warn(`[CuentasClientes] Kore no respondió la nota ${k}: ${err.response?.status ?? err.message}`);
      break; // Kore saturado: las demás en la siguiente corrida
    }
    if (!c?.nombre) { _notaNoEnKore.set(k, Date.now()); continue; }
    await KoreRemision.updateOne({ rfc, serie: f.serie, folio: f.folio }, { $set: {
      nombre: c.nombre, tipoPago: c.tipoPago, nombreTipoMovimiento: c.nombreTipoMovimiento, consultadoEn: new Date(),
      ...(c.liquidadaEl ? { liquidadaEl: c.liquidadaEl } : {}),
    } }, { upsert: true });
    nuevas++;
  }
  return nuevas;
}

/**
 * Venta sugerida solo por importe de los depósitos sin cliente probable (venta-por-importe.js).
 * De día solo pregunta a Kore si hay alguno sin calcular; ya con la lista, se revisan todos.
 */
async function _calcularPorImporte(sinIdentificar, { soloNuevos = false } = {}) {
  const buscan = sinIdentificar.filter(porImporte.aplica);
  if (!buscan.length || (soloNuevos && buscan.every(d => d.ventaSugerida))) return { depositos: 0, conVenta: 0 };
  const VentaSugerida = require('./VentaSugerida.model');
  const conMonto = d => ({ id: d.id, fecha: d.fecha, monto: _montoPorAplicar(d) });
  const pares = porImporte.emparejar(buscan.map(conMonto), sinIdentificar.filter(d => d.clase !== 'variacion').map(conMonto), await porImporte.cuentasConSaldo());
  // Una venta con otro depósito ya ligado en Bancos no se sugiere.
  const elegidas = [...pares.values()].map(c => ({ ...c }));
  await _pegarDepositosLigados(elegidas);
  const ligadas = new Set(elegidas.filter(c => c.depositosLigados.length).map(c => c.id));
  const cuentaDe = d => { const c = pares.get(d.id); return c && !ligadas.has(c.id) ? c : null; };
  await VentaSugerida.bulkWrite(buscan.map(d => porImporte.op(d, _montoPorAplicar(d), cuentaDe(d))), { ordered: false });
  return { depositos: buscan.length, conVenta: buscan.filter(cuentaDe).length };
}

/** La venta sugerida por importe que ya se ligó a un depósito en Bancos deja de sugerirse sin esperar al recálculo. */
async function _quitarImporteYaLigado(depositos) {
  const cuentas = depositos.map(d => ({ ...d.ventaSugerida.cuentas[0], d }));
  await _pegarDepositosLigados(cuentas);
  for (const c of cuentas) if (c.depositosLigados.length) c.d.ventaSugerida = { ...c.d.ventaSugerida, tipo: null, nombre: null, cuentas: [] };
}

async function _calcularVentas({ soloNuevos }) {
  const VentaSugerida = require('./VentaSugerida.model');
  const inicio = Date.now();
  await _traerNotasDeConceptos().catch(err => console.warn(`[CuentasClientes] notas del concepto: ${err.message}`));
  let { depositos } = await sugerencias({ todos: true, estatus: 'ambos' });
  const sinIdentificar = depositos;
  let plataformas = depositos.filter(d => !d.candidatos.length && d.clase === 'plataforma' && CLIENTE_PLATAFORMA[d.claseDetalle]);
  depositos = depositos.filter(d => d.candidatos.length);
  // Cálculos viejos (antes del 14-dic: sin ventas sugeridas ni "posible anticipo"): se rehacen de
  // día con las cuentas ya guardadas, SIN consultar a Kore (2026-12-14, usuario: "¿por qué tengo que
  // abrir cada una para que tenga su información?").
  let viejos = [];
  if (soloNuevos) {
    viejos = depositos.filter(d => _ventaVieja(d.ventaSugerida));
    depositos = depositos.filter(d => !d.ventaSugerida); plataformas = plataformas.filter(d => !d.ventaSugerida);
  }
  const porCliente = new Map(); // nombre → pendientes (una consulta a Kore por cliente)
  const ops = [];
  let conVenta = 0;
  for (const d of plataformas) {
    try {
      const r = await _calcPlataforma(d);
      if (!r) continue;
      const op = _opPlataforma(d, r);
      if (op.updateOne.update.$set.tipo) conVenta++;
      ops.push(op);
    } catch (_) { /* Kore no respondió: se queda el cálculo anterior */ }
  }
  for (const d of depositos) {
    const { op, elegido } = await _opVenta(d, porCliente);
    if (elegido) conVenta++;
    ops.push(op);
  }
  const guardadas = new Map();
  for (const d of viejos) {
    const { op, elegido, faltan } = await _opVenta(d, guardadas, { soloGuardado: true });
    if (faltan) continue; // sin consulta guardada de algún cliente: se queda para la noche / al abrir
    if (elegido) conVenta++;
    ops.push(op);
  }
  if (ops.length) await VentaSugerida.bulkWrite(ops, { ordered: false });
  // Al final y aparte: si Kore falla aquí, lo de los clientes probables ya quedó guardado.
  const imp = await _calcularPorImporte(sinIdentificar, { soloNuevos })
    .catch(err => { console.warn(`[CuentasClientes] venta por importe: ${err.message}`); return { depositos: 0, conVenta: 0 }; });
  conVenta += imp.conVenta;
  return { depositos: depositos.length + plataformas.length + imp.depositos, conVenta, clientes: porCliente.size, segundos: Math.round((Date.now() - inicio) / 1000) };
}

/**
 * Recalcula en vivo la venta sugerida de UN depósito (al abrirlo en la pantalla) y la guarda.
 * Usa la caché de 10 min de Kore por cliente.
 */
async function recalcularVentaDeposito(id) {
  const VentaSugerida = require('./VentaSugerida.model');
  // La nota escrita en el concepto ("pago nota A0…") se busca en Kore al abrirlo (2026-12-15).
  await _traerNotasDeConceptos({ ids: [id] }).catch(() => {});
  const { depositos } = await sugerencias({ todos: true, estatus: 'ambos' });
  const d = depositos.find(x => x.id === String(id));
  if (!d) return null; // ya se identificó
  const liquidacion = _liquidacionLigadas(d);
  if (!d.candidatos?.length) {
    let v = d.ventaSugerida?.tipo === porImporte.TIPO ? d.ventaSugerida : null;
    // Solo por importe: se confirma en Kore que esa venta siga pendiente con ese saldo.
    if (v && !(await porImporte.siguePendiente(v.cuentas[0], _montoPorAplicar(d)))) {
      await VentaSugerida.bulkWrite([porImporte.op(d, _montoPorAplicar(d), null)]);
      v = null;
    }
    return { ventaSugerida: v, liquidacion: await liquidacion, candidatos: [] };
  }
  const { op } = await _opVenta(d, new Map());
  await VentaSugerida.bulkWrite([op]);
  const v = await VentaSugerida.findOne({ movId: d.id }).lean();
  return { ventaSugerida: _ventaParaPantalla(v, _montoPorAplicar(d)), liquidacion: await liquidacion, candidatos: d.candidatos };
}

/** Saldo con el descuento de pronto pago de una cuenta cruda de Kore (null si no hay). */
function _descuentoDeCuenta(raw) {
  const saldo = _r2(raw?.SaldoActual);
  const calc = _r2(raw?.SaldoActualCalculado);
  if (!(saldo > TOL) || !(calc > TOL) || calc >= saldo - TOL) return null;
  const p = (raw.Descuentos ?? [])[0] ?? {};
  return { saldo: calc, monto: _r2(saldo - calc), porcentaje: p.Porcentaje ?? null, politica: p.NombrePolitica ?? null };
}

/**
 * Con qué se liquidó una cuenta según sus movimientos en Kore: pagos (abonos ABO),
 * bonificaciones (descuento de pronto pago, SerieOrigen/Serie BON) y otros abonos (NC…).
 */
function _liquidacionDeCuenta(raw) {
  let pagos = 0, bonificaciones = 0, otros = 0;
  for (const m of raw?.Movimientos ?? []) {
    const t = -(Number(m.Total) || 0);
    if (t <= 0 || m.Reversion) continue;
    if (m.SerieOrigen === 'BON' || m.Serie === 'BON') bonificaciones += t;
    else if (m.Serie === 'ABO') pagos += t;
    else otros += t;
  }
  return { total: _r2(raw?.Total), pagos: _r2(pagos), bonificaciones: _r2(bonificaciones), otros: _r2(otros), saldo: _r2(raw?.SaldoActual) };
}

/** Para un depósito ya ligado: la liquidación en Kore de cada cuenta ligada (por remisión). */
async function _liquidacionLigadas(d) {
  const ids = (d.yaLigado?.detalle ?? []).map(x => x.erpId).filter(Boolean);
  if (!ids.length) return null;
  try {
    const { obtenerDetalleCuentasSistema } = require('../erp/kore-caja.service');
    const raws = await obtenerDetalleCuentasSistema(ids);
    const porId = new Map(raws.map(r => [String(r.Id), r]));
    const out = {};
    for (const x of d.yaLigado.detalle) { const r = porId.get(String(x.erpId)); if (r) out[x.remision] = _liquidacionDeCuenta(r); }
    return out;
  } catch { return null; }
}

/** Pega a cada cuenta su saldo con descuento de pronto pago (una consulta a Kore por cada 40). */
async function _pegarDescuentos(cuentas) {
  const ids = cuentas.map(c => c.id).filter(id => /^[0-9a-f]{24}$/i.test(String(id)));
  if (!ids.length) return null;
  try {
    const { obtenerDetalleCuentasSistema } = require('../erp/kore-caja.service');
    const porId = new Map((await obtenerDetalleCuentasSistema(ids)).map(r => [String(r.Id), r]));
    for (const c of cuentas) c.conDescuento = _descuentoDeCuenta(porId.get(String(c.id))) ;
    return null;
  } catch (err) {
    return `No se pudieron leer los descuentos de pronto pago en Kore (${err.message}).`;
  }
}

/** Cálculo de antes del 14-dic: no cuadró, sin ventas sugeridas, sin "posible anticipo" ni aviso de Kore. */
const _ventaVieja = v => !!v && !v.tipo && !(v.aproximadas?.length) && !v.sinPendientes && !v.advertencia;

/**
 * `soloGuardado`: usa la última consulta guardada de cada cliente, sin preguntar a Kore; si a
 * algún cliente no la tiene, devuelve `faltan: true` y no se calcula.
 */
async function _opVenta(d, porCliente, { soloGuardado = false } = {}) {
    const monto = _montoPorAplicar(d);
    if (soloGuardado) {
      const Guardados = require('./PendientesGuardados.model');
      for (const c of d.candidatos.filter(x => !x.menor).slice(0, 3)) {
        if (!c.nombre || porCliente.has(c.nombre)) continue;
        const g = await Guardados.findOne({ clave: `${String(c.nombre).trim().toUpperCase()}|${MESES_PENDIENTES}` }).lean();
        porCliente.set(c.nombre, g ? { cuentas: g.r?.cuentas ?? [], advertencia: g.r?.advertencia ?? null } : { cuentas: [], falta: true });
      }
      if (d.candidatos.filter(x => !x.menor).slice(0, 3).every(c => !c.nombre || porCliente.get(c.nombre)?.falta)) return { op: null, elegido: null, faltan: true };
    }
    let falta = false; // algún cliente sin consulta guardada: no se puede decir "posible anticipo"
    let elegido = null;
    let advertencia = null;
    let aprox = null; // primer cliente con cuentas que se acercan (si nadie cuadra exacto)
    // Posible anticipo (2026-12-14): ningún cliente probable tiene cuentas con saldo en Kore.
    let conPendientes = false;
    let consultados = 0;
    for (const c of d.candidatos.filter(x => !x.menor).slice(0, 3)) {
      if (!c.nombre) continue;
      if (!porCliente.has(c.nombre)) {
        try { porCliente.set(c.nombre, await pendientesCliente({ nombre: c.nombre, rfc: c.rfc })); }
        catch (err) { porCliente.set(c.nombre, { cuentas: [], advertencia: `Kore no respondió: ${err.message}` }); }
      }
      const p = porCliente.get(c.nombre);
      if (p.falta) { falta = true; continue; }
      if (p.advertencia) advertencia = p.advertencia;
      consultados++;
      if (p.cuentas.some(k => k.saldo > TOL)) conPendientes = true;
      // Las cuentas a las que el depósito ya está ligado no se vuelven a sugerir.
      const yaFacturas = new Set(d.yaLigado?.facturas ?? []);
      const m = _mejorCoincidencia(p.cuentas.filter(k => !yaFacturas.has(k.remision)), monto, { fechaDeposito: d.fecha });
      if (m.tipo) { elegido = { ...m, rfc: c.rfc, nombre: c.nombre }; break; }
      if (!aprox && m.aproximadas.length) aprox = { rfc: c.rfc, nombre: c.nombre, aproximadas: m.aproximadas };
    }
    const limpia = x => ({ id: String(x.id), remision: x.remision, factura: x.factura, fecha: x.fecha ? String(x.fecha) : null,
      total: x.total, saldo: x.saldo, almacen: x.almacen, conDescuento: x.conDescuento ?? null });
    const op = { updateOne: {
      filter: { movId: d.id },
      update: { $set: {
        deposito: monto, rfc: elegido?.rfc ?? aprox?.rfc ?? null, nombre: elegido?.nombre ?? aprox?.nombre ?? null,
        tipo: elegido?.tipo ?? null,
        cuentas: (elegido?.cuentas ?? []).map(limpia), alternativas: elegido?.alternativas ?? 0,
        aproximadas: elegido ? [] : (aprox?.aproximadas ?? []).map(a => ({ cuenta: limpia(a.cuenta), dif: a.dif, porDescuento: !!a.porDescuento })),
        advertencia: elegido ? null : advertencia, calculadoEn: new Date(),
        porImporte: false,
        // Si Kore no respondió no se sabe: no se marca como anticipo.
        sinPendientes: !elegido && consultados > 0 && !conPendientes && !advertencia && !falta,
      } },
      upsert: true,
    } };
    return { op, elegido };
}

const MESES_PENDIENTES = 6;
const VENTANA_DIAS = 30; // Kore no acepta rangos de más de 31 días
const _cachePendientes = new Map(); // nombre normalizado → { en, r }
const TTL_PENDIENTES = 10 * 60 * 1000;

/**
 * Nombres con los que el cliente está en Kore, del catálogo (Excel "Clientes-ids") por RFC.
 * Si hay varios (duplicados), primero el que se parece al nombre de las facturas; máx. 2.
 */
async function _nombresKore(rfc, nombre) {
  const r = String(rfc ?? '').trim().toUpperCase();
  if (!r || /^X[AE]XX/.test(r)) return []; // RFC genérico: no identifica a un cliente
  const { ClienteCatalogo } = require('./ClienteCatalogo.model');
  const cat = await ClienteCatalogo.find({ rfc: r }).select('nombre').limit(20).lean().catch(() => []);
  const ns = [...new Set(cat.map(c => String(c.nombre ?? '').trim().replace(/\s+/g, ' ').toUpperCase()).filter(Boolean))];
  ns.sort((a, b) => Number(mismoCliente(b, nombre)) - Number(mismoCliente(a, nombre)));
  return ns.slice(0, 2);
}

/**
 * Cuentas por cobrar con saldo del cliente en Kore (últimos 6 meses, ventanas de 30 días).
 * Kore filtra por texto del nombre (y no encuentra algunas palabras sueltas, p. ej.
 * "ALEJANDRO"), así que (2026-12-11):
 *  - con RFC en el catálogo: se busca con el nombre EXACTO de Kore (una sola búsqueda);
 *  - sin él: el nombre de las facturas y, si no sale nada, la palabra más distintiva,
 *    una ventana a la vez para no provocar el 429 (demasiadas consultas) de Kore.
 */
async function pendientesCliente({ nombre, rfc = null, meses = MESES_PENDIENTES, guardado = false }) {
  const n = String(nombre ?? '').trim();
  if (!n) throw new BadRequestError('Falta el nombre del cliente');
  const clave = `${n.toUpperCase()}|${meses}`;
  const c = _cachePendientes.get(clave);
  if (c && Date.now() - c.en < TTL_PENDIENTES) return { ...c.r, guardadoEn: null };
  const Guardados = require('./PendientesGuardados.model');
  // `guardado`: respuesta instantánea con la última consulta guardada (la pantalla la
  // muestra y pide la actualización en vivo aparte). Sin guardado → consulta normal.
  if (guardado) {
    const g = await Guardados.findOne({ clave }).lean();
    if (g) return { ...g.r, guardadoEn: g.en };
  }

  const { sincronizarCuentasPendientes } = require('../erp/erp-sync.service');
  const palabra = palabraBusqueda(n);
  const deCatalogo = await _nombresKore(rfc, n);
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
  const consultar = async (termino, aLaVez) => {
    for (let i = 0; i < ventanas.length; i += aLaVez) {
      const resp = await Promise.all(ventanas.slice(i, i + aLaVez).map(([d, h]) =>
        sincronizarCuentasPendientes({ fechaDesde: `${d}T00:00:00-06:00`, fechaHasta: `${h}T23:59:59-06:00`, estadoCobro: 'pendiente', nombrePersona: termino })
          .catch(() => { fallidas++; return { raw: [] }; })));
      for (const { raw } of resp) {
        for (const cta of raw ?? []) {
          if (!(Number(cta.saldoActual) > 0.009)) continue;
          if (!(deCatalogo.length ? deCatalogo.some(k => mismoCliente(cta.nombrePersona, k)) : mismoCliente(cta.nombrePersona, n))) continue;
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
  };
  let buscadoCon;
  if (deCatalogo.length) {
    // Nombre exacto de Kore: 3 ventanas a la vez (6 meses = 2 vueltas, ~7 s).
    buscadoCon = deCatalogo.join(' / ');
    for (const k of deCatalogo) await consultar(k, 3);
  } else {
    // Sin catálogo: nombre de las facturas y, si no sale nada, la palabra; una a la vez.
    const busquedas = [...new Set([n.replace(/\s+/g, ' ').toUpperCase(), palabra].filter(Boolean))];
    buscadoCon = busquedas[0];
    for (const termino of busquedas) {
      buscadoCon = termino;
      fallidas = 0;
      await consultar(termino, 1);
      if (vistas.size || fallidas) break;
    }
  }
  const cuentas = [...vistas.values()].sort((a, b) => String(b.fecha).localeCompare(String(a.fecha)));
  await _pegarDepositosLigados(cuentas);
  const avisoDesc = await _pegarDescuentos(cuentas);
  const avisos = [fallidas ? `Kore no respondió ${fallidas} de ${ventanas.length} consultas; puede faltar alguna cuenta.` : null, avisoDesc].filter(Boolean);
  const r = { nombre: n, palabra: buscadoCon, nombreKore: deCatalogo[0] ?? null, meses: totalDias / 30, cuentas, saldoTotal: _r2(cuentas.reduce((s, x) => s + x.saldo, 0)),
    advertencia: avisos.length ? avisos.join(' ') : null };
  if (!avisos.length) {
    _cachePendientes.set(clave, { en: Date.now(), r });
    await Guardados.updateOne({ clave }, { $set: { r, en: new Date() } }, { upsert: true }).catch(() => {});
  }
  return { ...r, guardadoEn: null };
}

/** Excel: hoja de cuentas → clientes (con los filtros de la pantalla) y hoja de no identificados con sugerencia. */
async function excel({ q, tipo, banco } = {}) {
  const ExcelJS = require('exceljs');
  const [ctas, sug, sugPc] = await Promise.all([listar({ q, tipo, limite: Infinity }), sugerencias({ banco }),
    sugerencias({ banco, estatus: 'por_conciliar' })]);
  const ETQ = { cuenta: 'Cuenta BBVA', clabe: 'CLABE', emisor: 'Emisor (Banamex)', referencia: 'Referencia SPEI (BBVA)', netcash: 'Net Cash BBVA', ordenante: 'Ordenante (BBVA SITC)' };
  const wb = new ExcelJS.Workbook();
  const MONEDA = '"$"#,##0.00';
  const FECHA = 'dd/mm/yyyy';
  const _f = d => (d ? new Date(d) : null);
  const _encabezado = ws => {
    const r = ws.getRow(1);
    r.font = { bold: true, color: { argb: 'FFFFFFFF' } };
    r.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF1D4ED8' } };
    ws.views = [{ state: 'frozen', ySplit: 1 }];
    ws.autoFilter = { from: { row: 1, column: 1 }, to: { row: 1, column: ws.columns.length } };
  };

  const ws1 = wb.addWorksheet('Cuentas y clientes');
  ws1.columns = [
    { header: 'Tipo', key: 'tipo', width: 16 }, { header: 'Cuenta / CLABE / Emisor', key: 'valor', width: 32 },
    { header: 'Banco', key: 'banco', width: 11 }, { header: 'Clientes de la cuenta', key: 'nCli', width: 10 },
    { header: 'Cliente', key: 'nombre', width: 42 }, { header: 'RFC', key: 'rfc', width: 15 },
    { header: 'Principal', key: 'principal', width: 10 }, { header: '% de los pagos', key: 'part', width: 10 },
    { header: 'Depósitos', key: 'dep', width: 10 }, { header: 'Total', key: 'total', width: 15, style: { numFmt: MONEDA } },
    { header: 'Primer pago', key: 'primer', width: 12, style: { numFmt: FECHA } }, { header: 'Último pago', key: 'ultimo', width: 12, style: { numFmt: FECHA } },
    { header: 'Facturas (últimas 30)', key: 'facturas', width: 60 },
  ];
  for (const c of ctas.cuentas) {
    for (const cl of c.clientes) {
      const row = ws1.addRow({ tipo: ETQ[c.tipo] ?? c.tipo, valor: c.valor, banco: c.banco, nCli: c.clientes.length, nombre: cl.nombre, rfc: cl.rfc,
        principal: c.clientes.length > 1 ? (cl.principal ? 'Sí' : 'Ocasional') : '', part: cl.participacion / 100,
        dep: cl.depositos, total: cl.total, primer: _f(cl.primerPago), ultimo: _f(cl.ultimoPago), facturas: (cl.facturas ?? []).join(', ') });
      row.getCell('part').numFmt = '0.0%';
      if (c.clientes.length > 1) row.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFFFF7D6' } };
    }
  }
  _encabezado(ws1);

  // 2026-12-15: misma hoja para los No identificados y para los Por conciliar de Bancos.
  const _hojaSugeridos = (nombre, depositos) => {
    const ws2 = wb.addWorksheet(nombre);
    ws2.columns = [
      { header: 'Fecha', key: 'fecha', width: 12, style: { numFmt: FECHA } }, { header: 'Banco', key: 'banco', width: 11 },
      { header: 'Folio', key: 'folio', width: 14 }, { header: 'Autorización', key: 'aut', width: 14 },
      { header: 'Depósito', key: 'dep', width: 14, style: { numFmt: MONEDA } }, { header: 'Clase', key: 'clase', width: 22 },
      { header: 'Tipo', key: 'tipo', width: 16 },
      { header: 'Cuenta / CLABE / Emisor', key: 'valor', width: 30 }, { header: 'Cliente probable', key: 'nombre', width: 42 },
      { header: 'RFC', key: 'rfc', width: 15 }, { header: '% de los pagos de la cuenta', key: 'part', width: 12 },
      { header: 'Pagos desde la cuenta', key: 'pagos', width: 10 }, { header: 'Último pago', key: 'ultimo', width: 12, style: { numFmt: FECHA } },
      { header: 'Venta sugerida', key: 'venta', width: 40 },
      { header: 'Cómo cuadra', key: 'como', width: 16 },
      { header: 'Concepto', key: 'concepto', width: 70 },
    ];
    const COMO = { saldo: 'Saldo exacto', total: 'Total exacto', suma: 'Suma de saldos', descuento: 'Con descuento pronto pago', descuento_vencido: 'Con pronto pago (incluye vencido)' };
    const _textoPlataforma = v => {
      const pl = v.plataforma ?? {};
      const que = v.cuentas.length ? v.cuentas.map(k => k.remision).join(' + ') : (pl.tramo ? `ventas del ${pl.tramo.desde} al ${pl.tramo.hasta}` : '');
      return `${que} (comisión ${pl.pct ?? '?'} %)${v.alternativas ? ` · ⚠ +${v.alternativas} opciones` : ''}`;
    };
    const CLASE = { variacion: 'Con variación', efectivo: 'Efectivo', plataforma: 'Plataforma', otros: 'Otros (no es cliente)', cliente: 'Cliente' };
    for (const d of depositos) {
      const v = d.ventaSugerida;
      const clase = `${CLASE[d.clase] ?? ''}${d.claseDetalle ? ` · ${d.claseDetalle}` : ''}`;
      if (!d.candidatos.length) {
        ws2.addRow({ fecha: _f(d.fecha), banco: d.banco, folio: d.folio, aut: d.numeroAutorizacion, dep: d.deposito, clase,
          tipo: d.huella ? (ETQ[d.huella.tipo] ?? d.huella.tipo) : '', valor: d.huella?.valor ?? '', concepto: d.concepto,
          venta: d.yaLigado ? d.yaLigado.facturas.join(', ') : (d.efectivo?.fichas?.find(f => f.cuadra) ? `Ficha ${d.efectivo.fichas.find(f => f.cuadra).folio}`
            : (v?.tipo === 'plataforma' ? _textoPlataforma(v)
              : v?.tipo === porImporte.TIPO ? `${v.cuentas[0].factura || v.cuentas[0].remision} · ${v.nombre ?? 'sin nombre'}` : '')),
          como: v?.tipo === porImporte.TIPO ? 'Solo coincide el importe: confirmar antes de ligar' : d.sugerencia ? `${d.sugerencia.tipo === 'anticipo' ? 'Posible anticipo' : 'Otros ingresos'}: ${d.sugerencia.motivo}` : '' });
        continue;
      }
      for (const cl of d.candidatos) {
        const row = ws2.addRow({ fecha: _f(d.fecha), banco: d.banco, folio: d.folio, aut: d.numeroAutorizacion, dep: d.deposito, clase,
          tipo: d.huella ? (ETQ[d.huella.tipo] ?? d.huella.tipo) : (cl.deFolio ? 'Folio en concepto' : cl.deLigado ? 'Ya ligado en Bancos' : ''), valor: d.huella?.valor ?? cl.deFolio ?? cl.deLigado ?? '',
          nombre: cl.nombre, rfc: cl.rfc, part: cl.participacion != null ? cl.participacion / 100 : null,
          pagos: cl.depositos, ultimo: _f(cl.ultimoPago), concepto: d.concepto,
          venta: v?.tipo && v.rfc === cl.rfc ? v.cuentas.map(k => k.factura || k.remision).join(' + ')
            : (v?.aproximadas?.length && v.rfc === cl.rfc ? v.aproximadas.map(a => `${a.cuenta.factura || a.cuenta.remision} (dif ${a.dif.toFixed(2)})`).join(', ')
              : (d.sugerencia ? (d.sugerencia.tipo === 'anticipo' ? 'Posible anticipo' : 'Otros ingresos') : '')),
          // 2026-12-14 (pedido del usuario): las aproximadas se llaman solo "Venta sugerida".
          como: v?.tipo && v.rfc === cl.rfc ? COMO[v.tipo] : (v?.aproximadas?.length && v.rfc === cl.rfc ? 'Venta sugerida'
            : (d.sugerencia ? d.sugerencia.motivo : '')) });
        row.getCell('part').numFmt = '0.0%';
        if (v?.tipo && v.rfc === cl.rfc) { row.getCell('venta').fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFDCFCE7' } }; }
        else if (v?.aproximadas?.length && v.rfc === cl.rfc) { row.getCell('venta').fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFFEF3C7' } }; }
        else if (d.sugerencia) { row.getCell('venta').fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFBAE6FD' } }; }
        if (cl.principal) row.getCell('nombre').font = { bold: true };
      }
    }
    _encabezado(ws2);
  };
  _hojaSugeridos('No identificados sugeridos', sug.depositos);
  _hojaSugeridos('Por conciliar', sugPc.depositos);

  const hoy = new Date().toISOString().slice(0, 10);
  return { buffer: await wb.xlsx.writeBuffer(), filename: `cuentas-y-clientes-${hoy}.xlsx` };
}

module.exports = {
  _masReciente, _ventaVieja, reconstruir, listar, sugerencias, pendientesCliente, historial, excel, calcularVentasSugeridas, calcularTrasCarga, recalcularVentaDeposito,
  ventasPlataforma, _calcPlataforma, _calcularPorImporte, _quitarImporteYaLigado, _traerNotasDeConceptos, _opPlataforma, _marcarParticipacion, _mejorCoincidencia, _yaLigado, clasificar, sugerenciaSinVenta, _descuentoDeCuenta, _liquidacionDeCuenta, APROX_PCT, APROX_MAX };
