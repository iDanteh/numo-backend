'use strict';

// Catálogo de clientes de Kore para Reportes › Cuentas y clientes (2026-12-11).
// Se carga desde el Excel "Clientes-ids" que se baja de Kore (id, Nombrecte, rfc...).
const { ClienteCatalogo, CatalogoCarga } = require('./ClienteCatalogo.model');
const { paresDeTexto, nombreEnTexto, _palabras, _norm, coincideEmisor, palabrasEmisor } = require('./huella-ordenante');
const { BadRequestError } = require('../../shared/errors/AppError');

const RFC_GENERICOS = new Set(['XAXX010101000', 'XEXX010101000']);
const LOTE = 5000;

const _rfc = v => {
  const r = String(v ?? '').trim().toUpperCase();
  return /^[A-ZÑ&]{3,4}\d{6}[A-Z0-9]{3}$/.test(r) && !RFC_GENERICOS.has(r) ? r : null;
};

/**
 * Lee el Excel (con streaming: 69 mil filas) y reemplaza el catálogo completo.
 * Columnas por nombre de encabezado: id, Nombrecte (o razon_social + apellidos), rfc.
 */
async function cargarExcel(buffer, { por = null, archivo = null } = {}) {
  const ExcelJS = require('exceljs');
  const { Readable } = require('stream');
  const reader = new ExcelJS.stream.xlsx.WorkbookReader(Readable.from(buffer), { sharedStrings: 'cache', worksheets: 'emit' });
  const filas = [];
  let col = null;
  for await (const ws of reader) {
    for await (const row of ws) {
      const v = i => { const x = row.getCell(i).value; return x == null ? '' : String(typeof x === 'object' ? (x.text ?? x.result ?? '') : x).trim(); };
      if (!col) {
        const h = {};
        row.eachCell((c, i) => { h[String(c.value ?? '').trim().toLowerCase()] = i; });
        if (!h.id || !(h.nombrecte || h.razon_social)) throw new BadRequestError('El Excel debe traer las columnas id y Nombrecte (o razon_social).');
        col = h;
        continue;
      }
      let nombre = col.nombrecte ? v(col.nombrecte) : '';
      if (!nombre) nombre = [col.razon_social, col.apellido_p, col.apellido_m].filter(Boolean).map(v).join(' ');
      nombre = nombre.replace(/\s+/g, ' ').trim();
      if (!nombre) continue;
      const ps = _palabras(nombre);
      filas.push({ kid: v(col.id) || null, nombre, rfc: col.rfc ? _rfc(v(col.rfc)) : null, palabras: [...new Set(ps)],
        clave: ps.join(' '), nombreInvalido: _nombreInvalido(nombre) });
    }
    break; // solo la primera hoja
  }
  if (filas.length < 100) throw new BadRequestError(`El Excel solo trae ${filas.length} clientes; ¿es el archivo correcto?`);
  await ClienteCatalogo.deleteMany({});
  for (let i = 0; i < filas.length; i += LOTE) await ClienteCatalogo.insertMany(filas.slice(i, i + LOTE), { ordered: false });
  const carga = await CatalogoCarga.create({ en: new Date(), por, archivo, total: filas.length });
  _cacheEmisor.clear();
  return { total: filas.length, conRfc: filas.filter(f => f.rfc).length, en: carga.en };
}

/** Nombre que no identifica a nadie: menos de 4 letras, una letra repetida o puras palabras de 1–2 letras. */
function _nombreInvalido(nombre) {
  const letras = _norm(nombre).replace(/[^A-Z]/g, '');
  const ps = _palabras(nombre);
  return letras.length < 4 || /^(.)\1*$/.test(letras) || !ps.length || ps.every(p => p.length <= 2);
}

const _esc = s => String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

/** Buscador del catálogo: por RFC (exacto o inicio), id de Kore, o palabras del nombre. */
async function buscar({ q = '', pagina = 1, limite = 50 } = {}) {
  const t = String(q).trim();
  let filtro = {};
  if (t) {
    const T = t.toUpperCase();
    const ps = _palabras(t);
    filtro = { $or: [
      { rfc: new RegExp(`^${_esc(T)}`) },
      { kid: t },
      ...(ps.length ? [{ palabras: { $all: ps.map(p => new RegExp(`^${_esc(p)}`)) } }] : []),
    ] };
  }
  const lim = Math.min(Number(limite) || 50, 200);
  const skip = (Math.max(Number(pagina) || 1, 1) - 1) * lim;
  const [total, clientes] = await Promise.all([
    ClienteCatalogo.countDocuments(filtro),
    ClienteCatalogo.find(filtro).sort({ nombre: 1 }).skip(skip).limit(lim).select('kid nombre rfc nombreInvalido -_id').lean(),
  ]);
  return { total, pagina: Math.max(Number(pagina) || 1, 1), limite: lim, clientes };
}

const TIPOS_DUP = ['rfc', 'nombre', 'rfc_distinto', 'invalidos'];

function _pipelineDup(tipo) {
  if (tipo === 'rfc') {
    return [{ $match: { rfc: { $ne: null } } },
      { $group: { _id: '$rfc', n: { $sum: 1 }, clientes: { $push: { kid: '$kid', nombre: '$nombre', rfc: '$rfc' } } } },
      { $match: { n: { $gt: 1 } } }];
  }
  return [{ $match: { nombreInvalido: { $ne: true }, clave: { $nin: [null, ''] } } },
    { $group: { _id: '$clave', n: { $sum: 1 }, rfcs: { $addToSet: '$rfc' }, clientes: { $push: { kid: '$kid', nombre: '$nombre', rfc: '$rfc' } } } },
    { $match: { n: { $gt: 1 } } },
    { $addFields: { nRfc: { $size: { $filter: { input: '$rfcs', cond: { $ne: ['$$this', null] } } } } } },
    { $match: tipo === 'rfc_distinto' ? { nRfc: { $gte: 2 } } : { nRfc: { $lte: 1 } } }];
}

/**
 * Posibles duplicados del catálogo:
 * - rfc: mismo RFC en varios clientes (duplicado, o sucursales/dependencias de la misma razón social).
 * - nombre: mismo nombre (palabras en orden) y a lo más un RFC → probablemente el mismo cliente dado de alta varias veces.
 * - rfc_distinto: mismo nombre con RFCs distintos → homónimos o un RFC mal capturado (p. ej. 1 por I).
 * - invalidos: nombres que no identifican a nadie ("0 0", "X X").
 */
async function duplicados({ tipo = 'rfc', q = '', pagina = 1, limite = 50 } = {}, { sinTope = false } = {}) {
  if (!TIPOS_DUP.includes(tipo)) throw new BadRequestError('Tipo de duplicado no válido');
  // La pantalla pide de 50 en 50 (tope 500). El Excel pide todo (sinTope): antes la hoja "Nombres no
  // válidos" se cortaba en 500 aunque fueran 1,997 (2026-12-18, pedido del usuario).
  const lim = sinTope ? Math.max(Number(limite) || 50, 1) : Math.min(Number(limite) || 50, 500);
  const skip = (Math.max(Number(pagina) || 1, 1) - 1) * lim;
  if (tipo === 'invalidos') {
    const f = { nombreInvalido: true };
    const [total, clientes] = await Promise.all([ClienteCatalogo.countDocuments(f),
      ClienteCatalogo.find(f).sort({ nombre: 1 }).skip(skip).limit(lim).select('kid nombre rfc -_id').lean()]);
    return { tipo, total, grupos: [{ clave: 'Nombres no válidos', n: total, clientes }] };
  }
  const t = _norm(q);
  const filtroQ = t ? [{ $match: { $or: [{ _id: new RegExp(_esc(t)) }, { 'clientes.nombre': new RegExp(_esc(t), 'i') }] } }] : [];
  const [r] = await ClienteCatalogo.aggregate([..._pipelineDup(tipo), ...filtroQ, { $sort: { n: -1, _id: 1 } },
    { $facet: { total: [{ $count: 'n' }], clientes: [{ $group: { _id: null, n: { $sum: '$n' } } }],
      grupos: [{ $skip: skip }, { $limit: lim }, { $project: { _id: 0, clave: '$_id', n: 1, clientes: 1 } }] } }]).allowDiskUse(true);
  return { tipo, total: r?.total[0]?.n ?? 0, clientes: r?.clientes[0]?.n ?? 0, grupos: r?.grupos ?? [] };
}

/** Cuántos grupos (y clientes) hay de cada tipo de duplicado. */
async function resumenDuplicados() {
  const out = {};
  for (const tipo of ['rfc', 'nombre', 'rfc_distinto']) {
    const [r] = await ClienteCatalogo.aggregate([..._pipelineDup(tipo), { $group: { _id: null, grupos: { $sum: 1 }, clientes: { $sum: '$n' } } }]).allowDiskUse(true);
    out[tipo] = { grupos: r?.grupos ?? 0, clientes: r?.clientes ?? 0 };
  }
  const inv = await ClienteCatalogo.countDocuments({ nombreInvalido: true });
  out.invalidos = { grupos: inv ? 1 : 0, clientes: inv };
  return out;
}

/** Excel con todos los posibles duplicados (una hoja por tipo). */
async function excelDuplicados() {
  const ExcelJS = require('exceljs');
  const wb = new ExcelJS.Workbook();
  const hojas = { rfc: 'Mismo RFC', nombre: 'Mismo nombre', rfc_distinto: 'Nombre con RFC distinto', invalidos: 'Nombres no válidos' };
  for (const [tipo, titulo] of Object.entries(hojas)) {
    const ws = wb.addWorksheet(titulo);
    ws.columns = [{ header: 'Grupo', key: 'g', width: 8 }, { header: 'Repetido', key: 'clave', width: 40 }, { header: 'Veces', key: 'n', width: 8 },
      { header: 'Id Kore', key: 'kid', width: 28 }, { header: 'Nombre', key: 'nombre', width: 50 }, { header: 'RFC', key: 'rfc', width: 16 }];
    const { grupos } = await duplicados({ tipo, limite: 1000000, pagina: 1 }, { sinTope: true });
    let g = 0;
    // Todos los grupos (los más repetidos primero), igual que en la pantalla (2026-12-18: antes hasta 500).
    for (const gr of grupos) {
      g++;
      for (const c of gr.clientes) {
        const row = ws.addRow({ g, clave: gr.clave, n: gr.n, kid: c.kid, nombre: c.nombre, rfc: c.rfc ?? '' });
        if (g % 2 === 0) row.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFF8FAFC' } };
      }
    }
    ws.getRow(1).font = { bold: true };
    ws.views = [{ state: 'frozen', ySplit: 1 }];
  }
  const hoy = new Date().toISOString().slice(0, 10);
  return { buffer: await wb.xlsx.writeBuffer(), filename: `catalogo-clientes-duplicados-${hoy}.xlsx` };
}

const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;

/**
 * Ficha de un cliente (clic en el catálogo, 2026-12-11): datos del catálogo y sus posibles
 * duplicados, cuentas/CLABEs que le han pagado, facturas emitidas a su RFC en NUMO y
 * depósitos no identificados que se le sugieren. Solo lectura. Las facturas con saldo en
 * Kore se piden aparte (GET /pendientes) porque tardan.
 */
async function fichaCliente({ kid, rfc, nombre } = {}) {
  const SEL = 'kid nombre rfc clave nombreInvalido -_id';
  let cli = kid ? await ClienteCatalogo.findOne({ kid: String(kid) }).select(SEL).lean() : null;
  // Abierto por RFC o nombre (no desde el catálogo): se toma su registro del catálogo si existe.
  if (!cli && _rfc(rfc)) cli = await ClienteCatalogo.findOne({ rfc: _rfc(rfc) }).select(SEL).lean();
  if (!cli && nombre && !_rfc(rfc)) {
    const ps = _palabras(String(nombre));
    if (ps.length) cli = await ClienteCatalogo.findOne({ clave: ps.join(' ') }).select(SEL).lean();
  }
  const R = _rfc(cli?.rfc ?? rfc);
  const nom = cli?.nombre ?? (nombre ? String(nombre).trim() : null);
  if (!cli && !R && !nom) throw new BadRequestError('Falta el cliente');
  if (!cli) cli = { kid: null, nombre: nom, rfc: R, nombreInvalido: nom ? _nombreInvalido(nom) : false };
  const clave = cli.clave ?? (nom ? _palabras(nom).join(' ') : null);

  const OrdenanteCliente = require('./OrdenanteCliente.model');
  const VentaSugerida = require('./VentaSugerida.model');
  const CFDI = require('../../../visor/models/CFDI');

  const [mismoRfc, mismoNombre, cuentas, cfdis, sugeridos] = await Promise.all([
    R ? ClienteCatalogo.find({ rfc: R }).select('kid nombre rfc -_id').limit(50).lean() : [],
    clave && !cli.nombreInvalido ? ClienteCatalogo.find({ clave }).select('kid nombre rfc -_id').limit(50).lean() : [],
    R ? OrdenanteCliente.find({ rfc: R }).sort({ ultimoPago: -1 }).limit(50)
      .select('clave tipo valor banco depositos total primerPago ultimoPago facturas -_id').lean() : [],
    R ? CFDI.find({ 'receptor.rfc': R, isActive: { $ne: false }, uuid: { $not: /^SINUUID/ } })
      .sort({ fecha: -1 }).limit(400)
      .select('uuid source serie folio fecha total tipoDeComprobante metodoPago formaPago erpStatus satStatus receptor.nombre -_id').lean() : [],
    VentaSugerida.find(R ? { rfc: R } : { nombre: nom }).sort({ calculadoEn: -1 }).limit(30)
      .select('movId deposito tipo cuentas.remision calculadoEn -_id').lean(),
  ]);

  // Una factura puede venir de ERP y de SAT: una sola, prefiriendo la de ERP.
  const porUuid = new Map();
  for (const c of cfdis) {
    const u = String(c.uuid).toUpperCase();
    const prev = porUuid.get(u);
    if (!prev || (prev.source !== 'ERP' && c.source === 'ERP')) porUuid.set(u, { ...c, satStatus: c.satStatus ?? prev?.satStatus });
  }
  const facturas = [...porUuid.values()].sort((a, b) => new Date(b.fecha) - new Date(a.fecha));
  const vigente = f => !['Cancelado', 'Deshabilitado', 'Cancelacion Pendiente'].includes(f.erpStatus) && f.satStatus !== 'Cancelado';
  const porAnio = new Map();
  for (const f of facturas) {
    if (!vigente(f) || f.tipoDeComprobante !== 'I') continue;
    const a = new Date(f.fecha).getFullYear();
    const x = porAnio.get(a) ?? { anio: a, facturas: 0, total: 0 };
    x.facturas++; x.total = _r2(x.total + (f.total || 0));
    porAnio.set(a, x);
  }

  // Depósitos sugeridos: solo los que siguen sin identificar.
  let depositos = [];
  if (sugeridos.length) {
    const BankMovement = require('../banks/BankMovement.model');
    const movs = await BankMovement.find({ _id: { $in: sugeridos.map(s => s.movId) }, isActive: { $ne: false } })
      .select('banco fecha deposito status erpLinks.folioFiscal').lean();
    const sinLigar = new Map(movs.filter(m => !(m.erpLinks ?? []).length).map(m => [String(m._id), m]));
    depositos = sugeridos.filter(s => sinLigar.has(String(s.movId))).map(s => {
      const m = sinLigar.get(String(s.movId));
      return { id: String(s.movId), banco: m.banco, fecha: m.fecha, deposito: m.deposito, tipo: s.tipo ?? null,
        remisiones: (s.cuentas ?? []).map(c => c.remision).filter(Boolean) };
    });
  }

  const nombreFacturas = facturas.find(f => f.receptor?.nombre)?.receptor?.nombre ?? null;
  const yo = x => (cli.kid && x.kid === cli.kid);
  return {
    cliente: { kid: cli.kid, nombre: cli.nombre, rfc: cli.rfc ?? R, nombreInvalido: !!cli.nombreInvalido, nombreEnFacturas: nombreFacturas },
    duplicados: {
      mismoRfc: mismoRfc.filter(x => !yo(x)),
      mismoNombre: mismoNombre.filter(x => !yo(x) && !(R && x.rfc === R)),
    },
    cuentas: cuentas.map(c => ({ ...c, total: _r2(c.total), facturas: (c.facturas ?? []).slice(0, 5) })),
    facturas: {
      total: facturas.length,
      vigentes: facturas.filter(vigente).length,
      porAnio: [...porAnio.values()].sort((a, b) => b.anio - a.anio),
      ultimas: facturas.slice(0, 30).map(f => ({
        factura: f.serie && f.folio ? `${f.serie}-${f.folio}` : f.uuid, fecha: f.fecha, total: _r2(f.total),
        tipo: f.tipoDeComprobante, metodoPago: f.metodoPago ?? null, formaPago: f.formaPago ?? null,
        estado: f.erpStatus ?? f.satStatus ?? null, vigente: vigente(f),
      })),
      limitado: cfdis.length >= 400,
    },
    depositosSugeridos: depositos,
  };
}

async function estado() {
  const u = await CatalogoCarga.findOne().sort({ en: -1 }).lean();
  return { total: await ClienteCatalogo.estimatedDocumentCount(), cargadoEn: u?.en ?? null, cargadoPor: u?.por ?? null, archivo: u?.archivo ?? null };
}

const _cacheEmisor = new Map();

/**
 * Clientes del catálogo cuyo nombre es el emisor de Banamex. Se queda con los que
 * tienen RFC (uno por RFC); si nadie tiene RFC y es un solo nombre, ese. Más de 3
 * RFCs distintos = demasiado ambiguo → ninguno.
 */
async function clientesPorEmisor(emisor) {
  const clave = _norm(emisor);
  if (_cacheEmisor.has(clave)) return _cacheEmisor.get(clave);
  const ps = palabrasEmisor(emisor);
  let res = [];
  if (ps.length) {
    const docs = await ClienteCatalogo.find({ palabras: { $all: ps } }).limit(200).lean();
    const ok = docs.filter(d => coincideEmisor(emisor, d.nombre));
    const porRfc = new Map();
    for (const d of ok) if (d.rfc && !porRfc.has(d.rfc)) porRfc.set(d.rfc, d);
    if (porRfc.size) res = porRfc.size <= 3 ? [...porRfc.values()] : [];
    else if (new Set(ok.map(d => _norm(d.nombre))).size === 1) res = [ok[0]];
  }
  res = res.map(d => ({ rfc: d.rfc, nombre: d.nombre, kid: d.kid }));
  _cacheEmisor.set(clave, res);
  return res;
}

const _cacheConcepto = new Map();

/**
 * Cliente cuyo nombre completo escribió quien paga en el concepto de un SPEI (2026-12-29, pedido del
 * usuario). Solo si es UNO: con dos clientes distintos posibles no se sugiere ninguno.
 */
async function clientesPorConcepto(texto) {
  const clave = String(texto ?? '').trim().toUpperCase();
  if (_cacheConcepto.has(clave)) return _cacheConcepto.get(clave);
  const pares = paresDeTexto(texto);
  let res = [];
  if (pares.length) {
    const docs = await ClienteCatalogo.find({ $or: pares.map(({ a, b, prefijo }) => ({
      $and: [{ palabras: a }, { palabras: prefijo ? new RegExp(`^${b}`) : b }] })) }).limit(500).lean();
    const ok = docs.filter(d => !d.nombreInvalido && nombreEnTexto(texto, d.nombre));
    if (docs.length < 500 && new Set(ok.map(d => d.rfc || _norm(d.nombre))).size === 1) res = [ok[0]];
    // El mismo cliente dado de alta con y sin RFC: se queda el que tiene RFC.
    else if (docs.length < 500 && ok.length && new Set(ok.map(d => _norm(d.nombre))).size === 1
      && new Set(ok.map(d => d.rfc).filter(Boolean)).size === 1) res = [ok.find(d => d.rfc)];
  }
  res = res.map(d => ({ rfc: d.rfc, nombre: d.nombre, kid: d.kid }));
  _cacheConcepto.set(clave, res);
  return res;
}

module.exports = { clientesPorConcepto, cargarExcel, estado, clientesPorEmisor, buscar, fichaCliente, duplicados, resumenDuplicados, excelDuplicados, _rfc, _nombreInvalido };
