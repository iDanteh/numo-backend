'use strict';

// Catálogo de clientes de Kore para Reportes › Cuentas y clientes (2026-12-11).
// Se carga desde el Excel "Clientes-ids" que se baja de Kore (id, Nombrecte, rfc...).
const { ClienteCatalogo, CatalogoCarga } = require('./ClienteCatalogo.model');
const { _palabras, _norm, coincideEmisor, palabrasEmisor } = require('./huella-ordenante');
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
      filas.push({ kid: v(col.id) || null, nombre, rfc: col.rfc ? _rfc(v(col.rfc)) : null, palabras: [...new Set(_palabras(nombre))] });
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

module.exports = { cargarExcel, estado, clientesPorEmisor, _rfc };
