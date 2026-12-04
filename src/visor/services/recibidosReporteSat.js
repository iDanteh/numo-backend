'use strict';

/**
 * Hoja "SAT" que va dentro del ZIP de Recibidos (Ver CFDIs › Recibidos ›
 * ⬇ Exportar ZIP del mes). Formato pedido por el usuario el 4-dic-2026
 * (plantilla "recibidos XLM.xlsx"): título en A1, encabezados en la fila 5
 * (A:BE, mismo layout que el reporte SAT que ya acepta POST /cfdis/import-excel),
 * datos desde la fila 6, un renglón por CFDI.
 *
 * Los importes salen del propio XML (tasas de IVA/IEPS, retenciones, ISH de
 * implocal) — Mongo solo guarda totales. Estado SAT y EstadoPago salen de NUMO.
 */

const xml2js = require('xml2js');
const ExcelJS = require('exceljs');

const TITULO = 'CFDI RECIBIDOS — DESCARGA SAT (XML)';
const FILA_ENCABEZADO = 5;

const COLUMNAS = [
  ['Verificado ó Asoc.', 49.71], ['Estado SAT', 13.57], ['Version', 10.14], ['Tipo', 7.29],
  ['Fecha Emision', 16.57], ['Fecha Timbrado', 18.14], ['EstadoPago', 14], ['FechaPago', 13.57],
  ['Serie', 8.14], ['Folio', 7.86], ['UUID', 7.71], ['TipoRelacion', 15.29], ['UUID Relacion', 16.29],
  ['RFC Emisor', 13.71], ['Nombre Emisor', 17.14], ['LugarDeExpedicion', 21.29], ['RFC Receptor', 15.71],
  ['Nombre Receptor', 19.29], ['ResidenciaFiscal', 18.71], ['NumRegIdTrib', 16.29], ['UsoCFDI', 10.86],
  ['SubTotal', 12.57], ['Descuento', 13.86], ['Total IEPS', 13], ['IVA 16%', 11.57], ['Retenido IVA', 16.29],
  ['Retenido ISR', 13], ['ISH', 7.57], ['Total', 9], ['Complemento', 16], ['Moneda', 10.57],
  ['Tipo De Cambio', 17.86], ['FormaDePago', 16.29], ['Metodo de Pago', 18.14], ['NumCtaPago', 15.14],
  ['Condicion de Pago', 20.71], ['Conceptos', 12.71], ['Combustible', 14.57], ['IEPS 3%', 10.57],
  ['IEPS 6%', 13], ['IEPS 7%', 13], ['IEPS 8%', 13], ['IEPS 9%', 13], ['IEPS 26.5%', 13.14],
  ['IEPS 30%', 11.57], ['IEPS 53%', 13], ['IEPS 160%', 12.57], ['Archivo XML', 14.71],
  ['Direccion Emisor', 18.71], ['Localidad Emisor', 19.14], ['Direccion Receptor', 20.71],
  ['Localidad Receptor', 21.14], ['IVA 8%', 9.43], ['IEPS 30.4%', 13.14], ['IVA Ret 6%', 13],
  ['RegimenFiscalReceptor', 25.14], ['DomicilioFiscalReceptor', 25.57],
];

const COLUMNAS_IMPORTE = new Set([
  'SubTotal', 'Descuento', 'Total IEPS', 'IVA 16%', 'Retenido IVA', 'Retenido ISR', 'ISH', 'Total',
  'IEPS 3%', 'IEPS 6%', 'IEPS 7%', 'IEPS 8%', 'IEPS 9%', 'IEPS 26.5%', 'IEPS 30%', 'IEPS 53%',
  'IEPS 160%', 'IVA 8%', 'IEPS 30.4%', 'IVA Ret 6%',
]);
const COLUMNAS_FECHA = new Set(['Fecha Emision', 'Fecha Timbrado', 'FechaPago']);

const FMT_IMPORTE = '_-* #,##0.00_-;\\-* #,##0.00_-;_-* "-"??_-;_-@_-';
const FMT_FECHA = 'dd/mm/yyyy hh:mm:ss';

// Mismos nombres que reconoce el importador (TIPO_MAP de cfdi.controller.js);
// la plantilla del usuario filtra "Factura" y "NotaCredito".
const TIPO_TEXTO = { I: 'Factura', E: 'NotaCredito', P: 'Pago', N: 'Nomina', T: 'Traslado' };

// Tasa IEPS → columna (las que no estén aquí solo suman a "Total IEPS").
const COLUMNA_IEPS = {
  '0.03': 'IEPS 3%', '0.06': 'IEPS 6%', '0.07': 'IEPS 7%', '0.08': 'IEPS 8%', '0.09': 'IEPS 9%',
  '0.265': 'IEPS 26.5%', '0.3': 'IEPS 30%', '0.304': 'IEPS 30.4%', '0.53': 'IEPS 53%', '1.6': 'IEPS 160%',
};

const lista = (v) => (v == null ? [] : Array.isArray(v) ? v : [v]);
const num = (v) => { const n = parseFloat(v); return Number.isFinite(n) ? n : 0; };
const r2 = (n) => Math.round((n + Number.EPSILON) * 100) / 100;
const claveTasa = (v) => String(parseFloat(v));

/** "2026-11-30T12:30:52" (hora local del XML, sin zona) → Date que Excel muestra igual. */
const fechaXml = (s) => {
  const m = /^(\d{4})-(\d{2})-(\d{2})(?:T(\d{2}):(\d{2}):(\d{2}))?/.exec(String(s || '').trim());
  if (!m) return null;
  return new Date(Date.UTC(+m[1], +m[2] - 1, +m[3], +(m[4] || 0), +(m[5] || 0), +(m[6] || 0)));
};

const parser = new xml2js.Parser({
  explicitArray: false,
  mergeAttrs: true,
  tagNameProcessors: [xml2js.processors.stripPrefix],
  attrNameProcessors: [xml2js.processors.stripPrefix],
});

/** Lee del XML todo lo que pide la hoja. Devuelve un objeto { encabezado: valor }. */
const filaDesdeXml = async (xmlString) => {
  const res = await parser.parseStringPromise(xmlString);
  const c = res.Comprobante;
  if (!c) throw new Error('XML sin nodo Comprobante');

  const emisor = c.Emisor || {};
  const receptor = c.Receptor || {};
  const complemento = lista(c.Complemento)[0] || {};
  const tfd = lista(complemento.TimbreFiscalDigital)[0] || {};
  const fila = {};

  fila['Version'] = c.Version || c.version || '';
  fila['Tipo'] = TIPO_TEXTO[c.TipoDeComprobante] || c.TipoDeComprobante || c.tipoDeComprobante || '';
  fila['Fecha Emision'] = fechaXml(c.Fecha || c.fecha);
  fila['Fecha Timbrado'] = fechaXml(tfd.FechaTimbrado);
  fila['Serie'] = c.Serie || c.serie || '';
  fila['Folio'] = c.Folio || c.folio || '';
  fila['UUID'] = String(tfd.UUID || '').toUpperCase();

  // CfdiRelacionados del encabezado; en un Pago, las facturas que paga.
  const bloques = lista(c.CfdiRelacionados);
  const tiposRel = [...new Set(bloques.map(b => b.TipoRelacion).filter(Boolean))];
  let uuidsRel = bloques.flatMap(b => lista(b.CfdiRelacionado).map(r => String(r.UUID || '').toUpperCase())).filter(Boolean);
  const pagos = lista(complemento.Pagos).flatMap(p => lista(p.Pago));
  if (!uuidsRel.length && pagos.length) {
    uuidsRel = pagos.flatMap(p => lista(p.DoctoRelacionado).map(d => String(d.IdDocumento || '').toUpperCase())).filter(Boolean);
  }
  fila['TipoRelacion'] = tiposRel.join(', ');
  fila['UUID Relacion'] = [...new Set(uuidsRel)].join(', ');

  fila['RFC Emisor'] = emisor.Rfc || emisor.rfc || '';
  fila['Nombre Emisor'] = emisor.Nombre || emisor.nombre || '';
  fila['LugarDeExpedicion'] = c.LugarExpedicion || c.lugarExpedicion || '';
  fila['RFC Receptor'] = receptor.Rfc || receptor.rfc || '';
  fila['Nombre Receptor'] = receptor.Nombre || receptor.nombre || '';
  fila['ResidenciaFiscal'] = receptor.ResidenciaFiscal || '';
  fila['NumRegIdTrib'] = receptor.NumRegIdTrib || '';
  fila['UsoCFDI'] = receptor.UsoCFDI || '';
  fila['RegimenFiscalReceptor'] = receptor.RegimenFiscalReceptor || '';
  fila['DomicilioFiscalReceptor'] = receptor.DomicilioFiscalReceptor || '';

  fila['SubTotal'] = num(c.SubTotal || c.subTotal);
  fila['Descuento'] = num(c.Descuento || c.descuento);
  fila['Total'] = num(c.Total || c.total);

  // Impuestos del encabezado (traen TasaOCuota en 3.3/4.0).
  const imp = lista(c.Impuestos)[0] || {};
  let iva16 = 0, iva8 = 0, ieps = 0, retIva = 0, retIsr = 0;
  const iepsCol = {};
  for (const t of lista(imp.Traslados).flatMap(x => lista(x.Traslado))) {
    const importe = num(t.Importe || t.importe);
    const impuesto = String(t.Impuesto || t.impuesto || '').toUpperCase();
    const tasa = claveTasa(t.TasaOCuota || t.tasa);
    if (impuesto === '002' || impuesto === 'IVA') {
      if (tasa === '0.16') iva16 += importe;
      else if (tasa === '0.08') iva8 += importe;
    } else if (impuesto === '003' || impuesto === 'IEPS') {
      ieps += importe;
      const col = (t.TipoFactor || 'Tasa') === 'Tasa' ? COLUMNA_IEPS[tasa] : null;
      if (col) iepsCol[col] = (iepsCol[col] || 0) + importe;
    }
  }
  for (const t of lista(imp.Retenciones).flatMap(x => lista(x.Retencion))) {
    const importe = num(t.Importe || t.importe);
    const impuesto = String(t.Impuesto || t.impuesto || '').toUpperCase();
    if (impuesto === '002' || impuesto === 'IVA') retIva += importe;
    else if (impuesto === '001' || impuesto === 'ISR') retIsr += importe;
  }
  // El encabezado no trae la tasa de la retención: el 6% sale de los conceptos.
  let ivaRet6 = 0;
  const conceptos = lista(c.Conceptos).flatMap(x => lista(x.Concepto));
  for (const con of conceptos) {
    const ret = lista(con.Impuestos).flatMap(x => lista(x.Retenciones)).flatMap(x => lista(x.Retencion));
    for (const t of ret) {
      if (t.Impuesto === '002' && claveTasa(t.TasaOCuota) === '0.06') ivaRet6 += num(t.Importe);
    }
  }
  // ISH = Impuesto Sobre Hospedaje (complemento implocal).
  let ish = 0;
  for (const loc of lista(complemento.ImpuestosLocales)) {
    for (const t of lista(loc.TrasladosLocales)) {
      // Viene como "ISH", "I.S.H.", "ISH 3%", "HOSPEDAJE", "NOCHE DE HOSPEDAJE"… (nov-2026).
      const nombre = String(t.ImpLocTrasladado || '').toUpperCase().replace(/[.\s]/g, '');
      if (nombre.startsWith('ISH') || nombre.includes('HOSPED')) ish += num(t.Importe);
    }
  }

  fila['Total IEPS'] = r2(ieps);
  fila['IVA 16%'] = r2(iva16);
  fila['IVA 8%'] = r2(iva8);
  fila['Retenido IVA'] = r2(retIva); // total de IVA retenido (el 6% también va aparte en "IVA Ret 6%")
  fila['Retenido ISR'] = r2(retIsr);
  fila['IVA Ret 6%'] = r2(ivaRet6);
  fila['ISH'] = r2(ish);
  for (const [col, v] of Object.entries(iepsCol)) fila[col] = r2(v);

  // Hijos del nodo Complemento (los atributos, como xmlns, llegan como texto).
  fila['Complemento'] = Object.entries(complemento)
    .filter(([k, v]) => k !== 'TimbreFiscalDigital' && v !== null && typeof v === 'object')
    .map(([k]) => k)
    .join(', ');
  fila['Moneda'] = c.Moneda || c.moneda || '';
  fila['Tipo De Cambio'] = c.TipoCambio ? num(c.TipoCambio) : '';
  fila['FormaDePago'] = c.FormaPago || c.formaDePago || '';
  fila['Metodo de Pago'] = c.MetodoPago || c.metodoDePago || '';
  fila['NumCtaPago'] = c.NumCtaPago || '';
  fila['Condicion de Pago'] = c.CondicionesDePago || c.condicionesDePago || '';
  fila['Conceptos'] = conceptos.map(x => x.Descripcion || x.descripcion).filter(Boolean).join(' | ').slice(0, 32000);

  return fila;
};

/** Renglón mínimo desde Mongo para un CFDI sin XML guardado. */
const filaDesdeDocumento = (d) => ({
  'Version': d.version || '',
  'Tipo': TIPO_TEXTO[d.tipoDeComprobante] || d.tipoDeComprobante || '',
  'Fecha Emision': d.fecha ? new Date(d.fecha) : null,
  'Fecha Timbrado': d.timbreFiscalDigital?.fechaTimbrado ? new Date(d.timbreFiscalDigital.fechaTimbrado) : null,
  'Serie': d.serie || '', 'Folio': d.folio || '', 'UUID': d.uuid || '',
  'TipoRelacion': (d.cfdiRelacionados || []).map(r => r.tipoRelacion).filter(Boolean).join(', '),
  'UUID Relacion': (d.cfdiRelacionados || []).flatMap(r => r.uuids || []).join(', '),
  'RFC Emisor': d.emisor?.rfc || '', 'Nombre Emisor': d.emisor?.nombre || '',
  'LugarDeExpedicion': d.lugarExpedicion || '',
  'RFC Receptor': d.receptor?.rfc || '', 'Nombre Receptor': d.receptor?.nombre || '',
  'UsoCFDI': d.receptor?.usoCFDI || '',
  'RegimenFiscalReceptor': d.receptor?.regimenFiscal || '',
  'DomicilioFiscalReceptor': d.receptor?.domicilioFiscalReceptor || '',
  'SubTotal': d.subTotal || 0, 'Descuento': d.descuento || 0, 'Total': d.total || 0,
  'Moneda': d.moneda || '', 'Tipo De Cambio': d.tipoCambio && d.tipoCambio !== 1 ? d.tipoCambio : '',
  'FormaDePago': d.formaPago || '', 'Metodo de Pago': d.metodoPago || '',
  'Condicion de Pago': d.condicionesDePago || '',
  'Conceptos': (d.conceptos || []).map(x => x.descripcion).filter(Boolean).join(' | ').slice(0, 32000),
});

/**
 * EstadoPago/FechaPago de las facturas PPD, con los complementos de pago
 * recibidos (vigentes) que las relacionan. Pagos: Map uuid → [{ fechaPago, impPagado, impSaldoInsoluto }].
 * "Pagado" = último saldo insoluto 0; "Parcial" = hay pagos con saldo; "Pendiente" = sin pagos.
 */
const estadoPagoPPD = (fila, pagosPorUuid) => {
  if (fila['Tipo'] !== 'Factura' || fila['Metodo de Pago'] !== 'PPD') return {};
  const pagos = (pagosPorUuid.get(String(fila['UUID']).toUpperCase()) || [])
    .slice().sort((a, b) => (a.fechaPago?.getTime?.() || 0) - (b.fechaPago?.getTime?.() || 0));
  if (!pagos.length) return { 'EstadoPago': 'Pendiente' };
  const ultimo = pagos[pagos.length - 1];
  const saldo = ultimo.impSaldoInsoluto;
  return {
    'EstadoPago': saldo != null && Math.abs(saldo) < 0.01 ? 'Pagado' : 'Parcial',
    'FechaPago': ultimo.fechaPago || null,
  };
};

/** Arma el libro con la hoja "SAT". filas = [{ encabezado: valor }]. */
const armarLibro = (filas) => {
  const wb = new ExcelJS.Workbook();
  const ws = wb.addWorksheet('SAT', { views: [{ state: 'frozen', ySplit: FILA_ENCABEZADO }] });

  COLUMNAS.forEach(([nombre, ancho], i) => {
    const col = ws.getColumn(i + 1);
    col.width = ancho;
    if (COLUMNAS_IMPORTE.has(nombre)) col.numFmt = FMT_IMPORTE;
    if (COLUMNAS_FECHA.has(nombre)) col.numFmt = FMT_FECHA;
  });

  const titulo = ws.getCell('A1');
  titulo.value = TITULO;
  titulo.font = { bold: true, size: 12 };

  const enc = ws.getRow(FILA_ENCABEZADO);
  COLUMNAS.forEach(([nombre], i) => {
    const cel = enc.getCell(i + 1);
    cel.value = nombre;
    cel.font = { bold: true, size: 10, color: { argb: 'FFFFFFFF' } };
    cel.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF1F3864' } };
  });

  filas.forEach((f, idx) => {
    const row = ws.getRow(FILA_ENCABEZADO + 1 + idx);
    COLUMNAS.forEach(([nombre], i) => {
      const v = f[nombre];
      if (v !== undefined && v !== null && v !== '') row.getCell(i + 1).value = v;
    });
  });

  const ultima = FILA_ENCABEZADO + Math.max(filas.length, 1);
  ws.autoFilter = { from: { row: FILA_ENCABEZADO, column: 1 }, to: { row: ultima, column: COLUMNAS.length } };
  return wb;
};

/**
 * cfdis = documentos SAT recibidos del mes (con xmlContent). Devuelve el .xlsx como Buffer.
 * EstadoPago de las PPD con los complementos de pago recibidos vigentes de cualquier mes.
 */
const armarExcelRecibidosSat = async (cfdis) => {
  const CFDI = require('../models/CFDI');
  const filas = [];
  for (const d of cfdis) {
    let fila;
    if (d.xmlContent) {
      try { fila = await filaDesdeXml(d.xmlContent); }
      catch { fila = filaDesdeDocumento(d); }
    } else {
      fila = filaDesdeDocumento(d);
    }
    if (!fila['UUID']) fila['UUID'] = d.uuid;
    fila['Estado SAT'] = d.satStatus || '';
    fila['Archivo XML'] = d.xmlContent ? `${d.uuid}.xml` : '';
    fila['Direccion Emisor'] = d.emisor?.direccion || '';
    fila['Localidad Emisor'] = d.emisor?.localidad || '';
    fila['Direccion Receptor'] = d.receptor?.direccion || '';
    fila['Localidad Receptor'] = d.receptor?.localidad || '';
    filas.push(fila);
  }

  const ppd = filas.filter(f => f['Tipo'] === 'Factura' && f['Metodo de Pago'] === 'PPD').map(f => String(f['UUID']).toUpperCase());
  const pagosPorUuid = new Map();
  if (ppd.length) {
    const set = new Set(ppd);
    const rfcReceptor = cfdis[0]?.receptor?.rfc;
    const complementos = await CFDI.find({
      source: 'SAT', isActive: true, tipoDeComprobante: 'P',
      satStatus: { $ne: 'Cancelado' },
      ...(rfcReceptor ? { 'receptor.rfc': rfcReceptor } : {}),
      'complementoPago.pagos.doctosRelacionados.idDocumento': { $in: [...ppd, ...ppd.map(u => u.toLowerCase())] },
    }, 'complementoPago').lean();
    for (const cp of complementos) {
      for (const pago of cp.complementoPago?.pagos || []) {
        for (const dr of pago.doctosRelacionados || []) {
          const u = String(dr.idDocumento || '').toUpperCase();
          if (!set.has(u)) continue;
          if (!pagosPorUuid.has(u)) pagosPorUuid.set(u, []);
          pagosPorUuid.get(u).push({ fechaPago: pago.fechaPago ? new Date(pago.fechaPago) : null, impSaldoInsoluto: dr.impSaldoInsoluto });
        }
      }
    }
  }
  for (const f of filas) Object.assign(f, estadoPagoPPD(f, pagosPorUuid));

  return Buffer.from(await armarLibro(filas).xlsx.writeBuffer());
};

module.exports = { armarExcelRecibidosSat, COLUMNAS, TITULO, FILA_ENCABEZADO, filaDesdeXml, filaDesdeDocumento, estadoPagoPPD, armarLibro, fechaXml };
