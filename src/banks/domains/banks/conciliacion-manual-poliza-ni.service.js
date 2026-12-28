'use strict';

// Póliza NI (Depósitos No Identificados) de Conciliación Manual — 2026-12-22, pedido
// explícito del usuario: export a Excel de los depósitos de una corrida que NO
// terminaron en resultado 'conciliado' (Fase A/C de Conciliación Manual), en formato
// CONTPAQ con IVA desglosado, verificado contra un ejemplo real del área contable
// (archivo "Conciliación bancaria/POLIZA NI -OCTUBRE.xls", pestaña "poliza").
//
// Deliberadamente SEPARADO de `../polizas/polizas-dni.service.js` + `PolizaDni.model.js`
// (feature distinta, construida 2026-12-21, que arma pólizas a partir de
// BankMovement.status en cualquier periodo, sin IVA, con su propio modelo Mongo) — esta
// función no los toca ni comparte archivo/colección con ellos. El usuario confirmó
// (22-dic) que en el futuro podrían fusionarse, pero hoy conviven como dos procesos
// independientes.
//
// Decisiones del usuario (22-dic):
//  - Solo depósitos (nunca retiros): se filtra por `linea.deposito`.
//  - Entran los que, en la corrida de Conciliación Manual, tienen `resultado` distinto
//    de 'conciliado' (no el status de BankMovement) — registrado/diferencia/ambiguo/falta.
//  - Una póliza por banco (hoy una corrida ya es de un solo banco+mes, así que cada
//    export ya produce exactamente una).
//  - IVA desglosado: NI = depósito ÷ 1.16, IVA = depósito − NI. Confirmado contra el
//    Excel real: depósito $15,000.00 → NI $12,931.03 + IVA $2,068.97.
//  - Subcódigo banco 22 (col F de las líneas M1), tipo CONTPAQ 3/Diario (col C del
//    encabezado "P") — distinto de polizas-dni.service.js (21 / tipo 1 Ingreso),
//    confirmado contra el Excel real.
//  - Sin estado: no se persiste nada en Mongo ni Postgres. El folio de la póliza se
//    captura a mano al exportar (a diferencia de polizas-dni, que autonumera, esta
//    feature no tiene todavía una secuencia propia que llevar).
//  - 2 pestañas adicionales de solo lectura, con el MISMO detalle que ya muestra la UI
//    de Conciliación Manual (no formato CONTPAQ): "Conciliados" y "Sin conciliar" (esta
//    última es el mismo conjunto de líneas que entra a la póliza).

const ExcelJS = require('exceljs');
const conciliacionRealService = require('./conciliacion-real.service');
// Mismo catálogo banco→cuenta que ya usa compensaciones-intereses.service.js (banks/) —
// se reusa tal cual, sin duplicarlo: ambos archivos viven en el mismo dominio.
const { BANCO_A_CODIGO_CUENTA } = require('./compensaciones-intereses.service');
const { BadRequestError } = require('../../shared/errors/AppError');

const SUBCODIGO_BANCO = 22;
const TIPO_DIARIO = 3;
const CUENTA_NI = '2103030001';  // "Depositos No Identificados" (pasivo) — ya confirmado en poliza.service.js/PolizaDni.model.js
const CUENTA_IVA = '2104010002'; // IVA — ya confirmado como cuenta real en poliza.service.js (CUENTAS_SALDO_FAVOR, desgloses subtotal+IVA)
const IVA_TASA = 0.16;
const MESES = [
  'ENERO', 'FEBRERO', 'MARZO', 'ABRIL', 'MAYO', 'JUNIO', 'JULIO', 'AGOSTO',
  'SEPTIEMBRE', 'OCTUBRE', 'NOVIEMBRE', 'DICIEMBRE',
];
const RESULTADO_LABELS = {
  conciliado: 'Conciliado', registrado: 'Registrado', diferencia: 'Diferencia',
  ambiguo: 'Ambiguo', falta: 'Falta en Numo', fuera_mes: 'Fuera de mes',
};

const _r2 = (n) => Math.round((Number(n) || 0) * 100) / 100;
const _formatUTCDate = (raw) => {
  if (!raw) return null;
  const d = new Date(raw);
  return `${String(d.getUTCDate()).padStart(2, '0')}/${String(d.getUTCMonth() + 1).padStart(2, '0')}/${d.getUTCFullYear()}`;
};

function _validarFolio(folioInicial) {
  const folio = Number(folioInicial);
  if (!Number.isInteger(folio) || folio < 1) {
    throw new BadRequestError('El folio de la póliza es obligatorio y debe ser un número entero mayor a 0.');
  }
  return folio;
}

/** Depósito → { ni, iva }: IVA desglosado al 16%, NI = depósito ÷ 1.16 (ver Excel real). */
function _desgloseIva(deposito) {
  const ni = _r2(Number(deposito) / (1 + IVA_TASA));
  return { ni, iva: _r2(Number(deposito) - ni) };
}

/**
 * Referencia de una línea para la póliza y el detalle: el folio NUMO si hay un
 * BankMovement vinculado; si no (resultado 'falta'/'fuera_mes', sin movimiento en
 * Numo), la referencia/autorización cruda del estado de cuenta — sin este fallback,
 * una línea 'falta' no tendría con qué identificarse en la póliza.
 */
function _referencia(linea, rawPorIdx) {
  const folioNumo = linea.movimientos?.[0]?.folioNumo;
  if (folioNumo) return String(folioNumo);
  const raw = rawPorIdx.get(linea.idx);
  return raw?.referenciaNumerica || raw?.numeroAutorizacion || 'S/REF';
}

/** Fila de detalle (pestañas "Conciliados"/"Sin conciliar"): mismo contenido que ya
 *  muestra la UI de Conciliación Manual al expandir un movimiento, aplanado a una fila
 *  por línea (una línea 'ambiguo' puede traer más de un movimiento candidato). */
function _detalleFila(linea, rawPorIdx) {
  const movimientos = linea.movimientos ?? [];
  const cxcs = movimientos.flatMap((m) => m.cxcs ?? []);
  const fichaEfectivo = movimientos.flatMap((m) => m.fichaEfectivoLinks ?? []);
  return {
    fecha: _formatUTCDate(linea.fecha),
    concepto: linea.concepto ?? null,
    deposito: linea.deposito ?? null,
    resultado: RESULTADO_LABELS[linea.resultado] ?? linea.resultado,
    folioNumo: movimientos[0]?.folioNumo ?? null,
    diferencia: linea.diferencia ?? null,
    ficha: movimientos.map((m) => m.ficha).filter(Boolean).join(', ') || null,
    fichaEfectivo: fichaEfectivo
      .map((f) => [f.folio, f.anio].filter((v) => v != null).join('/') + (f.sucursal ? ` ${f.sucursal}` : ''))
      .filter((s) => s.trim())
      .join(', ') || null,
    cxc: cxcs.map((c) => [c.serie, c.folioExterno].filter(Boolean).join('-')).filter(Boolean).join(', ') || null,
    facturado: cxcs.some((c) => c.folioFiscal) ? 'Sí' : 'No',
    polizaContpaq: cxcs.flatMap((c) => c.polizas ?? []).map((p) => p.folioContpaq).filter(Boolean).join(', ') || null,
    saldoErp: movimientos[0]?.saldoErp ?? null,
    justificacionManual: movimientos.map((m) => m.justificacionManual).filter(Boolean).join(' | ') || null,
    referencia: _referencia(linea, rawPorIdx),
  };
}

const DETALLE_COLS = [
  { header: 'Fecha', key: 'fecha', width: 13 },
  { header: 'Concepto', key: 'concepto', width: 48 },
  { header: 'Depósito', key: 'deposito', width: 16 },
  { header: 'Resultado', key: 'resultado', width: 14 },
  { header: 'Folio NUMO', key: 'folioNumo', width: 12 },
  { header: 'Diferencia', key: 'diferencia', width: 14 },
  { header: 'Ficha', key: 'ficha', width: 14 },
  { header: 'Ficha de efectivo', key: 'fichaEfectivo', width: 22 },
  { header: 'CxC (Serie-Folio)', key: 'cxc', width: 24 },
  { header: 'Facturado', key: 'facturado', width: 11 },
  { header: 'Póliza CONTPAQ', key: 'polizaContpaq', width: 16 },
  { header: 'Saldo ERP', key: 'saldoErp', width: 14 },
  { header: 'Justificación manual', key: 'justificacionManual', width: 36 },
  { header: 'Referencia', key: 'referencia', width: 18 },
];
const DETALLE_NUM_KEYS = new Set(['deposito', 'diferencia', 'saldoErp']);

// Mismo estilo visual que exportarNoConciliados (conciliacion-real.service.js) —
// duplicado a propósito: esos helpers son locales a esa función, no exportados, y esta
// feature debe quedar separada de ese archivo (igual criterio que BANCO_A_CODIGO_CUENTA
// en compensaciones-intereses.service.js).
const HEADER_FILL = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF1E1B4B' } };
const HEADER_FONT = { bold: true, color: { argb: 'FFE0E7FF' }, size: 10 };
const EVEN_FILL = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFF8FAFF' } };
const NUM_FMT = '#,##0.00';

function _hojaDetalle(wb, nombre, lineas, rawPorIdx) {
  const sheet = wb.addWorksheet(nombre);
  sheet.columns = DETALLE_COLS;
  for (const linea of lineas) sheet.addRow(_detalleFila(linea, rawPorIdx));

  const headerRow = sheet.getRow(1);
  headerRow.height = 22;
  headerRow.font = HEADER_FONT;
  headerRow.fill = HEADER_FILL;
  headerRow.alignment = { vertical: 'middle', horizontal: 'center' };
  headerRow.eachCell((cell) => { cell.border = { bottom: { style: 'medium', color: { argb: 'FF4F46E5' } } }; });

  sheet.eachRow((row, rowNumber) => {
    if (rowNumber === 1) return;
    const isEven = rowNumber % 2 === 0;
    DETALLE_COLS.forEach((col, i) => {
      const cell = row.getCell(i + 1);
      const isNum = DETALLE_NUM_KEYS.has(col.key);
      if (isEven) cell.fill = EVEN_FILL;
      cell.alignment = { vertical: 'middle', horizontal: isNum ? 'right' : 'left' };
      if (isNum && cell.value != null) cell.numFmt = NUM_FMT;
    });
  });
  sheet.views = [{ state: 'frozen', ySplit: 1 }];
}

/**
 * Hoja "Poliza": formato CONTPAQ (P + M1), un cargo al banco (subcódigo 22) y dos
 * abonos (NI + IVA) por línea. `lineas` ya viene filtrada a depósitos con resultado
 * ≠ 'conciliado' — es responsabilidad del caller.
 */
function _hojaPoliza(wb, { banco, year, month, cuenta, folio, lineas, rawPorIdx }) {
  const sheet = wb.addWorksheet('Poliza');
  sheet.columns = [
    { width: 6 }, { width: 14 }, { width: 12 }, { width: 8 }, { width: 14 },
    { width: 8 }, { width: 6 }, { width: 70 }, { width: 8 }, { width: 6 },
  ];
  const ultimoDia = new Date(Date.UTC(year, month, 0)); // último día del mes de la corrida
  const concepto = `DEPOSITOS NO IDENTIFICADOS ${String(banco).toUpperCase()} ${MESES[month - 1]} ${year}`;
  const head = sheet.addRow(['P', ultimoDia, String(TIPO_DIARIO), folio, '1', '0', concepto, '11', '0', '0']);
  head.getCell(2).numFmt = 'dd/mm/yyyy';
  head.eachCell({ includeEmpty: true }, (cell) => {
    cell.font = { color: { argb: 'FFFFFFFF' }, bold: true };
    cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF000000' } };
  });

  const linea2 = (vals) => { const r = sheet.addRow(vals); r.getCell(5).numFmt = '#,##0.00'; };
  for (const linea of lineas) {
    const { ni, iva } = _desgloseIva(linea.deposito);
    const ref = _referencia(linea, rawPorIdx);
    const conceptoMov = `${linea.concepto ?? ''} / ${ref}`.trim().slice(0, 200);
    linea2(['M1', Number(cuenta), 'REF.', 0, _r2(linea.deposito), SUBCODIGO_BANCO, 0, conceptoMov, 1, '']);
    linea2(['M1', Number(CUENTA_NI), 'NI', 1, ni, 0, 0, conceptoMov, 1, '']);
    linea2(['M1', Number(CUENTA_IVA), 'IVA', 1, iva, 0, 0, conceptoMov, 1, '']);
  }
}

/**
 * Genera el Excel de Póliza NI de una corrida de Conciliación Manual: 1 pestaña
 * "Poliza" (CONTPAQ, solo los depósitos con resultado ≠ 'conciliado') + 2 pestañas de
 * detalle de solo lectura ("Conciliados"/"Sin conciliar").
 *
 * @param {{runId:string, folioInicial:number|string}} args - folioInicial es
 *   obligatorio: esta feature no persiste nada, así que no tiene de dónde autonumerar.
 * @returns {Promise<{buffer:Buffer, nombre:string, banco:string, year:number, month:number, folio:number}>}
 */
async function generarPolizaNiExcel({ runId, folioInicial }) {
  const folio = _validarFolio(folioInicial);
  const [cruce, run] = await Promise.all([
    conciliacionRealService.obtenerCruceConPolizas(runId),
    conciliacionRealService.obtenerCorrida(runId),
  ]);

  const cuenta = BANCO_A_CODIGO_CUENTA[cruce.banco];
  if (!cuenta) throw new BadRequestError(`No hay cuenta contable mapeada para el banco "${cruce.banco}".`);

  // numeroAutorizacion/referenciaNumerica viven en el snapshot CRUDO de la corrida
  // (run.lineas[]) -- obtenerCruceConPolizas() no los expone en su proyección (nunca
  // los necesitó antes de esta feature).
  const rawPorIdx = new Map(
    (run.lineas || []).map((l) => [l.idx, { numeroAutorizacion: l.numeroAutorizacion ?? null, referenciaNumerica: l.referenciaNumerica ?? null }]),
  );

  const depositos = cruce.lineas.filter((l) => l.deposito != null && l.deposito > 0);
  const conciliados = depositos.filter((l) => l.resultado === 'conciliado');
  const sinConciliar = depositos.filter((l) => l.resultado !== 'conciliado');
  if (!sinConciliar.length) {
    throw new BadRequestError('No hay depósitos pendientes de póliza NI en esta corrida (todos están en estatus "conciliado").');
  }

  const wb = new ExcelJS.Workbook();
  wb.creator = 'Numo — Póliza NI (Conciliación Manual)';
  wb.created = new Date();
  _hojaPoliza(wb, { banco: cruce.banco, year: cruce.year, month: cruce.month, cuenta, folio, lineas: sinConciliar, rawPorIdx });
  _hojaDetalle(wb, 'Conciliados', conciliados, rawPorIdx);
  _hojaDetalle(wb, 'Sin conciliar', sinConciliar, rawPorIdx);

  const buffer = await wb.xlsx.writeBuffer();
  const nombre = `Poliza_NI_${cruce.banco}_${folio}_${cruce.year}${String(cruce.month).padStart(2, '0')}_CONTPAQ.xlsx`;
  return { buffer: Buffer.from(buffer), nombre, banco: cruce.banco, year: cruce.year, month: cruce.month, folio };
}

module.exports = {
  generarPolizaNiExcel,
  SUBCODIGO_BANCO, TIPO_DIARIO, CUENTA_NI, CUENTA_IVA, IVA_TASA,
  _desgloseIva, _referencia, _detalleFila, _validarFolio,
};
