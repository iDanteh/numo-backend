'use strict';

// shopify-reporte-parser.service.js — parsea el CSV que exporta Shopify Payments
// ("payment_transactions_export.csv") a la forma que persiste ShopifyReporte.model.js.
// Mismo patrón de lectura que loyalty-import.parser.js (ExcelJS `workbook.csv.read`), pero
// a diferencia de netpay-reporte-parser.service.js (Excel con branding/título antes de cada
// tabla), este CSV SIEMPRE trae el encabezado en la fila 1 — no hace falta buscarlo.
//
// Nunca deja pasar un 500/stack trace de un CSV corrupto o con columnas inesperadas —
// siempre BadRequestError con mensaje legible, zero writes (ver design.md "Parser").

const ExcelJS = require('exceljs');
const crypto = require('crypto');
const { Readable } = require('stream');
const { BadRequestError } = require('../../shared/errors/AppError');

// design.md "Parser": encabezados mínimos para poder agrupar/matchear — cualquier otra
// columna del export real (Transaction Date, Card Brand, Available On, Checkout, Payment
// Method Name, Currency, etc.) es opcional: su ausencia nunca rechaza el archivo, solo deja
// ese campo informativo en null (ver _fila -> item).
const COLUMNAS_REQUERIDAS = [
  'Payout Status', 'Payout Date', 'Payout ID', 'Amount', 'Fee', 'Net', 'Type', 'Order',
];

// design.md "Fee": "estimate only when Fee cell is blank AND Amount>0: round2(3.02 +
// 0.033997*Amount)" — tasa fija observada en los reportes reales de Shopify Payments MX.
const FEE_ESTIMADO_FIJO = 3.02;
const FEE_ESTIMADO_PCT = 0.033997;

function _redondear2(n) {
  return Math.round((n + Number.EPSILON) * 100) / 100;
}

// estimarNetoShopify — solicitud-cobro-numo-shopify (PR1, Phase 1.2): fuente ÚNICA del
// cálculo de neto estimado, exportada para que numo-shopify-matcher.js (dominio nuevo,
// independiente de ShopifyReporte/Kore) nunca duplique FEE_ESTIMADO_FIJO/PCT. Idéntica
// fórmula que ya usa _itemDesdeFila() de abajo para el `fee` de una fila real del CSV —
// acá se aplica directo sobre un monto ya conocido (suma de CxC de un pedido Shopify), no
// sobre una celda de archivo. `amount <= 0` devuelve 0 sin estimar fee (mismo criterio que
// _itemDesdeFila: nunca hay fee sobre un monto nulo/negativo).
function estimarNetoShopify(amount) {
  if (!(amount > 0)) return amount || 0;
  return _redondear2(amount - _redondear2(FEE_ESTIMADO_FIJO + FEE_ESTIMADO_PCT * amount));
}

function _texto(raw) {
  const s = String(raw ?? '').trim();
  return s || null;
}

function _estaVacio(raw) {
  return raw === null || raw === undefined || String(raw).trim() === '';
}

// `contexto` (fila/columna) solo se usa para el mensaje de error — una celda genuinamente
// vacía siempre vale 0 sin error (comportamiento legítimo, no es el bug). Una celda NO vacía
// pero no-parseable (texto corrupto) nunca sigue silenciosamente con 0 — contaminaría
// montoBruto/feeTotal/montoNeto sin dejar rastro — se rechaza el archivo entero.
function _numero(raw, contexto) {
  if (typeof raw === 'number') return raw;
  if (_estaVacio(raw)) return 0;
  const n = parseFloat(String(raw).replace(/,/g, ''));
  if (Number.isFinite(n)) return n;
  if (contexto) {
    throw new BadRequestError(
      `La fila ${contexto.fila} del CSV tiene un valor no numérico en la columna "${contexto.columna}": "${raw}".`,
    );
  }
  return 0;
}

// 'YYYY-MM-DD' (Payout Date, Available On) -> medianoche UTC. A diferencia de
// _parseFechaHora (abajo), estas columnas NUNCA traen hora — se parsean a mano con
// Date.UTC (en vez de confiar en el parseo nativo de fechas "solo-fecha") para no depender
// de cómo el motor JS interprete ese formato.
function _parseFechaISO(raw) {
  if (_estaVacio(raw)) return null;
  const s = String(raw).trim();
  const m = s.match(/^(\d{4})-(\d{1,2})-(\d{1,2})$/);
  if (!m) return null;
  return new Date(Date.UTC(+m[1], +m[2] - 1, +m[3]));
}

// 'Transaction Date' trae hora y offset (ej. '2026-10-29 17:50:44 -0600') — verificado
// contra Node real que el parseo nativo de Date ya lo resuelve correctamente a UTC, a
// diferencia de las columnas solo-fecha de arriba.
function _parseFechaHora(raw) {
  if (_estaVacio(raw)) return null;
  const d = new Date(String(raw).trim());
  return Number.isNaN(d.getTime()) ? null : d;
}

function _valorCelda(cell) {
  const v = cell.value;
  if (v === null || v === undefined) return null;
  if (typeof v === 'object' && !(v instanceof Date)) {
    if ('result' in v) return v.result;
    if ('richText' in v) return v.richText.map(t => t.text ?? '').join('');
  }
  return v;
}

// Lee el CSV completo a `[{ [nombreColumna]: valorCrudo }]` — valida que TODAS las columnas
// de COLUMNAS_REQUERIDAS existan en el encabezado (fila 1) antes de tocar ninguna fila de
// datos (zero writes ante un CSV con columnas inesperadas).
async function _leerFilas(buffer) {
  const stream = Readable.from(buffer);
  const workbook = new ExcelJS.Workbook();
  const sheet = await workbook.csv.read(stream, { map: (v) => v });

  if (sheet.rowCount < 1) {
    throw new BadRequestError('El archivo CSV está vacío.');
  }

  const colToName = {};
  sheet.getRow(1).eachCell({ includeEmpty: false }, (cell, col) => {
    const nombre = _texto(_valorCelda(cell));
    if (nombre) colToName[col] = nombre;
  });

  const nombresPresentes = new Set(Object.values(colToName));
  const faltantes = COLUMNAS_REQUERIDAS.filter(c => !nombresPresentes.has(c));
  if (faltantes.length > 0) {
    throw new BadRequestError(`El archivo CSV no tiene las columnas requeridas: ${faltantes.join(', ')}.`);
  }

  const filas = [];
  for (let r = 2; r <= sheet.rowCount; r++) {
    const row = sheet.getRow(r);
    const obj = {};
    let huboCelda = false;
    row.eachCell({ includeEmpty: false }, (cell, col) => {
      const nombre = colToName[col];
      if (!nombre) return;
      huboCelda = true;
      obj[nombre] = _valorCelda(cell);
    });
    if (!huboCelda) continue; // fila en blanco (ej. salto de línea al final del archivo)
    obj.__row = r; // número de fila real del CSV, solo para mensajes de error (_numero)
    filas.push(obj);
  }
  return filas;
}

// Construye el item persistible de UNA fila — campos comunes a payouts[] y pendientes[]
// (design.md "Model `ShopifyReporte`" -> items[]). El cálculo de Fee/Net ocurre acá, por
// fila, antes de cualquier agrupación.
function _itemDesdeFila(fila) {
  const _ctx = (columna) => ({ fila: fila.__row, columna });
  const amount = _numero(fila['Amount'], _ctx('Amount'));

  const feeVacio = _estaVacio(fila['Fee']);
  const feeEstimado = feeVacio && amount > 0;
  const fee = feeVacio
    ? (amount > 0 ? _redondear2(FEE_ESTIMADO_FIJO + FEE_ESTIMADO_PCT * amount) : 0)
    : _numero(fila['Fee'], _ctx('Fee'));

  // design.md "Net blank -> amount - fee, usando el fee estimado donde aplique" — el Net
  // YA presente en el archivo NUNCA se recalcula, sin importar si el fee fue estimado o no
  // (spec.md "matching amount is unaffected").
  const netVacio = _estaVacio(fila['Net']);
  const net = netVacio ? _redondear2(amount - fee) : _numero(fila['Net'], _ctx('Net'));

  return {
    transactionDate: _parseFechaHora(fila['Transaction Date']),
    type: _texto(fila['Type']),
    order: _texto(fila['Order']),
    cardBrand: _texto(fila['Card Brand']),
    availableOn: _parseFechaISO(fila['Available On']),
    amount,
    fee,
    feeEstimado,
    net,
    checkout: _texto(fila['Checkout']),
    paymentMethod: _texto(fila['Payment Method Name']),
    currency: _texto(fila['Currency']),
  };
}

// Clave de orden TOTAL — mismos campos exactos que el canon de huella() (ver abajo). Dos
// items distintos en CUALQUIER campo persistible producen claves distintas; dos items
// idénticos en todos esos campos son indistinguibles para el hash de cualquier forma
// (tanto da cuál quede primero). A diferencia de la clave anterior (solo
// order+transactionDate+amount), esto evita que un empate en esos 3 campos (p.ej. dos filas
// del mismo order/fecha/monto con fee/net/cardBrand/checkout distintos) se resuelva por
// POSICIÓN ORIGINAL en el CSV — ya no depende del orden estable de Array.sort.
function _claveOrdenTotal(i) {
  return JSON.stringify([
    i.transactionDate ? i.transactionDate.toISOString() : null,
    i.type,
    i.order,
    i.cardBrand,
    i.availableOn ? i.availableOn.toISOString() : null,
    i.amount,
    i.fee,
    i.feeEstimado,
    i.net,
    i.checkout,
    i.paymentMethod,
    i.currency,
  ]);
}

// Orden determinístico de items[] antes de hashear/persistir — independiente del orden en
// que las filas aparecen en el archivo (dos exports del mismo payout con filas reordenadas
// deben producir la MISMA huella).
function _ordenarItems(items) {
  return [...items].sort((a, b) => {
    const ka = _claveOrdenTotal(a);
    const kb = _claveOrdenTotal(b);
    return ka < kb ? -1 : (ka > kb ? 1 : 0);
  });
}

// huella — sha256 del JSON canónico (orden determinístico + solo los campos persistibles)
// de items[] (design.md "Idempotency": "unique payoutId + huella — misma huella -> ya
// cargado; huella distinta -> conflicto, nunca sobreescribe"). Exportada para que
// shopify-reporte.service.js (PR2) la reuse al detectar duplicados/conflictos.
function huella(items) {
  const canon = JSON.stringify(_ordenarItems(items ?? []).map(i => ({
    transactionDate: i.transactionDate ? i.transactionDate.toISOString() : null,
    type: i.type,
    order: i.order,
    cardBrand: i.cardBrand,
    availableOn: i.availableOn ? i.availableOn.toISOString() : null,
    amount: i.amount,
    fee: i.fee,
    feeEstimado: i.feeEstimado,
    net: i.net,
    checkout: i.checkout,
    paymentMethod: i.paymentMethod,
    currency: i.currency,
  })));
  return crypto.createHash('sha256').update(canon).digest('hex');
}

// parseShopifyReporte — función pura (design.md "Parser", "Testing Strategy"): agrupa por
// `Payout ID`, separa filas pendientes/sin ID, calcula fee estimado y huella por payout.
// Nunca persiste nada — eso es responsabilidad de shopify-reporte.service.js (PR2).
async function parseShopifyReporte(buffer) {
  let filas;
  try {
    filas = await _leerFilas(buffer);
  } catch (err) {
    if (err instanceof BadRequestError) throw err;
    throw new BadRequestError(`Error al leer el archivo CSV: ${err.message}`);
  }

  const pendientesFilas = [];
  const porPayoutId = new Map();

  for (const fila of filas) {
    const payoutId = _texto(fila['Payout ID']);
    const status = _texto(fila['Payout Status']);
    const item = _itemDesdeFila(fila);

    // spec.md "Pending Rows Are Informational Only": blanco en Payout ID O status=pending
    // -> nunca se persiste como payout (el status manda, incluso si el ID viniera presente).
    if (!payoutId || status === 'pending') {
      pendientesFilas.push({ ...item, payoutId, payoutStatus: status });
      continue;
    }

    const payoutDate = _parseFechaISO(fila['Payout Date']);
    if (!porPayoutId.has(payoutId)) {
      porPayoutId.set(payoutId, { payoutId, payoutDate, items: [] });
    }
    const grupo = porPayoutId.get(payoutId);

    // design.md "Parser": "A payout with inconsistent Payout Date across its rows is
    // rejected as a file error" — error de ARCHIVO (no de fila/payout individual), igual
    // que el criterio de integridad de netpay-reporte-parser.service.js#_agruparPorDeposito.
    if (payoutDate && grupo.payoutDate && payoutDate.getTime() !== grupo.payoutDate.getTime()) {
      throw new BadRequestError(
        `El Payout ID ${payoutId} tiene un Payout Date inconsistente entre sus filas.`,
      );
    }
    if (!grupo.payoutDate) grupo.payoutDate = payoutDate;

    grupo.items.push(item);
  }

  const payouts = [...porPayoutId.values()].map((g) => {
    const items = _ordenarItems(g.items);
    const montoBruto = _redondear2(items.reduce((acc, i) => acc + i.amount, 0));
    const feeTotal = _redondear2(items.reduce((acc, i) => acc + i.fee, 0));
    const montoNeto = _redondear2(items.reduce((acc, i) => acc + i.net, 0));
    const tieneFeeEstimado = items.some(i => i.feeEstimado);
    const moneda = items.find(i => i.currency)?.currency ?? null;

    return {
      payoutId: g.payoutId,
      payoutDate: g.payoutDate,
      montoBruto,
      feeTotal,
      montoNeto,
      tieneFeeEstimado,
      moneda,
      huella: huella(items),
      items,
    };
  });

  const pendientes = {
    filas: pendientesFilas,
    total: pendientesFilas.length,
    montoNeto: _redondear2(pendientesFilas.reduce((acc, f) => acc + f.net, 0)),
  };

  return { payouts, pendientes };
}

module.exports = {
  parseShopifyReporte,
  huella,
  // Exportado para solicitud-cobro-numo-shopify (numo-shopify-matcher.js) — ver
  // estimarNetoShopify() arriba.
  FEE_ESTIMADO_FIJO,
  FEE_ESTIMADO_PCT,
  estimarNetoShopify,
};
