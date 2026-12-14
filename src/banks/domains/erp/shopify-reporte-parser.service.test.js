'use strict';

// shopify-reporte-parser.service.test.js — parsea el CSV REAL que exporta Shopify Payments
// ("payment_transactions_export.csv", un solo encabezado en la fila 1, a diferencia del
// Excel de Netpay que tiene branding antes de cada tabla). Mismo criterio que
// netpay-reporte-parser.service.test.js: se verifica contra el archivo real cuando está
// presente (carpeta NUMO/ local, nunca commiteada a numo-backend — contiene datos reales de
// pagos), y se saltea en CI (clona solo numo-backend) sin fallar el deploy.

const fs = require('fs');
const path = require('path');
const { Readable } = require('stream');
const {
  parseShopifyReporte, huella, FEE_ESTIMADO_FIJO, FEE_ESTIMADO_PCT, estimarNetoShopify,
} = require('./shopify-reporte-parser.service');

const REPO_ROOT = path.join(__dirname, '../../../../..');
const PATH_SHOPIFY_CSV = path.join(REPO_ROOT, 'payment_transactions_export.csv');

function testSiExiste(filePath, nombre, fn) {
  if (!fs.existsSync(filePath)) {
    // eslint-disable-next-line no-console
    console.warn(`[shopify-reporte-parser.service.test.js] saltado: falta fixture real ${filePath}`);
    test.skip(nombre, fn);
    return;
  }
  test(nombre, fn);
}

// Encabezado real de Shopify (payment_transactions_export.csv) — usado por los workbooks
// sintéticos de los casos de borde para no depender del archivo real fuera del repo.
const HEADER_COMPLETO = [
  'Transaction Date', 'Type', 'Order', 'Card Brand', 'Card Source', 'Payout Status',
  'Payout Date', 'Payout ID', 'Available On', 'Amount', 'Fee', 'Net', 'Checkout',
  'Payment Method Name', 'Presentment Amount', 'Presentment Currency', 'Currency',
];

function _csvDesdeFilas(header, filas) {
  const lineas = [header.join(','), ...filas.map(f => header.map(h => (f[h] ?? '')).join(','))];
  return Buffer.from(`${lineas.join('\n')}\n`, 'utf8');
}

function _filaCompleta(overrides = {}) {
  return {
    'Transaction Date': '2026-10-29 17:50:44 -0600',
    Type: 'charge',
    Order: '#1001',
    'Card Brand': 'visa',
    'Card Source': 'online',
    'Payout Status': 'paid',
    'Payout Date': '2026-11-10',
    'Payout ID': '900000001',
    'Available On': '2026-11-10',
    Amount: '100.00',
    Fee: '5.00',
    Net: '95.00',
    Checkout: '#1234567890',
    'Payment Method Name': 'card',
    'Presentment Amount': '100.00',
    'Presentment Currency': 'MXN',
    Currency: 'MXN',
    ...overrides,
  };
}

describe('parseShopifyReporte — archivo real (payment_transactions_export.csv)', () => {
  testSiExiste(PATH_SHOPIFY_CSV, 'agrupa por Payout ID y neta los reembolsos (payout 147466256569: 9 filas, 3 reembolsos negativos)', async () => {
    const buffer = fs.readFileSync(PATH_SHOPIFY_CSV);
    const { payouts } = await parseShopifyReporte(buffer);

    const objetivo = payouts.find(p => p.payoutId === '147466256569');
    expect(objetivo).toBeDefined();
    expect(objetivo.items).toHaveLength(9);
    // Verificado a mano contra el CSV real: suma exacta de Amount/Fee/Net de las 9 filas,
    // incluyendo 3 reembolsos (Net negativo) netados en el total — no excluidos.
    expect(objetivo.montoBruto).toBe(25582.93);
    expect(objetivo.feeTotal).toBe(953.83);
    expect(objetivo.montoNeto).toBe(24629.10);
    expect(objetivo.payoutDate).toEqual(new Date(Date.UTC(2026, 10, 26)));
    expect(objetivo.tieneFeeEstimado).toBe(false);
  });

  testSiExiste(PATH_SHOPIFY_CSV, '8 payouts agrupados + 3 filas pending sin Payout ID en pendientes, nunca persistidas como payout', async () => {
    const buffer = fs.readFileSync(PATH_SHOPIFY_CSV);
    const { payouts, pendientes } = await parseShopifyReporte(buffer);

    expect(payouts).toHaveLength(8);
    expect(payouts.every(p => p.payoutId !== '' && p.payoutId != null)).toBe(true);
    expect(pendientes.total).toBe(3);
    expect(pendientes.filas).toHaveLength(3);
    expect(pendientes.montoNeto).toBe(7931.64);
  });
});

describe('parseShopifyReporte — pendientes (Payout ID en blanco o status=pending)', () => {
  test('fila con status=pending y Payout ID en blanco va a pendientes, no crea payout', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({ 'Payout ID': '900000001', Order: '#1' }),
      _filaCompleta({
        'Payout Status': 'pending', 'Payout ID': '', Amount: '50.00', Fee: '2.00', Net: '48.00', Order: '#2',
      }),
    ]);

    const { payouts, pendientes } = await parseShopifyReporte(buffer);

    expect(payouts).toHaveLength(1);
    expect(payouts[0].payoutId).toBe('900000001');
    expect(pendientes.total).toBe(1);
    expect(pendientes.filas[0].net).toBe(48.00);
  });

  test('fila status=pending CON Payout ID igual va a pendientes (status manda, no solo el ID en blanco)', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({ 'Payout ID': '900000001', Order: '#1' }),
      _filaCompleta({
        'Payout Status': 'pending', 'Payout ID': '900000099', Amount: '30.00', Fee: '1.00', Net: '29.00', Order: '#2',
      }),
    ]);

    const { payouts, pendientes } = await parseShopifyReporte(buffer);

    expect(payouts).toHaveLength(1);
    expect(payouts.find(p => p.payoutId === '900000099')).toBeUndefined();
    expect(pendientes.total).toBe(1);
  });
});

describe('parseShopifyReporte — estimación de Fee cuando viene en blanco', () => {
  test('Fee en blanco y Amount>0: se estima 3.02 + 3.3997% del Amount, feeEstimado=true, Net (si viene) no se recalcula', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({
        Amount: '100.00', Fee: '', Net: '92.50', Order: '#1',
      }),
    ]);

    const { payouts } = await parseShopifyReporte(buffer);
    const [payout] = payouts;

    // 3.02 + 0.033997*100 = 6.4197 -> redondeado a 6.42
    expect(payout.items[0].fee).toBe(6.42);
    expect(payout.items[0].feeEstimado).toBe(true);
    // El Net YA viene en el archivo — nunca se recalcula a partir del fee estimado.
    expect(payout.items[0].net).toBe(92.50);
    expect(payout.montoNeto).toBe(92.50);
    expect(payout.tieneFeeEstimado).toBe(true);
  });

  test('Fee Y Net en blanco: Net se calcula como Amount - fee (usando el fee estimado)', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({
        Amount: '100.00', Fee: '', Net: '', Order: '#1',
      }),
    ]);

    const { payouts } = await parseShopifyReporte(buffer);
    const [payout] = payouts;

    expect(payout.items[0].fee).toBe(6.42);
    expect(payout.items[0].net).toBe(93.58); // 100 - 6.42
    expect(payout.montoNeto).toBe(93.58);
  });

  test('Fee presente (no en blanco): nunca se estima, feeEstimado=false', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({
        Amount: '100.00', Fee: '5.00', Net: '95.00', Order: '#1',
      }),
    ]);

    const { payouts } = await parseShopifyReporte(buffer);
    expect(payouts[0].items[0].fee).toBe(5.00);
    expect(payouts[0].items[0].feeEstimado).toBe(false);
    expect(payouts[0].tieneFeeEstimado).toBe(false);
  });
});

describe('parseShopifyReporte — validación de encabezados requeridos', () => {
  test('falta la columna "Fee": BadRequestError, cero escrituras', async () => {
    const headerSinFee = HEADER_COMPLETO.filter(h => h !== 'Fee');
    const buffer = _csvDesdeFilas(headerSinFee, [_filaCompleta()]);

    await expect(parseShopifyReporte(buffer)).rejects.toThrow(/Fee/);
  });

  test('falta la columna "Payout ID": BadRequestError', async () => {
    const headerSinPayoutId = HEADER_COMPLETO.filter(h => h !== 'Payout ID');
    const buffer = _csvDesdeFilas(headerSinPayoutId, [_filaCompleta()]);

    await expect(parseShopifyReporte(buffer)).rejects.toThrow(/Payout ID/);
  });
});

describe('parseShopifyReporte — consistencia de Payout Date dentro de un mismo Payout ID', () => {
  test('mismo Payout ID con Payout Date distinto entre filas: rechaza el archivo entero', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({ 'Payout ID': '900000001', 'Payout Date': '2026-11-10', Order: '#1' }),
      _filaCompleta({ 'Payout ID': '900000001', 'Payout Date': '2026-11-11', Order: '#2' }),
    ]);

    await expect(parseShopifyReporte(buffer)).rejects.toThrow(/900000001/);
  });

  test('mismo Payout ID con el mismo Payout Date en todas sus filas: no rechaza, agrupa normalmente', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({ 'Payout ID': '900000001', 'Payout Date': '2026-11-10', Order: '#1' }),
      _filaCompleta({ 'Payout ID': '900000001', 'Payout Date': '2026-11-10', Order: '#2' }),
    ]);

    const { payouts } = await parseShopifyReporte(buffer);
    expect(payouts).toHaveLength(1);
    expect(payouts[0].items).toHaveLength(2);
  });
});

describe('parseShopifyReporte — celda numérica corrupta (Amount/Fee/Net)', () => {
  test('Amount con texto no numérico (no vacío): rechaza el archivo con BadRequestError, nunca sigue con 0', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({ Amount: 'no-es-un-numero', Order: '#1' }),
    ]);

    await expect(parseShopifyReporte(buffer)).rejects.toThrow(/Amount/);
  });

  test('Fee con texto no numérico (no vacío): rechaza el archivo con BadRequestError', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({ Fee: 'N/D', Order: '#1' }),
    ]);

    await expect(parseShopifyReporte(buffer)).rejects.toThrow(/Fee/);
  });

  test('Net con texto no numérico (no vacío): rechaza el archivo con BadRequestError', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({ Net: '#¡ERROR!', Order: '#1' }),
    ]);

    await expect(parseShopifyReporte(buffer)).rejects.toThrow(/Net/);
  });

  test('celda VACÍA (no corrupta) sigue tratándose como 0, sin error', async () => {
    const buffer = _csvDesdeFilas(HEADER_COMPLETO, [
      _filaCompleta({
        Amount: '0', Fee: '', Net: '', Order: '#1',
      }),
    ]);

    const { payouts } = await parseShopifyReporte(buffer);
    expect(payouts[0].items[0].fee).toBe(0);
    expect(payouts[0].items[0].net).toBe(0);
  });
});

describe('huella — sha256 canónico de items[]', () => {
  function item(overrides = {}) {
    return {
      transactionDate: new Date('2026-11-10T00:00:00.000Z'),
      type: 'charge',
      order: '#1',
      cardBrand: 'visa',
      availableOn: new Date('2026-11-10T00:00:00.000Z'),
      amount: 100,
      fee: 5,
      feeEstimado: false,
      net: 95,
      checkout: '#123',
      paymentMethod: 'card',
      currency: 'MXN',
      ...overrides,
    };
  }

  test('estable: los mismos items (mismo orden) producen siempre el mismo hash', () => {
    const items = [item({ order: '#1' }), item({ order: '#2' })];
    expect(huella(items)).toBe(huella(items));
    expect(huella(items)).toHaveLength(64);
  });

  test('sensible a diferencias: cambiar un monto cambia el hash', () => {
    const base = [item({ order: '#1' }), item({ order: '#2' })];
    const modificado = [item({ order: '#1' }), item({ order: '#2', amount: 999 })];
    expect(huella(base)).not.toBe(huella(modificado));
  });

  test('estable sin importar el orden de entrada (se canonicaliza internamente)', () => {
    const a = [item({ order: '#1' }), item({ order: '#2' })];
    const b = [item({ order: '#2' }), item({ order: '#1' })];
    expect(huella(a)).toBe(huella(b));
  });

  // Bug real: la clave de ordenamiento `${order}|${transactionDate}|${amount}` empata cuando
  // dos filas comparten order+fecha+monto pero difieren en fee/net/cardBrand/checkout — el
  // sort estable de Array deja el empate resuelto por POSICIÓN ORIGINAL en el CSV, justo lo
  // que huella() necesita evitar (misma huella sin importar el orden de filas en el archivo).
  test('empate order+fecha+amount con fee/net distintos: huella() da el mismo hash sin importar el orden de entrada', () => {
    const base = {
      order: '#1',
      transactionDate: new Date('2026-11-10T00:00:00.000Z'),
      amount: 100,
    };
    const itemA = item({ ...base, fee: 5, net: 95, cardBrand: 'visa', checkout: '#111' });
    const itemB = item({ ...base, fee: 3, net: 97, cardBrand: 'mastercard', checkout: '#222' });

    const entradaUno = [itemA, itemB];
    const entradaDos = [itemB, itemA];

    expect(huella(entradaUno)).toBe(huella(entradaDos));
  });
});

// solicitud-cobro-numo-shopify (PR1, Phase 1.2): FEE_ESTIMADO_FIJO/FEE_ESTIMADO_PCT y
// estimarNetoShopify() pasan de ser detalle interno de este parser a fuente única reusada
// por numo-shopify-matcher.js — mismo cálculo exacto que ya usa _itemDesdeFila(), solo
// expuesto para que el nuevo dominio nunca duplique la fórmula.
describe('exports: FEE_ESTIMADO_FIJO / FEE_ESTIMADO_PCT / estimarNetoShopify', () => {
  test('expone las constantes de fee exactas que ya usa el parser', () => {
    expect(FEE_ESTIMADO_FIJO).toBe(3.02);
    expect(FEE_ESTIMADO_PCT).toBe(0.033997);
  });

  test('estimarNetoShopify(amount) = amount - round2(FIJO + PCT*amount)', () => {
    // 500 - round2(3.02 + 0.033997*500) = 500 - round2(20.0185) = 500 - 20.02 = 479.98
    expect(estimarNetoShopify(500)).toBe(479.98);
    // 300 - round2(3.02 + 0.033997*300) = 300 - round2(13.2191) = 300 - 13.22 = 286.78
    expect(estimarNetoShopify(300)).toBe(286.78);
  });

  test('estimarNetoShopify(0) no divide por cero ni devuelve negativo fantasma', () => {
    expect(estimarNetoShopify(0)).toBe(0);
  });
});
