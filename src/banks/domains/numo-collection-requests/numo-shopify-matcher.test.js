'use strict';

// numo-shopify-matcher.test.js — solicitud-cobro-numo-shopify (PR1, Phase 2.1/5.1). Cubre
// spec.md "Multi-CxC sum" (agrupación por pedidoShopify, no neto(individual) por CxC),
// design.md "Tolerance"/"Window" (piso fijo, ventana calendario anclada a medianoche MX) y
// "Query cost" (ranking por concepto /shopify/i + menor diferencia absoluta).

const {
  agruparPorPedidoShopify, estimarMontoEsperado, estimarNetoShopifyPorFormaPago,
  recalcularEstimacion, calcularTolerancia, calcularVentana,
  rankearCandidatos, TOLERANCIA_PCT, TOLERANCIA_MINIMA,
  FORMAS_PAGO_CON_TARIFA_FIJA, FORMA_PAGO_MSI, MSI_PCT_MIN, MSI_PCT_MAX,
} = require('./numo-shopify-matcher');

function cxc(overrides = {}) {
  return {
    erpId: 'CXC-1', montoVenta: 100, pedidoShopify: null, formaPago: 'tarjeta_nacional', ...overrides,
  };
}

// Mismas 5 tarifas de catálogo confirmadas contra el PDF real de fees de Shopify Payments
// (ver header de la tarea) — mismo fixture que numo-shopify-config.js#TARIFAS_DEFAULT.
const TARIFAS = {
  tarjeta_nacional: { pct: 0.034, fijo: 3.00 },
  tarjeta_internacional: { pct: 0.039, fijo: 3.00 },
  amex: { pct: 0.039, fijo: 3.00 },
  usdc: { pct: 0.034, fijo: 3.00 },
  oxxo: { pct: 0.038, fijo: 4.00 },
};

describe('agruparPorPedidoShopify', () => {
  test('pedidoShopify vacío/null: cada CxC es su propio grupo (nunca se colapsan entre sí)', () => {
    const cxcs = [cxc({ erpId: 'A' }), cxc({ erpId: 'B' })];
    const grupos = agruparPorPedidoShopify(cxcs);
    expect(grupos).toHaveLength(2);
    expect(grupos.every((g) => g.pedidoShopify === null)).toBe(true);
    expect(grupos.map((g) => g.cxcs[0].erpId)).toEqual(['A', 'B']);
  });

  test('mismo pedidoShopify (trim-insensible a espacios): se agrupan en UN solo grupo', () => {
    const cxcs = [
      cxc({ erpId: 'A', pedidoShopify: '#1001' }),
      cxc({ erpId: 'B', pedidoShopify: ' #1001 ' }),
      cxc({ erpId: 'C', pedidoShopify: '#2002' }),
    ];
    const grupos = agruparPorPedidoShopify(cxcs);
    expect(grupos).toHaveLength(2);
    const grupo1001 = grupos.find((g) => g.pedidoShopify === '#1001');
    expect(grupo1001.cxcs.map((c) => c.erpId)).toEqual(['A', 'B']);
  });

  test('mismo pedidoShopify con formaPago DISTINTA entre sus CxC: rechaza (un pedido Shopify real es UNA sola forma de pago)', () => {
    const cxcs = [
      cxc({ erpId: 'A', pedidoShopify: '#900', formaPago: 'tarjeta_nacional' }),
      cxc({ erpId: 'B', pedidoShopify: '#900', formaPago: 'amex' }),
    ];
    expect(() => agruparPorPedidoShopify(cxcs)).toThrow(/forma(s)? de pago/i);
  });

  test('CxC sin formaPago capturada (solicitud vieja, pre-cambio): default "tarjeta_nacional" — no choca con otra CxC del mismo pedido que SÍ trae tarjeta_nacional explícito', () => {
    const cxcs = [
      cxc({ erpId: 'A', pedidoShopify: '#900', formaPago: undefined }),
      cxc({ erpId: 'B', pedidoShopify: '#900', formaPago: 'tarjeta_nacional' }),
    ];
    expect(() => agruparPorPedidoShopify(cxcs)).not.toThrow();
  });

  // [Fix 2 — RELIABILITY-001, CRITICAL] formaPago YA se valida consistente dentro de un
  // mismo pedidoShopify, pero feeManualPct (solo relevante para msi) no — 2+ CxC msi del
  // mismo pedido con feeManualPct DISTINTO usaban en silencio el de la primera CxC del grupo.
  test('mismo pedidoShopify, ambas msi, feeManualPct DISTINTO entre sus CxC: rechaza', () => {
    const cxcs = [
      cxc({
        erpId: 'A', pedidoShopify: '#900', formaPago: 'msi', feeManualPct: 0.08,
      }),
      cxc({
        erpId: 'B', pedidoShopify: '#900', formaPago: 'msi', feeManualPct: 0.10,
      }),
    ];
    expect(() => agruparPorPedidoShopify(cxcs)).toThrow(/#900/);
    expect(() => agruparPorPedidoShopify(cxcs)).toThrow(/feeManualPct/i);
  });

  test('mismo pedidoShopify, ambas msi, MISMO feeManualPct: pasa', () => {
    const cxcs = [
      cxc({
        erpId: 'A', pedidoShopify: '#900', formaPago: 'msi', feeManualPct: 0.08,
      }),
      cxc({
        erpId: 'B', pedidoShopify: '#900', formaPago: 'msi', feeManualPct: 0.08,
      }),
    ];
    expect(() => agruparPorPedidoShopify(cxcs)).not.toThrow();
  });

  test('mismo pedidoShopify, formaPago NO msi, feeManualPct distinto (irrelevante): nunca lo valida', () => {
    const cxcs = [
      cxc({
        erpId: 'A', pedidoShopify: '#900', formaPago: 'tarjeta_nacional', feeManualPct: 0.08,
      }),
      cxc({
        erpId: 'B', pedidoShopify: '#900', formaPago: 'tarjeta_nacional', feeManualPct: 0.10,
      }),
    ];
    expect(() => agruparPorPedidoShopify(cxcs)).not.toThrow();
  });
});

describe('estimarMontoEsperado', () => {
  // spec.md "Multi-CxC sum": CxC A ($500) + CxC B ($300) SIN pedidoShopify compartido ->
  // suma de cada neto individual, NUNCA net(A+B).
  test('sin pedidoShopify compartido: suma de netos individuales, no net(suma)', () => {
    const cxcs = [cxc({ erpId: 'A', montoVenta: 500 }), cxc({ erpId: 'B', montoVenta: 300 })];
    // net(500) tarjeta_nacional = 500 - round2(3.00+0.034*500) = 500-20.00 = 480.00
    // net(300) tarjeta_nacional = 300 - round2(3.00+0.034*300) = 300-13.20 = 286.80
    expect(estimarMontoEsperado(cxcs, TARIFAS)).toBe(766.80);
  });

  test('mismo pedidoShopify: UN solo fee fijo sobre la suma del grupo (distinto del caso sin agrupar)', () => {
    const cxcs = [
      cxc({ erpId: 'A', montoVenta: 500, pedidoShopify: '#900' }),
      cxc({ erpId: 'B', montoVenta: 300, pedidoShopify: '#900' }),
    ];
    // net(800) tarjeta_nacional = 800 - round2(3.00+0.034*800) = 800-30.20 = 769.80
    expect(estimarMontoEsperado(cxcs, TARIFAS)).toBe(769.80);
  });

  test('grupo en msi: usa el feeManualPct de la CxC, nunca una tarifa de catálogo', () => {
    const cxcs = [cxc({ erpId: 'A', montoVenta: 1000, formaPago: 'msi', feeManualPct: 0.08 })];
    // net(1000) = 1000 - round2(1000*0.08) = 1000-80 = 920
    expect(estimarMontoEsperado(cxcs, TARIFAS)).toBe(920);
  });

  test('CxC sin formaPago (solicitud vieja): usa la tarifa de tarjeta_nacional por default', () => {
    const cxcs = [cxc({ erpId: 'A', montoVenta: 500, formaPago: undefined })];
    expect(estimarMontoEsperado(cxcs, TARIFAS)).toBe(480.00);
  });
});

describe('estimarNetoShopifyPorFormaPago', () => {
  test('amount <= 0: devuelve el mismo amount (o 0), nunca aplica fee', () => {
    expect(estimarNetoShopifyPorFormaPago(0, 'tarjeta_nacional', TARIFAS)).toBe(0);
    expect(estimarNetoShopifyPorFormaPago(-50, 'tarjeta_nacional', TARIFAS)).toBe(-50);
  });

  test.each([
    ['tarjeta_nacional', 1000, 37.00, 963.00],
    ['tarjeta_internacional', 1000, 42.00, 958.00],
    ['amex', 1000, 42.00, 958.00],
    ['usdc', 1000, 37.00, 963.00],
    ['oxxo', 1000, 42.00, 958.00],
  ])('%s: fee = round2(fijo + pct*amount)', (formaPago, amount, feeEsperado, netoEsperado) => {
    const tarifa = TARIFAS[formaPago];
    const feeReal = Math.round((tarifa.fijo + tarifa.pct * amount + Number.EPSILON) * 100) / 100;
    expect(feeReal).toBe(feeEsperado);
    expect(estimarNetoShopifyPorFormaPago(amount, formaPago, TARIFAS)).toBe(netoEsperado);
  });

  test('formaPago ausente en el catálogo de tarifas: fallback a tarjeta_nacional', () => {
    // tarjeta_nacional: fee = round2(3.00+0.034*1000) = 37.00 -> net = 963.00
    expect(estimarNetoShopifyPorFormaPago(1000, 'forma-desconocida', TARIFAS)).toBe(963.00);
  });

  test('msi: aplica feeManualPct sobre el monto completo, SIN cargo fijo', () => {
    expect(estimarNetoShopifyPorFormaPago(1000, FORMA_PAGO_MSI, TARIFAS, 0.08)).toBe(920);
  });

  test.each([0, 1, -0.1, 1.5, null, undefined, 'abc'])(
    'msi con feeManualPct inválido (%p): rechaza',
    (feeManualPct) => {
      expect(() => estimarNetoShopifyPorFormaPago(1000, FORMA_PAGO_MSI, TARIFAS, feeManualPct)).toThrow();
    },
  );

  test('FORMAS_PAGO_CON_TARIFA_FIJA: exactamente las 5 formas de catálogo, sin msi', () => {
    expect(FORMAS_PAGO_CON_TARIFA_FIJA).toEqual(['tarjeta_nacional', 'tarjeta_internacional', 'amex', 'usdc', 'oxxo']);
    expect(FORMAS_PAGO_CON_TARIFA_FIJA).not.toContain(FORMA_PAGO_MSI);
  });

  // [Fix 1 — RISK-F01, CRITICAL] feeManualPct solo validaba 0 < x < 1 — el PDF real de
  // tarifas Shopify Payments dice que msi va de 5.0% a 12.5% (AMBOS extremos válidos). Un
  // valor fuera de ese rango real (ej. 0.95) permitía declarar una comisión absurda.
  describe('rango real de MSI (5%-12.5%, RISK-F01)', () => {
    test('MSI_PCT_MIN/MSI_PCT_MAX: 0.05 y 0.125 (confirmado contra el PDF real)', () => {
      expect(MSI_PCT_MIN).toBe(0.05);
      expect(MSI_PCT_MAX).toBe(0.125);
    });

    test('feeManualPct = 0.05 (límite inferior real): PASA', () => {
      // net(1000) = 1000 - round2(1000*0.05) = 950
      expect(estimarNetoShopifyPorFormaPago(1000, FORMA_PAGO_MSI, TARIFAS, 0.05)).toBe(950);
    });

    test('feeManualPct = 0.125 (límite superior real): PASA', () => {
      // net(1000) = 1000 - round2(1000*0.125) = 875
      expect(estimarNetoShopifyPorFormaPago(1000, FORMA_PAGO_MSI, TARIFAS, 0.125)).toBe(875);
    });

    test('feeManualPct = 0.049 (justo debajo del mínimo real): rechaza', () => {
      expect(() => estimarNetoShopifyPorFormaPago(1000, FORMA_PAGO_MSI, TARIFAS, 0.049))
        .toThrow(/5%.*12\.5%/);
    });

    test('feeManualPct = 0.126 (justo arriba del máximo real): rechaza', () => {
      expect(() => estimarNetoShopifyPorFormaPago(1000, FORMA_PAGO_MSI, TARIFAS, 0.126))
        .toThrow(/5%.*12\.5%/);
    });
  });
});

describe('recalcularEstimacion', () => {
  test('devuelve {montoEsperado, tolerancia, ventana} combinando estimarMontoEsperado/calcularTolerancia/calcularVentana', () => {
    const cxcs = [cxc({ erpId: 'A', montoVenta: 500 }), cxc({ erpId: 'B', montoVenta: 300 })];
    const fechaVenta = new Date('2026-11-10T14:30:00.000Z');

    const { montoEsperado, tolerancia, ventana } = recalcularEstimacion(cxcs, fechaVenta, 12, TARIFAS);

    expect(montoEsperado).toBe(766.80);
    expect(tolerancia).toBe(15.34); // max(2%*766.80=15.336, 5) -> round2 = 15.34
    expect(ventana.desde).toEqual(new Date('2026-11-09T06:00:00.000Z'));
    expect(ventana.hasta).toEqual(new Date('2026-11-22T06:00:00.000Z'));
  });
});

describe('calcularTolerancia', () => {
  test('monto esperado grande: usa el 2%', () => {
    expect(calcularTolerancia(1000)).toBe(20);
  });

  test('monto esperado chico: usa el piso de $5', () => {
    expect(calcularTolerancia(100)).toBe(TOLERANCIA_MINIMA);
    expect(TOLERANCIA_PCT * 100).toBeLessThan(TOLERANCIA_MINIMA);
  });
});

describe('calcularVentana', () => {
  // spec.md "In-tolerance movement found" usa ~9 días de calendario de margen; acá se fija la
  // ventana default de diseño (12) para probar el anclaje a medianoche MX.
  test('ventana [fechaVenta-1d, fechaVenta+ventanaDias], anclada a medianoche MX', () => {
    // 2026-11-10 14:30 UTC = 08:30 hora de México (UTC-6 fijo) -> mismo día calendario MX.
    const fechaVenta = new Date('2026-11-10T14:30:00.000Z');
    const { desde, hasta } = calcularVentana(fechaVenta, 12);

    // Medianoche MX del 2026-11-10 = 2026-11-10T06:00:00.000Z
    expect(desde).toEqual(new Date('2026-11-09T06:00:00.000Z'));
    expect(hasta).toEqual(new Date('2026-11-22T06:00:00.000Z'));
  });

  test('ventana cruza medianoche MX: una venta a las 23:00 hora MX (05:00 UTC del día siguiente) ancla al día de México, no al día UTC', () => {
    // 2026-11-10 23:00 hora MX = 2026-11-11 05:00 UTC — el día calendario en México sigue
    // siendo el 10, aunque el instante UTC ya sea 11.
    const fechaVenta = new Date('2026-11-11T05:00:00.000Z');
    const { desde } = calcularVentana(fechaVenta, 12);
    expect(desde).toEqual(new Date('2026-11-09T06:00:00.000Z'));
  });
});

describe('rankearCandidatos', () => {
  test('ordena por menor |diferencia| absoluta cuando ningún concepto menciona "shopify"', () => {
    const movimientos = [
      { _id: 'lejos', deposito: 1200, concepto: 'DEPOSITO VARIOS' },
      { _id: 'cerca', deposito: 1010, concepto: 'DEPOSITO VARIOS' },
    ];
    const [primero, segundo] = rankearCandidatos(movimientos, 1000);
    expect(primero._id).toBe('cerca');
    expect(primero.diferencia).toBe(10);
    expect(segundo._id).toBe('lejos');
    expect(segundo.diferencia).toBe(200);
  });

  // design.md "Query cost": "/shopify/i es solo una clave de ranking" — un concepto que la
  // menciona gana AUNQUE su diferencia absoluta sea mayor que otro candidato sin la palabra.
  test('concepto con "shopify" (case-insensitive) rankea primero aunque su diferencia sea mayor', () => {
    const movimientos = [
      { _id: 'generico-cerca', deposito: 1005, concepto: 'DEPOSITO BANCARIO' },
      { _id: 'shopify-lejos', deposito: 1050, concepto: 'TRANSFERENCIA SHOPIFY PAYMENTS' },
    ];
    const [primero] = rankearCandidatos(movimientos, 1000);
    expect(primero._id).toBe('shopify-lejos');
  });

  test('lista vacía: no revienta, devuelve []', () => {
    expect(rankearCandidatos([], 1000)).toEqual([]);
  });
});
