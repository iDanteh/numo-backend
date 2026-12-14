'use strict';

// numo-shopify-matcher.test.js — solicitud-cobro-numo-shopify (PR1, Phase 2.1/5.1). Cubre
// spec.md "Multi-CxC sum" (agrupación por pedidoShopify, no neto(individual) por CxC),
// design.md "Tolerance"/"Window" (piso fijo, ventana calendario anclada a medianoche MX) y
// "Query cost" (ranking por concepto /shopify/i + menor diferencia absoluta).

const {
  agruparPorPedidoShopify, estimarMontoEsperado, calcularTolerancia, calcularVentana,
  rankearCandidatos, TOLERANCIA_PCT, TOLERANCIA_MINIMA,
} = require('./numo-shopify-matcher');

function cxc(overrides = {}) {
  return { erpId: 'CXC-1', montoVenta: 100, pedidoShopify: null, ...overrides };
}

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
});

describe('estimarMontoEsperado', () => {
  // spec.md "Multi-CxC sum": CxC A ($500) + CxC B ($300) SIN pedidoShopify compartido ->
  // suma de cada neto individual, NUNCA net(A+B).
  test('sin pedidoShopify compartido: suma de netos individuales, no net(suma)', () => {
    const cxcs = [cxc({ erpId: 'A', montoVenta: 500 }), cxc({ erpId: 'B', montoVenta: 300 })];
    // net(500)=479.98, net(300)=286.78 -> 766.76 (ver shopify-reporte-parser.service.test.js)
    expect(estimarMontoEsperado(cxcs)).toBe(766.76);
  });

  test('mismo pedidoShopify: UN solo fee fijo sobre la suma del grupo (distinto del caso sin agrupar)', () => {
    const cxcs = [
      cxc({ erpId: 'A', montoVenta: 500, pedidoShopify: '#900' }),
      cxc({ erpId: 'B', montoVenta: 300, pedidoShopify: '#900' }),
    ];
    // net(800) = 800 - round2(3.02 + 0.033997*800) = 800 - 30.22 = 769.78
    expect(estimarMontoEsperado(cxcs)).toBe(769.78);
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
