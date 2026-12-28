'use strict';

// 2026-12-24 (pedido del usuario): los depósitos de una ficha de efectivo se reparten con un solo plan
// que leen Ingreso y Cobranza. Casos reales de CEDIS: fichas 12014, 12015 y 12017.
jest.mock('../reportes-por-facturar/FichaEfectivo.model', () => ({ find: jest.fn() }));
jest.mock('../reportes-por-facturar/VentaQuitadaFicha.model', () => ({ find: jest.fn() }));
jest.mock('../reportes-por-facturar/reportes-por-facturar.fichas-depositos', () => ({
  movimientosDe: jest.fn(), resumir: jest.fn(), foliosDelCampo: t => String(t ?? '').match(/\d{5}/g) ?? [],
}));

const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const VentaQuitada = require('../reportes-por-facturar/VentaQuitadaFicha.model');
const fichasDepositos = require('../reportes-por-facturar/reportes-por-facturar.fichas-depositos');
const { AccountPlan } = require('../../../shared/models/postgres');
const { _aplicarFichasEfectivo, _aplicarFichasEfectivoCobranza } = require('./poliza.service');
const { planFicha } = require('./plan-ficha-efectivo.pure');

const CUENTAS = [{ id: 1, codigo: '1102011001', nombre: 'BBVA' }, { id: 2, codigo: '1102012001', nombre: 'Banamex' },
  { id: 3, codigo: '1101010003', nombre: 'Caja por identificar' }];
const r2 = n => Math.round(n * 100) / 100;
const suma = xs => r2(xs.reduce((s, x) => s + x, 0));
const dep = (folio, banco, deposito, extra) => ({ folio, banco, deposito, fecha: '2026-12-21T12:00:00Z', ...extra });
const venta = (concepto, importe, n, extra) => ({ concepto, importe, facturaUuid: `U-${n}`, remision: `A0-${n}`, cobro: `C-${n}`, dia: '2026-12-19', cobradoEl: '2026-12-19', ...extra });

const DEPOSITOS = [
  dep('065713', 'BBVA', 37347.45), dep('066465', 'BBVA', 55825.36), dep('066558', 'BBVA', 145270.10),
  dep('066559', 'BBVA', 104729.90), dep('066619', 'BBVA', 200000), dep('066625', 'BBVA', 39014.58),
  dep('066635', 'BBVA', 128999.38), dep('066893', 'Banamex', 104729.90), dep('066894', 'Banamex', 16081.57),
];
// Contado: 10 cobros; el de $3,000 (CPF-261202296) no se depositó.
const VENTAS = [
  venta('consignacionFacturada', 711186.77, 1), venta('efectivoFacturado', 3000, 'TUT'), venta('efectivoFacturado', 4518.70, 2),
  venta('efectivoFacturado', 11562.87, 3), venta('cobranzaEfectivo', 74591.13, 4), venta('ventaAgregada', 30138.77, 5, { cobradoEl: '2026-12-18', facturaUuid: null, factura: 'F-A0-5' }), // las agregadas se guardan sin uuid
];
const FALTA_3000 = { cuadre: 'falta', diferencia: 3000 };

function preparar(ventas, depositos, resumen, extra = {}) {
  const ficha = { _id: 'F', folio: 12015, estado: 'vigente', centroCostoId: 1, cajas: ['A0|2026-12-19'], deposito: { ventas }, ...extra };
  const lista = { lean: async () => [ficha], sort: () => lista };
  FichaEfectivo.find.mockReturnValue(lista);
  VentaQuitada.find.mockReturnValue({ lean: async () => [] });
  fichasDepositos.movimientosDe.mockResolvedValue(new Map());
  fichasDepositos.resumir.mockReturnValue({ ...resumen, depositos });
  jest.spyOn(AccountPlan, 'findAll').mockResolvedValue(CUENTAS);
}
const filas = movs => movs.slice(1).map(m => [m.serie, m.debe]);
const notas = movs => movs.flatMap(m => m._detalle.map(d => d.nota)).filter(Boolean).join('\n');

async function ingreso(enPoliza) {
  const consolidado = { concepto: 'Depósitos consolidados (Efectivo)', centroCosto: '300', debe: suma(enPoliza.map(v => v.importe)), haber: 0,
    _detalle: enPoliza.map(v => ({ cfdiUuid: v.facturaUuid, monto: v.importe })) };
  const bloques = [{ movs: [consolidado] }];
  await _aplicarFichasEfectivo({ rfc: 'X' }, bloques, '2026-12-19', [{ centroCostoId: 1, centroCostoObj: { serieFacturacion: 'A0', clave: '300' } }]);
  return bloques[0].movs;
}
async function cobranza(enPoliza, dia = '2026-12-19') {
  const bucket = { concepto: 'EFECTIVO 300', formaPago: '01', centroCosto: '300', debe: suma(enPoliza.map(v => v.importe)), haber: 0,
    _detalle: enPoliza.map(v => ({ cfdiUuid: `PAGO-${v.remision}`, facturaUuid: `U-${v.remision.slice(3)}`.toLowerCase(), serie: `F-${v.remision}`, monto: v.importe })) };
  const bloques = [{ movs: [{ concepto: 'Clientes', haber: 1, debe: 0 }, bucket] }];
  await _aplicarFichasEfectivoCobranza({ rfc: 'X', tipo: 'D' }, bloques, dia);
  return bloques[0].movs.slice(1);
}

afterEach(() => jest.restoreAllMocks());

describe('Ingreso', () => {
  test('12015: mostrador en los 7 de BBVA, contado en 066894; el depósito de cobranza + agregadas no se toca', async () => {
    preparar(VENTAS, DEPOSITOS, FALTA_3000);
    const movs = await ingreso([VENTAS[0], VENTAS[2]]);
    expect(filas(movs)).toEqual([
      ['065713', 37347.45], ['066465', 55825.36], ['066558', 145270.10], ['066559', 104729.90],
      ['066619', 200000], ['066625', 39014.58], ['066635', 128999.38], ['066894', 4518.70],
    ]);
    expect(movs[0].debe).toBe(0);
    expect(notas(movs)).toMatch(/faltan \$3000\.00 .*de esta póliza, \$0\.00.*no se depositó: A0-TUT/);
    expect(notas(movs)).not.toMatch(/ESTIMADO/);
  });

  test('12015 con todo el contado en la póliza: los $3,000 van a FALTANTE FICHA en Caja por identificar', async () => {
    preparar(VENTAS, DEPOSITOS, FALTA_3000);
    const movs = await ingreso(VENTAS.slice(0, 4));
    expect(movs.at(-1)).toMatchObject({ serie: 'FALTANTE', concepto: 'FALTANTE FICHA 12015', debe: 3000, cuenta: { codigo: '1101010003' } });
    expect(suma(movs.map(m => m.debe))).toBe(730268.34);
  });

  test('12017: sin importes que coincidan, en orden y ESTIMADO; el total no cambia', async () => {
    const ventas = [venta('consignacionFacturada', 378378.47, 1), venta('cobranzaEfectivo', 20194.75, 4), venta('abonosEfectivo', 1795.12, 6)];
    preparar(ventas, [dep('067136', 'BBVA', 40000), dep('067138', 'BBVA', 100000), dep('067238', 'BBVA', 200000)], { cuadre: 'falta', diferencia: 60368.34 });
    const movs = await ingreso([ventas[0]]);
    expect(filas(movs)).toEqual([['067136', 40000], ['067138', 100000], ['067238', 200000], ['FALTANTE', 38378.47]]);
    expect(notas(movs)).toMatch(/ESTIMADO/);
    expect(notas(movs)).not.toMatch(/no se depositó/); // no se puede saber cuál
    // La cobranza de la ficha no tiene de dónde salir: también es faltante, en su póliza.
    preparar(ventas, [dep('067136', 'BBVA', 40000), dep('067138', 'BBVA', 100000), dep('067238', 'BBVA', 200000)], { cuadre: 'falta', diferencia: 60368.34 });
    expect(filas(await cobranza([ventas[1]]))).toEqual([['FALTANTE', 20194.75]]);
  });

  test('sin depósitos, si sobran, o sin ventas guardadas: se queda en el consolidado con un aviso', async () => {
    for (const [resumen, ventas] of [[{ cuadre: 'sin', diferencia: 1 }, VENTAS], [{ cuadre: 'sobra', diferencia: -500 }, VENTAS], [{ cuadre: 'cuadra', diferencia: 0 }, []]]) {
      preparar(ventas, DEPOSITOS, resumen);
      const movs = await ingreso([VENTAS[0]]);
      expect(filas(movs)).toEqual([]);
      expect(movs[0].debe).toBe(711186.77);
      expect(notas(movs)).toMatch(/⚠ FICHA EN EFECTIVO 12015/);
    }
  });

  test('ficha anterior sin ventas guardadas (12004): se arman del detalle si suman el total', async () => {
    const detalle = [venta('consignacionFacturada', 1000, 1), venta('salidaInformativa', 50, 2)];
    for (const [totalEntregar, esperado] of [[1000, [['100001', 1000]]], [1200, []]]) {
      preparar([], [dep('100001', 'BBVA', 1000)], { cuadre: 'cuadra', diferencia: 0 }, { detalle, totales: { totalEntregar } });
      expect(filas(await ingreso([detalle[0]]))).toEqual(esperado);
    }
  });

  test('un depósito anotado en dos fichas no se toma, y lo que no es faltante se queda en el consolidado', async () => {
    const ventas = [venta('consignacionFacturada', 1000, 1)];
    preparar(ventas, [dep('100001', 'BBVA', 600), dep('100002', 'BBVA', 300, { campoFicha: '12004 / 12007' })], { cuadre: 'falta', diferencia: 100 });
    const movs = await ingreso(ventas);
    expect(filas(movs)).toEqual([['100001', 600], ['FALTANTE', 100]]);
    expect(movs[0].debe).toBe(300);
  });
});

describe('Cobranza', () => {
  test('12015: la cobranza del día y la agregada de su día salen con 066893', async () => {
    preparar(VENTAS, DEPOSITOS, FALTA_3000);
    expect(filas(await cobranza([VENTAS[4]]))).toEqual([['066893', 74591.13]]);
    preparar(VENTAS, DEPOSITOS, FALTA_3000);
    expect(filas(await cobranza([VENTAS[5]], '2026-12-18'))).toEqual([['066893', 30138.77]]);
  });

  test('un pago que no está en ninguna ficha, o de otra fecha, se queda en EFECTIVO', async () => {
    preparar(VENTAS, DEPOSITOS, FALTA_3000);
    const movs = await cobranza([VENTAS[4], venta('cobranzaEfectivo', 500, 99)]);
    expect(movs[0].debe).toBe(500);
    expect(filas(movs)).toEqual([['066893', 74591.13]]);
    preparar(VENTAS, DEPOSITOS, FALTA_3000);
    expect(filas(await cobranza([VENTAS[4]], '2026-12-29'))).toEqual([]);
  });
});

describe('plan de reparto', () => {
  test('12016: lo cobrado en otra sucursal no se depositó y los demás grupos están completos', () => {
    const ventas = [venta('consignacionFacturada', 356442.80, 1), venta('abonosEfectivo', 3766.28, 2), venta('cobranzaEfectivo', 123261.91, 3), venta('cobroOtraSucursal', 51867.22, 4)];
    const depositos = [9941.75, 110869.72, 1025.03, 75713.06, 159604.32, 127342.14].map((x, i) => dep(String(100000 + i), 'BBVA', x));
    const { grupos } = planFicha({ ventas, depositos, diferencia: 50842.19 });
    expect([...grupos].map(([c, g]) => [c, g.faltante])).toEqual([['consignacionFacturada', 0], ['cobroOtraSucursal', 50842.19], ['cobranzaEfectivo', 0], ['abonosEfectivo', 0]]);
  });

  test('Ingreso + Cobranza nunca pasan del importe de un depósito, con cualquier ficha', () => {
    let semilla = 7;
    const azar = max => { semilla = (semilla * 48271) % 2147483647; return semilla % max; };
    const conceptos = ['consignacionFacturada', 'efectivoFacturado', 'cobroOtraSucursal', 'cobranzaEfectivo', 'abonosEfectivo', 'ventaAgregada'];
    for (let n = 0; n < 300; n++) {
      const ventas = Array.from({ length: 1 + azar(12) }, (_, i) => venta(conceptos[azar(6)], (1 + azar(500000)) / 100, i));
      const depositos = Array.from({ length: 1 + azar(7) }, (_, i) => dep(String(100000 + i), 'BBVA', (1 + azar(900000)) / 100));
      const total = suma(ventas.map(v => v.importe));
      const diferencia = Math.max(0, r2(total - suma(depositos.map(d => d.deposito))));
      const plan = planFicha({ ventas, depositos, diferencia });
      const usado = new Map();
      for (const [v, x] of plan.porVenta) {
        for (const p of x.partes) usado.set(p.dep.folio, r2((usado.get(p.dep.folio) ?? 0) + p.monto));
        expect(r2(suma(x.partes.map(p => p.monto)) + x.faltante + x.otro)).toBe(v.importe);
      }
      for (const d of depositos) expect(usado.get(d.folio) ?? 0).toBeLessThanOrEqual(d.deposito + 0.001);
      expect(suma([...plan.porVenta.values()].map(x => x.faltante))).toBeLessThanOrEqual(diferencia + 0.001);
    }
  });

  test('ficha de varios días: el reparto es por venta para no tomar el mismo depósito en dos pólizas', async () => {
    const ventas = [venta('consignacionFacturada', 1000, 1), venta('consignacionFacturada', 500, 2)];
    const varios = { cajas: ['A0|2026-12-18', 'A0|2026-12-19'] };
    const deps = [dep('100001', 'BBVA', 1000), dep('100002', 'BBVA', 500)];
    preparar(ventas, deps, { cuadre: 'cuadra', diferencia: 0 }, varios);
    expect(filas(await ingreso([ventas[0]]))).toEqual([['100001', 1000]]);
    preparar(ventas, deps, { cuadre: 'cuadra', diferencia: 0 }, varios);
    expect(filas(await ingreso([ventas[1]]))).toEqual([['100002', 500]]);
  });
});
