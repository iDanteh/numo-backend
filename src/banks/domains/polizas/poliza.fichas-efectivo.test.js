'use strict';

// 2026-12-24 (pedido del usuario, ficha 12015): 066893 $104,729.90 junta la cobranza ($74,591.13) y
// las ventas agregadas ($30,138.77); los $2,933.86 de contado de la póliza van en 066894, no en él.
jest.mock('../reportes-por-facturar/FichaEfectivo.model', () => ({ find: jest.fn() }));
jest.mock('../reportes-por-facturar/VentaQuitadaFicha.model', () => ({ find: jest.fn() }));
jest.mock('../reportes-por-facturar/reportes-por-facturar.fichas-depositos', () => ({ movimientosDe: jest.fn(), resumir: jest.fn(),
  foliosDelCampo: t => String(t ?? '').match(/\d{5}/g) ?? [] }));

const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const VentaQuitada = require('../reportes-por-facturar/VentaQuitadaFicha.model');
const fichasDepositos = require('../reportes-por-facturar/reportes-por-facturar.fichas-depositos');
const { AccountPlan } = require('../../../shared/models/postgres');
const { _planAgregadasFicha, _aplicarFichasEfectivo } = require('./poliza.service');

const CUENTAS = [{ id: 1, codigo: '1102011001', nombre: 'BBVA' }, { id: 2, codigo: '1102012001', nombre: 'Banamex' },
  { id: 3, codigo: '1101010003', nombre: 'Caja por identificar' }];
const cuentaPorCodigo = new Map(CUENTAS.map(c => [c.codigo, c]));
const dep = (folio, banco, deposito) => ({ folio, banco, deposito, fecha: '2026-12-21T12:00:00Z' });
const venta = (concepto, importe, n) => ({ concepto, importe, facturaUuid: `U-${n}`, remision: `A0-${n}`, cobro: `C-${n}` });

const DEPOSITOS = [
  dep('065713', 'BBVA', 37347.45), dep('066465', 'BBVA', 55825.36), dep('066558', 'BBVA', 145270.10),
  dep('066559', 'BBVA', 104729.90), dep('066619', 'BBVA', 200000), dep('066625', 'BBVA', 39014.58),
  dep('066635', 'BBVA', 128999.38), dep('066893', 'Banamex', 104729.90), dep('066894', 'Banamex', 16081.57),
];
const VENTAS = [
  venta('consignacionFacturada', 711186.77, 1), venta('efectivoFacturado', 2933.86, 2), venta('efectivoFacturado', 16147.71, 3),
  venta('cobranzaEfectivo', 74591.13, 4), venta('ventaAgregada', 30138.77, 5),
];
const ficha = (ventas = VENTAS) => ({ _id: 'F', folio: 12015, estado: 'vigente', centroCostoId: 1, deposito: { ventas } });

async function renglones(ventas, depositos, resumen = { cuadre: 'cuadra', diferencia: 0 }) {
  FichaEfectivo.find.mockReturnValue({ lean: async () => [ficha(ventas)] });
  VentaQuitada.find.mockReturnValue({ lean: async () => [] });
  fichasDepositos.movimientosDe.mockResolvedValue(new Map());
  fichasDepositos.resumir.mockReturnValue({ ...resumen, depositos });
  jest.spyOn(AccountPlan, 'findAll').mockResolvedValue(CUENTAS);
  const enPoliza = ventas.filter(v => ['A0-1', 'A0-2'].includes(v.remision));
  const total = Math.round(enPoliza.reduce((s, v) => s + v.importe, 0) * 100) / 100;
  const consolidado = { concepto: 'Depósitos consolidados (Efectivo)', centroCosto: '300', debe: total, haber: 0,
    _detalle: enPoliza.map(v => ({ cfdiUuid: v.facturaUuid, monto: v.importe })) };
  const bloques = [{ movs: [consolidado] }];
  await _aplicarFichasEfectivo({ rfc: 'X' }, bloques, '2026-12-19', [{ centroCostoId: 1, centroCostoObj: { serieFacturacion: 'A0', clave: '300' } }]);
  return { consolidado, movs: bloques[0].movs, filas: bloques[0].movs.slice(1).map(m => [m.serie, m.debe]) };
}

afterEach(() => jest.restoreAllMocks());

test('ficha 12015: el contado sale de 066894 y el depósito de cobranza + agregadas no se toca', async () => {
  const { filas, consolidado } = await renglones(VENTAS, DEPOSITOS);
  expect(filas).toEqual([
    ['065713', 37347.45], ['066465', 55825.36], ['066558', 145270.10], ['066559', 104729.90],
    ['066619', 200000], ['066625', 39014.58], ['066635', 128999.38], ['066894', 2933.86],
  ]);
  expect(consolidado.debe).toBe(0);
});

test('las agregadas van completas en el depósito que las junta con la cobranza (a igual importe, el último)', () => {
  const plan = _planAgregadasFicha(ficha(), { cuadre: 'cuadra', depositos: DEPOSITOS }, cuentaPorCodigo);
  expect([...plan.usado]).toEqual([['066893', 30138.77]]);
  expect(plan.combinado.conceptos).toEqual(['cobranzaEfectivo']);
});

test('con un depósito exacto de las agregadas, o sin ninguno que las junte, sigue como antes', () => {
  const exacto = _planAgregadasFicha(ficha(), { cuadre: 'cuadra', depositos: [...DEPOSITOS, dep('066900', 'BBVA', 30138.77)] }, cuentaPorCodigo);
  expect([...exacto.usado]).toEqual([['066900', 30138.77]]);
  expect(exacto.combinado).toBeNull();
  const sin = _planAgregadasFicha(ficha(), { cuadre: 'cuadra', depositos: [dep('1'.repeat(6), 'BBVA', 800000), dep('2'.repeat(6), 'BBVA', 34998.24)] }, cuentaPorCodigo);
  expect([...sin.usado]).toEqual([['222222', 30138.77]]);
  expect(sin.combinado).toBeNull();
});

test('ficha sin ventas agregadas: la cobranza por separado se sigue apartando', async () => {
  const ventas = VENTAS.filter(v => v.concepto !== 'ventaAgregada');
  const { filas } = await renglones(ventas, [dep('100001', 'BBVA', 74591.13), dep('100002', 'BBVA', 730268.34)]);
  expect(filas).toEqual([['100002', 714120.63]]);
});

describe('ficha a la que le faltan depósitos (2026-12-24)', () => {
  const falta = diferencia => ({ cuadre: 'falta', diferencia });

  test('12015: los $3,000 son de ventas que no están en esta póliza → van los depósitos y solo un aviso', async () => {
    const ventas = VENTAS.map(v => (v.remision === 'A0-3' ? { ...v, importe: 16147.71 } : v));
    const { filas, movs, consolidado } = await renglones(ventas, DEPOSITOS, falta(3000));
    expect(filas).toHaveLength(8);
    expect(filas[7]).toEqual(['066894', 2933.86]);
    expect(consolidado.debe).toBe(0);
    expect(movs[1]._detalle.at(-1).nota).toMatch(/faltan \$3000\.00 .*de esta póliza, \$0\.00$/);
  });

  test('12017: lo que falta de las ventas de la póliza va a Caja por identificar y el total no cambia', async () => {
    const ventas = [venta('consignacionFacturada', 378378.47, 1), venta('cobranzaEfectivo', 20194.75, 4), venta('abonosEfectivo', 1795.12, 6)];
    const deps = [dep('067136', 'BBVA', 40000), dep('067138', 'BBVA', 100000), dep('067238', 'BBVA', 200000)];
    const { filas, movs, consolidado } = await renglones(ventas, deps, falta(60368.34));
    expect(filas).toEqual([['067136', 40000], ['067138', 100000], ['067238', 200000], ['FALTANTE', 38378.47]]);
    expect(movs[4]).toMatchObject({ concepto: 'FALTANTE FICHA 12015', cuenta: { codigo: '1101010003' } });
    expect(consolidado.debe).toBe(0);
    expect(movs[1]._detalle.at(-1).nota).toMatch(/ESTIMADO/);
  });

  test('el faltante nunca pasa del de la ficha; un depósito anotado en dos fichas no se toma', async () => {
    const ventas = [venta('consignacionFacturada', 1000, 1)];
    const deps = [dep('100001', 'BBVA', 600), { ...dep('100002', 'BBVA', 300), campoFicha: '12004 / 12007' }];
    const { filas, consolidado } = await renglones(ventas, deps, falta(100));
    expect(filas).toEqual([['100001', 600], ['FALTANTE', 100]]);
    expect(consolidado.debe).toBe(300);
  });

  test('sin depósitos, o si sobran, el efectivo se queda en el consolidado', async () => {
    for (const cuadre of ['sin', 'sobra']) {
      const { filas, consolidado } = await renglones(VENTAS, DEPOSITOS, { cuadre, diferencia: cuadre === 'sin' ? 834998.24 : -500 });
      expect(filas).toEqual([]);
      expect(consolidado.debe).toBe(714120.63);
    }
  });

  test('agregadas sin depósito que se reconozca: no se reservan ni se reparten', () => {
    const plan = _planAgregadasFicha(ficha(), { cuadre: 'falta', diferencia: 5000, depositos: [dep('100001', 'BBVA', 800000)] }, cuentaPorCodigo);
    expect(plan.usado.size + plan.porVenta.size).toBe(0);
  });
});
