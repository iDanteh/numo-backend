'use strict';

// "Estadística por facturar" (2026-10-29): de los depósitos PPD por facturar
// que entraron en el periodo, cuántos había, cuántos ya se facturaron y
// cuántos faltan, por almacén y día a día.
jest.mock('../../../visor/models/CFDI', () => ({ find: jest.fn() }));
jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));
jest.mock('../centros-costo/centros-costo.service', () => ({ resolveBySerieMap: jest.fn() }));
jest.mock('../erp/erp-sync.service', () => ({ obtenerDesglosesCobroAlmacen: jest.fn(), obtenerCuentaTicket: jest.fn() }));
jest.mock('./EstadisticaPorFacturarFoto.model', () => ({ findOneAndUpdate: jest.fn(), updateOne: jest.fn(async () => ({})), findOne: jest.fn(), find: jest.fn() }));
jest.mock('../erp/KoreRemision.model', () => ({ find: jest.fn(() => ({ lean: async () => [] })), bulkWrite: jest.fn(async () => ({})) }));
// Redis compartido entre workers (2026-12-02): `mockRedis.store` es el mismo aunque el módulo se
// cargue otra vez con jest.isolateModules (= otro worker del cluster). Apagado por omisión.
const mockRedis = { isReady: false, store: new Map() };
jest.mock('../../../shared/utils/redis-client', () => ({
  get isReady() { return mockRedis.isReady; },
  set: jest.fn(async (k, v) => { mockRedis.store.set(k, v); }),
  get: jest.fn(async k => mockRedis.store.get(k) ?? null),
}), { virtual: true });

const CFDI = require('../../../visor/models/CFDI');
const BankMovement = require('../banks/BankMovement.model');
const centros = require('../centros-costo/centros-costo.service');
const erp = require('../erp/erp-sync.service');
const est = require('./reportes-por-facturar.estadistica');
const Foto = require('./EstadisticaPorFacturarFoto.model');

const lean = v => ({ select: () => ({ lean: async () => v }) });
const dep = (folio, fecha, importe, links, extra = {}) => ({ folio, fecha: new Date(`${fecha}T00:00:00Z`), deposito: importe, concepto: `DEP ${folio}`, banco: 'BBVA', erpLinks: links, ...extra });
const link = (serie, folioExterno, tipoPago = 'PPD') => ({ serie, folioExterno, tipoPago, saldoPagado: 0 });

beforeEach(() => {
  jest.clearAllMocks();
  centros.resolveBySerieMap.mockResolvedValue({ A0: { id: 1, sucursal: 'CEDIS' }, I0: { id: 2, sucursal: 'ITURBIDE' } });
  BankMovement.find.mockReturnValue(lean([
    dep('100', '2026-10-20', 1000, [link('A0', '1')]),               // facturado en global el 22
    dep('101', '2026-10-20', 500, [link('A0', '2')]),                // falta, debe saldo
    dep('102', '2026-10-21', 300, [link('I0', '3')]),                // facturado a nombre del cliente el 21
    dep('103', '2026-10-21', 700, [link('A0', '4', 'PUE')]),         // PUE: no cuenta
    dep('104', '2026-10-21', 900, [link('A0', '5')]),                // PPD pero ya no "POR FACTURAR": no cuenta
    // Depósito de septiembre identificado el 21-oct (19:00 MX) → entra el 21
    dep('105', '2026-09-15', 200, [link('A0', '6')], { primeraIdentificacionAt: new Date('2026-10-22T01:00:00Z') }),
  ]));
  erp.obtenerDesglosesCobroAlmacen.mockImplementation(async ({ series, folios }) => series.map((s, i) => ({
    serieVenta: s, folioVenta: folios[i], fechaCreacion: '2026-10-01',
    ...({ 'A0|1': { serieFactura: 'A0', folioFactura: 'G1' }, 'I0|3': { serieFactura: 'I0', folioFactura: 'C1' } }[`${s}|${folios[i]}`] ?? {}),
  })));
  erp.obtenerCuentaTicket.mockImplementation(async ({ serie, folio }) => ({
    tipoPago: 'PPD', nombreTipoMovimiento: folio === '5' ? 'FACTURADO' : 'POR FACTURAR',
    saldoActual: folio === '2' ? 120.5 : 0, nombre: `CLIENTE ${serie}${folio}`,
  }));
  CFDI.find.mockReturnValue(lean([
    { serie: 'A0', folio: 'G1', fecha: '2026-10-22T18:00:00Z', receptor: { rfc: 'XAXX010101000' }, source: 'ERP' },
    { serie: 'I0', folio: 'C1', fecha: '2026-10-21T20:00:00Z', receptor: { rfc: 'ABC010101AB1' }, source: 'ERP' },
  ]));
});

test('había / facturados / faltan, por almacén y día a día', async () => {
  const r = await est.calcular({ rfc: 'CCO011113663', fechaInicio: '2026-10-20', fechaFin: '2026-10-22' });

  // Las PUE ni se consultan en Kore.
  expect(erp.obtenerDesglosesCobroAlmacen.mock.calls[0][0].folios).not.toContain('4');

  expect(r.depositos.map(d => [d.idNumo, d.entrada, d.estado])).toEqual([
    ['100', '2026-10-20', 'facturado'], ['101', '2026-10-20', 'falta'],
    ['102', '2026-10-21', 'facturado'], ['105', '2026-10-21', 'falta'],
  ]);
  expect(r.totales).toEqual({
    habia:      { depositos: 4, importe: 2000 },
    arrastre:   { depositos: 0, importe: 0 },
    nuevos:     { depositos: 4, importe: 2000 },
    facturados: { depositos: 2, importe: 1300, global: 1, cliente: 1 },
    faltan:     { depositos: 2, importe: 700, conSaldo: 1, saldo: 120.5 },
    avance:     50,
    promedioDiasParaFacturar: 1,
  });
  expect(r.porAlmacen.map(a => [a.serie, a.sucursal, a.habia.depositos, a.facturados.depositos])).toEqual([['A0', 'CEDIS', 3, 1], ['I0', 'ITURBIDE', 1, 1]]);
  expect(r.diaADia.map(d => [d.dia, d.nuevos.depositos, d.facturados.depositos, d.pendientes.depositos])).toEqual([
    ['2026-10-20', 2, 0, 2], ['2026-10-21', 2, 1, 3], ['2026-10-22', 0, 1, 2],
  ]);
  const f = r.depositos.find(d => d.idNumo === '100');
  expect(f).toMatchObject({ facturas: ['A0-G1'], tipoFactura: 'global', fechaFactura: '2026-10-22', diasParaFacturar: 2, cliente: 'CLIENTE A01' });
  expect(r.advertencias).toBeNull();
});

test('FALTAN: solo las remisiones que todavía no tienen factura (cliente y saldo de esas)', async () => {
  BankMovement.find.mockReturnValue(lean([dep('005240', '2026-10-20', 66128.39, [link('A0', '1'), link('A0', '2')])]));
  const r = await est.calcular({ rfc: 'CCO011113663', fechaInicio: '2026-10-20', fechaFin: '2026-10-22' });
  expect(r.depositos).toHaveLength(1);
  expect(r.depositos[0]).toMatchObject({ estado: 'falta', remisiones: ['A0-2'], cliente: 'CLIENTE A02', facturas: [], saldo: 120.5, importe: 66128.39 });
});

test('sucursal elegida: solo sus series', async () => {
  const r = await est.calcular({ rfc: 'CCO011113663', centroCostoId: 2, fechaInicio: '2026-10-20', fechaFin: '2026-10-22' });
  expect(BankMovement.find.mock.calls[0][0]['erpLinks.serie']).toEqual({ $in: ['I0'] });
  expect(r.sucursal).toBe('ITURBIDE');
  expect(r.depositos.map(d => d.idNumo)).toEqual(['102']);
});

test('Kore sin respuesta → advertencia', async () => {
  erp.obtenerCuentaTicket.mockRejectedValueOnce(new Error('429'));
  const r = await est.calcular({ rfc: 'CCO011113663', fechaInicio: '2026-10-20', fechaFin: '2026-10-22' });
  expect(r.advertencias[0]).toMatch(/no respondió 1 remisión/);
});

test('valida rango', () => {
  expect(() => est.validar({ rfc: 'X', fechaInicio: '2026-10-01', fechaFin: '2026-11-15' })).toThrow(/31 días/);
  expect(() => est.validar({ rfc: 'X', fechaInicio: '2026-10-05', fechaFin: '2026-10-01' })).toThrow(/anterior/);
});

test('segundo plano + Excel con RESUMEN, FACTURADOS y FALTAN', async () => {
  const ExcelJS = require('exceljs');
  const { id } = await est.iniciar({ rfc: 'CCO011113663', fechaInicio: '2026-10-20', fechaFin: '2026-10-22' }, { nombre: 'X' });
  for (let i = 0; i < 50 && (await est.estado(id)).estado === 'calculando'; i++) await new Promise(r => setImmediate(r));
  expect((await est.estado(id)).estado).toBe('listo');

  const { buffer, filename } = await est.excel(id);
  expect(filename).toBe('Estadistica_por_facturar_Todas_2026-10-20_2026-10-22.xlsx');
  const wb = new ExcelJS.Workbook();
  await wb.xlsx.load(buffer);
  expect(wb.worksheets.map(w => w.name)).toEqual(['RESUMEN', 'FACTURADOS', 'FALTAN']);
  expect(wb.getWorksheet('FACTURADOS').rowCount).toBe(3);
  expect(wb.getWorksheet('FALTAN').getRow(2).getCell(8).value).toBe('CLIENTE A02');
});

// 2026-12-02: producción corre en cluster (3 workers); el GET del avance cae en cualquiera.
test('cluster: otro worker ve el avance, el resultado y el Excel por Redis', async () => {
  mockRedis.isReady = true;
  try {
    const { id } = await est.iniciar({ rfc: 'CCO011113663', fechaInicio: '2026-10-20', fechaFin: '2026-10-22' }, { nombre: 'X' });
    let otro;
    jest.isolateModules(() => { otro = require('./reportes-por-facturar.estadistica'); });
    // Ya está en Redis antes de responder el POST.
    expect(['calculando', 'listo']).toContain((await otro.estado(id)).estado);
    for (let i = 0; i < 50 && (await otro.estado(id)).estado === 'calculando'; i++) await new Promise(r => setImmediate(r));
    const r = await otro.estado(id);
    expect(r.estado).toBe('listo');
    expect(r.resultado.totales).toEqual(JSON.parse(JSON.stringify((await est.estado(id)).resultado.totales)));
    expect((await otro.excel(id)).filename).toBe('Estadistica_por_facturar_Todas_2026-10-20_2026-10-22.xlsx');
    await expect(otro.estado('no-existe')).rejects.toThrow(/no encontrado/);
  } finally {
    mockRedis.isReady = false;
  }
});

test('sin Redis queda como antes: el mismo worker sí lo ve', async () => {
  const { id } = await est.iniciar({ rfc: 'CCO011113663', fechaInicio: '2026-10-20', fechaFin: '2026-10-22' }, { nombre: 'X' });
  for (let i = 0; i < 50 && (await est.estado(id)).estado === 'calculando'; i++) await new Promise(r => setImmediate(r));
  expect((await est.estado(id)).estado).toBe('listo');
  let otro;
  jest.isolateModules(() => { otro = require('./reportes-por-facturar.estadistica'); });
  await expect(otro.estado(id)).rejects.toThrow(/no encontrado/);
});

test('Excel FALTAN: primero los que deben, luego saldo a favor y al final los saldados', async () => {
  const ExcelJS = require('exceljs');
  BankMovement.find.mockReturnValue(lean([
    dep('201', '2026-10-20', 100, [link('A0', '21')]),   // saldado
    dep('202', '2026-10-20', 100, [link('A0', '22')]),   // saldo a favor
    dep('203', '2026-10-21', 100, [link('A0', '23')]),   // debe
  ]));
  const saldos = { 21: 0, 22: -1, 23: 50 };
  erp.obtenerCuentaTicket.mockImplementation(async ({ serie, folio }) => ({
    tipoPago: 'PPD', nombreTipoMovimiento: 'POR FACTURAR', saldoActual: saldos[folio], nombre: `CLIENTE ${serie}${folio}`,
  }));
  const { id } = await est.iniciar({ rfc: 'CCO011113663', fechaInicio: '2026-10-20', fechaFin: '2026-10-22' }, { nombre: 'X' });
  for (let i = 0; i < 50 && (await est.estado(id)).estado === 'calculando'; i++) await new Promise(r => setImmediate(r));
  const wb = new ExcelJS.Workbook();
  await wb.xlsx.load((await est.excel(id)).buffer);
  const ws = wb.getWorksheet('FALTAN');
  expect([2, 3, 4].map(n => ws.getRow(n).getCell(3).value)).toEqual(['203', '202', '201']);
});

// 2026-11-03 ARRASTRE: los de antes del periodo que seguían sin facturar al
// empezarlo cuentan en "había" (marcados), los facturados antes no.
test('arrastre: pendientes de antes del periodo', async () => {
  const actuales = [dep('100', '2026-10-20', 1000, [link('A0', '1')])];
  const anteriores = [
    dep('090', '2026-09-10', 400, [link('A0', '7')], { _id: 'a' }),   // sigue sin factura → falta
    dep('091', '2026-09-11', 250, [link('A0', '8')], { _id: 'b' }),   // facturado el 5-oct (antes del periodo) → no
    dep('092', '2026-09-12', 600, [link('A0', '9')], { _id: 'c' }),   // facturado el 21-oct (dentro) → sí
  ];
  BankMovement.find.mockReset().mockReturnValueOnce(lean(actuales)).mockReturnValueOnce(lean(anteriores));
  erp.obtenerDesglosesCobroAlmacen.mockImplementation(async ({ series, folios }) => series.map((sr, i) => ({
    serieVenta: sr, folioVenta: folios[i], fechaCreacion: '2026-09-01',
    ...({ 1: { serieFactura: 'A0', folioFactura: 'G1' }, 8: { serieFactura: 'A0', folioFactura: 'G0' }, 9: { serieFactura: 'A0', folioFactura: 'G2' } }[folios[i]] ?? {}),
  })));
  CFDI.find.mockReturnValue(lean([
    { serie: 'A0', folio: 'G1', fecha: '2026-10-22T18:00:00Z', receptor: { rfc: 'XAXX010101000' }, source: 'ERP' },
    { serie: 'A0', folio: 'G0', fecha: '2026-10-05T18:00:00Z', receptor: { rfc: 'XAXX010101000' }, source: 'ERP' },
    { serie: 'A0', folio: 'G2', fecha: '2026-10-21T18:00:00Z', receptor: { rfc: 'XAXX010101000' }, source: 'ERP' },
  ]));
  const r = await est.calcular({ rfc: 'R', fechaInicio: '2026-10-20', fechaFin: '2026-10-22' });
  const filtro = BankMovement.find.mock.calls[1][0];
  expect(filtro.fecha).toEqual({ $gte: new Date('2026-01-01T00:00:00.000Z'), $lt: new Date('2026-10-20T00:00:00.000Z') });
  expect(r.depositos.map(d => [d.idNumo, d.estado, d.arrastre])).toEqual([
    ['090', 'falta', true], ['092', 'facturado', true], ['100', 'facturado', false],
  ]);
  expect(r.totales.habia).toEqual({ depositos: 3, importe: 2000 });
  expect(r.totales.arrastre).toEqual({ depositos: 2, importe: 1000 });
  expect(r.totales.nuevos).toEqual({ depositos: 1, importe: 1000 });
  // Pendientes desde el primer día: los 2 de antes + el nuevo; el 21 se factura el 092, el 22 el 100.
  expect(r.diaADia.map(d => [d.dia, d.nuevos.depositos, d.facturados.depositos, d.pendientes.depositos])).toEqual([
    ['2026-10-20', 1, 0, 3], ['2026-10-21', 0, 1, 2], ['2026-10-22', 0, 1, 1],
  ]);
});

// 2026-10-30: el mes en curso se guarda y se ve al instante al entrar.
describe('mes en curso ya calculado', () => {
  const mes = () => { const hoy = new Date(Date.now() - 6 * 3600000).toISOString().slice(0, 10); return { fechaInicio: `${hoy.slice(0, 8)}01`, fechaFin: hoy }; };
  const conFoto = foto => Foto.findOneAndUpdate.mockReturnValue({ lean: async () => foto });

  test('sin foto → arranca el cálculo y la guarda', async () => {
    conFoto({ rfc: 'R' });
    const r = await est.fotoActual('R');
    expect(r).toMatchObject({ resultado: null, calculando: true });
    await est._esperarFotos();
    const [filtro, { $set }] = Foto.updateOne.mock.calls[0];
    expect(filtro).toEqual({ rfc: 'R', centroCostoId: null });
    expect($set).toMatchObject({ ...mes(), error: null });
    expect($set.resultado.totales).toBeDefined();
  });

  test('foto reciente del mes → se regresa al instante, sin recalcular', async () => {
    conFoto({ rfc: 'R', ...mes(), resultado: { totales: { x: 1 } }, calculadoEn: new Date() });
    const r = await est.fotoActual('R', '2');
    expect(r).toMatchObject({ resultado: { totales: { x: 1 } }, calculando: false });
    expect(Foto.findOneAndUpdate.mock.calls[0][0]).toEqual({ rfc: 'R', centroCostoId: 2 });
    expect(BankMovement.find).not.toHaveBeenCalled();
  });

  test('foto vieja → se muestra y se recalcula; de otro mes no se muestra', async () => {
    conFoto({ rfc: 'R', ...mes(), resultado: { viejo: true }, calculadoEn: new Date(Date.now() - 2 * 3600000) });
    expect(await est.fotoActual('R')).toMatchObject({ resultado: { viejo: true }, calculando: true });
    await est._esperarFotos();
    conFoto({ rfc: 'R', fechaInicio: '2020-01-01', resultado: { otroMes: true }, calculadoEn: new Date() });
    expect(await est.fotoActual('R')).toMatchObject({ resultado: null, calculando: true });
    await est._esperarFotos();
  });

  test('cron: solo las abiertas en los últimos 7 días', async () => {
    Foto.find.mockReturnValue({ select: () => ({ lean: async () => [{ rfc: 'R', centroCostoId: null }, { rfc: 'R', centroCostoId: 1 }] }) });
    expect(await est.recalcularFotosEnUso()).toBe(2);
    expect(Foto.find.mock.calls[0][0].consultadaEn.$gte).toBeInstanceOf(Date);
    expect(Foto.updateOne).toHaveBeenCalledTimes(2);
  });
});
