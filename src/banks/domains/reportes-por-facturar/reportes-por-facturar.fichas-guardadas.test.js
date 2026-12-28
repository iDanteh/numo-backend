'use strict';

// Fichas de efectivo guardadas (2026-11-05): folio, todos los bancos (2026-11-17, sin
// elegir banco ni denominación), una caja en una sola ficha vigente, cancelar solo admin.
jest.mock('./FichaEfectivo.model', () => ({ find: jest.fn(), create: jest.fn(), findOneAndUpdate: jest.fn(), findOne: jest.fn(), collection: { dropIndex: jest.fn(async () => ({})) } }));
jest.mock('./reportes-por-facturar.fichas-historial', () => ({ registrar: jest.fn(async () => {}), registrarCancelacion: jest.fn(async () => {}) }));
jest.mock('./VentaQuitadaFicha.model', () => ({ find: jest.fn(() => ({ lean: async () => [], sort: () => ({ lean: async () => [] }) })), insertMany: jest.fn(async () => []), updateMany: jest.fn(async () => ({})), deleteMany: jest.fn(async () => ({})) }));
jest.mock('../../shared/models/Counter', () => ({ nextSeq: jest.fn(async () => ({ seq: 1 })) }));
jest.mock('../users/permisos-solo-admin', () => ({ esAdmin: jest.fn() }));
jest.mock('./reportes-por-facturar.fichas', () => ({ calcularFicha: jest.fn(), listarBancos: jest.fn(), ENTRADAS: ['efectivoFacturado', 'consignacionFacturada', 'cobranzaEfectivo', 'abonosEfectivo', 'miscelaneaEfectivo', 'cobroOtraSucursal', 'ventaAgregada'], CATEGORIAS_MOVIBLES: ['efectivoFacturado', 'consignacionFacturada', 'cobranzaEfectivo', 'abonosEfectivo', 'miscelaneaEfectivo', 'cobroOtraSucursal'] }));
jest.mock('./reportes-por-facturar.fichas-alertas', () => ({ obtenerConfig: jest.fn(async () => ({ diasAgregar: 0, correos: [] })), diaMinimoAgregar: jest.fn(() => null), notificarAjustes: jest.fn(async () => false), notificarCancelacion: jest.fn(async () => false) }));

const FichaEfectivo = require('./FichaEfectivo.model');
const { esAdmin } = require('../users/permisos-solo-admin');
const fichas = require('./reportes-por-facturar.fichas');
const svc = require('./reportes-por-facturar.fichas-guardadas');

const lean = v => ({ select: () => ({ lean: async () => v }), lean: async () => v });
const fichaCalc = (extra = {}) => ({
  centroCostoId: 3, sucursal: 'CONSTRUCASA', series: ['C0'], fechaInicio: '2026-10-31', fechaFin: '2026-10-31',
  cortes: [{ serie: 'C0', dia: '2026-10-31', totalEntregar: 1520.39 }],
  totales: { totalEntregar: 1520.39 },
  detalle: [{ dia: '2026-10-31', serie: 'C0', concepto: 'efectivoPorFacturar', remision: 'C0-2', importe: 1520.39 }],
  yaEnFicha: [], incompleta: false, ...extra,
});
const base = { rfc: 'R', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' };

beforeEach(() => {
  jest.clearAllMocks();
  fichas.listarBancos.mockResolvedValue([{ banco: 'Banorte', numeroCuenta: '0123' }, { banco: 'BBVA', numeroCuenta: null }]);
  fichas.calcularFicha.mockResolvedValue(fichaCalc());
  FichaEfectivo.create.mockImplementation(async d => ({ toObject: () => d }));
  jest.useFakeTimers({ now: new Date('2026-11-05T18:00:00Z'), doNotFake: ['nextTick', 'setImmediate', 'setTimeout'] });
});
afterEach(() => jest.useRealTimers());

test('folio: mes + consecutivo del mes (11001, 11002…), único por año; choque → siguiente; tope 999', async () => {
  const Counter = require('../../shared/models/Counter');
  const r1 = await svc.guardar(base, {});
  expect(Counter.nextSeq).toHaveBeenLastCalledWith('fichaEfectivo_202611');
  expect(r1).toMatchObject({ folio: 11001, anio: 2026 });
  Counter.nextSeq.mockResolvedValueOnce({ seq: 2 }).mockResolvedValueOnce({ seq: 3 });
  FichaEfectivo.create.mockRejectedValueOnce(Object.assign(new Error('dup'), { code: 11000 }));
  expect((await svc.guardar(base, {})).folio).toBe(11003);
  // Enero: 01001 (se muestra con el cero).
  jest.setSystemTime(new Date('2027-01-10T18:00:00Z'));
  const r3 = await svc.guardar(base, {});
  expect(Counter.nextSeq).toHaveBeenLastCalledWith('fichaEfectivo_202701');
  expect(svc.folioTexto(r3.folio)).toBe('01001');
  Counter.nextSeq.mockResolvedValueOnce({ seq: 1000 });
  await expect(svc.guardar(base, {})).rejects.toThrow(/999/);
});

test('guardar: recalcula y guarda con folio, TODOS los bancos (sin importe), sin denominaciones, cajas y detalle', async () => {
  // Lo que mande la pantalla de banco / denominación se ignora.
  const r = await svc.guardar({ ...base, bancos: [{ banco: 'Otro' }], sucursalBanco: '123', denominaciones: [{ tipo: 'Billete', valor: 300, cantidad: 1 }] }, { dbId: '5', nombre: 'Ana' });
  expect(r).toMatchObject({
    folio: 11001, sucursalBanco: null, cajas: ['C0|2026-10-31'],
    totalContado: null, diferencia: null, creadoPor: { id: '5', nombre: 'Ana' },
  });
  expect(r.bancos).toEqual([{ banco: 'Banorte', numeroCuenta: '0123', importe: null }, { banco: 'BBVA', numeroCuenta: null, importe: null }]);
  expect(r.denominaciones).toEqual([]);
  expect(r.detalle[0].remision).toBe('C0-2');
});

test('guardar: caja ya en otra ficha vigente, Kore incompleto → 409; sin efectivo → 400', async () => {
  fichas.calcularFicha.mockResolvedValueOnce(fichaCalc({ yaEnFicha: [{ caja: 'C0|2026-10-31', folio: 3 }] }));
  await expect(svc.guardar(base, {})).rejects.toThrow(/ficha 00003/);
  fichas.calcularFicha.mockResolvedValueOnce(fichaCalc({ incompleta: true }));
  await expect(svc.guardar(base, {})).rejects.toThrow(/Kore no respondió/);
  fichas.calcularFicha.mockResolvedValueOnce(fichaCalc({ cortes: [] }));
  await expect(svc.guardar(base, {})).rejects.toThrow(/No hay efectivo/);
  expect(FichaEfectivo.create).not.toHaveBeenCalled();
});

test('listar: busca por remisión / factura y devuelve los renglones que coinciden', async () => {
  FichaEfectivo.find.mockReturnValue({ sort: () => ({ limit: () => ({ select: () => ({ lean: async () => [
    { _id: 'x', folio: 7, detalle: [{ remision: 'C0-2', factura: 'C0-1990' }, { remision: 'C0-9', factura: null }] },
  ] }) }) }) });
  const r = await svc.listar({ rfc: 'R', q: ' c0-1990 ' });
  expect(FichaEfectivo.find.mock.calls[0][0].$or).toEqual([{ 'detalle.remision': 'C0-1990' }, { 'detalle.factura': 'C0-1990' }, { 'detalle.facturaCanceladaFolio': 'C0-1990' }]);
  expect(r[0]).toMatchObject({ id: 'x', folio: 7, coincidencias: [{ remision: 'C0-2', factura: 'C0-1990' }] });
  expect(r[0].detalle).toBeUndefined();
});

test('listar: usuario con sucursales asignadas solo ve las suyas', async () => {
  FichaEfectivo.find.mockReturnValue({ sort: () => ({ limit: () => ({ select: () => ({ lean: async () => [] }) }) }) });
  await svc.listar({ rfc: 'R', centroCostoIds: [5, 9] });
  expect(FichaEfectivo.find.mock.calls[0][0]).toEqual({ rfc: 'R', centroCostoId: { $in: [5, 9] } });
  await svc.listar({ rfc: 'R', centroCostoId: '5', centroCostoIds: [5, 9] });
  expect(FichaEfectivo.find.mock.calls[1][0]).toEqual({ rfc: 'R', centroCostoId: 5 });
});

test('listar con página: salta, limita y cuenta vigentes / canceladas sin el filtro de estado', async () => {
  const llamadas = {};
  FichaEfectivo.find.mockReturnValue({ sort: () => ({ skip: n => { llamadas.skip = n; return { limit: l => { llamadas.limit = l; return { select: () => ({ lean: async () => [{ _id: 'a', folio: 3, estado: 'cancelada' }] }) }; } }; } }) });
  FichaEfectivo.countDocuments = jest.fn(async f => (f.estado === 'vigente' ? 40 : 7));
  const r = await svc.listar({ rfc: 'R', estado: 'cancelada', pagina: '2', porPagina: '5' });
  expect(llamadas).toEqual({ skip: 5, limit: 5 });
  expect(FichaEfectivo.find.mock.calls[0][0]).toEqual({ rfc: 'R', estado: 'cancelada' });
  expect(FichaEfectivo.countDocuments.mock.calls.map(c => c[0])).toEqual([{ rfc: 'R', estado: 'vigente' }, { rfc: 'R', estado: 'cancelada' }]);
  expect(r).toMatchObject({ total: 7, pagina: 2, porPagina: 5, conteo: { vigente: 40, cancelada: 7 }, items: [{ id: 'a', folio: 3 }] });
});

test('ventasDeposito: solo los renglones que suman (facturado), y si cuadra con el total', () => {
  const detalle = [
    { concepto: 'consignacionFacturada', remision: 'A0-1', importe: 120, facturado: 100 },
    { concepto: 'cobranzaEfectivo', remision: 'A0-2', importe: 50 },
    { concepto: 'ventaAgregada', remision: 'A0-3', importe: 30, facturado: 30 },
    { concepto: 'pagoGastos', importe: 40 },
    { concepto: 'efectivoPorFacturar', remision: 'A0-4', importe: 70 },
    { concepto: 'ventaQuitada', remision: 'A0-5', importe: 10 },
    { concepto: 'retiroEfectivo', importe: 500 },
  ];
  const r = svc.ventasDeposito(detalle, 180);
  expect(r.ventas.map(v => [v.remision, v.importe])).toEqual([['A0-1', 100], ['A0-2', 50], ['A0-3', 30]]);
  expect(r).toMatchObject({ total: 180, cuadra: true });
  expect(svc.ventasDeposito(detalle, 140).cuadra).toBe(false);
});

test('cancelar: solo admin y con motivo', async () => {
  esAdmin.mockResolvedValue(false);
  await expect(svc.cancelar({ rfc: 'R', id: 'x', motivo: 'error de captura' }, {})).rejects.toThrow(/administrador/);
  esAdmin.mockResolvedValue(true);
  await expect(svc.cancelar({ rfc: 'R', id: 'x', motivo: 'no' }, {})).rejects.toThrow(/motivo/);
  FichaEfectivo.findOneAndUpdate.mockReturnValue(lean({ _id: 'x', estado: 'cancelada' }));
  const r = await svc.cancelar({ rfc: 'R', id: 'x', motivo: 'error de captura' }, { dbId: '1', nombre: 'Admin' });
  expect(r.estado).toBe('cancelada');
  expect(FichaEfectivo.findOneAndUpdate.mock.calls[0][0]).toMatchObject({ estado: 'vigente' });
});

test('actualizar: solo admin, recalcula con el mismo folio y guarda quién y el total antes/después', async () => {
  const actual = { _id: 'x', rfc: 'R', folio: 12010, estado: 'vigente', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31', totales: { totalEntregar: 1000 } };
  esAdmin.mockResolvedValue(false);
  await expect(svc.actualizar({ rfc: 'R', id: 'x' }, {})).rejects.toThrow(/administrador/);
  esAdmin.mockResolvedValue(true);
  FichaEfectivo.findOne.mockReturnValue(lean(actual));
  fichas.calcularFicha.mockResolvedValue(fichaCalc({ yaEnFicha: [{ caja: 'C0|2026-10-31', folio: 12010, id: 'x' }] }));
  FichaEfectivo.findOneAndUpdate.mockImplementation((f, u) => lean({ ...actual, ...u.$set, actualizaciones: [u.$push.actualizaciones] }));
  const r = await svc.actualizar({ rfc: 'R', id: 'x' }, { dbId: '7', nombre: 'Lenin' });
  expect(fichas.calcularFicha).toHaveBeenCalledWith({ rfc: 'R', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31', ajustes: { fichaId: 'x', movidas: [] } });
  expect(r).toMatchObject({ folio: 12010, id: 'x', actualizadaPor: { id: '7', nombre: 'Lenin' }, totales: { totalEntregar: 1520.39 }, cajas: ['C0|2026-10-31'] });
  expect(r.actualizaciones[0]).toMatchObject({ por: { nombre: 'Lenin' }, totalAntes: 1000, totalDespues: 1520.39 });
});

test('actualizar: no cambia nada si Kore no respondió, si está cancelada o si un día ya está en otra ficha', async () => {
  esAdmin.mockResolvedValue(true);
  const actual = { _id: 'x', rfc: 'R', folio: 12010, estado: 'vigente', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31', totales: { totalEntregar: 1000 } };
  FichaEfectivo.findOne.mockReturnValue(lean(actual));
  fichas.calcularFicha.mockResolvedValueOnce(fichaCalc({ incompleta: true }));
  await expect(svc.actualizar({ rfc: 'R', id: 'x' }, {})).rejects.toThrow(/Kore/);
  fichas.calcularFicha.mockResolvedValueOnce(fichaCalc({ yaEnFicha: [{ caja: 'C0|2026-10-31', folio: 12011, id: 'otra' }] }));
  await expect(svc.actualizar({ rfc: 'R', id: 'x' }, {})).rejects.toThrow(/12011/);
  FichaEfectivo.findOne.mockReturnValue(lean({ ...actual, estado: 'cancelada' }));
  await expect(svc.actualizar({ rfc: 'R', id: 'x' }, {})).rejects.toThrow(/cancelada/);
  expect(FichaEfectivo.findOneAndUpdate).not.toHaveBeenCalled();
});

// 2026-12-17: "Guardar e imprimir" usa el cálculo de la ficha generada hace menos de 10 min (no vuelve a Kore).
describe('guardar con el cálculo ya hecho', () => {
  const calculos = require('./reportes-por-facturar.fichas-calculo');
  afterEach(() => jest.restoreAllMocks());

  test('con calculoId vigente no recalcula y aplica las ventas quitadas sobre ese cálculo', async () => {
    const previo = { centroCostoId: 3, sucursal: 'C', series: ['C0'], fechaInicio: '2026-10-31', fechaFin: '2026-10-31', cortes: [{ serie: 'C0', dia: '2026-10-31', totalEntregar: 10 }], totales: { totalEntregar: 10 }, detalle: [], incompleta: false };
    jest.spyOn(calculos, 'leerCalculo').mockResolvedValue(previo);
    const borrar = jest.spyOn(calculos, 'borrarCalculo').mockResolvedValue();
    fichas.listarBancos.mockResolvedValue([]);
    fichas.aplicarAjustesACalculo = jest.fn(async ({ ficha }) => ({ ...ficha, yaEnFicha: [] }));
    FichaEfectivo.create.mockImplementation(async d => ({ ...d, _id: 'n', toObject() { return d; } }));
    fichas.calcularFicha.mockClear();
    await svc.guardar({ rfc: 'R', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31', calculoId: 'abc' }, { dbId: '7' });
    expect(fichas.calcularFicha).not.toHaveBeenCalled();
    expect(fichas.aplicarAjustesACalculo).toHaveBeenCalledWith(expect.objectContaining({ rfc: 'R', ficha: previo, ajustes: null }));
    expect(borrar).toHaveBeenCalledWith('abc');
  });

  test('sin cálculo vigente recalcula como antes', async () => {
    jest.spyOn(calculos, 'leerCalculo').mockResolvedValue(null);
    fichas.listarBancos.mockResolvedValue([]);
    fichas.calcularFicha.mockResolvedValue({ centroCostoId: 3, series: ['C0'], fechaInicio: '2026-10-31', fechaFin: '2026-10-31', cortes: [{ serie: 'C0', dia: '2026-10-31' }], totales: {}, detalle: [], yaEnFicha: [], incompleta: false });
    FichaEfectivo.create.mockImplementation(async d => ({ ...d, _id: 'n', toObject() { return d; } }));
    await svc.guardar({ rfc: 'R', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31', calculoId: 'viejo' }, { dbId: '7' });
    expect(fichas.calcularFicha).toHaveBeenCalled();
  });
});

describe('mover ventas de categoría (2026-12-22)', () => {
  const q = { serie: 'C0', dia: '2026-10-31', concepto: 'consignacionFacturada', remision: 'C0-2', cobro: 'ABO-1', a: 'efectivoFacturado' };

  test('pide motivo y una categoría válida y distinta', async () => {
    await expect(svc.guardar({ ...base, mover: [q] }, {})).rejects.toThrow(/por qué se mueven/);
    await expect(svc.guardar({ ...base, mover: [{ ...q, a: 'totalEntregar' }], motivoMover: 'motivo' }, {})).rejects.toThrow(/categoría/);
    await expect(svc.guardar({ ...base, mover: [{ ...q, a: q.concepto }], motivoMover: 'motivo' }, {})).rejects.toThrow(/categoría/);
    expect(FichaEfectivo.create).not.toHaveBeenCalled();
  });

  test('guarda lo movido con quién lo movió y no manda correo de retirar / agregar', async () => {
    fichas.calcularFicha.mockResolvedValue(fichaCalc({ _ajustes: { quitados: [], agregados: [], movidas: [{ remision: 'C0-2' }] } }));
    const r = await svc.guardar({ ...base, mover: [q], motivoMover: 'factura individual' }, { dbId: '5', nombre: 'Ana' });
    expect(fichas.calcularFicha.mock.calls[0][0].ajustes).toMatchObject({ mover: [q], motivoMover: 'factura individual', movidoPor: { id: '5', nombre: 'Ana' } });
    expect(r.movidas).toEqual([{ remision: 'C0-2' }]);
    expect(require('./reportes-por-facturar.fichas-alertas').notificarAjustes).not.toHaveBeenCalled();
  });

  test('Bancos y pólizas siguen viendo la categoría original', () => {
    const r = svc.ventasDeposito([{ concepto: 'efectivoFacturado', conceptoMovidoDe: 'consignacionFacturada', importe: 10 }], 10);
    expect(r.ventas[0].concepto).toBe('consignacionFacturada');
    expect(r.cuadra).toBe(true);
  });
});
