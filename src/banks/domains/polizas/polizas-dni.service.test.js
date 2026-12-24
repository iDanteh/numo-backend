'use strict';

jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));
jest.mock('./PolizaDni.model', () => ({ find: jest.fn(), aggregate: jest.fn(), create: jest.fn(), findById: jest.fn(), countDocuments: jest.fn() }));

const ExcelJS = require('exceljs');
const BankMovement = require('../banks/BankMovement.model');
const PolizaDni = require('./PolizaDni.model');
const dni = require('./polizas-dni.service');

const cadena = (rows) => ({ select: () => ({ sort: () => ({ lean: async () => rows }), lean: async () => rows }) });

beforeEach(() => jest.clearAllMocks());

test('_montoDni: depósito completo, o lo no cubierto por la CxC ligada', () => {
  expect(dni._montoDni({ deposito: 1000 })).toBe(1000);
  expect(dni._montoDni({ deposito: 1000, saldoErp: 400 })).toBe(600);
  expect(dni._montoDni({ deposito: 1000, saldoErp: 1200 })).toBe(0);
});

test('_conceptoPoliza: mes completo con nombre del mes; rango parcial con fechas', () => {
  expect(dni._conceptoPoliza('BBVA', '2026-12-01', '2026-12-31')).toBe('DEPOSITOS NO IDENTIFICADOS BBVA DICIEMBRE 2026');
  expect(dni._conceptoPoliza('Banamex', '2026-12-01', '2026-12-15')).toBe('DEPOSITOS NO IDENTIFICADOS BANAMEX DEL 01/12/2026 AL 15/12/2026');
});

test('candidatos: agrupa por banco, separa los que ya están en una póliza vigente y los bancos sin cuenta', async () => {
  BankMovement.find.mockReturnValue(cadena([
    { _id: 'a', banco: 'BBVA', fecha: new Date('2026-12-05T18:00:00Z'), folio: '070001', concepto: 'DEP EFECTIVO', deposito: 500 },
    { _id: 'b', banco: 'BBVA', fecha: new Date('2026-12-06T18:00:00Z'), folio: '070002', concepto: 'SPEI', deposito: 1000, saldoErp: 250 },
    { _id: 'c', banco: 'Banamex', fecha: new Date('2026-12-07T18:00:00Z'), folio: '070003', concepto: 'DEP', deposito: 300 },
    { _id: 'd', banco: 'HSBC', fecha: new Date('2026-12-07T18:00:00Z'), folio: '070004', concepto: 'DEP', deposito: 80 },
    { _id: 'e', banco: 'BBVA', fecha: new Date('2026-12-08T18:00:00Z'), folio: '070005', concepto: 'DEP', deposito: 90 },
  ]));
  PolizaDni.find.mockReturnValue({ select: () => ({ lean: async () => [
    { _id: 'P1', fechaInicio: '2026-11-01', fechaFin: '2026-11-30', bancos: [{ banco: 'BBVA', folio: 3, movimientos: [{ movimientoId: 'e' }] }] },
  ] }) });
  const r = await dni.candidatos({ fechaInicio: '2026-12-01', fechaFin: '2026-12-31' });
  expect(r.bancos.map(b => [b.banco, b.cuenta, b.total, b.movimientos.length])).toEqual([
    ['BBVA', '1102011001', 1250, 2], ['Banamex', '1102012001', 300, 1],
  ]);
  expect(r.total).toBe(1550);
  expect(r.yaEnPoliza).toEqual([expect.objectContaining({ movimientoId: 'e', folio: 3, polizaId: 'P1' })]);
  expect(r.sinCuenta).toEqual([{ banco: 'HSBC', movimientos: 1, total: 80 }]);
  const filtro = BankMovement.find.mock.calls[0][0];
  expect(filtro).toMatchObject({ isActive: true, status: { $in: ['no_identificado', 'reclasificado', null] }, deposito: { $gt: 0 } });
  expect(filtro.fecha.$gte.toISOString()).toBe('2026-12-01T00:00:00.000Z');
});

test('candidatos: los "Por conciliar" (reclasificado) entran y se cuentan aparte (2026-12-23)', async () => {
  BankMovement.find.mockReturnValue(cadena([
    { _id: 'a', banco: 'BBVA', fecha: new Date('2026-12-05T12:00:00Z'), folio: '1', concepto: 'x', deposito: 500 },
    { _id: 'b', banco: 'BBVA', fecha: new Date('2026-12-06T12:00:00Z'), folio: '2', concepto: 'y', deposito: 1000, saldoErp: 400, status: 'reclasificado' },
  ]));
  PolizaDni.find.mockReturnValue({ select: () => ({ lean: async () => [] }) });
  const r = await dni.candidatos({ fechaInicio: '2026-12-01', fechaFin: '2026-12-31' });
  expect(r.total).toBe(1100);
  expect(r.porConciliar).toEqual({ movimientos: 1, total: 600 });
  expect(r.bancos[0].movimientos.map(m => m.estado)).toEqual(['no_identificado', 'reclasificado']);
});

test('candidatos: periodo inválido', async () => {
  await expect(dni.candidatos({ fechaInicio: '2026-12-31', fechaFin: '2026-12-01' })).rejects.toThrow('posterior');
  await expect(dni.candidatos({ fechaInicio: 'x', fechaFin: '2026-12-01' })).rejects.toThrow('fechaInicio');
});

test('generarExcel: una pestaña por banco, encabezado P de Ingreso y cargo/abono por depósito', async () => {
  const buffer = await dni.generarExcel({
    fechaInicio: '2026-12-01', fechaFin: '2026-12-31', fecha: '2026-12-31',
    bancos: [
      { banco: 'BBVA', cuenta: '1102011001', folio: 7, movimientos: [{ fecha: new Date('2026-12-05T18:00:00Z'), folio: '070001', concepto: 'DEP EFECTIVO', monto: 500 }] },
      { banco: 'Banamex', cuenta: '1102012001', folio: 8, movimientos: [{ fecha: new Date('2026-12-07T18:00:00Z'), folio: '070003', concepto: 'DEP', monto: 300 }] },
    ],
  });
  const wb = new ExcelJS.Workbook();
  await wb.xlsx.load(buffer);
  expect(wb.worksheets.map(w => w.name)).toEqual(['BBVA', 'Banamex']);
  const filas = [];
  wb.getWorksheet('BBVA').eachRow(r => filas.push(r.values.slice(1)));
  expect(filas[0].slice(2, 8)).toEqual(['1', 7, '1', '0', 'DEPOSITOS NO IDENTIFICADOS BBVA DICIEMBRE 2026', '11']);
  expect(filas[1]).toEqual(['M1', 1102011001, '070001', 0, 500, 21, 0, 'DNI 05/12/2026 DEP EFECTIVO', 1, '']);
  expect(filas[2]).toEqual(['M1', 2103030001, '070001', 1, 500, 0, 0, 'DNI 05/12/2026 DEP EFECTIVO', 1, '']);
});

test('generar: folios consecutivos por banco desde el siguiente libre', async () => {
  BankMovement.find.mockReturnValue(cadena([
    { _id: 'a', banco: 'BBVA', fecha: new Date('2026-12-05T18:00:00Z'), folio: '1', concepto: 'x', deposito: 10 },
    { _id: 'c', banco: 'Banamex', fecha: new Date('2026-12-07T18:00:00Z'), folio: '2', concepto: 'y', deposito: 20 },
  ]));
  PolizaDni.find.mockReturnValue({ select: () => ({ lean: async () => [] }) });
  PolizaDni.aggregate.mockResolvedValue([{ max: 4 }]);
  PolizaDni.create.mockImplementation(async d => ({ toObject: () => ({ _id: 'N', ...d }) }));
  const r = await dni.generar({ fechaInicio: '2026-12-01', fechaFin: '2026-12-31' }, { _id: 'u1', nombre: 'Ana' });
  expect(r.poliza.bancos.map(b => [b.banco, b.folio])).toEqual([['BBVA', 5], ['Banamex', 6]]);
  expect(PolizaDni.create.mock.calls[0][0]).toMatchObject({ fecha: '2026-12-31', total: 30, movimientos: 2, generadoPor: { userId: 'u1', nombre: 'Ana' } });
});

describe('reversión (2026-12-21)', () => {
  const dniVigente = {
    _id: 'D1', tipo: 'dni', estado: 'vigente', fechaInicio: '2026-12-01', fechaFin: '2026-12-31',
    bancos: [{ banco: 'BBVA', cuenta: '1102011001', folio: 5, movimientos: [
      { movimientoId: 'a', fecha: new Date('2026-12-05T12:00:00Z'), folio: '070001', concepto: 'DEP A', deposito: 500, monto: 500 },
      { movimientoId: 'b', fecha: new Date('2026-12-06T12:00:00Z'), folio: '070002', concepto: 'DEP B', deposito: 300, monto: 300 },
      { movimientoId: 'c', fecha: new Date('2026-12-07T12:00:00Z'), folio: '070003', concepto: 'DEP C', deposito: 200, monto: 200 },
      { movimientoId: 'd', fecha: new Date('2026-12-08T12:00:00Z'), folio: '070004', concepto: 'DEP D', deposito: 100, monto: 100 },
    ] }],
  };
  beforeEach(() => {
    PolizaDni.find.mockImplementation((f) => f.tipo === 'reversion'
      ? { select: () => ({ lean: async () => [{ _id: 'R0', bancos: [{ folio: 1, movimientos: [{ movimientoId: 'd' }] }] }] }) }
      : { lean: async () => [dniVigente] });
    BankMovement.find.mockReturnValue({ select: () => ({ lean: async () => [
      { _id: 'a', status: 'identificado', isActive: true, identificadoPor: [{ fechaId: new Date('2027-01-10T18:00:00Z') }] },
      { _id: 'b', status: 'no_identificado', isActive: true },
      { _id: 'c', status: 'identificado', isActive: true, identificadoPor: [{ fechaId: new Date('2027-02-03T18:00:00Z') }] },
      { _id: 'd', status: 'identificado', isActive: true, identificadoPor: [{ fechaId: new Date('2027-01-05T18:00:00Z') }] },
    ] }) });
  });

  test('candidatosReversion: solo los identificados en el periodo y no revertidos', async () => {
    const r = await dni.candidatosReversion({ fechaInicio: '2027-01-01', fechaFin: '2027-01-31' });
    expect(r.bancos).toHaveLength(1);
    expect(r.bancos[0].movimientos.map(m => [m.movimientoId, m.monto, m.folioPolizaDni, m.estadoAlRevertir])).toEqual([['a', 500, 5, 'identificado']]);
    expect(r.total).toBe(500);
    expect(r.pendientesOtroPeriodo).toEqual({ movimientos: 1, total: 200 }); // 'c' se identificó en febrero
  });

  test('candidatosReversion: pasar a "Por conciliar" no se revierte; pasar a "Otros" sí (2026-12-23)', async () => {
    BankMovement.find.mockReturnValue({ select: () => ({ lean: async () => [
      { _id: 'a', status: 'reclasificado', isActive: true, updatedAt: new Date('2027-01-10T18:00:00Z') },
      { _id: 'b', status: 'otros', isActive: true, updatedAt: new Date('2027-01-10T18:00:00Z') },
      { _id: 'c', status: 'no_identificado', isActive: true },
    ] }) });
    const r = await dni.candidatosReversion({ fechaInicio: '2027-01-01', fechaFin: '2027-01-31' });
    expect(r.bancos[0].movimientos.map(m => [m.movimientoId, m.estadoAlRevertir])).toEqual([['b', 'otros']]);
    expect(r.pendientesOtroPeriodo.movimientos).toBe(0);
  });

  test('generarExcel de reversión: Diario, cargo 2103030001 y abono al banco', async () => {
    const buffer = await dni.generarExcel({
      tipo: 'reversion', fechaInicio: '2027-01-01', fechaFin: '2027-01-31', fecha: '2027-01-31',
      bancos: [{ banco: 'BBVA', cuenta: '1102011001', folio: 2, movimientos: [{ fecha: new Date('2026-12-05T12:00:00Z'), folio: '070001', concepto: 'DEP A', monto: 500, folioPolizaDni: 5 }] }],
    });
    const wb = new ExcelJS.Workbook();
    await wb.xlsx.load(buffer);
    const filas = [];
    wb.getWorksheet('BBVA').eachRow(r => filas.push(r.values.slice(1)));
    expect(filas[0].slice(2, 7)).toEqual(['3', 2, '1', '0', 'REVERSION DEPOSITOS NO IDENTIFICADOS BBVA ENERO 2027']);
    expect(filas[1]).toEqual(['M1', 2103030001, '070001', 0, 500, 0, 0, 'REV DNI 5 05/12/2026 DEP A', 1, '']);
    expect(filas[2]).toEqual(['M1', 1102011001, '070001', 1, 500, 21, 0, 'REV DNI 5 05/12/2026 DEP A', 1, '']);
  });
});

describe('actualizar (2026-12-21)', () => {
  test('rehace la póliza con lo de hoy en Bancos: conserva folio del banco, banco nuevo toma el siguiente, excluye la propia póliza', async () => {
    const doc = {
      _id: 'P1', tipo: 'dni', estado: 'vigente', fechaInicio: '2026-12-01', fechaFin: '2026-12-31', total: 500, movimientos: 1,
      bancos: [{ banco: 'BBVA', cuenta: '1102011001', folio: 7, total: 500, movimientos: [{ movimientoId: 'a', monto: 500 }] }],
      save: jest.fn(async () => {}),
      toObject() { return this; },
    };
    PolizaDni.findById.mockResolvedValue(doc);
    PolizaDni.countDocuments.mockResolvedValue(0);
    PolizaDni.aggregate.mockResolvedValue([{ max: 9 }]);
    BankMovement.find.mockReturnValue(cadena([
      { _id: 'a', banco: 'BBVA', fecha: new Date('2026-12-05T12:00:00Z'), folio: '070001', concepto: 'DEP', deposito: 500 },
      { _id: 'n', banco: 'Banamex', fecha: new Date('2026-12-20T12:00:00Z'), folio: '070099', concepto: 'NUEVO', deposito: 800 },
    ]));
    PolizaDni.find.mockImplementation((q) => {
      expect(q._id).toEqual({ $ne: 'P1' }); // no se cuenta a sí misma como "ya en póliza"
      return { select: () => ({ lean: async () => [] }) };
    });
    const r = await dni.actualizar('P1', { nombre: 'yo' });
    expect(doc.bancos.map(b => [b.banco, b.folio, b.total])).toEqual([['BBVA', 7, 500], ['Banamex', 10, 800]]);
    expect(doc.total).toBe(1300);
    expect(doc.actualizadaPor.nombre).toBe('yo');
    expect(r.antes).toEqual({ total: 500, movimientos: 1 });
  });

  test('DNI con reversión vigente no se actualiza', async () => {
    PolizaDni.findById.mockResolvedValue({ _id: 'P1', tipo: 'dni', estado: 'vigente' });
    PolizaDni.countDocuments.mockResolvedValue(1);
    await expect(dni.actualizar('P1', {})).rejects.toThrow(/reversiones vigentes/);
  });
});
