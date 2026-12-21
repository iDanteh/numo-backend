'use strict';

jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));
jest.mock('./PolizaDni.model', () => ({ find: jest.fn(), aggregate: jest.fn(), create: jest.fn(), findById: jest.fn() }));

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
  expect(filtro).toMatchObject({ isActive: true, status: { $in: ['no_identificado', null] }, deposito: { $gt: 0 } });
  expect(filtro.fecha.$gte.toISOString()).toBe('2026-12-01T00:00:00.000Z');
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
  expect(filas[0].slice(2, 8)).toEqual([1, 7, 1, 0, 'DEPOSITOS NO IDENTIFICADOS BBVA DICIEMBRE 2026', 11]);
  expect(filas[1]).toEqual(['M1', '1102011001', '070001', 0, 500, 21, 0, 'DNI 05/12/2026 DEP EFECTIVO', 1, '']);
  expect(filas[2]).toEqual(['M1', '2103030001', '070001', 1, 500, 0, 0, 'DNI 05/12/2026 DEP EFECTIVO', 1, '']);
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
