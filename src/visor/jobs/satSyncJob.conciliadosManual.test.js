'use strict';

// 2026-12-09: la descarga manual de Emitidos 9–15 oct regresó a "En SAT, sin
// contraparte en ERP" dos CFDIs conciliados a mano el 6-nov (34E2C399 grupo
// evans, 98A02407 grupo BIMBO): guardarResultados los volvía a marcar
// not_in_erp y reabría su discrepancia MISSING_IN_ERP.

jest.mock('node-cron', () => ({ schedule: jest.fn(() => ({ stop: jest.fn() })) }));
jest.mock('../models/AppConfig', () => ({ find: () => ({ lean: async () => [] }) }));
jest.mock('../controllers/schedule.controller', () => ({ restaurarProgramados: jest.fn() }));

const mockChain = (valor) => {
  const p = Promise.resolve(valor);
  const c = { select: () => c, lean: () => p, sort: () => c, limit: () => c, then: p.then.bind(p) };
  return c;
};
let mockConciliados = [];
jest.mock('../models/CFDI', () => ({
  find: jest.fn((q) => mockChain(q?.lastComparisonStatus === 'conciliado'
    ? mockConciliados.filter(u => q.uuid.$in.includes(u)).map(uuid => ({ uuid })) : [])),
  bulkWrite: jest.fn(async () => ({})),
  updateMany: jest.fn(async () => ({})),
}));
const mockModeloGenerico = () => ({
  bulkWrite: jest.fn(async () => ({})), updateMany: jest.fn(async () => ({})), deleteMany: jest.fn(async () => ({})),
  find: jest.fn(() => mockChain([])), findOne: jest.fn(() => mockChain(null)), insertMany: jest.fn(async () => []),
});
jest.mock('../models/Comparison', () => mockModeloGenerico());
jest.mock('../models/Discrepancy', () => mockModeloGenerico());

const CFDI = require('../models/CFDI');
const Comparison = require('../models/Comparison');
const Discrepancy = require('../models/Discrepancy');
const { guardarResultados } = require('./satSyncJob');

const CONC = '34E2C399-33E7-47A5-8EAF-9572E29D50A8';
const NUEVO = 'AAAAAAAA-0000-4000-8000-000000000001';
const cfdi = (uuid) => ({ uuid, rfcEmisor: 'CCO011113663', rfcReceptor: 'GEV121123BI0', tipoDeComprobante: 'I' });
const base = { rfc: 'CCO011113663', coinciden: [], soloEnERP: [], conDiferencia: [], ejercicio: 2026, periodo: 10 };
const uuidsEscritos = (mock) => mock.bulkWrite.mock.calls.flatMap(([ops]) => ops.map(op => op.updateOne.filter.uuid));

beforeEach(() => { jest.clearAllMocks(); mockConciliados = []; });

test('un CFDI conciliado a mano no se vuelve a marcar not_in_erp ni reabre su discrepancia', async () => {
  mockConciliados = [CONC];
  await guardarResultados({ ...base, tipoComprobante: 'Emitidos', soloEnSAT: [cfdi(CONC), cfdi(NUEVO)] });

  expect(uuidsEscritos(Discrepancy)).toEqual([NUEVO]);
  expect(uuidsEscritos(Comparison)).toEqual([NUEVO]);
  expect(uuidsEscritos(CFDI)).toEqual([NUEVO]);
});

test('sin conciliados: todos los "solo en SAT" se marcan como antes', async () => {
  await guardarResultados({ ...base, tipoComprobante: 'Emitidos', soloEnSAT: [cfdi(CONC), cfdi(NUEVO)] });

  expect(uuidsEscritos(Discrepancy)).toEqual([CONC, NUEVO]);
  const set = CFDI.bulkWrite.mock.calls[0][0][0].updateOne.update.$set;
  expect(set.lastComparisonStatus).toBe('not_in_erp');
});

test('todos conciliados: no escribe nada de "solo en SAT"', async () => {
  mockConciliados = [CONC];
  await guardarResultados({ ...base, tipoComprobante: 'Emitidos', soloEnSAT: [cfdi(CONC)] });

  expect(Discrepancy.bulkWrite).not.toHaveBeenCalled();
  expect(CFDI.bulkWrite).not.toHaveBeenCalled();
});

test('Recibidos no consulta conciliados (nunca crea discrepancias)', async () => {
  await guardarResultados({ ...base, tipoComprobante: 'Recibidos', soloEnSAT: [cfdi(CONC)] });

  expect(CFDI.find).not.toHaveBeenCalled();
  expect(Discrepancy.bulkWrite).not.toHaveBeenCalled();
});
