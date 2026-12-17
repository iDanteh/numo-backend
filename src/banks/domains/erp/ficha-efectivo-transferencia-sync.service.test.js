'use strict';

// ficha-efectivo-transferencia-sync.service.test.js — reemplazo de
// caja-transferencia-sync.service.test.js (solo la parte de upsert idempotente: acá NO hay
// nada externo que traer, FichaEfectivo ya vive local). sincronizarPendientes() crea un
// FichaEfectivoMatch 'pendiente' por cada ficha vigente (con al menos 1 banco) que todavía no
// tenga uno, comparando contra totales.totalEntregar — NUNCA bancos[].importe (ese campo nunca
// se llena por el sistema, es una columna en blanco en el papel impreso, ver el comentario largo
// en FichaEfectivoMatch.model.js) — y NUNCA pisa uno ya confirmado/descartado ($setOnInsert).
jest.mock('../reportes-por-facturar/FichaEfectivo.model');
jest.mock('./FichaEfectivoMatch.model');

const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const FichaEfectivoMatch = require('./FichaEfectivoMatch.model');
const { sincronizarPendientes } = require('./ficha-efectivo-transferencia-sync.service');

function fakeFind(result) {
  return { select: jest.fn().mockReturnValue({ lean: jest.fn().mockResolvedValue(result) }) };
}

beforeEach(() => {
  jest.clearAllMocks();
});

test('sin fichas vigentes con bancos: no crea nada', async () => {
  FichaEfectivo.find = jest.fn(() => fakeFind([]));
  FichaEfectivoMatch.findOneAndUpdate = jest.fn();

  const resultado = await sincronizarPendientes();

  expect(resultado).toEqual({ nuevos: 0 });
  expect(FichaEfectivoMatch.findOneAndUpdate).not.toHaveBeenCalled();
});

test('solo busca fichas vigente con al menos 1 banco', async () => {
  FichaEfectivo.find = jest.fn(() => fakeFind([]));
  await sincronizarPendientes();

  expect(FichaEfectivo.find).toHaveBeenCalledWith({ estado: 'vigente', 'bancos.0': { $exists: true } });
});

test('ficha con 2 bancos: 1 solo upsert por FICHA (no por banco), importe = totales.totalEntregar', async () => {
  FichaEfectivo.find = jest.fn(() => fakeFind([{
    _id: 'f-1', folio: 11001, anio: 2026, sucursal: 'CEDIS', centroCostoId: 1, fechaFin: '2026-12-10',
    bancos: [
      // importe:null en ambos (como ocurre siempre en la realidad) — no debe importar para nada.
      { banco: 'BBVA', numeroCuenta: '123', importe: null },
      { banco: 'Banamex', numeroCuenta: '456', importe: null },
    ],
    totales: { totalEntregar: 5000 },
  }]));
  FichaEfectivoMatch.findOneAndUpdate = jest.fn()
    .mockResolvedValueOnce({ lastErrorObject: { upserted: 'new-1' } });

  const resultado = await sincronizarPendientes();

  expect(FichaEfectivoMatch.findOneAndUpdate).toHaveBeenCalledTimes(1);
  expect(FichaEfectivoMatch.findOneAndUpdate).toHaveBeenCalledWith(
    { fichaEfectivoId: 'f-1' },
    { $setOnInsert: expect.objectContaining({
      fichaEfectivoId: 'f-1', folio: 11001, anio: 2026, sucursal: 'CEDIS', centroCostoId: 1,
      bancos: [{ banco: 'BBVA', numeroCuenta: '123' }, { banco: 'Banamex', numeroCuenta: '456' }],
      importe: 5000, fechaFin: '2026-12-10', estatusMatch: 'pendiente',
    }) },
    { upsert: true, new: false, rawResult: true },
  );
  expect(resultado).toEqual({ nuevos: 1 });
});

test('sin totales.totalEntregar: importe queda en 0 (no revienta)', async () => {
  FichaEfectivo.find = jest.fn(() => fakeFind([{
    _id: 'f-1', folio: 11001, anio: 2026, fechaFin: '2026-12-10',
    bancos: [{ banco: 'BBVA', numeroCuenta: '123', importe: null }],
    totales: null,
  }]));
  FichaEfectivoMatch.findOneAndUpdate = jest.fn().mockResolvedValue({ lastErrorObject: { upserted: 'new-1' } });

  await sincronizarPendientes();

  expect(FichaEfectivoMatch.findOneAndUpdate).toHaveBeenCalledWith(
    { fichaEfectivoId: 'f-1' },
    { $setOnInsert: expect.objectContaining({ importe: 0 }) },
    { upsert: true, new: false, rawResult: true },
  );
});

test('match ya existente (sin upsert nuevo): NO se cuenta como nuevo y no pisa lo existente', async () => {
  FichaEfectivo.find = jest.fn(() => fakeFind([{
    _id: 'f-1', folio: 11001, anio: 2026, fechaFin: '2026-12-10',
    bancos: [{ banco: 'BBVA', numeroCuenta: '123', importe: null }],
    totales: { totalEntregar: 1000 },
  }]));
  // Ya existía (confirmado/descartado) — findOneAndUpdate con $setOnInsert no inserta nada
  // nuevo, rawResult.lastErrorObject.upserted viene undefined.
  FichaEfectivoMatch.findOneAndUpdate = jest.fn().mockResolvedValue({ lastErrorObject: {} });

  const resultado = await sincronizarPendientes();

  expect(resultado).toEqual({ nuevos: 0 });
});
