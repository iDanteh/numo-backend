'use strict';

// ficha-efectivo-transferencia-sync.service.test.js — reemplazo de
// caja-transferencia-sync.service.test.js (solo la parte de upsert idempotente: acá NO hay
// nada externo que traer, FichaEfectivo ya vive local). sincronizarPendientes() crea un
// FichaEfectivoBancoMatch 'pendiente' por cada (ficha vigente, banco) que todavía no tenga
// uno, y NUNCA pisa uno ya confirmado/descartado ($setOnInsert).
jest.mock('../reportes-por-facturar/FichaEfectivo.model');
jest.mock('./FichaEfectivoBancoMatch.model');

const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const FichaEfectivoBancoMatch = require('./FichaEfectivoBancoMatch.model');
const { sincronizarPendientes } = require('./ficha-efectivo-transferencia-sync.service');

function fakeFind(result) {
  return { select: jest.fn().mockReturnValue({ lean: jest.fn().mockResolvedValue(result) }) };
}

beforeEach(() => {
  jest.clearAllMocks();
});

test('sin fichas vigentes con bancos: no crea nada', async () => {
  FichaEfectivo.find = jest.fn(() => fakeFind([]));
  FichaEfectivoBancoMatch.findOneAndUpdate = jest.fn();

  const resultado = await sincronizarPendientes();

  expect(resultado).toEqual({ nuevos: 0 });
  expect(FichaEfectivoBancoMatch.findOneAndUpdate).not.toHaveBeenCalled();
});

test('solo busca fichas vigente con al menos 1 banco', async () => {
  FichaEfectivo.find = jest.fn(() => fakeFind([]));
  await sincronizarPendientes();

  expect(FichaEfectivo.find).toHaveBeenCalledWith({ estado: 'vigente', 'bancos.0': { $exists: true } });
});

test('ficha con 2 bancos: upsert por cada (fichaEfectivoId, bancoIndex), $setOnInsert con el snapshot', async () => {
  FichaEfectivo.find = jest.fn(() => fakeFind([{
    _id: 'f-1', folio: 11001, anio: 2026, sucursal: 'CEDIS', centroCostoId: 1, fechaFin: '2026-12-10',
    bancos: [
      { banco: 'BBVA', numeroCuenta: '123', importe: 1000 },
      { banco: 'Banamex', numeroCuenta: '456', importe: 2000 },
    ],
  }]));
  FichaEfectivoBancoMatch.findOneAndUpdate = jest.fn()
    .mockResolvedValueOnce({ lastErrorObject: { upserted: 'new-1' } })
    .mockResolvedValueOnce({ lastErrorObject: { upserted: 'new-2' } });

  const resultado = await sincronizarPendientes();

  expect(FichaEfectivoBancoMatch.findOneAndUpdate).toHaveBeenCalledTimes(2);
  expect(FichaEfectivoBancoMatch.findOneAndUpdate).toHaveBeenNthCalledWith(
    1,
    { fichaEfectivoId: 'f-1', bancoIndex: 0 },
    { $setOnInsert: expect.objectContaining({
      fichaEfectivoId: 'f-1', bancoIndex: 0, folio: 11001, anio: 2026, sucursal: 'CEDIS', centroCostoId: 1,
      banco: 'BBVA', numeroCuenta: '123', importe: 1000, fechaFin: '2026-12-10', estatusMatch: 'pendiente',
    }) },
    { upsert: true, new: false, rawResult: true },
  );
  expect(FichaEfectivoBancoMatch.findOneAndUpdate).toHaveBeenNthCalledWith(
    2,
    { fichaEfectivoId: 'f-1', bancoIndex: 1 },
    { $setOnInsert: expect.objectContaining({ bancoIndex: 1, banco: 'Banamex', importe: 2000 }) },
    { upsert: true, new: false, rawResult: true },
  );
  expect(resultado).toEqual({ nuevos: 2 });
});

test('match ya existente (sin upsert nuevo): NO se cuenta como nuevo y no pisa lo existente', async () => {
  FichaEfectivo.find = jest.fn(() => fakeFind([{
    _id: 'f-1', folio: 11001, anio: 2026, fechaFin: '2026-12-10',
    bancos: [{ banco: 'BBVA', numeroCuenta: '123', importe: 1000 }],
  }]));
  // Ya existía (confirmado/descartado) — findOneAndUpdate con $setOnInsert no inserta nada
  // nuevo, rawResult.lastErrorObject.upserted viene undefined.
  FichaEfectivoBancoMatch.findOneAndUpdate = jest.fn().mockResolvedValue({ lastErrorObject: {} });

  const resultado = await sincronizarPendientes();

  expect(resultado).toEqual({ nuevos: 0 });
});
