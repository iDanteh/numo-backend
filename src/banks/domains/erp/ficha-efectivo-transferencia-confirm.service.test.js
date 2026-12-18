'use strict';

// ficha-efectivo-transferencia-confirm.service.test.js — reemplazo de
// caja-transferencia-confirm.service.test.js: confirmarMatch() re-valida elegibilidad
// server-side, reusa setErpIds() con un erpId sintético FICHA-<fichaEfectivoId>
// y origen:'ficha-efectivo-transferencia', y deja rastro en el match.
//
// AJUSTE 2026-12-17 (pedido explícito del usuario, caso real: una ficha depositada en 2
// exhibiciones): acepta 1 a MAX_COMBINACION movementIds, mismo patrón que
// caja-transferencia-confirm.service.test.js (1 o 2). ficha-efectivo-transferencia-match.service
// NO se mockea — esCategoriaDepositoEfectivo/MAX_COMBINACION son puros/sin I/O, mismo criterio
// que el test original con caja-transferencia-match.service.
jest.mock('../banks/BankMovement.model');
jest.mock('./FichaEfectivoMatch.model');
jest.mock('../../shared/socket', () => ({ emitToBanco: jest.fn(), emitToAll: jest.fn() }));
jest.mock('../banks/bank.service', () => {
  const real = jest.requireActual('../banks/bank.service');
  return { setErpIds: jest.fn(), ERP_TOLERANCE: real.ERP_TOLERANCE };
});

const mockSession = {
  startTransaction:  jest.fn(),
  commitTransaction: jest.fn().mockResolvedValue(undefined),
  abortTransaction:  jest.fn().mockResolvedValue(undefined),
  endSession:        jest.fn().mockResolvedValue(undefined),
  inTransaction:     jest.fn(() => true),
};
jest.mock('mongoose', () => {
  const real = jest.requireActual('mongoose');
  return { ...real, connection: { ...real.connection, startSession: jest.fn() } };
});

const mongoose = require('mongoose');
const BankMovement = require('../banks/BankMovement.model');
const FichaEfectivoMatch = require('./FichaEfectivoMatch.model');
const { emitToBanco, emitToAll } = require('../../shared/socket');
const { setErpIds } = require('../banks/bank.service');
const { MAX_COMBINACION } = require('./ficha-efectivo-transferencia-match.service');
const { confirmarMatch } = require('./ficha-efectivo-transferencia-confirm.service');

const USER = { _id: 'user-1', nombre: 'Ana', role: 'contabilidad' };

function fakeMatch(overrides = {}) {
  return {
    _id: 'm-1', fichaEfectivoId: 'f-1', importe: 1500, estatusMatch: 'pendiente',
    folio: 12001, anio: 2026,
    toObject: function () { return { ...this }; },
    ...overrides,
  };
}

function fakeUpdateOneQuery() {
  return { session: jest.fn().mockResolvedValue({}) };
}

beforeEach(() => {
  jest.clearAllMocks();
  mongoose.connection.startSession.mockResolvedValue(mockSession);
  mockSession.inTransaction.mockReturnValue(true);
});

test('match inexistente: NotFoundError', async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(null);
  await expect(confirmarMatch('m-1', ['mov-1'], USER)).rejects.toThrow('Match de Ficha de efectivo');
});

test('match ya no está pendiente: ConflictError', async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(fakeMatch({ estatusMatch: 'matcheada' }));
  await expect(confirmarMatch('m-1', ['mov-1'], USER)).rejects.toThrow(/ya no está pendiente/);
});

test(`movementIds vacío o con más de ${MAX_COMBINACION}: BadRequestError`, async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  await expect(confirmarMatch('m-1', [], USER)).rejects.toThrow(`Se requiere de 1 a ${MAX_COMBINACION} movementIds`);
  await expect(confirmarMatch('m-1', ['a', 'b', 'c', 'd'], USER)).rejects.toThrow(`Se requiere de 1 a ${MAX_COMBINACION} movementIds`);
});

test('algún movementId no existe: NotFoundError', async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  BankMovement.find = jest.fn().mockResolvedValue([{ _id: 'mov-1', categoria: 'Depósito en efectivo', erpLinks: [], deposito: 1500 }]);
  await expect(confirmarMatch('m-1', ['mov-1', 'mov-2'], USER)).rejects.toThrow('Uno o más movimientos bancarios');
});

test('acepta la categoría sin importar mayúsculas/acentos (mismo criterio que buscarCandidatos)', async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  FichaEfectivoMatch.updateOne = jest.fn().mockResolvedValue({});
  BankMovement.find = jest.fn().mockResolvedValue([
    { _id: 'mov-1', categoria: 'DEPOSITO EN EFECTIVO', erpLinks: [], deposito: 1500 },
  ]);
  BankMovement.updateOne = jest.fn().mockReturnValue(fakeUpdateOneQuery());
  setErpIds.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA' });

  await expect(confirmarMatch('m-1', ['mov-1'], USER)).resolves.toBeDefined();
  expect(setErpIds).toHaveBeenCalledTimes(1);
});

test('movimiento con categoria distinta a Depósito en efectivo: ConflictError', async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  BankMovement.find = jest.fn().mockResolvedValue([{ _id: 'mov-1', categoria: 'Otro', erpLinks: [], deposito: 1500 }]);
  await expect(confirmarMatch('m-1', ['mov-1'], USER)).rejects.toThrow(/no es Depósito en efectivo/);
});

test('movimiento que YA tiene erpLinks (otro usuario lo tomó primero): ConflictError', async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  BankMovement.find = jest.fn().mockResolvedValue([
    { _id: 'mov-1', categoria: 'Depósito en efectivo', erpLinks: [{ erpId: 'CXC-1' }], deposito: 1500 },
  ]);
  await expect(confirmarMatch('m-1', ['mov-1'], USER)).rejects.toThrow(/ya tiene un ID ERP vinculado/);
});

test('suma de montos no coincide con el importe de la ficha: ConflictError', async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(fakeMatch({ importe: 1500 }));
  BankMovement.find = jest.fn().mockResolvedValue([
    { _id: 'mov-1', categoria: 'Depósito en efectivo', erpLinks: [], deposito: 999 },
  ]);
  await expect(confirmarMatch('m-1', ['mov-1'], USER)).rejects.toThrow(/no coincide con el importe/);
});

test('match 1:1 válido: llama setErpIds con erpId sintético FICHA-<fichaEfectivoId> y origen correcto', async () => {
  const match = fakeMatch();
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(match);
  FichaEfectivoMatch.updateOne = jest.fn().mockResolvedValue({});
  BankMovement.find = jest.fn().mockResolvedValue([
    { _id: 'mov-1', categoria: 'Depósito en efectivo', erpLinks: [], deposito: 1500, banco: 'bbva' },
  ]);
  const updateOneQuery = fakeUpdateOneQuery();
  BankMovement.updateOne = jest.fn().mockReturnValue(updateOneQuery);
  const updatedMov = { _id: 'mov-1', banco: 'bbva', erpLinks: [{ erpId: 'FICHA-f-1' }] };
  setErpIds.mockResolvedValue(updatedMov);

  const res = await confirmarMatch('m-1', ['mov-1'], USER);

  expect(setErpIds).toHaveBeenCalledTimes(1);
  const [movId, links, user, opts] = setErpIds.mock.calls[0];
  expect(movId).toBe('mov-1');
  expect(links).toEqual([{
    erpId: 'FICHA-f-1', origen: 'ficha-efectivo-transferencia',
    saldoPagadoTotal: 1500, saldoPagado: 1500, total: 1500,
  }]);
  expect(user).toBe(USER);
  expect(opts.session).toBe(mockSession);

  // Autocompleta ficha/fichaBy/fichaNombre/fichaAt con el folio REAL de la ficha — ya no
  // hace falta que el usuario lo escriba a mano en el modal (ver comentario del archivo).
  expect(BankMovement.updateOne).toHaveBeenCalledWith(
    { _id: 'mov-1' },
    { $set: expect.objectContaining({ ficha: '12001/2026', fichaBy: 'user-1', fichaNombre: 'Ana' }) },
  );
  expect(updateOneQuery.session).toHaveBeenCalledWith(mockSession);

  expect(FichaEfectivoMatch.updateOne).toHaveBeenCalledWith(
    { _id: 'm-1' },
    { $set: expect.objectContaining({
      estatusMatch: 'matcheada',
      confirmadoPor: { userId: 'user-1', nombre: 'Ana' },
      movementIdsConfirmados: ['mov-1'],
    }) },
    { session: mockSession },
  );
  expect(mockSession.commitTransaction).toHaveBeenCalled();
  expect(emitToBanco).toHaveBeenCalledWith('bbva', 'bank:movement:updated', expect.objectContaining({ _id: 'mov-1', ficha: '12001/2026' }));
  expect(emitToAll).toHaveBeenCalledWith('bank:ficha-pendiente:changed', { movementId: 'mov-1' });
  expect(res.match.estatusMatch).toBe('matcheada');
  expect(res.movimientos).toEqual([{ ...updatedMov, ficha: '12001/2026', fichaBy: 'user-1', fichaNombre: 'Ana', fichaAt: expect.any(Date) }]);
});

test('match con split real (2 depósitos): llama setErpIds una vez por movimiento, cada uno con SU propio deposito', async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(fakeMatch({ importe: 395475 }));
  FichaEfectivoMatch.updateOne = jest.fn().mockResolvedValue({});
  BankMovement.find = jest.fn().mockResolvedValue([
    { _id: 'mov-a', categoria: 'Depósito en efectivo', erpLinks: [], deposito: 350475 },
    { _id: 'mov-b', categoria: 'Depósito en efectivo', erpLinks: [], deposito: 45000 },
  ]);
  BankMovement.updateOne = jest.fn().mockReturnValue(fakeUpdateOneQuery());
  setErpIds
    .mockResolvedValueOnce({ _id: 'mov-a', banco: 'BBVA' })
    .mockResolvedValueOnce({ _id: 'mov-b', banco: 'Banamex' });

  const res = await confirmarMatch('m-1', ['mov-a', 'mov-b'], USER);

  expect(setErpIds).toHaveBeenCalledTimes(2);
  expect(setErpIds.mock.calls[0][1][0]).toMatchObject({ saldoPagadoTotal: 350475, total: 350475 });
  expect(setErpIds.mock.calls[1][1][0]).toMatchObject({ saldoPagadoTotal: 45000, total: 45000 });
  // Split: un evento cross-banco POR CADA movimiento actualizado, no uno solo.
  expect(emitToAll).toHaveBeenCalledTimes(2);
  expect(emitToAll).toHaveBeenCalledWith('bank:ficha-pendiente:changed', { movementId: 'mov-a' });
  expect(emitToAll).toHaveBeenCalledWith('bank:ficha-pendiente:changed', { movementId: 'mov-b' });
  // Ambos movimientos del split quedan con LA MISMA ficha (son la misma FichaEfectivo).
  expect(BankMovement.updateOne).toHaveBeenCalledTimes(2);
  expect(res.movimientos).toEqual([
    { _id: 'mov-a', banco: 'BBVA', ficha: '12001/2026', fichaBy: 'user-1', fichaNombre: 'Ana', fichaAt: expect.any(Date) },
    { _id: 'mov-b', banco: 'Banamex', ficha: '12001/2026', fichaBy: 'user-1', fichaNombre: 'Ana', fichaAt: expect.any(Date) },
  ]);
});

test('Mongo standalone (sin transacciones): cae al fallback sin session', async () => {
  FichaEfectivoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  FichaEfectivoMatch.updateOne = jest.fn().mockResolvedValue({});
  BankMovement.find = jest.fn().mockResolvedValue([
    { _id: 'mov-1', categoria: 'Depósito en efectivo', erpLinks: [], deposito: 1500 },
  ]);
  BankMovement.updateOne = jest.fn().mockReturnValue({ session: jest.fn() });
  mongoose.connection.startSession.mockRejectedValue(Object.assign(new Error('Transaction numbers are only allowed on a replica set'), { code: 20 }));
  setErpIds.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA', status: 'identificado' });

  const res = await confirmarMatch('m-1', ['mov-1'], USER);

  expect(setErpIds).toHaveBeenCalledWith('mov-1', expect.any(Array), USER, expect.objectContaining({ session: null }));
  expect(res.match.estatusMatch).toBe('matcheada');
});
