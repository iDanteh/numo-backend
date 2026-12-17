'use strict';

// ficha-efectivo-transferencia-confirm.service.test.js — reemplazo de
// caja-transferencia-confirm.service.test.js: confirmarMatch() re-valida elegibilidad
// server-side, reusa setErpIds() con un erpId sintético FICHA-<fichaEfectivoId>-<bancoIndex>
// y origen:'ficha-efectivo-transferencia', y deja rastro en el match.
jest.mock('../banks/BankMovement.model');
jest.mock('./FichaEfectivoBancoMatch.model');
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
const FichaEfectivoBancoMatch = require('./FichaEfectivoBancoMatch.model');
const { emitToBanco, emitToAll } = require('../../shared/socket');
const { setErpIds } = require('../banks/bank.service');
const { confirmarMatch } = require('./ficha-efectivo-transferencia-confirm.service');

const USER = { _id: 'user-1', nombre: 'Ana', role: 'contabilidad' };

function fakeMatch(overrides = {}) {
  return {
    _id: 'm-1', fichaEfectivoId: 'f-1', bancoIndex: 0, importe: 1500, estatusMatch: 'pendiente',
    toObject: function () { return { ...this }; },
    ...overrides,
  };
}

function fakeMovimiento(overrides = {}) {
  return { _id: 'mov-1', categoria: 'Depósito en efectivo', deposito: 1500, erpLinks: [], banco: 'bbva', ...overrides };
}

beforeEach(() => {
  jest.clearAllMocks();
  mongoose.connection.startSession.mockResolvedValue(mockSession);
  mockSession.inTransaction.mockReturnValue(true);
});

test('match inexistente: NotFoundError', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(null);
  await expect(confirmarMatch('m-1', 'mov-1', USER)).rejects.toThrow('Match de Ficha de efectivo');
});

test('match ya no está pendiente: ConflictError', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(fakeMatch({ estatusMatch: 'matcheada' }));
  await expect(confirmarMatch('m-1', 'mov-1', USER)).rejects.toThrow(/ya no está pendiente/);
});

test('sin movementId: BadRequestError', async () => {
  await expect(confirmarMatch('m-1', null, USER)).rejects.toThrow('Se requiere movementId');
});

test('movimiento no existe: NotFoundError', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  BankMovement.findById = jest.fn().mockResolvedValue(null);
  await expect(confirmarMatch('m-1', 'mov-1', USER)).rejects.toThrow('Movimiento bancario');
});

test('movimiento no es Depósito en efectivo: ConflictError', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  BankMovement.findById = jest.fn().mockResolvedValue(fakeMovimiento({ categoria: 'Otra categoria' }));
  await expect(confirmarMatch('m-1', 'mov-1', USER)).rejects.toThrow(/no es Depósito en efectivo/);
});

test('movimiento ya tiene erpLinks: ConflictError', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  BankMovement.findById = jest.fn().mockResolvedValue(fakeMovimiento({ erpLinks: [{ erpId: 'x' }] }));
  await expect(confirmarMatch('m-1', 'mov-1', USER)).rejects.toThrow(/ya tiene un ID ERP vinculado/);
});

test('el monto no coincide con el importe del banco en la ficha: ConflictError', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(fakeMatch({ importe: 1500 }));
  BankMovement.findById = jest.fn().mockResolvedValue(fakeMovimiento({ deposito: 900 }));
  await expect(confirmarMatch('m-1', 'mov-1', USER)).rejects.toThrow(/no coincide con el importe/);
});

test('confirmación exitosa: setErpIds con erpId sintético FICHA-<fichaEfectivoId>-<bancoIndex> y origen correcto', async () => {
  const match = fakeMatch();
  const movimiento = fakeMovimiento();
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(match);
  FichaEfectivoBancoMatch.updateOne = jest.fn().mockResolvedValue({});
  BankMovement.findById = jest.fn().mockResolvedValue(movimiento);
  setErpIds.mockResolvedValue({ ...movimiento, status: 'identificado' });

  const res = await confirmarMatch('m-1', 'mov-1', USER);

  expect(setErpIds).toHaveBeenCalledWith('mov-1', [expect.objectContaining({
    erpId: 'FICHA-f-1-0',
    origen: 'ficha-efectivo-transferencia',
    saldoPagadoTotal: 1500,
    saldoPagado: 1500,
    total: 1500,
  })], USER, expect.objectContaining({ session: mockSession }));

  expect(FichaEfectivoBancoMatch.updateOne).toHaveBeenCalledWith(
    { _id: 'm-1' },
    { $set: expect.objectContaining({
      estatusMatch: 'matcheada',
      confirmadoPor: { userId: 'user-1', nombre: 'Ana' },
      confirmadoEn: expect.any(Date),
      movementIdConfirmado: 'mov-1',
    }) },
    { session: mockSession },
  );

  expect(res.match.estatusMatch).toBe('matcheada');
  expect(emitToBanco).toHaveBeenCalledWith('bbva', 'bank:movement:updated', expect.any(Object));
  expect(emitToAll).toHaveBeenCalledWith('bank:ficha-pendiente:changed', { movementId: 'mov-1' });
});

test('Mongo standalone (sin transacciones): cae al fallback sin session', async () => {
  const match = fakeMatch();
  const movimiento = fakeMovimiento();
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(match);
  FichaEfectivoBancoMatch.updateOne = jest.fn().mockResolvedValue({});
  BankMovement.findById = jest.fn().mockResolvedValue(movimiento);
  mongoose.connection.startSession.mockRejectedValue(Object.assign(new Error('Transaction numbers are only allowed on a replica set'), { code: 20 }));
  setErpIds.mockResolvedValue({ ...movimiento, status: 'identificado' });

  const res = await confirmarMatch('m-1', 'mov-1', USER);

  expect(setErpIds).toHaveBeenCalledWith('mov-1', expect.any(Array), USER, expect.objectContaining({ session: null }));
  expect(res.match.estatusMatch).toBe('matcheada');
});
