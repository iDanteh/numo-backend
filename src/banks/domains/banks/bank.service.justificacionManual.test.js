'use strict';

// bank.service.justificacionManual.test.js — setJustificacionManual()/deleteJustificacionManual()
// (BankMovement.model.js `justificacionManual`, pedido explícito del usuario 2026-12-22).
//
// Nota de auditoría para un RETIRO ya 'conciliado' en Fase A (conciliacion-matching.pure.js,
// `cand.retiro > 0` nunca mira erpLinks/ficha) pero sin ninguna CxC/ficha que lo respalde en
// el ERP. Puramente aditiva: no toca status/saldoErp, no cambia ninguna clasificación.
//
// Mismo patrón que bank.service.ficha.test.js: solo se mockean las dependencias con I/O.
jest.mock('./BankMovement.model');
jest.mock('../../shared/socket');

const BankMovement = require('./BankMovement.model');
const { emitToBanco } = require('../../shared/socket');
const bankService = require('./bank.service');

function fakeMov(overrides = {}) {
  return {
    _id: 'mov-1', banco: 'BBVA', retiro: 500, deposito: null,
    erpLinks: [], ficha: null, fichaEfectivoLinks: [],
    justificacionManual: null, justificacionManualBy: null,
    justificacionManualNombre: null, justificacionManualAt: null,
    save: jest.fn(function () { return Promise.resolve(this); }),
    ...overrides,
  };
}

const USER = { _id: 'user-1', nombre: 'Ana', role: 'contabilidad' };

beforeEach(() => {
  jest.clearAllMocks();
});

describe('setJustificacionManual', () => {
  test('retiro sin ningún vínculo: setea la nota, el autor y la fecha, emite bank:movement:updated', async () => {
    const mov = fakeMov();
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    const result = await bankService.setJustificacionManual('mov-1', '  Corresponde a pago de nómina, verificado contra recibo físico  ', USER);

    expect(mov.justificacionManual).toBe('Corresponde a pago de nómina, verificado contra recibo físico');
    expect(mov.justificacionManualBy).toBe('user-1');
    expect(mov.justificacionManualNombre).toBe('Ana');
    expect(mov.justificacionManualAt).toBeInstanceOf(Date);
    expect(mov.save).toHaveBeenCalledTimes(1);
    expect(result.justificacionManual).toBe('Corresponde a pago de nómina, verificado contra recibo físico');
    expect(emitToBanco).toHaveBeenCalledWith('BBVA', 'bank:movement:updated', expect.objectContaining({
      _id: 'mov-1', justificacionManual: 'Corresponde a pago de nómina, verificado contra recibo físico',
    }));
  });

  test('movimiento que NO es retiro (depósito): BadRequestError, no guarda nada', async () => {
    const mov = fakeMov({ retiro: null, deposito: 500 });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await expect(bankService.setJustificacionManual('mov-1', 'nota', USER)).rejects.toThrow(/solo aplica a retiros/);
    expect(mov.save).not.toHaveBeenCalled();
    expect(emitToBanco).not.toHaveBeenCalled();
  });

  test('retiro con erpLinks ya vinculados: BadRequestError, ya existe el flujo normal para eso', async () => {
    const mov = fakeMov({ erpLinks: [{ erpId: 'CXC-1' }] });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await expect(bankService.setJustificacionManual('mov-1', 'nota', USER)).rejects.toThrow(/ya tiene una CxC o ficha/);
    expect(mov.save).not.toHaveBeenCalled();
  });

  test('retiro con ficha legacy ya registrada: BadRequestError', async () => {
    const mov = fakeMov({ ficha: '00123' });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await expect(bankService.setJustificacionManual('mov-1', 'nota', USER)).rejects.toThrow(/ya tiene una CxC o ficha/);
  });

  test('retiro con fichaEfectivoLinks ya vinculada: BadRequestError', async () => {
    const mov = fakeMov({ fichaEfectivoLinks: [{ fichaEfectivoId: 'fe-1' }] });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await expect(bankService.setJustificacionManual('mov-1', 'nota', USER)).rejects.toThrow(/ya tiene una CxC o ficha/);
  });

  test('nota vacía o solo espacios: BadRequestError, no guarda nada', async () => {
    const mov = fakeMov();
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await expect(bankService.setJustificacionManual('mov-1', '   ', USER)).rejects.toThrow(/no puede estar vacía/);
    expect(mov.save).not.toHaveBeenCalled();
  });

  test('movimiento inexistente: NotFoundError', async () => {
    BankMovement.findById = jest.fn().mockResolvedValue(null);

    await expect(bankService.setJustificacionManual('mov-x', 'nota', USER)).rejects.toThrow('Movimiento');
    expect(emitToBanco).not.toHaveBeenCalled();
  });
});

describe('deleteJustificacionManual', () => {
  test('el propio autor la borra: limpia los 4 campos, emite bank:movement:updated', async () => {
    const mov = fakeMov({
      justificacionManual: 'nota existente', justificacionManualBy: 'user-1', justificacionManualNombre: 'Ana',
      justificacionManualAt: new Date('2026-12-22'),
    });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    const result = await bankService.deleteJustificacionManual('mov-1', USER);

    expect(mov.justificacionManual).toBeNull();
    expect(mov.justificacionManualBy).toBeNull();
    expect(mov.justificacionManualNombre).toBeNull();
    expect(mov.justificacionManualAt).toBeNull();
    expect(result).toEqual({
      _id: 'mov-1', justificacionManual: null, justificacionManualBy: null,
      justificacionManualNombre: null, justificacionManualAt: null,
    });
    expect(emitToBanco).toHaveBeenCalledWith('BBVA', 'bank:movement:updated', {
      _id: 'mov-1', justificacionManual: null, justificacionManualBy: null,
      justificacionManualNombre: null, justificacionManualAt: null,
    });
  });

  test('un admin que NO es el autor también puede borrarla', async () => {
    const mov = fakeMov({ justificacionManual: 'nota existente', justificacionManualBy: 'otro-user' });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await bankService.deleteJustificacionManual('mov-1', { _id: 'admin-1', role: 'admin' });

    expect(mov.justificacionManual).toBeNull();
  });

  test('usuario que NO es el autor ni admin: ForbiddenError, no borra nada', async () => {
    const mov = fakeMov({ justificacionManual: 'nota existente', justificacionManualBy: 'otro-user' });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await expect(bankService.deleteJustificacionManual('mov-1', USER)).rejects.toThrow(/Solo el usuario/);
    expect(mov.justificacionManual).toBe('nota existente');
    expect(emitToBanco).not.toHaveBeenCalled();
  });

  test('movimiento sin justificación registrada: BadRequestError', async () => {
    const mov = fakeMov({ justificacionManual: null });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await expect(bankService.deleteJustificacionManual('mov-1', USER)).rejects.toThrow(/no tiene justificación manual/);
  });

  test('movimiento inexistente: NotFoundError', async () => {
    BankMovement.findById = jest.fn().mockResolvedValue(null);

    await expect(bankService.deleteJustificacionManual('mov-x', USER)).rejects.toThrow('Movimiento');
  });
});
