'use strict';

// bank.service.vincularCxc.test.js — vincularCxcPorSerieFolio(): alta quirúrgica de UNA
// sola CxC (pedido explícito del usuario, 2026-12-22, "vincular/desvincular desde
// Conciliación Manual" sin reusar erp-modal.component.ts ni el PUT setErpIds, que
// reemplaza erpLinks completo confiando en el arreglo del cliente). A diferencia de
// setErpIds, esta función NUNCA debe tocar los erpLinks ya existentes -- ese es
// precisamente el bug que evita (la proyección de solo lectura de Conciliación Manual no
// trae saldoActual/total/etc. de las CxC ya vinculadas).
jest.mock('./BankMovement.model');
jest.mock('../../shared/socket');

const BankMovement = require('./BankMovement.model');
const { emitToBanco } = require('../../shared/socket');
const bankService = require('./bank.service');

function fakeMov(overrides = {}) {
  return {
    _id: 'mov-1', banco: 'BBVA', erpIds: [], erpLinks: [], identificadoPor: [], historialVinculacion: [],
    status: 'no_identificado',
    save: jest.fn().mockResolvedValue(undefined),
    ...overrides,
  };
}

const ERP_CXC = {
  erpId: 'CXC-nueva', serie: 'E0', folioExterno: '999', folioFiscal: 'uuid-nueva',
  total: 1000, saldoActual: 1000, tipoPago: 'CREDITO', origen: 'kore',
};

beforeEach(() => jest.clearAllMocks());

describe('vincularCxcPorSerieFolio', () => {
  test('agrega UN link nuevo sin tocar los erpLinks ya existentes (ni sus campos no enviados por la UI)', async () => {
    const linkExistente = {
      erpId: 'CXC-vieja', serie: 'B0', folioExterno: '1', folioFiscal: 'uuid-vieja',
      total: 500, saldoActual: 300, saldoPagado: 200, saldoPagadoTotal: 200, tipoPago: 'CONTADO',
      desglosePorFormaPago: [{ formaPagoId: '1', formaPagoDescripcion: 'Efectivo', monto: 200, fecha: new Date() }],
    };
    const mov = fakeMov({ erpIds: ['CXC-vieja'], erpLinks: [linkExistente] });
    BankMovement.findById.mockResolvedValue(mov);

    const updated = await bankService.vincularCxcPorSerieFolio('mov-1', ERP_CXC, { _id: 'user-1', nombre: 'Ana' });

    expect(updated.erpLinks).toHaveLength(2);
    // El link viejo sigue EXACTAMENTE igual -- ni un campo perdido.
    expect(updated.erpLinks[0]).toEqual(linkExistente);
    expect(updated.erpIds).toEqual(['CXC-vieja', 'CXC-nueva']);
    const nuevo = updated.erpLinks[1];
    expect(nuevo.erpId).toBe('CXC-nueva');
    expect(nuevo.serie).toBe('E0');
    expect(nuevo.folioExterno).toBe('999');
    expect(nuevo.saldoActual).toBe(1000);
    // Campos de cobro parcial, a propósito vacíos: este modal nunca hace cobro.
    expect(nuevo.saldoPagado).toBeNull();
    expect(nuevo.desglosePorFormaPago).toEqual([]);
    expect(nuevo.aporteFuente).toBeNull();
  });

  test('erpId ya vinculado: rechaza con ConflictError, sin guardar nada', async () => {
    const mov = fakeMov({ erpIds: ['CXC-nueva'], erpLinks: [{ erpId: 'CXC-nueva', serie: 'E0', folioExterno: '999' }] });
    BankMovement.findById.mockResolvedValue(mov);

    await expect(bankService.vincularCxcPorSerieFolio('mov-1', ERP_CXC, { _id: 'user-1' }))
      .rejects.toThrow('ya está vinculada');
    expect(mov.save).not.toHaveBeenCalled();
  });

  test('erpId vacío/ausente: rechaza con BadRequestError', async () => {
    await expect(bankService.vincularCxcPorSerieFolio('mov-1', { serie: 'E0', folioExterno: '1' }, { _id: 'user-1' }))
      .rejects.toThrow('erpId inválido');
    expect(BankMovement.findById).not.toHaveBeenCalled();
  });

  test('movimiento inexistente: rechaza con NotFoundError', async () => {
    BankMovement.findById.mockResolvedValue(null);
    await expect(bankService.vincularCxcPorSerieFolio('mov-x', ERP_CXC, { _id: 'user-1' }))
      .rejects.toThrow('Movimiento');
  });

  test('registra historialVinculacion e identificadoPor, y emite bank:movement:updated', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockResolvedValue(mov);

    const updated = await bankService.vincularCxcPorSerieFolio('mov-1', ERP_CXC, { _id: 'user-1', nombre: 'Ana' });

    expect(updated.historialVinculacion).toHaveLength(1);
    expect(updated.historialVinculacion[0]).toMatchObject({ accion: 'vinculado', erpId: 'CXC-nueva', userNombre: 'Ana' });
    expect(updated.identificadoPor).toEqual([
      expect.objectContaining({ erpId: 'CXC-nueva', nombre: 'Ana' }),
    ]);
    expect(updated.status).toBe('identificado');
    expect(emitToBanco).toHaveBeenCalledWith('BBVA', 'bank:movement:updated', updated);
  });
});
