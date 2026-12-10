'use strict';

// shopify-reporte-revert.service.test.js — design.md "Revert": reverts BOTH
// `confirmado_automatico` and `resuelto_manual` (deviation from Netpay, que solo revierte el
// estado automático) — un payout resuelto a mano también escribió el prefijo `SHOPIFYRPT-`, así
// que también debe poder revertirse desde "IDs ERP" (Bancos).
jest.mock('./ShopifyReporte.model');
jest.mock('../banks/bank.service', () => ({ registerErpUnlinkHook: jest.fn() }));
jest.mock('../../shared/socket', () => ({ emitToAll: jest.fn() }));

const ShopifyReporte = require('./ShopifyReporte.model');
const { registerErpUnlinkHook } = require('../banks/bank.service');
const { emitToAll } = require('../../shared/socket');
const { init, _revertirPorDesvinculacion } = require('./shopify-reporte-revert.service');

function fakeQuery(result) {
  const q = { session: jest.fn(() => q), then: (resolve) => resolve(result) };
  return q;
}

beforeEach(() => {
  jest.clearAllMocks();
});

test('init(): registra _revertirPorDesvinculacion como hook de desvinculación en bank.service.js', () => {
  init();
  expect(registerErpUnlinkHook).toHaveBeenCalledWith(_revertirPorDesvinculacion);
});

describe('_revertirPorDesvinculacion', () => {
  test('erpId que no empieza con SHOPIFYRPT- (ej. real de Kore/otro origen): no dispara ninguna query', async () => {
    ShopifyReporte.findOne = jest.fn();
    await _revertirPorDesvinculacion({ erpId: 'NETPAYRPT-CLAVE-1', movementId: 'mov-1', session: null });
    expect(ShopifyReporte.findOne).not.toHaveBeenCalled();
    expect(emitToAll).not.toHaveBeenCalled();
  });

  test('erpId vacío/null: no dispara ninguna query', async () => {
    ShopifyReporte.findOne = jest.fn();
    await _revertirPorDesvinculacion({ erpId: null, movementId: 'mov-1', session: null });
    expect(ShopifyReporte.findOne).not.toHaveBeenCalled();
  });

  test('erpId SHOPIFYRPT- pero no hay reporte confirmado_automatico/resuelto_manual con ese movementId: no hace nada', async () => {
    ShopifyReporte.findOne = jest.fn().mockReturnValue(fakeQuery(null));

    await _revertirPorDesvinculacion({ erpId: 'SHOPIFYRPT-PO-1', movementId: 'mov-1', session: null });

    expect(ShopifyReporte.findOne).toHaveBeenCalledWith({
      movementIdConfirmado: 'mov-1', estatus: { $in: ['confirmado_automatico', 'resuelto_manual'] },
    });
    expect(emitToAll).not.toHaveBeenCalled();
  });

  test('reporte confirmado_automatico: pasa a discrepancia/revertido', async () => {
    const reporte = {
      _id: 'rep-1', estatus: 'confirmado_automatico', movementIdConfirmado: 'mov-1',
      motivoDiscrepancia: null, revertido: null, save: jest.fn().mockResolvedValue(undefined),
    };
    ShopifyReporte.findOne = jest.fn().mockReturnValue(fakeQuery(reporte));

    await _revertirPorDesvinculacion({ erpId: 'SHOPIFYRPT-PO-1', movementId: 'mov-1', session: null });

    expect(reporte.estatus).toBe('discrepancia');
    expect(reporte.motivoDiscrepancia).toBe('revertido');
    expect(reporte.revertido).toEqual({ en: expect.any(Date), movementIds: ['mov-1'] });
    expect(reporte.save).toHaveBeenCalled();
    expect(emitToAll).toHaveBeenCalledWith('bank:ficha-pendiente:changed', { movementId: 'mov-1' });
  });

  // design.md "Revert reverts BOTH confirmado_automatico and resuelto_manual".
  test('reporte resuelto_manual (SHOPIFYRPT-<id>-MANUAL): también pasa a discrepancia/revertido', async () => {
    const reporte = {
      _id: 'rep-1', estatus: 'resuelto_manual', movementIdConfirmado: 'mov-1',
      motivoDiscrepancia: null, revertido: null, save: jest.fn().mockResolvedValue(undefined),
    };
    ShopifyReporte.findOne = jest.fn().mockReturnValue(fakeQuery(reporte));

    await _revertirPorDesvinculacion({ erpId: 'SHOPIFYRPT-PO-1-MANUAL', movementId: 'mov-1', session: null });

    expect(reporte.estatus).toBe('discrepancia');
    expect(reporte.motivoDiscrepancia).toBe('revertido');
    expect(reporte.save).toHaveBeenCalled();
  });

  test('con session: se usa .session(session) en el find, se propaga al save', async () => {
    const reporte = {
      _id: 'rep-1', estatus: 'confirmado_automatico', movementIdConfirmado: 'mov-1',
      motivoDiscrepancia: null, revertido: null, save: jest.fn().mockResolvedValue(undefined),
    };
    const query = fakeQuery(reporte);
    ShopifyReporte.findOne = jest.fn().mockReturnValue(query);
    const session = { id: 'sess-1' };

    await _revertirPorDesvinculacion({ erpId: 'SHOPIFYRPT-PO-1', movementId: 'mov-1', session });

    expect(query.session).toHaveBeenCalledWith(session);
    expect(reporte.save).toHaveBeenCalledWith({ session });
  });
});
