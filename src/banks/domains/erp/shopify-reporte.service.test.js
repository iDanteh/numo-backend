'use strict';

// shopify-reporte.service.test.js — design.md "Shopify Payments payout reconciliation": a
// diferencia de NetpayReporte (matching 1-a-N, buckets, folios, Kore), acá la conciliación es
// SIEMPRE 1:1 contra UN BankMovement, sin folios ni llamadas a Kore — parseShopifyReporte se
// mockea (tiene sus propios tests unitarios en shopify-reporte-parser.service.test.js).
jest.mock('../banks/BankMovement.model');
jest.mock('./ShopifyReporte.model');
jest.mock('./shopify-reporte-parser.service');
jest.mock('./shopify-date-window.util', () => ({ ventanaFechasShopify: jest.fn() }));
jest.mock('../../shared/socket', () => ({ emitToBanco: jest.fn(), emitToAll: jest.fn() }));
jest.mock('../banks/bank.service', () => {
  const real = jest.requireActual('../banks/bank.service');
  return { setErpIds: jest.fn(), ERP_TOLERANCE: real.ERP_TOLERANCE, registerErpUnlinkHook: jest.fn() };
});

const BankMovement = require('../banks/BankMovement.model');
const ShopifyReporte = require('./ShopifyReporte.model');
const { parseShopifyReporte } = require('./shopify-reporte-parser.service');
const { ventanaFechasShopify } = require('./shopify-date-window.util');
const { setErpIds } = require('../banks/bank.service');
const { emitToBanco, emitToAll } = require('../../shared/socket');
const { logger } = require('../../../shared/utils/logger');
const { BadRequestError, NotFoundError, ConflictError } = require('../../shared/errors/AppError');
const {
  cargarReporte, listar, obtenerDetalle, buscarCandidatos, evaluarReporte,
  resolverReporte, rechazarReporte, eliminarReporte, restaurarReporte,
  PREFIJO_ERP_ID_REPORTE, _erpIdReporte, _montosIguales,
} = require('./shopify-reporte.service');

const USER = { _id: 'user-1', nombre: 'Ana' };

function fakeFind(result) {
  const q = { lean: jest.fn().mockResolvedValue(result), sort: jest.fn(() => q) };
  return q;
}

function fakeQuery(result) {
  return {
    lean: jest.fn().mockResolvedValue(result),
    then: (resolve, reject) => Promise.resolve(result).then(resolve, reject),
  };
}

function parsedPayout(overrides = {}) {
  return {
    payoutId: 'PO-1', payoutDate: new Date('2026-09-11T00:00:00.000Z'),
    montoBruto: 1000, feeTotal: 30, montoNeto: 970, tieneFeeEstimado: false,
    moneda: 'MXN', huella: 'hash-1', items: [{ order: 'O1', amount: 1000, net: 970 }],
    ...overrides,
  };
}

function fakeReporte(overrides = {}) {
  return {
    _id: 'rep-1', payoutId: 'PO-1', payoutDate: new Date('2026-09-11T00:00:00.000Z'),
    montoNeto: 970, estatus: 'discrepancia', motivoDiscrepancia: null,
    movementIdConfirmado: null, eliminado: false, cargadoPor: { userId: USER._id, nombre: USER.nombre },
    save: jest.fn().mockResolvedValue(undefined),
    toObject: jest.fn(function () { return { ...this }; }),
    ...overrides,
  };
}

beforeEach(() => {
  jest.clearAllMocks();
  ventanaFechasShopify.mockResolvedValue({
    desde: new Date('2026-09-08T00:00:00.000Z'), hasta: new Date('2026-09-16T00:00:00.000Z'),
  });
  BankMovement.find = jest.fn(() => fakeFind([]));
  ShopifyReporte.create = jest.fn();
  ShopifyReporte.findOne = jest.fn();
  ShopifyReporte.findById = jest.fn();
  ShopifyReporte.find = jest.fn(() => fakeFind([]));
});

describe('_erpIdReporte / PREFIJO_ERP_ID_REPORTE', () => {
  test('construye el erpId sintético con el prefijo SHOPIFYRPT-', () => {
    expect(PREFIJO_ERP_ID_REPORTE).toBe('SHOPIFYRPT-');
    expect(_erpIdReporte('PO-1')).toBe('SHOPIFYRPT-PO-1');
  });
});

describe('_montosIguales', () => {
  test('dentro de ERP_TOLERANCE ($1): iguales', () => {
    expect(_montosIguales(970, 970.5)).toBe(true);
  });
  test('fuera de ERP_TOLERANCE: distintos', () => {
    expect(_montosIguales(970, 975)).toBe(false);
  });
});

describe('cargarReporte', () => {
  test('payout nuevo con 1 candidato: crea el reporte y lo confirma automáticamente', async () => {
    parseShopifyReporte.mockResolvedValue({ payouts: [parsedPayout()], pendientes: { filas: [], total: 0, montoNeto: 0 } });
    ShopifyReporte.findOne.mockReturnValue(fakeQuery(null));
    const reporteCreado = fakeReporte();
    ShopifyReporte.create.mockResolvedValue(reporteCreado);
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporteCreado));
    const mov = { _id: 'mov-1', banco: 'BBVA', deposito: 970, erpLinks: [] };
    BankMovement.find = jest.fn(() => fakeFind([mov]));
    setErpIds.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA' });

    const resultado = await cargarReporte(Buffer.from('x'), 'export.csv', USER);

    expect(ShopifyReporte.create).toHaveBeenCalledWith(expect.objectContaining({
      payoutId: 'PO-1', estatus: 'discrepancia', nombreArchivoOriginal: 'export.csv',
    }));
    expect(resultado.payouts[0]).toEqual(expect.objectContaining({ payoutId: 'PO-1', estatusCarga: 'creado' }));
    expect(resultado.resumen).toEqual({
      total: 1, creados: 1, yaCargados: 0, conflictos: 0, errores: 0,
      creadosAutoResueltos: 1, creadosEnDiscrepancia: 0,
    });
  });

  test('hallazgo de revisión (CRITICAL, falta de observabilidad): loguea el resumen completo de la carga, incluyendo auto-resueltos vs. en discrepancia', async () => {
    jest.spyOn(logger, 'info').mockImplementation(() => {});
    parseShopifyReporte.mockResolvedValue({
      payouts: [parsedPayout({ payoutId: 'PO-1' }), parsedPayout({ payoutId: 'PO-2', huella: 'hash-2' })],
      pendientes: { filas: [], total: 0, montoNeto: 0 },
    });
    ShopifyReporte.findOne.mockReturnValue(fakeQuery(null));
    ShopifyReporte.create.mockImplementation(data => Promise.resolve(fakeReporte({ ...data, _id: `rep-${data.payoutId}` })));
    ShopifyReporte.findById.mockImplementation(id => fakeQuery(fakeReporte({ _id: id, payoutId: id === 'rep-PO-1' ? 'PO-1' : 'PO-2' })));
    // PO-1 tiene 1 candidato libre (auto-resuelto); PO-2 no tiene candidatos (discrepancia).
    BankMovement.find = jest.fn()
      .mockImplementationOnce(() => fakeFind([{ _id: 'mov-1', banco: 'BBVA', deposito: 970, erpLinks: [] }]))
      .mockImplementationOnce(() => fakeFind([]));
    setErpIds.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA' });

    const resultado = await cargarReporte(Buffer.from('x'), 'export.csv', USER);

    expect(resultado.resumen).toEqual({
      total: 2, creados: 2, yaCargados: 0, conflictos: 0, errores: 0,
      creadosAutoResueltos: 1, creadosEnDiscrepancia: 1,
    });
    expect(logger.info).toHaveBeenCalledWith(expect.stringContaining('export.csv'));
    expect(logger.info).toHaveBeenCalledWith(expect.stringContaining(JSON.stringify(resultado.resumen)));
  });

  test('mismo payoutId, misma huella: ya_cargado, no crea nada', async () => {
    parseShopifyReporte.mockResolvedValue({ payouts: [parsedPayout()], pendientes: { filas: [], total: 0, montoNeto: 0 } });
    ShopifyReporte.findOne.mockReturnValue(fakeQuery({ _id: 'rep-existente', huella: 'hash-1' }));

    const resultado = await cargarReporte(Buffer.from('x'), 'export.csv', USER);

    expect(ShopifyReporte.create).not.toHaveBeenCalled();
    expect(resultado.payouts[0]).toEqual(expect.objectContaining({ estatusCarga: 'ya_cargado', reporteId: 'rep-existente' }));
  });

  test('mismo payoutId, huella distinta: conflicto, nunca sobreescribe', async () => {
    parseShopifyReporte.mockResolvedValue({ payouts: [parsedPayout({ huella: 'hash-nueva' })], pendientes: { filas: [], total: 0, montoNeto: 0 } });
    ShopifyReporte.findOne.mockReturnValue(fakeQuery({ _id: 'rep-existente', huella: 'hash-vieja' }));

    const resultado = await cargarReporte(Buffer.from('x'), 'export.csv', USER);

    expect(ShopifyReporte.create).not.toHaveBeenCalled();
    expect(resultado.payouts[0]).toEqual(expect.objectContaining({ estatusCarga: 'conflicto', reporteId: 'rep-existente' }));
  });

  test('parser lanza BadRequestError: se propaga tal cual', async () => {
    parseShopifyReporte.mockRejectedValue(new BadRequestError('columnas faltantes'));
    await expect(cargarReporte(Buffer.from('x'), 'export.csv', USER)).rejects.toThrow(BadRequestError);
  });
});

describe('evaluarReporte', () => {
  test('eliminado: no re-evalúa', async () => {
    const reporte = fakeReporte({ eliminado: true });
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    const { candidatos } = await evaluarReporte('rep-1');
    expect(candidatos).toEqual([]);
    expect(BankMovement.find).not.toHaveBeenCalled();
  });

  test.each(['confirmado_automatico', 'resuelto_manual', 'rechazado'])('estatus %s: no re-evalúa', async (estatus) => {
    const reporte = fakeReporte({ estatus });
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    const { candidatos } = await evaluarReporte('rep-1');
    expect(candidatos).toEqual([]);
    expect(BankMovement.find).not.toHaveBeenCalled();
  });

  test('motivoDiscrepancia revertido: no re-evalúa', async () => {
    const reporte = fakeReporte({ estatus: 'discrepancia', motivoDiscrepancia: 'revertido' });
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    const { candidatos } = await evaluarReporte('rep-1');
    expect(candidatos).toEqual([]);
    expect(BankMovement.find).not.toHaveBeenCalled();
  });

  test('montoNeto <= 0: discrepancia/monto_no_positivo, nunca busca candidatos', async () => {
    const reporte = fakeReporte({ montoNeto: 0 });
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    await evaluarReporte('rep-1');
    expect(BankMovement.find).not.toHaveBeenCalled();
    expect(reporte.estatus).toBe('discrepancia');
    expect(reporte.motivoDiscrepancia).toBe('monto_no_positivo');
    expect(reporte.save).toHaveBeenCalled();
  });

  test('0 candidatos: discrepancia/sin_candidato', async () => {
    const reporte = fakeReporte();
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    BankMovement.find = jest.fn(() => fakeFind([]));
    await evaluarReporte('rep-1');
    expect(reporte.estatus).toBe('discrepancia');
    expect(reporte.motivoDiscrepancia).toBe('sin_candidato');
  });

  test('1 candidato: confirmado_automatico, setErpIds con prefijo SHOPIFYRPT- y guardSinVinculos', async () => {
    const reporte = fakeReporte();
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    const mov = { _id: 'mov-1', banco: 'BBVA', deposito: 970, erpLinks: [] };
    BankMovement.find = jest.fn(() => fakeFind([mov]));
    setErpIds.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA' });

    await evaluarReporte('rep-1');

    expect(setErpIds).toHaveBeenCalledWith(
      'mov-1',
      [expect.objectContaining({ erpId: 'SHOPIFYRPT-PO-1', origen: 'shopify-reporte' })],
      expect.objectContaining({ role: 'admin' }),
      { guardSinVinculos: true },
    );
    expect(reporte.estatus).toBe('confirmado_automatico');
    expect(reporte.movementIdConfirmado).toBe('mov-1');
    expect(emitToBanco).toHaveBeenCalledWith('BBVA', 'bank:movement:updated', { _id: 'mov-1', banco: 'BBVA' });
    expect(emitToAll).toHaveBeenCalledWith('bank:ficha-pendiente:changed', { movementId: 'mov-1' });
  });

  test('>1 candidatos: discrepancia/multiples_candidatos, nunca auto-resuelve', async () => {
    const reporte = fakeReporte();
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    BankMovement.find = jest.fn(() => fakeFind([
      { _id: 'mov-1', deposito: 970, erpLinks: [] },
      { _id: 'mov-2', deposito: 970.2, erpLinks: [] },
    ]));

    await evaluarReporte('rep-1');

    expect(setErpIds).not.toHaveBeenCalled();
    expect(reporte.estatus).toBe('discrepancia');
    expect(reporte.motivoDiscrepancia).toBe('multiples_candidatos');
  });

  test('busca candidatos con concepto /shopify/i y la ventana de días hábiles', async () => {
    const reporte = fakeReporte();
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    await evaluarReporte('rep-1');
    expect(ventanaFechasShopify).toHaveBeenCalledWith(reporte.payoutDate);
    expect(BankMovement.find).toHaveBeenCalledWith(expect.objectContaining({
      deposito: { $ne: null }, erpLinks: { $size: 0 }, status: { $ne: 'identificado' },
      concepto: /shopify/i,
      fecha: { $gte: expect.any(Date), $lte: expect.any(Date) },
    }));
  });
});

describe('resolverReporte', () => {
  test('sin justificación: rechaza', async () => {
    await expect(resolverReporte('rep-1', { justificacion: '' }, USER)).rejects.toThrow(BadRequestError);
    expect(ShopifyReporte.findById).not.toHaveBeenCalled();
  });

  test('más de 1 movementId: rechaza', async () => {
    await expect(resolverReporte('rep-1', { justificacion: 'ok', movementIds: ['a', 'b'] }, USER)).rejects.toThrow(BadRequestError);
  });

  test('reporte no en discrepancia: rechaza', async () => {
    const reporte = fakeReporte({ estatus: 'confirmado_automatico' });
    ShopifyReporte.findById.mockResolvedValue(reporte);
    await expect(resolverReporte('rep-1', { justificacion: 'ok' }, USER)).rejects.toThrow(ConflictError);
  });

  test('camino válido: resuelto_manual + SHOPIFYRPT-<id>-MANUAL', async () => {
    const reporte = fakeReporte();
    ShopifyReporte.findById.mockResolvedValue(reporte);
    const mov = { _id: 'mov-1', banco: 'BBVA', deposito: 970, erpLinks: [] };
    BankMovement.find = jest.fn().mockResolvedValue([mov]);
    setErpIds.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA' });

    const { reporte: resultado } = await resolverReporte('rep-1', { justificacion: 'confirmado a mano', movementIds: ['mov-1'] }, USER);

    expect(setErpIds).toHaveBeenCalledWith(
      'mov-1',
      [expect.objectContaining({ erpId: 'SHOPIFYRPT-PO-1-MANUAL', origen: 'shopify-reporte-manual' })],
      USER,
    );
    expect(reporte.estatus).toBe('resuelto_manual');
    expect(reporte.justificacion).toBe('confirmado a mano');
    expect(reporte.movementIdConfirmado).toBe('mov-1');
    expect(resultado.estatus).toBe('resuelto_manual');
  });
});

describe('rechazarReporte', () => {
  test('requiere motivo: BadRequestError si falta', async () => {
    const reporte = fakeReporte();
    ShopifyReporte.findById.mockResolvedValue(reporte);
    await expect(rechazarReporte('rep-1', {}, USER)).rejects.toThrow(BadRequestError);
  });

  test('camino válido: rechazado, guarda motivo y autor', async () => {
    const reporte = fakeReporte();
    ShopifyReporte.findById.mockResolvedValue(reporte);
    const { reporte: resultado } = await rechazarReporte('rep-1', { motivo: 'depósito duplicado' }, USER);
    expect(resultado.estatus).toBe('rechazado');
    expect(reporte.descartadoMotivo).toBe('depósito duplicado');
  });

  test('estado terminal ya alcanzado: ConflictError', async () => {
    const reporte = fakeReporte({ estatus: 'rechazado' });
    ShopifyReporte.findById.mockResolvedValue(reporte);
    await expect(rechazarReporte('rep-1', { motivo: 'x' }, USER)).rejects.toThrow(ConflictError);
  });
});

describe('eliminarReporte / restaurarReporte', () => {
  test('eliminarReporte: soft-delete, no toca estatus/links', async () => {
    const reporte = fakeReporte({ estatus: 'confirmado_automatico', movementIdConfirmado: 'mov-1' });
    ShopifyReporte.findById.mockResolvedValue(reporte);
    const { reporte: resultado } = await eliminarReporte('rep-1', 'duplicado', USER);
    expect(resultado.eliminado).toBe(true);
    expect(resultado.estatus).toBe('confirmado_automatico');
  });

  test('restaurarReporte: limpia los campos de eliminado', async () => {
    const reporte = fakeReporte({ eliminado: true, eliminadoMotivo: 'x' });
    ShopifyReporte.findById.mockResolvedValue(reporte);
    const { reporte: resultado } = await restaurarReporte('rep-1');
    expect(resultado.eliminado).toBe(false);
    expect(resultado.eliminadoMotivo).toBe(null);
  });
});

describe('listar / obtenerDetalle', () => {
  test('listar: oculta eliminados por default', async () => {
    await listar();
    expect(ShopifyReporte.find).toHaveBeenCalledWith(expect.objectContaining({ eliminado: { $ne: true } }));
  });

  test('obtenerDetalle: 404 si no existe', async () => {
    ShopifyReporte.findById.mockReturnValue(fakeQuery(null));
    await expect(obtenerDetalle('rep-x')).rejects.toThrow(NotFoundError);
  });
});

describe('buscarCandidatos', () => {
  test('modo normal: filtra por monto y concepto', async () => {
    const reporte = fakeReporte();
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    BankMovement.find = jest.fn(() => fakeFind([{ _id: 'mov-1', deposito: 970, erpLinks: [] }]));
    const { candidatos } = await buscarCandidatos('rep-1');
    expect(candidatos).toHaveLength(1);
  });

  test('modo ventana: sin filtro de monto/concepto, agrega conceptoShopify y ordena por diferencia', async () => {
    const reporte = fakeReporte();
    ShopifyReporte.findById.mockReturnValue(fakeQuery(reporte));
    BankMovement.find = jest.fn(() => fakeFind([
      { _id: 'mov-lejos', deposito: 500, concepto: 'otra cosa', erpLinks: [] },
      { _id: 'mov-cerca', deposito: 970, concepto: 'pago Shopify', erpLinks: [] },
    ]));

    const { candidatos } = await buscarCandidatos('rep-1', 'ventana');

    expect(candidatos[0]._id).toBe('mov-cerca');
    expect(candidatos[0].conceptoShopify).toBe(true);
    expect(candidatos[1].conceptoShopify).toBe(false);
    expect(BankMovement.find).toHaveBeenCalledWith(expect.not.objectContaining({ concepto: expect.anything() }));
  });
});
