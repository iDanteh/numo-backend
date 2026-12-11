'use strict';

// ShopifyReporte.model.test.js — verifica el esquema (design.md "Model `ShopifyReporte`"):
// un documento por Payout ID, con items[] embebidos y el mismo set de campos de
// trazabilidad que NetpayReporte.model.js (confirmar/resolver manual/descartar/eliminar/
// revertir), pero con el enum de 4 estados más simple de este dominio (1:1, sin
// pendiente_por_marca/resuelto_por_reporte — acá SIEMPRE hay a lo sumo 1 BankMovement
// candidato). No requiere conexión real a Mongo (mismo patrón que NetpayReporte.model.test.js).
const ShopifyReporte = require('./ShopifyReporte.model');

function baseDocData(overrides = {}) {
  return {
    payoutId: '147466256569',
    payoutDate: new Date('2026-11-26T00:00:00Z'),
    montoNeto: 24629.10,
    montoBruto: 25582.93,
    feeTotal: 953.83,
    huella: 'a'.repeat(64),
    ...overrides,
  };
}

describe('ShopifyReporte schema', () => {
  test('estatus: enum confirmado_automatico|discrepancia|resuelto_manual|rechazado, default discrepancia', () => {
    const path = ShopifyReporte.schema.path('estatus');
    expect(path.enumValues.sort()).toEqual([
      'confirmado_automatico', 'discrepancia', 'rechazado', 'resuelto_manual',
    ]);
    expect(path.options.default).toBe('discrepancia');

    const doc = new ShopifyReporte(baseDocData());
    expect(doc.estatus).toBe('discrepancia');
  });

  test('motivoDiscrepancia: enum sin_candidato|multiples_candidatos|monto_no_positivo|revertido, default null', () => {
    const path = ShopifyReporte.schema.path('motivoDiscrepancia');
    expect(path.enumValues.sort()).toEqual([
      'monto_no_positivo', 'multiples_candidatos', 'revertido', 'sin_candidato',
    ]);
    expect(path.options.default ?? null).toBeNull();
  });

  test('payoutId: índice único', () => {
    const indexes = ShopifyReporte.schema.indexes();
    const idx = indexes.find(([fields]) => 'payoutId' in fields);
    expect(idx).toBeDefined();
    expect(idx[1].unique).toBe(true);
  });

  test('movementIdConfirmado y payoutDate: índices (no únicos)', () => {
    const indexes = ShopifyReporte.schema.indexes();
    const movIdx = indexes.find(([fields]) => 'movementIdConfirmado' in fields);
    const fechaIdx = indexes.find(([fields]) => 'payoutDate' in fields);
    expect(movIdx).toBeDefined();
    expect(movIdx[1].unique).not.toBe(true);
    expect(fechaIdx).toBeDefined();
  });

  test('tieneFeeEstimado: Boolean default false; moneda: String default null', () => {
    const doc = new ShopifyReporte(baseDocData());
    expect(doc.tieneFeeEstimado).toBe(false);
    expect(doc.moneda).toBeNull();
  });

  test('items[]: campos embebidos con sus defaults (feeEstimado false, resto null)', () => {
    const doc = new ShopifyReporte(baseDocData({
      items: [{ order: '#1001', amount: 100, fee: 5, net: 95 }],
    }));

    expect(doc.items).toHaveLength(1);
    const item = doc.items[0];
    expect(item.order).toBe('#1001');
    expect(item.amount).toBe(100);
    expect(item.feeEstimado).toBe(false);
    expect(item.cardBrand ?? null).toBeNull();
    expect(item.checkout ?? null).toBeNull();
  });

  test('campos de trazabilidad (mismo patrón que NetpayReporte): confirmadoPor/En, resueltoManualPor/En, justificacion, descartadoPor/En/Motivo, revertido, eliminado*', () => {
    const doc = new ShopifyReporte(baseDocData());

    expect(doc.movementIdConfirmado ?? null).toBeNull();
    expect(doc.confirmadoPor).toBeNull();
    expect(doc.confirmadoEn ?? null).toBeNull();
    expect(doc.resueltoManualPor).toBeNull();
    expect(doc.resueltoManualEn ?? null).toBeNull();
    expect(doc.justificacion ?? null).toBeNull();
    expect(doc.descartadoPor).toBeNull();
    expect(doc.descartadoEn ?? null).toBeNull();
    expect(doc.descartadoMotivo ?? null).toBeNull();
    expect(doc.revertido).toBeNull();
    expect(doc.eliminado).toBe(false);
    expect(doc.eliminadoPor).toBeNull();
    expect(doc.eliminadoEn ?? null).toBeNull();
    expect(doc.eliminadoMotivo ?? null).toBeNull();
    expect(doc.cargadoPor).toBeNull();
    expect(doc.cargadoEn ?? null).toBeNull();
    expect(doc.nombreArchivoOriginal ?? null).toBeNull();

    doc.revertido = { en: new Date('2026-11-27T00:00:00Z'), movementIds: ['507f1f77bcf86cd799439011'] };
    expect(doc.revertido.movementIds).toHaveLength(1);
  });

  test('required: payoutId, payoutDate, montoNeto', () => {
    const doc = new ShopifyReporte({});
    const err = doc.validateSync();
    expect(err.errors.payoutId).toBeDefined();
    expect(err.errors.payoutDate).toBeDefined();
    expect(err.errors.montoNeto).toBeDefined();
  });
});
