'use strict';

// NumoCollectionRequest.model.test.js — solicitud-cobro-numo-shopify (PR1, Phase 1.1/5.2).
// Verifica el esquema (design.md "Interfaces"): sin conexión real a Mongo, mismo patrón que
// ShopifyReporte.model.test.js (validateSync()).
const NumoCollectionRequest = require('./NumoCollectionRequest.model');

function baseDocData(overrides = {}) {
  return {
    cxcs: [{
      erpId: 'CXC-1', serie: 'A', folioExterno: '001', cliente: 'Cliente Uno',
      total: 500, saldo: 500, montoVenta: 500, pedidoShopify: null,
    }],
    fechaVenta: new Date('2026-11-10T14:30:00.000Z'),
    montoEsperado: 479.98,
    tolerancia: 9.6,
    ventana: { desde: new Date('2026-11-09T06:00:00.000Z'), hasta: new Date('2026-11-22T06:00:00.000Z') },
    solicitante: { userId: 'auth0|tienda-1', nombre: 'Tienda Centro' },
    ...overrides,
  };
}

describe('NumoCollectionRequest schema', () => {
  test('status: enum buscando|candidatos|confirmando|conciliada|cancelada, default buscando', () => {
    const path = NumoCollectionRequest.schema.path('status');
    expect(path.enumValues.sort()).toEqual(['buscando', 'cancelada', 'candidatos', 'conciliada', 'confirmando']);
    expect(path.options.default).toBe('buscando');

    const doc = new NumoCollectionRequest(baseDocData());
    expect(doc.status).toBe('buscando');
  });

  test('cxcs[]: requiere al menos 1 elemento', () => {
    const doc = new NumoCollectionRequest(baseDocData({ cxcs: [] }));
    const err = doc.validateSync();
    expect(err.errors.cxcs).toBeDefined();
  });

  test('cxcs[]: campos embebidos (erpId, serie, folioExterno, cliente, total, saldo, montoVenta, pedidoShopify, formaPago, feeManualPct)', () => {
    const doc = new NumoCollectionRequest(baseDocData());
    const c = doc.cxcs[0];
    expect(c.erpId).toBe('CXC-1');
    expect(c.serie).toBe('A');
    expect(c.folioExterno).toBe('001');
    expect(c.cliente).toBe('Cliente Uno');
    expect(c.total).toBe(500);
    expect(c.saldo).toBe(500);
    expect(c.montoVenta).toBe(500);
    expect(c.pedidoShopify).toBeNull();
    expect(c.formaPago).toBe('tarjeta_nacional');
    expect(c.feeManualPct).toBeNull();
  });

  test('cxcs[].formaPago: default "tarjeta_nacional" cuando no se manda; enum con las 5 formas de catálogo + msi', () => {
    const path = NumoCollectionRequest.schema.path('cxcs').schema.path('formaPago');
    expect(path.enumValues.sort()).toEqual(['amex', 'msi', 'oxxo', 'tarjeta_internacional', 'tarjeta_nacional', 'usdc'].sort());
    expect(path.options.default).toBe('tarjeta_nacional');

    const doc = new NumoCollectionRequest(baseDocData({
      cxcs: [{ erpId: 'CXC-2', montoVenta: 500 }],
    }));
    expect(doc.cxcs[0].formaPago).toBe('tarjeta_nacional');
  });

  test('cxcs[].formaPago: valor fuera del enum falla validateSync', () => {
    const doc = new NumoCollectionRequest(baseDocData({
      cxcs: [{ erpId: 'CXC-2', montoVenta: 500, formaPago: 'bitcoin' }],
    }));
    const err = doc.validateSync();
    expect(err.errors['cxcs.0.formaPago']).toBeDefined();
  });

  test('cxcs[].feeManualPct: acepta un número (msi) o queda null para cualquier otra forma de pago', () => {
    const doc = new NumoCollectionRequest(baseDocData({
      cxcs: [{
        erpId: 'CXC-2', montoVenta: 500, formaPago: 'msi', feeManualPct: 0.08,
      }],
    }));
    expect(doc.cxcs[0].feeManualPct).toBe(0.08);
  });

  test('fechaVenta, montoEsperado, tolerancia, ventana{desde,hasta}: requeridos/con el shape esperado', () => {
    const doc = new NumoCollectionRequest(baseDocData());
    expect(doc.fechaVenta).toEqual(new Date('2026-11-10T14:30:00.000Z'));
    expect(doc.montoEsperado).toBe(479.98);
    expect(doc.tolerancia).toBe(9.6);
    expect(doc.ventana.desde).toEqual(new Date('2026-11-09T06:00:00.000Z'));
    expect(doc.ventana.hasta).toEqual(new Date('2026-11-22T06:00:00.000Z'));
  });

  test('revisionManual: default {activo:false, motivo:null, por:null, at:null}', () => {
    const doc = new NumoCollectionRequest(baseDocData());
    expect(doc.revisionManual.activo).toBe(false);
    expect(doc.revisionManual.motivo ?? null).toBeNull();
    expect(doc.revisionManual.por ?? null).toBeNull();
    expect(doc.revisionManual.at ?? null).toBeNull();
  });

  test('candidatos[]: default [], con el shape embebido esperado', () => {
    const doc = new NumoCollectionRequest(baseDocData({
      candidatos: [{
        movementId: '507f1f77bcf86cd799439011', fecha: new Date('2026-11-12T00:00:00.000Z'),
        banco: 'BBVA', concepto: 'TRANSFERENCIA SHOPIFY', deposito: 480, diferencia: 0.02,
        conceptoShopify: true, compartido: false,
      }],
    }));
    expect(doc.candidatos).toHaveLength(1);
    expect(doc.candidatos[0].banco).toBe('BBVA');
    expect(doc.candidatos[0].compartido).toBe(false);

    const sinCandidatos = new NumoCollectionRequest(baseDocData());
    expect(sinCandidatos.candidatos).toEqual([]);
  });

  test('comprobantes[]: default [], mismo shape que CollectionRequest (driveFileId requerido)', () => {
    const doc = new NumoCollectionRequest(baseDocData());
    expect(doc.comprobantes).toEqual([]);
  });

  test('conciliacion: default null; solicitante: requerido (userId)', () => {
    const doc = new NumoCollectionRequest(baseDocData());
    expect(doc.conciliacion ?? null).toBeNull();
    expect(doc.solicitante.userId).toBe('auth0|tienda-1');

    const sinSolicitante = new NumoCollectionRequest(baseDocData({ solicitante: undefined }));
    const err = sinSolicitante.validateSync();
    expect(err.errors.solicitante).toBeDefined();
  });

  test('historial[]: default []', () => {
    const doc = new NumoCollectionRequest(baseDocData());
    expect(doc.historial).toEqual([]);
  });

  test('ultimaBusquedaAt: default null', () => {
    const doc = new NumoCollectionRequest(baseDocData());
    expect(doc.ultimaBusquedaAt ?? null).toBeNull();
  });

  test('índices: {status:1,ultimaBusquedaAt:1}, {solicitante.userId:1,createdAt:-1}, {cxcs.erpId:1}', () => {
    const indexes = NumoCollectionRequest.schema.indexes();
    const idxStatus = indexes.find(([fields]) => 'status' in fields && 'ultimaBusquedaAt' in fields);
    const idxSolicitante = indexes.find(([fields]) => 'solicitante.userId' in fields && 'createdAt' in fields);
    const idxCxc = indexes.find(([fields]) => 'cxcs.erpId' in fields);
    expect(idxStatus).toBeDefined();
    expect(idxSolicitante).toBeDefined();
    expect(idxCxc).toBeDefined();
  });

  test('required: fechaVenta, montoEsperado, tolerancia', () => {
    const doc = new NumoCollectionRequest({ cxcs: baseDocData().cxcs, solicitante: baseDocData().solicitante });
    const err = doc.validateSync();
    expect(err.errors.fechaVenta).toBeDefined();
    expect(err.errors.montoEsperado).toBeDefined();
    expect(err.errors.tolerancia).toBeDefined();
  });
});
