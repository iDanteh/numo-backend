'use strict';

// Renglones EFECTIVO / SALDO A FAVOR de las globales (2026-10-29) — casos
// reales del Excel "MOSTRADOR 2026" del usuario (datos de Kore copiados).
jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));
jest.mock('../erp/erp-sync.service', () => ({ obtenerDesglosesCobroPorFactura: jest.fn(), obtenerCuentaTicket: jest.fn() }));
jest.mock('../erp/KoreRemision.model', () => ({ find: jest.fn(() => ({ lean: async () => [] })), bulkWrite: jest.fn(async () => ({})) }));

const BankMovement = require('../banks/BankMovement.model');
const erp = require('../erp/erp-sync.service');
const { cobrosCajaDeGlobales } = require('./reportes-por-facturar.cobros-caja');

const lean = v => ({ select: () => ({ lean: async () => v }) });
const cobro = (serieOrigen, monto, fecha, formas) => ({ serieOrigen, folioOrigen: '1', claveCentro: 'A0', monto: -monto, fecha, formasPago: formas });
const fp = (claveSat, nombre, monto) => ({ claveSat, nombre, monto });

beforeEach(() => {
  jest.clearAllMocks();
  erp.obtenerCuentaTicket.mockImplementation(async ({ folio }) => ({
    tipoPago: folio === '999' ? 'PUE' : 'PPD', nombreTipoMovimiento: folio === '999' ? 'TICKET SENCILLO' : 'POR FACTURAR', nombre: 'CARLOS VALENCIA MOLINA',
  }));
});

test('A0-261002123: efectivo en caja y abono de un pago que no está en Bancos → SALDO A FAVOR; lo que sí es depósito no se repite', async () => {
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValue([
    { serieVenta: 'A0', folioVenta: '260501745', fechaCreacion: '2026-05-12T23:24:47Z', cobros: [
      cobro('ABO', 242.06, '2026-07-15T21:37:52Z', [fp('03', 'TRANSFERENCIA', 1500)]),
      cobro('CPF', 1500, '2026-07-31T19:41:40Z', [fp('01', 'EFECTIVO', 1500)]),
      cobro('CPF', 800, '2026-07-31T19:56:34Z', [fp('03', 'TRANSFERENCIA', 800)]),
      cobro('ABO', 318.74, '2026-08-13T16:16:30Z', [fp('03', 'TRANSFERENCIA', 2000)]),
    ] },
    // Ticket de contado (CBT) y PUE: no salen.
    { serieVenta: 'A0', folioVenta: '999', fechaCreacion: '2026-10-05T10:00:00Z', cobros: [cobro('CPF', 50, '2026-10-06T10:00:00Z', [fp('01', 'EFECTIVO', 50)])] },
    { serieVenta: 'A0', folioVenta: '777', fechaCreacion: '2026-10-05T10:00:00Z', cobros: [cobro('CBT', 70, '2026-10-05T10:00:00Z', [fp('01', 'EFECTIVO', 70)])] },
  ]);
  BankMovement.find.mockReturnValue(lean([{ deposito: 2000 }, { deposito: 800 }]));

  const { porFactura, sinRespuesta } = await cobrosCajaDeGlobales({ rfc: 'X', facturas: [{ uuid: 'abc', serie: 'A0', folio: '261002123', fecha: '2026-10-05T18:00:00Z', total: 1 }] });
  expect(sinRespuesta).toBe(0);
  expect(erp.obtenerCuentaTicket).toHaveBeenCalledTimes(2);
  expect(porFactura).toHaveLength(1);
  expect(porFactura[0].depositos.map(d => [d.banco, d.importe, d.remisiones, d.idNumo])).toEqual([
    ['SALDO A FAVOR', 242.06, ['A0-260501745'], 'S/R'],
    ['EFECTIVO', 1500, ['A0-260501745'], 'S/R'],
  ]);
  expect(BankMovement.find.mock.calls[0][0].$or[0]).toEqual({ 'erpLinks.folioFiscal': { $in: ['ABC', 'abc'] } });
});

test('I0-261000245: abonos del mismo pago se juntan en un renglón', async () => {
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValue([
    { serieVenta: 'I0', folioVenta: '260800408', fechaCreacion: '2026-08-24T14:13:08Z', cobros: [cobro('ABO', 8039.1, '2026-09-15T15:45:48Z', [fp('03', 'TRANSFERENCIA', 52460.58)])] },
    { serieVenta: 'I0', folioVenta: '260800407', fechaCreacion: '2026-08-24T14:12:58Z', cobros: [cobro('ABO', 1050.67, '2026-09-15T15:45:48Z', [fp('03', 'TRANSFERENCIA', 52460.58)])] },
  ]);
  BankMovement.find.mockReturnValue(lean([]));
  const { porFactura } = await cobrosCajaDeGlobales({ rfc: 'X', facturas: [{ uuid: 'u', serie: 'I0', folio: '261000245' }] });
  expect(porFactura[0].depositos).toHaveLength(1);
  expect(porFactura[0].depositos[0]).toMatchObject({ banco: 'SALDO A FAVOR', importe: 9089.77, remisiones: ['I0-260800408', 'I0-260800407'] });
});

test('efectivo que ya se depositó (mismo importe en Bancos) no se repite; Kore caído → advertencia', async () => {
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValueOnce([
    { serieVenta: 'A0', folioVenta: '261000949', fechaCreacion: '2026-10-06T10:00:00Z', cobros: [cobro('CPF', 3899.27, '2026-10-14T10:00:00Z', [fp('01', 'EFECTIVO', 3899.27)])] },
  ]).mockRejectedValueOnce(new Error('429'));
  BankMovement.find.mockReturnValue(lean([{ deposito: 3899.27 }]));
  const r = await cobrosCajaDeGlobales({ rfc: 'X', facturas: [{ uuid: 'a', serie: 'A0', folio: '261014203' }, { uuid: 'b', serie: 'A0', folio: '2' }] });
  expect(r.porFactura).toEqual([]);
  expect(r.sinRespuesta).toBe(1);
});

test('abonos anteriores: depósito ligado a la remisión sin el UUID de la global → sale en su bloque', async () => {
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValue([
    { serieVenta: 'A0', folioVenta: '260502856', fechaCreacion: '2026-05-19T10:00:00Z', cobros: [cobro('ABO', 1681.26, '2026-08-13T16:16:30Z', [fp('03', 'TRANSFERENCIA', 2000)])] },
    { serieVenta: 'A0', folioVenta: '999', fechaCreacion: '2026-10-05T10:00:00Z', cobros: [] },
  ]);
  BankMovement.find.mockReturnValue(lean([
    // Ya trae el UUID → sale por detectarMovimientosMostrador, aquí no.
    { folio: '40711', fecha: '2026-08-13T00:00:00Z', concepto: 'ABONO TRANSFERENCIA ENLACE', deposito: 2000, banco: 'SANTANDER',
      erpLinks: [{ serie: 'A0', folioExterno: '260502856', folioFiscal: 'abc', saldoPagado: 1681.26 }] },
    // Identificado contra la remisión antes de la factura: sin UUID.
    { folio: '38103', fecha: '2026-07-30T00:00:00Z', concepto: 'ABONO TRANSFERENCIA ENLACE', deposito: 800, banco: 'Santander',
      erpLinks: [{ serie: 'A0', folioExterno: '260502856', folioFiscal: null, saldoPagado: 800 }] },
    // De un ticket PUE de la misma global: no sale.
    { folio: '1', fecha: '2026-10-05T00:00:00Z', concepto: 'SPEI', deposito: 50, banco: 'BBVA', erpLinks: [{ serie: 'A0', folioExterno: '999' }] },
  ]));
  const { porFactura } = await cobrosCajaDeGlobales({ rfc: 'X', facturas: [{ uuid: 'abc', serie: 'A0', folio: '261002123' }] });
  expect(BankMovement.find.mock.calls[0][0].$or[1]).toEqual({ 'erpLinks.folioExterno': { $in: ['260502856', '999'] } });
  expect(porFactura[0].depositos).toEqual([expect.objectContaining({
    idNumo: '38103', importe: 800, banco: 'Santander', remisiones: ['A0-260502856'], cliente: 'CARLOS VALENCIA MOLINA', ppdPorFacturar: true,
  })]);
  expect(porFactura[0].depositos[0].deKore).toBeUndefined();
});

// 2026-10-30: XOCHILT CUEVAS CABRERA (global A0-261015699) — Kore registró el
// depósito 052352 como un pago de $2,041.92 (Bancos: $2,041.99) repartido en
// dos abonos; como ya están ligados en Bancos a esas remisiones por el mismo
// importe, no sale un "SALDO A FAVOR" de más.
test('abono ya ligado en Bancos a la misma remisión y monto: no se repite aunque el depósito difiera por centavos', async () => {
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValue([
    { serieVenta: 'A0', folioVenta: '260804977', fechaCreacion: '2026-08-20T10:00:00Z', cobros: [
      cobro('ABO', 1860.99, '2026-10-21T22:03:00Z', [fp('01', 'DEPOSITO EN EFECTIVO', 2041.92)]),
      cobro('ABO', 1776.88, '2026-10-30T23:48:00Z', [fp('03', 'TRANSFERENCIA', 5000)]),
    ] },
    { serieVenta: 'A0', folioVenta: '260804990', fechaCreacion: '2026-08-20T10:00:00Z', cobros: [
      cobro('ABO', 180.93, '2026-10-21T22:03:00Z', [fp('01', 'DEPOSITO EN EFECTIVO', 2041.92)]),
    ] },
  ]);
  BankMovement.find.mockReturnValue(lean([
    { folio: '052352', deposito: 2041.99, erpLinks: [
      { serie: 'A0', folioExterno: '260804977', saldoPagado: 1860.99 }, { serie: 'A0', folioExterno: '260804990', saldoPagado: 180.93 }] },
    { folio: '052353', deposito: 5000, erpLinks: [
      { serie: 'A0', folioExterno: '260804846', saldoPagado: 3223.12 }, { serie: 'A0', folioExterno: '260804977', saldoPagado: 1776.88 }] },
  ]));
  const { porFactura } = await cobrosCajaDeGlobales({ rfc: 'X', facturas: [{ uuid: 'abc', serie: 'A0', folio: '261015699', fecha: '2026-10-30T18:00:00Z', total: 1 }] });
  const renglones = porFactura.flatMap(f => f.depositos);
  expect(renglones.filter(d => d.banco === 'SALDO A FAVOR')).toEqual([]);
});

// 2026-12-15 (A0-261001169 → A0-261003399): el saldo a favor que una nota ENTREGA a otra (APA, monto
// positivo en Kore) no es un cobro suyo; el de la nota que lo recibe (CPF, negativo) sí sale.
test('saldo a favor entregado a otra nota (APA, cargo) no sale como cobro; el recibido sí', async () => {
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValue([
    { serieVenta: 'A0', folioVenta: '261001169', fechaCreacion: '2026-10-08T00:21:00Z', cobros: [
      cobro('APA', -802.63, '2026-12-15T22:34:54Z', [fp('30', 'SALDO A FAVOR', 802.63)]),
    ] },
    { serieVenta: 'A0', folioVenta: '261003399', fechaCreacion: '2026-10-20T23:31:00Z', cobros: [
      cobro('CPF', 802.63, '2026-12-15T22:34:54Z', [fp('30', 'SALDO A FAVOR', 802.63)]),
    ] },
  ]);
  BankMovement.find.mockReturnValue(lean([]));
  const { porFactura } = await cobrosCajaDeGlobales({ rfc: 'X', facturas: [{ uuid: 'g', serie: 'A0', folio: '261299999' }] });
  expect(porFactura[0].depositos.map(d => [d.banco, d.importe, d.remisiones])).toEqual([['SALDO A FAVOR', 802.63, ['A0-261003399']]]);
});
