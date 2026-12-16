'use strict';

// Cobranza 8-dic (2026-12-09), AUTOOBRA SISTEMAS CONSTRUCTIVOS: factura
// A0-261204346 ($5,042.82, venta A0-261201406) pagada el mismo día con dos
// complementos: A0-261205210 $4,792.70 y A0-261205211 $250.12. Kore solo tiene
// el cobro de $4,792.70. El de $250.12 se procesaba primero, no cuadraba con
// ningún cobro y tomaba ese mismo cobro → cargo a banco de $4,792.70 en los dos
// complementos y la póliza descuadrada.
jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));
jest.mock('../../../visor/models/CFDI', () => ({ exists: jest.fn(), find: jest.fn() }));
jest.mock('../../../shared/models/postgres', () => ({
  Poliza: {}, PolizaMovimiento: { findAll: jest.fn(async () => []) }, AccountPlan: {}, CfdiMappingRule: {}, CobroSucursalPendienteCobranza: {},
}));
jest.mock('../erp/erp-sync.service', () => ({ obtenerSaldosFavor: jest.fn(), obtenerDesglosesCobroAlmacen: jest.fn() }));

const CFDI = require('../../../visor/models/CFDI');
const { obtenerSaldosFavor, obtenerDesglosesCobroAlmacen } = require('../erp/erp-sync.service');
const { _prefetchDoctosPago, cfdiToMovimientosCobranza } = require('./cobranza-poliza-generator.service');

const FACTURA = '67966782-5C9B-49E7-B132-20F605B410AE';
const pago = (uuid, folio, monto, parcialidad) => ({
  uuid, serie: 'A0', folio, tipoDeComprobante: 'P', fecha: '2026-12-08T19:21:20.000Z',
  receptor: { nombre: 'AUTOOBRA SISTEMAS CONSTRUCTIVOS', rfc: 'ASC111109MI2' }, emisor: { rfc: 'CCO011113663' },
  complementoPago: { pagos: [{ fechaPago: '2026-12-08T01:00:00.000Z', formaDePagoP: '03', monto,
    doctosRelacionados: [{ idDocumento: FACTURA, serie: 'A0', folio: '261204346', numParcialidad: parcialidad, impPagado: monto }] }] },
});
const P250 = pago('80B18A65-99E2-4068-9076-F3F05FB20C6C', '261205211', 250.12, 2);
const P4792 = pago('B91FB769-CC24-4B55-86A2-D859E4BD60A2', '261205210', 4792.70, 1);

beforeEach(() => {
  CFDI.find.mockReturnValue({ select: () => ({ lean: async () => [
    { uuid: FACTURA, documentosRelacionados: [{ Serie: 'A0', Folio: '261201406' }] },
  ] }) });
  obtenerSaldosFavor.mockResolvedValue([]);
  obtenerDesglosesCobroAlmacen.mockResolvedValue([{ serieVenta: 'A0', folioVenta: '261201406', cobros: [
    { fecha: '2026-12-08T10:15:00', monto: 4792.70, claveCentro: '300', formasPago: [{ nombre: 'TRANSFERENCIA', claveSat: '03', monto: 4792.70 }] },
  ] }]);
});

const desglose = (doctosPorUuid, uuid) => doctosPorUuid.get(uuid)[0].desglosePagoReal.map(f => f.monto);

test.each([
  ['el de $250.12 primero', [P250, P4792]],
  ['el de $4,792.70 primero', [P4792, P250]],
])('el cobro de $4,792.70 va al complemento de $4,792.70 (%s)', async (_, orden) => {
  const { doctosPorUuid } = await _prefetchDoctosPago(orden.map(cfdi => ({ cfdi })), 'CCO011113663');
  expect(desglose(doctosPorUuid, P4792.uuid)).toEqual([4792.70]);
  expect(desglose(doctosPorUuid, P250.uuid)).toEqual([]);
});

const CAJA = 3, BANCOS = 4, CLIENTES = 5, IVA_PPD = 8, IVA_COBRADO = 9;
const cuentaMap = { '1101010003': CAJA, '1102011005': BANCOS, '1103010001': CLIENTES, '2105010001': IVA_PPD, '2104010001': IVA_COBRADO };
const rule = { nombre: 'Reg 7B', centroCosto: '300', cuentaCargo: '1102011005', cuentaAbono: '1103010001', cuentaIvaPPD: '2105010001', cuentaIva: '2104010001' };

test('si los cobros de Kore suman más que el complemento, el cargo a banco se corta en lo que paga', () => {
  const doctosPago = [{ serie: 'A0', folio: '261204346', monto: 250.12, montoSF: 0, ivaDoc: 34.50, idDocumento: FACTURA,
    tickets: ['A0-261201406'], fechaPagoReal: '2026-12-08T01:00:00.000Z',
    desglosePagoReal: [{ monto: 4792.70, claveSat: '03', nombre: 'TRANSFERENCIA', claveCentro: '300' }] }];
  const { movs } = cfdiToMovimientosCobranza(P250, rule, cuentaMap, { doctosPago });
  const debe = movs.reduce((s, m) => s + (m.debe || 0), 0);
  const haber = movs.reduce((s, m) => s + (m.haber || 0), 0);
  expect(Math.round(movs.filter(m => m.cuentaId === BANCOS).reduce((s, m) => s + m.debe, 0) * 100) / 100).toBe(250.12);
  expect(Math.abs(debe - haber)).toBeLessThan(0.01);
});
