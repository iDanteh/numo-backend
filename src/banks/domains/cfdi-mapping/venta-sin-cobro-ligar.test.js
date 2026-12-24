'use strict';

// "Venta Sin Cobro" con el cobro sí registrado en Kore (2026-12-24, póliza 132
// CEDIS 19-dic): remisión sin factura ligada (A0-261212260), factura con dos
// remisiones y cuenta que llega con los cobros de su ventana solamente
// (A0-261212408).
jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));
jest.mock('../../../visor/models/CFDI', () => ({ find: jest.fn(() => ({ select: () => ({ lean: async () => [] }) })) }));
jest.mock('../../../shared/models/postgres', () => ({
  Poliza: {}, PolizaMovimiento: {}, AccountPlan: {}, CfdiMappingRule: {}, CobroSucursalPendienteCobranza: {}, CentroCosto: {},
}));
jest.mock('../../../config/database.postgres', () => ({ sequelize: { query: jest.fn() } }));
jest.mock('../erp/erp-sync.service', () => ({
  obtenerSaldosFavor: jest.fn(), obtenerDesglosesCobroAlmacen: jest.fn(), obtenerDesglosesCobroAlmacenPorCentro: jest.fn(),
  obtenerSaldosFavorPorCentro: jest.fn(), sincronizarCuentasPendientes: jest.fn(), obtenerNombrePersonaTicket: jest.fn(), fotoEstadisticasErp: jest.fn(),
}));

const { sequelize } = require('../../../config/database.postgres');
const CFDI = require('../../../visor/models/CFDI');
const erp = require('../erp/erp-sync.service');
const { _prefetchAjustesFacturaPropia, _cobrosSinFacturaPorCentro } = require('./cfdi-poliza-generator.service');

const RFC = 'CCO011113663';
const factura = (folio, total, remisiones, extra = {}) => ({
  tipoDeComprobante: 'I', serie: 'A0', folio, metodoPago: 'PUE', total,
  fecha: new Date('2026-12-19T11:10:12Z'), receptor: { rfc: 'XEXX010101000' },
  documentosRelacionados: remisiones.map(Folio => ({ Serie: 'A0', Folio })), ...extra,
});
const cobro = (serieOrigen, folioOrigen, monto, fecha) => ({
  serieOrigen, folioOrigen, claveCentro: 'A0', monto: -monto, fecha, formasPago: [{ claveSat: '01', nombre: 'EFECTIVO', monto }],
});
const cuenta = (folioVenta, folioFactura, cobros) => ({
  cuentaId: `c${folioVenta}`, serieVenta: 'A0', folioVenta,
  ...(folioFactura ? { serieFactura: 'A0', folioFactura } : {}), cobros,
});

const CONTRA_ENTREGA = () => cuenta('261203281', null, [cobro('CCE', '261200110', 1448.95, '2026-12-19T16:51:00Z')]);
const CPF = cobro('CPF', '261202296', 3000, '2026-12-14T16:49:59Z');
const ABO = cobro('ABO', '261220783', 2889, '2026-12-19T03:47:50Z');

function preparar({ centro = [], completas = [], diasConCargo = [] } = {}) {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue(centro);
  erp.obtenerSaldosFavorPorCentro.mockResolvedValue([]);
  erp.obtenerSaldosFavor.mockResolvedValue([]);
  erp.obtenerDesglosesCobroAlmacen.mockImplementation(async ({ folios }) => completas.filter(c => folios.includes(c.folioVenta)));
  sequelize.query.mockImplementation(async (sql) => (sql.includes("TO_CHAR(p.fecha, 'YYYY-MM-DD')") ? diasConCargo : []));
}
const generar = (...cfdis) => _prefetchAjustesFacturaPropia(
  cfdis.map(cfdi => ({ cfdi, rule: { cuentaCargo: '1101010003' } })), RFC,
  { centroPropioClave: 'A0', fechaDesde: new Date('2026-12-19T06:00:00Z'), fechaHasta: new Date('2026-12-20T05:59:59Z') },
);
const montos = (r, folio) => (r.desglosePagoReal.get(`A0|${folio}`) ?? []).filter(f => !f.yaContabilizadoOtroDia).map(f => f.monto).sort((a, b) => a - b);

describe('Venta Sin Cobro: cobro que Kore no liga a la factura', () => {
  beforeEach(() => jest.clearAllMocks());

  test('remisión sin factura en Kore toma la factura que la declara', async () => {
    preparar({ centro: [CONTRA_ENTREGA()] });
    expect(montos(await generar(factura('261212260', 1509.32, ['261203281'])), '261212260')).toEqual([1448.95]);
  });

  test('no va a otra factura del lote cuyo folio coincide con el de la remisión', async () => {
    preparar({ centro: [CONTRA_ENTREGA()] });
    const r = await generar(factura('261212260', 1509.32, ['261203281']), factura('261203281', 5000, ['261209999']));
    expect(montos(r, '261212260')).toEqual([1448.95]);
    expect(montos(r, '261203281')).toEqual([]);
  });

  test('cobro mayor que la factura no se liga', async () => {
    preparar({ centro: [CONTRA_ENTREGA()] });
    expect(montos(await generar(factura('261212260', 500, ['261203281'])), '261212260')).toEqual([]);
  });

  test('factura con dos remisiones y un pago de días atrás: salen los tres cobros', async () => {
    const segunda = () => cuenta('261102283', '261212408', [cobro('ABO', '261220784', 3250.82, '2026-12-19T03:47:50Z')]);
    preparar({
      centro: [cuenta('261001908', '261212408', [ABO]), segunda()],
      completas: [cuenta('261001908', '261212408', [CPF, ABO]), segunda()],
    });
    expect(montos(await generar(factura('261212408', 9139.81, ['261001908', '261102283'])), '261212408')).toEqual([2889, 3000, 3250.82]);
  });

  test('el pago de días atrás que ya tiene Cargo ese día queda oculto', async () => {
    preparar({
      centro: [cuenta('261001908', '261212408', [ABO])], completas: [cuenta('261001908', '261212408', [CPF, ABO])],
      diasConCargo: [{ serie: 'A0', folio: '261001908', dia: '2026-12-14' }],
    });
    expect(montos(await generar(factura('261212408', 5889, ['261001908'])), '261212408')).toEqual([2889]);
  });

  test('si Kore falla al completar, se usan los cobros de la ventana', async () => {
    preparar({ centro: [cuenta('261001908', '261212408', [ABO])] });
    erp.obtenerDesglosesCobroAlmacen.mockRejectedValueOnce(new Error('429'));
    expect(montos(await generar(factura('261212408', 5889, ['261001908'])), '261212408')).toEqual([2889]);
  });

  test('el cobro ligado ya no sale además como pendiente de facturar', async () => {
    const args = { rfc: RFC, centro: 'A0', fechaInicio: '2026-12-19', fechaFin: '2026-12-19' };
    const f = factura('261212260', 1509.32, ['261203281']);
    preparar({ centro: [CONTRA_ENTREGA()] });
    expect(await _cobrosSinFacturaPorCentro(args)).toHaveLength(1);
    preparar({ centro: [CONTRA_ENTREGA()] });
    CFDI.find.mockImplementation((q) => ({ select: () => ({ lean: async () => (q.informacionGlobal || q['informacionGlobal.mes'] || q.satStatus === 'Cancelado' ? [] : [f]) }) }));
    expect(await _cobrosSinFacturaPorCentro(args)).toEqual([]);
  });
});
