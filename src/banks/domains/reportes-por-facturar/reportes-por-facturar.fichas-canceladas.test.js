'use strict';
// FACTURA CANCELADA (2026-12-28): ficha 12003, venta A0-261104704 / factura A0-261203833.
jest.mock('../../../visor/models/CFDI', () => ({ find: jest.fn() }));
jest.mock('../centros-costo/centros-costo.service', () => ({ resolveBySerieMap: jest.fn(async () => ({ A0: { id: 1, sucursal: 'CEDIS' } })) }));
jest.mock('../erp/erp-sync.service', () => ({ obtenerDesglosesCobroAlmacenPorCentro: jest.fn(), obtenerDesglosesSalidasCajaPorAlmacen: jest.fn(async () => []), obtenerDesglosesCobroPorFactura: jest.fn(async () => []), obtenerCuentaTicket: jest.fn(async () => null), obtenerSaldosFavorPorCentro: jest.fn(async () => []) }));
jest.mock('../banks/BankMovement.model', () => ({ distinct: jest.fn() }));
jest.mock('../banks/repositories/bank-config.repository', () => ({ findAllAsMap: jest.fn() }));
jest.mock('../erp/KoreRemision.model', () => ({ find: jest.fn(() => ({ select: () => ({ lean: async () => [{ serie: 'A0', folio: '4704', nombre: 'FELIPE' }] }) })) }));
jest.mock('../erp/kore-remisiones.service', () => ({ infoRemisiones: jest.fn() }));
jest.mock('./FichaEfectivo.model', () => ({ find: jest.fn() }));
jest.mock('./reportes-por-facturar.fichas-guardadas', () => ({ cajasYaGuardadas: jest.fn(async () => []) }));
jest.mock('./VentaQuitadaFicha.model', () => ({ find: jest.fn(() => ({ lean: async () => [] })) }));
jest.mock('../erp/kore-caja.service', () => ({ buscarTransferenciasCajas: jest.fn(async () => ({ raw: [] })) }));
jest.mock('./reportes-por-facturar.facturas-kore', () => ({ traerFacturasRecientes: jest.fn() }));

const CFDI = require('../../../visor/models/CFDI');
const erp = require('../erp/erp-sync.service');
const koreRem = require('../erp/kore-remisiones.service');
const Ficha = require('./FichaEfectivo.model');
const { traerFacturasRecientes } = require('./reportes-por-facturar.facturas-kore');
const fichas = require('./reportes-por-facturar.fichas');

const lean = v => ({ select: () => ({ lean: async () => v }) });
const CANCELADA = { uuid: 'U-CAN', serie: 'A0', folio: '3833', fecha: '2026-12-07T08:48:30Z', total: 15583.6, satStatus: 'Cancelado', erpStatus: 'Cancelado', source: 'ERP', global: false, receptor: { rfc: 'MMT850101DD0', nombre: 'MUNICIPIO' }, documentosRelacionados: [{ Serie: 'A0', Folio: '4704' }] };
const nueva = (extra = {}) => ({ uuid: 'U-NUE', serie: 'A0', folio: '9000', fecha: '2026-12-28T10:00:00Z', total: 15583.6, satStatus: 'Vigente', erpStatus: 'Timbrado', source: 'ERP', global: false, metodoPago: 'PUE', receptor: { rfc: 'MMT850101DD0', nombre: 'MUNICIPIO' }, documentosRelacionados: [{ Serie: 'A0', Folio: '4704' }], ...extra });
const cuenta = (fac = '3833') => ({ serieVenta: 'A0', folioVenta: '4704', serieFactura: 'A0', folioFactura: fac, fechaCreacion: '2026-11-28T01:01:00Z',
  cobros: [{ serieOrigen: 'CPF', folioOrigen: '2178', claveCentro: 'A0', fecha: '2026-12-12T16:37:01Z', monto: -11684.49, formasPago: [{ claveSat: '01', nombre: 'EFECTIVO', monto: 11684.49 }] }] });

// Mongo de mentiras: aplica los filtros que usa el código.
function base(docs) {
  CFDI.find.mockImplementation(q => lean(docs.filter(c => {
    const f = new Date(c.fecha);
    if (q.fecha?.$gte && f < q.fecha.$gte) return false;
    if (q.fecha?.$lte && f > q.fecha.$lte) return false;
    if (q.source && c.source !== q.source) return false;
    if (typeof q.serie === 'string' && c.serie !== q.serie) return false;
    if (typeof q.total === 'number' && c.total !== q.total) return false;
    if (q['receptor.rfc'] && c.receptor?.rfc !== q['receptor.rfc']) return false;
    if (q.$or && !q.$or.some(p => p.serie === c.serie && p.folio === c.folio)) return false;
    if (q['documentosRelacionados.Folio'] && !(c.documentosRelacionados ?? []).some(d => q['documentosRelacionados.Folio'].$in.includes(d.Folio))) return false;
    if (q['cfdiRelacionados.uuids'] && !(c.cfdiRelacionados ?? []).some(r => r.uuids.some(u => q['cfdiRelacionados.uuids'].$in.includes(u)))) return false;
    return true;
  })));
}
// Kore: la cuenta sale en la consulta cuyo rango contiene el cobro.
const kore = (...cuentas) => erp.obtenerDesglosesCobroAlmacenPorCentro.mockImplementation(async ({ fechaDesde, fechaHasta }) =>
  cuentas.filter(c => c.cobros.some(k => new Date(k.fecha) >= new Date(fechaDesde) && new Date(k.fecha) <= new Date(fechaHasta))));
const calcular = dia => fichas.calcularFicha({ rfc: 'X', centroCostoId: 1, fechaInicio: dia, fechaFin: dia });
const guardada = d => Ficha.find.mockImplementation(q => lean(
  (q['detalle.concepto'] ? d.concepto === q['detalle.concepto'] : q['detalle.cobro'].$in.includes(d.cobro)) ? [{ folio: 12003, detalle: [d] }] : []));

beforeEach(() => {
  jest.clearAllMocks();
  Ficha.find.mockImplementation(() => lean([]));
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValue([]);
  traerFacturasRecientes.mockResolvedValue({ dias: [], nuevas: 0, error: null });
  koreRem.infoRemisiones.mockResolvedValue({ info: new Map([['A0|4704', { tipoPago: 'PPD', nombreTipoMovimiento: 'CONSIGNACION', abonos: [] }]]) });
});

test('cancelada y sin otra: renglón FACTURA CANCELADA, no suma y avisa sin bloquear', async () => {
  base([CANCELADA]); kore(cuenta());
  const r = await calcular('2026-12-12');
  expect(r.totales).toMatchObject({ facturaCancelada: 11684.49, consignacionFacturada: 0, efectivoPorFacturar: 0, totalEntregar: 0, efectivoCobrado: 11684.49, pendienteFacturarEfectivo: 11684.49 });
  expect(r.detalle[0]).toMatchObject({ concepto: 'facturaCancelada', remision: 'A0-4704', factura: null, facturaCanceladaFolio: 'A0-3833', facturaCanceladaUuid: 'U-CAN', cliente: 'FELIPE' });
  expect(r.incompleta).toBe(false);
  expect(r.advertencias.join()).toMatch(/FACTURA CANCELADA: la venta A0-4704 .*A0-3833/);
  expect(traerFacturasRecientes).toHaveBeenCalledTimes(1); // se buscó también en lo de ayer y hoy
});

test('cancelada pero facturada en otra el mismo día: suma con la nueva', async () => {
  base([CANCELADA, nueva({ fecha: '2026-12-12T18:00:00Z' })]); kore(cuenta());
  const r = await calcular('2026-12-12');
  expect(r.totales).toMatchObject({ facturaCancelada: 0, totalEntregar: 11684.49 });
  expect(r.detalle[0].factura).toBe('A0-9000');
});

test('facturada en otra después: ese día no suma ni sale como cancelada', async () => {
  base([CANCELADA, nueva()]); kore(cuenta());
  const r = await calcular('2026-12-12');
  expect(r.totales).toMatchObject({ facturaCancelada: 0, efectivoPorFacturar: 11684.49, totalEntregar: 0 });
  expect(r.detalle[0]).toMatchObject({ facturaPosterior: 'A0-9000', facturaPosteriorDia: '2026-12-28' });
});

test('la que sustituye (04) sin remisión también cuenta; una relación 07 no', async () => {
  base([CANCELADA, nueva({ documentosRelacionados: [], cfdiRelacionados: [{ tipoRelacion: '04', uuids: ['u-can'] }] })]); kore(cuenta());
  expect((await calcular('2026-12-12')).detalle[0].facturaPosterior).toBe('A0-9000');
  base([CANCELADA, nueva({ documentosRelacionados: [], cfdiRelacionados: [{ tipoRelacion: '07', uuids: ['u-can'] }] })]);
  const r = await calcular('2026-12-12');
  expect(r.totales.facturaCancelada).toBe(11684.49);
  expect(r.advertencias.join()).toMatch(/mismo importe \(A0-9000\)/);
});

test('otra factura también cancelada, o de otra remisión: sigue como FACTURA CANCELADA', async () => {
  base([CANCELADA, nueva({ satStatus: 'Cancelado', erpStatus: 'Cancelado' }), nueva({ uuid: 'U3', folio: '9001', documentosRelacionados: [{ Serie: 'B0', Folio: '4704' }] })]); kore(cuenta());
  const r = await calcular('2026-12-12');
  expect(r.totales.facturaCancelada).toBe(11684.49);
  expect(r.advertencias.join()).not.toMatch(/mismo importe/);
});

test('"Cancelacion Pendiente" (vigente en el SAT) y factura que NUMO no conoce: como antes, suman', async () => {
  base([{ ...CANCELADA, satStatus: 'Vigente', erpStatus: 'Cancelacion Pendiente' }]); kore(cuenta());
  expect((await calcular('2026-12-12')).totales).toMatchObject({ facturaCancelada: 0, totalEntregar: 11684.49 });
  base([]);
  expect((await calcular('2026-12-12')).totales).toMatchObject({ facturaCancelada: 0, totalEntregar: 11684.49 });
});

test('la factura nueva se baja de Kore al revisar (timbrada hoy)', async () => {
  base([CANCELADA]); kore(cuenta());
  traerFacturasRecientes.mockImplementation(async () => { base([CANCELADA, nueva({ fecha: new Date(Date.now() - 6 * 3600000).toISOString() })]); return { dias: [], nuevas: 1, error: null }; });
  const r = await calcular('2026-12-12');
  expect(r.totales.facturaCancelada).toBe(0);
  expect(r.detalle[0].facturaPosterior).toBe('A0-9000');
});

const RENGLON = { serie: 'A0', dia: '2026-12-12', concepto: 'facturaCancelada', remision: 'A0-4704', cobro: 'CPF-2178', fecha: '2026-12-12T16:37:01Z', importe: 11684.49, facturaCanceladaFolio: 'A0-3833', facturaCanceladaUuid: 'U-CAN' };

test('refacturada a los 5 días: suma ese día una sola vez', async () => {
  base([CANCELADA, nueva({ fecha: '2026-12-17T10:00:00Z' })]); kore(cuenta()); guardada(RENGLON);
  const r = await calcular('2026-12-17');
  expect(r.totales.totalEntregar).toBe(11684.49);
  expect(r.detalle.filter(d => d.cobro === 'CPF-2178')).toHaveLength(1);
  expect(r.detalle[0]).toMatchObject({ factura: 'A0-9000', cobradoEl: '2026-12-12' });
});

test('refacturada a los 16 días (fuera de la ventana de Kore): suma desde la ficha guardada', async () => {
  base([CANCELADA, nueva()]); kore(cuenta()); guardada(RENGLON);
  const r = await calcular('2026-12-28');
  expect(r.totales.totalEntregar).toBe(11684.49);
  expect(r.detalle).toHaveLength(1);
  expect((await calcular('2026-12-27')).cortes).toHaveLength(0);
});

test('refacturada en una GLOBAL y ya sumada en una ficha con la cancelada: no se cuenta dos veces', async () => {
  const g = nueva({ global: true, receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' } });
  base([CANCELADA, g]); kore(); erp.obtenerDesglosesCobroPorFactura.mockResolvedValue([cuenta('9000')]);
  guardada({ ...RENGLON, concepto: 'consignacionFacturada', factura: 'A0-3833' });
  const r = await calcular('2026-12-28');
  expect(r.totales.totalEntregar).toBe(0);
  // Con la ficha ya actualizada (FACTURA CANCELADA) sí suma, una vez.
  guardada(RENGLON);
  const r2 = await calcular('2026-12-28');
  expect(r2.detalle.filter(d => d.cobro === 'CPF-2178')).toHaveLength(1);
  expect(r2.totales.consignacionFacturada).toBe(11684.49);
});

test('Anexo › Actualizar: la cancelada que Kore sigue ligando no cuenta como facturada', async () => {
  base([CANCELADA]); kore(cuenta());
  const r = await fichas.actualizarFacturasDetalle({ rfc: 'X', detalle: [{ ...RENGLON, factura: null }] });
  expect(r).toMatchObject({ nuevas: 0, siguenSinFactura: 1 });
  base([CANCELADA, nueva()]);
  const r2 = await fichas.actualizarFacturasDetalle({ rfc: 'X', detalle: [{ ...RENGLON, factura: null }] });
  expect(r2.detalle[0]).toMatchObject({ factura: 'A0-9000', facturadaDespues: true });
});
