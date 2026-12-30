'use strict';

// Fichas de efectivo (2026-11-04): globales del periodo y efectivo de la caja
// de cada sucursal / día que indican.
jest.mock('../../../visor/models/CFDI', () => ({ find: jest.fn() }));
jest.mock('../centros-costo/centros-costo.service', () => ({ resolveBySerieMap: jest.fn() }));
jest.mock('../erp/erp-sync.service', () => ({ obtenerDesglosesCobroAlmacenPorCentro: jest.fn(), obtenerDesglosesSalidasCajaPorAlmacen: jest.fn(), obtenerDesglosesCobroPorFactura: jest.fn(async () => []), obtenerCuentaTicket: jest.fn(async () => null), obtenerSaldosFavorPorCentro: jest.fn(async () => []), obtenerSaldosFavor: jest.fn(async () => []), obtenerDesglosesCobroAlmacen: jest.fn(async () => []) }));
jest.mock('../banks/BankMovement.model', () => ({ distinct: jest.fn() }));
jest.mock('../banks/repositories/bank-config.repository', () => ({ findAllAsMap: jest.fn() }));
jest.mock('../erp/KoreRemision.model', () => ({ find: jest.fn(() => ({ select: () => ({ lean: async () => [{ serie: 'C0', folio: '2', nombre: 'JUAN PEREZ' }] }) })) }));
jest.mock('../erp/kore-remisiones.service', () => ({ infoRemisiones: jest.fn() }));
jest.mock('./FichaEfectivo.model', () => ({ find: jest.fn(() => ({ select: () => ({ lean: async () => [] }) })) }));
jest.mock('./reportes-por-facturar.fichas-guardadas', () => ({ cajasYaGuardadas: jest.fn(async () => []) }));
jest.mock('./VentaQuitadaFicha.model', () => ({ find: jest.fn(() => ({ lean: async () => [], sort: () => ({ lean: async () => [] }) })), insertMany: jest.fn(async () => []), updateMany: jest.fn(async () => ({})), deleteMany: jest.fn(async () => ({})) }));
jest.mock('../erp/kore-caja.service', () => ({ buscarTransferenciasCajas: jest.fn(async () => ({ raw: [] })) }));
jest.mock('./reportes-por-facturar.facturas-kore', () => ({ traerFacturasRecientes: jest.fn(async () => ({ dias: [], nuevas: 0, error: null })) }));

const CFDI = require('../../../visor/models/CFDI');
const centros = require('../centros-costo/centros-costo.service');
const erp = require('../erp/erp-sync.service');
const koreRem = require('../erp/kore-remisiones.service');
const fichas = require('./reportes-por-facturar.fichas');

const lean = v => ({ select: () => ({ lean: async () => v }) });
const EF = m => ({ claveSat: '01', nombre: 'EFECTIVO', monto: m });
// 31-oct 12:00 MX
const cobro = (serieOrigen, monto, formasPago, extra = {}) => ({ serieOrigen, folioOrigen: '1', claveCentro: 'C0', fecha: '2026-10-31T18:00:00Z', monto: -monto, formasPago, ...extra });
const salida = (abreviatura, montoRetirado, fecha = '2026-10-31T20:00:00Z', extra = {}) => ({ fecha, tipoMovimiento: { abreviatura }, montoRetirado, ...extra });
// Uso del saldo a favor que generó una devolución / cancelación, retirado en efectivo (RETD) — 2026-12-14.
const sfRetd = ({ venta, factura = null, origen = 'CAC-1', abo = '9', monto, fecha = '2026-10-31T20:00:00Z' }) => ({
  serieVenta: venta.split('-')[0], folioVenta: venta.split('-')[1],
  serieFactura: factura ? factura.split('-')[0] : null, folioFactura: factura ? factura.split('-')[1] : null,
  saldosFavorGenerados: [{ serieOrigen: origen.split('-')[0], folioOrigen: origen.split('-')[1], monto, fecha,
    usos: [{ tipo: 'COBRO', serieVenta: 'ABO', folioVenta: abo, montoUsado: monto, fecha }] }] });

beforeEach(() => {
  jest.clearAllMocks();
  centros.resolveBySerieMap.mockResolvedValue({ A0: { id: 1, sucursal: 'CEDIS' }, C0: { id: 3, sucursal: 'CONSTRUCASA' } });
  koreRem.infoRemisiones.mockResolvedValue({ info: new Map() });
});

test('listarGlobales: solo vigentes, una por UUID (manda la ERP), ordenadas', async () => {
  CFDI.find.mockReturnValue(lean([
    { uuid: 'b', serie: 'C0', folio: '20', fecha: '2026-11-01T18:00:00Z', total: 50, receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'SAT' },
    { uuid: 'B', serie: 'C0', folio: '20', fecha: '2026-11-01T18:00:00Z', total: 50, receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP' },
    { uuid: 'a', serie: 'C0', folio: '10', fecha: '2026-10-31T18:00:00Z', total: 100, receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP' },
    { uuid: 'c', serie: 'C0', folio: '30', fecha: '2026-10-31T18:00:00Z', total: 70, receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP', satStatus: 'Cancelado' },
    // RFC genérico con nombre del cliente y sin InformacionGlobal: NO es global (2026-11-26).
    { uuid: 'd', serie: 'C0', folio: '40', fecha: '2026-10-31T18:00:00Z', total: 9, receptor: { rfc: 'XAXX010101000', nombre: 'ABRAHAM PACHECO' }, source: 'ERP' },
  ]));
  const r = await fichas.listarGlobales({ rfc: 'CCO011113663', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-11-01' });
  expect(CFDI.find.mock.calls[0][0]).toMatchObject({ 'receptor.rfc': 'XAXX010101000', serie: { $in: ['C0'] }, tipoDeComprobante: 'I' });
  expect(r.sucursal).toBe('CONSTRUCASA');
  expect(r.globales.map(g => [g.folio, g.dia, g.total])).toEqual([['10', '2026-10-31', 100], ['20', '2026-11-01', 50]]);
});

test('listarGlobales valida el rango', async () => {
  await expect(fichas.listarGlobales({ rfc: 'X', fechaInicio: '2026-10-01', fechaFin: '2026-11-15' })).rejects.toThrow(/31 días/);
});

test('calcularFicha: efectivo de la caja del día por concepto, menos devoluciones y faltante', async () => {
  // Facturas del detalle: C0-1 es la global (público en general).
  CFDI.find.mockReturnValue(lean([{ uuid: 'G1', serie: 'C0', folio: '1', receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP' }]));
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
    { serieVenta: 'C0', folioVenta: '1', serieFactura: 'C0', folioFactura: '1', cobros: [
      cobro('CBT', 1000, [EF(1000)]),                                                      // facturado
      cobro('CBT', 100, [EF(100), { claveSat: '04', nombre: 'TARJETA DE CREDITO', monto: 100 }]), // mixto que excede → 50
      cobro('CBT', 500, [{ claveSat: '28', nombre: 'TARJETA DE DEBITO', monto: 500 }]),    // no va
      cobro('CBT', 50.78, [{ claveSat: '01', nombre: 'PUNTOS', monto: 50.78 }]),           // puntos: no es efectivo
      cobro('CFC', 300, [EF(300)]),                                                        // cobranza
      cobro('ABO', 150, [EF(150)]),                                                        // abono
      cobro('MIS', 40, [EF(40)]),                                                          // venta miscelánea
      cobro('APA', 80, [EF(5), { claveSat: '30', nombre: 'SALDO A FAVOR', monto: 80 }]),  // fuera
      cobro('CBT', 70, [{ claveSat: '30', nombre: 'SALDO A FAVOR', monto: 70 }]),          // informativo
      cobro('CPF', 400, [{ claveSat: '01', nombre: 'DEPOSITO EN EFECTIVO', monto: 400 }]), // informativo
      cobro('CBT', 999, [EF(999)], { claveCentro: 'A0' }),                                 // otra caja
      cobro('CBT', 888, [EF(888)], { fecha: '2026-11-01T07:00:00Z' }),                     // 1-nov 01:00 MX
    ] },
    { serieVenta: 'C0', folioVenta: '2', serieFactura: null, cobros: [cobro('CBT', 170.39, [EF(170.39)])] },  // por facturar
  ]);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([
    salida('RETD', 20.78, undefined, { serieOrigen: 'ABO', folioOrigen: '9' }), salida('RETEF', 100), salida('RPF', 0.55), salida('ST', 50000), salida('CIC', 100000),
    salida('PG', 25), salida('PV', 10),
  ]);
  // El RETD es de una venta con factura (C0-1): se resta como siempre.
  erp.obtenerSaldosFavorPorCentro.mockResolvedValueOnce([sfRetd({ venta: 'C0-1', factura: 'C0-1', monto: 20.78 })]);
  // C0-1 es una venta PPD facturada: su cobranza y su abono van a "Cobranza facturado" (2026-11-25).
  koreRem.infoRemisiones.mockResolvedValue({ info: new Map([['C0|1', { tipoPago: 'PPD', nombreTipoMovimiento: 'FACTURADO' }]]) });

  const r = await fichas.calcularFicha({ rfc: 'CCO011113663', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
  // Del día + los 15 días anteriores (otras sucursales facturadas hoy, 2026-11-27).
  expect(erp.obtenerDesglosesCobroAlmacenPorCentro).toHaveBeenCalledTimes(2);
  expect(erp.obtenerDesglosesCobroAlmacenPorCentro.mock.calls[0][0]).toMatchObject({ centro: 'C0', fechaDesde: '2026-10-31T06:00:00.000Z', fechaHasta: '2026-11-01T05:59:59.999Z' });
  expect(erp.obtenerDesglosesCobroAlmacenPorCentro.mock.calls[1][0]).toMatchObject({ centro: 'C0', fechaDesde: '2026-10-16T06:00:00.000Z', fechaHasta: '2026-10-31T05:59:59.999Z' });
  expect(r.cortes).toHaveLength(1);
  expect(r.cortes[0]).toMatchObject({
    serie: 'C0', dia: '2026-10-31', sucursal: 'CONSTRUCASA',
    efectivoFacturado: 1050, efectivoPorFacturar: 170.39, miscelaneaEfectivo: 40, cobranzaEfectivo: 450, abonosEfectivo: 0,
    devoluciones: 20.78, retiroEfectivo: 100, faltante: 0.55, depositoEfectivo: 400, saldoFavor: 70,
    // Sin factura (170.39) ya NO suma (2026-11-25); el retiro de efectivo (100) ya NO resta (2026-11-26).
    // 2026-12-17: devoluciones (20.78), gastos (25), viáticos (10) y faltante (0.55) ya NO restan (leyenda).
    pagoGastos: 25, pagoViaticos: 10,
    totalEntregar: 1540,
  });
  expect(r.totales.totalEntregar).toBe(1540);
  expect(r.retiroEfectivoInformativo).toBe(true);
  expect(r.salidasInformativas).toBe(true);
  expect(r.sucursal).toBe('CONSTRUCASA');
  expect(r.advertencias).toBeNull();
  expect(r.incompleta).toBe(false);
  // Rastro: el detalle suma lo mismo que el total y cada cobro trae remisión / factura / global.
  expect(Math.round(r.detalle.filter(d => fichas.ENTRADAS.includes(d.concepto)).reduce((s, d) => s + d.importe, 0) * 100) / 100).toBe(1540);
  // Lo sin factura va al final del anexo.
  expect(r.detalle[r.detalle.length - 1]).toMatchObject({ concepto: 'efectivoPorFacturar', remision: 'C0-2' });
  expect(r.detalle.find(d => d.concepto === 'miscelaneaEfectivo')).toMatchObject({ cobro: 'MIS-1', importe: 40 });
  const porFacturar = r.detalle.find(d => d.concepto === 'efectivoPorFacturar');
  expect(porFacturar).toMatchObject({ remision: 'C0-2', factura: null, cliente: 'JUAN PEREZ', importe: 170.39 });
  const facturado = r.detalle.find(d => d.concepto === 'efectivoFacturado');
  expect(facturado).toMatchObject({ remision: 'C0-1', factura: 'C0-1', facturaUuid: 'G1', esGlobal: true });
  expect(r.detalle.find(d => d.concepto === 'devoluciones')).toMatchObject({ importe: -20.78, remision: 'C0-1', factura: 'C0-1', devolucionDe: 'CAC-1' });
  // RETIRO DE EFECTIVO (RETEF) va en el detalle como informativo (2026-11-26); ST y CIC no salen.
  expect(r.detalle.find(d => d.concepto === 'retiroEfectivo')).toMatchObject({ importe: -100 });
  expect(r.detalle.some(d => d.concepto === 'depositoEfectivo' || d.concepto === 'saldoFavor')).toBe(false);
});

test('calcularFicha: rango de varios días — una caja por día, días sin efectivo no salen', async () => {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockImplementation(async ({ fechaDesde }) =>
    fechaDesde.startsWith('2026-11-01') ? [{ serieFactura: null, cobros: [cobro('CBT', 100, [EF(100)], { fecha: '2026-11-01T18:00:00Z' })] }] : []);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  CFDI.find.mockReturnValue(lean([]));
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-11-02' });
  expect(erp.obtenerDesglosesCobroAlmacenPorCentro).toHaveBeenCalledTimes(6); // día + 15 días anteriores, por día
  expect(r.cortes.map(c => [c.dia, c.totalEntregar])).toEqual([['2026-11-01', 0]]);
  expect(r.totales.efectivoPorFacturar).toBe(100);
});

test('calcularFicha: cobro de otra sucursal en esta caja un día anterior, global timbrada hoy → suma hoy sin ficha guardada (I0-261100386, 2026-11-27)', async () => {
  // Global I0-9 de PROMOTORIA timbrada el 1-nov; el cobro fue en la caja C0 el 31-oct.
  CFDI.find.mockReturnValue(lean([{ uuid: 'G9', serie: 'I0', folio: '9', fecha: '2026-11-01T12:00:00Z', receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP' }]));
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockImplementation(async ({ fechaDesde }) =>
    (fechaDesde.startsWith('2026-11-01') ? [] : [{ cuentaId: 'k1', serieVenta: 'I0', folioVenta: '386', serieFactura: 'I0', folioFactura: '9',
      cobros: [cobro('CPF', 4143.21, [EF(4143.21)])] }]));
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-11-01', fechaFin: '2026-11-01' });
  expect(r.totales.cobroOtraSucursal).toBe(4143.21);
  expect(r.detalle.find(d => d.remision === 'I0-386')).toMatchObject({ concepto: 'cobroOtraSucursal', factura: 'I0-9', cobradoEl: '2026-10-31', importe: 4143.21 });
});

test('calcularFicha: devolución antes de timbrar la global → facturado = cobrado − devolución; saldo a favor aplicado va a la otra remisión (I0-261100351, 2026-11-27)', async () => {
  // Global I0-9 timbrada el 31-oct 18:00 MX (ERP = UTC real).
  CFDI.find.mockReturnValue(lean([{ uuid: 'G9', serie: 'I0', folio: '9', fecha: '2026-10-31T18:00:00Z', receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP', timbreFiscalDigital: { fechaTimbrado: '2026-11-01T00:00:00Z' } }]));
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockImplementation(async ({ fechaDesde }) => (fechaDesde.startsWith('2026-10-31') ? [
    { cuentaId: 'a', serieVenta: 'I0', folioVenta: '351', serieFactura: 'I0', folioFactura: '9', cobros: [cobro('CPF', 258.38, [EF(258.38)], { folioOrigen: '3251', fecha: '2026-10-31T15:44:00Z' })] },
    { cuentaId: 'b', serieVenta: 'I0', folioVenta: '364', serieFactura: 'I0', folioFactura: '9', cobros: [cobro('CPF', 42.87, [{ claveSat: '30', nombre: 'SALDO A FAVOR', monto: 42.87 }], { folioOrigen: '3279', fecha: '2026-10-31T17:41:00Z' })] },
  ] : []));
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  koreRem.infoRemisiones.mockResolvedValue({ info: new Map([['I0|351', { nombreTipoMovimiento: 'CONSIGNACION', abonos: [
    { fecha: '2026-10-31T15:44:00Z', movimiento: 'CPF-3251', forma: 'EFECTIVO', importe: 258.38, saldoAnterior: 258.38, saldo: 0 },
    { fecha: '2026-10-31T17:35:00Z', movimiento: 'RET-5283', origen: 'DEV-059736', forma: null, importe: 166.41, saldoAnterior: 0, saldo: -166.41 },
    { fecha: '2026-10-31T17:41:00Z', movimiento: 'APA-950', forma: 'SALDO A FAVOR', importe: -42.87, saldoAnterior: -166.41, saldo: -123.54 },
  ] }]]) });
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
  expect(r.totales.cobroOtraSucursal).toBe(134.84);
  expect(r.totales.saldoFavorDevolucion).toBe(123.54);
  expect(r.totales.bonificacionGlobal).toBe(0);
  expect(r.detalle.find(d => d.remision === 'I0-351')).toMatchObject({ importe: 215.51, facturado: 91.97, devolucion: 166.41, saldoFavorPendiente: 123.54 });
  expect(r.detalle.find(d => d.saldoFavorDe === 'I0-351')).toMatchObject({ remision: 'I0-364', factura: 'I0-9', cobro: 'APA-950', importe: 42.87, facturado: 42.87 });
});

test('calcularFicha: saldo a favor de la devolución aplicado a una remisión que no está en la caja → informativo, no suma', async () => {
  CFDI.find.mockReturnValue(lean([{ uuid: 'G9', serie: 'I0', folio: '9', fecha: '2026-10-31T18:00:00Z', receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP', timbreFiscalDigital: { fechaTimbrado: '2026-11-01T00:00:00Z' } }]));
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockImplementation(async ({ fechaDesde }) => (fechaDesde.startsWith('2026-10-31') ? [
    { cuentaId: 'a', serieVenta: 'I0', folioVenta: '351', serieFactura: 'I0', folioFactura: '9', cobros: [cobro('CPF', 258.38, [EF(258.38)], { folioOrigen: '3251', fecha: '2026-10-31T15:44:00Z' })] },
  ] : []));
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  koreRem.infoRemisiones.mockResolvedValue({ info: new Map([['I0|351', { nombreTipoMovimiento: 'CONSIGNACION', abonos: [
    { fecha: '2026-10-31T15:44:00Z', movimiento: 'CPF-3251', forma: 'EFECTIVO', importe: 258.38, saldoAnterior: 258.38, saldo: 0 },
    { fecha: '2026-10-31T17:35:00Z', movimiento: 'RET-5283', origen: 'DEV-059736', forma: null, importe: 166.41, saldoAnterior: 0, saldo: -166.41 },
    { fecha: '2026-10-31T17:41:00Z', movimiento: 'APA-950', forma: 'SALDO A FAVOR', importe: -42.87, saldoAnterior: -166.41, saldo: -123.54 },
    // Devolución DESPUÉS del timbrado (nota de crédito): no cambia lo facturado.
    { fecha: '2026-11-01T02:00:00Z', movimiento: 'RET-9999', origen: 'DEV-1', forma: null, importe: 50, saldoAnterior: -123.54, saldo: -173.54 },
  ] }]]) });
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
  expect(r.totales.cobroOtraSucursal).toBe(91.97);
  expect(r.totales.saldoFavorDevolucion).toBe(166.41);
  expect(r.detalle.find(d => d.remision === 'I0-351')).toMatchObject({ importe: 258.38, facturado: 91.97, devolucion: 166.41, saldoFavorPendiente: 166.41 });
  expect(r.detalle.some(d => d.saldoFavorDe)).toBe(false);
  expect(r.advertencias.join(' ')).toMatch(/APA-950/);
});

test('calcularFicha: Kore sin respuesta → se omite esa caja con advertencia', async () => {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockRejectedValue(new Error('429'));
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  const r = await fichas.calcularFicha({ rfc: 'CCO011113663', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
  expect(r.cortes).toEqual([]);
  expect(r.incompleta).toBe(true);
  expect(r.advertencias[0]).toMatch(/no respondió la caja C0 del 2026-10-31/);
});

test('calcularFicha sin sucursal o con rango largo → 400', async () => {
  await expect(fichas.calcularFicha({ rfc: 'X', fechaInicio: '2026-10-31' })).rejects.toThrow(/sucursal/);
  await expect(fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-01', fechaFin: '2026-11-15' })).rejects.toThrow(/10 días/);
  await expect(fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-01', fechaFin: '2026-10-11' })).rejects.toThrow(/10 días/);
});

test('listarBancos: los de Bancos (movimientos + configuración) con su cuenta', async () => {
  const BankMovement = require('../banks/BankMovement.model');
  const repo = require('../banks/repositories/bank-config.repository');
  BankMovement.distinct.mockResolvedValue(['BBVA', 'Banorte']);
  repo.findAllAsMap.mockResolvedValue(new Map([['Banorte', { numeroCuenta: '0123' }], ['Azteca', { numeroCuenta: null }]]));
  expect(await fichas.listarBancos()).toEqual([
    { banco: 'Azteca', numeroCuenta: null }, { banco: 'Banorte', numeroCuenta: '0123' }, { banco: 'BBVA', numeroCuenta: null },
  ]);
});

test('Anexo › Actualizar: pone la factura que ya tiene la remisión (sin caché), sin tocar importes ni conceptos', async () => {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
    { serieVenta: 'C0', folioVenta: '2', serieFactura: 'C0', folioFactura: '900' },
    { serieVenta: 'C0', folioVenta: '3' }, // sigue sin factura
  ]);
  CFDI.find.mockReturnValue(lean([{ uuid: 'U9', serie: 'C0', folio: '900', receptor: { rfc: 'XAXX010101000' }, global: true, source: 'ERP' }]));
  const detalle = [
    { dia: '2026-10-31', serie: 'C0', concepto: 'efectivoPorFacturar', remision: 'C0-2', factura: null, importe: 100 },
    { dia: '2026-10-31', serie: 'C0', concepto: 'efectivoPorFacturar', remision: 'C0-3', factura: null, importe: 50 },
    { dia: '2026-10-31', serie: 'C0', concepto: 'efectivoFacturado', remision: 'C0-1', factura: 'C0-800', importe: 10 },
  ];
  const r = await fichas.actualizarFacturasDetalle({ rfc: 'R', detalle });
  expect(erp.obtenerDesglosesCobroAlmacenPorCentro).toHaveBeenCalledTimes(1);
  expect(erp.obtenerDesglosesCobroAlmacenPorCentro.mock.calls[0][0]).toMatchObject({ centro: 'C0', sinCache: true });
  expect(r.nuevas).toBe(1);
  expect(r.siguenSinFactura).toBe(1);
  expect(detalle[0]).toMatchObject({ factura: 'C0-900', facturadaDespues: true, esGlobal: true, concepto: 'efectivoPorFacturar', importe: 100 });
  expect(detalle[1].factura).toBeNull();
});

test('Anexo › Actualizar: si Kore falla, avisa y no cambia nada', async () => {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockRejectedValue(new Error('429'));
  const detalle = [{ dia: '2026-10-31', serie: 'C0', concepto: 'efectivoPorFacturar', remision: 'C0-2', factura: null, importe: 100 }];
  const r = await fichas.actualizarFacturasDetalle({ rfc: 'R', detalle });
  expect(r.nuevas).toBe(0);
  expect(r.advertencias[0]).toMatch(/C0 del 2026-10-31/);
  expect(detalle[0].factura).toBeNull();
});

test('calcularFicha: cobros y abonos de remisiones de OTRA sucursal van en su propio renglón (2026-11-06)', async () => {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
    { serieVenta: 'A0', folioVenta: '5411', serieFactura: null, cobros: [cobro('CPF', 6737.09, [EF(6737.09)])] },
    { serieVenta: 'A0', folioVenta: '4991', serieFactura: 'A0', folioFactura: '14603', cobros: [cobro('ABO', 2725.73, [EF(2725.73)])] },
    { serieVenta: 'C0', folioVenta: '9', serieFactura: 'C0', folioFactura: '9', cobros: [cobro('CBT', 100, [EF(100)])] },
  ]);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  CFDI.find.mockReturnValue(lean([]));
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
  // 2026-11-26: la de otra sucursal SIN factura (A0-5411) ya no suma: va al anexo hasta que se facture.
  expect(r.totales).toMatchObject({ cobroOtraSucursal: 2725.73, cobroOtraSucursalSinFactura: 6737.09, efectivoPorFacturar: 0, abonosEfectivo: 0, efectivoFacturado: 100, totalEntregar: 2825.73 });
  expect(r.detalle.filter(d => d.concepto === 'cobroOtraSucursal').map(d => d.remision)).toEqual(['A0-4991']);
  expect(r.detalle.find(d => d.remision === 'A0-5411')).toMatchObject({ concepto: 'cobroOtraSucursalSinFactura', factura: null });
});

describe('2026-11-25: renglones por tipo de venta (consignación / PPD / contado / abono)', () => {
  const MOV = (movimiento, saldoAnterior, saldo, fecha, forma = 'EFECTIVO') => ({ movimiento, forma, saldoAnterior, saldo, fecha });
  beforeEach(() => {
    erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
    CFDI.find.mockReturnValue(lean([]));
  });

  test('consignación facturada / sin factura, PPD facturada, contado liquidado (con BON) y abono con saldo', async () => {
    const cta = (folio, factura, origen, monto) => ({
      serieVenta: 'C0', folioVenta: folio, serieFactura: factura ? 'C0' : null, folioFactura: factura, fechaCreacion: '2026-10-01T00:00:00Z',
      cobros: [cobro(origen, monto, [EF(monto)], { folioOrigen: folio })],
    });
    erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
      cta('10', '900', 'CPF', 1000), cta('11', null, 'CPF', 200), cta('12', '901', 'ABO', 300), cta('13', '902', 'ABO', 96), cta('14', '903', 'ABO', 50),
      cta('15', null, 'ABO', 70),
    ]);
    const PUE = { tipoPago: 'PUE', nombreTipoMovimiento: 'FACTURADO' };
    koreRem.infoRemisiones.mockImplementation(async ({ necesitaSaldo }) => ({ info: new Map([
      ['C0|10', { tipoPago: 'PPD', nombreTipoMovimiento: 'CONSIGNACION' }],
      // Consignación sin factura: saldo fresco para separar el anexo (2026-11-26).
      ['C0|11', necesitaSaldo ? { tipoPago: 'PPD', nombreTipoMovimiento: 'CONSIGNACION', abonos: [MOV('CPF-11', 200, 0, '2026-10-31T18:00:00Z')] } : { tipoPago: 'PPD', nombreTipoMovimiento: 'CONSIGNACION' }],
      ['C0|15', necesitaSaldo ? { tipoPago: 'PPD', nombreTipoMovimiento: 'CONSIGNACION', abonos: [MOV('ABO-15', 100, 30, '2026-10-31T18:00:00Z')] } : { tipoPago: 'PPD', nombreTipoMovimiento: 'CONSIGNACION' }],
      ['C0|12', { tipoPago: 'PPD', nombreTipoMovimiento: 'FACTURADO' }],
      // Contado: el saldo solo se pide fresco (necesitaSaldo).
      ['C0|13', necesitaSaldo ? { ...PUE, abonos: [MOV('ABO-13', 100, 4, '2026-10-31T18:00:00Z'), MOV('RET-1', 4, 0, '2026-10-31T18:00:02Z', null)] } : PUE],
      ['C0|14', necesitaSaldo ? { ...PUE, abonos: [MOV('ABO-14', 80, 30, '2026-10-31T18:00:00Z')] } : PUE],
    ]) }));
    const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
    expect(r.totales).toMatchObject({
      consignacionFacturada: 1000, efectivoPorFacturar: 270, cobranzaEfectivo: 300, efectivoFacturado: 96, abonosEfectivo: 50,
      totalEntregar: 1446,
    });
    expect(r.incompleta).toBe(false);
    // Saldo fresco: contado y consignación sin factura.
    const fresca = koreRem.infoRemisiones.mock.calls.find(c => c[0].necesitaSaldo);
    expect(fresca[0].remisiones.map(x => x.folio).sort()).toEqual(['11', '13', '14', '15']);
    expect(r.detalle.find(d => d.remision === 'C0-14')).toMatchObject({ concepto: 'abonosEfectivo', saldoDespues: 30, tipoVenta: 'PUE FACTURADO' });
    expect(r.detalle.find(d => d.remision === 'C0-11')).toMatchObject({ concepto: 'efectivoPorFacturar', saldoDespues: 0 });
    expect(r.detalle.find(d => d.remision === 'C0-15')).toMatchObject({ concepto: 'efectivoPorFacturar', saldoDespues: 30 });
  });

  test('sin tipo de venta de Kore → como antes y la ficha queda incompleta (no se puede guardar)', async () => {
    erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
      { serieVenta: 'C0', folioVenta: '20', serieFactura: 'C0', folioFactura: '9', cobros: [cobro('CPF', 10, [EF(10)])] },
    ]);
    const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
    expect(r.totales.cobranzaEfectivo).toBe(10);
    expect(r.incompleta).toBe(true);
    expect(r.advertencias[0]).toMatch(/tipo de venta/);
  });
});

// 2026-11-26 (pedido del usuario): cobrado sin factura el 31-oct y amparado por la global
// C0-G2 del 1-nov → el 31 va como sin factura (no suma) y el 1-nov suma como consignación facturada.
describe('cobro sin factura que ampara una global de un día posterior', () => {
  const GLOBAL = { uuid: 'G2', serie: 'C0', folio: 'G2', fecha: '2026-11-01T20:00:00Z', receptor: { rfc: 'XAXX010101000' }, informacionGlobal: { periodicidad: '01' }, global: true, source: 'ERP' };
  const cuenta = { serieVenta: 'C0', folioVenta: '30', serieFactura: 'C0', folioFactura: 'G2', fechaCreacion: '2026-10-01T00:00:00Z',
    cobros: [cobro('CPF', 500, [EF(500)], { folioOrigen: '30' })] };
  beforeEach(() => {
    erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
    CFDI.find.mockImplementation(q => lean(q.fecha ? (q.fecha.$gte <= new Date(GLOBAL.fecha) && new Date(GLOBAL.fecha) <= q.fecha.$lte ? [GLOBAL] : []) : [GLOBAL]));
    koreRem.infoRemisiones.mockImplementation(async ({ necesitaSaldo }) => ({ info: new Map([
      ['C0|30', { tipoPago: 'PPD', nombreTipoMovimiento: 'CONSIGNACION', ...(necesitaSaldo ? { abonos: [{ movimiento: 'CPF-30', forma: 'EFECTIVO', importe: 500, saldoAnterior: 500, saldo: 0, fecha: '2026-10-31T18:00:00Z' },
        // BN que Kore aplica al timbrar la global (20%): la factura sale por 400.
        { movimiento: 'RET-9', origen: 'BN-1', forma: null, importe: 100, saldoAnterior: 0, saldo: -100, fecha: '2026-11-01T20:00:00Z' }] } : {}) }],
    ]) }));
  });

  test('día del cobro: sin factura (no suma) con la global posterior anotada', async () => {
    erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([cuenta]);
    const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
    expect(r.totales).toMatchObject({ consignacionFacturada: 0, efectivoPorFacturar: 500, totalEntregar: 0, efectivoCobrado: 500, recibidoMostrador: 500, recibidoCobranza: 0, recibidoOtrasSucursales: 0 });
    expect(r.detalle[0]).toMatchObject({ concepto: 'efectivoPorFacturar', factura: null, facturaPosterior: 'C0-G2', facturaPosteriorDia: '2026-11-01', saldoDespues: 0, recibi: 'recibidoMostrador' });
  });

  test('día de la global: suma como consignación facturada con el día del cobro', async () => {
    erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([]);
    erp.obtenerDesglosesCobroPorFactura.mockResolvedValue([cuenta]);
    const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-11-01', fechaFin: '2026-11-01' });
    expect(erp.obtenerDesglosesCobroPorFactura).toHaveBeenCalledWith(expect.objectContaining({ serieFactura: 'C0', folioFactura: 'G2' }));
    // Suma lo facturado (cobrado − BN de la global); la BN queda como informativo.
    expect(r.totales).toMatchObject({ consignacionFacturada: 400, bonificacionGlobal: 100, efectivoPorFacturar: 0, totalEntregar: 400, efectivoCobrado: 0, recibidoMostrador: 0, recibidoDiasAnteriores: 500 });
    expect(r.detalle[0]).toMatchObject({ dia: '2026-11-01', concepto: 'consignacionFacturada', factura: 'C0-G2', cobradoEl: '2026-10-31', importe: 500, facturado: 400 });
  });
});

// 2026-12-28 (pedido del usuario; ficha CEDIS 12017, ELSA HERNANDEZ ARANGO A0-261203972): abono de una venta sin
// factura que quedó debiendo → pendiente de facturar (no suma) y suma el día en que se facture, una sola vez.
describe('abono sin factura con saldo pendiente', () => {
  const GLOBAL = { uuid: 'G3', serie: 'C0', folio: 'G3', fecha: '2026-11-01T20:00:00Z', receptor: { rfc: 'XAXX010101000' }, informacionGlobal: { periodicidad: '01' }, global: true, source: 'ERP' };
  const cta = factura => ({ serieVenta: 'C0', folioVenta: '3972', serieFactura: factura ? 'C0' : null, folioFactura: factura, fechaCreacion: '2026-10-30T00:00:00Z',
    cobros: [cobro('ABO', 1795.12, [EF(1795.12)], { folioOrigen: '4055' })] });
  const ficha = dia => fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: dia, fechaFin: dia });
  beforeEach(() => {
    erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
    erp.obtenerDesglosesCobroPorFactura.mockResolvedValue([cta('G3')]);
    CFDI.find.mockImplementation(q => lean(q.fecha ? (q.fecha.$gte <= new Date(GLOBAL.fecha) && new Date(GLOBAL.fecha) <= q.fecha.$lte ? [GLOBAL] : []) : [GLOBAL]));
    koreRem.infoRemisiones.mockResolvedValue({ info: new Map([['C0|3972', { tipoPago: 'PUE', nombreTipoMovimiento: 'PAGO CONTRA ENTREGA',
      abonos: [{ movimiento: 'ABO-4055', forma: 'EFECTIVO', importe: 1795.12, saldoAnterior: 2164.21, saldo: 369.09, fecha: '2026-10-31T18:00:00Z' }] }]]) });
  });

  test.each([['sin factura', null], ['facturada otro día', 'G3']])('día del cobro, %s: no suma y conserva el saldo', async (_n, factura) => {
    erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([cta(factura)]);
    const r = await ficha('2026-10-31');
    expect(r.totales).toMatchObject({ abonosEfectivo: 0, efectivoPorFacturar: 1795.12, totalEntregar: 0, efectivoCobrado: 1795.12 });
    expect(r.detalle[0]).toMatchObject({ concepto: 'efectivoPorFacturar', saldoDespues: 369.09, factura: null });
  });

  test('día de la factura: suma con el día del cobro', async () => {
    erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([]);
    const r = await ficha('2026-11-01');
    expect(r.totales).toMatchObject({ consignacionFacturada: 1795.12, totalEntregar: 1795.12 });
    expect(r.detalle[0]).toMatchObject({ factura: 'C0-G3', cobradoEl: '2026-10-31' });
  });

  test('día de la factura: si ya sumó como abono en una ficha guardada, no se repite y avisa', async () => {
    erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([]);
    require('./FichaEfectivo.model').find.mockImplementation(q => lean(q['detalle.cobro']?.$in.includes('ABO-4055')
      ? [{ folio: 12017, detalle: [{ dia: '2026-10-31', serie: 'C0', concepto: 'abonosEfectivo', cobro: 'ABO-4055', factura: null }] }] : []));
    const r = await ficha('2026-11-01');
    expect(r.totales.totalEntregar).toBe(0);
    expect(JSON.stringify(r)).toMatch(/ABO-4055[^"]*ya sumó en la ficha 12017/);
  });
});

// 2026-11-26: cobro de otra sucursal sin factura (ficha guardada del 31-oct) que se facturó el
// 1-nov con una global con BN → la ficha del 1-nov de ESTA caja lo suma por lo facturado.
afterEach(() => require('./FichaEfectivo.model').find.mockImplementation(() => ({ select: () => ({ lean: async () => [] }) })));
test('cobro de otra sucursal sin factura suma el día de su factura en la caja donde se cobró', async () => {
  const FichaEfectivo = require('./FichaEfectivo.model');
  // Por filtro y no por orden: la ficha también busca las guardadas con factura cancelada (2026-12-28).
  FichaEfectivo.find.mockImplementation(q => ({ select: () => ({ lean: async () => q['detalle.concepto'] !== 'cobroOtraSucursalSinFactura' ? [] : [{ detalle: [
    { dia: '2026-10-31', serie: 'C0', concepto: 'cobroOtraSucursalSinFactura', remision: 'E0-7', cobro: 'CCE-1', fecha: '2026-10-31T18:00:00Z', importe: 500, remisionCreada: '2026-10-30T18:00:00Z' },
  ] }] }) }));
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([]);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  erp.obtenerCuentaTicket.mockResolvedValueOnce({ factura: 'E0-G9', abonos: [
    { movimiento: 'CCE-1', forma: 'EFECTIVO', importe: 500 }, { movimiento: 'RET-1', origen: 'BN-1', forma: null, importe: 100 } ] });
  CFDI.find.mockImplementation(q => lean(q.$or ? [{ uuid: 'U9', serie: 'E0', folio: 'G9', fecha: '2026-11-01T18:00:00Z', receptor: { rfc: 'XAXX010101000' }, global: true, source: 'ERP' }] : []));
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-11-01', fechaFin: '2026-11-01' });
  expect(r.totales).toMatchObject({ cobroOtraSucursal: 400, bonificacionGlobal: 100, totalEntregar: 400, recibidoDiasAnteriores: 500 });
  expect(r.detalle[0]).toMatchObject({ concepto: 'cobroOtraSucursal', remision: 'E0-7', factura: 'E0-G9', cobradoEl: '2026-10-31', importe: 500, facturado: 400 });
});

// 2026-11-26: contra entrega (CCE) de otra sucursal sin factura ligada en Kore: se liga a la
// factura de su serie con el mismo total timbrada junto al cobro (Atzompa E0-261102072).
test('contra entrega sin factura ligada toma la factura del mismo importe y momento', async () => {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
    { serieVenta: 'E0', folioVenta: '72', serieFactura: null, fechaCreacion: '2026-10-30T18:00:00Z', cobros: [cobro('CCE', 2033.99, [EF(2033.99)])] },
  ]);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  const FACT = { uuid: '4B006F47', serie: 'E0', folio: '257', fecha: '2026-10-31T12:00:00Z', total: 2033.99, receptor: { rfc: 'XAXX010101000', nombre: 'ABRAHAM  PACHECO  PACHECO' }, global: false, source: 'ERP' };
  CFDI.find.mockImplementation(q => lean(q.total || q.$or ? [FACT] : []));
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
  expect(CFDI.find.mock.calls.find(c => c[0].total)[0]).toMatchObject({ serie: 'E0', total: { $gte: 2033.98, $lte: 2034 } });
  expect(r.totales).toMatchObject({ cobroOtraSucursal: 2033.99, cobroOtraSucursalSinFactura: 0, totalEntregar: 2033.99 });
  // Factura individual al RFC genérico (no global).
  expect(r.detalle[0]).toMatchObject({ concepto: 'cobroOtraSucursal', remision: 'E0-72', factura: 'E0-257', esGlobal: false });
});

// 2026-11-26 (fecha estricta): remisión de otra sucursal cobrada aquí con su global de un día
// POSTERIOR → ese día va como otra sucursal SIN factura (no suma), con la global anotada.
test('otra sucursal con global de un día posterior no suma el día del cobro', async () => {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
    { serieVenta: 'I0', folioVenta: '386', serieFactura: 'I0', folioFactura: '222', fechaCreacion: '2026-10-30T18:00:00Z', cobros: [cobro('CPF', 4143.21, [EF(4143.21)])] },
  ]);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  const G = { uuid: 'G222', serie: 'I0', folio: '222', fecha: '2026-11-01T19:32:00Z', receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP' };
  CFDI.find.mockImplementation(q => lean(q.$or ? [G] : []));
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
  expect(r.totales).toMatchObject({ cobroOtraSucursal: 0, cobroOtraSucursalSinFactura: 4143.21, totalEntregar: 0 });
  expect(r.detalle[0]).toMatchObject({ concepto: 'cobroOtraSucursalSinFactura', factura: null, facturaPosterior: 'I0-222', facturaPosteriorDia: '2026-11-01' });
});

// 2026-11-26: el día de la factura es el de su TIMBRADO (copia de Kore: UTC real → hora México).
test('la global cuenta el día de su fecha de timbrado', async () => {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
    { serieVenta: 'I0', folioVenta: '9', serieFactura: 'I0', folioFactura: '77', fechaCreacion: '2026-10-30T18:00:00Z', cobros: [cobro('CPF', 100, [EF(100)])] },
  ]);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  // Emitida 31-oct 23:50 (hora local en NUMO), timbrada 1-nov 00:10 hora México (06:10 UTC).
  const G = { uuid: 'G77', serie: 'I0', folio: '77', fecha: '2026-10-31T23:50:00Z', timbreFiscalDigital: { fechaTimbrado: '2026-11-01T06:10:00Z' },
    receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP' };
  CFDI.find.mockImplementation(q => lean(q.$or ? [G] : []));
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
  expect(r.detalle[0]).toMatchObject({ concepto: 'cobroOtraSucursalSinFactura', facturaPosterior: 'I0-77', facturaPosteriorDia: '2026-11-01' });
});

// 2026-11-27 (pedido del usuario): "Mostrador Kore - Efectivo" como su Excel (CEDIS 20-nov 630,166.35):
// la global va el día con más cobros, por su total menos tarjeta / transferencia y (2026-12-14) el
// saldo a favor; una global de otra sucursal no cuenta.
test('_mostradorKoreEfectivo: global propia el día de sus ventas, total menos lo no efectivo', async () => {
  const filas = [{ serie: 'A0', dia: '2026-11-20' }, { serie: 'A0', dia: '2026-11-21' }];
  const detalle = [
    { serie: 'A0', dia: '2026-11-20', concepto: 'efectivoPorFacturar', facturaPosterior: 'A0-G1' }, // timbrada el 21
    { serie: 'A0', dia: '2026-11-21', concepto: 'consignacionFacturada', factura: 'A0-G1', cobradoEl: '2026-11-20' },
    { serie: 'A0', dia: '2026-11-21', concepto: 'cobroOtraSucursal', factura: 'B0-G9' },
  ];
  CFDI.find.mockReturnValue(lean([{ uuid: 'U1', serie: 'A0', folio: 'G1', total: 1000, receptor: { rfc: 'XAXX010101000' }, global: true, source: 'ERP' }]));
  const k = (fecha, monto, nombre, serieOrigen = 'CPF') => ({ serieOrigen, fecha, monto: -monto, formasPago: [{ nombre, claveSat: nombre === 'EFECTIVO' ? '01' : '04', monto }] });
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValueOnce([
    { cobros: [k('2026-11-20T18:00:00Z', 600, 'EFECTIVO'), k('2026-11-20T19:00:00Z', 150, 'TARJETA DE CREDITO')] },
    { cobros: [k('2026-11-19T18:00:00Z', 200, 'EFECTIVO'), k('2026-11-20T20:00:00Z', 50, 'SALDO A FAVOR')] },
  ]);
  const avisos = await fichas._mostradorKoreEfectivo({ rfc: 'X', filas, detalle, propias: new Set(['A0', 'I0']) });
  expect(avisos).toEqual([]);
  expect(filas.map(f => f.mostradorKoreEfectivo)).toEqual([800, 0]);
  // 2026-12-01: desglose por global para "Recibí efectivo".
  expect(filas.map(f => f.mostradorGlobales)).toEqual([[{ factura: 'A0-G1', total: 1000, noEfectivo: 200, efectivo: 800 }], []]);
  expect(erp.obtenerDesglosesCobroPorFactura).toHaveBeenCalledTimes(1);
});

// 2026-12-14 (pedido del usuario, CEDIS 12-dic): el saldo a favor de antes (HUGO, LIDXI) se resta como
// en el Excel; el que solo pasa de una remisión a otra de la misma global con APA (23-nov) no.
test('_mostradorKoreEfectivo: saldo a favor se resta salvo lo compensado con APA de la misma global', async () => {
  const filas = [{ serie: 'A0', dia: '2026-12-12' }];
  const detalle = [{ serie: 'A0', dia: '2026-12-12', concepto: 'efectivoFacturado', factura: 'A0-G2' }];
  CFDI.find.mockReturnValue(lean([{ uuid: 'U2', serie: 'A0', folio: 'G2', total: 10000, receptor: { rfc: 'XAXX010101000' }, global: true, source: 'ERP' }]));
  const sf = (monto, serieOrigen = 'CPF') => ({ serieOrigen, fecha: '2026-12-12T18:00:00Z', monto: serieOrigen === 'APA' ? monto : -monto,
    formasPago: [{ nombre: 'SALDO A FAVOR', claveSat: '30', monto }] });
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValueOnce([
    { cobros: [{ serieOrigen: 'CPF', fecha: '2026-12-12T17:00:00Z', monto: -2000, formasPago: [{ nombre: 'EFECTIVO', claveSat: '01', monto: 2000 }] }] },
    { cobros: [sf(1767.11)] }, { cobros: [sf(6388.28)] },
    { cobros: [sf(300)] }, { cobros: [sf(300, 'APA')] }, // devolución que pasa a otra remisión: se compensa
    // Puntos (05), también cuando Kore los manda con clave 01: no son efectivo, se restan.
    { cobros: [{ serieOrigen: 'CPF', fecha: '2026-12-12T18:30:00Z', monto: -80, formasPago: [{ nombre: 'EFECTIVO', claveSat: '01', monto: 30 }, { nombre: 'PUNTOS', claveSat: '05', monto: 50 }] }] },
    { cobros: [{ serieOrigen: 'CPF', fecha: '2026-12-12T18:40:00Z', monto: -20, formasPago: [{ nombre: 'PUNTOS', claveSat: '01', monto: 20 }] }] },
  ]);
  await fichas._mostradorKoreEfectivo({ rfc: 'X', filas, detalle, propias: new Set(['A0']) });
  expect(filas[0].mostradorKoreEfectivo).toBe(1774.61); // 10,000 − (1,767.11 + 6,388.28) − puntos 70
});

// 2026-12-30 (pedido del usuario, ficha 12022): lo pagado de más con tarjeta en una venta no se resta del efectivo
// de las demás (I0-261200286: 5 cobros en efectivo = 51,777.28 y salía 51,771.74).
test('_mostradorKoreEfectivo: tarjeta por encima de lo facturado de su venta no baja el efectivo', async () => {
  const k = (monto, nombre, serieOrigen = 'CPF') => ({ serieOrigen, fecha: '2026-12-28T18:00:00Z', monto: serieOrigen === 'APA' ? monto : -monto,
    formasPago: [{ nombre, claveSat: { EFECTIVO: '01', 'SALDO A FAVOR': '30' }[nombre] ?? '28', monto }] });
  const ventas = [['428', 38830.42, k(45043.29, 'EFECTIVO')], ['463', 601.44, k(697.67, 'EFECTIVO')], ['464', 1259.37, k(1460.87, 'EFECTIVO')],
    ['465', 474.84, k(807.41, 'TARJETA DE DEBITO'), k(251.06, 'SALDO A FAVOR', 'APA')], ['466', 1933.3, k(2242.63, 'TARJETA DE CREDITO')],
    ['472', 3814.27, k(4424.55, 'EFECTIVO')], ['474', 266.55, k(309.2, 'TARJETA DE CREDITO')], ['476', 130.09, k(150.9, 'EFECTIVO')], ['477', 216.43, k(251.06, 'SALDO A FAVOR')]];
  const G = { uuid: 'U286', serie: 'I0', folio: '286', total: 55130.98, receptor: { rfc: 'XAXX010101000' }, global: true, source: 'ERP' };
  const calcular = async conceptos => {
    const filas = [{ serie: 'A0', dia: '2026-12-28' }];
    CFDI.find.mockImplementation(q => lean(q.source === 'SAT' ? [{ serie: 'I0', folio: '286', conceptos }] : [G]));
    erp.obtenerDesglosesCobroPorFactura.mockResolvedValueOnce(ventas.map(([folioVenta, , ...cobros]) => ({ serieVenta: 'I0', folioVenta, cobros })));
    await fichas._mostradorKoreEfectivo({ rfc: 'X', filas, detalle: [{ serie: 'A0', dia: '2026-12-28', factura: 'I0-286' }], propias: new Set(['A0', 'I0']) });
    return filas[0].mostradorGlobales[0];
  };
  expect(await calcular(ventas.map(([noIdentificacion, importe]) => ({ noIdentificacion, importe })))).toEqual({ factura: 'I0-286', total: 55130.98, noEfectivo: 3353.7, efectivo: 51777.28 });
  // Sin el XML del SAT todavía: como antes.
  expect((await calcular([])).efectivo).toBe(51771.74);
});

// 2026-12-15 (pedido del usuario; revisión 1–14 dic, 39 casos): saldo a favor de una DEV hecha ANTES de
// timbrar la venta original (o sin factura), cobrada en EFECTIVO y de otra global → no se resta (B0 11-dic
// B0-261203466 $244.01 → B0-261203474). Si la venta original se pagó con tarjeta, se resta como antes.
test('_mostradorKoreEfectivo: saldo a favor de devolución antes de timbrar, pagada en efectivo, no se resta', async () => {
  const filas = [{ serie: 'B0', dia: '2026-12-11' }];
  const detalle = [{ serie: 'B0', dia: '2026-12-11', concepto: 'efectivoFacturado', factura: 'B0-G3' }];
  CFDI.find.mockReturnValue(lean([{ uuid: 'U3', serie: 'B0', folio: 'G3', total: 1000, receptor: { rfc: 'XAXX010101000' }, global: true, source: 'ERP' }]));
  const fp = (nombre, claveSat, monto) => ({ nombre, claveSat, monto });
  erp.obtenerDesglosesCobroPorFactura.mockResolvedValueOnce([
    { serieVenta: 'B0', folioVenta: '474', cobros: [{ serieOrigen: 'CBT', fecha: '2026-12-11T22:43:25Z', monto: -324.68, formasPago: [fp('SALDO A FAVOR', '30', 244.01), fp('EFECTIVO', '01', 80.67)] }] },
    { serieVenta: 'B0', folioVenta: '475', cobros: [{ serieOrigen: 'CBT', fecha: '2026-12-11T23:00:00Z', monto: -100, formasPago: [fp('SALDO A FAVOR', '30', 100)] }] },
  ]);
  erp.obtenerSaldosFavor
    .mockResolvedValueOnce([
      { serieVenta: 'B0', folioVenta: '474', saldosFavorUsados: [{ serieVenta: 'B0', folioVenta: '466', serieOrigen: 'DEV', folioOrigen: '060419', montoUsado: 244.01 }] },
      { serieVenta: 'B0', folioVenta: '475', saldosFavorUsados: [{ serieVenta: 'B0', folioVenta: '467', serieOrigen: 'DEV', folioOrigen: '060420', montoUsado: 100 }] },
    ])
    .mockResolvedValueOnce([
      { serieVenta: 'B0', folioVenta: '466', saldosFavorGenerados: [{ serieOrigen: 'DEV', folioOrigen: '060419', fecha: '2026-12-11T22:38:33Z' }] },
      { serieVenta: 'B0', folioVenta: '467', saldosFavorGenerados: [{ serieOrigen: 'DEV', folioOrigen: '060420', fecha: '2026-12-11T22:50:00Z' }] },
    ]);
  erp.obtenerDesglosesCobroAlmacen.mockResolvedValueOnce([
    { serieVenta: 'B0', folioVenta: '466', cobros: [{ serieOrigen: 'CBT', fecha: '2026-12-11T22:26:54Z', monto: -244.01, formasPago: [fp('EFECTIVO', '01', 244.01)] }] },
    { serieVenta: 'B0', folioVenta: '467', cobros: [{ serieOrigen: 'CBT', fecha: '2026-12-11T22:30:00Z', monto: -100, formasPago: [fp('TARJETA DE DEBITO', '28', 100)] }] },
  ]);
  const avisos = await fichas._mostradorKoreEfectivo({ rfc: 'X', filas, detalle, propias: new Set(['B0']) });
  expect(avisos).toEqual([]);
  expect(filas[0].mostradorKoreEfectivo).toBe(900); // 1,000 − 100 (el de tarjeta); los 244.01 de efectivo no se restan
  expect(filas[0].mostradorGlobales[0]).toEqual(expect.objectContaining({ saldoFavorNoRestado: 244.01,
    saldoFavorNoRestadoDe: [{ remision: 'B0-474', origen: 'B0-466', devolucion: 'DEV-060419', monto: 244.01 }] }));
});

// 2026-11-30 (pedido del usuario, CEDIS 21-nov): hoja CONTADO FACTURADO = efectivo del día con factura
// individual; ni globales, ni PPD (cobranza), ni otras sucursales, ni cobrado días anteriores.
// 2026-12-22 (pedido del usuario): la individual cobrada un día anterior sí cuenta, en el día que se timbró.
test('_contadoFacturado: efectivo con factura individual, también cobrado días anteriores', () => {
  const filas = [{ serie: 'A0', dia: '2026-11-21' }, { serie: 'A0', dia: '2026-11-22' }];
  const detalle = [
    { serie: 'A0', dia: '2026-11-21', concepto: 'efectivoFacturado', factura: 'A0-1', esGlobal: false, importe: 476.69 },
    { serie: 'A0', dia: '2026-11-21', concepto: 'consignacionFacturada', factura: 'A0-2', esGlobal: false, importe: 13800.07 },
    { serie: 'A0', dia: '2026-11-21', concepto: 'consignacionFacturada', factura: 'A0-G', esGlobal: true, importe: 999 },
    { serie: 'A0', dia: '2026-11-21', concepto: 'cobranzaEfectivo', factura: 'A0-3', esGlobal: false, importe: 50 },
    { serie: 'A0', dia: '2026-11-21', concepto: 'cobroOtraSucursal', factura: 'B0-4', esGlobal: false, importe: 70 },
    { serie: 'A0', dia: '2026-11-21', concepto: 'efectivoFacturado', factura: 'A0-5', esGlobal: null, importe: 80 },
    { serie: 'A0', dia: '2026-11-22', concepto: 'efectivoFacturado', factura: 'A0-6', esGlobal: false, importe: 10, cobradoEl: '2026-11-21' },
    { serie: 'A0', dia: '2026-11-22', concepto: 'consignacionFacturada', factura: 'A0-G2', esGlobal: true, importe: 33, cobradoEl: '2026-11-21' },
  ];
  fichas._contadoFacturado({ filas, detalle });
  expect(filas.map(f => f.contadoFacturadoEfectivo)).toEqual([14276.76, 10]);
  // 2026-12-01: cada renglón que suma queda marcado para el desglose de "Recibí efectivo".
  expect(detalle.filter(d => d.recibi === 'contadoFacturadoEfectivo').map(d => d.factura)).toEqual(['A0-1', 'A0-2', 'A0-6']);
});

// 2026-12-02 (pedido del usuario, CEDIS 1-dic): remisión de PROMOTORIA (I0, junta de CEDIS) cobrada en
// CEDIS con factura individual → contado facturado; con global u otra sucursal no junta, no.
test('_contadoFacturado: sucursal junta con factura individual sí cuenta', () => {
  const filas = [{ serie: 'A0', dia: '2026-12-01' }];
  const detalle = [
    { serie: 'A0', dia: '2026-12-01', concepto: 'cobroOtraSucursal', recibi: 'recibidoMostrador', remision: 'I0-261200003', factura: 'I0-261200000', esGlobal: false, importe: 1248.26 },
    { serie: 'A0', dia: '2026-12-01', concepto: 'cobroOtraSucursal', recibi: 'recibidoMostrador', remision: 'I0-261200002', factura: 'I0-261200013', esGlobal: true, importe: 111.29 },
    { serie: 'A0', dia: '2026-12-01', concepto: 'cobroOtraSucursal', recibi: 'recibidoOtrasSucursales', remision: 'B0-261200091', factura: 'B0-261200153', esGlobal: false, importe: 2199.65 },
  ];
  fichas._contadoFacturado({ filas, detalle });
  expect(filas[0].contadoFacturadoEfectivo).toBe(1248.26);
  expect(detalle.map(d => d.recibi)).toEqual(['contadoFacturadoEfectivo', 'recibidoMostrador', 'recibidoOtrasSucursales']);
});

// 2026-12-23 (pedido del usuario, FERROCARRIL 23-dic): lo cobrado en mostrador sin factura suma en "Recibí
// efectivo"; lo que se facturó otro día no (la global ya lo cuenta en el mostrador: sería doble).
test('_pendienteFacturar: solo mostrador sin ninguna factura', () => {
  const filas = [{ serie: 'F0', dia: '2026-12-23', totalEntregar: 406.93 }, { serie: 'F0', dia: '2026-12-24' }];
  const base = { serie: 'F0', dia: '2026-12-23', factura: null };
  const detalle = [
    { ...base, concepto: 'efectivoPorFacturar', recibi: 'recibidoMostrador', importe: 1111.54 },
    { ...base, concepto: 'efectivoPorFacturar', recibi: 'recibidoMostrador', importe: 181.32, saldoDespues: 0 },
    { ...base, concepto: 'cobroOtraSucursalSinFactura', recibi: 'recibidoMostrador', importe: 10 }, // junta (I0 en CEDIS)
    { ...base, concepto: 'efectivoPorFacturar', recibi: 'recibidoMostrador', importe: 500, facturaPosterior: 'F0-9' },
    { ...base, concepto: 'cobroOtraSucursalSinFactura', recibi: 'recibidoOtrasSucursales', importe: 70 },
    { ...base, concepto: 'efectivoFacturado', recibi: 'contadoFacturadoEfectivo', factura: 'F0-1', importe: 406.93 },
  ];
  fichas._pendienteFacturar({ filas, detalle });
  expect(filas.map(f => f.pendienteFacturarEfectivo)).toEqual([1302.86, 0]);
  expect(filas[0].totalEntregar).toBe(406.93);
  expect(detalle.map(d => d.recibi)).toEqual(['pendienteFacturarEfectivo', 'pendienteFacturarEfectivo', 'pendienteFacturarEfectivo',
    'recibidoMostrador', 'recibidoOtrasSucursales', 'contadoFacturadoEfectivo']);
});

test('_juntaPpdACobranza: sucursal junta con factura individual PPD va a Cobranza, no a Contado facturado', () => {
  const filas = [{ serie: 'A0', dia: '2026-12-09', recibidoMostrador: 1000, recibidoCobranza: 50 }];
  const ppd = (d, v) => Object.defineProperty(d, '_facturaPpd', { value: v, enumerable: false });
  const detalle = [
    ppd({ serie: 'A0', dia: '2026-12-09', concepto: 'cobroOtraSucursal', recibi: 'recibidoMostrador', remision: 'I0-261100446', factura: 'I0-261100241', esGlobal: false, importe: 496.59 }, true),
    ppd({ serie: 'A0', dia: '2026-12-09', concepto: 'cobroOtraSucursal', recibi: 'recibidoMostrador', remision: 'I0-261200003', factura: 'I0-261200000', esGlobal: false, importe: 200 }, false),
    ppd({ serie: 'A0', dia: '2026-12-09', concepto: 'cobroOtraSucursal', recibi: 'recibidoOtrasSucursales', remision: 'B0-1', factura: 'B0-2', esGlobal: false, importe: 70 }, true),
  ];
  fichas._juntaPpdACobranza({ filas, detalle });
  fichas._contadoFacturado({ filas, detalle });
  expect(detalle.map(d => d.recibi)).toEqual(['recibidoCobranza', 'contadoFacturadoEfectivo', 'recibidoOtrasSucursales']);
  expect(filas[0].recibidoMostrador).toBe(503.41);
  expect(filas[0].recibidoCobranza).toBe(546.59);
  expect(filas[0].contadoFacturadoEfectivo).toBe(200);
});

// 2026-12-14 (pedido del usuario): el retiro por devolución / cancelación (RETD) de una venta SIN factura
// no se resta (ese cobro nunca sumó): va como informativo "devolucionSinFactura". Con factura timbrada
// DESPUÉS del retiro también es sin factura (la global ya salió sin esa venta). Sin ubicar: se resta.
test('calcularFicha: RETD de venta sin factura es informativo; con factura resta', async () => {
  CFDI.find.mockReturnValue(lean([]));
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
    { serieVenta: 'C0', folioVenta: '5', serieFactura: null, cobros: [cobro('CBT', 1000, [EF(1000)])] },
  ]);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([
    salida('RETD', 3699.91, '2026-10-31T17:00:00Z', { serieOrigen: 'ABO', folioOrigen: '9' }), // sin factura
    salida('RETD', 2.38, '2026-10-31T17:25:00Z', { serieOrigen: 'ABO', folioOrigen: '9' }),    // sin factura
    salida('RETD', 50, '2026-10-31T19:00:00Z', { serieOrigen: 'ABO', folioOrigen: '9' }),      // no se halla: resta
  ]);
  erp.obtenerSaldosFavorPorCentro.mockResolvedValueOnce([
    sfRetd({ venta: 'C0-316', origen: 'CAC-082503', monto: 3699.91, fecha: '2026-10-31T17:00:00Z' }),
    sfRetd({ venta: 'C0-334', origen: 'CAC-082505', monto: 2.38, fecha: '2026-10-31T17:25:00Z' }),
  ]);
  koreRem.infoRemisiones.mockResolvedValue({ info: new Map() });
  const r = await fichas.calcularFicha({ rfc: 'CCO011113663', centroCostoId: 3, fechaInicio: '2026-10-31', fechaFin: '2026-10-31' });
  expect(r.cortes[0]).toMatchObject({ devoluciones: 50, devolucionSinFactura: 3702.29 });
  expect(r.detalle.filter(d => d.concepto === 'devolucionSinFactura').map(d => [d.remision, d.devolucionDe, d.importe]))
    .toEqual([['C0-316', 'CAC-082503', -3699.91], ['C0-334', 'CAC-082505', -2.38]]);
  expect(r.advertencias.join(' ')).toMatch(/no se encontró la venta de 1 retiro/);
});

// 2026-12-17 (pedido del usuario): en la ficha de CEDIS las remisiones I0 (PROMOTORIA, sucursal junta) no son
// cobro de otra sucursal: suman como propias (efectivo facturado, consignación, cobranza…).
test('calcularFicha CEDIS: cobro de una remisión I0 suma como propio, no como otra sucursal', async () => {
  CFDI.find.mockReturnValue(lean([{ uuid: 'G5', serie: 'I0', folio: '5', fecha: '2026-11-01T12:00:00Z', receptor: { rfc: 'XAXX010101000', nombre: 'PUBLICO EN GENERAL' }, global: true, source: 'ERP' }]));
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockImplementation(async ({ fechaDesde }) =>
    (fechaDesde.startsWith('2026-11-01') ? [{ cuentaId: 'k5', serieVenta: 'I0', folioVenta: '50', serieFactura: 'I0', folioFactura: '5',
      cobros: [cobro('CBT', 300, [EF(300)], { claveCentro: 'A0', fecha: '2026-11-01T18:00:00Z' })] }] : []));
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 1, fechaInicio: '2026-11-01', fechaFin: '2026-11-01' });
  expect(r.totales.cobroOtraSucursal).toBe(0);
  expect(r.totales.efectivoFacturado).toBe(300);
  expect(r.detalle.find(d => d.remision === 'I0-50')).toMatchObject({ concepto: 'efectivoFacturado', factura: 'I0-5', recibi: 'recibidoMostrador' });
});

test('_conceptoDotacion: fondo al abrir, regreso del fondo, gastos y viáticos; cierre de sesión no', () => {
  const t = (nombreTipoTransferencia, observacion) => fichas._conceptoDotacion({ nombreTipoTransferencia, observacion });
  expect(t('INICIO DE SESIÓN', 'FONDO INICIAL, dotación por traslado')).toBe('dotacionFondo');
  expect(t('NORMAL', 'RETIRO POR DOTACION, AUT')).toBe('regresoFondo');
  expect(t('NORMAL', 'PAGO DE GASTOS, aut')).toBe('dotacionGastos');
  expect(t('NORMAL', 'APOYO VIATICOS LUVIA MATUZ')).toBe('dotacionViaticos');
  expect(t('NORMAL', 'Gasto: $3600 Viaticos Jose Francisco')).toBe('dotacionViaticos');
  expect(t('CIERRE DE SESIÓN', 'DOTACION')).toBeNull();
  expect(t('NORMAL', 'RECIBIDO')).toBeNull();
});

test('calcularFicha: dotaciones de caja del día son informativas (no cambian el total)', async () => {
  const kc = require('../erp/kore-caja.service');
  kc.buscarTransferenciasCajas.mockResolvedValueOnce({ raw: [
    { nombreTipoTransferencia: 'INICIO DE SESIÓN', observacion: 'FONDO, dotación por traslado', monto: 2000, almacenCajaOrigen: 'C0', almacenCajaDestino: 'C0', nombreCajaOrigen: 'GERENCIA', nombreCajaDestino: 'VENTAS 1', fechaRecepcion: '2026-11-01T15:00:00Z' },
    { nombreTipoTransferencia: 'NORMAL', observacion: 'PAGO DE GASTOS, aut', monto: 1160, almacenCajaOrigen: 'A0', almacenCajaDestino: 'C0', fechaRecepcion: '2026-11-01T16:00:00Z' },
    { nombreTipoTransferencia: 'NORMAL', observacion: 'VIATICOS LUVIA', monto: 400, almacenCajaOrigen: 'H0', almacenCajaDestino: 'H0', fechaRecepcion: '2026-11-01T16:00:00Z' },
    { nombreTipoTransferencia: 'NORMAL', observacion: 'RETIRO POR DOTACION', monto: 2000, almacenCajaOrigen: 'C0', almacenCajaDestino: 'C0', fechaRecepcion: '2026-11-02T08:00:00Z' },
  ] });
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockImplementation(async ({ fechaDesde }) =>
    fechaDesde.startsWith('2026-11-01') ? [{ serieVenta: 'C0', folioVenta: '9', serieFactura: null, cobros: [cobro('MIS', 50, [EF(50)], { fecha: '2026-11-01T18:00:00Z' })] }] : []);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  CFDI.find.mockReturnValue(lean([]));
  const r = await fichas.calcularFicha({ rfc: 'X', centroCostoId: 3, fechaInicio: '2026-11-01', fechaFin: '2026-11-01' });
  // La de A0 → C0 (otra sucursal) no cuenta: solo entre cajas de la propia sucursal (2026-12-17).
  expect(r.totales).toMatchObject({ miscelaneaEfectivo: 50, totalEntregar: 50, dotacionFondo: 2000, dotacionGastos: 0, dotacionViaticos: 0, regresoFondo: 0 });
  expect(r.detalle.find(d => d.concepto === 'dotacionFondo')).toMatchObject({ importe: 2000, cliente: 'FONDO, dotación por traslado' });
});

// 2026-12-17 (botón "Ventas"): quitar un renglón que suma (con motivo) y agregar una venta quitada pendiente.
test('_aplicarAjustes: quita el renglón (resta del total, va a ventaQuitada) y agrega la pendiente al último día', async () => {
  const VQ = require('./VentaQuitadaFicha.model');
  VQ.find.mockReturnValueOnce({ lean: async () => [] })
    .mockReturnValueOnce({ lean: async () => [{ _id: 'q1', estado: 'quitada', serie: 'A0', dia: '2026-12-10', remision: 'A0-9', cobro: 'CBT-9', importe: 300, motivo: 'se depositó aparte' }] });
  const filas = [{ serie: 'A0', dia: '2026-12-15', efectivoFacturado: 1000, ventaQuitada: 0, ventaAgregada: 0, totalEntregar: 1000 }];
  const detalle = [
    { serie: 'A0', dia: '2026-12-15', concepto: 'efectivoFacturado', remision: 'A0-1', cobro: 'CBT-1', importe: 450, facturado: 400 },
    { serie: 'A0', dia: '2026-12-15', concepto: 'efectivoFacturado', remision: 'A0-2', cobro: 'CBT-2', importe: 600, facturado: 600 },
  ];
  const r = await fichas._aplicarAjustes({ rfc: 'R', series: ['A0'], fechaFin: '2026-12-15', filas, detalle,
    ajustes: { quitar: [{ serie: 'A0', dia: '2026-12-15', concepto: 'efectivoFacturado', remision: 'A0-1', cobro: 'CBT-1' }], motivo: 'no llegó el efectivo', agregar: ['q1'] } });
  expect(filas[0]).toMatchObject({ efectivoFacturado: 600, ventaQuitada: 400, ventaAgregada: 300, totalEntregar: 900 });
  expect(detalle[0]).toMatchObject({ concepto: 'ventaQuitada', conceptoOriginal: 'efectivoFacturado', motivo: 'no llegó el efectivo' });
  expect(detalle[2]).toMatchObject({ concepto: 'ventaAgregada', remision: 'A0-9', cobradoEl: '2026-12-10', importe: 300, ventaQuitadaId: 'q1' });
  expect(r.quitados).toHaveLength(1);
  expect(r.quitados[0]).toMatchObject({ concepto: 'efectivoFacturado', importe: 400, motivo: 'no llegó el efectivo' });
  expect(r.agregados).toEqual(['q1']);
});

test('_aplicarAjustes: una venta ya quitada en otra ficha guardada se quita sola al recalcular', async () => {
  const VQ = require('./VentaQuitadaFicha.model');
  VQ.find.mockReturnValueOnce({ lean: async () => [{ serie: 'A0', dia: '2026-12-15', concepto: 'efectivoFacturado', remision: 'A0-2', cobro: 'CBT-2', motivo: 'm' }] });
  const filas = [{ serie: 'A0', dia: '2026-12-15', efectivoFacturado: 600, ventaQuitada: 0, totalEntregar: 600 }];
  const detalle = [{ serie: 'A0', dia: '2026-12-15', concepto: 'efectivoFacturado', remision: 'A0-2', cobro: 'CBT-2', importe: 600, facturado: 600 }];
  const r = await fichas._aplicarAjustes({ rfc: 'R', series: ['A0'], fechaFin: '2026-12-15', filas, detalle, ajustes: null });
  expect(r).toBeNull();
  expect(filas[0]).toMatchObject({ efectivoFacturado: 0, ventaQuitada: 600, totalEntregar: 0 });
});

// 2026-12-17: no volver a preguntar a Kore una remisión ya consultada después del timbrado de su global.
describe('_movimientosAlDia', () => {
  const { _movimientosAlDia } = require('./reportes-por-facturar.fichas');
  const timbrado = new Date('2026-12-16T20:00:00Z');
  test('sin memoria o sin movimientos guardados → se pregunta', () => {
    expect(_movimientosAlDia(undefined, timbrado)).toBe(false);
    expect(_movimientosAlDia({ consultadoEn: new Date('2026-12-17T10:00:00Z') }, timbrado)).toBe(false);
  });
  test('consultada 1 h o más después del timbrado → no se pregunta', () => {
    expect(_movimientosAlDia({ abonos: [], consultadoEn: new Date('2026-12-16T21:00:00Z') }, timbrado)).toBe(true);
  });
  test('consultada antes del timbrado o sin timbrado conocido → se pregunta', () => {
    expect(_movimientosAlDia({ abonos: [], consultadoEn: new Date('2026-12-16T20:30:00Z') }, timbrado)).toBe(false);
    expect(_movimientosAlDia({ abonos: [], consultadoEn: new Date('2026-12-17T10:00:00Z') }, undefined)).toBe(false);
  });
});

describe('_saldoDeCobrosGuardado', () => {
  const { _saldoDeCobrosGuardado } = require('./reportes-por-facturar.fichas');
  const g = { consultadoEn: new Date('2026-12-16T20:00:00Z'), abonos: [{ movimiento: 'CPF-1', fecha: '2026-12-16T15:00:00Z', saldo: 0 }] };
  test('trae el movimiento del cobro y se consultó después → no se pregunta', () => {
    expect(_saldoDeCobrosGuardado(g, ['CPF-1'])).toBe(true);
  });
  test('falta un cobro, se consultó casi al momento o no hay memoria → se pregunta', () => {
    expect(_saldoDeCobrosGuardado(g, ['CPF-1', 'CPF-2'])).toBe(false);
    expect(_saldoDeCobrosGuardado({ ...g, consultadoEn: new Date('2026-12-16T15:05:00Z') }, ['CPF-1'])).toBe(false);
    expect(_saldoDeCobrosGuardado(undefined, ['CPF-1'])).toBe(false);
  });
});

test('_contraEntregaGlobalAConsignacion: CCE con global pasa a Consignación facturada con leyenda; individual y CBT no', () => {
  const filas = [{ serie: 'A0', dia: '2026-12-19', efectivoFacturado: 5000, consignacionFacturada: 1000 }];
  const detalle = [
    { serie: 'A0', dia: '2026-12-19', concepto: 'efectivoFacturado', cobro: 'CCE-261200124', factura: 'A0-261212507', esGlobal: true, importe: 3923.42 },
    { serie: 'A0', dia: '2026-12-19', concepto: 'efectivoFacturado', cobro: 'CCE-261200110', factura: 'A0-261212260', esGlobal: false, importe: 1000 },
    { serie: 'A0', dia: '2026-12-19', concepto: 'efectivoFacturado', cobro: 'CBT-1', factura: 'A0-261212507', esGlobal: true, importe: 76.58 },
  ];
  fichas._contraEntregaGlobalAConsignacion({ filas, detalle });
  expect(detalle.map(d => d.concepto)).toEqual(['consignacionFacturada', 'efectivoFacturado', 'efectivoFacturado']);
  expect(detalle[0].tipoVenta).toBe('PAGO CONTRA ENTREGA');
  expect(filas[0]).toMatchObject({ efectivoFacturado: 1076.58, consignacionFacturada: 4923.42 });
});

// 2026-12-21: "Recibí efectivo" no cuenta lo retirado y sí lo agregado (ficha 12014: 70,279.27 + 19,567.79).
test('_aplicarAjustes: Recibí efectivo resta la cobranza retirada y suma la agregada', async () => {
  const VQ = require('./VentaQuitadaFicha.model');
  VQ.find.mockReturnValueOnce({ lean: async () => [{ serie: 'A0', dia: '2026-12-18', concepto: 'cobranzaEfectivo', remision: 'A0-1', cobro: 'ABO-1', motivo: 'm' }] })
    .mockReturnValueOnce({ lean: async () => [{ _id: 'q2', estado: 'agregada', fichaAgregaId: 'F', concepto: 'cobranzaEfectivo', serie: 'A0', dia: '2026-12-16', remision: 'A0-7', cobro: 'ABO-7', importe: 500 }] });
  const filas = [{ serie: 'A0', dia: '2026-12-18', cobranzaEfectivo: 1000, recibidoCobranza: 1000, ventaQuitada: 0, ventaAgregada: 0, totalEntregar: 1000 }];
  const detalle = [{ serie: 'A0', dia: '2026-12-18', concepto: 'cobranzaEfectivo', recibi: 'recibidoCobranza', remision: 'A0-1', cobro: 'ABO-1', importe: 300, facturado: 300 }];
  await fichas._aplicarAjustes({ rfc: 'R', series: ['A0'], fechaFin: '2026-12-18', filas, detalle, ajustes: { fichaId: 'F' } });
  expect(filas[0]).toMatchObject({ cobranzaEfectivo: 700, recibidoCobranza: 1200, ventaQuitada: 300, ventaAgregada: 500, totalEntregar: 1200 });
  expect(detalle[0]).toMatchObject({ concepto: 'ventaQuitada', recibiOriginal: 'recibidoCobranza' });
  expect(detalle[0].recibi).toBeUndefined();
  expect(detalle[1]).toMatchObject({ concepto: 'ventaAgregada', recibi: 'recibidoCobranza', importe: 500 });
});

test('_consignacionIndividualAEfectivo: consignación con factura individual PUE pasa a Efectivo facturado; global, PPD y desconocida no', () => {
  const filas = [{ serie: 'A0', dia: '2026-12-19', efectivoFacturado: 100, consignacionFacturada: 10000, totalEntregar: 10100 }];
  const base = { serie: 'A0', dia: '2026-12-19', concepto: 'consignacionFacturada', tipoVenta: 'PPD CONSIGNACION' };
  const detalle = [
    { ...base, cobro: 'CPF-1', factura: 'A0-1', esGlobal: false, importe: 3000, facturado: 2900, cobradoEl: '2026-12-14' },
    { ...base, cobro: 'ABO-2', factura: 'A0-G', esGlobal: true, importe: 500 },
    { ...base, cobro: 'ABO-3', factura: 'A0-3', esGlobal: false, _facturaPpd: true, importe: 600 },
    { ...base, cobro: 'ABO-4', factura: 'A0-4', esGlobal: null, importe: 700 },
  ];
  fichas._consignacionIndividualAEfectivo({ filas, detalle });
  expect(detalle.map(d => d.concepto)).toEqual(['efectivoFacturado', 'consignacionFacturada', 'consignacionFacturada', 'consignacionFacturada']);
  expect(filas[0]).toEqual({ serie: 'A0', dia: '2026-12-19', efectivoFacturado: 3000, consignacionFacturada: 7100, totalEntregar: 10100 });
});

describe('_moverVentas: mover ventas de categoría (2026-12-22)', () => {
  const armar = () => ({
    filas: [{ serie: 'A0', dia: '2026-12-19', efectivoFacturado: 100, consignacionFacturada: 5000, cobranzaEfectivo: 0, recibidoCobranza: 7, totalEntregar: 5100 }],
    detalle: [
      { serie: 'A0', dia: '2026-12-19', concepto: 'consignacionFacturada', remision: 'A0-1', cobro: 'ABO-1', importe: 3000, facturado: 2900 },
      { serie: 'A0', dia: '2026-12-19', concepto: 'consignacionFacturada', remision: 'A0-2', cobro: 'ABO-2', importe: 500, facturado: 500 },
      { serie: 'A0', dia: '2026-12-19', concepto: 'ventaQuitada', conceptoOriginal: 'consignacionFacturada', remision: 'A0-3', cobro: 'ABO-3', importe: 50 },
    ],
  });
  const pedir = (remision, cobro, a) => ({ serie: 'A0', dia: '2026-12-19', concepto: 'consignacionFacturada', remision, cobro, a });
  const por = { id: '5', nombre: 'Ana' };

  test('cambia el renglón por lo facturado, deja rastro y no toca el total ni Recibí', () => {
    const x = armar();
    const r = fichas._moverVentas({ ...x, ajustes: { mover: [pedir('A0-1', 'ABO-1', 'cobranzaEfectivo')], motivoMover: 'es cobranza', movidoPor: por } });
    expect(x.filas[0]).toMatchObject({ consignacionFacturada: 2100, cobranzaEfectivo: 2900, efectivoFacturado: 100, recibidoCobranza: 7, totalEntregar: 5100 });
    expect(x.detalle[0]).toMatchObject({ concepto: 'cobranzaEfectivo', conceptoMovidoDe: 'consignacionFacturada', motivoMover: 'es cobranza', movidaPor: 'Ana' });
    expect(x.detalle[1].concepto).toBe('consignacionFacturada');
    expect(r.movidas).toEqual([expect.objectContaining({ remision: 'A0-1', importe: 2900, de: 'consignacionFacturada', a: 'cobranzaEfectivo', motivo: 'es cobranza', por })]);
  });

  test('una venta retirada o que ya no está no se puede mover', () => {
    expect(() => fichas._moverVentas({ ...armar(), ajustes: { mover: [pedir('A0-3', 'ABO-3', 'cobranzaEfectivo')] } })).toThrow(/ya no está/);
    expect(() => fichas._moverVentas({ ...armar(), ajustes: { mover: [pedir('A0-9', 'ABO-9', 'cobranzaEfectivo')] } })).toThrow(/ya no está/);
  });

  test('↻ Actualizar las vuelve a aplicar con su autor; si una regla ya la clasifica ahí no se mueve; las perdidas se avisan', () => {
    const x = armar();
    const en = new Date('2026-12-22T18:00:00Z');
    const g = (remision, cobro, a) => ({ ...pedir(remision, cobro, a), motivo: 'm', por, en });
    const r = fichas._moverVentas({ ...x, ajustes: { movidas: [g('A0-1', 'ABO-1', 'efectivoFacturado'), g('A0-2', 'ABO-2', 'consignacionFacturada'), g('A0-9', 'ABO-9', 'abonosEfectivo')] } });
    expect(x.filas[0]).toMatchObject({ consignacionFacturada: 2100, efectivoFacturado: 3000, totalEntregar: 5100 });
    expect(r.movidas).toHaveLength(1);
    expect(r.movidas[0]).toMatchObject({ remision: 'A0-1', en, por });
    expect(r.perdidas.map(v => v.remision)).toEqual(['A0-9']);
  });
});

// 2026-12-22 (pedido del usuario: PEDRO JAIME CRUZ, CEDIS 21-dic): contra entrega cobrado como abono (ABO)
// con el 4% bonificado 11 min después → como un CCE, no Abonos en efectivo.
describe('pago contra entrega cobrado como ABO', () => {
  const info = { tipoPago: 'PUE', nombreTipoMovimiento: 'PAGO CONTRA ENTREGA', abonos: [
    { movimiento: 'ABO-261222633', forma: 'EFECTIVO', fecha: '2026-12-21T22:28:32Z', importe: 1343.33, saldo: 55.98 },
    { movimiento: 'RET-261215173', forma: null, fecha: '2026-12-21T22:39:43Z', importe: 55.98, saldo: 0 },
  ] };
  const c = x => fichas._clasificar({ cobro: 'ABO-261222633', info, ...x }).concepto;
  test('facturado → efectivoFacturado; sin factura, PPD y otros tipos siguen igual', () => {
    expect(c({ facturada: true })).toBe('efectivoFacturado');
    expect(c({ facturada: false })).toBe('efectivoPorFacturar'); // sin factura no suma (2026-12-28)
    expect(c({ facturada: true, info: { ...info, tipoPago: 'PPD' } })).toBe('cobranzaEfectivo');
    expect(c({ facturada: true, info: { ...info, nombreTipoMovimiento: 'FACTURADO' } })).toBe('abonosEfectivo');
  });
  test('con global pasa a Consignación facturada por lo que sumó (sin BN); con individual no', () => {
    const base = { serie: 'A0', dia: '2026-12-21', concepto: 'efectivoFacturado', tipoVenta: 'PAGO CONTRA ENTREGA', cobro: 'ABO-1' };
    const filas = [{ serie: 'A0', dia: '2026-12-21', efectivoFacturado: 1500, consignacionFacturada: 0 }];
    const detalle = [{ ...base, esGlobal: true, importe: 1010, facturado: 1000 }, { ...base, esGlobal: false, importe: 500, facturado: 500 }];
    fichas._contraEntregaGlobalAConsignacion({ filas, detalle });
    expect(detalle.map(d => d.concepto)).toEqual(['consignacionFacturada', 'efectivoFacturado']);
    expect(filas[0]).toMatchObject({ efectivoFacturado: 500, consignacionFacturada: 1000 });
  });
});

// 2026-12-22: ↻ Actualizar la ficha 12015 quitaba las individuales de días anteriores por estar en ella misma.
test('_yaSumadosEnOtroDia: la propia ficha (mismo día y caja) no cuenta; otro día u otra caja sí', () => {
  const g = [
    { folio: 12015, detalle: [{ serie: 'A0', dia: '2026-12-19', cobro: 'CPF-1', concepto: 'efectivoFacturado' }] },
    { folio: 12014, detalle: [
      { serie: 'A0', dia: '2026-12-18', cobro: 'ABO-2', concepto: 'cobranzaEfectivo' },
      { serie: 'A0', dia: '2026-12-18', cobro: 'CPF-1', concepto: 'efectivoPorFacturar' }] },
    { folio: 5, detalle: [{ serie: 'B0', dia: '2026-12-19', cobro: 'ABO-3', concepto: 'efectivoFacturado' }] },
  ];
  expect(fichas._yaSumadosEnOtroDia(g, ['CPF-1', 'ABO-2', 'ABO-3'], { serie: 'A0', dia: '2026-12-19' })
    .map(x => [x.ficha.folio, x.cobro])).toEqual([[12014, 'ABO-2'], [5, 'ABO-3']]);
});

test('calcularFicha: la venta con pago mixto lleva la leyenda y los totales no cambian (2026-12-30)', async () => {
  const BankMovement = require('../banks/BankMovement.model');
  CFDI.find.mockReturnValue(lean([]));
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([
    { serieVenta: 'C0', folioVenta: '7', fechaCreacion: '2026-10-31T17:00:00Z', cobros: [cobro('CPF', 300, [EF(100), { claveSat: '03', nombre: 'TRANSFERENCIA', monto: 200 }])] },
  ]);
  erp.obtenerDesglosesSalidasCajaPorAlmacen.mockResolvedValue([]);
  const pedir = () => fichas.calcularFicha({ rfc: 'CCO011113663', centroCostoId: 3, fechaInicio: '2026-10-31' });
  BankMovement.find = jest.fn(() => { throw new Error('sin Bancos'); });
  const sin = await pedir();
  BankMovement.find = jest.fn(() => lean([{ folio: '1234', fecha: '2026-10-30T00:00:00Z', deposito: 200, concepto: 'SPEI', erpLinks: [{ serie: 'C0', folioExterno: '7' }] }]));
  koreRem.infoRemisiones.mockResolvedValue({ info: new Map([['C0|7', { abonos: [
    { fecha: '2026-10-31T18:00:00Z', movimiento: 'CPF-1', forma: 'EFECTIVO + TRANSFERENCIA', importe: 300, saldo: 12 },
    { fecha: '2026-11-01T18:00:00Z', movimiento: 'RET-9', forma: 'DE BON-9', importe: 12, saldo: 0 }] }]]) });
  const con = await pedir();
  const d = con.detalle.find(x => x.remision === 'C0-7');
  expect(d.importe).toBe(100);
  expect(d.pagoMixto).toEqual({
    pagos: [
      { forma: 'EFECTIVO', importe: 100, fecha: '2026-10-31', movimiento: 'CPF-1' },
      { forma: 'TRANSFERENCIA', importe: 200, fecha: '2026-10-30', movimiento: 'CPF-1', idNumo: '1234', totalDeposito: 200 },
    ],
    ajustes: [{ tipo: 'Bonificación', folio: 'BON-9', fecha: '2026-11-01', importe: 12 }],
    saldadaEl: '2026-11-01',
  });
  expect(con.totales).toEqual(sin.totales);
  delete BankMovement.find;
});

test('diasAnteriores: lo cobrado antes y facturado hoy, sin ventas agregadas ni lo sin factura (2026-12-30)', () => {
  const d = (concepto, importe, cobradoEl, extra) => ({ serie: 'A0', dia: '2026-12-28', concepto, importe, cobradoEl, ...extra });
  expect(fichas.diasAnteriores([d('consignacionFacturada', 10), d('consignacionFacturada', 7.1, '2026-07-04'), d('consignacionFacturada', 0.2, '2026-07-04'),
    d('ventaAgregada', 5, '2026-07-04'), d('efectivoPorFacturar', 3, '2026-07-04'), d('efectivoFacturado', 1, '2026-07-04', { saldoFavorDe: 'x' })]))
    .toEqual([{ serie: 'A0', dia: '2026-12-28', concepto: 'consignacionFacturada', cobradoEl: '2026-07-04', importe: 7.3 }]);
  expect(fichas.diasAnteriores(undefined)).toEqual([]);
});
