'use strict';

// 2026-12-08, pedido del usuario: hoja "Tickets cobrados otro día" en el Excel
// de la póliza de Ingreso — tickets timbrados en esta póliza cuyo cobro fue
// otro día. Casos reales: Puerto Escondido 1216 (21-nov, O0-261100729 oculto,
// su cargo en la 1214 del 19-nov) y CEDIS 142 (27-nov, global A0-261114493:
// transferencias con cargo aquí y DEPOSITO EN EFECTIVO informativo).
jest.mock('../../../shared/models/postgres', () => ({
  AccountPlan: {}, Terminal: {}, CfdiMappingRule: {}, PolizaMovimiento: {}, Poliza: {}, CentroCosto: {},
}));
const { sequelize } = require('../../../config/database.postgres');
const {
  _ticketsPropiosOtroDia, _armarFilasTicketsOtroDia, _ticketsCobradosOtroDia, _construirWorkbookPoliza,
} = require('./poliza.service');

const mov = (extra) => ({ debe: 0, haber: 0, tipoOrigen: 'Venta', tipoComprobante: 'I', metodoPago: 'PUE', ...extra });

describe('_ticketsPropiosOtroDia', () => {
  test('toma Cargo, COBRO-DIA-REAL y depósitos no conciliados; ignora abonos, pendientes, SF, PPD y cobros de otra sucursal', () => {
    const poliza = { depositosEfectivoNoConciliados: [{ serie: 'A0-261000318', monto: 20760.16, cfdiUuid: 'G1' }] };
    const movimientos = [
      mov({ cfdiUuid: 'G1', serie: 'A0-261114493', serieVentaTicket: 'A0', folioVentaTicket: '261001746', debe: 31206.31, formaPago: '03' }),
      mov({ cfdiUuid: 'G1', serie: 'A0-261114493', debe: 0, haber: 272204.84 }),
      mov({ cfdiUuid: 'F1', serie: 'O0-261100523', serieVentaTicket: 'O0', folioVentaTicket: '261100729', debe: 1483.04, formaPago: '28', reglaNombre: 'COBRO-DIA-REAL', tipoOrigen: 'Cobro Sucursal' }),
      mov({ serieVentaTicket: 'A0', folioVentaTicket: '1', debe: 10, reglaNombre: 'COBRO-PENDIENTE-FACTURA' }),
      mov({ serieVentaTicket: 'A0', folioVentaTicket: '2', debe: 10, reglaNombre: 'SF' }),
      mov({ serieVentaTicket: 'A0', folioVentaTicket: '3', debe: 10, metodoPago: 'PPD' }),
      mov({ serieVentaTicket: 'B0', folioVentaTicket: '4', debe: 10, tipoOrigen: 'Cobro Sucursal' }),
      mov({ serieVentaTicket: 'A0', folioVentaTicket: '5', debe: 10, tipoOrigen: 'Venta Sin Cobro' }),
    ];
    const r = _ticketsPropiosOtroDia(poliza, movimientos);
    expect(r.map(p => [p.clave, p.tipo, p.monto, p.factura])).toEqual([
      ['A0|261001746', 'cargo', 31206.31, 'A0-261114493'],
      ['O0|261100729', 'oculto', 1483.04, 'O0-261100523'],
      ['A0|261000318', 'deposito', 20760.16, 'A0-261114493'],
    ]);
  });
});

describe('_armarFilasTicketsOtroDia', () => {
  const propios = [
    { clave: 'A0|261001746', tipo: 'cargo', ticket: 'A0-261001746', factura: 'A0-261114493', formaPago: '03', monto: 31206.31 },
    { clave: 'O0|261100729', tipo: 'oculto', ticket: 'O0-261100729', factura: 'O0-261100523', formaPago: '28', monto: 1483.04 },
    { clave: 'A0|261000318', tipo: 'deposito', ticket: 'A0-261000318', factura: 'A0-261114493', formaPago: 'DEP. EFECTIVO', monto: 20760.16 },
    { clave: 'A0|999', tipo: 'cargo', ticket: 'A0-999', factura: 'A0-X', formaPago: '01', monto: 5 }, // cobrado el mismo día
  ];
  const otras = [
    { clave: 'A0|261001746', polizaNumero: 133, fecha: '2026-11-23', ventaFecha: '2026-11-23', reglaNombre: 'COBRO-PENDIENTE-FACTURA' },
    { clave: 'O0|261100729', polizaNumero: 1214, fecha: '2026-11-19', ventaFecha: '2026-11-19', reglaNombre: 'COBRO-SIN-FACTURA' },
    { clave: 'A0|261000318', polizaNumero: 140, fecha: '2026-11-26', ventaFecha: '2026-11-26', reglaNombre: 'COBRO-PENDIENTE-FACTURA' },
    { clave: 'A0|999', polizaNumero: 142, fecha: '2026-11-27', reglaNombre: 'COBRO-PENDIENTE-FACTURA' }, // mismo día: no cuenta
  ];

  test('una fila por ticket con evidencia de otro día, ordenadas por fecha del cobro', () => {
    const filas = _armarFilasTicketsOtroDia({ fechaPoliza: '2026-11-27', propios, otras });
    expect(filas).toEqual([
      { ticket: 'O0-261100729', factura: 'O0-261100523', formaPago: '28', monto: 1483.04, fechaCobro: '19/11/2026', polizaCobro: 1214, estado: 'Oculto aquí: su cargo está en la póliza 1214 del 19/11/2026' },
      { ticket: 'A0-261001746', factura: 'A0-261114493', formaPago: '03', monto: 31206.31, fechaCobro: '23/11/2026', polizaCobro: 133, estado: 'Cargo en esta póliza (pendiente de facturar en la póliza 133 del 23/11/2026)' },
      { ticket: 'A0-261000318', factura: 'A0-261114493', formaPago: 'DEP. EFECTIVO', monto: 20760.16, fechaCobro: '26/11/2026', polizaCobro: 140, estado: 'Depósito en efectivo no conciliado: informativo, sin cargo' },
    ]);
  });

  test('⚠ cargo aquí y también en otro día (doble)', () => {
    const [f] = _armarFilasTicketsOtroDia({
      fechaPoliza: '2026-11-18',
      propios: [{ clave: 'M0|261101471', tipo: 'cargo', ticket: 'M0-261101471', factura: 'M0-261100496', formaPago: '03', monto: 5997.68 }],
      otras: [{ clave: 'M0|261101471', polizaNumero: 1012, fecha: '2026-11-17', reglaNombre: 'Reg 1A — Venta PUE Efectivo 16%' }],
    });
    expect(f.estado).toBe('⚠ Cargo aquí y también en la póliza 1012 del 17/11/2026');
    expect(f.fechaCobro).toBe('17/11/2026');
  });

  test('⚠ oculto aquí sin cargo en ninguna otra póliza (dinero que no sale)', () => {
    const [f] = _armarFilasTicketsOtroDia({
      fechaPoliza: '2026-12-04',
      propios: [{ clave: 'E0|261200304', tipo: 'oculto', ticket: 'E0-261200304', factura: 'E0-261200047', formaPago: '03', monto: 25225.86 }],
      otras: [{ clave: 'E0|261200304', polizaNumero: 802, fecha: '2026-12-03', ventaFecha: '2026-12-03', reglaNombre: 'COBRO-PENDIENTE-FACTURA' }],
    });
    expect(f.estado).toBe('⚠ Oculto aquí y sin cargo en ninguna otra póliza');
    expect(f.polizaCobro).toBe(802);
  });
});

describe('_ticketsCobradosOtroDia', () => {
  beforeEach(() => { jest.spyOn(sequelize, 'query').mockReset(); });
  afterAll(() => jest.restoreAllMocks());

  test('consulta una sola vez las otras pólizas vigentes por (serie, folio) del ticket', async () => {
    sequelize.query.mockResolvedValue([
      { serie: 'O0', folio: '261100729', polizaNumero: 1214, fecha: '2026-11-19', ventaFecha: '2026-11-19', reglaNombre: 'COBRO-SIN-FACTURA' },
    ]);
    const poliza = { id: 2027, tipo: 'I', rfc: 'CCO011113663', fecha: '2026-11-21', depositosEfectivoNoConciliados: [] };
    const filas = await _ticketsCobradosOtroDia(poliza, [
      mov({ serie: 'O0-261100523', serieVentaTicket: 'O0', folioVentaTicket: '261100729', debe: 1483.04, formaPago: '28', reglaNombre: 'COBRO-DIA-REAL', tipoOrigen: 'Cobro Sucursal' }),
    ]);
    expect(sequelize.query).toHaveBeenCalledTimes(1);
    const [sql, opts] = sequelize.query.mock.calls[0];
    expect(sql).toMatch(/p\.estado <> 'cancelada'/);
    expect(opts.replacements).toMatchObject({ id: 2027, rfc: 'CCO011113663', fecha: '2026-11-21', pares: [['O0', '261100729']] });
    expect(filas).toHaveLength(1);
    expect(filas[0].estado).toBe('Oculto aquí: su cargo está en la póliza 1214 del 19/11/2026');
  });

  test('sin tickets o póliza que no es de Ingreso: no consulta', async () => {
    expect(await _ticketsCobradosOtroDia({ tipo: 'D' }, [mov({ serieVentaTicket: 'A0', folioVentaTicket: '1', debe: 1 })])).toEqual([]);
    expect(await _ticketsCobradosOtroDia({ tipo: 'I', depositosEfectivoNoConciliados: [] }, [])).toEqual([]);
    expect(sequelize.query).not.toHaveBeenCalled();
  });
});

describe('_construirWorkbookPoliza: hoja "Tickets cobrados otro día"', () => {
  const poliza = { tipo: 'I', numero: 142, fecha: '2026-11-27', concepto: 'Ingresos por Ventas Suc. CEDIS Día: 27/11/2026', movimientos: [] };
  const fila = { ticket: 'A0-1', factura: 'A0-G', formaPago: '03', monto: 10, fechaCobro: '26/11/2026', polizaCobro: 140, estado: '⚠ Cargo aquí y también en la póliza 140 del 26/11/2026' };

  test('sale con sus columnas cuando hay filas', () => {
    const wb = _construirWorkbookPoliza(poliza, [], new Date('2026-11-27T12:00:00Z'), new Map(), [], [], null, false, [], null, [fila]);
    const ws = wb.getWorksheet('Tickets cobrados otro día');
    expect(ws).toBeTruthy();
    expect(ws.getRow(1).values.slice(1)).toEqual(['Ticket', 'Factura timbrada aquí', 'Forma de pago', 'Monto', 'Fecha del cobro', 'Póliza del cobro', 'Cómo quedó']);
    expect(ws.getRow(2).getCell('estado').value).toBe(fila.estado);
  });

  test('no sale cuando no hay filas', () => {
    const wb = _construirWorkbookPoliza(poliza, [], new Date('2026-11-27T12:00:00Z'), new Map(), [], [], null, false, [], null, []);
    expect(wb.getWorksheet('Tickets cobrados otro día')).toBeUndefined();
  });
});
