'use strict';

// Leyenda de pagos mixtos en la ficha de efectivo (2026-12-30).
const mockLean = v => ({ select: () => ({ lean: async () => v }) });
jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));
jest.mock('../erp/KoreRemision.model', () => ({ find: jest.fn() }));
jest.mock('../erp/kore-remisiones.service', () => ({ infoRemisiones: jest.fn() }));

const BankMovement = require('../banks/BankMovement.model');
const KoreRemision = require('../erp/KoreRemision.model');
const { infoRemisiones } = require('../erp/kore-remisiones.service');
const { agregarPagoMixto, armarPagoMixto } = require('./reportes-por-facturar.fichas-pago-mixto');

const ABONOS = [
  { fecha: '2026-09-30T14:27:59Z', movimiento: 'ABO-260930472', forma: 'TRANSFERENCIA', importe: 101.48, saldo: 5823.74, idNumo: '140204436' },
  { fecha: '2026-09-30T14:40:11Z', movimiento: 'CPF-260904279', forma: 'EFECTIVO', importe: 5586.72, saldo: 237.02, idNumo: null },
  { fecha: '2026-09-30T15:12:39Z', movimiento: 'RET-260921370', forma: 'DE BON-318867', importe: 237.02, saldo: 0, idNumo: null },
];
const DEPOSITO = { folio: '049722', fecha: '2026-09-29T00:00:00Z', deposito: 13000, concepto: 'SPEI RECIBIDOBANCOPPEL / 0140204436 137', erpLinks: [{ serie: 'A0', folioExterno: '260803088' }] };
const LEYENDA = {
  pagos: [
    { forma: 'TRANSFERENCIA', importe: 101.48, fecha: '2026-09-29', movimiento: 'ABO-260930472', idNumo: '049722', totalDeposito: 13000 },
    { forma: 'EFECTIVO', importe: 5586.72, fecha: '2026-09-30', movimiento: 'CPF-260904279' },
  ],
  ajustes: [{ tipo: 'Bonificación', folio: 'BON-318867', fecha: '2026-09-30', importe: 237.02 }],
  saldadaEl: '2026-09-30',
};
const fila = (extra = {}) => ({ remision: 'A0-260803088', cobro: 'CPF-260904279', concepto: 'efectivoPorFacturar', importe: 5586.72, _fechaCreacion: '2026-08-20T18:00:00Z', ...extra });
const memoria = abonos => KoreRemision.find.mockReturnValue(mockLean(abonos ? [{ serie: 'A0', folio: '260803088', abonos }] : []));

beforeEach(() => {
  jest.clearAllMocks();
  BankMovement.find.mockReturnValue(mockLean([DEPOSITO]));
  infoRemisiones.mockResolvedValue({ info: new Map([['A0|260803088', { abonos: ABONOS }]]) });
});

test('caso 049722: cada pago con su fecha (la del banco en la transferencia), bonificación y saldada; el importe no cambia', async () => {
  memoria(ABONOS);
  const d = fila();
  expect(await agregarPagoMixto({ rfc: 'X', filas: [d] })).toEqual([]);
  expect(d.pagoMixto).toEqual(LEYENDA);
  expect([d.importe, d.concepto]).toEqual([5586.72, 'efectivoPorFacturar']);
  expect(infoRemisiones).not.toHaveBeenCalled();
});

test('a Kore solo se le pregunta si la venta tiene depósito ligado y la memoria no trae el cobro', async () => {
  memoria(ABONOS.slice(0, 1));
  const d = fila();
  await agregarPagoMixto({ rfc: 'X', filas: [d] });
  expect(infoRemisiones).toHaveBeenCalledTimes(1);
  expect(d.pagoMixto).toEqual(LEYENDA);

  infoRemisiones.mockClear();
  BankMovement.find.mockReturnValue(mockLean([]));
  const sinDeposito = fila();
  await agregarPagoMixto({ rfc: 'X', filas: [sinDeposito] });
  expect(infoRemisiones).not.toHaveBeenCalled();
  expect(sinDeposito.pagoMixto).toBeUndefined();
});

test('el depósito de otra serie con el mismo folio no cuenta; soloMemoria no pregunta a Kore', async () => {
  memoria(null);
  BankMovement.find.mockReturnValue(mockLean([{ ...DEPOSITO, erpLinks: [{ serie: 'B0', folioExterno: '260803088' }] }]));
  await agregarPagoMixto({ rfc: 'X', filas: [fila()] });
  BankMovement.find.mockReturnValue(mockLean([DEPOSITO]));
  await agregarPagoMixto({ rfc: 'X', filas: [fila()], soloMemoria: true });
  expect(infoRemisiones).not.toHaveBeenCalled();
});

test('dos pagos en efectivo (Antonina), solo transferencia o un pago cancelado: no es mixto', () => {
  const m = (movimiento, forma, importe) => ({ fecha: '2026-12-24T18:00:00Z', movimiento, forma, importe, saldo: 0 });
  expect(armarPagoMixto([m('ABO-1', 'EFECTIVO', 3065), m('CPF-2', 'EFECTIVO', 5981.54), m('RET-3', 'DE BON-335154', 376.94)])).toBeNull();
  expect(armarPagoMixto([m('ABO-1', 'TRANSFERENCIA', 10)])).toBeNull();
  expect(armarPagoMixto([m('ABO-1', 'TRANSFERENCIA', 10), m('ABO-1', 'TRANSFERENCIA', -10), m('CPF-2', 'EFECTIVO', 10)])).toBeNull();
  expect(armarPagoMixto(null)).toBeNull();
});

test('caso A0-261203917: la memoria trae la bonificación en `origen` con la forma en null; sale con su fecha', () => {
  const m = (fecha, movimiento, forma, importe, saldo, origen = null) => ({ fecha, movimiento, origen, forma, importe, saldo, idNumo: null });
  const r = armarPagoMixto([
    m('2026-12-23T14:29:59Z', 'CPF-261203799', 'EFECTIVO', 11963.18, 21333.88),
    m('2026-12-23T14:30:45Z', 'CPF-261203801', 'EFECTIVO', 2, 21331.88),
    m('2026-12-23T14:39:09.043Z', 'CPF-261203803', 'TRANSFERENCIA', 20000, 1331.88),
    m('2026-12-23T14:39:09.214Z', 'RET-261216411', null, 1331.88, 0, 'BON-334859'),
  ]);
  expect(r.ajustes).toEqual([{ tipo: 'Bonificación', folio: 'BON-334859', fecha: '2026-12-23', importe: 1331.88 }]);
  expect([...r.pagos, ...r.ajustes].reduce((t, x) => t + x.importe, 0)).toBeCloseTo(33297.06, 2);
});

test('un solo cobro con dos formas: cada parte con su importe', () => {
  const r = armarPagoMixto([{ fecha: '2026-12-24T18:00:00Z', movimiento: 'CPF-1', forma: 'EFECTIVO + TARJETA DE DEBITO', importe: 300, saldo: 50 }], [],
    new Map([['CPF-1', [{ forma: 'efectivo', importe: 100 }, { forma: 'tarjeta', importe: 200 }]]]));
  expect(r.pagos.map(p => [p.forma, p.importe, p.fecha])).toEqual([['EFECTIVO', 100, '2026-12-24'], ['TARJETA', 200, '2026-12-24']]);
  expect(r.saldadaEl).toBeNull();
});

test('si Bancos falla, la ficha sale sin la leyenda', async () => {
  BankMovement.find.mockImplementation(() => { throw new Error('mongo'); });
  const d = fila();
  await expect(agregarPagoMixto({ rfc: 'X', filas: [d] })).resolves.toEqual([]);
  expect(d.pagoMixto).toBeUndefined();
});
