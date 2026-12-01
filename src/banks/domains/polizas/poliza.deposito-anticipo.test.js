'use strict';

// CONSTRUCASA 30-nov (2026-12-01, pedido del usuario; póliza 1927): ESCUDO GH BIENES RAICES
// pagó los anticipos OPA-01555/01556/01557 con SPEI BBVA 062025/062023/062022. El Cargo
// 'Venta Sin Cobro' de la recepción del anticipo se quita del export: salían solo los abonos.
jest.mock('../../../shared/models/postgres', () => ({
  AccountPlan: {
    findAll: jest.fn(async () => [
      { id: 1, codigo: '1102011001', nombre: 'BBVA' },
      { id: 2, codigo: '1102012001', nombre: 'Banamex' },
    ]),
    findOne: jest.fn(async () => null),
  },
  Terminal: { findAll: jest.fn(async () => []) },
  CfdiMappingRule: {}, PolizaMovimiento: {}, Poliza: {}, CentroCosto: {},
}));
jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));

const BankMovement = require('../banks/BankMovement.model');
const {
  _depositosPropiosDeAnticipo: propios,
  _esCargoAnticipoSinCobro: esCargo,
  _renglonesDepositoAnticipos: renglones,
  _inyectarDepositosAnticipo: inyectar,
} = require('./poliza.service');

const UUID = '718B9F74-3980-413E-BD3E-7BED0858D2C5';
const REGLA = 'Reg 22C — Recepción Anticipo por Descripción';
const cargo = (extra = {}) => ({
  tipoOrigen: 'Venta Sin Cobro', reglaNombre: REGLA, debe: '129807.84', haber: '0.00',
  concepto: 'OPA-01555', cfdiUuid: UUID, centroCosto: '211', cuenta: { id: 9, codigo: '1102011005' }, ...extra,
});
const dep = (extra = {}) => ({
  _id: 'd1', folio: '062025', banco: 'BBVA', deposito: 129807.84, status: 'identificado', isActive: true,
  erpLinks: [{ serie: 'OPA', folioExterno: '01555' }], ...extra,
});

test('qué es un cargo de anticipo sin cobro', () => {
  expect(esCargo(cargo())).toBe(true);
  expect(esCargo(cargo({ reglaNombre: 'Reg 22C-DESC — Recepción Anticipo por Descripción Efectivo' }))).toBe(true);
  expect(esCargo(cargo({ tipoOrigen: 'Venta' }))).toBe(false);
  expect(esCargo(cargo({ reglaNombre: 'Reg 22C — Factura Final Anticipo PUE (formaPago 30)' }))).toBe(false);
  expect(esCargo(cargo({ concepto: 'Anticipo' }))).toBe(false);
  expect(esCargo(cargo({ debe: '0.00', haber: '129807.84' }))).toBe(false);
});

test('depósito propio de la OPA que cuadra (±$1): se usa', () => {
  expect(propios(cargo(), [dep()])).toEqual([dep()]);
  expect(propios(cargo({ debe: '129808.50' }), [dep()])).toEqual([dep()]);
  // Dos depósitos solo de esa OPA que juntos la pagan.
  const a = dep({ _id: 'a', folio: '062030', deposito: 100000 });
  const b = dep({ _id: 'b', folio: '062031', deposito: 29807.84 });
  expect(propios(cargo(), [b, a])).toEqual([a, b]);
});

test('no se usa: depósito compartido con facturas, otro monto, sin identificar o de otra OPA', () => {
  // 050594: B0-261000781 + OPA-01082 — el depósito completo ya sale en el renglón de la factura.
  const mixto = dep({ deposito: 27109.62, erpLinks: [{ serie: 'B0', folioExterno: '261000781' }, { serie: 'OPA', folioExterno: '01555' }] });
  expect(propios(cargo({ debe: '978.10' }), [mixto])).toBeNull();
  expect(propios(cargo({ debe: '129000.00' }), [dep()])).toBeNull();
  expect(propios(cargo(), [dep({ status: 'no_identificado' })])).toBeNull();
  expect(propios(cargo(), [dep({ isActive: false })])).toBeNull();
  // Copia inactiva (borrada) ligada a la misma OPA: no estorba.
  expect(propios(cargo(), [dep(), dep({ _id: 'x', folio: '062099', isActive: false })])).toEqual([dep()]);
  expect(propios(cargo(), [dep({ erpLinks: [{ serie: 'OPA', folioExterno: '01556' }] })])).toBeNull();
  expect(propios(cargo(), [])).toBeNull();
  // Uno propio y otro compartido: no se adivina.
  expect(propios(cargo(), [dep({ deposito: 100000 }), { ...mixto, _id: 'm', deposito: 29807.84 }])).toBeNull();
});

test('renglón: banco real, folio del depósito en columna C, cliente / OPA, subcódigo 21', async () => {
  BankMovement.find.mockReturnValue({ lean: async () => [dep(), dep({ _id: 'd2', folio: '060077', erpLinks: [] })] });
  const nombres = new Map([[UUID, 'ESCUDO GH BIENES RAICES']]);
  const r = await renglones([cargo(), cargo({ concepto: 'OPA-01016', debe: '275.62' })], nombres);
  expect(r).toEqual([{
    cuenta: { id: 1, codigo: '1102011001', nombre: 'BBVA' }, serie: '062025',
    concepto: 'ESCUDO GH BIENES RAICES / OPA-01555', centroCosto: '211',
    debe: 129807.84, haber: 0, cfdiUuid: UUID, _subcodigo: 21, _categoria: null, _ordenCobro: 4,
  }]);
});

test('el mismo depósito no se usa dos veces', async () => {
  BankMovement.find.mockReturnValue({ lean: async () => [dep()] });
  const r = await renglones([cargo(), cargo({ cfdiUuid: 'OTRO' })], new Map());
  expect(r).toHaveLength(1);
});

test('banco sin cuenta propia: se queda en la cuenta de la línea', async () => {
  BankMovement.find.mockReturnValue({ lean: async () => [dep({ banco: 'HSBC' })] });
  const r = await renglones([cargo()], new Map());
  expect(r[0].cuenta).toEqual({ id: 9, codigo: '1102011005' });
});

test('sin depósitos ligados no se consulta nada más ni se agrega renglón', async () => {
  BankMovement.find.mockReturnValue({ lean: async () => [] });
  expect(await renglones([cargo()], new Map())).toEqual([]);
  expect(await renglones([], new Map())).toEqual([]);
});

test('se inyecta en el bloque donde están los abonos del anticipo', () => {
  const contado = { movs: [{ cfdiUuid: 'X', debe: 0, haber: 10 }] };
  const otro = { movs: [{ cfdiUuid: UUID, debe: 0, haber: 111903.31 }] };
  const r = { cfdiUuid: UUID, debe: 129807.84 };
  inyectar([contado, otro], [r]);
  expect(otro.movs).toContain(r);
  expect(contado.movs).not.toContain(r);
});
