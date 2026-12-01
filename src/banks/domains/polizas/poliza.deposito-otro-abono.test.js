const { _esDepositoDeOtroAbono } = require('./poliza.service');

// EUSTORGIO MAYA FIGUEROA A0-261003290 (2026-12-01): depósito BBVA 054314 del
// 22-oct, $5,000, único ligado a la factura.
const dep = (extra = {}) => ({ referencia: '054314', montoBancoReal: 5000, _facturasDeposito: 1, _montoAplicado: null, _distanciaDias: 39, ...extra });

test('depósito lejano que no cuadra con el cobro es de otro abono', () => {
  expect(_esDepositoDeOtroAbono(dep(), 5839.43)).toBe(true);
  expect(_esDepositoDeOtroAbono(dep({ _distanciaDias: 32 }), 3707.02)).toBe(true);
});

test('se conserva si está cerca del día, si cuadra o si no se sabe cuánto aplicó', () => {
  expect(_esDepositoDeOtroAbono(dep({ _distanciaDias: 1 }), 5839.43)).toBe(false);
  expect(_esDepositoDeOtroAbono(dep(), 5000.05)).toBe(false);
  expect(_esDepositoDeOtroAbono(dep({ _montoAplicado: 3707.02 }), 3707.02)).toBe(false);
  expect(_esDepositoDeOtroAbono(dep({ _facturasDeposito: 3 }), 5839.43)).toBe(false);
  expect(_esDepositoDeOtroAbono(dep({ _distanciaDias: null }), 5839.43)).toBe(false);
  expect(_esDepositoDeOtroAbono(null, 100)).toBe(false);
});

test('efectivo en caja propia: depósito de otro monto no es suyo aunque esté cerca del día', () => {
  const ef = { efectivoCajaPropia: true };
  expect(_esDepositoDeOtroAbono(dep({ _distanciaDias: 2 }), 5839.43, ef)).toBe(true);
  expect(_esDepositoDeOtroAbono(dep({ _distanciaDias: 2, _montoAplicado: 1200 }), 3707.02, ef)).toBe(true);
});

test('efectivo en caja propia: se conserva si el depósito aplicó ese monto (±$1) o no se sabe cuánto', () => {
  const ef = { efectivoCajaPropia: true };
  expect(_esDepositoDeOtroAbono(dep(), 5000, ef)).toBe(false);
  expect(_esDepositoDeOtroAbono(dep({ montoBancoReal: 7628 }), 7627.29, ef)).toBe(false);
  expect(_esDepositoDeOtroAbono(dep({ montoBancoReal: 9000, _montoAplicado: 5839.43 }), 5839.43, ef)).toBe(false);
  expect(_esDepositoDeOtroAbono(dep({ _facturasDeposito: 3 }), 5839.43, ef)).toBe(false);
  expect(_esDepositoDeOtroAbono(null, 100, ef)).toBe(false);
});

test('qué cuenta como efectivo en caja propia', () => {
  const { _esEfectivoCajaPropia } = require('./poliza.service');
  expect(_esEfectivoCajaPropia({ formaPago: '01', serie: 'A0-261009717' })).toBe(true);
  expect(_esEfectivoCajaPropia({ formaPago: '01', serie: 'EFECTIVO-COS' })).toBe(false);
  expect(_esEfectivoCajaPropia({ formaPago: '01', serie: 'PXA' })).toBe(false);
  expect(_esEfectivoCajaPropia({ formaPago: '01', serie: 'DEP. PTO' })).toBe(false);
  expect(_esEfectivoCajaPropia({ formaPago: '03', serie: 'A0-1' })).toBe(false);
});
