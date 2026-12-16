'use strict';

// 2026-12-16 (usuario): "que cuando venga de ventas PPD te sugiera como otros ingresos y que cuando
// venga de cliente contado venga como posible anticipo" — en los ligados con sobrante y en los pendientes.
const { sugerenciaSinVenta, _yaLigado } = require('./cuentas-clientes.service');

const ligado = (tipoPago, deposito = 5386.97, pagado = 4404.97) => _yaLigado({ deposito, erpLinks: [{ serie: 'G0', folioExterno: '260901590', saldoPagado: pagado, total: pagado, tipoPago }] });

test('ligado con sobrante: venta de contado → posible anticipo; PPD → otros ingresos', () => {
  expect(sugerenciaSinVenta({ yaLigado: ligado('PUE'), candidatos: [] }, null)).toMatchObject({ tipo: 'anticipo', motivo: 'sobran 982.00 de G0-260901590 (venta de contado)' });
  expect(sugerenciaSinVenta({ yaLigado: ligado('PPD'), candidatos: [] }, null)).toMatchObject({ tipo: 'otros_ingresos' });
  // sobrante chico (variación) o sin tipo: nada
  expect(sugerenciaSinVenta({ yaLigado: ligado('PPD', 1000, 990), candidatos: [] }, null)).toBeNull();
  expect(sugerenciaSinVenta({ yaLigado: ligado(null), candidatos: [] }, null)).toBeNull();
});

test('pendiente sin cuentas en Kore: cliente PPD → otros ingresos; contado o sin dato → posible anticipo', () => {
  const d = { candidatos: [{ nombre: 'X' }], ventaSugerida: { tipo: null, aproximadas: [], sinPendientes: true } };
  expect(sugerenciaSinVenta(d, 'PPD').tipo).toBe('otros_ingresos');
  expect(sugerenciaSinVenta(d, 'PUE').tipo).toBe('anticipo');
  expect(sugerenciaSinVenta(d, null).tipo).toBe('anticipo');
});

test('si alguna venta cuadra (exacta o aproximada) no se sugiere nada', () => {
  expect(sugerenciaSinVenta({ yaLigado: ligado('PUE'), candidatos: [{}], ventaSugerida: { tipo: 'saldo' } }, null)).toBeNull();
  expect(sugerenciaSinVenta({ candidatos: [{}], ventaSugerida: { aproximadas: [{}], sinPendientes: true } }, 'PPD')).toBeNull();
});
