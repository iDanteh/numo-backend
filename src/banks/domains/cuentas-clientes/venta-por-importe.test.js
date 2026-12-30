'use strict';

// 2026-12-29 (usuario): "si un depósito no diga quién pagó, Numo podría buscar si una sola venta
// pendiente tiene ese importe exacto y sugerirla... ojo solo debe sugerirlo". BBVA 067722 $723,106.37.
jest.mock('../erp/erp-sync.service', () => ({ sincronizarCuentasPendientes: jest.fn(), obtenerCuentaPorSerieFolio: jest.fn() }));
jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));
jest.mock('./VentaSugerida.model', () => ({ bulkWrite: jest.fn().mockResolvedValue({}) }));

const erp = require('../erp/erp-sync.service');
const BankMovement = require('../banks/BankMovement.model');
const VentaSugerida = require('./VentaSugerida.model');
const imp = require('./venta-por-importe');
const { _calcularPorImporte, _quitarImporteYaLigado } = require('./cuentas-clientes.service');

const kore = (id, folio, saldoActual, extra = {}) => ({ id, serieExterna: 'G1', folioExterno: folio, serieFactura: 'G1', folioFactura: '261200023',
  fechaCreacion: '2026-12-17T16:00:00Z', total: saldoActual, saldoActual, nombrePersona: 'INGENIERIA Y DESARROLLO  INMOBILIARIO ', ...extra });
const G1 = kore('k1', '261200016', 723106.37);
const dep = (id, deposito, extra = {}) => ({ id, deposito, fecha: '2026-12-28T00:00:00Z', candidatos: [], clase: 'cliente', yaLigado: null, ventaSugerida: null, ...extra });
const c = (id, saldo, fecha = '2026-12-17T16:00:00Z') => ({ id, saldo, fecha });
const d = (id, monto, fecha = '2026-12-28T00:00:00Z') => ({ id, monto, fecha });
const ligados = movs => BankMovement.find.mockReturnValue({ select: () => ({ lean: async () => movs }) });
const guardado = () => Object.fromEntries(VentaSugerida.bulkWrite.mock.calls[0][0].map(o => [o.updateOne.filter.movId, o.updateOne.update.$set]));

beforeEach(() => { jest.clearAllMocks(); imp._limpiarCache(); ligados([]); erp.sincronizarCuentasPendientes.mockResolvedValue({ raw: [G1, kore('k2', '261200099', 500)] }); });

describe('emparejar', () => {
  const uno = (x, todos, cuentas) => imp.emparejar([x], todos ?? [x], cuentas);
  test('una sola cuenta con ese saldo → esa', () => {
    expect(uno(d('a', 723106.37), null, [c('k1', 723106.37), c('k2', 500)]).get('a').id).toBe('k1');
  });
  test('dos ventas con el importe, aunque una sea posterior → nada', () => {
    expect(uno(d('a', 1500), null, [c('k1', 1500), c('k2', 1500, '2026-12-31T16:00:00Z')]).size).toBe(0);
  });
  test('otro depósito sin identificar con el mismo importe → nada', () => {
    expect(uno(d('a', 1500), [d('a', 1500), d('b', 1500)], [c('k1', 1500)]).size).toBe(0);
  });
  test('venta posterior al depósito, sin fecha, importe distinto o muy chico → nada', () => {
    expect(uno(d('a', 1500), null, [c('k1', 1500, '2026-12-30T16:00:00Z')]).size).toBe(0);
    expect(uno(d('a', 1500), null, [c('k1', 1500, null)]).size).toBe(0);
    expect(uno(d('a', 1500), null, [c('k1', 1500.01)]).size).toBe(0);
    expect(uno(d('a', 99), null, [c('k1', 99)]).size).toBe(0);
  });
});

test('no aplica con cliente probable, ligado, efectivo o plataforma', () => {
  expect(imp.aplica(dep('a', 1))).toBe(true);
  for (const x of [{ candidatos: [{}] }, { yaLigado: {} }, { clase: 'efectivo' }, { clase: 'plataforma' }]) expect(imp.aplica(dep('a', 1, x))).toBe(false);
});

describe('cálculo', () => {
  test('067722: guarda la venta y el cliente, y solo escribe en ventas sugeridas', async () => {
    const r = await _calcularPorImporte([dep('067722', 723106.37), dep('otro', 88.5)]);
    expect(r).toEqual({ depositos: 2, conVenta: 1 });
    expect(guardado()['067722']).toMatchObject({ tipo: 'importe_unico', porImporte: true, rfc: null, nombre: 'INGENIERIA Y DESARROLLO INMOBILIARIO',
      cuentas: [{ remision: 'G1-261200016', factura: 'G1-261200023', saldo: 723106.37 }] });
    expect(guardado().otro).toMatchObject({ tipo: null, porImporte: true, cuentas: [] });
    expect(Object.keys(BankMovement)).toEqual(['find']); // Bancos: solo lectura
  });
  test('un depósito CON cliente probable del mismo importe también estorba', async () => {
    await _calcularPorImporte([dep('a', 723106.37), dep('b', 723106.37, { candidatos: [{ nombre: 'X' }] })]);
    expect(guardado().a.tipo).toBeNull();
    expect(guardado().b).toBeUndefined();
  });
  test('venta que ya tiene otro depósito ligado → nada', async () => {
    ligados([{ banco: 'BBVA', deposito: 1, erpLinks: [{ erpId: 'k1' }] }]);
    expect((await _calcularPorImporte([dep('a', 723106.37)])).conVenta).toBe(0);
  });
  test('Kore falla en una ventana o contesta vacío → no guarda nada', async () => {
    erp.sincronizarCuentasPendientes.mockResolvedValueOnce({ raw: [G1] }).mockRejectedValueOnce(new Error('429'));
    await expect(_calcularPorImporte([dep('a', 723106.37)])).rejects.toThrow('429');
    erp.sincronizarCuentasPendientes.mockResolvedValueOnce({ raw: [] });
    await expect(_calcularPorImporte([dep('a', 723106.37)])).rejects.toThrow('Kore');
    expect(VentaSugerida.bulkWrite).not.toHaveBeenCalled();
  });
  test('de día, si todos ya tienen cálculo no se pregunta a Kore', async () => {
    await _calcularPorImporte([dep('a', 5000, { ventaSugerida: { tipo: null } })], { soloNuevos: true });
    expect(erp.sincronizarCuentasPendientes).not.toHaveBeenCalled();
  });
  test('6 ventanas de hasta 30 días, una por una y sin nombre', async () => {
    await imp.cuentasConSaldo(); await imp.cuentasConSaldo();
    expect(erp.sincronizarCuentasPendientes).toHaveBeenCalledTimes(6);
    for (const [p] of erp.sincronizarCuentasPendientes.mock.calls) {
      expect(new Date(p.fechaHasta) - new Date(p.fechaDesde)).toBeLessThanOrEqual(30 * 86400000);
      expect(p.nombrePersona).toBeUndefined();
    }
  });
});

test('al listar: la venta que ya se ligó en Bancos deja de sugerirse', async () => {
  const x = dep('a', 723106.37, { ventaSugerida: { tipo: 'importe_unico', nombre: 'X', cuentas: [{ id: 'k1' }] } });
  await _quitarImporteYaLigado([x]);
  expect(x.ventaSugerida.tipo).toBe('importe_unico');
  ligados([{ banco: 'BBVA', deposito: 1, erpLinks: [{ erpId: 'k1' }] }]);
  await _quitarImporteYaLigado([x]);
  expect(x.ventaSugerida).toMatchObject({ tipo: null, cuentas: [] });
});

test('al abrir: sigue pendiente solo con el mismo saldo', async () => {
  const cta = { remision: 'G1-261200016' };
  erp.obtenerCuentaPorSerieFolio.mockResolvedValueOnce({ saldoActual: 723106.37 }).mockResolvedValueOnce({ saldoActual: 100 }).mockResolvedValueOnce(null);
  expect(await imp.siguePendiente(cta, 723106.37)).toBe(true);
  expect(await imp.siguePendiente(cta, 723106.37)).toBe(false);
  expect(await imp.siguePendiente(cta, 723106.37)).toBe(false);
});
