'use strict';

jest.mock('../polizas/repositories/poliza.repository', () => ({
  findByIdLight: jest.fn(),
}));

const repo = require('../polizas/repositories/poliza.repository');
const { getMovimientosPorPoliza } = require('./conciliacion-manual-poliza-movimientos.service');

function polizaFixture(movimientos) {
  return {
    id: 348, numero: 802, tipo: 'I', fecha: '2026-10-15', estado: 'contabilizada',
    movimientos,
  };
}

describe('getMovimientosPorPoliza', () => {
  beforeEach(() => jest.clearAllMocks());

  it('lanza NotFoundError si la póliza no existe', async () => {
    repo.findByIdLight.mockResolvedValueOnce(null);

    await expect(getMovimientosPorPoliza(999, { serie: 'E0', folioExterno: '1' }))
      .rejects.toThrow('Póliza');
  });

  it('marca esLaLineaBuscada=true solo en la línea cuya serieVentaTicket-folioVentaTicket calza con la CxC', async () => {
    repo.findByIdLight.mockResolvedValueOnce(polizaFixture([
      { id: 1, orden: 2, concepto: 'IVA', debe: '100.00', haber: '0.00', cuenta: null, centroCostoObj: null, centroCosto: null, serieVentaTicket: 'E0', folioVentaTicket: '260700017', facturaUuid: 'uuid-1' },
      { id: 2, orden: 1, concepto: 'Venta', debe: '0.00', haber: '100.00', cuenta: { codigo: '401-01', nombre: 'Ventas' }, centroCostoObj: { clave: 'MTY', sucursal: 'Monterrey' }, centroCosto: null, serieVentaTicket: 'B0', folioVentaTicket: '999999', facturaUuid: 'uuid-2' },
    ]));

    const resultado = await getMovimientosPorPoliza(348, { serie: 'E0', folioExterno: '260700017' });

    // Además ordena por `orden` (la fixture viene a propósito con orden 2 antes de 1).
    expect(resultado.movimientos.map((m) => m.id)).toEqual([2, 1]);
    expect(resultado.movimientos.find((m) => m.id === 1).esLaLineaBuscada).toBe(true);
    expect(resultado.movimientos.find((m) => m.id === 2).esLaLineaBuscada).toBe(false);
    expect(resultado.polizaId).toBe(348);
    expect(resultado.polizaNumero).toBe(802);
  });

  it('ninguna línea sale marcada si la CxC no viene con serie/folioExterno (null, no false sin motivo)', async () => {
    repo.findByIdLight.mockResolvedValueOnce(polizaFixture([
      { id: 1, orden: 1, concepto: 'Venta', debe: '0.00', haber: '100.00', cuenta: null, centroCostoObj: null, centroCosto: null, serieVentaTicket: 'E0', folioVentaTicket: '1', facturaUuid: null },
    ]));

    const resultado = await getMovimientosPorPoliza(348, { serie: null, folioExterno: null });

    expect(resultado.movimientos[0].esLaLineaBuscada).toBe(false);
  });

  it('ninguna línea sale marcada si la CxC no matchea ninguna línea real de la póliza', async () => {
    repo.findByIdLight.mockResolvedValueOnce(polizaFixture([
      { id: 1, orden: 1, concepto: 'Venta', debe: '0.00', haber: '100.00', cuenta: null, centroCostoObj: null, centroCosto: null, serieVentaTicket: 'E0', folioVentaTicket: '1', facturaUuid: null },
    ]));

    const resultado = await getMovimientosPorPoliza(348, { serie: 'Z0', folioExterno: '999' });

    expect(resultado.movimientos.every((m) => !m.esLaLineaBuscada)).toBe(true);
  });

  it('2+ líneas de la misma venta (debe/haber de IVA desglosado): ambas comparten serieVentaTicket-folioVentaTicket y ambas se marcan', async () => {
    repo.findByIdLight.mockResolvedValueOnce(polizaFixture([
      { id: 1, orden: 1, concepto: 'Venta (base)', debe: '0.00', haber: '862.07', cuenta: null, centroCostoObj: null, centroCosto: null, serieVentaTicket: 'E0', folioVentaTicket: '260700017', facturaUuid: 'uuid-1' },
      { id: 2, orden: 2, concepto: 'IVA', debe: '0.00', haber: '137.93', cuenta: null, centroCostoObj: null, centroCosto: null, serieVentaTicket: 'E0', folioVentaTicket: '260700017', facturaUuid: 'uuid-1' },
    ]));

    const resultado = await getMovimientosPorPoliza(348, { serie: 'E0', folioExterno: '260700017' });

    expect(resultado.movimientos.every((m) => m.esLaLineaBuscada)).toBe(true);
  });
});
