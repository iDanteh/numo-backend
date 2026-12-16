'use strict';

jest.mock('../../../config/database.postgres', () => ({
  sequelize: { query: jest.fn() },
}));

const { sequelize } = require('../../../config/database.postgres');
const { buscarPolizaPorCxcs } = require('./poliza-busqueda-por-cxc.repository');

describe('buscarPolizaPorCxcs', () => {
  beforeEach(() => jest.clearAllMocks());

  it('devuelve la póliza y el folio de CONTPAQ (de contado) para una CxC encontrada', async () => {
    sequelize.query.mockResolvedValueOnce([
      { serieFolio: 'E0-260700017', polizaId: 348, polizaNumero: 802, contpaqFolioContado: 802, contpaqFolioCredito: null },
    ]);

    const resultado = await buscarPolizaPorCxcs([{ serie: 'E0', folioExterno: '260700017' }]);

    expect(resultado.get('E0-260700017')).toEqual([
      { polizaId: 348, polizaNumero: 802, folioContpaq: 802 },
    ]);
  });

  it('devuelve array vacío si la CxC no matchea ninguna póliza', async () => {
    sequelize.query.mockResolvedValueOnce([]);

    const resultado = await buscarPolizaPorCxcs([{ serie: 'G0', folioExterno: '999999' }]);

    expect(resultado.get('G0-999999')).toEqual([]);
  });

  it('devuelve array vacío (sin consultar Postgres) para una CxC sin serie ni folioExterno', async () => {
    const resultado = await buscarPolizaPorCxcs([{ serie: null, folioExterno: null }]);

    expect(resultado.get(null)).toEqual([]);
    expect(sequelize.query).not.toHaveBeenCalled();
  });

  it('devuelve TODAS las pólizas no canceladas si la Serie-Folio matchea más de una (sin resolver ambigüedad, a pedido explícito)', async () => {
    sequelize.query.mockResolvedValueOnce([
      { serieFolio: 'B0-260801108', polizaId: 450, polizaNumero: 10, contpaqFolioContado: 10, contpaqFolioCredito: null },
      { serieFolio: 'B0-260801108', polizaId: 550, polizaNumero: 20, contpaqFolioContado: null, contpaqFolioCredito: 20 },
    ]);

    const resultado = await buscarPolizaPorCxcs([{ serie: 'B0', folioExterno: '260801108' }]);

    expect(resultado.get('B0-260801108')).toEqual([
      { polizaId: 450, polizaNumero: 10, folioContpaq: 10 },
      { polizaId: 550, polizaNumero: 20, folioContpaq: 20 },
    ]);
  });

  it('la query usa DISTINCT (una CxC con varias líneas en la misma póliza no debe duplicar el resultado)', async () => {
    sequelize.query.mockResolvedValueOnce([]);

    await buscarPolizaPorCxcs([{ serie: 'E0', folioExterno: '1' }]);

    const [sql] = sequelize.query.mock.calls[0];
    expect(sql).toMatch(/SELECT DISTINCT/);
  });

  it('la query excluye explícitamente las pólizas canceladas', async () => {
    sequelize.query.mockResolvedValueOnce([]);

    await buscarPolizaPorCxcs([{ serie: 'E0', folioExterno: '1' }]);

    const [sql, opts] = sequelize.query.mock.calls[0];
    expect(sql).toMatch(/estado\s*<>\s*:estadoExcluido/);
    expect(sql).toMatch(/cfdi_uuid IS NOT NULL/);
    expect(opts.replacements.estadoExcluido).toBe('cancelada');
  });
});
