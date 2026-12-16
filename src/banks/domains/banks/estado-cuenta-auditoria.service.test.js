'use strict';

jest.mock('./EstadoCuentaAuditLog.model');
jest.mock('./ConciliacionRealRun.model');
jest.mock('../../shared/utils/logger', () => ({ logger: { warn: jest.fn(), error: jest.fn() } }));

const EstadoCuentaAuditLog = require('./EstadoCuentaAuditLog.model');
const ConciliacionRealRun = require('./ConciliacionRealRun.model');
const { logger } = require('../../shared/utils/logger');
const {
  registrarAuditoriaEstadoCuenta,
  buscarArchivoDuplicado,
} = require('./estado-cuenta-auditoria.service');

function fakeLinea(overrides = {}) {
  return {
    idx: 0,
    fecha: new Date('2026-10-01'),
    concepto: 'DEPOSITO',
    deposito: 1000,
    retiro: null,
    saldo: 5000,
    numeroAutorizacion: null,
    referenciaNumerica: '12345',
    ...overrides,
  };
}

describe('registrarAuditoriaEstadoCuenta', () => {
  beforeEach(() => jest.clearAllMocks());

  it('crea un documento con banco/year/month/archivo/usuario/lineas', async () => {
    EstadoCuentaAuditLog.create = jest.fn().mockResolvedValue({});
    const lineas = [fakeLinea(), fakeLinea({ idx: 1 })];
    const usuario = { _id: 'u1', nombre: 'Lenin' };
    const archivo = { nombre: 'octubre.pdf', sha256: 'abc123' };

    await registrarAuditoriaEstadoCuenta('BBVA', 2026, 10, lineas, usuario, archivo);

    expect(EstadoCuentaAuditLog.create).toHaveBeenCalledWith(expect.objectContaining({
      banco: 'BBVA',
      year: 2026,
      month: 10,
      archivo: { nombre: 'octubre.pdf', sha256: 'abc123' },
      usuario: { userId: 'u1', nombre: 'Lenin' },
      totalLineas: 2,
      lineas,
    }));
  });

  it('nunca lanza si EstadoCuentaAuditLog.create falla (best-effort)', async () => {
    EstadoCuentaAuditLog.create = jest.fn().mockRejectedValue(new Error('Mongo caído'));

    await expect(
      registrarAuditoriaEstadoCuenta('BBVA', 2026, 10, [fakeLinea()], { _id: 'u1' }, null),
    ).resolves.not.toThrow();
    expect(logger.warn).toHaveBeenCalled();
  });

  it('acepta archivo null (metadata opcional) sin lanzar', async () => {
    EstadoCuentaAuditLog.create = jest.fn().mockResolvedValue({});

    await registrarAuditoriaEstadoCuenta('BBVA', 2026, 10, [fakeLinea()], { _id: 'u1' }, null);

    expect(EstadoCuentaAuditLog.create).toHaveBeenCalledWith(expect.objectContaining({
      archivo: { nombre: null, sha256: null },
    }));
  });
});

describe('buscarArchivoDuplicado', () => {
  beforeEach(() => jest.clearAllMocks());

  it('retorna null si no hay sha256 (archivo sin hash, no se puede comparar)', async () => {
    const result = await buscarArchivoDuplicado(null);
    expect(result).toBeNull();
  });

  it('retorna null si ninguna corrida previa tiene ese sha256', async () => {
    ConciliacionRealRun.findOne = jest.fn().mockReturnValue({
      sort: jest.fn().mockReturnThis(),
      lean: jest.fn().mockResolvedValue(null),
    });

    const result = await buscarArchivoDuplicado('abc123');

    expect(result).toBeNull();
    expect(ConciliacionRealRun.findOne).toHaveBeenCalledWith({ 'archivo.sha256': 'abc123' });
  });

  it('retorna la corrida previa (más reciente) si el sha256 ya existe', async () => {
    const corridaPrevia = {
      runId: 'run-1', banco: 'BBVA', year: 2026, month: 10, createdAt: new Date('2026-12-01'),
    };
    ConciliacionRealRun.findOne = jest.fn().mockReturnValue({
      sort: jest.fn().mockReturnThis(),
      lean: jest.fn().mockResolvedValue(corridaPrevia),
    });

    const result = await buscarArchivoDuplicado('abc123');

    expect(result).toEqual({
      runId: 'run-1', banco: 'BBVA', year: 2026, month: 10, fecha: corridaPrevia.createdAt,
    });
  });
});
