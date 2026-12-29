'use strict';

// conciliacion-borrador.service.test.js — conciliacion-bancaria-persistencia-sin-
// estado-cuenta (sesión 2026-12-29, batch 2). Mismo patrón de mocking que
// conciliacion-real.service.sin-estado-cuenta.test.js: modelos Mongo automockeados,
// sin servidor real.
jest.mock('./ConciliacionBorrador.model');
jest.mock('./BankMovement.model');
jest.mock('../../shared/utils/mongo-tx');
jest.mock('./bank.service', () => {
  const real = jest.requireActual('./bank.service');
  return { _rangoAnioMesMexico: real._rangoAnioMesMexico };
});
jest.mock('../polizas/poliza-busqueda-por-cxc.repository');

const ConciliacionBorrador = require('./ConciliacionBorrador.model');
const BankMovement = require('./BankMovement.model');
const { buscarPolizaPorCxcs } = require('../polizas/poliza-busqueda-por-cxc.repository');
const {
  tomarSnapshotBorrador, listarSnapshotsBorrador, _hoyAncladoMexico,
} = require('./conciliacion-borrador.service');

function mockMovimientos(lista) {
  BankMovement.find.mockReturnValue({
    sort: jest.fn().mockReturnValue({ lean: jest.fn().mockResolvedValue(lista) }),
  });
}

describe('_hoyAncladoMexico', () => {
  test('ancla al día calendario en México (desplazamiento fijo -6h) a las 12:00:00.000 UTC', () => {
    // 2026-12-30T02:00:00.000Z -- 6h = 2026-12-29T20:00 hora México -> día 29.
    const resultado = _hoyAncladoMexico(new Date('2026-12-30T02:00:00.000Z'));
    expect(resultado).toEqual(new Date('2026-12-29T12:00:00.000Z'));
  });

  test('instante justo después de medianoche México (06:01 UTC) sigue siendo el día anterior en UTC -> ancla al día correcto', () => {
    // 2026-12-30T06:01:00.000Z -- 6h = 2026-12-30T00:01 hora México -> día 30.
    const resultado = _hoyAncladoMexico(new Date('2026-12-30T06:01:00.000Z'));
    expect(resultado).toEqual(new Date('2026-12-30T12:00:00.000Z'));
  });
});

describe('tomarSnapshotBorrador', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    jest.useFakeTimers().setSystemTime(new Date('2026-12-29T18:00:00.000Z')); // 12:00 México
  });
  afterEach(() => jest.useRealTimers());

  test('reusa la validación de obtenerCruceSinEstadoCuenta: banco faltante -> BadRequestError, nunca llega a ConciliacionBorrador', async () => {
    await expect(tomarSnapshotBorrador(null, 2026, 12, { _id: 'u1' }, 'manual')).rejects.toThrow('banco es requerido');
    expect(ConciliacionBorrador.findOneAndUpdate).not.toHaveBeenCalled();
  });

  test('cuenta resumen.registrado/diferencia/total a partir de lineas[].resultado (nunca "conciliado" en esta vista)', async () => {
    mockMovimientos([
      {
        _id: 'mov-1', fecha: new Date('2026-12-02'), concepto: 'A', deposito: 100, retiro: null,
        status: 'identificado', saldoErp: null, folio: 'NM-1', ficha: 'F-1', fichaEfectivoLinks: [], erpLinks: [],
      },
      {
        _id: 'mov-2', fecha: new Date('2026-12-03'), concepto: 'B', deposito: 50, retiro: null,
        status: 'identificado', saldoErp: 30, folio: 'NM-2', ficha: null, fichaEfectivoLinks: [],
        erpLinks: [{ serie: 'E0', folioExterno: '1', folioFiscal: null }],
      },
    ]);
    buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-1', []]]));
    ConciliacionBorrador.findOneAndUpdate.mockResolvedValue({ _id: 'borrador-1' });

    await tomarSnapshotBorrador('BBVA', 2026, 12, { _id: 'u1', nombre: 'Ana' }, 'manual');

    const [filtro, update, opts] = ConciliacionBorrador.findOneAndUpdate.mock.calls[0];
    expect(filtro).toEqual({ banco: 'BBVA', year: 2026, month: 12, dia: new Date('2026-12-29T12:00:00.000Z') });
    expect(update.$set.resumen).toEqual({ registrado: 1, diferencia: 1, total: 2 });
    expect(update.$set.origen).toBe('manual');
    expect(update.$set.usuario).toEqual({ userId: 'u1', nombre: 'Ana' });
    expect(update.$set.lineas).toHaveLength(2);
    expect(opts).toEqual({ upsert: true, new: true });
  });

  test('upsert real: 2 llamadas el mismo día -> mismo filtro {banco,year,month,dia} (findOneAndUpdate, nunca create/insert)', async () => {
    mockMovimientos([]);
    ConciliacionBorrador.findOneAndUpdate.mockResolvedValue({ _id: 'borrador-1' });

    await tomarSnapshotBorrador('BBVA', 2026, 12, { _id: 'u1' }, 'manual');
    await tomarSnapshotBorrador('BBVA', 2026, 12, { _id: 'u1' }, 'manual');

    expect(ConciliacionBorrador.findOneAndUpdate).toHaveBeenCalledTimes(2);
    const [filtro1] = ConciliacionBorrador.findOneAndUpdate.mock.calls[0];
    const [filtro2] = ConciliacionBorrador.findOneAndUpdate.mock.calls[1];
    expect(filtro1).toEqual(filtro2);
    expect(ConciliacionBorrador.create).not.toHaveBeenCalled();
  });

  test('usuario sintético de cron (shape {userId,nombre}) se normaliza igual que un req.user real', async () => {
    mockMovimientos([]);
    ConciliacionBorrador.findOneAndUpdate.mockResolvedValue({ _id: 'borrador-1' });

    await tomarSnapshotBorrador('BBVA', 2026, 12, { userId: null, nombre: 'Cron Conciliación Borrador' }, 'cron');

    const [, update] = ConciliacionBorrador.findOneAndUpdate.mock.calls[0];
    expect(update.$set.usuario).toEqual({ userId: null, nombre: 'Cron Conciliación Borrador' });
    expect(update.$set.origen).toBe('cron');
  });

  // CRITICAL de riesgo corregido (mismo patrón ya corregido 2 veces en
  // conciliacion-real.service.js): rolActual debe reenviarse tal cual a
  // obtenerCruceSinEstadoCuenta(), o el filtro de ocultoRoles queda desactivado.
  test('rolActual se reenvía a obtenerCruceSinEstadoCuenta() -- agrega ocultoRoles:{$ne:rol} al filtro de BankMovement', async () => {
    mockMovimientos([]);
    ConciliacionBorrador.findOneAndUpdate.mockResolvedValue({ _id: 'borrador-1' });

    await tomarSnapshotBorrador('BBVA', 2026, 12, { _id: 'u1' }, 'manual', 'cobranza');

    const [filtro] = BankMovement.find.mock.calls[0];
    expect(filtro.ocultoRoles).toEqual({ $ne: 'cobranza' });
  });

  test('sin rolActual (default null, uso del cron) -- NO agrega ocultoRoles al filtro, ve todo', async () => {
    mockMovimientos([]);
    ConciliacionBorrador.findOneAndUpdate.mockResolvedValue({ _id: 'borrador-1' });

    await tomarSnapshotBorrador('BBVA', 2026, 12, { userId: null, nombre: 'Cron' }, 'cron');

    const [filtro] = BankMovement.find.mock.calls[0];
    expect(filtro.ocultoRoles).toBeUndefined();
  });
});

describe('listarSnapshotsBorrador', () => {
  beforeEach(() => jest.clearAllMocks());

  test('banco/year/month faltantes -> BadRequestError, sin consultar ConciliacionBorrador', async () => {
    await expect(listarSnapshotsBorrador(null, 2026, 12)).rejects.toThrow('banco, year y month son requeridos');
    expect(ConciliacionBorrador.find).not.toHaveBeenCalled();
  });

  test('consulta SIN proyectar `lineas` (listado liviano a propósito), ordenado por dia ascendente', async () => {
    const sortMock = jest.fn().mockReturnValue({ lean: jest.fn().mockResolvedValue([]) });
    ConciliacionBorrador.find.mockReturnValue({ sort: sortMock });

    await listarSnapshotsBorrador('BBVA', '2026', '12');

    expect(ConciliacionBorrador.find).toHaveBeenCalledWith(
      { banco: 'BBVA', year: 2026, month: 12 },
      'dia origen usuario resumen',
    );
    expect(sortMock).toHaveBeenCalledWith({ dia: 1 });
  });
});
