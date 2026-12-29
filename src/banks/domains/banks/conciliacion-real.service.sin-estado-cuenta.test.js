'use strict';

// conciliacion-real.service.sin-estado-cuenta.test.js — "Conciliación Manual sin
// estado de cuenta" (decisión de sesión 2026-12-24, "Opción B"): proyección de
// solo lectura, EN VIVO, sobre BankMovement de un banco+mes, sin pasar por
// ConciliacionRealRun. Regla de negocio: sin estado de cuenta real cargado,
// NINGÚN movimiento puede quedar 'conciliado' -- se capea SIEMPRE a 'registrado',
// incluso el camino de retiros (_clasificarCandidato declara 'conciliado' sin
// mirar ERP en absoluto).
//
// Archivo dedicado, mismo criterio que conciliacion-real.service.cruce-polizas.test.js
// (archivo general ya supera las 850 líneas).
jest.mock('./BankMovement.model');
jest.mock('./ConciliacionRealRun.model');
jest.mock('../../shared/utils/mongo-tx');
jest.mock('./bank.service', () => {
  const real = jest.requireActual('./bank.service');
  return { _rangoAnioMesMexico: real._rangoAnioMesMexico };
});
jest.mock('../polizas/poliza-busqueda-por-cxc.repository');

const BankMovement = require('./BankMovement.model');
const { buscarPolizaPorCxcs } = require('../polizas/poliza-busqueda-por-cxc.repository');
const { obtenerCruceSinEstadoCuenta } = require('./conciliacion-real.service');

function mockMovimientos(lista) {
  BankMovement.find.mockReturnValue({
    sort: jest.fn().mockReturnValue({ lean: jest.fn().mockResolvedValue(lista) }),
  });
}

describe('obtenerCruceSinEstadoCuenta', () => {
  beforeEach(() => jest.clearAllMocks());

  test('banco/year/month faltantes -> BadRequestError, sin consultar BankMovement', async () => {
    await expect(obtenerCruceSinEstadoCuenta(null, 2026, 10)).rejects.toThrow('banco es requerido');
    await expect(obtenerCruceSinEstadoCuenta('BBVA', null, 10)).rejects.toThrow('year y month (1-12) son requeridos');
    await expect(obtenerCruceSinEstadoCuenta('BBVA', 2026, 13)).rejects.toThrow('year y month (1-12) son requeridos');
    expect(BankMovement.find).not.toHaveBeenCalled();
  });

  test('sin movimientos en el mes -> lineas vacío, runId null, sin consultar Fase B', async () => {
    mockMovimientos([]);

    const resultado = await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    expect(resultado).toEqual({ runId: null, banco: 'BBVA', year: 2026, month: 10, lineas: [] });
    expect(buscarPolizaPorCxcs).not.toHaveBeenCalled();
  });

  test('filtro de candidatos: banco + isActive + oculto, SIN rolActual -> sin ocultoRoles', async () => {
    mockMovimientos([]);

    await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    const [filtro, proyeccion] = BankMovement.find.mock.calls[0];
    expect(filtro.banco).toBe('BBVA');
    expect(filtro.isActive).toBe(true);
    expect(filtro.oculto).toEqual({ $ne: true });
    expect(filtro.ocultoRoles).toBeUndefined();
    expect(filtro.fecha.$gte).toBeInstanceOf(Date);
    expect(filtro.fecha.$lt).toBeInstanceOf(Date);
    expect(proyeccion).toContain('erpLinks');
    expect(proyeccion).toContain('justificacionManual');
  });

  test('con rolActual -> agrega ocultoRoles:{$ne:rol} al filtro', async () => {
    mockMovimientos([]);

    await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10, 'cobranza');

    const [filtro] = BankMovement.find.mock.calls[0];
    expect(filtro.ocultoRoles).toEqual({ $ne: 'cobranza' });
  });

  test('CAP incondicional: depósito identificado+facturado+diferencia 0 (sería "conciliado") se reporta "registrado"', async () => {
    mockMovimientos([
      {
        _id: 'mov-1', fecha: new Date('2026-10-02'), concepto: 'PAGO E0', deposito: 1234.56, retiro: null,
        status: 'identificado', saldoErp: 1234.56, folio: 'NM-1', ficha: null, fichaEfectivoLinks: [],
        erpLinks: [{ serie: 'E0', folioExterno: '1', folioFiscal: 'uuid-1' }],
      },
    ]);
    buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-1', [{ polizaId: 1, polizaNumero: 1, folioContpaq: null }]]]));

    const resultado = await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    expect(resultado.lineas).toHaveLength(1);
    expect(resultado.lineas[0].resultado).toBe('registrado');
    expect(resultado.lineas[0].diferencia).toBe(0);
    expect(resultado.lineas[0].movimientos[0].cxcs[0].polizas).toEqual([
      { polizaId: 1, polizaNumero: 1, folioContpaq: null },
    ]);
  });

  test('CAP incondicional sobre retiros: _clasificarCandidato declara "conciliado" sin mirar ERP -- igual se capea a "registrado"', async () => {
    mockMovimientos([
      {
        _id: 'mov-1', fecha: new Date('2026-10-05'), concepto: 'RETIRO', deposito: null, retiro: 500,
        status: 'no_identificado', saldoErp: null, folio: 'NM-2', ficha: null, fichaEfectivoLinks: [], erpLinks: [],
      },
    ]);

    const resultado = await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    expect(resultado.lineas[0].resultado).toBe('registrado');
    expect(buscarPolizaPorCxcs).not.toHaveBeenCalled();
  });

  test('resultado "diferencia" (no era "conciliado") pasa sin cambios -- el cap solo toca "conciliado"', async () => {
    mockMovimientos([
      {
        _id: 'mov-1', fecha: new Date('2026-10-02'), concepto: 'PARCIAL', deposito: 100, retiro: null,
        status: 'identificado', saldoErp: 80, folio: 'NM-3', ficha: null, fichaEfectivoLinks: [],
        erpLinks: [{ serie: 'E0', folioExterno: '1', folioFiscal: null }],
      },
    ]);
    buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-1', []]]));

    const resultado = await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    expect(resultado.lineas[0].resultado).toBe('diferencia');
    expect(resultado.lineas[0].diferencia).toBe(20);
  });

  test('identificado por ficha (sin CxC) -- ya era "registrado" antes del cap, sigue "registrado"', async () => {
    mockMovimientos([
      {
        _id: 'mov-1', fecha: new Date('2026-10-02'), concepto: 'DEPOSITO EFECTIVO', deposito: 300, retiro: null,
        status: 'identificado', saldoErp: null, folio: 'NM-4', ficha: 'F-01', fichaEfectivoLinks: [], erpLinks: [],
      },
    ]);

    const resultado = await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    expect(resultado.lineas[0].resultado).toBe('registrado');
    expect(buscarPolizaPorCxcs).not.toHaveBeenCalled();
  });

  test('CAP incondicional sobre casos especiales (traspaso-interno): _clasificarCandidato declara "conciliado" -- igual se capea a "registrado"', async () => {
    mockMovimientos([
      {
        _id: 'mov-1', fecha: new Date('2026-10-05'), concepto: 'TRASPASO', deposito: 1000, retiro: null,
        status: 'identificado', saldoErp: null, folio: 'NM-5', ficha: null, fichaEfectivoLinks: [], erpLinks: [],
        identificadoPor: [{ userId: null, source: 'traspaso-interno' }],
      },
    ]);

    const resultado = await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    expect(resultado.lineas[0].resultado).toBe('registrado');
  });

  test('el select de BankMovement.find incluye identificadoPor y ajusteCentavos (necesarios para los casos especiales y el ajuste de centavos)', async () => {
    mockMovimientos([]);

    await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    const [, proyeccion] = BankMovement.find.mock.calls[0];
    expect(proyeccion).toContain('identificadoPor');
    expect(proyeccion).toContain('ajusteCentavos');
  });

  test('ajusteCentavos.aplicado=true sube "diferencia" a "registrado" (nunca "conciliado" sin estado de cuenta)', async () => {
    mockMovimientos([
      {
        _id: 'mov-1', fecha: new Date('2026-10-02'), concepto: 'PARCIAL', deposito: 100, retiro: null,
        status: 'identificado', saldoErp: 99.8, folio: 'NM-6', ficha: null, fichaEfectivoLinks: [],
        erpLinks: [{ serie: 'E0', folioExterno: '1', folioFiscal: null }],
        ajusteCentavos: { aplicado: true, folioPoliza: 'AJ-001', monto: 0.2 },
      },
    ]);
    buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-1', []]]));

    const resultado = await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    expect(resultado.lineas[0].resultado).toBe('registrado');
  });

  test('cada BankMovement arma su propia línea (idx por posición, orden ya ascendente por fecha vía .sort())', async () => {
    mockMovimientos([
      {
        _id: 'mov-1', fecha: new Date('2026-10-01'), concepto: 'A', deposito: 100, retiro: null,
        status: 'no_identificado', saldoErp: null, folio: 'NM-1', ficha: null, fichaEfectivoLinks: [], erpLinks: [],
      },
      {
        _id: 'mov-2', fecha: new Date('2026-10-02'), concepto: 'B', deposito: 200, retiro: null,
        status: 'no_identificado', saldoErp: null, folio: 'NM-2', ficha: null, fichaEfectivoLinks: [], erpLinks: [],
      },
    ]);

    const resultado = await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    expect(resultado.lineas.map((l) => l.idx)).toEqual([0, 1]);
    expect(resultado.lineas.map((l) => l.movimientos[0].movementId)).toEqual(['mov-1', 'mov-2']);
    expect(resultado.lineas.map((l) => l.concepto)).toEqual(['A', 'B']);
  });

  test('dedup: un mismo CxC (misma Serie-Folio) en 2 movimientos solo se consulta UNA VEZ contra Fase B', async () => {
    const erpLinkRepetido = { serie: 'E0', folioExterno: '1', folioFiscal: 'uuid-1' };
    mockMovimientos([
      {
        _id: 'mov-1', fecha: new Date('2026-10-01'), concepto: 'A', deposito: 100, retiro: null,
        status: 'identificado', saldoErp: 100, folio: 'NM-1', ficha: null, fichaEfectivoLinks: [], erpLinks: [erpLinkRepetido],
      },
      {
        _id: 'mov-2', fecha: new Date('2026-10-02'), concepto: 'B', deposito: 100, retiro: null,
        status: 'identificado', saldoErp: 100, folio: 'NM-2', ficha: null, fichaEfectivoLinks: [], erpLinks: [erpLinkRepetido],
      },
    ]);
    buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-1', []]]));

    await obtenerCruceSinEstadoCuenta('BBVA', 2026, 10);

    expect(buscarPolizaPorCxcs).toHaveBeenCalledTimes(1);
    expect(buscarPolizaPorCxcs.mock.calls[0][0]).toEqual([{ serie: 'E0', folioExterno: '1' }]);
  });
});
