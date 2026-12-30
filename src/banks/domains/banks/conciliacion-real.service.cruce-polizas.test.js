'use strict';

// conciliacion-real.service.cruce-polizas.test.js — Fase C ("vista de solo lectura",
// change conciliacion-manual-fase-c, topic sdd/conciliacion-manual-fase-c, 2026-12-16).
//
// `obtenerCruceConPolizas(runId)` cruza el resultado de Fase A (`ConciliacionRealRun.
// lineas[].resultado`, ya persistido) con el resultado real de Fase B
// (`buscarPolizaPorCxcs`, poliza-busqueda-por-cxc.repository.js) por cada CxC de los
// `erpLinks[]` de los BankMovement de la corrida. Archivo dedicado (mismo criterio que
// conciliacion-real.service.test.js: "Fase 4.1 RED" en archivo propio) en vez de agregar
// al archivo general de conciliacion-real.service.test.js, que ya supera las 850 líneas.
//
// Fase B (poliza-busqueda-por-cxc.pure.js/.repository.js) se mockea aquí — NO se
// reimplementa ni se reinterpreta su contrato (Map keyada por el Serie-Folio construido
// vía `construirSerieFolio`, tal como lo prueba poliza-busqueda-por-cxc.repository.test.js).
jest.mock('./BankMovement.model');
jest.mock('./ConciliacionRealRun.model');
jest.mock('../../shared/utils/mongo-tx');
jest.mock('./bank.service', () => {
  const real = jest.requireActual('./bank.service');
  return { _rangoAnioMesMexico: real._rangoAnioMesMexico };
});
jest.mock('../polizas/poliza-busqueda-por-cxc.repository');

const BankMovement = require('./BankMovement.model');
const ConciliacionRealRun = require('./ConciliacionRealRun.model');
const { buscarPolizaPorCxcs } = require('../polizas/poliza-busqueda-por-cxc.repository');
const { obtenerCruceConPolizas } = require('./conciliacion-real.service');

function fakeRun(overrides = {}) {
  return {
    runId: 'run-1',
    banco: 'BBVA',
    year: 2026,
    month: 10,
    lineas: [],
    ...overrides,
  };
}

describe('obtenerCruceConPolizas', () => {
  beforeEach(() => jest.clearAllMocks());

  test('runId inexistente -> NotFoundError (reusa obtenerCorrida)', async () => {
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(null) });

    await expect(obtenerCruceConPolizas('no-existe')).rejects.toThrow('Corrida de conciliación');
    expect(BankMovement.find).not.toHaveBeenCalled();
    expect(buscarPolizaPorCxcs).not.toHaveBeenCalled();
  });

  test('líneas falta/fuera_mes (sin movementIds) se incluyen con movimientos: [], sin consultar BankMovement ni Fase B', async () => {
    const run = fakeRun({
      lineas: [
        { idx: 0, resultado: 'falta', fecha: new Date('2026-10-02'), concepto: 'SOLO BANCO', deposito: 500, retiro: null, diferencia: null, movementIds: [] },
        { idx: 1, resultado: 'fuera_mes', fecha: new Date('2026-09-30'), concepto: 'FUERA', deposito: null, retiro: 10, diferencia: null, movementIds: [] },
      ],
    });
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

    const resultado = await obtenerCruceConPolizas('run-1');

    expect(resultado).toEqual({
      runId: 'run-1',
      banco: 'BBVA',
      year: 2026,
      month: 10,
      lineas: [
        { idx: 0, resultado: 'falta', fecha: run.lineas[0].fecha, concepto: 'SOLO BANCO', deposito: 500, retiro: null, diferencia: null, movimientos: [] },
        { idx: 1, resultado: 'fuera_mes', fecha: run.lineas[1].fecha, concepto: 'FUERA', deposito: null, retiro: 10, diferencia: null, movimientos: [] },
      ],
    });
    expect(BankMovement.find).not.toHaveBeenCalled();
    expect(buscarPolizaPorCxcs).not.toHaveBeenCalled();
  });

  test('shape exacto: línea conciliado/registrado/diferencia/ambiguo con movimientos y cxcs cruzados contra Fase B', async () => {
    const run = fakeRun({
      lineas: [
        {
          idx: 0, resultado: 'registrado', fecha: new Date('2026-10-02'), concepto: 'PAGO E0', deposito: 1234.56, retiro: null, diferencia: null,
          movementIds: ['mov-1'],
        },
        {
          idx: 1, resultado: 'ambiguo', fecha: new Date('2026-10-03'), concepto: 'PAGO AMBIGUO', deposito: null, retiro: 999, diferencia: null,
          movementIds: ['mov-1', 'mov-2'],
        },
      ],
    });
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

    const mov1 = {
      _id: 'mov-1',
      folio: 'NM-000123',
      ficha: null,
      saldoErp: 1234.56,
      erpLinks: [{ serie: 'E0', folioExterno: '260700017', folioFiscal: '19D73BD8-...' }],
    };
    const mov2 = {
      _id: 'mov-2',
      folio: null,
      ficha: 'F-0042',
      saldoErp: null,
      erpLinks: [{ serie: 'B0', folioExterno: '260801108', folioFiscal: null }],
    };
    BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([mov1, mov2]) });

    buscarPolizaPorCxcs.mockResolvedValue(new Map([
      ['E0-260700017', [{ polizaId: 348, polizaNumero: 802, folioContpaq: { folio: 802, tipo: 'contado' } }]],
      ['B0-260801108', []],
    ]));

    const resultado = await obtenerCruceConPolizas('run-1');

    expect(BankMovement.find).toHaveBeenCalledWith(
      { _id: { $in: ['mov-1', 'mov-2'] } },
      'erpLinks folio ficha fichaEfectivoLinks saldoErp justificacionManual justificacionManualNombre justificacionManualAt ajusteCentavos identificadoPor status',
    );
    expect(resultado.lineas).toEqual([
      {
        idx: 0, resultado: 'registrado', fecha: run.lineas[0].fecha, concepto: 'PAGO E0', deposito: 1234.56, retiro: null, diferencia: null,
        movimientos: [
          {
            movementId: 'mov-1',
            folioNumo: 'NM-000123',
            ficha: null,
            fichaEfectivoLinks: [],
            saldoErp: 1234.56,
            justificacionManual: null,
            justificacionManualNombre: null,
            justificacionManualAt: null,
            identificadoPorFuenteEspecial: false,
            status: null,
            cxcs: [{
              erpId: null, serie: 'E0', folioExterno: '260700017', folioFiscal: '19D73BD8-...',
              polizas: [{ polizaId: 348, polizaNumero: 802, folioContpaq: { folio: 802, tipo: 'contado' } }],
            }],
          },
        ],
      },
      {
        idx: 1, resultado: 'ambiguo', fecha: run.lineas[1].fecha, concepto: 'PAGO AMBIGUO', deposito: null, retiro: 999, diferencia: null,
        movimientos: [
          {
            movementId: 'mov-1',
            folioNumo: 'NM-000123',
            ficha: null,
            fichaEfectivoLinks: [],
            saldoErp: 1234.56,
            justificacionManual: null,
            justificacionManualNombre: null,
            justificacionManualAt: null,
            identificadoPorFuenteEspecial: false,
            status: null,
            cxcs: [{
              erpId: null, serie: 'E0', folioExterno: '260700017', folioFiscal: '19D73BD8-...',
              polizas: [{ polizaId: 348, polizaNumero: 802, folioContpaq: { folio: 802, tipo: 'contado' } }],
            }],
          },
          {
            movementId: 'mov-2',
            folioNumo: null,
            ficha: 'F-0042',
            fichaEfectivoLinks: [],
            saldoErp: null,
            justificacionManual: null,
            justificacionManualNombre: null,
            justificacionManualAt: null,
            identificadoPorFuenteEspecial: false,
            status: null,
            cxcs: [{
              erpId: null, serie: 'B0', folioExterno: '260801108', folioFiscal: null,
              polizas: [],
            }],
          },
        ],
      },
    ]);
  });

  test('identificado por fichaEfectivoLinks: se mapea folio/anio/sucursal/importe de cada link (Caso real 2026-12-22, Ref. 301314)', async () => {
    const run = fakeRun({
      lineas: [
        {
          idx: 0, resultado: 'registrado', fecha: new Date('2026-11-01'), concepto: 'DEPOSITO EN EFECTIVO | Ref. 301314', deposito: 5667.96, retiro: null, diferencia: 0.5,
          movementIds: ['mov-1'],
        },
      ],
    });
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

    BankMovement.find.mockReturnValue({
      lean: jest.fn().mockResolvedValue([{
        _id: 'mov-1',
        folio: '056252',
        ficha: null,
        saldoErp: 5667.46,
        erpLinks: [],
        fichaEfectivoLinks: [
          { fichaEfectivoId: 'fe-1', folio: 1234, anio: 2026, sucursal: 'CEDIS', centroCostoId: 7, importe: 5667.46 },
        ],
      }]),
    });

    const resultado = await obtenerCruceConPolizas('run-1');

    expect(resultado.lineas[0].movimientos).toEqual([{
      movementId: 'mov-1',
      folioNumo: '056252',
      ficha: null,
      fichaEfectivoLinks: [{ fichaEfectivoId: 'fe-1', folio: 1234, anio: 2026, sucursal: 'CEDIS', importe: 5667.46 }],
      saldoErp: 5667.46,
      justificacionManual: null,
      justificacionManualNombre: null,
      justificacionManualAt: null,
      identificadoPorFuenteEspecial: false,
      status: null,
      cxcs: [],
    }]);
    // Sin CxC real en toda la corrida, Fase B ni se consulta.
    expect(buscarPolizaPorCxcs).not.toHaveBeenCalled();
  });

  test('retiro con justificación manual: se mapea nota/autor/fecha (pedido explícito del usuario, 2026-12-22)', async () => {
    const run = fakeRun({
      lineas: [
        {
          idx: 0, resultado: 'conciliado', fecha: new Date('2026-12-01'), concepto: 'RETIRO SIN FICHA', deposito: null, retiro: 500, diferencia: null,
          movementIds: ['mov-1'],
        },
      ],
    });
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

    const AT = new Date('2026-12-22T10:00:00Z');
    BankMovement.find.mockReturnValue({
      lean: jest.fn().mockResolvedValue([{
        _id: 'mov-1',
        folio: '060000',
        ficha: null,
        saldoErp: null,
        erpLinks: [],
        fichaEfectivoLinks: [],
        justificacionManual: 'Corresponde a pago de nómina, verificado contra recibo físico',
        justificacionManualNombre: 'Ana',
        justificacionManualAt: AT,
      }]),
    });

    const resultado = await obtenerCruceConPolizas('run-1');

    expect(resultado.lineas[0].movimientos[0]).toEqual({
      movementId: 'mov-1',
      folioNumo: '060000',
      ficha: null,
      fichaEfectivoLinks: [],
      saldoErp: null,
      justificacionManual: 'Corresponde a pago de nómina, verificado contra recibo físico',
      justificacionManualNombre: 'Ana',
      justificacionManualAt: AT,
      identificadoPorFuenteEspecial: false,
      status: null,
      cxcs: [],
    });
  });

  test('cxcs[].erpId y fichaEfectivoLinks[].fichaEfectivoId se mapean (pedido explícito del usuario, 2026-12-22: ' +
       'vincular/desvincular desde Conciliación Manual necesita el id real, no solo serie/folio)', async () => {
    const run = fakeRun({
      lineas: [{
        idx: 0, resultado: 'registrado', fecha: new Date('2026-12-01'), concepto: 'PAGO E0', deposito: 100, retiro: null, diferencia: null,
        movementIds: ['mov-1'],
      }],
    });
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });
    BankMovement.find.mockReturnValue({
      lean: jest.fn().mockResolvedValue([{
        _id: 'mov-1', folio: 'NM-1', ficha: null, saldoErp: null,
        erpLinks: [{ erpId: 'CXC-real-123', serie: 'E0', folioExterno: '1', folioFiscal: null }],
        fichaEfectivoLinks: [{ fichaEfectivoId: 'FE-real-456', folio: 1, anio: 2026, sucursal: null, importe: null }],
      }]),
    });
    buscarPolizaPorCxcs.mockResolvedValue(new Map());

    const resultado = await obtenerCruceConPolizas('run-1');

    expect(resultado.lineas[0].movimientos[0].cxcs[0].erpId).toBe('CXC-real-123');
    expect(resultado.lineas[0].movimientos[0].fichaEfectivoLinks[0].fichaEfectivoId).toBe('FE-real-456');
  });

  test('dedup: un mismo CxC (misma Serie-Folio) repetido en 2 movimientos de la corrida solo se consulta UNA VEZ contra Fase B', async () => {
    const run = fakeRun({
      lineas: [
        { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'A', deposito: 100, retiro: null, movementIds: ['mov-1'] },
        { idx: 1, resultado: 'conciliado', fecha: new Date(), concepto: 'B', deposito: 100, retiro: null, movementIds: ['mov-2'] },
      ],
    });
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

    const erpLinkRepetido = { serie: 'E0', folioExterno: '260700017', folioFiscal: 'uuid-1' };
    BankMovement.find.mockReturnValue({
      lean: jest.fn().mockResolvedValue([
        { _id: 'mov-1', folio: 'NM-1', erpLinks: [erpLinkRepetido] },
        { _id: 'mov-2', folio: 'NM-2', erpLinks: [erpLinkRepetido] },
      ]),
    });
    buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-260700017', []]]));

    await obtenerCruceConPolizas('run-1');

    expect(buscarPolizaPorCxcs).toHaveBeenCalledTimes(1);
    const [cxcsArg] = buscarPolizaPorCxcs.mock.calls[0];
    expect(cxcsArg).toEqual([{ serie: 'E0', folioExterno: '260700017' }]);
  });

  test('erpLinks vacío/ausente en un BankMovement -> cxcs: [] para ese movimiento, no error', async () => {
    const run = fakeRun({
      lineas: [
        { idx: 0, resultado: 'diferencia', fecha: new Date(), concepto: 'SIN CXC', deposito: 50, retiro: null, diferencia: 25.5, movementIds: ['mov-1', 'mov-2'] },
      ],
    });
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

    BankMovement.find.mockReturnValue({
      lean: jest.fn().mockResolvedValue([
        { _id: 'mov-1', folio: 'NM-1', ficha: 'F-0001', saldoErp: 24.5, erpLinks: [] },
        { _id: 'mov-2' }, // erpLinks, folio, ficha y saldoErp ausentes del todo
      ]),
    });
    buscarPolizaPorCxcs.mockResolvedValue(new Map());

    const resultado = await obtenerCruceConPolizas('run-1');

    expect(resultado.lineas[0].diferencia).toBe(25.5);
    expect(resultado.lineas[0].movimientos).toEqual([
      {
        movementId: 'mov-1', folioNumo: 'NM-1', ficha: 'F-0001', fichaEfectivoLinks: [], saldoErp: 24.5,
        justificacionManual: null, justificacionManualNombre: null, justificacionManualAt: null,
        identificadoPorFuenteEspecial: false, status: null, cxcs: [],
      },
      {
        movementId: 'mov-2', folioNumo: null, ficha: null, fichaEfectivoLinks: [], saldoErp: null,
        justificacionManual: null, justificacionManualNombre: null, justificacionManualAt: null,
        identificadoPorFuenteEspecial: false, status: null, cxcs: [],
      },
    ]);
    // Sin ningún CxC real en toda la corrida, Fase B ni se consulta.
    expect(buscarPolizaPorCxcs).not.toHaveBeenCalled();
  });

  describe('downgrade presentacional conciliado -> registrado (sin póliza completa)', () => {
    test('conciliado con TODOS los CxC (de TODOS los movimientos) con >=1 póliza -> se mantiene conciliado', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'OK', deposito: 100, retiro: null, diferencia: 0, movementIds: ['mov-1', 'mov-2'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [{ serie: 'E0', folioExterno: '1' }] },
          { _id: 'mov-2', folio: 'NM-2', erpLinks: [{ serie: 'E0', folioExterno: '2' }] },
        ]),
      });
      buscarPolizaPorCxcs.mockResolvedValue(new Map([
        ['E0-1', [{ polizaId: 1, polizaNumero: 1, folioContpaq: null }]],
        ['E0-2', [{ polizaId: 2, polizaNumero: 2, folioContpaq: null }]],
      ]));

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('conciliado');
    });

    test('conciliado con un CxC (entre varios, de varios movimientos) sin póliza -> downgrade a registrado', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'PARCIAL', deposito: 100, retiro: null, diferencia: 0, movementIds: ['mov-1', 'mov-2'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [{ serie: 'E0', folioExterno: '1' }] },
          { _id: 'mov-2', folio: 'NM-2', erpLinks: [{ serie: 'E0', folioExterno: '2' }] },
        ]),
      });
      buscarPolizaPorCxcs.mockResolvedValue(new Map([
        ['E0-1', [{ polizaId: 1, polizaNumero: 1, folioContpaq: null }]],
        ['E0-2', []],
      ]));

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('registrado');
    });

    test('conciliado con un movimiento sin CxC (erpLinks vacío) y otro con su único CxC con póliza -> se mantiene conciliado (el movimiento sin CxC no cuenta en contra, el criterio agrega por línea completa, no por movimiento)', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'MIXTO', deposito: 100, retiro: null, diferencia: 0, movementIds: ['mov-1', 'mov-2'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [] },
          { _id: 'mov-2', folio: 'NM-2', erpLinks: [{ serie: 'E0', folioExterno: '1' }] },
        ]),
      });
      buscarPolizaPorCxcs.mockResolvedValue(new Map([
        ['E0-1', [{ polizaId: 1, polizaNumero: 1, folioContpaq: null }]],
      ]));

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('conciliado');
    });

    test('conciliado sin ningún CxC (movimientos sin erpLinks) -> downgrade a registrado (no es vacuamente verdadero)', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'SIN CXC', deposito: 100, retiro: null, diferencia: 0, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [] },
        ]),
      });

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(buscarPolizaPorCxcs).not.toHaveBeenCalled();
      expect(resultado.lineas[0].resultado).toBe('registrado');
    });

    test.each(['registrado', 'diferencia', 'ambiguo', 'falta', 'fuera_mes'])(
      'resultado %s se devuelve sin cambios sin importar las pólizas',
      async (resultadoOriginal) => {
        const run = fakeRun({
          lineas: [
            { idx: 0, resultado: resultadoOriginal, fecha: new Date(), concepto: 'X', deposito: 100, retiro: null, diferencia: null, movementIds: ['mov-1'] },
          ],
        });
        ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

        BankMovement.find.mockReturnValue({
          lean: jest.fn().mockResolvedValue([
            { _id: 'mov-1', folio: 'NM-1', erpLinks: [{ serie: 'E0', folioExterno: '1' }] },
          ]),
        });
        buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-1', []]]));

        const resultado = await obtenerCruceConPolizas('run-1');

        expect(resultado.lineas[0].resultado).toBe(resultadoOriginal);
      },
    );
  });

  describe('3er override: ajusteCentavos.aplicado -> conciliado (Engram #977, retomado 2026-12-29)', () => {
    test('resultado "diferencia" con ajusteCentavos.aplicado=true en el único movimiento -> conciliado (prioridad sobre el downgrade por pólizas)', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'diferencia', fecha: new Date(), concepto: 'AJUSTE', deposito: 100, retiro: null, diferencia: 0.2, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          {
            _id: 'mov-1', folio: 'NM-1', erpLinks: [],
            ajusteCentavos: { aplicado: true, folioPoliza: 'AJ-001', monto: 0.2 },
          },
        ]),
      });

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(buscarPolizaPorCxcs).not.toHaveBeenCalled();
      expect(resultado.lineas[0].resultado).toBe('conciliado');
    });

    test('resultado "conciliado" sin póliza CONTPAQ (downgrade a registrado) pero con ajusteCentavos.aplicado=true -> se mantiene conciliado', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'MIXTO', deposito: 100, retiro: null, diferencia: 0, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          {
            _id: 'mov-1', folio: 'NM-1', erpLinks: [{ serie: 'E0', folioExterno: '1' }],
            ajusteCentavos: { aplicado: true, folioPoliza: 'AJ-002', monto: 0.1 },
          },
        ]),
      });
      buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-1', []]]));

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('conciliado');
    });

    test('línea "ambiguo" (2+ movementIds en disputa) con ajusteCentavos.aplicado=true en UNO de los candidatos -> sigue "ambiguo", NO se fuerza a conciliado', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'ambiguo', fecha: new Date(), concepto: 'DISPUTA', deposito: 100, retiro: null, diferencia: null, movementIds: ['mov-1', 'mov-2'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          {
            _id: 'mov-1', folio: 'NM-1', erpLinks: [],
            ajusteCentavos: { aplicado: true, folioPoliza: 'AJ-003', monto: 0.3 },
          },
          { _id: 'mov-2', folio: 'NM-2', erpLinks: [] },
        ]),
      });

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('ambiguo');
    });

    test('ajusteCentavos ausente o aplicado=false -> no afecta el resultado existente', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'diferencia', fecha: new Date(), concepto: 'SIN AJUSTE', deposito: 100, retiro: null, diferencia: 20, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [], ajusteCentavos: { aplicado: false, folioPoliza: null, monto: null } },
        ]),
      });

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('diferencia');
    });
  });

  describe('4to override: casos especiales (traspaso-interno/compensacion-interes-bancario/netpay-matching) '
    + '-> conciliado, sin importar el downgrade por pólizas (bug real, BBVA folio 067766)', () => {
    test('traspaso-interno con cero CxCs -> sigue "conciliado" (el downgrade por pólizas NO lo baja a registrado)', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'TRASPASO', deposito: 100, retiro: null, diferencia: 0, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [], identificadoPor: [{ source: 'traspaso-interno' }] },
        ]),
      });

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('conciliado');
      expect(resultado.lineas[0].movimientos[0].identificadoPorFuenteEspecial).toBe(true);
    });

    test('compensacion-interes-bancario con cero CxCs -> sigue "conciliado"', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'INTERES', deposito: 50, retiro: null, diferencia: 0, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [], identificadoPor: [{ source: 'compensacion-interes-bancario' }] },
        ]),
      });

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('conciliado');
      expect(resultado.lineas[0].movimientos[0].identificadoPorFuenteEspecial).toBe(true);
    });

    test('netpay-matching: erpLink sintético sin póliza real -> sigue "conciliado" (no baja por "CxC sin póliza")', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'NETPAY', deposito: 200, retiro: null, diferencia: 0, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [{ serie: 'E0', folioExterno: '1', origen: 'netpay-matching' }] },
        ]),
      });
      buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-1', []]]));

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('conciliado');
      expect(resultado.lineas[0].movimientos[0].identificadoPorFuenteEspecial).toBe(true);
    });

    test('movimiento normal con CxC real (sin fuente especial) -> identificadoPorFuenteEspecial es false', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'conciliado', fecha: new Date(), concepto: 'PAGO E0', deposito: 100, retiro: null, diferencia: 0, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [{ serie: 'E0', folioExterno: '1' }] },
        ]),
      });
      buscarPolizaPorCxcs.mockResolvedValue(new Map([['E0-1', [{ polizaId: 1, polizaNumero: 1, folioContpaq: null }]]]));

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].resultado).toBe('conciliado');
      expect(resultado.lineas[0].movimientos[0].identificadoPorFuenteEspecial).toBe(false);
    });
  });

  describe('status crudo de Numo (BankMovement.model.js#status -- distinto de `resultado`/Fase B)', () => {
    test('viaja el status real del BankMovement, sin importar el resultado de la línea', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'registrado', fecha: new Date(), concepto: 'PAGO E0', deposito: 100, retiro: null, diferencia: null, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([
          { _id: 'mov-1', folio: 'NM-1', erpLinks: [], status: 'identificado' },
        ]),
      });

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].movimientos[0].status).toBe('identificado');
    });

    test('status ausente del BankMovement -> null (no truena, no inventa un valor)', async () => {
      const run = fakeRun({
        lineas: [
          { idx: 0, resultado: 'falta', fecha: new Date(), concepto: 'SOLO BANCO', deposito: 50, retiro: null, diferencia: null, movementIds: ['mov-1'] },
        ],
      });
      ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });

      BankMovement.find.mockReturnValue({
        lean: jest.fn().mockResolvedValue([{ _id: 'mov-1', folio: 'NM-1', erpLinks: [] }]),
      });

      const resultado = await obtenerCruceConPolizas('run-1');

      expect(resultado.lineas[0].movimientos[0].status).toBeNull();
    });
  });
});
