'use strict';

// numoShopifyMatchCron.test.js — solicitud-cobro-numo-shopify (PR2, Phase 5.3). Cubre
// design.md/spec.md: short-circuit por GlobalConfig, no-op sin elegibles, query batched
// (en memoria), tolerancia/ventana, badge "compartido" cross-solicitud, aislamiento por
// solicitud (un error no aborta el batch — matching Y persistencia), expiry/throttle, y
// soloIds (botón "Buscar ahora") ignorando el throttle.
//
// numo-shopify-matcher.js NUNCA se mockea acá: es lógica pura (agrupar/tolerancia/ventana/
// ranking), usar la real es más fiel que replicarla a mano en los mocks.

jest.mock('node-cron', () => ({ schedule: jest.fn(() => ({ stop: jest.fn() })) }));
jest.mock('../domains/numo-collection-requests/NumoCollectionRequest.model');
jest.mock('../domains/banks/BankMovement.model');
jest.mock('../../shared/services/global-config.service', () => ({ getValue: jest.fn() }));

const NumoCollectionRequest = require('../domains/numo-collection-requests/NumoCollectionRequest.model');
const BankMovement = require('../domains/banks/BankMovement.model');
const globalConfigService = require('../../shared/services/global-config.service');
const { evaluarPendientes, _elegibleParaEvaluar } = require('./numoShopifyMatchCron');

function fakeCr(overrides = {}) {
  return {
    _id: 'cr-1',
    status: 'buscando',
    montoEsperado: 1000,
    tolerancia: 20,
    ventana: { desde: new Date('2026-11-01T06:00:00.000Z'), hasta: new Date('2026-11-13T06:00:00.000Z') },
    candidatos: [],
    ultimaBusquedaAt: null,
    historial: [],
    save: jest.fn().mockResolvedValue(undefined),
    ...overrides,
  };
}

function fakeMov(overrides = {}) {
  return {
    _id: 'mov-1',
    banco: 'BBVA',
    fecha: new Date('2026-11-05T12:00:00.000Z'),
    concepto: 'PAGO SHOPIFY',
    deposito: 1015,
    ...overrides,
  };
}

function mockBankMovementFind(movs) {
  BankMovement.find.mockReturnValue({
    select: jest.fn().mockReturnThis(),
    lean: jest.fn().mockResolvedValue(movs),
  });
}

beforeEach(() => {
  jest.clearAllMocks();
  globalConfigService.getValue.mockRejectedValue(new Error("No existe la configuración bancos.NUMO_SHOPIFY_MATCH_ENABLED"));
  mockBankMovementFind([]);
  NumoCollectionRequest.find.mockResolvedValue([]);
  // Default para la persistencia atómica (RELIABILITY-001, ronda de corrección post-review):
  // la mayoría de los tests no les importa este detalle y esperan que la solicitud siga
  // "abierta" al momento de persistir (matchedCount:1) — ver describe RELIABILITY-001 abajo
  // para el caso donde deliberadamente NO matchea.
  NumoCollectionRequest.updateOne.mockResolvedValue({ matchedCount: 1 });
});

describe('short-circuit por GlobalConfig', () => {
  test('NUMO_SHOPIFY_MATCH_ENABLED=false: no corre ninguna query, retorna evaluadas:0', async () => {
    globalConfigService.getValue.mockResolvedValue('false');
    const resultado = await evaluarPendientes();
    expect(resultado).toEqual({ evaluadas: 0, conCambios: 0 });
    expect(NumoCollectionRequest.find).not.toHaveBeenCalled();
  });

  test('config no sembrada todavía (Phase 4): default true, SÍ corre', async () => {
    NumoCollectionRequest.find.mockResolvedValue([]);
    const resultado = await evaluarPendientes();
    expect(resultado).toEqual({ evaluadas: 0, conCambios: 0 });
    expect(NumoCollectionRequest.find).toHaveBeenCalledWith({ status: { $in: ['buscando', 'candidatos'] } });
  });
});

describe('matching básico (tolerancia/ventana) y persistencia', () => {
  test('movimiento DENTRO de tolerancia/ventana se agrega como candidato y status pasa a candidatos', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([fakeMov({ _id: 'mov-ok', deposito: 1015 })]);

    const resultado = await evaluarPendientes();

    expect(resultado).toEqual({ evaluadas: 1, conCambios: 1 });
    expect(cr.candidatos).toHaveLength(1);
    expect(cr.candidatos[0]).toMatchObject({
      movementId: 'mov-ok', deposito: 1015, diferencia: 15, conceptoShopify: true, compartido: false,
    });
    expect(cr.status).toBe('candidatos');
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledTimes(1);
  });

  test('movimiento FUERA de tolerancia nunca se propone, status queda en buscando', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([fakeMov({ _id: 'mov-lejos', deposito: 1100 })]);

    await evaluarPendientes();

    expect(cr.candidatos).toHaveLength(0);
    expect(cr.status).toBe('buscando');
    // Sin cambio real (0 candidatos antes, 0 después) -> no reescribe status/historial, pero
    // SÍ persiste ultimaBusquedaAt (siempre se guarda, ver el updateOne atómico más abajo).
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledTimes(1);
  });

  test('movimiento fuera de la VENTANA de fechas nunca se propone aunque el monto calce', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([fakeMov({ _id: 'mov-fuera-ventana', deposito: 1015, fecha: new Date('2026-12-01T12:00:00.000Z') })]);

    await evaluarPendientes();

    expect(cr.candidatos).toHaveLength(0);
  });

  test('ultimaBusquedaAt se actualiza SIEMPRE que la solicitud fue evaluada, haya o no cambios', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);

    await evaluarPendientes();

    expect(cr.ultimaBusquedaAt).toBeInstanceOf(Date);
  });
});

// [Fix 5 — ronda de corrección post-4R] Ningún test verificaba el FILTRO real pasado a
// BankMovement.find(...) — el mock (mockBankMovementFind) devuelve datos sin importar qué
// filtro reciba, así que una futura regresión que debilitara/quitara alguna de estas 3
// condiciones (ej. dejar de excluir movimientos ya identificados, o ya vinculados a un erpId)
// pasaría desapercibida. Este test captura el argumento REAL vía .mock.calls y lo asegura.
describe('[Fix 5] filtro de exclusión de BankMovement.find', () => {
  test('excluye movimientos ya vinculados (erpLinks:{$size:0}), ya identificados (status:{$ne:identificado}) e inactivos (isActive:{$ne:false})', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([]);

    await evaluarPendientes();

    expect(BankMovement.find).toHaveBeenCalledTimes(1);
    const filtroReal = BankMovement.find.mock.calls[0][0];
    expect(filtroReal).toMatchObject({
      erpLinks: { $size: 0 },
      status: { $ne: 'identificado' },
      isActive: { $ne: false },
    });
  });
});

describe('badge "compartido" (design.md "Candidate exclusivity")', () => {
  test('un mismo movementId candidato de 2 solicitudes abiertas distintas: compartido:true en AMBAS', async () => {
    const crA = fakeCr({ _id: 'cr-a' });
    const crB = fakeCr({ _id: 'cr-b' });
    NumoCollectionRequest.find.mockResolvedValue([crA, crB]);
    mockBankMovementFind([fakeMov({ _id: 'mov-compartido', deposito: 1010 })]);

    await evaluarPendientes();

    expect(crA.candidatos[0]).toMatchObject({ movementId: 'mov-compartido', compartido: true });
    expect(crB.candidatos[0]).toMatchObject({ movementId: 'mov-compartido', compartido: true });
  });

  test('un movementId candidato de UNA sola solicitud: compartido:false', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([fakeMov({ _id: 'mov-solo', deposito: 1010 })]);

    await evaluarPendientes();

    expect(cr.candidatos[0]).toMatchObject({ compartido: false });
  });
});

describe('aislamiento por solicitud (spec.md: "one request\'s failure MUST NOT abort the batch")', () => {
  test('un error de MATCHING en una solicitud no impide evaluar/guardar las demás', async () => {
    const crRota = fakeCr({
      _id: 'cr-rota',
      // ventana.desde inválida a propósito -> new Date(cr.ventana.desde) dentro del filtro
      // de matching dispara un error real al comparar, no un mock de error artificial.
      ventana: null,
    });
    const crSana = fakeCr({ _id: 'cr-sana' });
    NumoCollectionRequest.find.mockResolvedValue([crRota, crSana]);
    mockBankMovementFind([fakeMov({ _id: 'mov-ok', deposito: 1015 })]);

    const resultado = await evaluarPendientes();

    expect(crSana.candidatos).toHaveLength(1);
    // crRota nunca llega a la etapa de persistencia (el error de matching la excluye antes) —
    // solo crSana genera una escritura atómica.
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledTimes(1);
    expect(resultado.evaluadas).toBe(2);
  });

  test('un error al GUARDAR (updateOne rechaza) una solicitud no impide que las demás se guarden', async () => {
    const crFalla = fakeCr({ _id: 'cr-falla' });
    const crSana = fakeCr({ _id: 'cr-sana-2' });
    NumoCollectionRequest.find.mockResolvedValue([crFalla, crSana]);
    mockBankMovementFind([fakeMov({ _id: 'mov-ok', deposito: 1015 })]);
    NumoCollectionRequest.updateOne.mockImplementation((filtro) => (
      filtro._id === 'cr-falla'
        ? Promise.reject(new Error('Mongo caído'))
        : Promise.resolve({ matchedCount: 1 })
    ));

    const resultado = await evaluarPendientes();

    expect(crSana.candidatos).toHaveLength(1);
    expect(resultado.conCambios).toBe(1);
  });
});

describe('expiry/throttle (design.md "Expiry")', () => {
  const AHORA = new Date('2026-12-11T12:00:00.000Z');

  test('ventana expirada hace MÁS de 30 días + ultimaBusquedaAt reciente (<24h): no elegible', () => {
    const cr = fakeCr({
      ventana: { desde: new Date('2026-10-01T06:00:00.000Z'), hasta: new Date('2026-10-02T06:00:00.000Z') },
      ultimaBusquedaAt: new Date('2026-12-11T06:00:00.000Z'),
    });
    expect(_elegibleParaEvaluar(cr, AHORA)).toBe(false);
  });

  test('ventana expirada hace MÁS de 30 días + ultimaBusquedaAt viejo (>=24h): SÍ elegible', () => {
    const cr = fakeCr({
      ventana: { desde: new Date('2026-10-01T06:00:00.000Z'), hasta: new Date('2026-10-02T06:00:00.000Z') },
      ultimaBusquedaAt: new Date('2026-12-09T06:00:00.000Z'),
    });
    expect(_elegibleParaEvaluar(cr, AHORA)).toBe(true);
  });

  test('ventana expirada + ultimaBusquedaAt null (nunca evaluada): SÍ elegible', () => {
    const cr = fakeCr({
      ventana: { desde: new Date('2026-10-01T06:00:00.000Z'), hasta: new Date('2026-10-02T06:00:00.000Z') },
      ultimaBusquedaAt: null,
    });
    expect(_elegibleParaEvaluar(cr, AHORA)).toBe(true);
  });

  test('ventana NO expirada: siempre elegible, sin importar ultimaBusquedaAt', () => {
    const cr = fakeCr({
      ventana: { desde: new Date('2026-12-01T06:00:00.000Z'), hasta: new Date('2026-12-13T06:00:00.000Z') },
      ultimaBusquedaAt: AHORA,
    });
    expect(_elegibleParaEvaluar(cr, AHORA)).toBe(true);
  });

  test('ignorarThrottle:true (botón "Buscar ahora"): elegible aunque la ventana esté expirada y ultimaBusquedaAt sea reciente', () => {
    const cr = fakeCr({
      ventana: { desde: new Date('2026-10-01T06:00:00.000Z'), hasta: new Date('2026-10-02T06:00:00.000Z') },
      ultimaBusquedaAt: new Date('2026-12-11T06:00:00.000Z'),
    });
    expect(_elegibleParaEvaluar(cr, AHORA, { ignorarThrottle: true })).toBe(true);
  });
});

describe('soloIds (POST /:id/buscar)', () => {
  test('restringe la query de NumoCollectionRequest al id pedido', async () => {
    NumoCollectionRequest.find.mockResolvedValue([]);
    await evaluarPendientes({ soloIds: ['cr-x'] });
    expect(NumoCollectionRequest.find).toHaveBeenCalledWith({
      status: { $in: ['buscando', 'candidatos'] },
      _id: { $in: ['cr-x'] },
    });
  });

  test('con soloIds, ignora el throttle de ventana expirada (acción humana puntual)', async () => {
    const crExpiradaThrottleada = fakeCr({
      _id: 'cr-x',
      ventana: { desde: new Date('2026-10-01T06:00:00.000Z'), hasta: new Date('2026-10-02T06:00:00.000Z') },
      ultimaBusquedaAt: new Date(),
    });
    NumoCollectionRequest.find.mockResolvedValue([crExpiradaThrottleada]);
    mockBankMovementFind([]);

    const resultado = await evaluarPendientes({ soloIds: ['cr-x'] });

    expect(resultado.evaluadas).toBe(1);
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledTimes(1);
  });
});

describe('RELIABILITY-001 — carrera cron vs confirm()/cancel() (ronda de corrección post-review, corroborado por refutador)', () => {
  test('la solicitud cambió de estado (confirm()/cancel()) ENTRE la lectura y el intento de persistir: el cron descarta ese resultado puntual (matchedCount:0), no lo cuenta como cambio, y sigue con el resto del batch', async () => {
    const crCarrera = fakeCr({ _id: 'cr-carrera' });
    const crSana = fakeCr({ _id: 'cr-sana-3' });
    NumoCollectionRequest.find.mockResolvedValue([crCarrera, crSana]);
    mockBankMovementFind([fakeMov({ _id: 'mov-ok', deposito: 1015 })]);
    // crCarrera: entre el find() de arriba y este updateOne, confirm()/cancel() ya la movió
    // a un status fuera de ESTATUS_ABIERTOS (ej. 'confirmando'/'conciliada') -> el filtro de
    // status NO matchea, matchedCount:0.
    NumoCollectionRequest.updateOne.mockImplementation((filtro) => (
      filtro._id === 'cr-carrera'
        ? Promise.resolve({ matchedCount: 0 })
        : Promise.resolve({ matchedCount: 1 })
    ));

    const resultado = await evaluarPendientes();

    // Solo crSana cuenta como cambio real -> conCambios:1 (nunca 2: crCarrera se descarta).
    expect(resultado.conCambios).toBe(1);
    expect(resultado.evaluadas).toBe(2);
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: 'cr-carrera', status: { $in: ['buscando', 'candidatos'] } },
      expect.any(Object),
    );
  });

  test('el filtro de persistencia usa el MISMO criterio de "abierto" (ESTATUS_ABIERTOS) para toda solicitud, no uno inventado ad-hoc', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([fakeMov({ _id: 'mov-ok', deposito: 1015 })]);

    await evaluarPendientes();

    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: cr._id, status: { $in: ['buscando', 'candidatos'] } },
      expect.any(Object),
    );
  });
});
