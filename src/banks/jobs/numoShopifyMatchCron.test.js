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
jest.mock('../domains/numo-collection-requests/numo-shopify-config', () => ({
  ventanaDiasConfig: jest.fn(), tarifasConfig: jest.fn(),
}));

const NumoCollectionRequest = require('../domains/numo-collection-requests/NumoCollectionRequest.model');
const BankMovement = require('../domains/banks/BankMovement.model');
const globalConfigService = require('../../shared/services/global-config.service');
const { ventanaDiasConfig, tarifasConfig } = require('../domains/numo-collection-requests/numo-shopify-config');
const { evaluarPendientes, _elegibleParaEvaluar } = require('./numoShopifyMatchCron');

// Tarifas "sin fee" (pct:0, fijo:0) — default de este archivo de tests: con esto, net(cxcs) ===
// Σ montoVenta exacto, así que montoEsperado/tolerancia/ventana por default de fakeCr() NO
// cambian al recalcularse (mismo valor antes/después) y todos los tests YA escritos que no les
// importa el recálculo retroactivo siguen pasando sin tocarlos.
const TARIFAS_SIN_FEE = {
  tarjeta_nacional: { pct: 0, fijo: 0 },
  tarjeta_internacional: { pct: 0, fijo: 0 },
  amex: { pct: 0, fijo: 0 },
  usdc: { pct: 0, fijo: 0 },
  oxxo: { pct: 0, fijo: 0 },
};

function fakeCr(overrides = {}) {
  return {
    _id: 'cr-1',
    status: 'buscando',
    // fechaVenta 2026-11-02 (08:30 hora MX) + ventanaDias:11 (mock default de abajo) ->
    // calcularVentana() da EXACTO [2026-11-01T06:00:00Z, 2026-11-13T06:00:00Z], el mismo
    // snapshot ya hardcodeado acá — así el recálculo retroactivo (Task 5) no cambia nada por
    // default; los tests que SÍ quieren ejercitarlo pisan ventanaDiasConfig/tarifasConfig o
    // montoEsperado/tolerancia/ventana a propósito.
    fechaVenta: new Date('2026-11-02T14:30:00.000Z'),
    cxcs: [{
      erpId: 'CXC-1', montoVenta: 1000, pedidoShopify: null, formaPago: 'tarjeta_nacional', feeManualPct: null,
    }],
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
  ventanaDiasConfig.mockResolvedValue(11);
  tarifasConfig.mockResolvedValue(TARIFAS_SIN_FEE);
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
  // NOTA (Task 5 — recálculo retroactivo): antes de este cambio, una `ventana` corrupta
  // persistida en Mongo (ej. null) alcanzaba para disparar este caso vía el try/catch del loop
  // de "unión de ventanas/tolerancias". Ahora el recálculo retroactivo CORRE ANTES de ese loop
  // y reconstruye montoEsperado/tolerancia/ventana desde cxcs/fechaVenta/config vigente en CADA
  // corrida — una `ventana`/`montoEsperado` vieja corrupta en un documento por lo demás válido
  // queda auto-reparada, ya no dispara ningún error ahí. El punto de falla real por-solicitud
  // ahora es el recálculo en sí (matcher.recalcularEstimacion, ej. formaPago inconsistente
  // entre CxC del mismo pedidoShopify — dato corrupto que ningún recálculo puede reparar solo).
  test('un error RECALCULANDO la estimación (formaPago inconsistente entre CxC del mismo pedidoShopify) no impide evaluar/guardar las demás', async () => {
    const crRota = fakeCr({
      _id: 'cr-rota',
      cxcs: [
        {
          erpId: 'A', montoVenta: 500, pedidoShopify: '#900', formaPago: 'tarjeta_nacional',
        },
        {
          erpId: 'B', montoVenta: 300, pedidoShopify: '#900', formaPago: 'amex',
        },
      ],
    });
    const crSana = fakeCr({ _id: 'cr-sana' });
    NumoCollectionRequest.find.mockResolvedValue([crRota, crSana]);
    mockBankMovementFind([fakeMov({ _id: 'mov-ok', deposito: 1015 })]);

    const resultado = await evaluarPendientes();

    expect(crSana.candidatos).toHaveLength(1);
    // crRota nunca llega a la etapa de persistencia (el error de recálculo la excluye antes) —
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

// Task 5 (recálculo retroactivo): montoEsperado/tolerancia/ventana se snapshotean en
// create()/agregarCxcs() (numo-collection-request.service.js) y, SIN esto, una solicitud
// abierta vieja nunca reflejaría un cambio posterior en GlobalConfig (ventana o tarifas) — ni
// el cron ni "Buscar ahora" los recalculaban. evaluarPendientes() ahora recalcula CADA
// solicitud pendiente contra la config VIGENTE en cada corrida, usando/persistiendo el nuevo
// valor si cambió.
describe('recálculo retroactivo de montoEsperado/tolerancia/ventana (Task 5)', () => {
  test('solicitud con montoEsperado/tolerancia DESACTUALIZADOS vs. la config vigente: se recalcula Y se persiste el nuevo valor en el MISMO updateOne atómico', async () => {
    // Tarifa real vigente para tarjeta_nacional (distinta del default "sin fee" de este
    // archivo) -> net(1000) = 1000 - round2(3.00+0.034*1000) = 963.00; tolerancia = round2(2%*963) = 19.26.
    tarifasConfig.mockResolvedValue({
      tarjeta_nacional: { pct: 0.034, fijo: 3.00 },
      tarjeta_internacional: { pct: 0.039, fijo: 3.00 },
      amex: { pct: 0.039, fijo: 3.00 },
      usdc: { pct: 0.034, fijo: 3.00 },
      oxxo: { pct: 0.038, fijo: 4.00 },
    });
    // cr.montoEsperado/tolerancia (1000/20) quedaron desactualizados — son el snapshot viejo,
    // de ANTES de que la tarifa real tuviera fee.
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([]);

    const resultado = await evaluarPendientes();

    expect(cr.montoEsperado).toBe(963.00);
    expect(cr.tolerancia).toBe(19.26);
    expect(resultado.evaluadas).toBe(1);
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: cr._id, status: { $in: ['buscando', 'candidatos'] } },
      expect.objectContaining({ $set: expect.objectContaining({ montoEsperado: 963.00, tolerancia: 19.26 }) }),
    );
  });

  test('solicitud con ventana DESACTUALIZADA vs. NUMO_SHOPIFY_VENTANA_DIAS vigente: se recalcula Y se persiste', async () => {
    // ventanaDias pasa de 11 (default del fixture) a 20 -> la ventana crece, cambia `hasta`.
    ventanaDiasConfig.mockResolvedValue(20);
    const cr = fakeCr();
    const ventanaViejaHasta = cr.ventana.hasta.getTime();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([]);

    await evaluarPendientes();

    expect(cr.ventana.hasta.getTime()).not.toBe(ventanaViejaHasta);
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: cr._id, status: { $in: ['buscando', 'candidatos'] } },
      expect.objectContaining({ $set: expect.objectContaining({ ventana: cr.ventana }) }),
    );
  });

  test('montoEsperado/tolerancia/ventana YA están al día: no se agregan al $set (solo candidatos/ultimaBusquedaAt)', async () => {
    const cr = fakeCr(); // tarifas/ventanaDias por default (TARIFAS_SIN_FEE, 11 días) coinciden EXACTO con el snapshot de fakeCr().
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([]);

    await evaluarPendientes();

    const [, update] = NumoCollectionRequest.updateOne.mock.calls[0];
    expect(update.$set).not.toHaveProperty('montoEsperado');
    expect(update.$set).not.toHaveProperty('tolerancia');
    expect(update.$set).not.toHaveProperty('ventana');
  });

  test('la config (ventanaDiasConfig/tarifasConfig) se lee UNA SOLA VEZ por corrida, sin importar cuántas solicitudes pendientes haya', async () => {
    const crs = [
      fakeCr({ _id: 'cr-a' }), fakeCr({ _id: 'cr-b' }), fakeCr({ _id: 'cr-c' }),
    ];
    NumoCollectionRequest.find.mockResolvedValue(crs);
    mockBankMovementFind([]);

    await evaluarPendientes();

    expect(ventanaDiasConfig).toHaveBeenCalledTimes(1);
    expect(tarifasConfig).toHaveBeenCalledTimes(1);
  });

  test('un error recalculando UNA solicitud (ventanaDiasConfig/tarifasConfig siguen habiéndose leído una sola vez) no impide que las demás se recalculen/persistan', async () => {
    const crRota = fakeCr({
      _id: 'cr-rota',
      cxcs: [
        {
          erpId: 'A', montoVenta: 500, pedidoShopify: '#900', formaPago: 'tarjeta_nacional',
        },
        {
          erpId: 'B', montoVenta: 300, pedidoShopify: '#900', formaPago: 'amex',
        },
      ],
    });
    const crSana = fakeCr({ _id: 'cr-sana' });
    NumoCollectionRequest.find.mockResolvedValue([crRota, crSana]);
    mockBankMovementFind([]);

    const resultado = await evaluarPendientes();

    expect(ventanaDiasConfig).toHaveBeenCalledTimes(1);
    expect(tarifasConfig).toHaveBeenCalledTimes(1);
    expect(resultado.evaluadas).toBe(2);
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledTimes(1);
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: 'cr-sana', status: { $in: ['buscando', 'candidatos'] } },
      expect.any(Object),
    );
  });
});

// [Fix 4 — RELIABILITY-002, WARNING] huboCambio (que gatea tanto el push a historial[] como el
// contador conCambios) se calculaba SOLO comparando el set de movementId de candidatos
// antes/después. Si el recálculo retroactivo cambiaba montoEsperado/tolerancia/ventana (ya
// capturado en idsConEstimacionActualizada) pero la lista de candidatos quedaba IGUAL, no se
// escribía nada en historial[] ni se contaba en conCambios — gap de auditoría.
describe('[Fix 4] historial del recálculo retroactivo cuando SOLO cambia la estimación (RELIABILITY-002)', () => {
  test('estimación cambia (montoEsperado/tolerancia) pero candidatos NO cambian: historial registra 1 entrada tipo "estimacion-recalculada" y conCambios se incrementa', async () => {
    // Tarifa real vigente (distinta del default "sin fee" de este archivo) -> net(1000) = 963,
    // tolerancia = 19.26 — igual que el test de "recálculo retroactivo" de arriba.
    tarifasConfig.mockResolvedValue({
      tarjeta_nacional: { pct: 0.034, fijo: 3.00 },
      tarjeta_internacional: { pct: 0.039, fijo: 3.00 },
      amex: { pct: 0.039, fijo: 3.00 },
      usdc: { pct: 0.034, fijo: 3.00 },
      oxxo: { pct: 0.038, fijo: 4.00 },
    });
    const cr = fakeCr(); // candidatos:[] por default
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([]); // sin movimientos -> candidatos siguen en [] (sin cambio ahí)

    const resultado = await evaluarPendientes();

    expect(cr.candidatos).toHaveLength(0); // candidatos NO cambiaron
    expect(resultado.conCambios).toBe(1); // pero SÍ cuenta como cambio (estimación)
    const [, update] = NumoCollectionRequest.updateOne.mock.calls[0];
    expect(update.$push).toBeDefined();
    expect(update.$push.historial.tipo).toBe('estimacion-recalculada');
    expect(update.$push.historial.detalle).toEqual(expect.stringContaining('963'));
  });

  test('candidatos Y estimación cambian a la vez: UNA sola entrada combinada de historial, nunca duplicada', async () => {
    tarifasConfig.mockResolvedValue({
      tarjeta_nacional: { pct: 0.034, fijo: 3.00 },
      tarjeta_internacional: { pct: 0.039, fijo: 3.00 },
      amex: { pct: 0.039, fijo: 3.00 },
      usdc: { pct: 0.034, fijo: 3.00 },
      oxxo: { pct: 0.038, fijo: 4.00 },
    });
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    // net(1000) tarjeta_nacional real = 963, tolerancia 19.26 -> este movimiento SÍ entra en
    // tolerancia del nuevo montoEsperado (963±19.26) y es un candidato NUEVO (antes 0).
    mockBankMovementFind([fakeMov({ _id: 'mov-ok', deposito: 965 })]);

    const resultado = await evaluarPendientes();

    expect(cr.candidatos).toHaveLength(1); // candidatos SÍ cambiaron (0 -> 1)
    expect(resultado.conCambios).toBe(1);
    const [, update] = NumoCollectionRequest.updateOne.mock.calls[0];
    // Un solo push, un solo objeto historial — nunca un array con 2 entradas.
    expect(Array.isArray(update.$push.historial)).toBe(false);
  });
});

// [Fix 5 — RESIL-002, WARNING] `await Promise.all([ventanaDiasConfig(), tarifasConfig()])` no
// tenía try/catch local — cualquier error que no fuera "no existe la configuración" (ya
// manejado DENTRO de esas funciones) se propagaba sin capturar y abortaba el 100% del matching
// de esa corrida (TODAS las solicitudes abiertas, no solo las que necesitaban recalcularse).
describe('[Fix 5] degradación si GlobalConfig falla a mitad de corrida (RESIL-002)', () => {
  test('tarifasConfig/ventanaDiasConfig rechaza con un error REAL (no "no existe la configuración"): la corrida completa igual corre el matching usando los valores YA guardados, sin abortar, y se loguea el error', async () => {
    const consoleErrorSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
    tarifasConfig.mockRejectedValue(new Error('Postgres caído'));
    const cr = fakeCr(); // montoEsperado:1000, tolerancia:20, ventana ya guardados en el fixture
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([fakeMov({ _id: 'mov-ok', deposito: 1015 })]); // dentro de 1000±20

    const resultado = await evaluarPendientes();

    // El batch NO abortó: la solicitud se evaluó/persistió con los valores YA guardados.
    expect(resultado.evaluadas).toBe(1);
    expect(cr.candidatos).toHaveLength(1);
    expect(cr.candidatos[0]).toMatchObject({ movementId: 'mov-ok' });
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledTimes(1);
    expect(consoleErrorSpy).toHaveBeenCalledWith(expect.stringContaining('Postgres caído'));

    consoleErrorSpy.mockRestore();
  });

  test('con la config caída, NUNCA se marca ninguna solicitud como "estimación actualizada" (no hay recálculo retroactivo esta corrida)', async () => {
    const consoleErrorSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
    ventanaDiasConfig.mockRejectedValue(new Error('CONFIG_MASTER_KEY faltante'));
    const cr = fakeCr();
    NumoCollectionRequest.find.mockResolvedValue([cr]);
    mockBankMovementFind([]);

    await evaluarPendientes();

    const [, update] = NumoCollectionRequest.updateOne.mock.calls[0];
    expect(update.$set).not.toHaveProperty('montoEsperado');
    expect(update.$set).not.toHaveProperty('tolerancia');
    expect(update.$set).not.toHaveProperty('ventana');

    consoleErrorSpy.mockRestore();
  });
});
