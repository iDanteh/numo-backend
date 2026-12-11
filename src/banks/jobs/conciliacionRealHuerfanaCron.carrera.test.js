'use strict';

// conciliacionRealHuerfanaCron.carrera.test.js — test de integración de la carrera
// entre conciliacionRealHuerfanaCron.js (recuperarCorridasHuerfanas) y
// conciliacion-real.service.js#correrConciliacion ("Ronda 4" del fix, defecto real
// encontrado por un validador de fix-delta detached sobre el fix que agregó el cron
// + los pools de worker threads: ver el comentario de cabecera de
// conciliacion-real.service.js para el detalle completo).
//
// Mismo patrón de mocking que conciliacion-real.service.test.js (modelos Mongo
// automockeados, sin servidor Mongo real, `_rangoAnioMesMexico` real vía
// jest.requireActual) — acá además se requiere el cron real (node-cron mockeado,
// mismo patrón que satSyncJob.clusterGate.test.js) para ejercitar
// recuperarCorridasHuerfanas() de verdad, no un doble simulado a mano.
jest.mock('node-cron', () => ({ schedule: jest.fn(() => ({ stop: jest.fn() })) }));
jest.mock('../domains/banks/BankMovement.model');
jest.mock('../domains/banks/ConciliacionRealRun.model');
jest.mock('../shared/utils/mongo-tx');
jest.mock('../domains/banks/bank.service', () => {
  const real = jest.requireActual('../domains/banks/bank.service');
  return { _rangoAnioMesMexico: real._rangoAnioMesMexico };
});

// Intervalo del heartbeat chico a propósito, SOLO para este archivo de test — hay
// que setearlo ANTES del primer require de conciliacion-real.service.js: ese
// módulo lee `CONCILIACION_REAL_HEARTBEAT_MS` una sola vez al cargar (mismo
// patrón que CONCILIACION_REAL_HUERFANA_UMBRAL_MS en el cron), así que
// seteándolo más tarde (p.ej. en un beforeAll) no tendría ningún efecto. Un
// valor chico deja probar el heartbeat sin depender de minutos reales de test;
// no afecta a la prueba de "carrera" de abajo porque esa fuerza la condición de
// vencido directamente sobre `updatedAt`, sin esperar ningún tick real.
process.env.CONCILIACION_REAL_HEARTBEAT_MS = '15';

const BankMovement = require('../domains/banks/BankMovement.model');
const ConciliacionRealRun = require('../domains/banks/ConciliacionRealRun.model');
const { conTransaccion } = require('../shared/utils/mongo-tx');
const { correrConciliacion } = require('../domains/banks/conciliacion-real.service');
const { recuperarCorridasHuerfanas } = require('./conciliacionRealHuerfanaCron');

const USER = { _id: 'user-1', nombre: 'Ana' };

function fakeMov(overrides = {}) {
  return {
    _id: 'mov-1',
    banco: 'BBVA',
    fecha: new Date('2026-11-15T12:00:00.000Z'),
    concepto: 'PAGO X',
    deposito: null,
    retiro: null,
    saldo: 1000,
    numeroAutorizacion: null,
    referenciaNumerica: null,
    status: 'no_identificado',
    saldoErp: null,
    erpLinks: [],
    hash: null,
    conciliacionReal: undefined,
    ...overrides,
  };
}

function fakeLinea(overrides = {}) {
  return {
    idx: 0,
    fecha: new Date('2026-11-15T12:00:00.000Z'),
    concepto: 'PAGO X',
    deposito: null,
    retiro: null,
    saldo: 1000,
    numeroAutorizacion: null,
    referenciaNumerica: null,
    ...overrides,
  };
}

// fakeRun — "documento" en memoria que simula el estado real en Mongo de la corrida
// que está insertando correrConciliacion(): tanto los mocks de ConciliacionRealRun
// (usados por el servicio) como el de updateMany (usado por el cron real) leen y
// escriben sobre el MISMO objeto, para que la carrera sea genuina y no un doble
// narrado a mano por cada lado.
let fakeRun = null;

beforeEach(() => {
  jest.clearAllMocks();
  fakeRun = null;
  conTransaccion.mockImplementation((fn) => fn(null)); // standalone, igual que el stress-test real del repo

  BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([]) });

  ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(null) }); // sin corrida 'aplicada' previa
  // Usado tanto por el heartbeat (refresca updatedAt) como por marcarFallida
  // (estado -> 'fallida') — ambos mutan el mismo fakeRun en memoria, igual que
  // Mongo real mutaría el mismo documento.
  ConciliacionRealRun.updateOne.mockImplementation(async (filter, update) => {
    if (fakeRun && filter.runId === fakeRun.runId && filter.estado === fakeRun.estado) {
      Object.assign(fakeRun, update.$set);
    }
    return { acknowledged: true };
  });

  ConciliacionRealRun.create.mockImplementation(async (docs) => {
    fakeRun = {
      ...docs[0],
      // "Vencida" a propósito: más vieja que CONCILIACION_REAL_HUERFANA_UMBRAL_MS
      // (15 min por defecto) — es justo el escenario que el heartbeat normalmente
      // evita; acá lo forzamos para ejercitar la red de seguridad del paso 5 (el
      // heartbeat real corre cada 2 min por defecto, muy por debajo de esto, pero
      // este test no espera minutos reales: fuerza directamente la condición que
      // el cron evalúa).
      updatedAt: new Date(Date.now() - 20 * 60 * 1000),
    };
    return [{ ...fakeRun, toObject() { return { ...this }; } }];
  });

  ConciliacionRealRun.findOneAndUpdate.mockImplementation(async (filter, update) => {
    if (!fakeRun || filter.runId !== fakeRun.runId) return null;
    if (filter.estado !== fakeRun.estado) return null; // misma semántica que un filtro Mongo real
    Object.assign(fakeRun, update.$set);
    return { ...fakeRun, toObject() { return { ...this }; } };
  });

  // recuperarCorridasHuerfanas() real llama a updateMany({estado:'procesando',
  // updatedAt:{$lt:limite}}, ...) — este mock modela el efecto real que tendría
  // contra Mongo: solo toca fakeRun si de verdad matchea el filtro.
  ConciliacionRealRun.updateMany.mockImplementation(async (filter, update) => {
    if (!fakeRun) return { modifiedCount: 0 };
    const matchaEstado = fakeRun.estado === filter.estado;
    const matchaVencida = fakeRun.updatedAt < filter.updatedAt.$lt;
    if (matchaEstado && matchaVencida) {
      Object.assign(fakeRun, update.$set);
      return { modifiedCount: 1 };
    }
    return { modifiedCount: 0 };
  });
});

describe('carrera real: conciliacionRealHuerfanaCron.js vs correrConciliacion#persistir (paso 5)', () => {
  test('el cron marca "fallida" la corrida EXACTAMENTE entre el bulkWrite (ya comiteado) y la promoción — persistir() la recupera a "aplicada" en vez de fallar, sin dejar BankMovement huérfanos', async () => {
    const cand = fakeMov({
      _id: 'mov-race', numeroAutorizacion: 'R1', deposito: 50, status: 'identificado', saldoErp: 50, erpLinks: [{ erpId: 'E1' }],
    });
    BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([cand]) });
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: 'R1', deposito: 50 });

    BankMovement.bulkWrite.mockImplementation(async () => {
      // El bulkWrite "ya comitió" (standalone, sin transacción real — ver cabecera
      // de conciliacion-real.service.js) — en este preciso instante, de forma
      // concurrente, el sweep del cron corre y gana la carrera contra el paso 5
      // (que todavía no llegó a ejecutarse).
      const modificadas = await recuperarCorridasHuerfanas();
      expect(modificadas).toBe(1); // confirma que el cron de verdad reclasificó esta corrida
      expect(fakeRun.estado).toBe('fallida');
      return { acknowledged: true };
    });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    // Resultado final: consistente — 'aplicada', con nota de auditoría de la carrera.
    expect(resultado.estado).toBe('aplicada');
    expect(resultado.recuperacionCarreraCron).toMatchObject({ nota: expect.stringContaining('huérfanos') });

    // El BankMovement modificado por el bulkWrite real nunca queda huérfano de una
    // corrida reportada 'fallida': el documento final en 'conciliacion_real_runs'
    // terminó 'aplicada', así que el changelog (via bulkWrite) y el estado de la
    // corrida son consistentes entre sí.
    expect(BankMovement.bulkWrite).toHaveBeenCalledTimes(1);
    expect(fakeRun.estado).toBe('aplicada');
  });

  test('sin carrera (caso normal): el cron no encuentra nada que reclasificar y la corrida se promueve directo a "aplicada"', async () => {
    BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([]) });
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: 'SIN-MATCH', deposito: 1 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(resultado.estado).toBe('aplicada');
    expect(resultado.recuperacionCarreraCron?.at ?? null).toBeNull();
  });
});

describe('heartbeat (requisito 1, defensa en profundidad): mientras persistir() sigue "procesando", refresca updatedAt para que el cron no la vea vencida', () => {
  test('un paso lento dentro de persistir() no deja a la corrida "vencida": el heartbeat refresca updatedAt antes de que el cron la reclasifique', async () => {
    const cand = fakeMov({
      _id: 'mov-slow', numeroAutorizacion: 'R2', deposito: 75, status: 'identificado', saldoErp: 75, erpLinks: [{ erpId: 'E1' }],
    });
    BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([cand]) });
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: 'R2', deposito: 75 });

    // bulkWrite tarda más que varios ticks del heartbeat (15ms) pero bien por
    // debajo del umbral de huérfanas (15 min) — simula contención real sin
    // necesitar minutos reales de test.
    BankMovement.bulkWrite.mockImplementation(() => new Promise((resolve) => {
      setTimeout(() => resolve({ acknowledged: true }), 300);
    }));

    const promesa = correrConciliacion('BBVA', 2026, 11, [linea], USER);

    // Mientras el bulkWrite sigue pendiente, el cron corre (mismo patrón que el
    // sweep recurrente de node-cron) — si el heartbeat está refrescando
    // updatedAt, NO debe encontrar nada vencido todavía. Para entonces ya
    // pasaron varios ticks del heartbeat (15ms cada uno).
    await new Promise((resolve) => setTimeout(resolve, 150));
    const modificadasDurante = await recuperarCorridasHuerfanas();
    expect(modificadasDurante).toBe(0);
    expect(fakeRun.estado).toBe('procesando');

    const resultado = await promesa;
    expect(resultado.estado).toBe('aplicada');
  });
});
