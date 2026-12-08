'use strict';

// conciliacion-real.service.test.js — Fase 4 ("servicio orquestador") de
// "Conciliación Bancaria contra Estado de Cuenta Real".
//
// Sección 1 (4.1 RED): clasificador puro `_clasificarCandidato` — conciliado SOLO
// cuando `identificado && erpDiferencia(mov)===0` (cero exacto, NO la tolerancia de
// $1 de `erpCuadra()`); cualquier otra diferencia (incluido 0<|dif|<=1, que SÍ
// cuadraría con `erpCuadra()`) debe caer en "diferencia" (visible-no-conciliado).
//
// Sección 2 (4.3-4.7): `correrConciliacion`/`revertirCorrida` — mismo patrón de
// mocking que el resto del dominio banks (jest.mock de los modelos Mongo +
// conTransaccion, sin servidor Mongo real — ver bank.service.erpUnlinkHooks.test.js
// y caja-transferencia-confirm.service.test.js). `_rangoAnioMesMexico` se toma REAL
// de bank.service.js (pura, sin I/O) vía jest.requireActual; el resto de ese módulo
// se mockea para no arrastrar sus propias dependencias (BankMovement.model ya está
// automockeado para todo el archivo, así que su require interno resuelve igual).
jest.mock('./BankMovement.model');
jest.mock('./ConciliacionRealRun.model');
jest.mock('../../shared/utils/mongo-tx');
jest.mock('./bank.service', () => {
  const real = jest.requireActual('./bank.service');
  return { _rangoAnioMesMexico: real._rangoAnioMesMexico };
});

const BankMovement = require('./BankMovement.model');
const ConciliacionRealRun = require('./ConciliacionRealRun.model');
const { conTransaccion } = require('../../shared/utils/mongo-tx');
const {
  correrConciliacion, obtenerCorrida, listarCorridas, revertirCorrida, _clasificarCandidato,
} = require('./conciliacion-real.service');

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

// ── Sección 1 (4.1 RED): clasificador puro ──────────────────────────────────

describe('_clasificarCandidato — tolerancia $0 exacta (NO la de $1 de erpCuadra)', () => {
  test('retiro: conciliado SOLO por Capa A, sin importar status/erpDiferencia', () => {
    const mov = fakeMov({
      retiro: 500, deposito: null, status: 'no_identificado', saldoErp: null, erpLinks: [],
    });
    expect(_clasificarCandidato(mov)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: null });
  });

  test('retiro identificado con diferencia real distinta de 0: SIGUE conciliado (Layer A alone)', () => {
    const mov = fakeMov({
      retiro: 500, deposito: null, status: 'identificado', saldoErp: 100, erpLinks: [{ erpId: 'E1' }],
    });
    const r = _clasificarCandidato(mov);
    expect(r.diferencia).toBe(400); // deposito??retiro??0 => retiro(500) - saldoErp(100)
    expect(r.resultado).toBe('conciliado');
    expect(r.conciliado).toBe(true);
  });

  test('no-retiro, identificado, diferencia EXACTA 0: conciliado', () => {
    const mov = fakeMov({
      deposito: 1000, status: 'identificado', saldoErp: 1000, erpLinks: [{ erpId: 'E1' }],
    });
    expect(_clasificarCandidato(mov)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: 0 });
  });

  test('no-retiro, identificado, 0<|diferencia|<=1 (CUADRA con erpCuadra $1, pero NO con los $0 exactos): diferencia', () => {
    const mov = fakeMov({
      deposito: 1000, status: 'identificado', saldoErp: 999.5, erpLinks: [{ erpId: 'E1' }],
    });
    const r = _clasificarCandidato(mov);
    expect(r.diferencia).toBeCloseTo(0.5);
    expect(r.resultado).toBe('diferencia');
    expect(r.conciliado).toBe(false);
  });

  test('no-retiro, identificado, diferencia = -1.00 exacto (borde de erpCuadra, SIGUE sin ser $0): diferencia', () => {
    const mov = fakeMov({
      deposito: 1000, status: 'identificado', saldoErp: 1001, erpLinks: [{ erpId: 'E1' }],
    });
    const r = _clasificarCandidato(mov);
    expect(r.diferencia).toBe(-1);
    expect(r.resultado).toBe('diferencia');
    expect(r.conciliado).toBe(false);
  });

  test('no-retiro, diferencia exacta 0 pero SIN identificado: diferencia (status es parte del gate)', () => {
    const mov = fakeMov({
      deposito: 1000, status: 'no_identificado', saldoErp: 1000, erpLinks: [{ erpId: 'E1' }],
    });
    expect(_clasificarCandidato(mov)).toEqual({ resultado: 'diferencia', conciliado: false, diferencia: 0 });
  });

  test('no-retiro sin erpLinks (erpDiferencia=null): diferencia, nunca conciliado', () => {
    const mov = fakeMov({
      deposito: 1000, status: 'identificado', saldoErp: null, erpLinks: [],
    });
    expect(_clasificarCandidato(mov)).toEqual({ resultado: 'diferencia', conciliado: false, diferencia: null });
  });
});

// ── Sección 2: correrConciliacion / revertirCorrida ─────────────────────────

function mockCandidatos(lista) {
  BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue(lista) });
}

beforeEach(() => {
  jest.clearAllMocks();
  conTransaccion.mockImplementation((fn) => fn(null)); // standalone por default (sin replica set)
  BankMovement.bulkWrite.mockResolvedValue({ modifiedCount: 0 });
  ConciliacionRealRun.findOneAndUpdate.mockResolvedValue(null);
  ConciliacionRealRun.create.mockImplementation(async (docs) => [{ ...docs[0], toObject() { return { ...this }; } }]);
});

describe('correrConciliacion — validación de entrada', () => {
  test('banco faltante: BadRequestError', async () => {
    await expect(correrConciliacion(null, 2026, 11, [], USER)).rejects.toThrow('banco es requerido');
  });

  test('month fuera de 1-12: BadRequestError', async () => {
    await expect(correrConciliacion('BBVA', 2026, 13, [], USER)).rejects.toThrow('year y month');
  });

  test('lineas no es arreglo: BadRequestError', async () => {
    await expect(correrConciliacion('BBVA', 2026, 11, 'no-arreglo', USER)).rejects.toThrow('lineas debe ser un arreglo');
  });

  test('más de 20,000 líneas: UnprocessableError (422)', async () => {
    const muchasLineas = Array.from({ length: 20001 }, (_, i) => fakeLinea({ idx: i }));
    await expect(correrConciliacion('BBVA', 2026, 11, muchasLineas, USER)).rejects.toThrow(/excede el límite/);
  });
});

describe('correrConciliacion — Capa A + Capa B (matching y clasificación)', () => {
  test('match exacto (Capa 1b, auth) + identificado + diferencia 0: conciliado, persiste bulkWrite y _changelog', async () => {
    const cand = fakeMov({
      _id: 'mov-1', numeroAutorizacion: '123456', deposito: 1000, status: 'identificado', saldoErp: 1000, erpLinks: [{ erpId: 'E1' }],
    });
    mockCandidatos([cand]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: '123456', deposito: 1000 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(resultado.resumen).toEqual({
      conciliado: 1, diferencia: 0, ambiguo: 0, falta: 0, sobra: 0, fueraDeMes: 0,
    });
    expect(resultado.lineas[0].resultado).toBe('conciliado');
    expect(resultado.lineas[0].capa).toBe('1b');
    expect(resultado.lineas[0].movementIds).toEqual(['mov-1']);

    expect(BankMovement.bulkWrite).toHaveBeenCalledTimes(1);
    const [ops] = BankMovement.bulkWrite.mock.calls[0];
    expect(ops).toHaveLength(1);
    expect(ops[0].updateOne.filter).toEqual({ _id: 'mov-1' });
    expect(ops[0].updateOne.update.$set.conciliacionReal).toMatchObject({
      estado: 'conciliado', conciliado: true, diferencia: 0, capa: '1b', lineaIdx: [0],
    });
    expect(ops[0].updateOne.update.$push._changelog).toMatchObject({
      via: 'conciliacion-real', campo: 'conciliacionReal', de: null,
    });
  });

  test('match pero sin identificado: diferencia (visible-no-conciliado), conciliado=false', async () => {
    const cand = fakeMov({
      _id: 'mov-2', numeroAutorizacion: '999', deposito: 500, status: 'no_identificado', saldoErp: 500, erpLinks: [{ erpId: 'E1' }],
    });
    mockCandidatos([cand]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: '999', deposito: 500 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(resultado.resumen.diferencia).toBe(1);
    expect(resultado.resumen.conciliado).toBe(0);
    expect(resultado.lineas[0].resultado).toBe('diferencia');
    const [ops] = BankMovement.bulkWrite.mock.calls[0];
    expect(ops[0].updateOne.update.$set.conciliacionReal.conciliado).toBe(false);
  });

  test('retiro matcheado: conciliado vía Capa A sin importar status/erpDiferencia', async () => {
    const cand = fakeMov({
      _id: 'mov-3', numeroAutorizacion: '777', retiro: 300, deposito: null, status: 'no_identificado', saldoErp: null, erpLinks: [],
    });
    mockCandidatos([cand]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: '777', retiro: 300, deposito: null });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(resultado.resumen).toMatchObject({ conciliado: 1, diferencia: 0 });
    expect(resultado.lineas[0].resultado).toBe('conciliado');
  });

  test('sin candidato que matchee: falta ("missing in Numo")', async () => {
    mockCandidatos([]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: '000', deposito: 42 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(resultado.resumen.falta).toBe(1);
    expect(resultado.lineas[0].resultado).toBe('falta');
    expect(resultado.lineas[0].movementIds).toEqual([]);
    expect(BankMovement.bulkWrite).not.toHaveBeenCalled();
  });

  test('línea fuera del mes seleccionado: fuera_mes, NUNCA se evalúa contra candidatos', async () => {
    // Auth+monto coinciden con un candidato real — si el filtro de mes no la excluyera
    // ANTES del matching, matchearía. Debe quedar 'fuera_mes' de todas formas.
    const cand = fakeMov({ _id: 'mov-4', numeroAutorizacion: '555', deposito: 100 });
    mockCandidatos([cand]);
    const lineaFueraDeMes = fakeLinea({
      idx: 0, fecha: new Date('2026-10-15T12:00:00.000Z'), numeroAutorizacion: '555', deposito: 100,
    });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [lineaFueraDeMes], USER);

    expect(resultado.resumen).toMatchObject({ fueraDeMes: 1, conciliado: 0, diferencia: 0, falta: 0 });
    expect(resultado.lineas[0].resultado).toBe('fuera_mes');
  });

  test('ambigüedad: una línea matchea 2 candidatos distintos -> ambiguo para la línea y ambos movimientos', async () => {
    const candA = fakeMov({ _id: 'mov-A', numeroAutorizacion: '111', deposito: 200 });
    const candB = fakeMov({ _id: 'mov-B', numeroAutorizacion: '111', deposito: 200 });
    mockCandidatos([candA, candB]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: '111', deposito: 200 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(resultado.resumen.ambiguo).toBe(1);
    expect(resultado.lineas[0].resultado).toBe('ambiguo');
    expect(resultado.lineas[0].movementIds.sort()).toEqual(['mov-A', 'mov-B']);

    const ops = BankMovement.bulkWrite.mock.calls[0][0];
    const porId = Object.fromEntries(ops.map((op) => [op.updateOne.filter._id, op.updateOne.update.$set.conciliacionReal]));
    expect(porId['mov-A']).toMatchObject({ estado: 'ambiguo', conciliado: false, lineaIdx: [0] });
    expect(porId['mov-B']).toMatchObject({ estado: 'ambiguo', conciliado: false, lineaIdx: [0] });
  });

  test('ambigüedad: un candidato es reclamado por 2 líneas distintas -> ambiguo para ambas líneas y el movimiento', async () => {
    const cand = fakeMov({ _id: 'mov-C', numeroAutorizacion: '222', deposito: 300 });
    mockCandidatos([cand]);
    const linea0 = fakeLinea({ idx: 0, numeroAutorizacion: '222', deposito: 300 });
    const linea1 = fakeLinea({ idx: 1, numeroAutorizacion: '222', deposito: 300 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea0, linea1], USER);

    expect(resultado.resumen.ambiguo).toBe(2);
    expect(resultado.lineas[0].resultado).toBe('ambiguo');
    expect(resultado.lineas[1].resultado).toBe('ambiguo');

    const ops = BankMovement.bulkWrite.mock.calls[0][0];
    expect(ops).toHaveLength(1); // un solo movimiento tocado
    expect(ops[0].updateOne.update.$set.conciliacionReal).toMatchObject({
      estado: 'ambiguo', conciliado: false, lineaIdx: [0, 1],
    });
  });

  test('"sobra" (extra en Numo): candidato del mes exacto que ninguna línea reclama', async () => {
    const candSobrante = fakeMov({ _id: 'mov-sobra', numeroAutorizacion: 'NO-MATCH', deposito: 9999 });
    mockCandidatos([candSobrante]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: 'OTRO', deposito: 1 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(resultado.resumen.sobra).toBe(1);
    expect(resultado.sobraIds).toEqual(['mov-sobra']);
    const ops = BankMovement.bulkWrite.mock.calls[0][0];
    const opSobra = ops.find((op) => op.updateOne.filter._id === 'mov-sobra');
    expect(opSobra.updateOne.update.$set.conciliacionReal).toMatchObject({ estado: 'sobra', conciliado: false });
  });

  test('candidato de la ventana ±7d fuera del mes exacto: si nadie lo reclama, NO se toca (no es sobra de este banco+mes)', async () => {
    // Fecha 3 días antes del inicio del mes — dentro de la ventana ampliada de
    // candidatos pero fuera del mes exacto. No debe aparecer en bulkWrite ni en sobraIds.
    const candVentana = fakeMov({ _id: 'mov-ventana', fecha: new Date('2026-10-30T12:00:00.000Z'), numeroAutorizacion: 'X', deposito: 1 });
    mockCandidatos([candVentana]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: 'Y', deposito: 2 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(resultado.resumen.sobra).toBe(0);
    expect(resultado.sobraIds).toEqual([]);
    expect(BankMovement.bulkWrite).not.toHaveBeenCalled();
  });

  test('query de candidatos usa banco + isActive + ventana ±7d alrededor del mes exacto', async () => {
    mockCandidatos([]);
    await correrConciliacion('BBVA', 2026, 11, [], USER);

    expect(BankMovement.find).toHaveBeenCalledWith({
      banco: 'BBVA',
      isActive: true,
      fecha: {
        $gte: new Date(Date.UTC(2026, 9, 25, 6, 0, 0)), // 1-nov 06:00 UTC - 7d
        $lt: new Date(Date.UTC(2026, 11, 8, 6, 0, 0)), // 1-dic 06:00 UTC + 7d
      },
    });
  });
});

describe('correrConciliacion — persistencia (re-subida y locking)', () => {
  test('voltea la corrida "aplicada" previa a "reemplazada" ANTES de insertar la nueva', async () => {
    mockCandidatos([]);
    await correrConciliacion('BBVA', 2026, 11, [], USER);

    expect(ConciliacionRealRun.findOneAndUpdate).toHaveBeenCalledWith(
      { banco: 'BBVA', year: 2026, month: 11, estado: 'aplicada' },
      { $set: { estado: 'reemplazada' } },
      { session: null },
    );
    const ordenFlip = ConciliacionRealRun.findOneAndUpdate.mock.invocationCallOrder[0];
    const ordenCreate = ConciliacionRealRun.create.mock.invocationCallOrder[0];
    expect(ordenFlip).toBeLessThan(ordenCreate);
  });

  test('conflicto de corrida concurrente (E11000 del índice único parcial): ConflictError 409', async () => {
    mockCandidatos([]);
    const dupErr = new Error('E11000 duplicate key error collection: conciliacion_real_runs');
    dupErr.code = 11000;
    ConciliacionRealRun.create.mockRejectedValue(dupErr);

    await expect(correrConciliacion('BBVA', 2026, 11, [], USER)).rejects.toThrow(/Ya hay una corrida/);
  });
});

describe('obtenerCorrida / listarCorridas', () => {
  test('obtenerCorrida: runId inexistente -> NotFoundError', async () => {
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(null) });
    await expect(obtenerCorrida('no-existe')).rejects.toThrow('Corrida de conciliación');
  });

  test('obtenerCorrida: devuelve la corrida encontrada', async () => {
    const run = { runId: 'r-1', banco: 'BBVA' };
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(run) });
    await expect(obtenerCorrida('r-1')).resolves.toEqual(run);
  });

  test('listarCorridas: banco/year/month faltante -> BadRequestError', async () => {
    await expect(listarCorridas({ banco: 'BBVA' })).rejects.toThrow('son requeridos');
  });

  test('listarCorridas: consulta ordenada por createdAt desc, sin lineas/sobraIds', async () => {
    const select = jest.fn().mockReturnThis();
    const sort = jest.fn().mockReturnThis();
    const lean = jest.fn().mockResolvedValue([{ runId: 'r-2' }, { runId: 'r-1' }]);
    ConciliacionRealRun.find.mockReturnValue({ sort, select, lean });

    const resultado = await listarCorridas({ banco: 'BBVA', year: 2026, month: 11 });

    expect(ConciliacionRealRun.find).toHaveBeenCalledWith({ banco: 'BBVA', year: 2026, month: 11 });
    expect(sort).toHaveBeenCalledWith({ createdAt: -1 });
    expect(select).toHaveBeenCalledWith('-lineas -sobraIds');
    expect(resultado).toEqual([{ runId: 'r-2' }, { runId: 'r-1' }]);
  });
});

describe('revertirCorrida — LIFO', () => {
  function fakeRun(overrides = {}) {
    return {
      runId: 'r-1', banco: 'BBVA', year: 2026, month: 11, estado: 'aplicada',
      revertidaPor: null, revertidaEn: null,
      save: jest.fn().mockResolvedValue(undefined),
      ...overrides,
    };
  }

  test('runId inexistente: NotFoundError', async () => {
    ConciliacionRealRun.findOne.mockResolvedValue(null);
    await expect(revertirCorrida('no-existe', USER)).rejects.toThrow('Corrida de conciliación');
  });

  test('corrida NO es la más reciente (estado="reemplazada"): ConflictError 409, no toca BankMovement', async () => {
    ConciliacionRealRun.findOne.mockResolvedValue(fakeRun({ estado: 'reemplazada' }));
    await expect(revertirCorrida('r-1', USER)).rejects.toThrow(/Solo se puede revertir/);
    expect(BankMovement.updateMany).not.toHaveBeenCalled();
  });

  test('corrida ya revertida (estado="revertida"): ConflictError 409', async () => {
    ConciliacionRealRun.findOne.mockResolvedValue(fakeRun({ estado: 'revertida' }));
    await expect(revertirCorrida('r-1', USER)).rejects.toThrow(/Solo se puede revertir/);
  });

  test('corrida "aplicada" (la más reciente): revierte BankMovement por runId y marca la corrida "revertida"', async () => {
    const run = fakeRun({ estado: 'aplicada' });
    ConciliacionRealRun.findOne.mockResolvedValue(run);
    BankMovement.updateMany.mockResolvedValue({ modifiedCount: 3 });

    const resultado = await revertirCorrida('r-1', USER);

    expect(BankMovement.updateMany).toHaveBeenCalledTimes(1);
    const [filtro, pipeline] = BankMovement.updateMany.mock.calls[0];
    expect(filtro).toEqual({ banco: 'BBVA', 'conciliacionReal.runId': 'r-1' });
    expect(JSON.stringify(pipeline)).toContain('conciliacion-real');
    expect(JSON.stringify(pipeline)).toContain('r-1');

    expect(run.estado).toBe('revertida');
    expect(run.revertidaPor).toEqual({ userId: 'user-1', nombre: 'Ana' });
    expect(run.revertidaEn).toBeInstanceOf(Date);
    expect(run.save).toHaveBeenCalledTimes(1);
    expect(resultado.estado).toBe('revertida');
  });
});
