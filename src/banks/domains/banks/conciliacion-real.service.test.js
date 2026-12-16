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

const ExcelJS = require('exceljs');
const BankMovement = require('./BankMovement.model');
const ConciliacionRealRun = require('./ConciliacionRealRun.model');
const { conTransaccion } = require('../../shared/utils/mongo-tx');
const {
  correrConciliacion, obtenerCorrida, listarCorridas, revertirCorrida, exportarNoConciliados,
  _clasificarCandidato,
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

  test('no-retiro, identificado, diferencia EXACTA 0, CxC facturada (folioFiscal): conciliado', () => {
    const mov = fakeMov({
      deposito: 1000, status: 'identificado', saldoErp: 1000, erpLinks: [{ erpId: 'E1', folioFiscal: 'UUID-1' }],
    });
    expect(_clasificarCandidato(mov)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: 0 });
  });

  test('no-retiro, identificado, diferencia EXACTA 0, CxC SIN folioFiscal: registrado (no facturado) — Fase A cruce con pólizas', () => {
    const mov = fakeMov({
      deposito: 1000, status: 'identificado', saldoErp: 1000, erpLinks: [{ erpId: 'E1' }],
    });
    expect(_clasificarCandidato(mov)).toEqual({ resultado: 'registrado', conciliado: false, diferencia: 0 });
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

// corridaCreada guarda en memoria la corrida insertada por create() para que el
// mock de findOneAndUpdate (paso "promover a aplicada" de persistir()) pueda
// devolver el documento completo (resumen/lineas/sobraIds), igual que lo haría
// Mongo real con `{new:true}`.
let corridaCreada = null;

beforeEach(() => {
  jest.clearAllMocks();
  corridaCreada = null;
  conTransaccion.mockImplementation((fn) => fn(null)); // standalone por default (sin replica set)
  BankMovement.bulkWrite.mockResolvedValue({ modifiedCount: 0 });
  // Sin corrida 'aplicada' vigente por default (caso "primera corrida del mes").
  ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(null) });
  ConciliacionRealRun.updateOne.mockResolvedValue({ acknowledged: true });
  ConciliacionRealRun.create.mockImplementation(async (docs) => {
    corridaCreada = { ...docs[0] };
    return [{ ...corridaCreada, toObject() { return { ...this }; } }];
  });
  // Por default: el flip de la corrida anterior no encuentra nada que voltear
  // (no hay corridaVigenteId), y el paso de "promover" (filter.estado==='procesando')
  // siempre tiene éxito devolviendo la corrida creada con estado 'aplicada'.
  ConciliacionRealRun.findOneAndUpdate.mockImplementation(async (filter) => {
    if (filter.estado === 'procesando') {
      corridaCreada = { ...corridaCreada, estado: 'aplicada' };
      return { ...corridaCreada, toObject() { return { ...this }; } };
    }
    return null;
  });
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
  test('match exacto (Capa 1b, auth) + identificado + diferencia 0 + CxC facturada: conciliado, persiste bulkWrite y _changelog', async () => {
    const cand = fakeMov({
      _id: 'mov-1', numeroAutorizacion: '123456', deposito: 1000, status: 'identificado', saldoErp: 1000, erpLinks: [{ erpId: 'E1', folioFiscal: 'UUID-1' }],
    });
    mockCandidatos([cand]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: '123456', deposito: 1000 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(resultado.resumen).toEqual({
      conciliado: 1, registrado: 0, diferencia: 0, ambiguo: 0, falta: 0, sobra: 0, fueraDeMes: 0, porCapa: { '1b': 1 },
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

  test('query de candidatos usa banco + isActive + ventana ±7d alrededor del mes exacto + oculto:{$ne:true}', async () => {
    mockCandidatos([]);
    await correrConciliacion('BBVA', 2026, 11, [], USER);

    expect(BankMovement.find).toHaveBeenCalledWith({
      banco: 'BBVA',
      isActive: true,
      fecha: {
        $gte: new Date(Date.UTC(2026, 9, 25, 6, 0, 0)), // 1-nov 06:00 UTC - 7d
        $lt: new Date(Date.UTC(2026, 11, 8, 6, 0, 0)), // 1-dic 06:00 UTC + 7d
      },
      oculto: { $ne: true },
    });
  });

  // CRITICAL de riesgo (revisión 4R, preexistente desde Fase 4 en producción):
  // conciliacion-real.service.js nunca filtraba oculto/ocultoRoles, a diferencia
  // de TODO el resto del módulo Bancos (bank.service.js).
  test('CRITICAL: con rolActual, la query de candidatos agrega ocultoRoles:{$ne:rolActual}', async () => {
    mockCandidatos([]);
    await correrConciliacion('BBVA', 2026, 11, [], USER, null, 'colaborador');

    expect(BankMovement.find).toHaveBeenCalledWith(expect.objectContaining({
      oculto: { $ne: true },
      ocultoRoles: { $ne: 'colaborador' },
    }));
  });

  test('CRITICAL: sin rolActual (bypass banks:admin/ocultar-roles:bypass), la query NO agrega ocultoRoles', async () => {
    mockCandidatos([]);
    await correrConciliacion('BBVA', 2026, 11, [], USER, null, null);

    const [filtro] = BankMovement.find.mock.calls[0];
    expect(filtro).not.toHaveProperty('ocultoRoles');
  });

  test('CRITICAL: un candidato oculto para rolActual nunca es evaluado como match (no aparece en bulkWrite ni en resultado)', async () => {
    // El movimiento oculto NUNCA llega a mockCandidatos porque, en Mongo real, la
    // query ya lo excluye — este test confirma que, dado un candidato real que
    // matchearía, si la query devuelve [] (simulando el filtro ya aplicado en
    // Mongo), la línea correspondiente queda 'falta' en vez de 'conciliado'.
    mockCandidatos([]); // simula: el único candidato real está oculto para este rol y Mongo ya lo excluyó
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: '123456', deposito: 1000 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER, null, 'colaborador');

    expect(resultado.lineas[0].resultado).toBe('falta');
    expect(BankMovement.bulkWrite).not.toHaveBeenCalled();
  });
});

describe('correrConciliacion — persistencia (re-subida y locking)', () => {
  test('inserta la corrida nueva en "procesando", aplica bulkWrite y SOLO al final la promueve a "aplicada"', async () => {
    const cand = fakeMov({
      _id: 'mov-1', numeroAutorizacion: '123456', deposito: 1000, status: 'identificado', saldoErp: 1000, erpLinks: [{ erpId: 'E1' }],
    });
    mockCandidatos([cand]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: '123456', deposito: 1000 });

    const resultado = await correrConciliacion('BBVA', 2026, 11, [linea], USER);

    expect(ConciliacionRealRun.create).toHaveBeenCalledWith(
      [expect.objectContaining({ estado: 'procesando' })],
      { session: null },
    );
    const ordenCreate = ConciliacionRealRun.create.mock.invocationCallOrder[0];
    const ordenBulkWrite = BankMovement.bulkWrite.mock.invocationCallOrder[0];
    const ordenPromover = ConciliacionRealRun.findOneAndUpdate.mock.calls
      .map((args, i) => (args[0].estado === 'procesando' ? ConciliacionRealRun.findOneAndUpdate.mock.invocationCallOrder[i] : -1))
      .find((v) => v >= 0);
    expect(ordenCreate).toBeLessThan(ordenBulkWrite);
    expect(ordenBulkWrite).toBeLessThan(ordenPromover);
    expect(resultado.estado).toBe('aplicada');
  });

  test('con corrida previa "aplicada": la voltea a "reemplazada" condicionada a su runId (optimistic lock) ANTES de promover la nueva', async () => {
    mockCandidatos([]);
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue({ runId: 'run-anterior' }) });
    ConciliacionRealRun.findOneAndUpdate.mockImplementation(async (filter) => {
      if (filter.estado === 'procesando') {
        corridaCreada = { ...corridaCreada, estado: 'aplicada' };
        return { ...corridaCreada, toObject() { return { ...this }; } };
      }
      if (filter.runId === 'run-anterior') return { runId: 'run-anterior', estado: 'reemplazada' };
      return null;
    });

    await correrConciliacion('BBVA', 2026, 11, [], USER);

    const flipCallIdx = ConciliacionRealRun.findOneAndUpdate.mock.calls.findIndex(([f]) => f.runId === 'run-anterior');
    const promoteCallIdx = ConciliacionRealRun.findOneAndUpdate.mock.calls.findIndex(([f]) => f.estado === 'procesando');
    expect(flipCallIdx).toBeGreaterThanOrEqual(0);
    expect(ConciliacionRealRun.findOneAndUpdate.mock.calls[flipCallIdx]).toEqual([
      { banco: 'BBVA', year: 2026, month: 11, estado: 'aplicada', runId: 'run-anterior' },
      { $set: { estado: 'reemplazada' } },
      { session: null },
    ]);
    const ordenFlip = ConciliacionRealRun.findOneAndUpdate.mock.invocationCallOrder[flipCallIdx];
    const ordenPromover = ConciliacionRealRun.findOneAndUpdate.mock.invocationCallOrder[promoteCallIdx];
    expect(ordenFlip).toBeLessThan(ordenPromover);
  });

  test('CRITICAL corregido — carrera real: la corrida previa esperada ya no está "aplicada" cuando se intenta voltear -> ConflictError 409, nunca promueve', async () => {
    mockCandidatos([]);
    // Capturamos 'run-viejo' como vigente al empezar, pero para cuando intentamos
    // voltearla (optimistic lock) otra corrida concurrente ya la reemplazó — el
    // findOneAndUpdate condicionado por runId no encuentra nada.
    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue({ runId: 'run-viejo' }) });
    ConciliacionRealRun.findOneAndUpdate.mockImplementation(async (filter) => {
      if (filter.runId === 'run-viejo') return null;
      return null;
    });

    await expect(correrConciliacion('BBVA', 2026, 11, [], USER)).rejects.toThrow(/reemplazó la conciliación vigente/);

    const promoteLlamado = ConciliacionRealRun.findOneAndUpdate.mock.calls.some(([f]) => f.estado === 'procesando');
    expect(promoteLlamado).toBe(false);
    expect(ConciliacionRealRun.updateOne).toHaveBeenCalledWith(
      { runId: expect.any(String), estado: 'procesando' },
      { $set: { estado: 'fallida' } },
      { session: null },
    );
  });

  test('ronda 2 del fix CRITICAL #2 — el claim corre ANTES del bulkWrite: si se pierde la carrera, bulkWrite NUNCA se ejecuta (antes sí, aunque la corrida terminara "fallida")', async () => {
    // A diferencia del test anterior, acá SÍ hay una línea que matchea un
    // candidato real (movUpdates no vacío) — si el claim siguiera corriendo
    // DESPUÉS del bulkWrite (bug de la ronda 1), este bulkWrite se habría
    // ejecutado igual antes de descubrir que se perdió la carrera.
    const cand = fakeMov({
      _id: 'mov-race', numeroAutorizacion: 'R1', deposito: 50, status: 'identificado', saldoErp: 50, erpLinks: [{ erpId: 'E1' }],
    });
    mockCandidatos([cand]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: 'R1', deposito: 50 });

    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue({ runId: 'run-viejo' }) });
    ConciliacionRealRun.findOneAndUpdate.mockImplementation(async (filter) => {
      if (filter.runId === 'run-viejo') return null; // otra corrida ya se adelantó
      return null;
    });

    await expect(correrConciliacion('BBVA', 2026, 11, [linea], USER)).rejects.toThrow(/reemplazó la conciliación vigente/);

    expect(BankMovement.bulkWrite).not.toHaveBeenCalled();
  });

  test('concurrencia real — dos corridas simultáneas del mismo banco+mes: la perdedora nunca invoca bulkWrite (TOCTOU cerrado, ronda 2)', async () => {
    // Ambas corridas (A y B) leen la MISMA corrida 'aplicada' vigente casi a la
    // vez — exactamente el escenario del hallazgo del validador. El mock de
    // findOneAndUpdate modela la atomicidad POR DOCUMENTO que Mongo garantiza
    // incluso en standalone: solo el primer findOneAndUpdate condicionado por
    // runId==='run-anterior' tiene éxito; el segundo ya no encuentra nada que
    // voltear (null), igual que pasaría con un filtro {estado:'aplicada',
    // runId:'run-anterior'} contra el documento ya volteado por el otro.
    const cand = fakeMov({
      _id: 'mov-race', numeroAutorizacion: 'R1', deposito: 50, status: 'identificado', saldoErp: 50, erpLinks: [{ erpId: 'E1' }],
    });
    mockCandidatos([cand]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: 'R1', deposito: 50 });

    ConciliacionRealRun.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue({ runId: 'run-anterior' }) });

    let vigenteConsumida = false;
    ConciliacionRealRun.findOneAndUpdate.mockImplementation(async (filter) => {
      if (filter.estado === 'procesando') {
        return { runId: filter.runId, estado: 'aplicada', toObject() { return { ...this }; } };
      }
      if (filter.runId === 'run-anterior') {
        if (vigenteConsumida) return null; // la otra corrida ya la volteó primero
        vigenteConsumida = true;
        return { runId: 'run-anterior', estado: 'reemplazada' };
      }
      return null;
    });

    const resultados = await Promise.allSettled([
      correrConciliacion('BBVA', 2026, 11, [linea], USER),
      correrConciliacion('BBVA', 2026, 11, [linea], USER),
    ]);

    const ganadoras = resultados.filter((r) => r.status === 'fulfilled');
    const perdedoras = resultados.filter((r) => r.status === 'rejected');
    expect(ganadoras).toHaveLength(1);
    expect(perdedoras).toHaveLength(1);
    expect(perdedoras[0].reason.message).toMatch(/reemplazó la conciliación vigente/);

    // La prueba real de que el TOCTOU está cerrado: solo UN bulkWrite se
    // ejecutó en total — el de la corrida perdedora nunca corrió porque el
    // claim (paso 2) la rechazó antes de llegar al paso 3.
    expect(BankMovement.bulkWrite).toHaveBeenCalledTimes(1);
  });

  test('concurrencia real — dos corridas simultáneas de "primera vez" (sin ninguna corrida aplicada previa, banco+mes nuevo): la perdedora nunca invoca bulkWrite (CRITICAL residual de la ronda 3, cerrado)', async () => {
    // Caso distinto del test anterior: acá NINGUNA de las dos corridas tiene una
    // corrida 'aplicada' previa que voltear (ConciliacionRealRun.findOne sigue
    // devolviendo null para ambas, como ya hace el beforeEach por default — ver
    // "Sin corrida 'aplicada' vigente por default" arriba). Antes de la ronda 3,
    // el claim/flip completo vivía dentro de `if (corridaVigenteId)`, así que con
    // corridaVigenteId===null ese bloque se saltaba entero y AMBAS corridas
    // llegaban sin ningún gate hasta su propio bulkWrite. El mutex universal
    // nuevo (índice único parcial sobre estado:'procesando', ganado en el insert
    // que es ahora el primer paso de persistir()) debe rechazar a la perdedora
    // con E11000 en el insert mismo, antes de que lea corridaVigente o toque
    // BankMovement.
    const cand = fakeMov({
      _id: 'mov-race2', numeroAutorizacion: 'R2', deposito: 75, status: 'identificado', saldoErp: 75, erpLinks: [{ erpId: 'E1' }],
    });
    mockCandidatos([cand]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: 'R2', deposito: 75 });

    // Modela la atomicidad POR DOCUMENTO que el índice único parcial nuevo
    // garantiza en Mongo real: el primer create() que llega "gana" el slot de
    // 'procesando' para este banco+mes; el segundo choca con E11000 (mismo
    // contrato de error que el índice de 'aplicada', ver _traducirErrorDuplicado).
    let slotProcesandoOcupado = false;
    ConciliacionRealRun.create.mockImplementation(async (docs) => {
      if (slotProcesandoOcupado) {
        const dupErr = new Error('E11000 duplicate key error collection: conciliacion_real_runs index: banco_1_year_1_month_1_procesando');
        dupErr.code = 11000;
        throw dupErr;
      }
      slotProcesandoOcupado = true;
      corridaCreada = { ...docs[0] };
      return [{ ...corridaCreada, toObject() { return { ...this }; } }];
    });

    const resultados = await Promise.allSettled([
      correrConciliacion('BBVA', 2026, 11, [linea], USER),
      correrConciliacion('BBVA', 2026, 11, [linea], USER),
    ]);

    const ganadoras = resultados.filter((r) => r.status === 'fulfilled');
    const perdedoras = resultados.filter((r) => r.status === 'rejected');
    expect(ganadoras).toHaveLength(1);
    expect(perdedoras).toHaveLength(1);
    expect(perdedoras[0].reason.message).toMatch(/Ya hay una corrida/);

    // La prueba real de que el hueco de "primera vez" está cerrado: solo UN
    // bulkWrite se ejecutó en total — la corrida perdedora nunca llegó a leer
    // corridaVigente ni a tocar BankMovement, porque el mutex de 'procesando'
    // la rechazó en el insert (paso 1), antes que cualquier otra cosa.
    expect(BankMovement.bulkWrite).toHaveBeenCalledTimes(1);
  });

  test('conflicto de corrida concurrente nueva (E11000 del índice único parcial al promover): ConflictError 409', async () => {
    mockCandidatos([]);
    const dupErr = new Error('E11000 duplicate key error collection: conciliacion_real_runs');
    dupErr.code = 11000;
    ConciliacionRealRun.findOneAndUpdate.mockImplementation(async (filter) => {
      if (filter.estado === 'procesando') throw dupErr;
      return null;
    });

    await expect(correrConciliacion('BBVA', 2026, 11, [], USER)).rejects.toThrow(/Ya hay una corrida/);
  });

  test('CRITICAL corregido — si bulkWrite falla a medio camino, la corrida queda "fallida" y NUNCA se promueve a "aplicada" (sin huérfana bloqueada)', async () => {
    const cand = fakeMov({
      _id: 'mov-x', numeroAutorizacion: 'A1', deposito: 10, status: 'identificado', saldoErp: 10, erpLinks: [{ erpId: 'E1' }],
    });
    mockCandidatos([cand]);
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: 'A1', deposito: 10 });
    const bwErr = new Error('bulkWrite boom');
    BankMovement.bulkWrite.mockRejectedValue(bwErr);

    await expect(correrConciliacion('BBVA', 2026, 11, [linea], USER)).rejects.toThrow('bulkWrite boom');

    expect(ConciliacionRealRun.updateOne).toHaveBeenCalledWith(
      { runId: expect.any(String), estado: 'procesando' },
      { $set: { estado: 'fallida' } },
      { session: null },
    );
    const promoteLlamado = ConciliacionRealRun.findOneAndUpdate.mock.calls.some(([f]) => f.estado === 'procesando');
    expect(promoteLlamado).toBe(false);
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

describe('exportarNoConciliados', () => {
  // WARNING de resiliencia/legibilidad (revisión 4R): la función ahora recibe el
  // `run` YA OBTENIDO por el caller (bank.routes.js ya hizo su propio
  // obtenerCorrida(runId) antes de invocarla) — ya no hace su propio
  // ConciliacionRealRun.findOne ni lanza NotFoundError (eso lo cubre
  // obtenerCorrida, ver describe de arriba); por eso el viejo test
  // "runId inexistente -> NotFoundError" se elimina (quedaba duplicado contra
  // la cobertura de obtenerCorrida y ya no aplica a la firma nueva).
  function lineaFalta(overrides = {}) {
    return {
      idx: 0, resultado: 'falta',
      fecha: new Date('2026-11-05T00:00:00.000Z'), concepto: 'SPEI ENTRANTE',
      deposito: 1500, retiro: null, saldo: 9000,
      numeroAutorizacion: 'AUT-1', referenciaNumerica: 'REF-1',
      movementIds: [], capa: null, diferencia: null,
      ...overrides,
    };
  }

  function lineaAmbiguo(overrides = {}) {
    return {
      idx: 1, resultado: 'ambiguo',
      fecha: new Date('2026-11-06T00:00:00.000Z'), concepto: 'TRANSFERENCIA',
      deposito: null, retiro: 2000, saldo: 7000,
      numeroAutorizacion: 'AUT-2', referenciaNumerica: 'REF-2',
      movementIds: ['mov-a', 'mov-b'], capa: null, diferencia: null,
      ...overrides,
    };
  }

  test('3 hojas (Solo banco / Ambiguos / Solo Numo) con las líneas/ids correctos', async () => {
    const run = {
      runId: 'r-1', banco: 'BBVA', year: 2026, month: 11,
      lineas: [
        lineaFalta(),
        lineaAmbiguo(),
        { idx: 2, resultado: 'conciliado', fecha: new Date(), concepto: 'OK', deposito: 100, retiro: null, saldo: 1, numeroAutorizacion: null, referenciaNumerica: null, movementIds: ['mov-ok'], capa: 'A', diferencia: 0 },
      ],
      sobraIds: ['mov-sobra-1'],
    };

    BankMovement.find.mockImplementation((filter) => {
      const ids = filter._id.$in;
      let resultado = [];
      if (ids.includes('mov-a') || ids.includes('mov-b')) {
        resultado = [
          { _id: 'mov-a', folio: 'F-A' },
          { _id: 'mov-b', folio: 'F-B' },
        ];
      } else if (ids.includes('mov-sobra-1')) {
        resultado = [{
          _id: 'mov-sobra-1', folio: 'F-SOBRA', fecha: new Date('2026-11-07T00:00:00.000Z'),
          concepto: 'EXTRA EN NUMO', deposito: 300, retiro: null, saldo: 500,
          numeroAutorizacion: 'AUT-3', status: 'identificado',
        }];
      }
      return { lean: jest.fn().mockResolvedValue(resultado) };
    });

    const buffer = await exportarNoConciliados(run);

    const wb = new ExcelJS.Workbook();
    await wb.xlsx.load(buffer);

    expect(wb.worksheets.map(ws => ws.name)).toEqual(['Solo banco', 'Ambiguos', 'Solo Numo']);

    const soloBanco = wb.getWorksheet('Solo banco');
    expect(soloBanco.getRow(1).getCell(1).value).toBe('Fecha');
    expect(soloBanco.rowCount).toBe(2); // header + 1 línea 'falta'
    expect(soloBanco.getRow(2).getCell(2).value).toBe('SPEI ENTRANTE');
    expect(soloBanco.getRow(2).getCell(3).value).toBe(1500);

    const ambiguos = wb.getWorksheet('Ambiguos');
    expect(ambiguos.rowCount).toBe(2); // header + 1 línea 'ambiguo'
    const headerAmbiguos = ambiguos.getRow(1).values.filter(Boolean);
    expect(headerAmbiguos).toContain('Candidatos');
    const candidatosCellIdx = ambiguos.getRow(1).values.findIndex(v => v === 'Candidatos');
    expect(ambiguos.getRow(2).getCell(candidatosCellIdx).value).toBe('F-A, F-B');

    const soloNumo = wb.getWorksheet('Solo Numo');
    expect(soloNumo.rowCount).toBe(2); // header + 1 sobraId
    expect(soloNumo.getRow(2).getCell(1).value).toBe('F-SOBRA');
    expect(soloNumo.getRow(2).getCell(3).value).toBe('EXTRA EN NUMO');
    expect(soloNumo.getRow(2).getCell(8).value).toBe('Identificado');

    // BankMovement.find se llamó UNA vez por lado (ambiguos batched, sobra aparte),
    // no una vez por línea ambigua.
    expect(BankMovement.find).toHaveBeenCalledTimes(2);

    // CRITICAL de riesgo (revisión 4R): sin rolActual, ninguna query agrega ocultoRoles,
    // pero SIEMPRE agrega oculto:{$ne:true} (mismo patrón que el resto del módulo).
    for (const [filtro] of BankMovement.find.mock.calls) {
      expect(filtro.oculto).toEqual({ $ne: true });
      expect(filtro).not.toHaveProperty('ocultoRoles');
    }
  });

  test('sin líneas falta/ambiguo y sin sobraIds: las 3 hojas quedan solo con encabezado, sin llamar BankMovement.find', async () => {
    const run = { runId: 'r-2', banco: 'Banamex', year: 2026, month: 11, lineas: [], sobraIds: [] };

    const buffer = await exportarNoConciliados(run);
    const wb = new ExcelJS.Workbook();
    await wb.xlsx.load(buffer);

    expect(wb.getWorksheet('Solo banco').rowCount).toBe(1);
    expect(wb.getWorksheet('Ambiguos').rowCount).toBe(1);
    expect(wb.getWorksheet('Solo Numo').rowCount).toBe(1);
    expect(BankMovement.find).not.toHaveBeenCalled();
  });

  // CRITICAL de riesgo (revisión 4R, preexistente desde Fase 4 en producción):
  // mismo filtro oculto/ocultoRoles aplicado a las queries de "Ambiguos"/"Solo Numo".
  test('CRITICAL: con rolActual, las queries de ambiguos y sobra agregan ocultoRoles:{$ne:rolActual}', async () => {
    const run = {
      runId: 'r-3', banco: 'BBVA', year: 2026, month: 11,
      lineas: [lineaAmbiguo()],
      sobraIds: ['mov-sobra-1'],
    };
    BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([]) });

    await exportarNoConciliados(run, 'colaborador');

    expect(BankMovement.find).toHaveBeenCalledTimes(2);
    for (const [filtro] of BankMovement.find.mock.calls) {
      expect(filtro.oculto).toEqual({ $ne: true });
      expect(filtro.ocultoRoles).toEqual({ $ne: 'colaborador' });
    }
  });

  test('CRITICAL: un movimiento oculto para rolActual no aparece como candidato ambiguo (Mongo ya lo excluyó) -> cae a ObjectId crudo, no a su folio', async () => {
    const run = {
      runId: 'r-4', banco: 'BBVA', year: 2026, month: 11,
      lineas: [lineaAmbiguo({ movementIds: ['mov-oculto', 'mov-visible'] })],
      sobraIds: [],
    };
    // Simula que Mongo, con ocultoRoles:{$ne:'colaborador'}, ya excluyó mov-oculto.
    BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([{ _id: 'mov-visible', folio: 'F-VISIBLE' }]) });

    const buffer = await exportarNoConciliados(run, 'colaborador');
    const wb = new ExcelJS.Workbook();
    await wb.xlsx.load(buffer);

    const ambiguos = wb.getWorksheet('Ambiguos');
    const candidatosCellIdx = ambiguos.getRow(1).values.findIndex(v => v === 'Candidatos');
    expect(ambiguos.getRow(2).getCell(candidatosCellIdx).value).toBe('mov-oculto, F-VISIBLE');
  });

  test('CRITICAL: con rolActual=null (bypass banks:admin/ocultar-roles:bypass), las queries NO agregan ocultoRoles', async () => {
    const run = {
      runId: 'r-5', banco: 'BBVA', year: 2026, month: 11,
      lineas: [lineaAmbiguo()],
      sobraIds: ['mov-sobra-1'],
    };
    BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([]) });

    await exportarNoConciliados(run, null);

    for (const [filtro] of BankMovement.find.mock.calls) {
      expect(filtro).not.toHaveProperty('ocultoRoles');
    }
  });

  // CRITICAL de resiliencia (revisión 4R): tope explícito antes de armar el
  // workbook, mismo criterio MAX_LINEAS=20000 ya acordado para correrConciliacion.
  describe('tope de tamaño (MAX_LINEAS=20000)', () => {
    function runConNLineasYSobra(nLineas, nSobra) {
      return {
        runId: 'r-limite', banco: 'BBVA', year: 2026, month: 11,
        lineas: Array.from({ length: nLineas }, (_, i) => lineaFalta({ idx: i })),
        sobraIds: Array.from({ length: nSobra }, (_, i) => `mov-sobra-${i}`),
      };
    }

    test('justo en el límite (20,000 = lineas+sobraIds): exporta normalmente', async () => {
      const run = runConNLineasYSobra(19999, 1);
      BankMovement.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([]) });
      // Armar un workbook real de ~20k filas es más lento que el timeout default de
      // Jest (5s), sobre todo bajo la carga de correr la suite completa — no es un
      // signo de regresión, solo de I/O/CPU real de ExcelJS a este volumen.
      await expect(exportarNoConciliados(run)).resolves.toBeInstanceOf(Buffer);
    }, 20000);

    test('justo arriba del límite (20,001 = lineas+sobraIds): UnprocessableError, nunca arma el workbook', async () => {
      const run = runConNLineasYSobra(20000, 1);
      await expect(exportarNoConciliados(run)).rejects.toThrow(/excede el límite/);
      expect(BankMovement.find).not.toHaveBeenCalled();
    });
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
    BankMovement.updateMany.mockResolvedValue({ matchedCount: 3, modifiedCount: 3 });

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

  test('corrida sin ningún BankMovement asociado (solo líneas "falta"/"fuera_mes"): matchedCount=0 es válido, sí revierte', async () => {
    const run = fakeRun({ estado: 'aplicada' });
    ConciliacionRealRun.findOne.mockResolvedValue(run);
    BankMovement.updateMany.mockResolvedValue({ matchedCount: 0, modifiedCount: 0 });

    const resultado = await revertirCorrida('r-1', USER);

    expect(run.estado).toBe('revertida');
    expect(resultado.estado).toBe('revertida');
  });

  test('CRITICAL corregido — updateMany encuentra movimientos pero no revierte ninguno (changelog inconsistente): lanza error y NO marca la corrida como revertida', async () => {
    const run = fakeRun({ estado: 'aplicada' });
    ConciliacionRealRun.findOne.mockResolvedValue(run);
    BankMovement.updateMany.mockResolvedValue({ matchedCount: 2, modifiedCount: 0 });

    await expect(revertirCorrida('r-1', USER)).rejects.toThrow(/changelog inconsistente/);

    expect(run.estado).toBe('aplicada');
    expect(run.save).not.toHaveBeenCalled();
  });
});
