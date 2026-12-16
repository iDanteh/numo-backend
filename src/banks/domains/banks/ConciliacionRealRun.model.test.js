'use strict';

// ConciliacionRealRun.model.test.js — conciliacion-bancaria-estado-cuenta-real (PR2, Fase 2):
// prueba de forma (shape) del schema nuevo, sin conexión real a Mongo — mismo criterio que
// BankMovement.model.test.js/NetpayReporte.model.test.js. Tarea estructural, triangulación
// saltada a propósito para los campos de una sola salida posible (el tipo declarado).
const { MATCH_LAYER } = require('./bank-match.predicates');
const ConciliacionRealRun = require('./ConciliacionRealRun.model');

function baseDocData(overrides = {}) {
  return {
    runId: 'r-1',
    banco: 'BBVA',
    year: 2026,
    month: 12,
    ...overrides,
  };
}

describe('ConciliacionRealRun schema', () => {
  test('runId: String, required, unique', () => {
    const path = ConciliacionRealRun.schema.path('runId');
    expect(path.instance).toBe('String');
    expect(path.isRequired).toBe(true);
    const indexes = ConciliacionRealRun.schema.indexes();
    const runIdIdx = indexes.find(([fields]) => 'runId' in fields);
    expect(runIdIdx[1].unique).toBe(true);
  });

  test('banco/year/month: required, sin enum propio en banco', () => {
    const bancoPath = ConciliacionRealRun.schema.path('banco');
    expect(bancoPath.isRequired).toBe(true);
    expect(bancoPath.enumValues).toEqual([]);
    expect(ConciliacionRealRun.schema.path('year').isRequired).toBe(true);
    expect(ConciliacionRealRun.schema.path('month').isRequired).toBe(true);
  });

  test('archivo {nombre, sha256}: default null', () => {
    const doc = new ConciliacionRealRun(baseDocData());
    expect(doc.archivo.nombre).toBeNull();
    expect(doc.archivo.sha256).toBeNull();
  });

  test('usuario {userId, nombre}: default null', () => {
    const doc = new ConciliacionRealRun(baseDocData());
    expect(doc.usuario.userId).toBeNull();
    expect(doc.usuario.nombre).toBeNull();
  });

  test('estado: enum procesando/aplicada/reemplazada/revertida/fallida, default procesando', () => {
    const path = ConciliacionRealRun.schema.path('estado');
    expect(path.enumValues.sort()).toEqual(['aplicada', 'fallida', 'procesando', 'reemplazada', 'revertida']);
    expect(path.defaultValue).toBe('procesando');
  });

  test('resumen: 7 contadores en 0 por default', () => {
    const doc = new ConciliacionRealRun(baseDocData());
    expect(doc.resumen.conciliado).toBe(0);
    expect(doc.resumen.registrado).toBe(0);
    expect(doc.resumen.diferencia).toBe(0);
    expect(doc.resumen.ambiguo).toBe(0);
    expect(doc.resumen.falta).toBe(0);
    expect(doc.resumen.sobra).toBe(0);
    expect(doc.resumen.fueraDeMes).toBe(0);
  });

  // WARNING de resiliencia (revisión 4R): desglose por capa de match, poblado por
  // conciliacion-matching.pure.js#calcularMatching junto al resto de `resumen`.
  test('resumen.porCapa: objeto vacío por default, acepta {[capa]: count} arbitrario', () => {
    const doc = new ConciliacionRealRun(baseDocData());
    expect(doc.resumen.porCapa).toEqual({});

    const docConDatos = new ConciliacionRealRun(baseDocData({
      resumen: { conciliado: 2, porCapa: { '1a': 1, '1f': 1 } },
    }));
    expect(docConDatos.resumen.porCapa).toEqual({ '1a': 1, '1f': 1 });
  });

  test('lineas[]: default [], resultado requerido con el enum de 6 resultados', () => {
    const doc = new ConciliacionRealRun(baseDocData());
    expect(doc.lineas).toEqual([]);

    const resultadoPath = ConciliacionRealRun.schema.path('lineas').schema.path('resultado');
    expect(resultadoPath.enumValues.sort()).toEqual(['ambiguo', 'conciliado', 'diferencia', 'falta', 'fuera_mes', 'registrado']);
    expect(resultadoPath.isRequired).toBe(true);

    const idxPath = ConciliacionRealRun.schema.path('lineas').schema.path('idx');
    expect(idxPath.isRequired).toBe(true);
  });

  test('lineas[].capa: reusa MATCH_LAYER + null, default null', () => {
    const capaPath = ConciliacionRealRun.schema.path('lineas').schema.path('capa');
    expect(capaPath.enumValues.filter(Boolean).sort()).toEqual(Object.values(MATCH_LAYER).sort());
    expect(capaPath.enumValues).toContain(null);
    expect(capaPath.defaultValue).toBeNull();
  });

  test('lineas[].movementIds: array de ObjectId ref BankMovement, default []', () => {
    const path = ConciliacionRealRun.schema.path('lineas').schema.path('movementIds');
    expect(path.instance).toBe('Array');
    expect(path.caster.instance).toBe('ObjectId');
    expect(path.caster.options.ref).toBe('BankMovement');
  });

  test('sobraIds: array de ObjectId ref BankMovement, default []', () => {
    const doc = new ConciliacionRealRun(baseDocData());
    expect(doc.sobraIds).toEqual([]);

    const path = ConciliacionRealRun.schema.path('sobraIds');
    expect(path.caster.instance).toBe('ObjectId');
    expect(path.caster.options.ref).toBe('BankMovement');
  });

  test('revertidaPor/revertidaEn: default null', () => {
    const doc = new ConciliacionRealRun(baseDocData());
    expect(doc.revertidaPor.userId).toBeNull();
    expect(doc.revertidaPor.nombre).toBeNull();
    expect(doc.revertidaEn).toBeNull();
  });

  test('índice {banco:1, year:1, month:1, createdAt:-1} existe', () => {
    const indexes = ConciliacionRealRun.schema.indexes();
    const found = indexes.find(([fields]) =>
      fields.banco === 1 && fields.year === 1 && fields.month === 1 && fields.createdAt === -1);
    expect(found).toBeDefined();
  });

  test('índice único parcial {banco:1,year:1,month:1} con estado="aplicada" — invariante "una corrida aplicada vigente por banco+mes"', () => {
    const indexes = ConciliacionRealRun.schema.indexes();
    const found = indexes.find(([fields, opts]) =>
      fields.banco === 1 && fields.year === 1 && fields.month === 1 &&
      !('createdAt' in fields) && opts && opts.unique === true);
    expect(found).toBeDefined();
    expect(found[1].partialFilterExpression).toEqual({ estado: 'aplicada' });
  });

  test('índice único parcial {banco:1,year:1,month:1} con estado="procesando" — mutex universal (cierra el hueco de "primera vez", ronda 3)', () => {
    const indexes = ConciliacionRealRun.schema.indexes();
    const encontrados = indexes.filter(([fields, opts]) =>
      fields.banco === 1 && fields.year === 1 && fields.month === 1 &&
      !('createdAt' in fields) && opts && opts.unique === true);
    // Dos índices únicos parciales distintos sobre el mismo {banco,year,month}: uno
    // para 'aplicada' (invariante de corrida vigente) y uno nuevo para 'procesando'
    // (mutex universal) — no deben colapsar en el mismo objeto de índice.
    expect(encontrados).toHaveLength(2);
    const found = encontrados.find(([, opts]) => opts.partialFilterExpression?.estado === 'procesando');
    expect(found).toBeDefined();
    expect(found[1].partialFilterExpression).toEqual({ estado: 'procesando' });
  });

  test('collection name: conciliacion_real_runs', () => {
    expect(ConciliacionRealRun.collection.name).toBe('conciliacion_real_runs');
  });
});
