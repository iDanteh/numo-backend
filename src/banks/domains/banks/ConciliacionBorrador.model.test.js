'use strict';

// ConciliacionBorrador.model.test.js — conciliacion-bancaria-persistencia-sin-
// estado-cuenta (sesión 2026-12-29, batch 2): prueba de forma (shape) del schema
// nuevo, sin conexión real a Mongo — mismo criterio que ConciliacionRealRun.model.test.js.
const ConciliacionBorrador = require('./ConciliacionBorrador.model');

function baseDocData(overrides = {}) {
  return {
    banco: 'BBVA',
    year: 2026,
    month: 12,
    dia: new Date('2026-12-29T12:00:00.000Z'),
    origen: 'cron',
    ...overrides,
  };
}

describe('ConciliacionBorrador schema', () => {
  test('banco/year/month: required, sin enum propio en banco', () => {
    const bancoPath = ConciliacionBorrador.schema.path('banco');
    expect(bancoPath.isRequired).toBe(true);
    expect(bancoPath.enumValues).toEqual([]);
    expect(ConciliacionBorrador.schema.path('year').isRequired).toBe(true);
    expect(ConciliacionBorrador.schema.path('month').isRequired).toBe(true);
  });

  test('dia: Date, required', () => {
    const path = ConciliacionBorrador.schema.path('dia');
    expect(path.instance).toBe('Date');
    expect(path.isRequired).toBe(true);
  });

  test('origen: enum cron/manual, required, sin default', () => {
    const path = ConciliacionBorrador.schema.path('origen');
    expect(path.enumValues.sort()).toEqual(['cron', 'manual']);
    expect(path.isRequired).toBe(true);
    expect(path.defaultValue).toBeUndefined();
  });

  test('usuario {userId, nombre}: default null', () => {
    const doc = new ConciliacionBorrador(baseDocData());
    expect(doc.usuario.userId).toBeNull();
    expect(doc.usuario.nombre).toBeNull();
  });

  test('resumen: 3 contadores en 0 por default (SOLO registrado/diferencia/total -- esta vista nunca emite "conciliado")', () => {
    const doc = new ConciliacionBorrador(baseDocData());
    expect(doc.resumen.registrado).toBe(0);
    expect(doc.resumen.diferencia).toBe(0);
    expect(doc.resumen.total).toBe(0);
  });

  test('lineas: default [], acepta Mixed arbitrario (forma la posee conciliacion-real.service.js, no este modelo)', () => {
    const doc = new ConciliacionBorrador(baseDocData());
    expect(doc.lineas).toEqual([]);

    const lineaArbitraria = {
      idx: 0, resultado: 'diferencia', fecha: new Date(), concepto: 'X', deposito: 100, retiro: null,
      diferencia: 20, movimientos: [{ movementId: 'mov-1', cxcs: [{ erpId: 'E1', polizas: [] }] }],
    };
    const docConLineas = new ConciliacionBorrador(baseDocData({ lineas: [lineaArbitraria] }));
    expect(docConLineas.lineas).toEqual([lineaArbitraria]);
  });

  test('índice único {banco:1,year:1,month:1,dia:1} con nombre explícito — invariante "un snapshot por día"', () => {
    const indexes = ConciliacionBorrador.schema.indexes();
    const found = indexes.find(([fields, opts]) =>
      fields.banco === 1 && fields.year === 1 && fields.month === 1 && fields.dia === 1 && opts?.unique === true);
    expect(found).toBeDefined();
    expect(found[1].name).toBe('banco_year_month_dia_unique');
  });

  test('índice {banco:1,year:1,month:1,dia:-1} para listar ordenado sin ordenar en memoria', () => {
    const indexes = ConciliacionBorrador.schema.indexes();
    const found = indexes.find(([fields, opts]) =>
      fields.banco === 1 && fields.year === 1 && fields.month === 1 && fields.dia === -1 && !opts?.unique);
    expect(found).toBeDefined();
  });

  test('collection name: conciliacion_borradores', () => {
    expect(ConciliacionBorrador.collection.name).toBe('conciliacion_borradores');
  });
});
