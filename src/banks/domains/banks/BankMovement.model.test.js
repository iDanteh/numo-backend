'use strict';

// BankMovement.model.test.js — conciliacion-manual-cxc-tags-identidad (PR1, Phase 1.1):
// prueba de forma (shape) de los campos nuevos de schema, sin tocar Mongo — Mongoose expone
// el árbol de paths ya compilado (schema.path(...)) sin necesitar una conexión real, mismo
// criterio que el resto del repo usa para no mockear Mongo en tests de capa pura.
// Tarea puramente estructural (declaración de tipos, sin lógica/branching) — triangulación
// saltada a propósito (una sola salida posible por campo: el tipo declarado), según el
// criterio de strict-tdd.md ("Skip triangulation ONLY when... purely structural").
const BankMovement = require('./BankMovement.model');

describe('BankMovement schema — campos nuevos (conciliacion-manual-cxc-tags-identidad)', () => {
  test('erpLinks[].abonosSeleccionadosKore es un array de String', () => {
    const path = BankMovement.schema.path('erpLinks').schema.path('abonosSeleccionadosKore');
    expect(path.instance).toBe('Array');
    expect(path.caster.instance).toBe('String');
  });

  test('erpLinks[].aporteFuente es un String, default null', () => {
    const path = BankMovement.schema.path('erpLinks').schema.path('aporteFuente');
    expect(path.instance).toBe('String');
    expect(path.defaultValue).toBeNull();
  });

  test('erpLinks[].movimientosKore[].koreId es un String', () => {
    const movimientosKorePath = BankMovement.schema.path('erpLinks').schema.path('movimientosKore');
    const koreIdPath = movimientosKorePath.schema.path('koreId');
    expect(koreIdPath.instance).toBe('String');
    expect(koreIdPath.defaultValue).toBeNull();
  });
});

// conciliacion-bancaria-estado-cuenta-real (PR2, Fase 2): sub-documento conciliacionReal,
// eje SEPARADO de `status` que no se toca. Mismo criterio de prueba de forma (shape) que el
// resto de este archivo — sin conexión real a Mongo.
describe('BankMovement schema — conciliacionReal (conciliacion-bancaria-estado-cuenta-real)', () => {
  test('conciliacionReal.estado: enum conciliado/registrado/diferencia/ambiguo/sobra/null, default null', () => {
    const path = BankMovement.schema.path('conciliacionReal').schema.path('estado');
    expect(path.enumValues.filter(Boolean).sort()).toEqual(['ambiguo', 'conciliado', 'diferencia', 'registrado', 'sobra']);
    expect(path.enumValues).toContain(null);
    expect(path.defaultValue).toBeNull();
  });

  test('conciliacionReal.conciliado: Boolean, default false', () => {
    const path = BankMovement.schema.path('conciliacionReal').schema.path('conciliado');
    expect(path.instance).toBe('Boolean');
    expect(path.defaultValue).toBe(false);
  });

  test('conciliacionReal.conciliadoEn/runId/diferencia: default null', () => {
    const sub = BankMovement.schema.path('conciliacionReal').schema;
    expect(sub.path('conciliadoEn').defaultValue).toBeNull();
    expect(sub.path('runId').defaultValue).toBeNull();
    expect(sub.path('diferencia').defaultValue).toBeNull();
  });

  test('conciliacionReal.lineaIdx: array de Number, default []', () => {
    const doc = new BankMovement({
      banco: 'BBVA',
      fecha: new Date('2026-12-01'),
      conciliacionReal: { estado: 'diferencia' },
    });
    const path = BankMovement.schema.path('conciliacionReal').schema.path('lineaIdx');
    expect(path.instance).toBe('Array');
    expect(path.caster.instance).toBe('Number');
    expect(doc.conciliacionReal.lineaIdx).toEqual([]);
  });

  test('conciliacionReal.lineaIdx guarda 1 solo índice en el caso normal', () => {
    const doc = new BankMovement({
      banco: 'BBVA',
      fecha: new Date('2026-12-01'),
      conciliacionReal: { estado: 'conciliado', lineaIdx: [3] },
    });
    expect(doc.conciliacionReal.lineaIdx).toEqual([3]);
  });

  test('conciliacionReal.lineaIdx guarda 2+ índices en el caso ambiguo (movimiento reclamado por 2+ líneas)', () => {
    const doc = new BankMovement({
      banco: 'BBVA',
      fecha: new Date('2026-12-01'),
      conciliacionReal: { estado: 'ambiguo', lineaIdx: [3, 7] },
    });
    expect(doc.conciliacionReal.lineaIdx).toEqual([3, 7]);
  });

  test('conciliacionReal.capa: reusa MATCH_LAYER de bank-match.predicates.js + null, default null', () => {
    const { MATCH_LAYER } = require('./bank-match.predicates');
    const path = BankMovement.schema.path('conciliacionReal').schema.path('capa');
    expect(path.enumValues.filter(Boolean).sort()).toEqual(Object.values(MATCH_LAYER).sort());
    expect(path.enumValues).toContain(null);
    expect(path.defaultValue).toBeNull();
  });

  test('conciliacionReal queda undefined por default (sin default propio) — se lee como "nunca evaluado"', () => {
    const doc = new BankMovement({ banco: 'BBVA', fecha: new Date('2026-12-01') });
    expect(doc.conciliacionReal).toBeUndefined();
  });

  test('índice {banco:1, "conciliacionReal.runId":1} existe', () => {
    const indexes = BankMovement.schema.indexes();
    const found = indexes.find(([fields]) => fields.banco === 1 && fields['conciliacionReal.runId'] === 1);
    expect(found).toBeDefined();
  });
});
