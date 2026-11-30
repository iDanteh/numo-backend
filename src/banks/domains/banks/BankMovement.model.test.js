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
