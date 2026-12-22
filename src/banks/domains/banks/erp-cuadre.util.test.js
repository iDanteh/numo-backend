'use strict';

// erp-cuadre.util.test.js — Fase 1 (refactor puro) de "Conciliación Bancaria
// contra Estado de Cuenta Real". Cubre erpDiferencia()/erpCuadra()/
// ERP_DIFERENCIA_AGG_EXPR, extraídos de la lógica antes triplicada inline en
// bank.service.js (aggregation de listMovements/exportMovements + cálculo
// plano del Excel). Lógica pura, sin I/O — no requiere mocks.

const { ERP_TOLERANCE, erpDiferencia, erpCuadra, ERP_DIFERENCIA_AGG_EXPR } = require('./erp-cuadre.util');

describe('ERP_TOLERANCE', () => {
  test('es $1.00 MXN', () => {
    expect(ERP_TOLERANCE).toBe(1.00);
  });
});

describe('erpDiferencia', () => {
  test('null si saldoErp es null', () => {
    expect(erpDiferencia({ saldoErp: null, erpLinks: [{ a: 1 }], deposito: 100 })).toBeNull();
  });

  test('null si no hay erpLinks ni fichaEfectivoLinks (ambos vacíos)', () => {
    expect(erpDiferencia({ saldoErp: 100, erpLinks: [], fichaEfectivoLinks: [], deposito: 100 })).toBeNull();
  });

  test('null si erpLinks y fichaEfectivoLinks son undefined', () => {
    expect(erpDiferencia({ saldoErp: 100, deposito: 100 })).toBeNull();
  });

  test('diferencia con signo: depósito mayor al saldoErp -> positivo', () => {
    expect(erpDiferencia({ saldoErp: 90, erpLinks: [{}], deposito: 100 })).toBeCloseTo(10, 5);
  });

  test('diferencia con signo: saldoErp mayor al depósito -> negativo', () => {
    expect(erpDiferencia({ saldoErp: 110, erpLinks: [{}], deposito: 100 })).toBeCloseTo(-10, 5);
  });

  test('cuadre exacto -> 0', () => {
    expect(erpDiferencia({ saldoErp: 100, erpLinks: [{}], deposito: 100 })).toBe(0);
  });

  test('usa retiro cuando no hay depósito', () => {
    expect(erpDiferencia({ saldoErp: 40, erpLinks: [{}], deposito: null, retiro: 50 })).toBeCloseTo(10, 5);
  });

  test('sin depósito ni retiro -> bankAmount=0', () => {
    expect(erpDiferencia({ saldoErp: 5, erpLinks: [{}], deposito: null, retiro: null })).toBe(-5);
  });

  // Bug real corregido (pedido explícito del usuario): el gate antes solo miraba
  // erpLinks. saldoErp se arma sumando erpLinks + fichaEfectivoLinks (ver
  // bank.service.js#aplicarLogicaErp), así que un movimiento vinculado SOLO a una
  // Ficha de efectivo (sin CxC) ya tenía saldoErp pero el gate igual devolvía
  // null, dejando la columna Diferencia en "—".
  test('calcula diferencia con solo fichaEfectivoLinks (sin erpLinks)', () => {
    expect(erpDiferencia({ saldoErp: 90, erpLinks: [], fichaEfectivoLinks: [{}], deposito: 100 })).toBeCloseTo(10, 5);
  });

  test('calcula diferencia combinando erpLinks y fichaEfectivoLinks', () => {
    expect(erpDiferencia({ saldoErp: 100, erpLinks: [{}], fichaEfectivoLinks: [{}], deposito: 100 })).toBe(0);
  });
});

describe('erpCuadra', () => {
  test('null erpDiferencia (sin saldoErp/erpLinks) -> false', () => {
    expect(erpCuadra({ saldoErp: null, erpLinks: [], deposito: 100 })).toBe(false);
  });

  test('diferencia 0 -> cuadra', () => {
    expect(erpCuadra({ saldoErp: 100, erpLinks: [{}], deposito: 100 })).toBe(true);
  });

  test('diferencia exactamente +1.00 (límite de tolerancia) -> cuadra', () => {
    expect(erpCuadra({ saldoErp: 99, erpLinks: [{}], deposito: 100 })).toBe(true);
  });

  test('diferencia exactamente -1.00 (límite de tolerancia) -> cuadra', () => {
    expect(erpCuadra({ saldoErp: 101, erpLinks: [{}], deposito: 100 })).toBe(true);
  });

  test('diferencia de 1.01 (fuera de tolerancia, cualquier dirección) -> no cuadra', () => {
    expect(erpCuadra({ saldoErp: 98.99, erpLinks: [{}], deposito: 100 })).toBe(false);
    expect(erpCuadra({ saldoErp: 101.01, erpLinks: [{}], deposito: 100 })).toBe(false);
  });

  test('acepta tolerancia custom', () => {
    expect(erpCuadra({ saldoErp: 95, erpLinks: [{}], deposito: 100 }, 5)).toBe(true);
    expect(erpCuadra({ saldoErp: 95, erpLinks: [{}], deposito: 100 }, 4)).toBe(false);
  });

  test('retiro: mismo criterio de diferencia/tolerancia que depósito', () => {
    expect(erpCuadra({ saldoErp: 50, erpLinks: [{}], deposito: null, retiro: 50 })).toBe(true);
    expect(erpCuadra({ saldoErp: 48, erpLinks: [{}], deposito: null, retiro: 50 })).toBe(false);
  });

  test('cuadra con solo fichaEfectivoLinks (sin erpLinks)', () => {
    expect(erpCuadra({ saldoErp: 100, erpLinks: [], fichaEfectivoLinks: [{}], deposito: 100 })).toBe(true);
  });
});

describe('ERP_DIFERENCIA_AGG_EXPR', () => {
  // No se ejecuta contra Mongo real acá (ver bank.service.exportMovements.test.js
  // para el pipeline completo) — solo se verifica que la forma del expr sea la
  // esperada por aggregation ($cond con el mismo gate y fórmula que erpDiferencia).
  test('tiene la forma $cond con el gate saldoErp!=null && (erpLinks.length>0 || fichaEfectivoLinks.length>0)', () => {
    expect(ERP_DIFERENCIA_AGG_EXPR).toHaveProperty('$cond');
    expect(Array.isArray(ERP_DIFERENCIA_AGG_EXPR.$cond)).toBe(true);
    expect(ERP_DIFERENCIA_AGG_EXPR.$cond).toHaveLength(3);
    const [gate, thenExpr, elseExpr] = ERP_DIFERENCIA_AGG_EXPR.$cond;
    expect(gate).toEqual({
      $and: [
        { $ne: ['$saldoErp', null] },
        { $or: [
          { $gt: [{ $size: { $ifNull: ['$erpLinks', []] } }, 0] },
          { $gt: [{ $size: { $ifNull: ['$fichaEfectivoLinks', []] } }, 0] },
        ] },
      ],
    });
    expect(thenExpr).toEqual({
      $subtract: [
        { $ifNull: ['$deposito', { $ifNull: ['$retiro', 0] }] },
        '$saldoErp',
      ],
    });
    expect(elseExpr).toBeNull();
  });
});
