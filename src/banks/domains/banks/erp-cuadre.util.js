'use strict';

// Helper puro de "cuadre ERP" (Fase 1 del refactor de "Conciliación Bancaria
// contra Estado de Cuenta Real"). Antes vivía triplicado inline en
// bank.service.js: la fórmula de aggregation de `_diferencia` (listMovements
// con sortBy=diferencia y exportMovements), y el cálculo plano en JS de la
// columna "Diferencia" del Excel. ERP_TOLERANCE ($1 MXN) es la MISMA constante
// que ya usaba aplicarLogicaErp()/updateStatus() en bank.service.js — ese
// consumo no cambia de fórmula (sigue siendo one-directional: `saldoErp >=
// bankAmount - ERP_TOLERANCE`), solo pasa a importar la constante desde acá.

const ERP_TOLERANCE = 1.00; // $1 MXN de tolerancia para cuadre

/**
 * Diferencia (con signo) entre el importe bancario del movimiento y el
 * saldoErp acumulado de sus erpLinks y/o fichaEfectivoLinks. `null` si no hay
 * saldoErp calculado o no hay ningún vínculo (CxC o Ficha de efectivo) — en
 * vez de tratarlos como 0, que producía una "diferencia" fantasma igual al
 * depósito completo. Misma fórmula y gate que `erpDiferencia()` en el
 * frontend.
 */
function erpDiferencia(mov) {
  const tieneVinculos = (mov.erpLinks || []).length > 0 || (mov.fichaEfectivoLinks || []).length > 0;
  if (mov.saldoErp == null || !tieneVinculos) return null;
  const bankAmount = mov.deposito ?? mov.retiro ?? 0;
  return bankAmount - mov.saldoErp;
}

/**
 * true si la diferencia calculada por erpDiferencia() cae dentro de la
 * tolerancia (por defecto ERP_TOLERANCE), en cualquier dirección (|dif|<=tol).
 * NOTA: esta fórmula bidireccional es distinta de la que usa
 * aplicarLogicaErp()/updateStatus() en bank.service.js para decidir
 * identificado/no_identificado (one-directional: `saldoErp >= bankAmount -
 * ERP_TOLERANCE`) — ese comportamiento existente NO cambia en este refactor.
 * erpCuadra() es para el futuro clasificador de conciliación real (Fase 4).
 */
function erpCuadra(mov, tol = ERP_TOLERANCE) {
  const dif = erpDiferencia(mov);
  return dif != null && Math.abs(dif) <= tol;
}

// Expresión de aggregation equivalente a erpDiferencia(), para pipelines que
// necesitan ordenar/filtrar por diferencia sin traer los documentos a memoria
// primero (bank.service.js: listMovements con sortBy=diferencia,
// exportMovements).
const ERP_DIFERENCIA_AGG_EXPR = {
  $cond: [
    { $and: [
      { $ne: ['$saldoErp', null] },
      { $or: [
        { $gt: [{ $size: { $ifNull: ['$erpLinks', []] } }, 0] },
        { $gt: [{ $size: { $ifNull: ['$fichaEfectivoLinks', []] } }, 0] },
      ] },
    ] },
    { $subtract: [
      { $ifNull: ['$deposito', { $ifNull: ['$retiro', 0] }] },
      '$saldoErp',
    ] },
    null,
  ],
};

module.exports = {
  ERP_TOLERANCE,
  erpDiferencia,
  erpCuadra,
  ERP_DIFERENCIA_AGG_EXPR,
};
