'use strict';

// conciliacion-matching.pure.js — cómputo de matching (Capa A + Capa B) de
// "Conciliación Bancaria contra Estado de Cuenta Real", extraído de
// conciliacion-real.service.js#correrConciliacion (Fase 4) para poder correr
// DENTRO de un worker thread (Fase 5, fix del hallazgo BLOCKER de
// resiliencia: el loop O(n×m) sobre lineasProcesadas×candidatos — un mes son
// miles de líneas y miles de BankMovement candidatos — corría síncrono en el
// único hilo de Node, igual que el parseo del PDF, bloqueando TODO el
// backend). Función PURA, sin I/O: recibe `lineas` ya parseadas y
// `candidatos` ya traídos de Mongo (el caller — conciliacion-real.service.js
// — sigue siendo dueño de la query), y devuelve el resultado completo del
// matching para que el caller lo persista.
//
// `candidatos` debe llegar con `_id` ya convertido a String (ver
// conciliacion-real.service.js#correrConciliacion): los documentos de Mongo
// (`.lean()`) traen ObjectId real, que el structured clone de worker_threads
// no preserva (pierde su prototipo/toString) — el resto de los campos que
// esta función lee (banco, numeroAutorizacion, referenciaNumerica, concepto,
// saldo, deposito, retiro, status, saldoErp, erpLinks.length, hash, fecha)
// son todos primitivos/Date, clone-safe sin conversión.
//
// Cero cambio de comportamiento respecto al loop original inline — mismo
// orden de pasadas, mismos predicados (bank-match.predicates.js#evaluarCandidato,
// erp-cuadre.util.js#erpDiferencia), mismo criterio de ambigüedad.

const { evaluarCandidato } = require('./bank-match.predicates');
const { erpDiferencia } = require('./erp-cuadre.util');

/**
 * Clasificador de Capa B (puro, sin I/O) para un BankMovement YA matcheado por
 * Capa A y YA resuelto de cualquier ambigüedad (candidato único para su línea, y
 * línea única para el candidato).
 *
 * Decisión cerrada (tasks.md "Closed Decisions", sobreescribe spec.md): tolerancia
 * EXACTA $0 (`erpDiferencia(mov) === 0`), MÁS ESTRICTA que `erpCuadra()`/
 * `ERP_TOLERANCE=1.00` (erp-cuadre.util.js) — ese helper y su tolerancia de $1
 * siguen intactos y SIN TOCAR para el uso existente de `identificado` en el resto
 * del sistema (aplicarLogicaErp/updateStatus en bank.service.js). Esta regla de $0
 * es adicional y acotada SOLO a esta clasificación de "conciliado" de Fase 4.
 *
 * Retiros (sin CxC posible — spec.md "Withdrawal Reconciliation"): conciliado
 * únicamente por Capa A, sin chequear erpDiferencia/identificado en absoluto.
 * `retiro > 0` es el mismo criterio que usa el resto de bank.service.js para
 * filtrar `tipo==='retiro'`.
 *
 * @param {{retiro:number|null, status:string, saldoErp:?number, erpLinks:Array}} cand
 * @returns {{resultado:'conciliado'|'diferencia', conciliado:boolean, diferencia:?number}}
 */
function _clasificarCandidato(cand) {
  const diferencia = erpDiferencia(cand);
  if (cand.retiro > 0) {
    return { resultado: 'conciliado', conciliado: true, diferencia };
  }
  const conciliado = cand.status === 'identificado' && diferencia === 0;
  return { resultado: conciliado ? 'conciliado' : 'diferencia', conciliado, diferencia };
}

function _snapshotLinea(linea, resultado, movementIds, capa, diferencia) {
  return {
    idx: linea.idx,
    fecha: linea.fecha ?? null,
    concepto: linea.concepto ?? null,
    deposito: linea.deposito ?? null,
    retiro: linea.retiro ?? null,
    saldo: linea.saldo ?? null,
    numeroAutorizacion: linea.numeroAutorizacion ?? null,
    referenciaNumerica: linea.referenciaNumerica ?? null,
    resultado,
    movementIds,
    capa,
    diferencia,
  };
}

/**
 * Pipeline completo de matching (Capa A) + clasificación (Capa B) + "sobra"
 * para un banco+mes. Ver conciliacion-real.service.js#correrConciliacion
 * (comentario de cabecera, "Pipeline") para el detalle de cada paso — esta
 * función es exactamente ese pipeline, solo que extraído a una unidad pura
 * para poder correr en un worker thread.
 *
 * @param {Array} lineas - líneas YA PARSEADAS del estado de cuenta real.
 * @param {Array} candidatos - BankMovement candidatos (`.lean()`), con `_id`
 *   ya convertido a String por el caller.
 * @param {{$gte:Date, $lt:Date}} rangoMes - rango exacto del mes elegido.
 * @param {string} banco
 * @param {string} runId
 * @returns {{
 *   lineasFinal: Array,
 *   resumen: {conciliado:number, diferencia:number, ambiguo:number, falta:number, sobra:number, fueraDeMes:number},
 *   movUpdates: Map<string, object>,
 *   sobraIds: Array<string>,
 * }}
 */
function calcularMatching({
  lineas, candidatos, rangoMes, banco, runId,
}) {
  // El structured clone de worker_threads entrega Date tal cual (soportado
  // nativamente), pero esta conversión defensiva no cuesta nada y protege
  // contra un caller que pase strings ISO por error.
  const rangoMesDates = {
    $gte: rangoMes.$gte instanceof Date ? rangoMes.$gte : new Date(rangoMes.$gte),
    $lt: rangoMes.$lt instanceof Date ? rangoMes.$lt : new Date(rangoMes.$lt),
  };

  const lineasProcesadas = lineas.map((l) => {
    const fecha = l.fecha instanceof Date ? l.fecha : new Date(l.fecha);
    const fechaValida = !Number.isNaN(fecha.getTime());
    const dentroDeMes = fechaValida && fecha >= rangoMesDates.$gte && fecha < rangoMesDates.$lt;
    return { ...l, fecha: fechaValida ? fecha : null, banco, dentroDeMes };
  });

  // Pass 1: matches de Capa A por línea (solo líneas dentro del mes exacto).
  const matchesPorLinea = new Map(); // idx -> [{cand, capa}]
  for (const linea of lineasProcesadas) {
    if (!linea.dentroDeMes) continue;
    const matches = [];
    for (const cand of candidatos) {
      const capa = evaluarCandidato(linea, cand);
      if (capa) matches.push({ cand, capa });
    }
    matchesPorLinea.set(linea.idx, matches);
  }

  // Pass 2: reclamos por candidato — "un candidato reclamado por 2+ líneas hace
  // ambiguas a ambas líneas" (design.md "Architecture Decisions" / Ambiguity).
  const claimsPorCandidato = new Map(); // candId -> Set<idx>
  for (const [idx, matches] of matchesPorLinea) {
    for (const { cand } of matches) {
      const id = String(cand._id);
      if (!claimsPorCandidato.has(id)) claimsPorCandidato.set(id, new Set());
      claimsPorCandidato.get(id).add(idx);
    }
  }

  const now = new Date();
  const movUpdates = new Map(); // candId -> conciliacionReal nuevo

  function marcarAmbiguo(cand, lineaIdx) {
    const id = String(cand._id);
    const prev = movUpdates.get(id);
    const prevIdxs = prev?.estado === 'ambiguo' ? prev.lineaIdx : [];
    const nuevos = Array.from(new Set([...prevIdxs, lineaIdx])).sort((a, b) => a - b);
    movUpdates.set(id, {
      estado: 'ambiguo', conciliado: false, conciliadoEn: null, runId, capa: null, diferencia: null, lineaIdx: nuevos,
    });
  }

  const resumen = {
    conciliado: 0, diferencia: 0, ambiguo: 0, falta: 0, sobra: 0, fueraDeMes: 0,
  };
  const lineasFinal = [];

  // Pass 3: clasificar cada línea (fuera_mes / falta / ambiguo / conciliado-diferencia).
  for (const linea of lineasProcesadas) {
    if (!linea.dentroDeMes) {
      resumen.fueraDeMes++;
      lineasFinal.push(_snapshotLinea(linea, 'fuera_mes', [], null, null));
      continue;
    }

    const matches = matchesPorLinea.get(linea.idx);

    if (matches.length === 0) {
      resumen.falta++;
      lineasFinal.push(_snapshotLinea(linea, 'falta', [], null, null));
      continue;
    }

    if (matches.length >= 2) {
      resumen.ambiguo++;
      lineasFinal.push(_snapshotLinea(linea, 'ambiguo', matches.map((mm) => mm.cand._id), null, null));
      for (const { cand } of matches) marcarAmbiguo(cand, linea.idx);
      continue;
    }

    // Exactamente 1 candidato para esta línea.
    const { cand, capa } = matches[0];
    const candId = String(cand._id);
    const claims = claimsPorCandidato.get(candId);

    if (claims.size >= 2) {
      resumen.ambiguo++;
      lineasFinal.push(_snapshotLinea(linea, 'ambiguo', [cand._id], null, null));
      marcarAmbiguo(cand, linea.idx);
      continue;
    }

    const { resultado, conciliado, diferencia } = _clasificarCandidato(cand);
    resumen[resultado]++;
    lineasFinal.push(_snapshotLinea(linea, resultado, [cand._id], capa, diferencia));
    movUpdates.set(candId, {
      estado: resultado, conciliado, conciliadoEn: conciliado ? now : null, runId, capa, diferencia, lineaIdx: [linea.idx],
    });
  }

  // "Sobra" (extra en Numo): candidatos DENTRO DEL MES EXACTO (no de la ventana
  // ampliada ±7d, que es solo para encontrar candidatos cross-date) que ninguna
  // línea reclamó. Los candidatos de la ventana ampliada que nadie tocó quedan
  // intactos — pertenecen a la corrida de OTRO banco+mes.
  const sobraIds = [];
  for (const cand of candidatos) {
    if (!(cand.fecha >= rangoMesDates.$gte && cand.fecha < rangoMesDates.$lt)) continue;
    const id = String(cand._id);
    if (movUpdates.has(id)) continue;
    sobraIds.push(cand._id);
    movUpdates.set(id, {
      estado: 'sobra', conciliado: false, conciliadoEn: null, runId, capa: null, diferencia: null, lineaIdx: [],
    });
  }
  resumen.sobra = sobraIds.length;

  return {
    lineasFinal, resumen, movUpdates, sobraIds,
  };
}

module.exports = {
  calcularMatching,
  _clasificarCandidato,
};
