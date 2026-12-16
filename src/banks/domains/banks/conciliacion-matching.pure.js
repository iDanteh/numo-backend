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

const {
  evaluarCandidato, tieneAuthReal, BNET_RE, DEPOSITO_EFECTIVO_RE, DEPOSITO_BANAMEX_RE, MATCH_LAYER,
} = require('./bank-match.predicates');
const { CONCEPTO_FOLIO_FIJO_RE } = require('./bank-ids');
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
 * Fase A del cruce con pólizas CONTPAQ (clasificador contable, confirmado con
 * el usuario 2026-12-15): cuando diferencia===0 e identificado, el antiguo
 * bucket único "conciliado" se divide según si TODAS las CxC vinculadas
 * (`erpLinks[]`) tienen `folioFiscal` — si falta en UNA SOLA (caso mixto
 * confirmado explícitamente con el usuario, no se asume), el movimiento no se
 * considera facturado todavía: 'registrado' en vez de 'conciliado'.
 * `conciliado:true` solo cuando resultado==='conciliado' (ver comentario de
 * BankMovement.model.js#conciliacionReal.conciliado) — 'registrado' deja
 * `conciliado:false` a propósito: significa "ya cuadra con el banco pero
 * todavía no está facturado", no cierre contable.
 *
 * @param {{retiro:number|null, status:string, saldoErp:?number, erpLinks:Array<{folioFiscal:?string}>, ficha:?string}} cand
 * @returns {{resultado:'conciliado'|'registrado'|'diferencia', conciliado:boolean, diferencia:?number}}
 */
function _todasFacturadas(erpLinks) {
  return (erpLinks || []).length > 0 && erpLinks.every((link) => !!link.folioFiscal);
}

// Tolerancia de PUNTO FLOTANTE (no de negocio): sumar varios montos en JS puede
// dejar residuos como -3.637978807091713e-12 en vez de 0 exacto (caso real
// 2026-12-16, Ref. 0019663012, movimiento con 5 erpLinks). $0.005 es bastante
// menor a 1 centavo real — nunca absorbe una diferencia genuina (ver el test
// "1 centavo NO se absorbe"), solo ruido de redondeo. Distinta de
// ERP_TOLERANCE ($1.00, erp-cuadre.util.js#erpCuadra), que sigue intacta y es
// una tolerancia de NEGOCIO para `identificado` en el resto del sistema — no
// confundir ambas.
const DIFERENCIA_EPSILON = 0.005;

function _esDiferenciaCero(diferencia) {
  return diferencia != null && Math.abs(diferencia) < DIFERENCIA_EPSILON;
}

function _clasificarCandidato(cand) {
  const diferencia = erpDiferencia(cand);
  if (cand.retiro > 0) {
    return { resultado: 'conciliado', conciliado: true, diferencia };
  }
  // Identificado por FICHA física (ticket de depósito, BankMovement.model.js#ficha)
  // en vez de por CxC/erpLinks — vía de identificación real que erpDiferencia()
  // no puede evaluar (erpLinks vacío -> diferencia:null, ver erp-cuadre.util.js).
  // Una ficha nunca trae folioFiscal, así que esto nunca es 'conciliado'
  // (facturado) — es 'registrado', mismo espíritu que "identificado pero no
  // facturado todavía". Caso real 2026-12-16, Ref. 297530: identificado por
  // ficha, caía en 'diferencia' aunque estuviera perfectamente resuelto.
  if (cand.status === 'identificado' && !(cand.erpLinks || []).length && cand.ficha) {
    return { resultado: 'registrado', conciliado: false, diferencia };
  }
  if (!(cand.status === 'identificado' && _esDiferenciaCero(diferencia))) {
    return { resultado: 'diferencia', conciliado: false, diferencia };
  }
  const facturado = _todasFacturadas(cand.erpLinks);
  return { resultado: facturado ? 'conciliado' : 'registrado', conciliado: facturado, diferencia };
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

// ── Capa 1f (fallback "orden del día") ──────────────────────────────────────
//
// Para BBVA, el saldo del PDF se propaga desde el último movimiento del día
// hacia atrás (estado-cuenta-pdf/bbva.estado-cuenta.js#_propagarSaldoDiario,
// porque BBVA solo imprime saldo en la última línea de cada día): un día con
// 2+ movimientos reales queda con el MISMO saldo repetido en todos menos el
// último, lo que rompe matchSoft/matchCrossDate (Capa 1d/1e) para cualquier
// línea de ese día que además no traiga numeroAutorizacion/referenciaNumerica/
// BNET real — conclusión operativa confirmada contra un estado de cuenta BBVA
// real (cifras puntuales en Engram/memoria del proyecto, no acá): un día con
// 2+ movimientos sin último-del-día rompe 1d/1e para las líneas sin
// identificador real, aunque la mayoría ya matchea por identificador real
// pese al mismo bug de saldo.
//
// Reconstruir el saldo real por aritmética inversa (saldo de cierre conocido
// menos los movimientos posteriores del día) se probó contra un PDF real y se
// DESCARTÓ: funciona para SALDO OPERACIÓN (28/28 cruces de día validados) pero
// NO para SALDO LIQUIDACIÓN (solo 3/28, la columna que de hecho usa este
// matching, con diferencias de hasta ~$1.79M) — BBVA desacopla fecha de
// operación de fecha de liquidación por transacción, así que ninguna fórmula
// de reconstrucción hacia atrás es confiable para `saldo`.
//
// Última red: agrupar por (día calendario, depósito/retiro, monto) y emparejar
// por ORDEN de aparición (idx de la línea, folio del candidato) únicamente
// cuando la cantidad de líneas sin identificador y candidatos sin reclamar de
// ese grupo coincide exactamente 1 a 1. Si no coincide, NO se adivina: se
// marca 'ambiguo' para revisión manual (misma representación que ya usa el
// Pass 3 de arriba para ambigüedad — marcarAmbiguo, no un resultado nuevo).
//
// Ancla de día: tanto bank.parser.js#normalizeExcelDate (import Excel) como
// estado-cuenta-pdf/bbva.estado-cuenta.js (`new Date(Date.UTC(anio, mes-1,
// dia, 12))`) anclan `fecha` a las 12:00:00.000 UTC del día calendario — NO a
// medianoche CDMX/6:00 UTC como el rango de mes de
// conciliacion-real.service.js#_rangoAnioMesMexico (ese anclaje a 6:00 UTC es
// correcto ahí porque solo delimita un rango, nunca agrupa por día exacto).
// Por eso la clave de día de abajo usa los componentes UTC de `fecha`
// directamente (getUTCFullYear/Month/Date) en vez de un offset horario: se
// verificó contra el código real de ambos parsers antes de asumir la fórmula
// de _rangoAnioMesMexico, que NO aplica acá.

// Renombrada de _esFaltaSinIdentificador (WARNING de legibilidad, revisión 4R):
// el nombre anterior sugería que esta función también verificaba
// `resultado==='falta'` — ese chequeo vive (y se queda) en el caller, acá solo
// se decide si la línea carece de un identificador real (auth/referencia/BNET).
//
// Excepción DEPOSITO EN EFECTIVO (diagnóstico real, ver DEPOSITO_EFECTIVO_RE en
// bank-match.predicates.js): la "Ref." que BBVA imprime para estos depósitos es
// un slip de caja que Numo nunca puede capturar, así que `referenciaNumerica`
// truthy en ESTA línea no significa "tiene identificador real" — significa
// "el banco trae un dato que del lado Numo nunca va a existir". Se chequea
// ANTES del `if (linea.referenciaNumerica)` de abajo para que ese dato no
// descalifique al depósito del fallback.
//
// Excepción CONCEPTO_FOLIO_FIJO_RE (diagnóstico real, generalización del caso
// anterior, ver bank-ids.js): TERMINALES PUNTO DE VENTA, SICOCO, TARJETAS
// BANCARIAS y FUNDACION BBVA MEXIC ya están reconocidos ahí como "el token
// tras '/' es un folio de contrato/terminal fijo, no transaccional" para
// numeroAutorizacion — pero referenciaNumerica se parsea aparte (RE_REF en
// bbva.estado-cuenta.js) y nunca pasaba por esa guarda. Confirmado contra un
// estado de cuenta BBVA real (octubre 2026, tras el fix de depósitos en
// efectivo): 56/57 movimientos que deberían matchear y no matcheaban eran
// TERMINALES PUNTO DE VENTA bloqueados por esta misma causa.
// Excepción DEPOSITO Banamex (diagnóstico real, ver DEPOSITO_BANAMEX_RE en
// bank-match.predicates.js): a diferencia de BBVA (donde el slip de caja cae
// en referenciaNumerica y numeroAutorizacion queda null), Banamex SÍ puebla
// numeroAutorizacion con el "AUT" que el banco asigna al procesar el depósito
// físico (derivarIdsBanamex, bank-ids.js) -- un valor que pasa tieneAuthReal()
// sin problema. Por eso este chequeo va ANTES del tieneAuthReal(numeroAutorizacion)
// genérico de abajo: si se evaluara después (como la excepción de BBVA), ese
// chequeo genérico ya habría retornado false y esta rama nunca se alcanzaría.
function _sinIdentificadorReal(linea) {
  if (linea.banco === 'Banamex' && DEPOSITO_BANAMEX_RE.test(linea.concepto || '')) return true;

  if (tieneAuthReal(linea.banco, linea.numeroAutorizacion)) return false;
  if (
    linea.banco === 'BBVA' &&
    (DEPOSITO_EFECTIVO_RE.test(linea.concepto || '') || CONCEPTO_FOLIO_FIJO_RE.test(linea.concepto || ''))
  ) return true;
  // tieneAuthReal (no un truthy check ciego): referenciaNumerica de BBVA se parsea SIEMPRE
  // como dígitos puros (RE_REF en bbva.estado-cuenta.js), así que el mismo umbral de 1-2
  // dígitos de isBBVAPseudoAuth aplica igual acá. Bug real (octubre 2026): "TRANSFER BBVA
  // 00742112 L | ... Ref. 29 0142953528" — RE_REF capturaba solo "29" (el fragmento previo
  // al verdadero número de rastreo de 10 dígitos); un truthy check trataba ese "29" como
  // identificador real y excluía 19/19 líneas de este patrón del fallback, aunque su gemelo
  // exacto por fecha+monto existiera del otro lado.
  if (linea.referenciaNumerica && tieneAuthReal(linea.banco, linea.referenciaNumerica)) return false;
  if (linea.banco === 'BBVA' && BNET_RE.test(linea.concepto || '')) return false;
  return true;
}

function _folioNum(cand) {
  if (cand.folio == null) return null;
  const n = parseInt(cand.folio, 10);
  return Number.isNaN(n) ? null : n;
}

function _claveDia(fecha) {
  return fecha.getUTCFullYear() * 10000 + (fecha.getUTCMonth() + 1) * 100 + fecha.getUTCDate();
}

function _claveBucket(fecha, deposito, retiro) {
  const tipo = (deposito ?? 0) > 0 ? 'deposito' : 'retiro';
  const monto = tipo === 'deposito' ? (deposito ?? 0) : (retiro ?? 0);
  return `${_claveDia(fecha)}|${tipo}|${Math.round(monto * 100)}`;
}

/**
 * Capa 1f (fallback "orden del día") — ver el comentario de cabecera de esta
 * sección para el diagnóstico completo. Extraída de calcularMatching (WARNING
 * de legibilidad, revisión 4R: antes vivía inline dentro de calcularMatching)
 * para poder testearla en aislamiento. Muta `lineasFinal` (in place, por
 * posición) y `movUpdates`/`resumen` — mismo patrón de mutación por closure
 * que ya usa Pass 3 de calcularMatching vía `marcarAmbiguo` — no devuelve
 * nada nuevo que el caller no tenga ya por referencia.
 *
 * @param {Array} lineasProcesadas - líneas con `.fecha`/`.dentroDeMes` ya resueltos.
 * @param {Array} lineasFinal - snapshots ya emitidos por Pass 3, 1:1 por posición.
 * @param {Array} candidatos - BankMovement candidatos (`.lean()`).
 * @param {Map<string, object>} movUpdates - acumulador de conciliacionReal por candId (mutado).
 * @param {{conciliado:number, diferencia:number, ambiguo:number, falta:number}} resumen - contador mutable.
 * @param {{$gte:Date, $lt:Date}} rangoMesDates
 * @param {string} runId
 * @param {Date} now
 * @param {(cand:object, lineaIdx:number) => void} marcarAmbiguo
 */
function _aplicarFallbackOrdenDia({
  lineasProcesadas, lineasFinal, candidatos, movUpdates, resumen, rangoMesDates, runId, now, marcarAmbiguo,
}) {
  const faltaPorBucket = new Map(); // bucketKey -> [{pos, linea}, ...]
  lineasProcesadas.forEach((linea, pos) => {
    if (!linea.dentroDeMes || !linea.fecha) return;
    if (lineasFinal[pos].resultado !== 'falta') return;
    if (!_sinIdentificadorReal(linea)) return;
    const key = _claveBucket(linea.fecha, linea.deposito, linea.retiro);
    if (!faltaPorBucket.has(key)) faltaPorBucket.set(key, []);
    faltaPorBucket.get(key).push({ pos, linea });
  });

  if (faltaPorBucket.size === 0) return;

  const candPorBucket = new Map(); // bucketKey -> [{cand, folioNum}, ...]
  for (const cand of candidatos) {
    if (movUpdates.has(String(cand._id))) continue;
    if (!(cand.fecha >= rangoMesDates.$gte && cand.fecha < rangoMesDates.$lt)) continue;
    const folioNum = _folioNum(cand);
    if (folioNum == null) continue; // sin folio numérico: no participa del fallback
    const key = _claveBucket(cand.fecha, cand.deposito, cand.retiro);
    if (!faltaPorBucket.has(key)) continue; // nadie espera este bucket
    if (!candPorBucket.has(key)) candPorBucket.set(key, []);
    candPorBucket.get(key).push({ cand, folioNum });
  }

  for (const [key, entradas] of faltaPorBucket) {
    const candEntradas = candPorBucket.get(key) || [];
    if (candEntradas.length === 0) continue; // sin candidatos: 'falta' queda intacto

    const lineasOrdenadas = [...entradas].sort((a, b) => a.linea.idx - b.linea.idx);
    const candsOrdenados = [...candEntradas]
      .sort((a, b) => a.folioNum - b.folioNum)
      .map((e) => e.cand);

    if (lineasOrdenadas.length === candsOrdenados.length) {
      // Conteo 1 a 1: emparejar por orden de aparición.
      lineasOrdenadas.forEach(({ pos, linea }, i) => {
        const cand = candsOrdenados[i];
        const candId = String(cand._id);
        const { resultado, conciliado, diferencia } = _clasificarCandidato(cand);
        resumen.falta--;
        resumen[resultado]++;
        lineasFinal[pos] = _snapshotLinea(linea, resultado, [cand._id], MATCH_LAYER.ORDEN_DIA, diferencia);
        movUpdates.set(candId, {
          estado: resultado, conciliado, conciliadoEn: conciliado ? now : null, runId, capa: MATCH_LAYER.ORDEN_DIA, diferencia, lineaIdx: [linea.idx],
        });
      });
    } else {
      // Conteo no coincide: ambigüedad real, no se adivina el orden.
      for (const { pos, linea } of lineasOrdenadas) {
        resumen.falta--;
        resumen.ambiguo++;
        lineasFinal[pos] = _snapshotLinea(linea, 'ambiguo', candsOrdenados.map((c) => c._id), null, null);
        for (const cand of candsOrdenados) marcarAmbiguo(cand, linea.idx);
      }
    }
  }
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
    conciliado: 0, registrado: 0, diferencia: 0, ambiguo: 0, falta: 0, sobra: 0, fueraDeMes: 0,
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

  // Pass 4 (Capa 1f, fallback "orden del día" — ver comentario de cabecera de
  // esta sección para el diagnóstico completo), extraída a
  // _aplicarFallbackOrdenDia (WARNING de legibilidad, revisión 4R). lineasFinal[pos]
  // corresponde 1:1 a lineasProcesadas[pos] (Pass 3 empuja exactamente una
  // entrada por línea, en el mismo orden), así que no hace falta un índice
  // adicional por idx.
  _aplicarFallbackOrdenDia({
    lineasProcesadas, lineasFinal, candidatos, movUpdates, resumen, rangoMesDates, runId, now, marcarAmbiguo,
  });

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

  // WARNING de resiliencia (revisión 4R): desglose por capa de match
  // (MATCH_LAYER, bank-match.predicates.js) de las líneas efectivamente
  // matcheadas (conciliado/registrado/diferencia) — para que el panel pueda
  // distinguir un match determinístico (1a-1e) de uno heurístico (1f, "orden
  // del día") de un vistazo. 'registrado' cuenta igual que 'conciliado' acá:
  // ambos fueron resueltos por una capa real de match, la única diferencia es
  // contable (folioFiscal), no de calidad del match. Solo cuenta líneas con
  // capa no-null (ambiguo/falta/fuera_mes siempre tienen capa:null, ver
  // _snapshotLinea).
  const porCapa = {};
  for (const l of lineasFinal) {
    if ((l.resultado === 'conciliado' || l.resultado === 'registrado' || l.resultado === 'diferencia') && l.capa != null) {
      porCapa[l.capa] = (porCapa[l.capa] || 0) + 1;
    }
  }
  resumen.porCapa = porCapa;

  return {
    lineasFinal, resumen, movUpdates, sobraIds,
  };
}

module.exports = {
  calcularMatching,
  _clasificarCandidato,
  // Exportadas para testear la Capa 1f en aislamiento (WARNING de legibilidad,
  // revisión 4R) — no usadas por ningún caller de producción fuera de este archivo.
  _aplicarFallbackOrdenDia,
  _sinIdentificadorReal,
  _snapshotLinea,
};
