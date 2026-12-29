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
  evaluarCandidato, tieneAuthReal, authMatch, BNET_RE, DEPOSITO_EFECTIVO_RE, DEPOSITO_BANAMEX_RE,
  TRANSFERENCIA_ENLACE_SANTANDER_RE, MATCH_LAYER,
  CROSS_DATE_WINDOW_MS, nombreOrdenanteDeLinea, nombresOrdenanteDeCandidato, normalizarNombreOrdenante,
} = require('./bank-match.predicates');

// Ventana máxima (en días calendario) para emparejar por fecha más cercana en
// Capa 1g (ver comentario de cabecera de _aplicarFallbackReferenciaRecurrente
// más abajo). Se buscó reusar alguna constante de ventana/tolerancia en días ya
// existente en src/banks/domains/banks/ antes de crear esta — las únicas que
// existen son de otro dominio (CROSS_DATE_WINDOW_MS en bank-match.predicates.js
// es en ms, para la query de Mongo de Capa 1e; TOLERANCIA_X_FECHA en
// estado-cuenta-pdf/banamex.estado-cuenta.js es para alinear columnas del PDF,
// no para esto). 15 días es conservador: separa claramente el caso real
// diagnosticado (8 días entre pagos recurrentes genuinos distintos) de un
// candidato de un período muy anterior que NO debería absorberse por
// coincidencia de referencia+monto.
const TOLERANCIA_DIAS_REFERENCIA_RECURRENTE = 15;

// Ventana de Capa 1h (ver comentario de cabecera de
// _aplicarFallbackDepositoEfectivoSinReferencia más abajo), en DÍAS en vez de
// ms — misma conversión (÷ 24*60*60*1000) que ya usa Capa 1g más abajo, para
// no inventar una unidad nueva. Reusa CROSS_DATE_WINDOW_MS (bank-match.predicates.js)
// a propósito: esa es la MISMA ventana que conciliacion-real.service.js ya usa
// para ampliar la query de Mongo (`rangoAmpliado`) — la ventana de matching de
// esta capa nunca debe ser más angosta que el pool de candidatos que el caller
// ya trajo, o se dejarían candidatos sin oportunidad de resolverse.
const CROSS_DATE_WINDOW_DIAS = CROSS_DATE_WINDOW_MS / (24 * 60 * 60 * 1000);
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

// Casos especiales que identifican un movimiento por un proceso PROPIO, ajeno a
// CxC/saldoErp — pedido explícito del usuario (sesión conciliación-bancaria-
// persistencia, 2026-12-29): a estos NO les interesa la diferencia depósito vs.
// saldoErp ni la facturación, solo que el movimiento venga en el estado de
// cuenta (Capa A ya lo garantiza: esta función solo corre sobre un candidato ya
// matcheado). Los 3 marcadores ya existen y se escriben en producción, no son
// campos nuevos:
// - identificadoPor[].source==='traspaso-interno' (traspasos-internos.service.js,
//   SOURCE_TRASPASO_INTERNO) — traspaso entre cuentas propias, sin erpLinks.
// - identificadoPor[].source==='compensacion-interes-bancario'
//   (compensaciones-intereses.service.js, SOURCE_COMPENSACION_INTERES) — sin erpLinks.
// - erpLinks[].origen==='netpay-matching' (netpay-evaluacion.service.js#_confirmarYGuardar)
//   — erpLink sintético, saldoPagadoTotal ya igual al depósito (diferencia=0) pero
//   SIN folioFiscal, así que _todasFacturadas() lo dejaba en 'registrado' antes de este fix.
// Sin tocar el cap incondicional de obtenerCruceSinEstadoCuenta() (conciliacion-real.service.js):
// ese cap sigue bajando CUALQUIER 'conciliado' (incluido este) a 'registrado' cuando
// todavía no hay estado de cuenta real — a propósito, esta función no sabe ni le
// importa si hay estado de cuenta o no.
const SOURCES_CONCILIADO_DIRECTO = ['traspaso-interno', 'compensacion-interes-bancario'];
const ORIGEN_CONCILIADO_DIRECTO = 'netpay-matching';

function _esConciliadoDirectoPorFuenteEspecial(cand) {
  const porIdentificadoPor = (cand.identificadoPor || [])
    .some((entry) => SOURCES_CONCILIADO_DIRECTO.includes(entry?.source));
  const porErpLinkSintetico = (cand.erpLinks || [])
    .some((link) => link?.origen === ORIGEN_CONCILIADO_DIRECTO);
  return porIdentificadoPor || porErpLinkSintetico;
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
  if (cand.status === 'identificado' && _esConciliadoDirectoPorFuenteEspecial(cand)) {
    return { resultado: 'conciliado', conciliado: true, diferencia };
  }
  // Identificado por FICHA (ticket de depósito, BankMovement.model.js#ficha legacy, O
  // fichaEfectivoLinks[] de "Fichas de efectivo ↔ Depósito en efectivo") en vez de por
  // CxC/erpLinks. Una ficha nunca trae folioFiscal, así que esto nunca es 'conciliado'
  // (facturado) — es 'registrado', mismo espíritu que "identificado pero no facturado
  // todavía". Caso real 2026-12-16, Ref. 297530: identificado por ficha legacy, caía en
  // 'diferencia' aunque estuviera perfectamente resuelto. Mismo bug, caso real
  // 2026-12-22, Ref. 301314: identificado por fichaEfectivoLinks (vinculado() en
  // bank.service.js tolera hasta ERP_TOLERANCE=$1, pero _esDiferenciaCero solo perdona
  // $0.005) — faltaba extender este mismo bypass al campo nuevo.
  if (cand.status === 'identificado' && !(cand.erpLinks || []).length
      && (cand.ficha || (cand.fichaEfectivoLinks || []).length)) {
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
  // Azteca (bug real confirmado 2026-12 contra Mongo real, sep-2026: 0/50
  // movimientos con identificador comparable del lado Numo) -- el import
  // regular (Excel, bank.parser.js#parseAzteca/AZTECA_ALIASES.autorizacion)
  // solo captura la columna "MOVIMIENTO" (ID interno SECUENCIAL de Azteca,
  // ej. "13330") como numeroAutorizacion -- nunca el RASTREO/REFERENCIA real
  // de la transferencia, que solo existe en las líneas de continuación del
  // PDF (las que SÍ lee estado-cuenta-pdf/azteca.estado-cuenta.js vía
  // bank-ids.js#derivarIdsAzteca para esta feature). referenciaNumerica del
  // lado Numo queda siempre null para este banco. El candidato NUNCA puede
  // tener un identificador comparable contra la línea real del estado de
  // cuenta, sin importar que la línea misma SÍ traiga un RASTREO/REFERENCIA
  // válido (`tieneAuthReal` de abajo daría true para la línea y bloquearía el
  // fallback) -- mismo principio que las excepciones de depósito en efectivo
  // de BBVA/Banamex de abajo, generalizado acá a TODO movimiento de Azteca
  // (depósito o retiro), no solo depósitos en efectivo, porque la causa es
  // estructural al import de este banco, no a un tipo de transacción puntual.
  if (linea.banco === 'Azteca') return true;

  if (linea.banco === 'Banamex' && DEPOSITO_BANAMEX_RE.test(linea.concepto || '')) return true;

  // Santander "TRANSFERENCIA ENLACE" (bug real confirmado 2026-12 contra Mongo
  // real, sep-2026): ver TRANSFERENCIA_ENLACE_SANTANDER_RE en
  // bank-match.predicates.js para el detalle completo. A diferencia de Azteca,
  // el resto de Santander (SPEI/PAGO) SÍ tiene un identificador comparable
  // (FOLIO) tras el fix de derivarIdsSantander — por eso la excepción se acota
  // a este patrón de concepto, no a todo el banco.
  if (linea.banco === 'Santander' && TRANSFERENCIA_ENLACE_SANTANDER_RE.test(linea.concepto || '')) return true;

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

function _claveReferencia(referenciaNumerica, deposito, retiro) {
  const tipo = (deposito ?? 0) > 0 ? 'deposito' : 'retiro';
  const monto = tipo === 'deposito' ? (deposito ?? 0) : (retiro ?? 0);
  return `${referenciaNumerica}|${tipo}|${Math.round(monto * 100)}`;
}

// Helper COMPARTIDO de emparejamiento por niveles de distancia (extraído de
// Capa 1g, WARNING de legibilidad -- antes vivía duplicado inline en la rama
// "conteo desigual" de _aplicarFallbackReferenciaRecurrente; ahora también lo
// usa Capa 1h). Recibe dos listas de entradas YA ELEGIBLES de un mismo grupo
// (mismo criterio de agrupación decidido por el caller -- referencia+tipo+monto
// para 1g, tipo+monto para 1h) y las empareja por fecha más cercana dentro de
// `toleranciaDias`, sin adivinar nunca un empate:
//
//   - Conteo igual (lineas.length === candidatos.length): emparejado
//     POSICIONAL por fecha ascendente -- PERO (fix Tarea 1, antes esta rama no
//     chequeaba tolerancia en absoluto) cada par individual que exceda
//     `toleranciaDias` se EXCLUYE del resultado (ese par en particular no se
//     resuelve), aunque el resto del grupo sí cuadre y sí se resuelva.
//   - Conteo desigual: se arma el conjunto GLOBAL de pares (línea, candidato)
//     dentro de tolerancia, se agrupa por distancia EXACTA (de menor a mayor)
//     y en cada nivel solo se resuelve un par si SU línea y SU candidato son
//     únicos en ese nivel -- cualquier línea o candidato que aparezca más de
//     una vez en un nivel queda excluido de todos los niveles siguientes
//     (nunca se reintenta a una distancia peor). Mismo criterio CRITICAL ya
//     documentado en el caller original de esta lógica (ver git blame).
//
// `lineas`/`candidatos` pueden ser cualquier objeto siempre que `getFecha` les
// aplique y cada entrada sea una referencia única (se usan en Sets/Maps por
// identidad, no por valor) -- el caller es dueño de envolver sus propios datos
// para que `getFecha` sea una función única aplicable a ambas listas.
//
// @param {Array<object>} lineas
// @param {Array<object>} candidatos
// @param {number} toleranciaDias
// @param {(entrada:object) => Date} getFecha
// @returns {Array<{linea:object, cand:object}>} SOLO los pares resueltos.
function _emparejarPorNivelesDeDistancia(lineas, candidatos, toleranciaDias, getFecha) {
  const lineasOrdenadas = [...lineas].sort((a, b) => getFecha(a) - getFecha(b));
  const candsOrdenados = [...candidatos].sort((a, b) => getFecha(a) - getFecha(b));
  const resueltos = [];

  if (lineasOrdenadas.length === candsOrdenados.length) {
    lineasOrdenadas.forEach((linea, i) => {
      const cand = candsOrdenados[i];
      const diffDias = Math.abs(getFecha(linea).getTime() - getFecha(cand).getTime()) / (24 * 60 * 60 * 1000);
      if (diffDias <= toleranciaDias) resueltos.push({ linea, cand });
    });
    return resueltos;
  }

  const pares = [];
  for (const linea of lineasOrdenadas) {
    for (const cand of candsOrdenados) {
      const diffDias = Math.abs(getFecha(linea).getTime() - getFecha(cand).getTime()) / (24 * 60 * 60 * 1000);
      if (diffDias <= toleranciaDias) pares.push({ linea, cand, diffDias });
    }
  }

  const paresPorNivel = new Map(); // diffDias exacto -> [{linea, cand}]
  for (const par of pares) {
    if (!paresPorNivel.has(par.diffDias)) paresPorNivel.set(par.diffDias, []);
    paresPorNivel.get(par.diffDias).push(par);
  }
  const niveles = [...paresPorNivel.keys()].sort((a, b) => a - b);

  const lineasAsignadas = new Set();
  const lineasExcluidas = new Set();
  const candsAsignados = new Set();
  const candsExcluidos = new Set();

  for (const nivel of niveles) {
    const paresNivel = paresPorNivel.get(nivel).filter(
      ({ linea, cand }) => !lineasAsignadas.has(linea) && !lineasExcluidas.has(linea)
        && !candsAsignados.has(cand) && !candsExcluidos.has(cand),
    );
    if (paresNivel.length === 0) continue; // nadie disponible a esta distancia, probar la siguiente

    const countsPorLinea = new Map();
    const countsPorCand = new Map();
    for (const { linea, cand } of paresNivel) {
      countsPorLinea.set(linea, (countsPorLinea.get(linea) || 0) + 1);
      countsPorCand.set(cand, (countsPorCand.get(cand) || 0) + 1);
    }

    for (const { linea, cand } of paresNivel) {
      const lineaUnica = countsPorLinea.get(linea) === 1;
      const candUnico = countsPorCand.get(cand) === 1;
      if (lineaUnica && candUnico) {
        lineasAsignadas.add(linea);
        candsAsignados.add(cand);
        resueltos.push({ linea, cand });
      } else {
        if (!lineaUnica) lineasExcluidas.add(linea);
        if (!candUnico) candsExcluidos.add(cand);
      }
    }
  }

  return resueltos;
}

function _resolverLineaCapa1g({
  pos, linea, cand, lineasFinal, movUpdates, resumen, runId, now,
}) {
  const candId = String(cand._id);
  const { resultado, conciliado, diferencia } = _clasificarCandidato(cand);
  resumen.ambiguo--;
  resumen[resultado]++;
  lineasFinal[pos] = _snapshotLinea(linea, resultado, [cand._id], MATCH_LAYER.REFERENCIA_RECURRENTE, diferencia);
  movUpdates.set(candId, {
    estado: resultado, conciliado, conciliadoEn: conciliado ? now : null, runId, capa: MATCH_LAYER.REFERENCIA_RECURRENTE, diferencia, lineaIdx: [linea.idx],
  });
}

// ── Capa 1g (fallback "referencia numérica recurrente") ─────────────────────
//
// Caso real Banamex, octubre 2026 (diagnóstico confirmado contra Mongo real,
// Engram topic bugfix/dedup-banamex-referencia-recurrente): pagos recurrentes
// de un mismo pagador reutilizan la MISMA referenciaNumerica en depósitos de
// DÍAS DISTINTOS. Capa 1c (matchPorReferencia, bank-match.predicates.js)
// matchea por referencia+monto SIN ventana de fecha -- cuando 2+ líneas y/o
// 2+ candidatos comparten la misma referencia+tipo+monto, Pass 1-3 de arriba
// los deja a TODOS 'ambiguo' (cada línea reclama todos los candidatos del
// grupo y viceversa, ver Pass 2/Pass 3 más arriba). Capa 1f (fallback "orden
// del día") no puede rescatar este caso porque agrupa por DÍA calendario, y
// estos pagos caen en días distintos.
//
// Esta capa reintenta esos grupos que siguen 'ambiguo' tras Capa 1f,
// agrupando por (referenciaNumerica, tipo, monto) -- sin día -- y resolviendo
// por fecha vía el helper compartido _emparejarPorNivelesDeDistancia (ver su
// comentario de cabecera para el detalle de ambas ramas):
//   - Conteo igual (líneas === candidatos del grupo): emparejado posicional
//     por fecha ascendente, mismo criterio que Capa 1f pero por fecha en vez
//     de idx/folio -- fix Tarea 1 (antes NO chequeaba tolerancia en esta
//     rama): un par individual que exceda TOLERANCIA_DIAS_REFERENCIA_RECURRENTE
//     queda sin resolver (ese par en particular), aunque el resto del grupo
//     sí cuadre y sí se resuelva.
//   - Conteo desigual: niveles por distancia ascendente con empates excluidos
//     (ver helper). Solo resuelve si la diferencia cae dentro de
//     TOLERANCIA_DIAS_REFERENCIA_RECURRENTE Y no hay empate exacto contra otro
//     candidato a la misma distancia -- nunca se adivina.
// Un candidato no consumido (sin ganador, o descartado por empate/ventana)
// queda tal cual -- ya está marcado 'ambiguo' por Pass 3 (marcarAmbiguo), así
// que sigue disponible para revisión manual, no se toca ni se descarta.
//
// Solo puede actuar sobre líneas con resultado==='ambiguo' (no 'falta'): si
// una línea con referencia recurrente sigue en 'falta' acá es porque ningún
// candidato comparte su referencia+tipo+monto -- esta capa no tiene nada que
// resolver ahí.
function _aplicarFallbackReferenciaRecurrente({
  lineasProcesadas, lineasFinal, candidatos, movUpdates, resumen, runId, now,
}) {
  const candPorId = new Map(candidatos.map((cand) => [String(cand._id), cand]));

  const grupos = new Map(); // claveReferencia -> { lineas: [{pos, linea}], candIds: Set<string> }
  lineasProcesadas.forEach((linea, pos) => {
    if (!linea.dentroDeMes || !linea.fecha) return;
    if (lineasFinal[pos].resultado !== 'ambiguo') return;
    if (!linea.referenciaNumerica || linea.referenciaNumerica === '0') return;
    const candIds = lineasFinal[pos].movementIds;
    if (!candIds || candIds.length === 0) return;
    const key = _claveReferencia(linea.referenciaNumerica, linea.deposito, linea.retiro);
    if (!grupos.has(key)) grupos.set(key, { lineas: [], candIds: new Set() });
    const grupo = grupos.get(key);
    grupo.lineas.push({ pos, linea });
    // BLOCKER (revisión 4R): `movementIds` puede traer candidatos que llegaron
    // ahí por otra capa (matchSoft/matchCrossDate, que solo exigen mismo
    // monto, sin referenciaNumerica) -- sin este filtro, un candidato de
    // origen distinto se cuela al grupo de "referencia recurrente" y puede
    // terminar resuelto por fecha contra una línea con la que en realidad no
    // comparte referencia. `authMatch` es la misma normalización que usa
    // matchPorReferencia (Capa 1c) para ignorar ceros a la izquierda.
    candIds.forEach((id) => {
      const cand = candPorId.get(String(id));
      if (cand && authMatch(linea.referenciaNumerica, cand.referenciaNumerica)) {
        grupo.candIds.add(String(id));
      }
    });
  });

  for (const { lineas, candIds } of grupos.values()) {
    const candsDelGrupo = [...candIds]
      .map((id) => candPorId.get(id))
      .filter((cand) => cand && cand.fecha);
    if (candsDelGrupo.length === 0) continue;

    // Envuelve cada línea con su propia `fecha` a nivel superior (además de
    // `pos`/`linea` que ya trae del Map `grupos`) para que un único
    // `getFecha` sea aplicable por igual a líneas y candidatos en el helper
    // compartido (ver comentario de cabecera de _emparejarPorNivelesDeDistancia).
    const lineasConFecha = lineas.map(({ pos, linea }) => ({ pos, linea, fecha: linea.fecha }));

    const pares = _emparejarPorNivelesDeDistancia(
      lineasConFecha, candsDelGrupo, TOLERANCIA_DIAS_REFERENCIA_RECURRENTE, (entrada) => entrada.fecha,
    );

    for (const { linea: entrada, cand } of pares) {
      _resolverLineaCapa1g({
        pos: entrada.pos, linea: entrada.linea, cand, lineasFinal, movUpdates, resumen, runId, now,
      });
    }
  }
}

function _claveMonto(deposito, retiro) {
  const tipo = (deposito ?? 0) > 0 ? 'deposito' : 'retiro';
  const monto = tipo === 'deposito' ? (deposito ?? 0) : (retiro ?? 0);
  return `${tipo}|${Math.round(monto * 100)}`;
}

// Candidato elegible del lado Numo para Capa 1h: SIN referenciaNumerica real.
// A propósito NO exige el mismo regex de depósito que el lado línea (ver
// comentario de cabecera de _aplicarFallbackDepositoEfectivoSinReferencia más
// abajo para el porqué de esta asimetría) -- el concepto interno de Numo para
// estos movimientos (ej. "Abono por cobranza | Sucursal: 913 | Referencia
// Numérica: 0", "Depósito de efectivo | Sucursal: X") no sigue la nomenclatura
// del extracto bancario, así que exigirle el mismo patrón excluiría al
// candidato real que sí corresponde a la transacción. El filtro de TIPO
// (deposito > 0, _esDeposito) es aparte y se aplica en el caller -- esta
// función sigue siendo solo sobre referencia, no sobre tipo.
function _candidatoSinReferenciaReal(cand) {
  return !cand.referenciaNumerica || cand.referenciaNumerica === '0';
}

// Disponibilidad AMPLIADA para Capa 1h (fix del "hueco de frontera de mes",
// confirmado con 5 casos reales Banamex nov-2026: Numo registra el depósito
// el último día de un mes, el banco lo refleja 0-7 días después ya en el mes
// siguiente). Antes, el pool de Capa 1h se acotaba a `sobraCandidatos` (mes
// exacto de ESTA corrida) -- un candidato así nunca entraba al pool de
// NINGUNA corrida (ni la del mes de Numo, donde el banco todavía no lo tenía;
// ni la del mes del banco, donde el candidato ya había quedado fuera del
// filtro de mes exacto), aunque el dato existiera de los 2 lados. Un
// candidato está disponible para Capa 1h si: (a) nunca fue tocado por las
// Capas 1a-1g (no está en `movUpdates` -- pertenece a la ventana ampliada
// ±7d de `candidatos`, fuera del mes exacto de esta corrida), o (b) sí está
// pero sigue 'sobra' (dentro del mes exacto, sin reclamar todavía). Mismo
// criterio que YA aplican Capa 1f/1g más abajo (reciben `candidatos`
// completo, no uno acotado a "sobra") -- Capa 1h queda consistente con ese
// precedente ya establecido en este mismo archivo.
function _disponibleParaCapa1h(cand, movUpdates) {
  const prev = movUpdates.get(String(cand._id));
  return !prev || prev.estado === 'sobra';
}

// ── Capa 1h (fallback final "depósito en efectivo sin referencia real") ─────
//
// Diagnóstico real confirmado contra Mongo real (Banamex, octubre 2026): TODAS
// las líneas que terminan 'falta' tras Capas 1a-1g son depósitos en efectivo
// de sucursal sin referencia real (mismo criterio de elegibilidad que ya usa
// Capa 1f, _sinIdentificadorReal), y tienen match EXACTO de monto contra algún
// candidato que terminó 'sobra', con diferencia de fecha de 0 a 7 días (el
// banco registra el depósito 0-2 días después que Numo lo carga internamente
// -- validado con datos reales hasta 2 días, pero la ventana de negocio
// confirmada es 7 días, la MISMA que conciliacion-real.service.js ya usa para
// ampliar la query de Mongo -- CROSS_DATE_WINDOW_MS/CROSS_DATE_WINDOW_DIAS).
//
// Causa raíz (por qué ni 1f ni 1g rescatan este caso): Capa 1f agrupa por DÍA
// calendario exacto (cero tolerancia) -- un depósito con 1-2 días de
// diferencia nunca cae en el mismo bucket que 1f arma. Capa 1g tampoco aplica
// porque exige referencia compartida, y estos depósitos no tienen ninguna.
//
// FIX "hueco de frontera de mes" (confirmado con 5 casos reales Banamex
// nov-2026, gap real de 3 días cruzando de fin de mes a inicio del siguiente):
// la query a Mongo SÍ trae candidatos con ±7 días de margen (rangoAmpliado),
// pero el pool de ESTA capa se acotaba al MES EXACTO de la corrida (via
// `sobraCandidatos`, ver comentario de "Sobra" en calcularMatching) -- un
// candidato fuera de esa ventana nunca entraba al pool de ninguna corrida.
// Resuelto: el caller ahora pasa `candidatos` completo filtrado por
// `_disponibleParaCapa1h` en vez de `sobraCandidatos` acotado -- ver ese
// helper para el detalle. El agrupamiento/tolerancia de esta función no
// cambia, solo el universo de candidatos que recibe.
//
// Asimetría de elegibilidad (IMPORTANTE, confirmado contra datos reales antes
// de asumir una regla simétrica): el lado LÍNEA (banco) sí trae conceptos tipo
// "DEPOSITO EFECTIVO SUC...", "DEPOSITO DE SUC...", "DEPOSITO MIXTO..." que
// matchean DEPOSITO_BANAMEX_RE/DEPOSITO_EFECTIVO_RE -- por eso reusa
// _sinIdentificadorReal (mismo criterio exacto que ya usa Capa 1f) sin cambiar
// nada de esa función. El lado CANDIDATO (Numo, BankMovement propio) NO
// necesariamente matchea esa misma regex -- su nomenclatura interna es
// distinta ("Abono por cobranza | Sucursal: 913 | Referencia Numérica: 0"),
// así que su elegibilidad es más simple y DISTINTA: solo "sin referenciaNumerica
// real, no reclamado por ninguna capa previa" (_candidatoSinReferenciaReal) --
// "no reclamado" ya lo garantiza el caller al pasar solo candidatos 'sobra'.
//
// Corre como paso FINAL, sobre lo que terminó 'falta'/'sobra' tras TODAS las
// capas anteriores (1a-1g) -- a diferencia de 1f/1g, que actúan sobre
// 'ambiguo'. Por eso calcularMatching reordena el cómputo de "sobra" para que
// corra ANTES de esta capa (ver comentario en calcularMatching) -- de otro
// modo esta capa no tendría candidatos 'sobra' contra los que emparejar.
//
// SOLO DEPÓSITOS (fix CRITICAL, revisión 4R): esta capa existe únicamente para
// el caso diagnosticado de depósito en efectivo sin referencia real (100%
// depósitos en el caso real Banamex). Un RETIRO nunca debe participar: a
// diferencia de un depósito, un retiro resuelto por esta capa débil (solo
// tipo+monto+fecha cercana, sin ninguna referencia) queda `conciliado` sin
// chequeo de ERP en absoluto (`_clasificarCandidato` exime a los retiros de
// `erpDiferencia`/`identificado` -- ver su comentario de cabecera), así que un
// falso positivo de esta capa para un retiro nunca tendría red de seguridad
// posterior. Por eso ambos lados (línea y candidato) exigen explícitamente
// `deposito > 0`, sin importar lo que digan `_sinIdentificadorReal`/
// `_candidatoSinReferenciaReal` (ninguna de las dos distingue tipo).
//
// Agrupa por (tipo, monto) -- SIN día, a diferencia de Capa 1f -- con
// comparación EXACTA de monto (centavos redondeados, mismo criterio que ya
// usan _claveBucket/_claveReferencia en este archivo; no se inventa una
// tolerancia de monto nueva) y resuelve con el mismo helper de niveles de
// distancia que ya usa Capa 1g (_emparejarPorNivelesDeDistancia), con
// CROSS_DATE_WINDOW_DIAS (7 días) de tolerancia.
//
// Tope de pares por bucket (fix CRITICAL, revisión 4R): el agrupamiento por
// (tipo, monto) -- sin día ni referencia -- es la clave MÁS ANCHA de todo el
// pipeline; un mes de alto volumen con muchas líneas/candidatos compartiendo
// un monto redondo podría disparar el camino O(n×m) de
// _emparejarPorNivelesDeDistancia sin ningún límite, dentro de un worker con
// timeout de 60s y pool de solo 2 (conciliacion-matching-worker-pool.js) -- si
// se cuelga, no hay reintento ni registro de auditoría (el ConciliacionRealRun
// ni siquiera llega a crearse) y bloquea otras corridas en cola. 10,000 es
// generoso frente al patrón real observado (2-3 pares por bucket) pero sigue
// acotado: un bucket que lo exceda se SALTA por completo (ni se resuelve ni se
// adivina bajo presión) -- queda 'falta'/'sobra', mismo espíritu conservador
// que el resto del pipeline.
const MAX_PARES_CAPA_1H = 10_000;

function _esDeposito(entidad) {
  return (entidad.deposito ?? 0) > 0;
}

function _aplicarFallbackDepositoEfectivoSinReferencia({
  lineasProcesadas, lineasFinal, sobraCandidatos, movUpdates, resumen, runId, now,
}) {
  const faltaPorMonto = new Map(); // claveMonto -> [{pos, linea, fecha}]
  lineasProcesadas.forEach((linea, pos) => {
    if (!linea.dentroDeMes || !linea.fecha) return;
    if (lineasFinal[pos].resultado !== 'falta') return;
    if (!_esDeposito(linea)) return;
    if (!_sinIdentificadorReal(linea)) return;
    const key = _claveMonto(linea.deposito, linea.retiro);
    if (!faltaPorMonto.has(key)) faltaPorMonto.set(key, []);
    faltaPorMonto.get(key).push({ pos, linea, fecha: linea.fecha });
  });

  if (faltaPorMonto.size === 0) return new Set();

  const sobraPorMonto = new Map(); // claveMonto -> [cand, ...]
  for (const cand of sobraCandidatos) {
    if (!cand.fecha || !_esDeposito(cand) || !_candidatoSinReferenciaReal(cand)) continue;
    const key = _claveMonto(cand.deposito, cand.retiro);
    if (!faltaPorMonto.has(key)) continue; // nadie espera este monto
    if (!sobraPorMonto.has(key)) sobraPorMonto.set(key, []);
    sobraPorMonto.get(key).push(cand);
  }

  const consumidos = new Set(); // candId consumidos -- el caller los saca de sobraIds

  for (const [key, lineas] of faltaPorMonto) {
    const candsDelGrupo = sobraPorMonto.get(key);
    if (!candsDelGrupo || candsDelGrupo.length === 0) continue; // sin candidatos: 'falta' queda intacto
    if (lineas.length * candsDelGrupo.length > MAX_PARES_CAPA_1H) continue; // bucket demasiado grande: no adivinar bajo presión, se salta entero

    const pares = _emparejarPorNivelesDeDistancia(
      lineas, candsDelGrupo, CROSS_DATE_WINDOW_DIAS, (entrada) => entrada.fecha,
    );

    for (const { linea: entrada, cand } of pares) {
      const { pos, linea } = entrada;
      const candId = String(cand._id);
      // Fix "hueco de frontera de mes": un candidato de la ventana ampliada
      // (fuera del mes exacto de esta corrida) nunca se contó en
      // `resumen.sobra` -- solo descontar acá si SÍ estaba contado (estado
      // 'sobra' ya seteado antes de esta capa), para no dejar el contador
      // en negativo/incorrecto.
      const eraSobraDeEsteMes = movUpdates.get(candId)?.estado === 'sobra';
      const { resultado, conciliado, diferencia } = _clasificarCandidato(cand);
      resumen.falta--;
      if (eraSobraDeEsteMes) resumen.sobra--;
      resumen[resultado]++;
      lineasFinal[pos] = _snapshotLinea(linea, resultado, [cand._id], MATCH_LAYER.DEPOSITO_SIN_REFERENCIA, diferencia);
      movUpdates.set(candId, {
        estado: resultado, conciliado, conciliadoEn: conciliado ? now : null, runId, capa: MATCH_LAYER.DEPOSITO_SIN_REFERENCIA, diferencia, lineaIdx: [linea.idx],
      });
      consumidos.add(candId);
    }
  }

  return consumidos;
}

// ── Capa 1i (fallback final "nombre del ordenante", abonos interbancarios) ──
//
// Diagnóstico real confirmado contra Mongo real (Banamex, octubre 2026): 3
// líneas tipo "PAGO RECIBIDO DE ..." (abono interbancario, SPEI recibido de
// otro banco) quedan 'falta' tras Capas 1f/1g/1h. El banco SÍ imprime una
// referencia real (REF.<dígitos>, derivada por RE_REF_BANAMEX en
// bank-ids.js), pero esa referencia NUNCA coincide con la referenciaNumerica
// SINTÉTICA que Numo le asigna a su propio BankMovement para este tipo de
// abono ("Abono Interbancario | ... | Referencia Numérica: <día+1026>", o
// directamente `null`) -- son dos números sin relación entre sí. Por eso
// _sinIdentificadorReal() (que solo evalúa si la línea TIENE un identificador,
// no si ese identificador sirve para matchear del otro lado) la marca como
// "con identificador real" y la excluye de la elegibilidad de Capas 1f/1g/1h.
//
// Señal que SÍ coincide exacta en texto crudo en ambos lados (confirmado
// contra los 3 casos reales): el NOMBRE DEL ORDENANTE --
// nombreOrdenanteDeLinea/nombreOrdenanteDeCandidato (bank-match.predicates.js,
// ver su comentario de cabecera para el detalle completo de la heurística de
// cada lado, incluido el RIESGO HONESTO documentado ahí sobre el lado banco).
//
// Agrupa por (nombre normalizado, tipo, monto, DÍA CALENDARIO EXACTO --
// toleranciaDias=0, a diferencia de Capa 1h) porque un abono interbancario
// llega el MISMO día a ambos lados -- no hay el desfase de captura de 0-7
// días que sí tiene un depósito físico de efectivo en ventanilla (Capa 1h).
// Reusa _emparejarPorNivelesDeDistancia (en vez de un emparejador nuevo) para
// heredar su semántica de "nunca forzar un empate": si 2+ candidatos (o 2+
// líneas) comparten nombre+monto+día, ninguno se resuelve.
//
// Comparación EXACTA tras normalizar -- normalizarNombreOrdenante ya descarta
// (retorna null) un nombre de menos de 4 caracteres tras normalizar, así que
// esa clave nunca llega a formarse del lado que corresponda.
//
// FIX "candidato con 2 campos a la vez" (confirmado con 2 casos reales
// Banamex nov-2026, tras ampliar Capa 1h): el concepto síntético de Numo
// puede traer "Nombre del Emisor" Y "Referencia alfanumérica" simultáneamente,
// con textos DISTINTOS (ej. MEZCAL BENEVA: emisor="MEZCAL BENEVA SA DE CV",
// refAlfa="PAGO BENEVA" -- la línea del banco capturaba "PAGO BENEVA", no el
// nombre de la empresa). El indexado de candidatos ahora usa
// `nombresOrdenanteDeCandidato` (plural, bank-match.predicates.js) en vez de
// la variante singular que solo probaba el campo preferido -- ver su
// comentario de cabecera para el detalle completo.
function _claveNombreOrdenante(nombre, deposito, retiro, fecha) {
  const normalizado = normalizarNombreOrdenante(nombre);
  if (!normalizado) return null;
  const tipo = (deposito ?? 0) > 0 ? 'deposito' : 'retiro';
  const monto = tipo === 'deposito' ? (deposito ?? 0) : (retiro ?? 0);
  return `${normalizado}|${tipo}|${Math.round(monto * 100)}|${_claveDia(fecha)}`;
}

// SOLO DEPÓSITOS (mismo criterio que Capa 1h, ver su comentario de cabecera):
// un abono interbancario recibido es siempre un depósito; un retiro resuelto
// por esta capa débil (solo nombre+monto+día, sin ninguna referencia) quedaría
// `conciliado` sin chequeo de ERP (_clasificarCandidato exime a los retiros).
function _aplicarFallbackPorNombreOrdenante({
  lineasProcesadas, lineasFinal, sobraCandidatos, movUpdates, resumen, runId, now,
}) {
  const faltaPorClave = new Map(); // clave -> [{pos, linea, fecha}]
  lineasProcesadas.forEach((linea, pos) => {
    if (!linea.dentroDeMes || !linea.fecha) return;
    if (lineasFinal[pos].resultado !== 'falta') return;
    if (!_esDeposito(linea)) return;
    const nombre = nombreOrdenanteDeLinea(linea);
    if (!nombre) return;
    const key = _claveNombreOrdenante(nombre, linea.deposito, linea.retiro, linea.fecha);
    if (!key) return;
    if (!faltaPorClave.has(key)) faltaPorClave.set(key, []);
    faltaPorClave.get(key).push({ pos, linea, fecha: linea.fecha });
  });

  if (faltaPorClave.size === 0) return new Set();

  // Indexado por TODAS las claves del candidato (nombresOrdenanteDeCandidato,
  // plural -- fix real: un concepto puede traer "Nombre del Emisor" Y
  // "Referencia alfanumérica" a la vez con textos DISTINTOS, y el lado línea
  // puede coincidir con cualquiera de los 2, no solo con el preferido. Ver
  // comentario de cabecera de nombresOrdenanteDeCandidato en
  // bank-match.predicates.js para el diagnóstico completo con casos reales).
  const sobraPorClave = new Map(); // clave -> [cand, ...]
  for (const cand of sobraCandidatos) {
    if (!cand.fecha || !_esDeposito(cand)) continue;
    // Guard (fix real, caso PEDRO,GOMEZ/LUNA vs PEDRO GOMEZ LUNA): 2 nombres
    // RAW distintos del mismo candidato pueden normalizar a la MISMA clave
    // (normalizarNombreOrdenante quita comas/slashes/pipes) -- sin este guard,
    // el candidato se empujaba 2 VECES al mismo bucket, rompiendo la
    // cardinalidad 1:1 que espera _emparejarPorNivelesDeDistancia (lo volvía
    // "ambiguo" sin razón real, regresión real detectada por los tests).
    const keysYaIndexadas = new Set();
    for (const nombre of nombresOrdenanteDeCandidato(cand)) {
      const key = _claveNombreOrdenante(nombre, cand.deposito, cand.retiro, cand.fecha);
      if (!key || keysYaIndexadas.has(key)) continue;
      keysYaIndexadas.add(key);
      if (!faltaPorClave.has(key)) continue; // nadie espera esta clave
      if (!sobraPorClave.has(key)) sobraPorClave.set(key, []);
      sobraPorClave.get(key).push(cand);
    }
  }

  const consumidos = new Set(); // candId consumidos -- el caller los saca de sobraIds

  for (const [key, lineas] of faltaPorClave) {
    const candsDelGrupo = sobraPorClave.get(key);
    if (!candsDelGrupo || candsDelGrupo.length === 0) continue; // sin candidatos: 'falta' queda intacto

    // toleranciaDias=0: todas las entradas de un mismo `key` ya comparten el
    // mismo día calendario exacto (va codificado en la clave), así que
    // diffDias siempre da 0 para cualquier par -- el helper sigue sirviendo
    // para detectar/excluir empates (2+ líneas o 2+ candidatos de la misma
    // clave), no para tolerar distancia alguna.
    const pares = _emparejarPorNivelesDeDistancia(
      lineas, candsDelGrupo, 0, (entrada) => entrada.fecha,
    );

    for (const { linea: entrada, cand } of pares) {
      const { pos, linea } = entrada;
      const candId = String(cand._id);
      // Guard (fix del indexado plural de arriba): un mismo candidato puede
      // aparecer en 2 `key` distintas (una por cada nombre que trae su
      // concepto) -- si ya se resolvió por la primera, no reconsiderarlo bajo
      // la segunda (evitaría pisar su propio match con uno distinto/bogus).
      if (consumidos.has(candId)) continue;
      const { resultado, conciliado, diferencia } = _clasificarCandidato(cand);
      resumen.falta--;
      resumen.sobra--;
      resumen[resultado]++;
      lineasFinal[pos] = _snapshotLinea(linea, resultado, [cand._id], MATCH_LAYER.NOMBRE_ORDENANTE, diferencia);
      movUpdates.set(candId, {
        estado: resultado, conciliado, conciliadoEn: conciliado ? now : null, runId, capa: MATCH_LAYER.NOMBRE_ORDENANTE, diferencia, lineaIdx: [linea.idx],
      });
      consumidos.add(candId);
    }
  }

  return consumidos;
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

  // Pass 5 (Capa 1g, fallback "referencia numérica recurrente" — ver comentario
  // de cabecera de _aplicarFallbackReferenciaRecurrente para el diagnóstico
  // completo). Corre DESPUÉS de Capa 1f: solo puede resolver líneas que ya
  // quedaron 'ambiguo' (Pass 3) por compartir referencia+tipo+monto con 2+
  // candidatos en días distintos.
  _aplicarFallbackReferenciaRecurrente({
    lineasProcesadas, lineasFinal, candidatos, movUpdates, resumen, runId, now,
  });

  // "Sobra" (extra en Numo): candidatos DENTRO DEL MES EXACTO (no de la ventana
  // ampliada ±7d, que es solo para encontrar candidatos cross-date) que ninguna
  // línea reclamó. Los candidatos de la ventana ampliada que nadie tocó quedan
  // intactos — pertenecen a la corrida de OTRO banco+mes.
  //
  // REORDENAMIENTO (Capa 1h): este cómputo se movió de ser el último paso del
  // pipeline a correr ANTES de Capa 1h (ver _aplicarFallbackDepositoEfectivoSinReferencia
  // más abajo) — esa capa opera sobre 'falta'/'sobra' ya definitivos de TODAS
  // las capas anteriores (1a-1g), así que necesita que "sobra" ya esté
  // calculado para tener candidatos contra los que emparejar.
  let sobraIds = [];
  const sobraCandidatos = [];
  for (const cand of candidatos) {
    if (!(cand.fecha >= rangoMesDates.$gte && cand.fecha < rangoMesDates.$lt)) continue;
    const id = String(cand._id);
    if (movUpdates.has(id)) continue;
    // FIX bug real de sobreescritura cross-mes (confirmado con evidencia real,
    // 22 folios Banamex 31-oct liquidados 03-nov por SPEI de fin de semana):
    // la corrida de un mes NO reclama este candidato por sus propias líneas,
    // pero eso no prueba que esté huérfano -- puede ser que su contraparte real
    // esté en el PDF del mes VECINO (settlement lag de fin de semana/feriado
    // corre la fecha del estado de cuenta oficial a otro mes mientras `cand.fecha`
    // sigue siendo la fecha calendario original). Si OTRA corrida ya lo dejó en
    // un estado resuelto (conciliado/registrado/diferencia/ambiguo), esta corrida
    // no tiene autoridad para degradarlo a 'sobra' solo porque sus propias líneas
    // no lo mencionan -- se deja intacto (no se agrega a movUpdates, así que
    // conciliacion-real.service.js no lo toca al persistir).
    const estadoPrevio = cand.conciliacionReal?.estado;
    if (estadoPrevio && estadoPrevio !== 'sobra' && estadoPrevio !== 'falta') continue;
    sobraIds.push(cand._id);
    sobraCandidatos.push(cand);
    movUpdates.set(id, {
      estado: 'sobra', conciliado: false, conciliadoEn: null, runId, capa: null, diferencia: null, lineaIdx: [],
    });
  }
  resumen.sobra = sobraIds.length;

  // Pass 6 (Capa 1h, fallback final "depósito en efectivo sin referencia real"
  // — ver comentario de cabecera de _aplicarFallbackDepositoEfectivoSinReferencia
  // para el diagnóstico completo). Corre DESPUÉS de "sobra": resuelve pares
  // 'falta'/'sobra' restantes por (tipo, monto) exacto + fecha más cercana
  // dentro de CROSS_DATE_WINDOW_DIAS. Los candidatos que resuelve se sacan de
  // `sobraIds` (ya quedaron con su propio estado/capa en movUpdates).
  //
  // FIX "hueco de frontera de mes": el pool ya NO se acota a `sobraCandidatos`
  // (mes exacto) -- se amplía a TODO `candidatos` (incluye la ventana ±7d)
  // filtrado por `_disponibleParaCapa1h`, mismo precedente que ya usan Capa
  // 1f/1g más arriba (reciben `candidatos` completo). `sobraIds`/
  // `resumen.sobra` (acotados al mes exacto a propósito, para no duplicar el
  // mismo pendiente en 2 corridas de meses distintos) NO cambian su cómputo —
  // la función descuenta `resumen.sobra` solo cuando corresponde (ver su
  // comentario interno).
  const candidatosDisponiblesCapa1h = candidatos.filter((cand) => _disponibleParaCapa1h(cand, movUpdates));
  const consumidosPorCapa1h = _aplicarFallbackDepositoEfectivoSinReferencia({
    lineasProcesadas, lineasFinal, sobraCandidatos: candidatosDisponiblesCapa1h, movUpdates, resumen, runId, now,
  });
  if (consumidosPorCapa1h.size > 0) {
    sobraIds = sobraIds.filter((id) => !consumidosPorCapa1h.has(String(id)));
  }

  // Pass 7 (Capa 1i, fallback final "nombre del ordenante" -- ver comentario
  // de cabecera de _aplicarFallbackPorNombreOrdenante para el diagnóstico
  // completo). Corre DESPUÉS de Capa 1h, sobre lo que sigue 'falta'/'sobra' --
  // los candidatos que 1h ya consumió se excluyen explícitamente (ya tienen su
  // propio estado/capa en movUpdates, no deben ofrecerse de nuevo acá).
  const sobraCandidatosTrasCapa1h = consumidosPorCapa1h.size > 0
    ? sobraCandidatos.filter((cand) => !consumidosPorCapa1h.has(String(cand._id)))
    : sobraCandidatos;
  const consumidosPorCapa1i = _aplicarFallbackPorNombreOrdenante({
    lineasProcesadas, lineasFinal, sobraCandidatos: sobraCandidatosTrasCapa1h, movUpdates, resumen, runId, now,
  });
  if (consumidosPorCapa1i.size > 0) {
    sobraIds = sobraIds.filter((id) => !consumidosPorCapa1i.has(String(id)));
  }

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
  // Reusada en conciliacion-real.service.js#obtenerCruceConPolizas() -- los 3 casos
  // especiales (traspaso-interno, compensacion-interes-bancario, netpay-matching)
  // nunca tienen una CxC real que facturar, así que el downgrade "Fase B/pólizas" de
  // ese servicio necesita la misma noción que ya usa este archivo para mandarlos
  // directo a 'conciliado'.
  _esConciliadoDirectoPorFuenteEspecial,
  // Exportadas para testear la Capa 1f en aislamiento (WARNING de legibilidad,
  // revisión 4R) — no usadas por ningún caller de producción fuera de este archivo.
  _aplicarFallbackOrdenDia,
  _aplicarFallbackReferenciaRecurrente,
  _aplicarFallbackDepositoEfectivoSinReferencia,
  _aplicarFallbackPorNombreOrdenante,
  _emparejarPorNivelesDeDistancia,
  _sinIdentificadorReal,
  _snapshotLinea,
  MAX_PARES_CAPA_1H,
};
