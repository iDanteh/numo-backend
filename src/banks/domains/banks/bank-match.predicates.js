'use strict';

// Predicados puros de la cascada de dedup de bank.service.js#importFile()
// (Fase 1 del refactor de "Conciliación Bancaria contra Estado de Cuenta
// Real"). Extraídos VERBATIM donde aplica (comentarios y lógica originales
// preservados) + nuevas funciones por capa (matchPorAuth/matchPorReferencia/
// matchSoft/matchCrossDate) y el cascade unificado evaluarCandidato(),
// pensado para que el futuro orquestador de conciliación real (Fase 4,
// conciliacion-real.service.js) pueda reevaluar candidatos en memoria con la
// MISMA lógica de match que ya usa importFile(), sin acoplarse a sus efectos
// secundarios (inserts, Counter, enrichmentUpdates).
//
// bank.service.js sigue siendo dueño de sus propias queries a Mongo por capa
// (1a-1e) y de los efectos de enriquecimiento (`enrichmentUpdates`); este
// módulo solo decide SI dos movimientos (entrante vs existente/candidato)
// coinciden según cada capa. Cero cambio de comportamiento: ver
// bank.service.importFile*.test.js / bank.service.isBBVAPseudoAuth.test.js /
// bank.service.exportMovements.test.js para la línea base de paridad.

// ── Capa A: detección de pseudo-autorización BBVA ────────────────────────────

// BBVA exporta ciertos movimientos SPEI con el primer token tras '/' siendo una
// palabra clave genérica (BNET, REFBNTC, COMPENSACION) en lugar de un número
// real de autorización.  Estos valores NO son identificadores únicos y usarlos
// en dedup generaría falsos positivos entre movimientos distintos del mismo banco.
// COMPENSACION: aparece en MORA SPEI NORMABANXICO — múltiples transacciones
// distintas comparten este label; la dedup real la hace Layer 1d (saldo+concepto).
// `\*+\d+` (2026-07-30): cuenta/terminal enmascarada de "DEPOSITO EFECTIVO ... /
// ******1014 ..." — el parser (bank.parser.js) ya la limpia a `null` en la fuente para
// movimientos nuevos, pero este regex se mantiene igual como defensa adicional para
// movimientos YA importados antes del fix (con `numeroAutorizacion:'******1014'` guardado
// tal cual) que todavía puedan pasar por Capas 1c/2/dedup intra-lote.
// `REFBNTC\d*` (2026-12-02): "REFBNTC" ya cubría el token suelto, pero no el caso real
// donde viene pegado a dígitos, ej. "TRASPASO A TERCEROS / REFBNTC00500224 PAGO FACT 152
// BMRCASH". Confirmado contra BD: "REFBNTC00500224" se repite idéntico en 13 combinaciones
// auth+monto distintas de TRASPASO A TERCEROS / PAGO A TERCEROS / TRASPASO ENTRE CUENTAS
// PROPIAS a facturas y destinatarios distintos — es la referencia fija del servicio de
// banca en línea BMRCASH, no un folio por transacción. Sin este guard, Capa 1b del dedup
// (banco+numeroAutorizacion+monto, sin ventana de fecha) perdería una transferencia real
// el día que otra transferencia distinta, en otro mes, coincida en el monto exacto.
// bank-ids.js no tiene dependencias propias (confirmado: cero `require` en ese
// archivo), así que importarlo acá no introduce un ciclo.
const { CONCEPTO_FOLIO_FIJO_RE } = require('./bank-ids');

// `_norm` (cuentas-clientes/huella-ordenante.js): normalizador puro y sin I/O
// (cero `require` propio -- seguro de reusar acá, incluido dentro de un worker
// thread, ver cabecera de conciliacion-matching.pure.js) ya usado en Reportes ›
// Cuentas y clientes para este MISMO propósito (comparar el "Nombre del
// Emisor" de Banamex) -- reusado en vez de reinventar un normalizador nuevo
// para Capa 1i (ver _aplicarFallbackPorNombreOrdenante, conciliacion-matching.pure.js).
const { _norm } = require('../cuentas-clientes/huella-ordenante');

const BBVA_PSEUDO_AUTH_RE = /^(BNET|REFBNTC\d*|COMPENSACION|\*+\d+)$/i;

function isBBVAPseudoAuth(banco, auth) {
  if (banco !== 'BBVA' || !auth) return false;
  const trimmed = auth.trim();
  if (BBVA_PSEUDO_AUTH_RE.test(trimmed)) return true;
  // Validación positiva (2026-09-11, bug real: "COMP SPEI / COMP SPEI 085907..." y
  // "COMPENSACION POR RETRASO / COMP SPEI" hacían que bank.parser.js#parseBBVA
  // extrajera "COMP" — el primer token tras "/" — como numeroAutorizacion, al no ser
  // puramente numérico y caer en el fallback `numeroAutorizacion = firstToken`. Ese
  // token NO estaba cubierto por la lista de palabras clave de arriba, así que dos
  // compensaciones DISTINTAS del mismo día con el mismo monto colisionaban en Capa A
  // del dedup intra-lote (banco+auth+monto) — se perdían movimientos reales aunque
  // tuvieran saldo distinto. Un numeroAutorizacion real de BBVA siempre trae al menos
  // un dígito (folio/rastreo numérico o alfanumérico con dígitos); si el token no
  // tiene NINGÚN dígito es una palabra del concepto, no una autorización, sin importar
  // cuál sea exactamente — evita tener que seguir agregando casos sueltos a la lista
  // de arriba cada vez que aparezca una palabra genérica nueva. `\*+\d+` (cuenta
  // enmascarada) sí tiene dígitos y sigue cubierto solo por el regex explícito arriba.
  if (!/\d/.test(trimmed)) return true;
  // Validación positiva 2 (2026-12-15, auditoría de otros bugs similares tras el
  // fix de SICOCO/TPV/TARJETAS/FUNDACION): "TRANSFER BBVA 00742112 L / 29
  // 0142953528 MAB0101138L5 FACTURA ..." — el extractor genérico (primer token
  // tras '/') agarra "29", un fragmento de 1-2 dígitos (día/línea de corte) que
  // precede al verdadero número de rastreo de 10 dígitos. Confirmado contra toda
  // la base BBVA en producción: el mínimo real de un numeroAutorizacion genuino
  // es 4 dígitos (207 docs); CERO casos legítimos de 1-3 dígitos existen —
  // "29" es el único patrón de 1-2 dígitos en 37k+ documentos, repetido
  // idéntico en 72 docs a lo largo de 4 meses distintos. Mismo riesgo de
  // colisión en Capa 1b del dedup (banco+auth+monto, sin ventana de fecha) que
  // BMRCASH/SICOCO/TPV antes del fix de esos.
  if (/^\d{1,2}$/.test(trimmed)) return true;
  return false;
}

// Helper centralizado: true si `auth` es un identificador de autorización real
// (no vacío y no pseudo-auth BBVA). El patrón `auth && !isBBVAPseudoAuth(banco,
// auth)` se repetía inline en buildSoftEnrich(), matchPorReferencia(),
// matchSoft() y en bank.service.js#importFile() (Capas 1a/1c) — centralizado
// acá para evitar que una copia quede desincronizada de las demás (bug real de
// producción histórico por esta regla duplicada).
function tieneAuthReal(banco, auth) {
  return !!auth && !isBBVAPseudoAuth(banco, auth);
}

// Compara dos números de autorización ignorando ceros iniciales en los numéricos
// y usando coincidencia exacta para los alfanuméricos.
// Evita el bug de parseInt("ALPHA", 10) === NaN donde NaN !== NaN es siempre true,
// lo que haría que auth alfanuméricos nunca matchearan en Capa 2.
function authMatch(a, b) {
  if (!a || !b) return false;
  const aIsNum = /^\d+$/.test(a);
  const bIsNum = /^\d+$/.test(b);
  if (aIsNum && bIsNum) return parseInt(a, 10) === parseInt(b, 10);
  return a === b; // alfanumérico: comparar como string (ya normalizados por normalizeAuthNum)
}

// Construye el objeto $set de enriquecimiento para un soft-dup:
// solo propaga campos que el existente (cand) no tiene y el entrante (inc) sí.
// No sobreescribe valores ya presentes — evita regresiones accidentales.
function buildSoftEnrich(inc, cand) {
  const enrich = {};
  const existingAuthIsPseudo = isBBVAPseudoAuth(cand.banco, cand.numeroAutorizacion);
  if (
    tieneAuthReal(inc.banco, inc.numeroAutorizacion) &&
    (!cand.numeroAutorizacion || existingAuthIsPseudo)
  ) {
    enrich.numeroAutorizacion = inc.numeroAutorizacion;
  }
  if (inc.referenciaNumerica && !cand.referenciaNumerica) {
    enrich.referenciaNumerica = inc.referenciaNumerica;
  }
  return Object.keys(enrich).length > 0 ? enrich : null;
}

// BBVA exporta transferencias SPEI con el número de trazabilidad BNET dentro
// del concepto (ej. "PAGO / BNET 0476156782 ..."). Usado por Capa 1d
// (matchSoft) para dedup cuando el mismo movimiento aparece con/sin
// numeroAutorizacion delante del token BNET.
const BNET_RE = /\bBNET\s+0*(\d+)/i;

// BBVA exporta depósitos en efectivo de sucursal con una "Ref." (slip bancario
// de caja, ej. "DEPOSITO EN EFECTIVO | Ref. 297677") que el banco asigna él
// solo al procesar el depósito físico. Numo jamás puede conocer ese número al
// registrar el depósito (el cajero solo captura fecha+monto al momento de
// depositar en ventanilla), así que el BankMovement correspondiente NUNCA trae
// un referenciaNumerica comparable — a diferencia de otras "Ref." del estado de
// cuenta (BBVA MORA SPEI, Banamex) que sí son un identificador de transacción
// que ambos lados pueden llegar a tener. Confirmado contra un estado de cuenta
// BBVA real (Conciliacion-BBVA-2026-10-NoMatcheados.xlsx, octubre 2026):
// 386/386 depósitos en efectivo sin matchear tenían su gemelo exacto
// fecha+monto del lado Numo, bloqueados únicamente porque esta Ref. del banco
// los marcaba como "con identificador real" (_sinIdentificadorReal,
// conciliacion-matching.pure.js) e impedía que Capa 1f (fallback orden del
// día) los agrupara.
const DEPOSITO_EFECTIVO_RE = /\bDEPOSITO EN EFECTIVO\b/i;

// Banamex exporta depósitos en efectivo de sucursal con un "CAJA nnnn AUT
// nnnnnnnn" (ej. "DEPOSITO EFECTIVO SUC. OCOTLAN | ... | CAJA 0005 AUT
// 04940474") que el banco asigna él solo al procesar el depósito físico —
// mismo problema de fondo que DEPOSITO_EFECTIVO_RE de BBVA (ver comentario de
// arriba), pero con una diferencia importante: a diferencia de BBVA (donde el
// slip bancario cae en referenciaNumerica y numeroAutorizacion queda null),
// Banamex SÍ pobla numeroAutorizacion con ese AUT (derivarIdsBanamex,
// bank-ids.js), y es un valor numérico "real" que pasa tieneAuthReal() sin
// problema. Por eso _sinIdentificadorReal() debe chequear esta excepción
// ANTES del tieneAuthReal(numeroAutorizacion) genérico, no después como la de
// BBVA. Confirmado contra el estado de cuenta Banamex real de octubre 2026
// (PDF "10_2026 Banamex 6971.pdf" + Conciliacion-Banamex-2026-10-NoMatcheados.xlsx):
// el depósito "HORA 09:57 SUC 0753 | CAJA 0005 AUT 04940474 | $10,792.00" del
// banco es la misma transacción que el BankMovement de Numo con concepto
// "Depósito de efectivo | Sucursal: 753" (mismo monto, misma fecha, mismo
// código de sucursal "753"/"0753"), pero numeroAutorizacion guardado en Numo
// ("189543") no tiene ninguna relación con el AUT real del banco
// ("4940474") — el cajero jamás puede conocer de antemano el AUT que el
// banco le asignará al depósito. 134/169 líneas "Solo banco" de ese extracto
// (79%) tenían su gemelo exacto fecha+tipo+monto del lado Numo, y 165/169
// (97%) de los conceptos no-matcheados empiezan con "DEPOSITO".
const DEPOSITO_BANAMEX_RE = /^DEPOSITO\b/i;

// Santander "ABONO TRANSFERENCIA ENLACE" (bug real confirmado 2026-12 contra
// Mongo real, sep-2026: 25/90 líneas "Solo banco" no matcheadas): a diferencia
// del resto de Santander (SPEI/PAGO), donde numeroAutorizacion = FOLIO impreso
// en el PDF coincide EXACTO con lo que el import legado guardó en Mongo (ver
// derivarIdsSantander, bank-ids.js), el "Aut. Bancaria" que el import legado
// capturó para movimientos ENLACE es un número de 9-10 dígitos que NO puede
// reconstruirse desde el texto del PDF: contiene el FOLIO como substring en
// 25/25 casos reales confirmados (ej. FOLIO:5958470 ↔ Numo "2959584709"), pero
// con prefijo/sufijo variables (no es un patrón fijo de padding) — el PDF de
// Santander nunca imprime ese número completo para transferencias ENLACE, solo
// su propio FOLIO (columna embebida por santander.estado-cuenta.js). Mismo
// principio que DEPOSITO_BANAMEX_RE arriba: numeroAutorizacion de la línea SÍ
// pasa tieneAuthReal() (el FOLIO es un número real, no placeholder), así que
// esta excepción debe evaluarse ANTES del chequeo genérico.
const TRANSFERENCIA_ENLACE_SANTANDER_RE = /\bTRANSFERENCIA\s+ENLACE\b/i;

// ── Capa 1i: nombre del ordenante (abonos interbancarios Banamex) ───────────
//
// Diagnóstico real (Banamex, octubre 2026, ver cabecera de
// _aplicarFallbackPorNombreOrdenante en conciliacion-matching.pure.js para el
// detalle completo): un abono interbancario tipo "PAGO RECIBIDO DE ..." SÍ
// trae una referencia real del banco (REF.<dígitos>, vía RE_REF_BANAMEX en
// bank-ids.js), pero esa referencia nunca coincide con la referenciaNumerica
// SINTÉTICA que Numo le asigna a su propio BankMovement -- por eso
// _sinIdentificadorReal() (que solo evalúa si HAY un identificador, no si ESE
// identificador es útil para matchear) excluye a estas líneas de Capas
// 1f/1g/1h. El nombre del ordenante es la única señal que coincide en texto
// crudo de ambos lados.
//
// Lado línea (banco): el nombre queda ENTRE "REF.<dígitos>" y "| CAJA" -- NO
// entre "PAGO RECIBIDO DE" y "REF." (ese primer tramo trae ruido de
// truncamiento de línea del PDF, ej. "... SU" de "SUCURSAL", confirmado
// contra los 3 casos reales). Misma anatomía de concepto que ya usa
// RE_REF_BANAMEX/RE_AUT_BANAMEX (bank-ids.js) para derivar
// referenciaNumerica/numeroAutorizacion -- no es un layout nuevo.
//
// RIESGO HONESTO (documentado, no asumido en silencio): este patrón se
// confirmó solo contra 3 casos reales de un único tipo de concepto Banamex
// ("PAGO RECIBIDO DE ..."). Un abono interbancario con otra redacción puede no
// traer "REF.<dígitos> ... CAJA", y en ese caso esta función retorna `null` a
// propósito -- la línea sigue 'falta' sin adivinar, en vez de generalizar un
// regex de texto libre sin más casos reales confirmados.
// Grupo 1 captura el token de referencia completo (hasta el primer espacio)
// en vez de asumir `\d+` directo -- igual que RE_REF_BANAMEX (bank-ids.js),
// que valida `/^\d+$/.test(refMatch[1])` tras capturar con `\S+` en vez de
// `\d+`. Sin esto, un residuo no-numérico pegado a los dígitos sin espacio de
// separación (ej. "REF.123456A7PEDRO GOMEZ | CAJA ...") hacía que `\d+`
// cortara en "123456" y el resto ("A7PEDRO GOMEZ") quedara absorbido dentro
// del nombre capturado, en vez de ser rechazado como formato no reconocido.
const NOMBRE_ORDENANTE_BANAMEX_RE = /REF\.\s*(\S+)\s+(.+?)\s*\|\s*CAJA\b/i;

function nombreOrdenanteDeLinea(linea) {
  if (linea.banco !== 'Banamex') return null;
  const m = (linea.concepto || '').match(NOMBRE_ORDENANTE_BANAMEX_RE);
  if (!m) return null;
  // Mismo criterio que RE_REF_BANAMEX: si el token de referencia no es
  // puramente numérico, el formato no es el confirmado -- retornar null en
  // vez de adivinar (ver comentario de cabecera de esta sección).
  if (!/^\d+$/.test(m[1])) return null;
  return m[2];
}

// Lado candidato (Numo): concepto sintético "Abono Interbancario | ... |
// Referencia alfanumérica: <x> | Nombre del Emisor: <y>". Preferido "Nombre
// del Emisor:"; si Numo no lo pobló (caso real confirmado: depósito NESYU SA
// DE CV, sin este campo), fallback a "Referencia alfanumérica:" -- el mismo
// texto que el emisor, solo que bajo otra etiqueta.
function nombreOrdenanteDeCandidato(cand) {
  const concepto = cand.concepto || '';
  const emisor = concepto.match(/Nombre del Emisor:\s*([^|]+)/i);
  if (emisor) return emisor[1].trim();
  const refAlfa = concepto.match(/Referencia alfanumérica:\s*([^|]+)/i);
  return refAlfa ? refAlfa[1].trim() : null;
}

// Variante PLURAL de nombreOrdenanteDeCandidato, usada SOLO por Capa 1i
// (_aplicarFallbackPorNombreOrdenante en conciliacion-matching.pure.js) para
// indexar un candidato bajo TODAS sus claves posibles, no solo la preferida.
//
// Hallazgo real (Banamex nov-2026, 2 casos confirmados tras ampliar Capa 1h):
// el concepto síntético de Numo puede traer "Nombre del Emisor" Y "Referencia
// alfanumérica" A LA VEZ, con textos DISTINTOS entre sí (ej. "Nombre del
// Emisor: MEZCAL BENEVA SA DE CV" + "Referencia alfanumérica: PAGO BENEVA").
// El lado LÍNEA (nombreOrdenanteDeLinea) extrae lo que haya entre REF.<dígitos>
// y "| CAJA" en el concepto del banco -- en estos 2 casos, ese texto coincidía
// exacto con "Referencia alfanumérica", NO con "Nombre del Emisor" (que
// también estaba poblado). `nombreOrdenanteDeCandidato` (singular, arriba, con
// sus propios tests, sin tocar) SIEMPRE prefiere "Nombre del Emisor" cuando
// existe -- antes de este fix, eso descartaba la otra clave sin intentarla,
// dejando la línea 'falta' aunque el dato correlacionara perfecto del lado
// correcto. Devuelve un array (puede estar vacío, nunca con duplicados) con
// los nombres que el concepto trae -- el caller prueba con TODOS.
function nombresOrdenanteDeCandidato(cand) {
  const concepto = cand.concepto || '';
  const nombres = [];
  const emisor = concepto.match(/Nombre del Emisor:\s*([^|]+)/i);
  if (emisor) nombres.push(emisor[1].trim());
  const refAlfa = concepto.match(/Referencia alfanumérica:\s*([^|]+)/i);
  if (refAlfa) {
    const valor = refAlfa[1].trim();
    if (!nombres.includes(valor)) nombres.push(valor);
  }
  return nombres;
}

// Normaliza un nombre de ordenante para comparar AMBOS lados: mayúsculas, sin
// comas/slashes/pipes (artefacto del join ' | ' de líneas envueltas del PDF),
// acentos y espacios colapsados -- reusa `_norm` (ver arriba) en vez de un
// normalizador nuevo. Umbral mínimo de 4 caracteres (mismo criterio ya usado
// por huella-ordenante.js para su propia huella "emisor"): evita que un
// extracto vacío o residual agrupe por una clave casi vacía.
function normalizarNombreOrdenante(nombre) {
  const norm = _norm(String(nombre || '').replace(/\|/g, ' '));
  return norm.length >= 4 ? norm : null;
}

// Ventana máxima entre fecha de operación y fecha de valor en extractos
// bancarios. BBVA puede diferir 1-3 días hábiles; 7 días cubre cualquier caso
// real y evita que un movimiento del mismo saldo+monto en un período distinto
// se tome como dup. Usado por bank.service.js#importFile() (Capa 1e) para
// construir la ventana de búsqueda en Mongo — matchCrossDate() de abajo NO
// valida la ventana de fecha (eso ya lo filtró la query).
const CROSS_DATE_WINDOW_MS = 7 * 24 * 60 * 60 * 1000;

// Tolerancia de importe/saldo (±1 centavo) para evitar falsos negativos por
// punto flotante. Usada por montoIgual() (depósito y retiro) y por los
// chequeos de saldo exacto de matchSoft() (Capa 1d) y matchCrossDate() (Capa 1e).
const AMOUNT_TOLERANCE = 0.01;

// Umbral mínimo de texto compartido (prefijo/sufijo) para conceptoComparte()
// en Capa 1d (matchSoft). Exige 20 caracteres porque en esta capa SÍ puede
// haber otro movimiento distinto con el mismo saldo+importe (no hay ventana
// de fecha reducida de por medio) — un umbral alto reduce falsos positivos.
const CONCEPTO_MIN_LEN_SOFT = 20;

// Umbral mínimo de texto compartido (prefijo/sufijo) para conceptoComparte()
// en Capa 1e (matchCrossDate). Umbral menor que el de Capa 1d (20) para cubrir
// conceptos cortos pero descriptivos como "DEPOSITO EN EFECTIVO" (20 chars
// exactos) — aceptable acá porque 1e ya exige mismo saldo exacto y el caller
// (bank.service.js#importFile) ya acotó la ventana de fecha a ±7 días.
const CONCEPTO_MIN_LEN_CROSSDATE = 10;

// ── Helpers genéricos de comparación ─────────────────────────────────────────

/**
 * Compara el importe (depósito o retiro) de dos movimientos con tolerancia de
 * ±0.01 (1 centavo, evita falsos negativos por punto flotante).
 *
 * `permitirExistenteSinMonto` (usado por Capa 1b/matchPorAuth): acepta además
 * el caso en que el existente en BD no tiene importe (bug histórico de parseo
 * de "DEP EN EFECTIVO" de Banamex, donde el monto quedaba en la sub-fila
 * "Referencia alfanumérica") y el reimport sí lo trae — se acepta el match
 * para poder enriquecer el registro existente con el importe correcto.
 */
function montoIgual(a, b, { permitirExistenteSinMonto = false } = {}) {
  const base =
    (a.deposito != null && b.deposito != null && Math.abs(a.deposito - b.deposito) < AMOUNT_TOLERANCE) ||
    (a.retiro   != null && b.retiro   != null && Math.abs(a.retiro   - b.retiro  ) < AMOUNT_TOLERANCE);
  if (base) return true;
  if (
    permitirExistenteSinMonto &&
    b.deposito == null && b.retiro == null &&
    (a.deposito != null || a.retiro != null)
  ) {
    return true;
  }
  return false;
}

/**
 * Compara dos conceptos normalizados (espacios colapsados, trim, lowercase)
 * por prefijo o sufijo común de al menos `minLen` caracteres. Cubre:
 *   a) Prefijo común: un import trae el numeroAutorizacion incrustado y el
 *      otro no (ej. Banamex con/sin sub-filas).
 *   b) Sufijo común: BBVA exporta el mismo movimiento en formato largo
 *      "DEPOSITO EFECTIVO PRACTIC / ******1014 …" y formato corto
 *      "******1014 …" (sufijo exacto del largo tras " / ").
 */
function conceptoComparte(conceptoA, conceptoB, minLen) {
  const cA = (conceptoA || '').replace(/\s+/g, ' ').trim().toLowerCase();
  const cB = (conceptoB || '').replace(/\s+/g, ' ').trim().toLowerCase();
  const minL = Math.min(cA.length, cB.length);
  return minL >= minLen && (
    cA.substring(0, minL) === cB.substring(0, minL) ||  // (a) prefijo
    cA.endsWith(cB) || cB.endsWith(cA)                   // (b) sufijo
  );
}

// ── Capa 1b: dedup por numeroAutorizacion ────────────────────────────────────
// Si un movimiento con el mismo número de autorización ya existe en el mismo
// banco, se considera duplicado aunque el hash difiera (ej. fecha cambiada).
function matchPorAuth(inc, ex) {
  if (inc.banco !== ex.banco) return false;
  if (!authMatch(inc.numeroAutorizacion, ex.numeroAutorizacion)) return false;
  return montoIgual(inc, ex, { permitirExistenteSinMonto: true });
}

// ── Capa 1c: dedup por referenciaNumerica (Banamex y BBVA MORA SPEI) ────────
function matchPorReferencia(inc, ex) {
  if (inc.banco !== ex.banco) return false;
  if (!montoIgual(inc, ex)) return false;

  if (ex.referenciaNumerica && authMatch(inc.referenciaNumerica, ex.referenciaNumerica)) {
    // referenciaNumerica puede ser código de sucursal/ruta (no ID de transacción).
    // Si ambos lados tienen numeroAutorizacion real, debe coincidir; de lo contrario
    // dos transacciones distintas con misma ref+monto serían tratadas como duplicado.
    const incomingHasAuth = tieneAuthReal(inc.banco, inc.numeroAutorizacion);
    const existingHasAuth = tieneAuthReal(ex.banco, ex.numeroAutorizacion);
    if (incomingHasAuth && existingHasAuth) {
      return authMatch(inc.numeroAutorizacion, ex.numeroAutorizacion);
    }
    return true;
  }

  // Cruce específico BBVA (diagnóstico confirmado, no re-derivar): el import
  // histórico por Excel guardó el valor real de la columna "Ref." del estado
  // de cuenta en `numeroAutorizacion` (no en `referenciaNumerica`); el parser
  // PDF real (bbva.estado-cuenta.js) extrae ese mismo valor de "Ref." pero lo
  // coloca en `referenciaNumerica`. Sin este cruce, Capa 1c nunca matchea
  // estos pares (0% de hit-rate medido contra un estado de cuenta real).
  // `tieneAuthReal(ex.banco, ex.numeroAutorizacion)` evita cruzar contra una
  // pseudo-auth BBVA (ej. "BNET"/"REFBNTC..."), que no es un identificador
  // de transacción real.
  // `!ex.referenciaNumerica` (fix CRITICAL, revisión 4R): este cruce es SOLO
  // para `ex` LEGACY que nunca tuvo su propio campo "Ref." real. Sin este
  // guard, un `ex` que SÍ tiene su propia referenciaNumerica real (pero
  // DISTINTA de la de `inc`) igual matcheaba si su numeroAutorizacion
  // coincidía por casualidad con inc.referenciaNumerica -- falso positivo
  // real (dos transacciones distintas tratadas como duplicado/conciliado).
  // `!CONCEPTO_FOLIO_FIJO_RE.test(inc.concepto)` (fix real, octubre 2026): TPV/
  // SICOCO/TARJETAS/FUNDACION comparten un número de terminal/contrato FIJO,
  // IDÉNTICO en cada cargo de ese tipo — pasa el chequeo de "suficientes dígitos"
  // de tieneAuthReal (9 dígitos), pero NO es un identificador único de
  // transacción. Sin este guard, dos cargos realmente distintos del mismo
  // terminal/contrato (días distintos) que coinciden por casualidad en el monto
  // exacto (comisiones/IVA de centavos, rango angosto) cruzaban como si fueran
  // la misma transacción. Mismo criterio que ya usa _sinIdentificadorReal
  // (conciliacion-matching.pure.js) para excluir estos conceptos de Capa 1f.
  if (
    inc.banco === 'BBVA' &&
    inc.referenciaNumerica &&
    !ex.referenciaNumerica &&
    !CONCEPTO_FOLIO_FIJO_RE.test(inc.concepto || '') &&
    tieneAuthReal(ex.banco, ex.numeroAutorizacion) &&
    authMatch(inc.referenciaNumerica, ex.numeroAutorizacion)
  ) {
    return true;
  }

  return false;
}

// ── Capa 1d: soft dedup (mismo banco+fecha+importe + atajos de saldo/concepto) ─
// Catches cases where the same movement was imported previously with a slightly
// different concept (e.g. Banamex with/without authorization sub-rows).
// Retorna la variante que matcheó ('bnet'|'banamex-auth'|'bbva-saldo'|'concepto')
// o null si el candidato no es duplicado del entrante.
function matchSoft(inc, cand) {
  // 1. El importe debe coincidir exactamente (±0.01)
  if (!montoIgual(inc, cand)) return null;

  // 2a. BBVA: comparar número BNET incrustado en el concepto. El mismo
  // movimiento puede aparecer con o sin el número de autorización antes del
  // token BNET, y con saldos distintos si proviene de extractos de distintos
  // períodos. El número BNET es único por transferencia y es el identificador
  // estable para este caso.
  if (inc.banco === 'BBVA') {
    const bnetInc = ((inc.concepto  || '').match(BNET_RE) || [])[1];
    const bnetCnd = ((cand.concepto || '').match(BNET_RE) || [])[1];
    if (bnetInc && bnetCnd && bnetInc === bnetCnd) {
      // Guard: en formato "PAGO CUENTA DE TERCERO / {authNum} BNET {accountNum}",
      // el token tras BNET es el número de cuenta destino del beneficiario —
      // compartido entre múltiples pagos al mismo destinatario, NO un ID único
      // de transacción. Si ambos lados tienen auth real y distinto, el BNET es
      // cuenta destino; dejar pasar al chequeo de saldo que los distinguirá.
      //
      // `inc.referenciaNumerica` como identificador alterno del lado entrante
      // (bug real, octubre 2026, 3 pagos BNET distintos al mismo beneficiario,
      // mismo monto exacto, falsamente "ambiguos"): el parser PDF real
      // (bbva.estado-cuenta.js) NUNCA extrae numeroAutorizacion para este
      // concepto ("PAGO CUENTA DE TERCERO | BNET ... Ref. N" no tiene '/'), así
      // que incRealAuth era SIEMPRE false del lado PDF y este guard nunca podía
      // activarse para distinguir transacciones reales distintas — el Ref. real
      // (único por transacción) vive en `referenciaNumerica`, no en
      // `numeroAutorizacion`, exactamente el mismo cruce de campos que ya
      // reconoce matchPorReferencia (Capa 1c) para BBVA.
      const incIdent = tieneAuthReal(inc.banco, inc.numeroAutorizacion)
        ? inc.numeroAutorizacion
        : (tieneAuthReal(inc.banco, inc.referenciaNumerica) ? inc.referenciaNumerica : null);
      const incRealAuth = incIdent != null;
      const cndRealAuth = tieneAuthReal(cand.banco, cand.numeroAutorizacion);
      const authsDiffer = incRealAuth && cndRealAuth && !authMatch(incIdent, cand.numeroAutorizacion);
      if (!authsDiffer) return 'bnet';
      // authsDiffer=true → BNET es cuenta destino, no ID de transacción.
      // Continuar al chequeo de saldo.
    }
    // Si ninguno tiene número BNET, seguir con el check de saldo+concepto.
  }

  // 2b-bis. Banamex + saldo=null: deduplicar por auth+monto cuando el entrante
  // no trae saldo (archivos de terceros o re-exportaciones sin columna de saldo).
  if (inc.banco === 'Banamex' && inc.saldo == null) {
    if (
      tieneAuthReal(inc.banco, inc.numeroAutorizacion) &&
      cand.numeroAutorizacion &&
      authMatch(inc.numeroAutorizacion, cand.numeroAutorizacion)
    ) {
      return 'banamex-auth';
    }
    // saldo=null sin auth coincidente → no es posible determinar duplicado
    // por saldo; no evaluar el chequeo de saldo que siempre fallará (evita
    // conceptMatch falso con null-saldo).
    return null;
  }

  // 2b. El saldo debe coincidir exactamente (±0.01).
  const saldoOk = inc.saldo != null && cand.saldo != null && Math.abs(inc.saldo - cand.saldo) < AMOUNT_TOLERANCE;
  if (!saldoOk) return null;

  // BBVA: banco+fecha+monto+saldo iguales → mismo movimiento, sin verificar
  // concepto (BBVA exporta la misma transacción con textos completamente
  // distintos según el tipo de estado de cuenta descargado).
  if (inc.banco === 'BBVA') return 'bbva-saldo';

  // 3. El concepto debe compartir texto significativo.
  return conceptoComparte(inc.concepto, cand.concepto, CONCEPTO_MIN_LEN_SOFT) ? 'concepto' : null;
}

// ── Capa 1e: cross-date dedup (banco + saldo + importe, sin restricción de fecha) ─
// BBVA asigna fechas distintas al mismo depósito según el extracto descargado
// (fecha de operación vs fecha de valor). El saldo resultante en cuenta es
// idéntico en ambas versiones y, combinado con el importe y el concepto,
// identifica el movimiento de forma unívoca. Solo aplica a movimientos sin
// numeroAutorizacion ni referenciaNumerica (los que tienen identificador ya
// quedan cubiertos por Capas 1b/1c) — ese filtro de elegibilidad vive en el
// caller (bank.service.js#importFile), no acá.
function matchCrossDate(inc, ex) {
  if (inc.banco !== ex.banco) return false;
  const saldoMatch = Math.abs(inc.saldo - ex.saldo) < AMOUNT_TOLERANCE;
  if (!saldoMatch) return false;
  if (!montoIgual(inc, ex)) return false;
  // BBVA cross-date: saldo+monto suficiente sin verificar concepto (misma
  // lógica que Capa 1d — BBVA usa formatos de texto incompatibles).
  if (inc.banco === 'BBVA') return true;
  // Concepto: prefijo o sufijo común.
  return conceptoComparte(inc.concepto, ex.concepto, CONCEPTO_MIN_LEN_CROSSDATE);
}

// ── Cascade unificado (Fase 4: orquestador de Conciliación Real) ───────────

// Códigos de capa que retorna evaluarCandidato(), nombrados según el orden de
// evaluación de la cascada (1a-1e) ya documentado arriba de cada función.
const MATCH_LAYER = {
  HASH:       '1a', // hash idéntico
  AUTH:       '1b', // matchPorAuth (numeroAutorizacion)
  REFERENCIA: '1c', // matchPorReferencia (referenciaNumerica)
  SOFT:       '1d', // matchSoft (saldo/concepto/BNET)
  CROSS_DATE: '1e', // matchCrossDate (saldo+monto sin ventana de fecha)
  ORDEN_DIA:  '1f', // fallback: emparejado por día+tipo+monto+orden (conciliacion-matching.pure.js)
  REFERENCIA_RECURRENTE: '1g', // fallback: referencia+tipo+monto recurrente, emparejado por fecha más cercana (conciliacion-matching.pure.js)
  DEPOSITO_SIN_REFERENCIA: '1h', // fallback final: falta/sobra sin referencia real, mismo tipo+monto, emparejado por fecha más cercana (conciliacion-matching.pure.js)
  NOMBRE_ORDENANTE: '1i', // fallback final: abonos interbancarios Banamex, mismo nombre de ordenante+tipo+monto+día exacto (conciliacion-matching.pure.js)
};

/**
 * Evalúa una línea de estado de cuenta real contra un candidato (BankMovement)
 * en orden de capas 1a-1e y retorna la primera que coincide, o null si
 * ninguna capa matchea. Reutiliza los mismos predicados puros de arriba.
 *
 * NO usado por importFile() (que ya resuelve cada capa contra su propio lote
 * de candidatos vía queries independientes, con su propio filtro de
 * elegibilidad por capa) — pensado para el matching en memoria de un solo
 * query de conciliacion-real.service.js (Fase 4), donde cada línea se evalúa
 * contra todos los candidatos de banco+mes±7d de una sola vez.
 */
function evaluarCandidato(linea, cand) {
  // 1a: hash idéntico (mismo criterio de dedup exacto que usa importFile()
  // antes de reservar secuenciales).
  if (linea.hash && cand.hash && linea.hash === cand.hash) return MATCH_LAYER.HASH;

  if (
    linea.numeroAutorizacion &&
    !isBBVAPseudoAuth(linea.banco, linea.numeroAutorizacion) &&
    matchPorAuth(linea, cand)
  ) return MATCH_LAYER.AUTH;

  if (
    linea.referenciaNumerica &&
    linea.referenciaNumerica !== '0' &&
    matchPorReferencia(linea, cand)
  ) return MATCH_LAYER.REFERENCIA;

  if (matchSoft(linea, cand)) return MATCH_LAYER.SOFT;

  if (
    !linea.numeroAutorizacion &&
    !linea.referenciaNumerica &&
    linea.saldo != null &&
    (linea.deposito != null || linea.retiro != null) &&
    matchCrossDate(linea, cand)
  ) return MATCH_LAYER.CROSS_DATE;

  return null;
}

module.exports = {
  BBVA_PSEUDO_AUTH_RE,
  BNET_RE,
  DEPOSITO_EFECTIVO_RE,
  DEPOSITO_BANAMEX_RE,
  TRANSFERENCIA_ENLACE_SANTANDER_RE,
  NOMBRE_ORDENANTE_BANAMEX_RE,
  nombreOrdenanteDeLinea,
  nombreOrdenanteDeCandidato,
  nombresOrdenanteDeCandidato,
  normalizarNombreOrdenante,
  CROSS_DATE_WINDOW_MS,
  AMOUNT_TOLERANCE,
  CONCEPTO_MIN_LEN_SOFT,
  CONCEPTO_MIN_LEN_CROSSDATE,
  MATCH_LAYER,
  isBBVAPseudoAuth,
  authMatch,
  tieneAuthReal,
  buildSoftEnrich,
  montoIgual,
  conceptoComparte,
  matchPorAuth,
  matchPorReferencia,
  matchSoft,
  matchCrossDate,
  evaluarCandidato,
};
