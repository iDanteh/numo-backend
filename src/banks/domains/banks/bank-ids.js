'use strict';

// bank-ids.js — Extracción pura de identificadores (No. de Autorización /
// Referencia numérica) desde el campo `concepto` de un movimiento BBVA.
//
// Refactor puro (Fase 3, PR3a, sdd/conciliacion-bancaria-estado-cuenta-real):
// este módulo mueve VERBATIM la lógica que antes vivía inline dentro de
// bank.parser.js#parseBBVA (comentarios y regexes originales preservados tal
// cual) para que el futuro parser de PDF (Fase 3c, bbva.estado-cuenta.js)
// pueda reusar las MISMAS guardas sin duplicar código. parseBBVA ahora llama
// a derivarIdsBBVA()/normalizeAuthNum() en vez de tener la lógica en línea —
// cero cambio de comportamiento, ver bank.parser.test.js para la paridad.

// ── Normalización de número de autorización ───────────────────────────────────
// Elimina ceros a la izquierda para que "00199480" y "199480" sean equivalentes.
// Se aplica en todos los parsers al asignar numeroAutorizacion.
function normalizeAuthNum(val) {
  if (!val) return null;
  // Strip apóstrofes iniciales (prefijo de texto de Excel: "'000000337041" → "000000337041")
  const s = String(val).trim().replace(/^'+/, '');
  if (!s) return null;
  // Strip ceros iniciales: "00199480" → "199480"
  return s.replace(/^0+(?=\d)/, '') || s;
}

/**
 * Deriva numeroAutorizacion y referenciaNumerica de un concepto BBVA.
 *
 * Extracción VERBATIM de la lógica que antes vivía inline en
 * bank.parser.js#parseBBVA (ver ese historial de comentarios/casos reales
 * para el detalle de cada guard).
 *
 * @param {string} concepto
 * @returns {{ numeroAutorizacion: string|null, referenciaNumerica: string|null }}
 */
// Familia de conceptos BBVA donde el token tras '/' es un folio de
// contrato/programa/terminal FIJO, compartido entre transacciones DISTINTAS —
// nunca un identificador de transacción real. Nombradas como constantes (en vez
// de regex inline como antes) para poder derivar CONCEPTO_FOLIO_FIJO_RE de las
// mismas fuentes sin duplicar los patrones a mano: conciliacion-matching.pure.js
// necesita el MISMO criterio para decidir elegibilidad de Capa 1f (ver ahí,
// _sinIdentificadorReal) sobre referenciaNumerica, un campo que bbva.estado-cuenta.js
// parsea de forma INDEPENDIENTE del "Ref." propio del PDF (RE_REF) y que NUNCA pasa
// por estas guardas — sin esto, un token como "175092773" (terminal TPV) o "500224"
// (contrato SICOCO) sigue bloqueando el fallback aunque numeroAutorizacion ya salga
// null correctamente. Mantenerlas como una sola fuente evita que una guarda nueva
// agregada acá quede desincronizada de CONCEPTO_FOLIO_FIJO_RE (bug real histórico de
// este tipo, ver tieneAuthReal en bank-match.predicates.js).
const FUNDACION_BBVA_MEXIC_RE = /\bFUNDACION\s+BBVA\s+MEXIC/i;
const TERMINALES_PUNTO_DE_VENTA_RE = /\bTERMINALES\s+PUNTO\s+DE\s+VENTA\b/i;
const SICOCO_RE = /\bSICOCO\b/i;
const TARJETAS_BANCARIAS_RE = /\bTARJETAS\s+BANCARIAS\b|\bCONTRATO\s+RECEPCION\s+TARJETAS\b/i;

const CONCEPTO_FOLIO_FIJO_RE = new RegExp(
  [FUNDACION_BBVA_MEXIC_RE, TERMINALES_PUNTO_DE_VENTA_RE, SICOCO_RE, TARJETAS_BANCARIAS_RE]
    .map((re) => re.source)
    .join('|'),
  'i',
);

function derivarIdsBBVA(concepto) {
  // Extraer autorización: primer bloque numérico después del '/'
  // Se toma solo la parte numérica inicial del token para evitar que
  // valores como "04711358/7607235" (sin espacio) se almacenen como
  // un único token compuesto que nunca coincide al normalizar.
  let numeroAutorizacion = null;
  const slashIdx = concepto.indexOf('/');
  if (slashIdx !== -1) {
    const afterSlash = concepto.substring(slashIdx + 1).trim();
    const firstToken = afterSlash.split(/\s+/)[0];
    if (firstToken) {
      const numMatch = firstToken.match(/^(\d+)/);
      numeroAutorizacion = numMatch ? numMatch[1] : firstToken;
    }
  }

  // Fallback: "CH-{número}" → cheques pagados en extracto resumido BBVA.
  // "CH-0003264 0109031014" no contiene '/' por lo que el bloque anterior
  // no extrae nada.  Extraer el número del prefijo "CH-" produce auth "3264",
  // que coincide con el auth "3264" de "CHEQUE PAGADO NO. . / 0003264 ..."
  // y permite que Capa 1b los deduplique correctamente.
  if (!numeroAutorizacion) {
    const chMatch = concepto.match(/\bCH-0*(\d+)/i);
    if (chMatch) numeroAutorizacion = chMatch[1];
  }

  // Caso real 2026-07-30: "DEPOSITO EFECTIVO PRACTIC / ******1014 MATELECTRICO 4908
  // FOLIO:0097" — el bloque justo después del '/' NO es una autorización bancaria, es el
  // número de cuenta/terminal ENMASCARADO (identifica la caja donde se hizo el depósito en
  // efectivo, no la transacción — se repite igual en TODOS los depósitos de esa terminal,
  // aunque sean de folios distintos). El fallback de arriba (^(\d+)) nunca matcheaba esto
  // porque el token empieza con '*', así que quedaba el token completo con asteriscos. Sin
  // este guard, 8 depósitos reales del mismo día con el mismo monto colisionaban en el
  // dedup intra-lote (Capa A: banco+auth+monto, ver bank.service.js) porque compartían el
  // mismo "auth" falso — se perdían 6 de 8 depósitos genuinos. No hay autorización bancaria
  // real en un depósito en efectivo, así que null es más honesto que guardar la cuenta
  // enmascarada como si fuera una.
  if (numeroAutorizacion && /^\*+\d+$/.test(numeroAutorizacion)) {
    numeroAutorizacion = null;
  }

  // Caso real 2026-10-02: "FUNDACION BBVA MEXIC08323 / FBB921214 9F3 0000034984..."
  // — débito periódico (programa de redondeo/donación de BBVA). El token tras '/'
  // ("FBB921214") NO es un identificador de transacción: es un código de programa
  // FIJO que se repite IDÉNTICO en cada cargo recurrente (confirmado: mismo token en
  // cargos de marzo y 3 cargos distintos el mismo día de junio, con montos y saldos
  // distintos). Sin este guard, Capa 1b del dedup (bank.service.js, por
  // numeroAutorizacion+monto, SIN ventana de fecha) trataba cada cargo nuevo como
  // reimport de uno viejo con el mismo monto — se perdió un retiro real de $4000 el
  // 2026-10-01 porque ya existía un cargo de $4000 con el mismo token en junio. Mismo
  // guard que el de cuenta enmascarada de arriba: null es más honesto que un "auth"
  // que en realidad es un código de programa compartido entre transacciones distintas.
  if (FUNDACION_BBVA_MEXIC_RE.test(concepto)) {
    numeroAutorizacion = null;
  }

  // Caso real 2026-10-19: "APLI TASA DE DES CREDITO / 175092781 TERMINALES PUNTO DE
  // VENTA" e "IVA TASA DE DESC CREDITO / 175092773 TERMINALES PUNTO DE VENTA" — comisiones,
  // IVA y ventas de terminal punto de venta (TPV). El token tras '/' NO es un folio de
  // transacción: es un número de terminal/lote que puede repetirse junto con el mismo monto
  // en registros de otras fechas. Sin este guard, Capa 1b del dedup (bank.service.js, por
  // numeroAutorizacion+monto, SIN ventana de fecha) reportó 6 movimientos reales de un mismo
  // archivo como "ya existían" y ninguno se insertó, aunque no estaban en la base. Mismo
  // guard que los de arriba: null es más honesto que un "auth" que en realidad identifica
  // la terminal, no la transacción.
  if (TERMINALES_PUNTO_DE_VENTA_RE.test(concepto)) {
    numeroAutorizacion = null;
  }

  // Caso real 2026-12-02: "COM SERV BBVA NET CAS / 00500224 SICOCO NOV 2026" e
  // "IVA COM SERVICIOS BNTC / 00500224 SICOCO NOV 2026" — comisiones mensuales del
  // servicio SICOCO. El token tras '/' ("00500224") NO es un folio de transacción:
  // es el número de contrato/cliente del servicio, FIJO para todos los cargos
  // mensuales (confirmado contra BD: mismo token en cargos de dic-2025, mar, may,
  // jun, jul, ago y sep 2026, con los dos cargos recurrentes de monto IDÉNTICO
  // cada mes: $830 y $132.80). Sin este guard, Capa 1b del dedup (bank.service.js,
  // por numeroAutorizacion+monto, SIN ventana de fecha) comparó el cargo de
  // noviembre contra el de un mes anterior con el mismo monto y lo descartó como
  // "ya existía" — se perdieron 2 movimientos reales. Mismo guard que los de
  // arriba: null es más honesto que un "auth" que en realidad identifica el
  // contrato, no la transacción.
  if (SICOCO_RE.test(concepto)) {
    numeroAutorizacion = null;
  }

  // Caso real 2026-12-02: "PENA BAJA FACTURACION / 005092781 TARJETAS BANCARIAS
  // (TPV) MES ANTERIOR" y "CONTRATACI-AFI COMER FIS / 005092781 CONTRATO RECEPCION
  // TARJETAS BANCARIAS" — comisiones del contrato de recepción de tarjetas (TPV).
  // El token tras '/' ("005092781") es el número de contrato, no de transacción
  // (confirmado contra BD: mismo token repetido en cargos del mismo contrato).
  // Mismo riesgo de falso positivo en Capa 1b que el guard de SICOCO de arriba.
  if (TARJETAS_BANCARIAS_RE.test(concepto)) {
    numeroAutorizacion = null;
  }

  // Caso real 2026-12-14: "DEPOSITO EN EFECTIVO | Ref. 297677 | Estado de Cuenta |
  // CENTRALIZADORA DEBITO EMPR C I | PAGINA 11 / 244 | No. Cuenta 0109031014 | No.
  // Cliente B7022027" — bbva.estado-cuenta.js concatena este bloque de pie de página
  // al concepto de la PRIMERA línea de cada página nueva (el concepto se mantiene a
  // través de saltos de página, ver cabecera de ese archivo). El '/' de "PAGINA N /
  // 244" puede ser el ÚNICO '/' del concepto, así que la extracción genérica de
  // arriba capturaba "244" (total de páginas de TODO el estado de cuenta, idéntico en
  // cualquier línea del documento) como si fuera un número de autorización real. Se
  // compara contra el denominador de "PAGINA N / M" (no solo la presencia del texto)
  // para no anular un numeroAutorizacion real que haya aparecido ANTES en el mismo
  // concepto (si el primer '/' es uno real, la extracción de arriba ya lo capturó a
  // él, no a "244", y la igualdad de abajo no se cumple). Confirmado contra un estado
  // de cuenta BBVA real de 244 páginas (octubre 2026): 22 depósitos en efectivo
  // distintos, cada uno primera línea de una página nueva, compartían el mismo
  // numeroAutorizacion="244" — bloqueaba Capa 1f (fallback orden del día,
  // conciliacion-matching.pure.js) para los 22.
  const paginaMatch = concepto.match(/\bPAGINA\s+\d+\s*\/\s*(\d+)\b/i);
  if (paginaMatch && numeroAutorizacion === paginaMatch[1]) {
    numeroAutorizacion = null;
  }

  // Extraer clave de rastreo SPEI para MORA SPEI NORMABANXICO.
  // BBVA incrusta el ID único de la transacción tras "COMPENSACION DE ":
  //   "MORA SPEI NORMABANXICO / COMPENSACION DE 8846APR1202605085280762645"
  // Ese token (alfanumérico, ≥10 chars) es estable entre exportaciones y
  // permite deduplicar en Layer 1c aunque el hash difiera por whitespace.
  let referenciaNumerica = null;
  const moraSpeiMatch = concepto.match(/\bCOMPENSACION\s+DE\s+([A-Z0-9]{10,})/i);
  if (moraSpeiMatch) {
    referenciaNumerica = moraSpeiMatch[1];
  }

  // Folio real del depósito en efectivo — "FOLIO:0097" en el mismo concepto de arriba. Es
  // el identificador único de la transacción (a diferencia de la cuenta enmascarada del
  // bloque anterior, que se repite entre depósitos distintos de la misma terminal). Mismo
  // campo/patrón que usa moraSpeiMatch arriba, para no inventar uno nuevo.
  if (!referenciaNumerica) {
    const folioMatch = concepto.match(/\bFOLIO:\s*(\d+)/i);
    if (folioMatch) referenciaNumerica = folioMatch[1];
  }

  return { numeroAutorizacion, referenciaNumerica };
}

// ── Banamex (Fase 3, PR3d) ───────────────────────────────────────────────────
// A diferencia de BBVA (sin campo "Ref." propio, identificadores inferidos de
// patrones heterogéneos en el concepto), el estado de cuenta real de Banamex
// SIEMPRE imprime los 2 campos de forma explícita y directa por movimiento
// (verificación empírica contra PDF real, 2026-12-09, confirmado por el
// usuario antes de implementar banamex.estado-cuenta.js):
//   - `CAJA nnnn AUT nnnnnnnn` -> numeroAutorizacion (AUT, 8 dígitos, SIEMPRE
//     numérico en la muestra real: 1762/1762 líneas coinciden con este patrón
//     exacto; "00000000" es el valor MÁS FRECUENTE, 1599/1762 — todo-ceros).
//   - `REF.nnnnnnn` -> referenciaNumerica (7, 10 o 12 dígitos en la muestra
//     real, SIEMPRE numérico — a diferencia del "Ref. COMP SPEI" no numérico
//     que sí existe en BBVA, Banamex no presentó ningún caso no numérico en
//     1595 ocurrencias reales; se mantiene el chequeo defensivo de todos
//     modos, por si un estado de cuenta futuro rompe este patrón).
// design.md D.2 punto 4 ("Banamex: AUT -> numeroAutorizacion, REF. ->
// referenciaNumerica. All-zeros normalizes to null, as in buildBanamex") —
// por eso, igual que el `referenciaNumerica` de BBVA más abajo en este mismo
// archivo, ambos campos aplican el chequeo extra `=== '0' ? null : valor`
// tras `normalizeAuthNum` (normalizeAuthNum por sí sola reduce "00000000" a
// "0", NUNCA a null directamente — ver sus tests).
const RE_AUT_BANAMEX = /\bCAJA\s+\d{4}\s+AUT\s+(\d+)\b/i;
const RE_REF_BANAMEX = /\bREF\.\s*(\S+)/i;

/**
 * Deriva numeroAutorizacion y referenciaNumerica de un concepto Banamex
 * (ya armado por banamex.estado-cuenta.js uniendo las líneas de continuación
 * con ' | '). Extracción directa, sin las guardas heurísticas de BBVA: el PDF
 * de Banamex imprime ambos campos de forma estructurada y sin ambigüedad.
 *
 * @param {string} concepto
 * @returns {{ numeroAutorizacion: string|null, referenciaNumerica: string|null }}
 */
function derivarIdsBanamex(concepto) {
  let numeroAutorizacion = null;
  const autMatch = concepto.match(RE_AUT_BANAMEX);
  if (autMatch) {
    const normalizada = normalizeAuthNum(autMatch[1]);
    numeroAutorizacion = normalizada === '0' ? null : normalizada;
  }

  let referenciaNumerica = null;
  const refMatch = concepto.match(RE_REF_BANAMEX);
  if (refMatch && /^\d+$/.test(refMatch[1])) {
    const normalizada = normalizeAuthNum(refMatch[1]);
    referenciaNumerica = normalizada === '0' ? null : normalizada;
  }
  // No numérico (nunca observado en la muestra real, pero defensivo igual que
  // BBVA) -> queda null.

  return { numeroAutorizacion, referenciaNumerica };
}

// ── Azteca (Fase 3, construcción PR3g, sdd/conciliacion-bancaria-estado-cuenta-real) ──
// Verificación empírica contra 3 PDFs reales (ago/sep/oct-2026, 31-33 páginas c/u)
// ANTES de escribir este código: a diferencia de Banamex (AUT/REF siempre
// numéricos), Azteca imprime un campo "RASTREO:" ALFANUMÉRICO (clave de rastreo
// SPEI real, ej. "CPO170713791151", "2608310909271813178H") — nunca se le aplica
// normalizeAuthNum (asume numérico, podría corromper un valor alfanumérico real).
// "REFERENCIA:" sí es numérica cuando viene poblada, pero puede venir PRESENTE y
// VACÍA (confirmado en un SPEI enviado real: "REFERENCIA:" sin nada después) — se
// trata igual que un valor no numérico de BBVA/Banamex: queda null.
//
// "FOLIO:" (presente en traspasos, código 160) se descarta A PROPÓSITO, NUNCA se
// usa como identificador: verificado contra el PDF real que es un folio FIJO
// derivado de la cuenta REMITENTE (coincide con los últimos dígitos de "No. DE
// CUENTA" del encabezado), se repite IDÉNTICO en traspasos a destinatarios
// DISTINTOS en fechas distintas — mismo riesgo exacto que FUNDACION BBVA MEXIC/
// SICOCO/TPV/TARJETAS BANCARIAS de derivarIdsBBVA más arriba: usarlo como
// referenciaNumerica colisionaría el dedup entre traspasos reales distintos.
//
// `[^\s|]` en vez de `\S` en ambos patrones: el `concepto` que arma
// azteca.estado-cuenta.js (ver ese archivo) une TODAS las líneas de continuación
// con ' | ', así que cuando "REFERENCIA:" viene vacía el siguiente carácter no
// blanco en el concepto COMPLETO es el separador '|' de la línea siguiente — sin
// excluirlo, `\S*` lo capturaría como si fuera el valor.
const RE_RASTREO_AZTECA = /\bRASTREO:\s*([^\s|]*)/i;
const RE_REFERENCIA_AZTECA = /\bREFERENCIA:\s*([^\s|]*)/i;

/**
 * Deriva numeroAutorizacion y referenciaNumerica de un concepto Azteca (ya
 * armado por azteca.estado-cuenta.js uniendo las líneas de continuación con
 * ' | ', mismo criterio que derivarIdsBanamex).
 *
 * @param {string} concepto
 * @returns {{ numeroAutorizacion: string|null, referenciaNumerica: string|null }}
 */
function derivarIdsAzteca(concepto) {
  let numeroAutorizacion = null;
  const rastreoMatch = concepto.match(RE_RASTREO_AZTECA);
  if (rastreoMatch && rastreoMatch[1]) {
    numeroAutorizacion = rastreoMatch[1].trim() || null;
  }

  let referenciaNumerica = null;
  const refMatch = concepto.match(RE_REFERENCIA_AZTECA);
  if (refMatch && refMatch[1] && /^\d+$/.test(refMatch[1])) {
    const normalizada = normalizeAuthNum(refMatch[1]);
    referenciaNumerica = normalizada === '0' ? null : normalizada;
  }
  // No numérica o vacía -> queda null (ver nota de "REFERENCIA:" vacía arriba).

  return { numeroAutorizacion, referenciaNumerica };
}

// ── Santander (Fase 3, construcción PR3h, sdd/conciliacion-bancaria-estado-cuenta-real) ──
// Verificación empírica contra 4 PDFs reales (ago/sep/oct/nov-2026) ANTES de
// escribir este código, ver santander.estado-cuenta.js para el detalle de
// parsing. 2 identificadores posibles por movimiento:
//   - "FOLIO:" (columna propia de CADA movimiento, embebida por
//     santander.estado-cuenta.js — ver ese archivo): es el MISMO valor que el
//     import legado (Excel, bank.parser.js#parseSantander/SANTANDER_ALIASES.autorizacion,
//     columna "Referencia" del portal) guarda como numeroAutorizacion del lado
//     Numo — confirmado contra Mongo real (sep-2026, 65/65 líneas SPEI/PAGO de
//     Conciliacion-Santander-2026-9-NoMatcheados.xlsx: FOLIO del PDF ==
//     numeroAutorizacion de Numo tras normalizeAuthNum, salvo ceros a la
//     izquierda ya cubiertos por esa función). SIEMPRE presente (toda línea
//     trae su FOLIO) — se prioriza como numeroAutorizacion.
//   - "CLAVE DE RASTREO" (bloque de detalle SPEI, alfanumérico, ej.
//     "7875APR1202608035611089563"): único por transacción cuando presente,
//     pero NO es lo que el import legado guardó del lado Numo (confirmado:
//     numeroAutorizacion real en Mongo es el FOLIO, no esta clave) — usarlo
//     como numeroAutorizacion garantiza 0% de match contra datos ya
//     importados, por eso NO se prioriza (bug real corregido 2026-12: con la
//     prioridad invertida, 65/90 líneas "Solo banco" de sep-2026 no
//     matcheaban). Se mantiene solo como fallback si por algún motivo faltara
//     el FOLIO (no observado en los 4 meses reales disponibles).
//   - "0000000" es un placeholder real de FOLIO (confirmado: interés,
//     retención ISR y varios abonos ENLACE sin folio propio comparten
//     "0000000") — normaliza a null, mismo criterio que Banamex con AUT/REF
//     todo-ceros.
// "REF" (numérico) se usa como referenciaNumerica, con el mismo tratamiento
// de placeholder: "999999" se repite entre transacciones DISTINTAS (mismo
// caso confirmado arriba) — null, no identificador real. A diferencia de
// Azteca, acá SÍ puede estar ausente del concepto sin que eso sea un error
// (transferencias ENLACE no tienen bloque "REF" en absoluto).
//
// NOTA (bug real confirmado 2026-12, residual tras el fix de FOLIO arriba):
// para transferencias "ABONO TRANSFERENCIA ENLACE" el import legado guardó un
// numeroAutorizacion de 9-10 dígitos que NO es el FOLIO ni se puede derivar
// del texto del PDF (contiene el FOLIO como substring en 25/25 casos reales
// confirmados, con prefijo/sufijo variables — no hay patrón de padding fijo
// reconstruible). Esas líneas quedan sin match exacto posible pase lo que
// pase acá; el fallback de fecha+monto para este patrón vive en
// conciliacion-matching.pure.js#_sinIdentificadorReal vía
// TRANSFERENCIA_ENLACE_SANTANDER_RE (bank-match.predicates.js).
const RE_RASTREO_SANTANDER = /\bCLAVE\s+DE\s+RASTREO\s+([^\s|]*)/i;
const RE_REF_SANTANDER = /\bREF\s+([^\s|]*)/i;
const RE_FOLIO_SANTANDER = /\bFOLIO:([^\s|]*)/i;

/**
 * Deriva numeroAutorizacion y referenciaNumerica de un concepto Santander (ya
 * armado por santander.estado-cuenta.js uniendo folio + líneas de
 * continuación con ' | ').
 *
 * @param {string} concepto
 * @returns {{ numeroAutorizacion: string|null, referenciaNumerica: string|null }}
 */
function derivarIdsSantander(concepto) {
  let numeroAutorizacion = null;
  const folioMatch = concepto.match(RE_FOLIO_SANTANDER);
  if (folioMatch && folioMatch[1]) {
    const normalizada = normalizeAuthNum(folioMatch[1]);
    numeroAutorizacion = normalizada === '0' ? null : normalizada;
  }
  // FOLIO ausente o placeholder "0000000" (no observado junto a CLAVE DE
  // RASTREO en la muestra real, pero defensivo): cae a RASTREO si existe, en
  // vez de quedar null pudiendo tener un identificador real disponible.
  if (numeroAutorizacion == null) {
    const rastreoMatch = concepto.match(RE_RASTREO_SANTANDER);
    if (rastreoMatch && rastreoMatch[1]) {
      numeroAutorizacion = rastreoMatch[1].trim() || null;
    }
  }

  let referenciaNumerica = null;
  const refMatch = concepto.match(RE_REF_SANTANDER);
  if (refMatch && refMatch[1] && /^\d+$/.test(refMatch[1])) {
    const normalizada = normalizeAuthNum(refMatch[1]);
    referenciaNumerica = (normalizada === '0' || normalizada === '999999') ? null : normalizada;
  }

  return { numeroAutorizacion, referenciaNumerica };
}

module.exports = {
  derivarIdsBBVA,
  derivarIdsBanamex,
  derivarIdsAzteca,
  derivarIdsSantander,
  normalizeAuthNum,
  CONCEPTO_FOLIO_FIJO_RE,
};
