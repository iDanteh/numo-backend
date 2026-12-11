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
  if (/\bFUNDACION\s+BBVA\s+MEXIC/i.test(concepto)) {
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
  if (/\bTERMINALES\s+PUNTO\s+DE\s+VENTA\b/i.test(concepto)) {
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
  if (/\bSICOCO\b/i.test(concepto)) {
    numeroAutorizacion = null;
  }

  // Caso real 2026-12-02: "PENA BAJA FACTURACION / 005092781 TARJETAS BANCARIAS
  // (TPV) MES ANTERIOR" y "CONTRATACI-AFI COMER FIS / 005092781 CONTRATO RECEPCION
  // TARJETAS BANCARIAS" — comisiones del contrato de recepción de tarjetas (TPV).
  // El token tras '/' ("005092781") es el número de contrato, no de transacción
  // (confirmado contra BD: mismo token repetido en cargos del mismo contrato).
  // Mismo riesgo de falso positivo en Capa 1b que el guard de SICOCO de arriba.
  if (/\bTARJETAS\s+BANCARIAS\b|\bCONTRATO\s+RECEPCION\s+TARJETAS\b/i.test(concepto)) {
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

module.exports = {
  derivarIdsBBVA,
  derivarIdsBanamex,
  normalizeAuthNum,
};
