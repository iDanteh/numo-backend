'use strict';

// santander.estado-cuenta.js — 4to parser de "Conciliación Bancaria contra
// Estado de Cuenta Real", construido reusando la experiencia de
// azteca.estado-cuenta.js/banamex.estado-cuenta.js.
//
// Verificación empírica contra los 4 PDFs reales del usuario (ago/sep/oct/nov
// 2026, 18-22 páginas c/u, extraídos con el MISMO pdf-lines.js). 2 hallazgos
// reales no anticipados por el diagnóstico previo, ambos confirmados en los
// 4 meses:
//
//   1. DUPLICACIÓN DE TEXTO: el PDF real de Santander dibuja, para una buena
//      parte de los movimientos (y sus líneas de continuación), cada "celda"
//      (el bloque fecha+folio+descripción, el monto, el saldo) como DOS
//      TextItem idénticos superpuestos en la MISMA posición — nunca mezclado
//      a nivel de línea ni de sub-string, siempre la celda COMPLETA
//      duplicada o ninguna. La posición no es bit-idéntica entre la copia y
//      el original (jitter de punto flotante de hasta ~0.001pt, confirmado
//      empíricamente) — una comparación de igualdad estricta de `x`/`xEnd`
//      deja pasar casos reales sin deduplicar; se usa tolerancia
//      `POS_TOLERANCIA`. `_dedupTokensAdyacentes` colapsa esto ANTES de
//      cualquier otra interpretación de la línea.
//
//   2. TOKENIZACIÓN DISTINTA a BBVA/Azteca: a diferencia de esos bancos
//      (cada palabra como TextItem separado, posición usada para columna),
//      el PDF de Santander emite el bloque "FECHA FOLIO DESCRIPCION" de cada
//      línea como UN SOLO TextItem (confirmado: `linea.tokens[0]` es la
//      frase completa, no la fecha sola) — monto y saldo sí quedan como
//      TextItem propios y posicionados, por lo que la columna
//      depósito/retiro SÍ se resuelve por posición X (misma técnica de
//      `derivarBandasColumna`/`asignarColumnaPorX`, pdf-lines.js), pero la
//      fecha/folio/descripción se extraen por REGEX sobre el texto unido de
//      los tokens no-monto, no por índice de token.
//
// Otros hallazgos (sin sorpresa, acorde al diagnóstico previo):
//   - Acentos perdidos en TODO el documento ("Institucin", "Mxico", "Pgina")
//     de forma sistemática — nunca afecta los campos de matching (ninguno
//     lleva acento en su ortografía correcta), así que no requiere
//     de-acentuar nada para extraer FOLIO/CLAVE DE RASTREO/REF.
//   - Saldo en CADA línea de movimiento (depósito/retiro + saldo, siempre 2
//     montos), igual que Azteca — self-check de saldo corrido válida cada
//     línea, no solo el cierre del día.
//   - El estado de cuenta trae 2 cuentas (CUENTA SANTANDER PYME = cheques,
//     INVERSION CRECIENTE = inversión con solo acumulación de intereses
//     diarios). Se parsea ÚNICAMENTE la sección "Detalle de movimientos
//     cuenta de cheques." (la relevante para conciliar depósitos/retiros
//     reales) — la sección de inversión (intereses/ISR diarios, nunca
//     conciliables contra Numo) se descarta igual que el "Glosario" de
//     Azteca, sin intentar interpretarla.
//   - "TOTAL <depósitos> <retiros>" declara solo monto (sin cantidad), igual
//     que Azteca — mismo criterio: `totalesDeclarados: null` al self-check
//     compartido, validación monto-solo propia (`_validarTotalesMontoSolo`).
//
// Estados: PREAMBULO (hasta encontrar "Detalle de movimientos cuenta de
// cheques." + "SALDO FINAL DEL PERIODO ANTERIOR:" + encabezado de columnas)
// -> DETALLE (movimientos reales) -> FIN (desde "TOTAL ...": captura totales
// y saldo final declarados, descarta todo el resto del documento — inversión,
// resúmenes, pie legal).

const { UnprocessableError } = require('../../../shared/errors/AppError');
const { derivarIdsSantander } = require('../bank-ids');
const { validarEstadoCuenta } = require('./self-check');
const { derivarBandasColumna, asignarColumnaPorX } = require('./pdf-lines');

const MESES_ABREV = {
  ENE: 1, FEB: 2, MAR: 3, ABR: 4, MAY: 5, JUN: 6,
  JUL: 7, AGO: 8, SEP: 9, OCT: 10, NOV: 11, DIC: 12,
};

const RE_PERIODO = /PERIODO\s+DEL\s+(\d{2})-([A-ZÑ]{3})-(\d{4})\s+AL\s+(\d{2})-([A-ZÑ]{3})-(\d{4})/i;
const RE_DETALLE_CHEQUES = /Detalle de movimientos cuenta de cheques\.?/i;
// `[^\d]*` en vez de `\$?` antes de cada monto: el PDF real de Santander
// imprime el signo de pesos de estas líneas de resumen como un glifo de Área
// de Uso Privado (U+E024, confirmado con el estado de cuenta de agosto —
// "SALDO FINAL DEL PERIODO ANTERIOR:\uE024180,911.92"), NUNCA el '$' ASCII
// literal — un `\$?` lo deja pasar por alto y el regex completo falla en
// silencio. Los montos en la columna DEPOSITO/RETIRO/SALDO de cada
// movimiento (RE_MONTO) NO llevan este glifo (confirmado, fuente/bloque de
// texto distinto), por eso ese regex sí usa el '$' simple — este fix es solo
// para las líneas de resumen (SALDO ANTERIOR/FINAL, TOTAL).
const RE_SALDO_ANTERIOR = /SALDO\s+FINAL\s+DEL\s+PERIODO\s+ANTERIOR:[^\d]*([\d,]+\.\d{2})/i;
const RE_SALDO_FINAL = /^SALDO\s+FINAL\s+DEL\s+PERIODO:[^\d]*([\d,]+\.\d{2})/i;
const RE_TOTAL = /^TOTAL[^\d]*([\d,]+\.\d{2})\s+[^\d]*([\d,]+\.\d{2})/i;
const RE_FECHA_PREFIJO = /^(\d{2})-([A-ZÑ]{3})-(\d{4})\s+(\d+)\s+(.*)$/i;

const RE_MONTO = /^\d{1,3}(,\d{3})*\.\d{2}$/;

// Ver punto 1 de la cabecera: tolerancia por jitter de punto flotante entre
// la celda original y su copia duplicada (observado hasta ~0.001pt) —
// generosa frente al ruido real, ínfima frente al espaciado entre columnas
// (>30pt en este layout, ver UMBRAL_X_CODIGO_MAX de azteca.estado-cuenta.js
// para un caso análogo de umbral documentado contra el layout real).
const POS_TOLERANCIA = 0.1;

const TOLERANCIA_MONTO = 0.01;
const TOLERANCIA_SALDO = 0.005;

function _parseMonto(str) {
  return parseFloat(String(str).replace(/,/g, ''));
}

function _lanzarLayoutNoReconocido(mensaje) {
  const err = new UnprocessableError(mensaje);
  err.code = 'LAYOUT_NO_RECONOCIDO';
  throw err;
}

function _lanzarInconsistente(mensaje) {
  const err = new UnprocessableError(mensaje);
  err.code = 'ESTADO_CUENTA_INCONSISTENTE';
  throw err;
}

/**
 * Colapsa, DENTRO de una línea visual, tokens consecutivos que son copias
 * duplicadas exactas (mismo texto, misma posición con tolerancia) de su
 * predecesor inmediato — ver punto 1 de la cabecera. Reconstruye `text` a
 * partir de los tokens ya deduplicados.
 */
function _dedupTokensAdyacentes(linea) {
  const tokens = [];
  for (const t of linea.tokens) {
    const prev = tokens[tokens.length - 1];
    if (prev && prev.str === t.str
      && Math.abs(prev.x - t.x) <= POS_TOLERANCIA
      && Math.abs(prev.xEnd - t.xEnd) <= POS_TOLERANCIA) {
      continue;
    }
    tokens.push(t);
  }
  return { ...linea, tokens, text: tokens.map((t) => t.str).join(' ') };
}

function _esEncabezadoColumnas(linea) {
  const texto = linea.text.toUpperCase();
  return texto.includes('FECHA') && texto.includes('FOLIO')
    && texto.includes('DEPOSITO') && texto.includes('RETIRO') && texto.includes('SALDO');
}

/**
 * Ver punto 2 de la cabecera: el bloque fecha+folio+descripción llega como
 * 1+ tokens NO-monto al inicio de la línea (normalmente uno solo, fusionado
 * por el propio PDF) — se unen y se interpreta por regex, nunca por índice
 * de token fijo.
 */
function _esInicioMovimiento(linea) {
  if (!linea.tokens.length) return false;
  return RE_FECHA_PREFIJO.test(linea.tokens[0].str);
}

/**
 * Abre un movimiento ya confirmado por `_esInicioMovimiento`. Los últimos 2
 * tokens que matchean RE_MONTO son [monto, saldo] en ESE orden (el PDF
 * siempre imprime depósito/retiro antes que saldo) — la columna
 * depósito/retiro del primero se resuelve por posición X contra `bandas`
 * (derivadas del encabezado real de esta línea, no hardcodeadas).
 */
function _abrirMovimiento(linea, bandas) {
  const descriptivos = [];
  // Recorre desde el final buscando los montos (deben ser los últimos 2 tokens).
  const montos = [];
  let i = linea.tokens.length - 1;
  while (i >= 0 && montos.length < 2 && RE_MONTO.test(linea.tokens[i].str)) {
    montos.unshift(linea.tokens[i]);
    i -= 1;
  }
  if (montos.length !== 2) {
    _lanzarLayoutNoReconocido(
      `No se encontraron los 2 montos (depósito/retiro + saldo) de un movimiento Santander ("${linea.text}").`,
    );
  }
  for (let k = 0; k <= i; k++) descriptivos.push(linea.tokens[k].str);

  const textoDescriptivo = descriptivos.join(' ');
  const match = textoDescriptivo.match(RE_FECHA_PREFIJO);
  if (!match) {
    _lanzarLayoutNoReconocido(
      `No se pudo interpretar fecha/folio/descripción de un movimiento Santander ("${textoDescriptivo}").`,
    );
  }
  const [, dia, mesAbrev, anio, folio, descripcionBase] = match;
  const mes = MESES_ABREV[mesAbrev.toUpperCase()];
  if (!mes) {
    _lanzarLayoutNoReconocido(`Mes no reconocido ("${mesAbrev}") en un movimiento Santander.`);
  }

  const [montoToken, saldoToken] = montos;
  const columna = asignarColumnaPorX(montoToken.xEnd, bandas);
  if (columna !== 'DEPOSITO' && columna !== 'RETIRO') {
    _lanzarLayoutNoReconocido(
      `No se pudo determinar si el monto de un movimiento Santander es depósito o retiro ("${linea.text}").`,
    );
  }
  const monto = _parseMonto(montoToken.str);

  return {
    fecha: new Date(Date.UTC(Number(anio), mes - 1, Number(dia), 12)),
    folio,
    descripcionBase,
    cuerpo: [],
    deposito: columna === 'DEPOSITO' ? monto : null,
    retiro: columna === 'RETIRO' ? monto : null,
    saldo: _parseMonto(saldoToken.str),
  };
}

/**
 * Cierra un movimiento acumulado. El FOLIO (columna propia del PDF, siempre
 * presente aunque sea "0000000") se embebe como "FOLIO:" al inicio del
 * concepto para que `derivarIdsSantander` lo pueda usar como identificador de
 * reserva cuando no hay "CLAVE DE RASTREO" (transferencias ENLACE y depósitos
 * en efectivo no traen bloque SPEI) — ver bank-ids.js#derivarIdsSantander.
 */
function _cerrarMovimiento(acumulado, idx) {
  const concepto = [`FOLIO:${acumulado.folio}`, acumulado.descripcionBase, ...acumulado.cuerpo]
    .filter((t) => t && t.trim())
    .join(' | ');

  const { numeroAutorizacion, referenciaNumerica } = derivarIdsSantander(concepto);

  return {
    idx,
    fecha: acumulado.fecha,
    concepto,
    deposito: acumulado.deposito,
    retiro: acumulado.retiro,
    saldo: acumulado.saldo,
    numeroAutorizacion,
    referenciaNumerica,
  };
}

function _validarTotalesMontoSolo(movimientos, depositosMonto, retirosMonto) {
  if (depositosMonto !== null) {
    const suma = movimientos.reduce((acc, m) => acc + (m.deposito || 0), 0);
    if (Math.abs(suma - depositosMonto) > TOLERANCIA_MONTO) {
      _lanzarInconsistente(
        `La suma de depósitos no cuadra: el estado de cuenta Santander declara $${depositosMonto.toFixed(2)} pero la suma de los movimientos parseados es $${suma.toFixed(2)}.`,
      );
    }
  }
  if (retirosMonto !== null) {
    const suma = movimientos.reduce((acc, m) => acc + (m.retiro || 0), 0);
    if (Math.abs(suma - retirosMonto) > TOLERANCIA_MONTO) {
      _lanzarInconsistente(
        `La suma de retiros no cuadra: el estado de cuenta Santander declara $${retirosMonto.toFixed(2)} pero la suma de los movimientos parseados es $${suma.toFixed(2)}.`,
      );
    }
  }
}

function _validarSaldoFinal(movimientos, saldoFinalDeclarado) {
  if (saldoFinalDeclarado === null || movimientos.length === 0) return;
  const ultimoSaldo = movimientos[movimientos.length - 1].saldo;
  if (Math.abs(ultimoSaldo - saldoFinalDeclarado) > TOLERANCIA_SALDO) {
    _lanzarInconsistente(
      `El "SALDO FINAL DEL PERIODO" declarado ($${saldoFinalDeclarado.toFixed(2)}) no coincide con el saldo del último movimiento parseado ($${ultimoSaldo.toFixed(2)}) del estado de cuenta Santander.`,
    );
  }
}

/**
 * Parsea las `VisualLine[]` de un estado de cuenta Santander en movimientos
 * estructurados. Solo la sección "Detalle de movimientos cuenta de cheques."
 * (ver punto de la cabecera sobre las 2 cuentas del documento).
 *
 * @param {Array} lineasVisuales
 * @returns {{ lineas: Array, periodo: {desde:Object,hasta:Object}, totalesDeclarados: null }}
 */
function parseEstadoCuentaSantander(lineasVisuales) {
  const lineas = lineasVisuales.map(_dedupTokensAdyacentes);

  let estado = 'PREAMBULO';
  let periodo = null;
  let saldoInicial = null;
  let saldoFinalDeclarado = null;
  let depositosMonto = null;
  let retirosMonto = null;
  let bandas = null;
  let movimientoAbierto = null;

  const movimientos = [];
  let siguienteIdx = 1;

  for (const linea of lineas) {
    const texto = linea.text;

    if (estado === 'PREAMBULO') {
      if (!periodo) {
        const periodoMatch = texto.match(RE_PERIODO);
        if (periodoMatch) {
          const [, d1, m1, a1, d2, m2, a2] = periodoMatch;
          const mes1 = MESES_ABREV[m1.toUpperCase()];
          const mes2 = MESES_ABREV[m2.toUpperCase()];
          if (!mes1 || !mes2) {
            _lanzarLayoutNoReconocido(`Mes no reconocido en el período del estado de cuenta Santander ("${texto}").`);
          }
          periodo = {
            desde: { dia: Number(d1), mes: mes1, anio: Number(a1) },
            hasta: { dia: Number(d2), mes: mes2, anio: Number(a2) },
          };
        }
      }

      if (RE_DETALLE_CHEQUES.test(texto)) {
        estado = 'ESPERANDO_SALDO_ANTERIOR';
      }
      continue;
    }

    if (estado === 'ESPERANDO_SALDO_ANTERIOR') {
      const saldoMatch = texto.match(RE_SALDO_ANTERIOR);
      if (saldoMatch) {
        saldoInicial = _parseMonto(saldoMatch[1]);
        estado = 'ESPERANDO_ENCABEZADO';
      }
      continue;
    }

    if (estado === 'ESPERANDO_ENCABEZADO') {
      if (_esEncabezadoColumnas(linea)) {
        bandas = derivarBandasColumna(linea, [
          { nombre: 'DEPOSITO', patron: /^DEPOSITO$/i },
          { nombre: 'RETIRO', patron: /^RETIRO$/i },
        ]);
        estado = 'DETALLE';
      }
      continue;
    }

    if (estado === 'DETALLE') {
      const totalMatch = texto.match(RE_TOTAL);
      if (totalMatch) {
        if (movimientoAbierto) {
          movimientos.push(_cerrarMovimiento(movimientoAbierto, siguienteIdx));
          siguienteIdx += 1;
          movimientoAbierto = null;
        }
        depositosMonto = _parseMonto(totalMatch[1]);
        retirosMonto = _parseMonto(totalMatch[2]);
        estado = 'ESPERANDO_SALDO_FINAL';
        continue;
      }

      // Boilerplate repetido por página (encabezado institucional, datos del
      // cliente, período, encabezado de columnas de nuevo) — nunca contenido
      // real de movimientos.
      if (/^Banco Santander/i.test(texto)) continue;
      if (/^Institucin de Banca/i.test(texto)) continue;
      if (/^Grupo Financiero Santander/i.test(texto)) continue;
      if (/CODIGO DE CLIENTE NO\./i.test(texto)) continue;
      if (RE_PERIODO.test(texto)) continue;
      if (_esEncabezadoColumnas(linea)) continue;

      if (_esInicioMovimiento(linea)) {
        if (movimientoAbierto) {
          movimientos.push(_cerrarMovimiento(movimientoAbierto, siguienteIdx));
          siguienteIdx += 1;
        }
        movimientoAbierto = _abrirMovimiento(linea, bandas);
        continue;
      }

      if (movimientoAbierto) {
        movimientoAbierto.cuerpo.push(texto);
      }
      continue;
    }

    if (estado === 'ESPERANDO_SALDO_FINAL') {
      const saldoFinalMatch = texto.match(RE_SALDO_FINAL);
      if (saldoFinalMatch) {
        saldoFinalDeclarado = _parseMonto(saldoFinalMatch[1]);
        estado = 'FIN';
      }
      continue;
    }

    // estado === 'FIN': resto del documento (cuenta de inversión, resúmenes,
    // pie legal) — se descarta por completo, nunca movimientos reales.
  }

  if (!periodo) {
    _lanzarLayoutNoReconocido('No se encontró el período del estado de cuenta Santander.');
  }
  if (!bandas) {
    _lanzarLayoutNoReconocido('No se encontró el encabezado de columnas (FECHA/FOLIO/DEPOSITO/RETIRO/SALDO) del estado de cuenta Santander.');
  }

  // Documento sin "TOTAL ..." explícito (defensivo, mismo criterio que
  // azteca.estado-cuenta.js): cierra lo que haya quedado abierto.
  if (movimientoAbierto) {
    movimientos.push(_cerrarMovimiento(movimientoAbierto, siguienteIdx));
    movimientoAbierto = null;
  }

  validarEstadoCuenta({
    lineas: movimientos,
    totalesDeclarados: null,
    saldoInicial,
  });

  _validarTotalesMontoSolo(movimientos, depositosMonto, retirosMonto);
  _validarSaldoFinal(movimientos, saldoFinalDeclarado);

  return {
    lineas: movimientos,
    periodo,
    totalesDeclarados: null,
  };
}

module.exports = {
  parseEstadoCuentaSantander,
};
