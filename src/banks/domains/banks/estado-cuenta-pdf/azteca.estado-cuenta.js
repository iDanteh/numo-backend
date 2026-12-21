'use strict';

// azteca.estado-cuenta.js — Fase 3 (PR3g) de "Conciliación Bancaria contra
// Estado de Cuenta Real" (topic sdd/conciliacion-bancaria-estado-cuenta-real),
// construido reusando la experiencia de bbva.estado-cuenta.js/
// banamex.estado-cuenta.js.
//
// Máquina de estados PURA (sin I/O) que interpreta las `VisualLine[]` que
// produce pdf-lines.js#extraerLineasPdf para el layout específico de Azteca, y
// arma movimientos estructurados con la forma EXACTA que ya consume
// conciliacion-real.service.js: `{idx,fecha,concepto,deposito,retiro,saldo,
// numeroAutorizacion,referenciaNumerica}`.
//
// Verificación empírica previa (ANTES de escribir este archivo, contra los 3
// PDFs reales del usuario: agosto/septiembre/octubre 2026, 31-33 páginas c/u,
// extraídos con el MISMO pdf-lines.js, nunca asumido por analogía con BBVA/
// Banamex). Confirmado:
//
//   1. Fechas YA VIENEN COMO AÑO-MES-DÍA completo ("2026-08-01 2026-08-01
//      13056 213 ...") — a diferencia de BBVA/Banamex (solo "DD/MMM", año
//      inferido del corte/periodo), acá NO hace falta ninguna lógica de
//      resolución de año. "Fecha Op." (1er token) y "Fecha Val." (2do token)
//      son IDÉNTICAS en el 100% de los movimientos de los 3 meses revisados
//      (confirmado programáticamente, sin una sola excepción) — se usa
//      "Fecha Op." como `fecha`, mismo criterio que BBVA (que también usa la
//      fecha de OPERACIÓN, la 1ra columna, no la de liquidación).
//
//   2. Saldo en CADA línea, no solo al cierre del día — a diferencia de BBVA/
//      Banamex (que solo imprimen saldo en el último movimiento del día,
//      necesitando `_propagarSaldoDiario`), Azteca imprime
//      `Cargo Abono Saldo` como 3 tokens de monto SIEMPRE presentes en la
//      línea principal del movimiento, en ese orden fijo. Esto hace
//      INNECESARIA cualquier propagación de saldo (no existe función
//      _propagarSaldoDiario en este archivo) y hace el self-check de saldo
//      corrido mucho más fuerte (valida CADA línea, no solo 1 por día).
//
//   3. El código de movimiento (columna "Código": 213 SPEI recibido, 160
//      traspaso, 000 depósito efectivo, C77/CU6/CU8/Y25 comisiones/IVA
//      puntuales, etc.) es OPCIONAL — hallazgo real no anticipado por el
//      diagnóstico original: existen movimientos sin código en absoluto (ej.
//      "13172 DEPOSITO CORRESPONSALES 0.00 2,085.00 116,865.92", "13085 IVA
//      DE LA COMISION 923.30 0.00 17,345.37" inmediatamente después de un
//      C77). NO se puede distinguir "¿hay código?" por patrón de texto (un
//      código real como "C77"/"Y25" y la primera palabra real del concepto
//      como "IVA"/"DEP[OSITO]" son indistinguibles por regex solos — ambos
//      son 3 letras mayúsculas). La ÚNICA señal confiable es POSICIONAL: el
//      token de código (cuando existe) SIEMPRE cae en x∈[167,182]; el primer
//      token del concepto SIEMPRE arranca en x≈212.9, exista o no código
//      (confirmado con y sin código en los 3 meses). Ver UMBRAL_X_CODIGO_MAX.
//
//   4. El wrap de texto corta a mitad de palabra VARIOS campos narrativos
//      (concepto principal, "NOMBRE ORIGEN:", "CLIENTE:", "CONCEPTO:" de
//      detalle, "NOMBRE BENEFICIARIO:"), no solo uno como en BBVA/Banamex —
//      ej. "FAVO"+"R"->"FAVOR", "COMERCIALI"+"ZADORA"->"COMERCIALIZADORA",
//      pero TAMBIÉN se encontraron casos donde el wrap SÍ cae en un límite de
//      palabra real (ej. "ESPINOZA"+"ALTAMIRANO", 2 apellidos distintos, NO
//      hay que fusionarlos sin espacio). Distinguir mid-word de
//      fin-de-palabra-real por texto solo (sin diccionario) es ambiguo e
//      inventar una heurística para esto arriesgaría corromper nombres reales
//      en silencio. DECISIÓN DELIBERADA (más honesto que adivinar, mismo
//      criterio que el resto del archivo/código base): las líneas de
//      continuación se unen con ' | ' (idéntico a banamex.estado-cuenta.js),
//      aceptando que un campo de texto libre puede mostrar un separador ' | '
//      a mitad de una palabra partida en vez de reconstruirla perfecta. Esto
//      NUNCA afecta el matching real: `numeroAutorizacion`/`referenciaNumerica`
//      se extraen de "RASTREO:"/"REFERENCIA:" (bank-ids.js#derivarIdsAzteca),
//      campos cortos que en los 3 meses revisados NUNCA aparecieron partidos
//      entre líneas. Si una futura capa de matching necesita el "nombre del
//      ordenante" de Azteca a partir de texto libre (NOMBRE ORIGEN/CLIENTE/
//      NOMBRE BENEFICIARIO), ese separador ' | ' deberá tenerse en cuenta ahí
//      — señalado, no resuelto acá (fuera de alcance de este PR).
//
//   5. "FOLIO:" (traspasos, código 160) es un folio FIJO de la cuenta
//      REMITENTE, no un identificador de transacción — ver nota completa en
//      bank-ids.js#derivarIdsAzteca. Se descarta a propósito.
//
//   6. Totales declarados del resumen (página 1): "DEPOSITOS / ABONOS (+)" y
//      "RETIROS / CARGOS (-)" traen SOLO monto, NUNCA cantidad de movimientos
//      (a diferencia de BBVA "Total de Movimientos CARGOS N $X ABONOS N $Y" y
//      Banamex "( + ) N Depósitos $X" — ambos sí traen cantidad). El self-check
//      COMPARTIDO (self-check.js#validarTotales) exige `{cantidad,monto}` y
//      compara `cantidad` SIN tolerancia a null-parcial — pasarle un grupo con
//      `cantidad` inventada o ausente lo haría fallar siempre o nunca validar
//      nada honestamente. DECISIÓN: a este self-check compartido se le pasa
//      `totalesDeclarados: null` (se salta esa pieza por completo, igual que
//      ya tolera cualquier banco sin ese dato — ver comentario de
//      validarTotales). En su lugar, acá mismo (sin tocar el contrato
//      compartido) se valida el monto-solo de depósitos/retiros con la MISMA
//      tolerancia (`TOLERANCIA_MONTO`, 0.01) — ver `_validarTotalesMontoSolo`.
//      Y como punto 2 ya establece que CADA línea trae saldo (no solo 1 por
//      día), el self-check de saldo corrido (self-check.js#validarSaldoCorrido,
//      sí se usa íntegro) es en los hechos una verificación MÁS fuerte que la
//      que tienen BBVA/Banamex, no más débil — se suma una validación extra,
//      puntual, de "SALDO FINAL" declarado contra el saldo de la última línea
//      parseada (`_validarSaldoFinal`), que no es redundante con lo anterior
//      (compara contra un dato del resumen, no solo entre movimientos).
//
// Estados: PREAMBULO (antes del encabezado de columnas: lee período, saldo
// inicial/final y totales monto-solo del resumen de página 1) -> DETALLE
// (movimientos reales, acumulando 0-N líneas de continuación por movimiento)
// -> FIN (desde "Glosario": catálogo de códigos/comisiones, se descarta por
// completo, nunca movimientos reales).

const { UnprocessableError } = require('../../../shared/errors/AppError');
const { derivarIdsAzteca } = require('../bank-ids');
const { validarEstadoCuenta } = require('./self-check');

const MESES_NOMBRE = {
  ENERO: 1, FEBRERO: 2, MARZO: 3, ABRIL: 4, MAYO: 5, JUNIO: 6,
  JULIO: 7, AGOSTO: 8, SEPTIEMBRE: 9, OCTUBRE: 10, NOVIEMBRE: 11, DICIEMBRE: 12,
};

const RE_PERIODO = /PERIODO:\s*DEL\s+(\d{1,2})\s+AL\s+(\d{1,2})\s+DE\s+([A-ZÑ]+)\s+(\d{4})/i;
// Colon obligatorio tras "FINAL"/"PERIODO": distingue del eco redundante sin
// colon que el PDF real también imprime más abajo en la misma página, en un
// bloque gráfico aparte ("SALDO INICIAL $X" / "SALDO FINAL $X", sin ": tras
// INICIAL/FINAL) — mismo tipo de duplicado que Banamex ya tiene con "Saldo
// Anterior" (ver banamex.estado-cuenta.js decisión de diseño #5).
const RE_SALDO_INICIAL = /SALDO\s+INICIAL\s+DEL\s+PERIODO:\s*\$?([\d,]+\.\d{2})/i;
const RE_SALDO_FINAL = /SALDO\s+FINAL:\s*\$?([\d,]+\.\d{2})/i;
const RE_DEPOSITOS_MONTO = /DEPOSITOS\s*\/\s*ABONOS\s*\(\+\)\s*:\s*\$?([\d,]+\.\d{2})/i;
const RE_RETIROS_MONTO = /RETIROS\s*\/\s*CARGOS\s*\(-\)\s*:\s*\$?([\d,]+\.\d{2})/i;

const RE_FECHA_ISO = /^\d{4}-\d{2}-\d{2}$/;
const RE_MONTO = /^\d{1,3}(,\d{3})*\.\d{2}$/;
const RE_FIN_SECCION = /^Glosario\b/i;
const RE_HOJA = /^Hoja\s+\d+\s+de\s+\d+$/i;
const RE_DETALLE_LABEL = /^Detalle\s+de\s+Movimientos\s+Realizados$/i;
// "representaci ó n" (con el espacio que el PDF real inserta en la 'ó' —mismo
// quirk tipográfico ya documentado para otros bancos): se matchea por
// sub-cadenas estables a ambos lados de la vocal con acento, no por el string
// exacto completo.
const RE_PIE_CFDI = /representaci.*Impresa de un CFDI/i;

// Verificación empírica (ver punto 3 de la cabecera): el token de código
// (cuando existe) siempre cae en x∈[167,182]; el primer token de concepto
// SIEMPRE arranca en x≈212.9, exista o no código. 200 cae a la mitad de ese
// hueco de ~30pt — ningún caso real de los 3 meses revisados cae cerca de
// este umbral por ningún lado.
const UMBRAL_X_CODIGO_MAX = 200;

// Mismo valor que self-check.js#TOLERANCIA_MONTO/TOLERANCIA_SALDO — no se
// importa de ahí (no están exportadas, son privadas de ese módulo) pero se
// documenta la equivalencia a propósito para que ambos archivos se mantengan
// en sync si el criterio de tolerancia cambia alguna vez.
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

function _esEncabezadoColumnas(linea) {
  const texto = linea.text.toUpperCase();
  return texto.includes('FECHA') && texto.includes('CARGO')
    && texto.includes('ABONO') && texto.includes('SALDO');
}

function _esInicioMovimiento(linea) {
  return linea.tokens.length >= 3
    && RE_FECHA_ISO.test(linea.tokens[0].str)
    && RE_FECHA_ISO.test(linea.tokens[1].str);
}

/**
 * Parsea la línea principal de un movimiento ya confirmado por
 * `_esInicioMovimiento`. Devuelve el movimiento ABIERTO (sin concepto final
 * todavía — eso se arma al cerrar, con las líneas de continuación ya
 * acumuladas), listo para recibir `cuerpo.push(texto)` de las líneas
 * siguientes.
 *
 * Detección de código OPCIONAL por posición (ver punto 3 de la cabecera, NO
 * por patrón de texto): si el token inmediatamente después de "No. Mov."
 * termina antes de UMBRAL_X_CODIGO_MAX, es el código y se descarta (no se usa
 * para nada del contrato de salida); si no, el concepto arranca ahí mismo.
 *
 * Los 3 montos (Cargo, Abono, Saldo) se toman como los últimos 3 tokens que
 * matchean RE_MONTO, en ESE orden fijo (header: "... Concepto Cargo Abono
 * Saldo") — a diferencia de BBVA/Banamex (1 solo monto por línea, columna
 * inferida por posición-X), Azteca SIEMPRE imprime los 3 en la línea
 * principal, así que no hace falta `derivarBandasColumna`/`asignarColumnaPorX`
 * para esto.
 */
function _abrirMovimiento(linea) {
  const [fechaOpToken, , movNoToken, ...resto] = linea.tokens;

  if (!movNoToken) {
    _lanzarLayoutNoReconocido('No se encontró el No. de Movimiento de un movimiento Azteca.');
  }

  let despuesDeMovNo = resto;
  if (resto[0] && resto[0].xEnd < UMBRAL_X_CODIGO_MAX) {
    despuesDeMovNo = resto.slice(1); // descarta el token de código (no forma parte del contrato de salida)
  }

  let fin = despuesDeMovNo.length;
  const montos = [];
  while (fin > 0 && montos.length < 3 && RE_MONTO.test(despuesDeMovNo[fin - 1].str)) {
    montos.unshift(despuesDeMovNo[fin - 1]);
    fin -= 1;
  }
  if (montos.length !== 3) {
    _lanzarLayoutNoReconocido(
      `No se encontraron los 3 montos (Cargo/Abono/Saldo) de un movimiento Azteca (No. Mov. ${movNoToken.str}).`,
    );
  }
  const [cargoToken, abonoToken, saldoToken] = montos;
  const descripcionBase = despuesDeMovNo.slice(0, fin).map((t) => t.str).join(' ');

  const cargo = _parseMonto(cargoToken.str);
  const abono = _parseMonto(abonoToken.str);
  if (cargo > 0 && abono > 0) {
    _lanzarLayoutNoReconocido(
      `El movimiento Azteca No. Mov. ${movNoToken.str} trae Cargo Y Abono simultáneos (${cargo}/${abono}) — se esperaba uno solo.`,
    );
  }

  const [anio, mes, dia] = fechaOpToken.str.split('-').map(Number);

  return {
    fecha: new Date(Date.UTC(anio, mes - 1, dia, 12)),
    descripcionBase,
    cuerpo: [],
    deposito: abono > 0 ? abono : null,
    retiro: cargo > 0 ? cargo : null,
    saldo: _parseMonto(saldoToken.str),
  };
}

/**
 * Cierra (finaliza) un movimiento acumulado y lo convierte al shape de salida
 * del contrato. `concepto` une TODAS las líneas de continuación con ' | '
 * (mismo criterio que banamex.estado-cuenta.js) — ver punto 4 de la cabecera
 * para por qué no se intenta reconstruir el wrap mid-word.
 */
function _cerrarMovimiento(acumulado, idx) {
  const concepto = [acumulado.descripcionBase, ...acumulado.cuerpo]
    .filter((t) => t && t.trim())
    .join(' | ');

  const { numeroAutorizacion, referenciaNumerica } = derivarIdsAzteca(concepto);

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

/**
 * Valida monto-solo de depósitos/retiros (ver punto 6 de la cabecera: el
 * self-check compartido exige `cantidad`, que Azteca no declara). Misma
 * tolerancia (`TOLERANCIA_MONTO`) y mismo criterio de "null = sin dato,
 * saltar sin fallar" que self-check.js#validarTotales.
 */
function _validarTotalesMontoSolo(movimientos, depositosMonto, retirosMonto) {
  if (depositosMonto !== null) {
    const suma = movimientos.reduce((acc, m) => acc + (m.deposito || 0), 0);
    if (Math.abs(suma - depositosMonto) > TOLERANCIA_MONTO) {
      _lanzarInconsistente(
        `La suma de depósitos no cuadra: el estado de cuenta Azteca declara $${depositosMonto.toFixed(2)} pero la suma de los movimientos parseados es $${suma.toFixed(2)}.`,
      );
    }
  }
  if (retirosMonto !== null) {
    const suma = movimientos.reduce((acc, m) => acc + (m.retiro || 0), 0);
    if (Math.abs(suma - retirosMonto) > TOLERANCIA_MONTO) {
      _lanzarInconsistente(
        `La suma de retiros no cuadra: el estado de cuenta Azteca declara $${retirosMonto.toFixed(2)} pero la suma de los movimientos parseados es $${suma.toFixed(2)}.`,
      );
    }
  }
}

/**
 * Valida el "SALDO FINAL" declarado en el resumen contra el saldo de la
 * ÚLTIMA línea parseada — no redundante con validarSaldoCorrido (que solo
 * compara movimientos ENTRE SÍ, nunca contra este dato del resumen de
 * página 1, impreso en una sección completamente distinta del documento).
 */
function _validarSaldoFinal(movimientos, saldoFinalDeclarado) {
  if (saldoFinalDeclarado === null || movimientos.length === 0) return;
  const ultimoSaldo = movimientos[movimientos.length - 1].saldo;
  if (Math.abs(ultimoSaldo - saldoFinalDeclarado) > TOLERANCIA_SALDO) {
    _lanzarInconsistente(
      `El "SALDO FINAL" declarado ($${saldoFinalDeclarado.toFixed(2)}) no coincide con el saldo del último movimiento parseado ($${ultimoSaldo.toFixed(2)}) del estado de cuenta Azteca.`,
    );
  }
}

/**
 * Parsea las `VisualLine[]` de un estado de cuenta Azteca (ya extraídas por
 * pdf-lines.js#extraerLineasPdf) en movimientos estructurados.
 *
 * @param {Array} lineasVisuales - VisualLine[] en orden de aparición (página,
 *   luego Y descendente), tal como las devuelve extraerLineasPdf.
 * @returns {{ lineas: Array, periodo: {desde:Object,hasta:Object},
 *   totalesDeclarados: null }}
 */
function parseEstadoCuentaAzteca(lineasVisuales) {
  let estado = 'PREAMBULO';
  let periodo = null;
  let saldoInicial = null;
  let saldoFinalDeclarado = null;
  let depositosMonto = null;
  let retirosMonto = null;
  let movimientoAbierto = null;

  const movimientos = [];
  let siguienteIdx = 1;

  for (const linea of lineasVisuales) {
    const texto = linea.text;

    if (estado === 'PREAMBULO') {
      const periodoMatch = texto.match(RE_PERIODO);
      if (periodoMatch) {
        const [, dD, dH, mesNombre, anio] = periodoMatch;
        const mes = MESES_NOMBRE[mesNombre.toUpperCase()];
        if (!mes) {
          _lanzarLayoutNoReconocido(`Nombre de mes no reconocido ("${mesNombre}") en el período del estado de cuenta Azteca.`);
        }
        periodo = {
          desde: { dia: Number(dD), mes, anio: Number(anio) },
          hasta: { dia: Number(dH), mes, anio: Number(anio) },
        };
        continue;
      }
      const saldoInicialMatch = texto.match(RE_SALDO_INICIAL);
      if (saldoInicialMatch) {
        saldoInicial = _parseMonto(saldoInicialMatch[1]);
        continue;
      }
      const saldoFinalMatch = texto.match(RE_SALDO_FINAL);
      if (saldoFinalMatch) {
        saldoFinalDeclarado = _parseMonto(saldoFinalMatch[1]);
        continue;
      }
      const depMatch = texto.match(RE_DEPOSITOS_MONTO);
      if (depMatch) {
        depositosMonto = _parseMonto(depMatch[1]);
        continue;
      }
      const retMatch = texto.match(RE_RETIROS_MONTO);
      if (retMatch) {
        retirosMonto = _parseMonto(retMatch[1]);
        continue;
      }

      if (_esEncabezadoColumnas(linea)) {
        if (!periodo) {
          _lanzarLayoutNoReconocido(
            'Se encontró el encabezado de columnas antes que el período del estado de cuenta Azteca.',
          );
        }
        estado = 'DETALLE';
      }
      continue;
    }

    if (estado === 'DETALLE') {
      if (RE_FIN_SECCION.test(texto)) {
        if (movimientoAbierto) {
          movimientos.push(_cerrarMovimiento(movimientoAbierto, siguienteIdx));
          siguienteIdx += 1;
          movimientoAbierto = null;
        }
        estado = 'FIN';
        continue;
      }

      // Boilerplate repetido por página — nunca contenido real de movimientos.
      if (RE_HOJA.test(texto) || RE_DETALLE_LABEL.test(texto) || RE_PIE_CFDI.test(texto)) continue;
      if (_esEncabezadoColumnas(linea)) continue;

      if (_esInicioMovimiento(linea)) {
        if (movimientoAbierto) {
          movimientos.push(_cerrarMovimiento(movimientoAbierto, siguienteIdx));
          siguienteIdx += 1;
        }
        movimientoAbierto = _abrirMovimiento(linea);
        continue;
      }

      if (movimientoAbierto) {
        movimientoAbierto.cuerpo.push(texto);
      }
      // Sin movimiento abierto y sin match de lo anterior: ruido de layout -> descartar.
      continue;
    }

    // estado === 'FIN': página de Glosario (catálogo de códigos/comisiones), se descarta por completo.
  }

  if (!periodo) {
    _lanzarLayoutNoReconocido(
      'No se encontró el encabezado de columnas (FECHA/CARGO/ABONO/SALDO) del estado de cuenta Azteca.',
    );
  }

  // Documento sin "Glosario" explícito (defensivo, mismo criterio que
  // bbva.estado-cuenta.js#cerrarSiHayAbierto): cierra lo que haya quedado abierto.
  if (movimientoAbierto) {
    movimientos.push(_cerrarMovimiento(movimientoAbierto, siguienteIdx));
    movimientoAbierto = null;
  }

  // Self-check obligatorio compartido (ver punto 6 de la cabecera):
  // `totalesDeclarados: null` porque Azteca no declara `cantidad` (el
  // contrato de self-check.js#validarTotales lo exige, no se le puede pasar
  // un valor inventado) — `saldoInicial` sí alimenta el ancla de
  // validarSaldoCorrido, que acá es más fuerte que en BBVA/Banamex (cada
  // línea trae su propio saldo, no solo el cierre del día).
  validarEstadoCuenta({
    lineas: movimientos,
    totalesDeclarados: null,
    saldoInicial,
  });

  // Validaciones adicionales, propias de Azteca (no parte del contrato
  // compartido de self-check.js — ver punto 6 de la cabecera).
  _validarTotalesMontoSolo(movimientos, depositosMonto, retirosMonto);
  _validarSaldoFinal(movimientos, saldoFinalDeclarado);

  return {
    lineas: movimientos,
    periodo,
    totalesDeclarados: null,
  };
}

module.exports = {
  parseEstadoCuentaAzteca,
};
