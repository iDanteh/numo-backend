'use strict';

// banamex.estado-cuenta.js — Fase 3 (PR3d) de "Conciliación Bancaria contra
// Estado de Cuenta Real" (design.md sección D.2, tasks.md 3.8-3.9, topic
// sdd/conciliacion-bancaria-estado-cuenta-real).
//
// Máquina de estados PURA (sin I/O) que interpreta las `VisualLine[]` que
// produce pdf-lines.js#extraerLineasPdf para el layout específico de
// Banamex, y arma movimientos estructurados con la forma EXACTA que ya
// consume conciliacion-real.service.js (Fase 4, NO MODIFICAR esa forma):
// `{idx,fecha,concepto,deposito,retiro,saldo,numeroAutorizacion,
// referenciaNumerica}`.
//
// Verificación empírica previa (2026-12-09, ANTES de escribir este archivo,
// contra el PDF real de Banamex del usuario con pdfplumber — ver
// apply-progress para el detalle completo). Confirmado:
//   1. Columna SALDO ÚNICA — Banamex NO tiene el patrón de doble-saldo
//      (OPER/LIQ) que sí tiene BBVA (design.md D.3b es exclusivo de BBVA).
//      De 1762 líneas HORA reales, solo 22 (~1 por día) traen un segundo
//      token numérico (el saldo del cierre del día); el resto trae solo el
//      importe. No existe ningún caso con 2 saldos en la misma línea.
//   2. AUT/REF SIEMPRE vienen en líneas de continuación narrativas, nunca en
//      estructura tabular aparte: `CAJA nnnn AUT nnnnnnnn` matcheó 1762/1762
//      líneas HORA reales exactamente, y `REF.nnnnnnn` 1595 veces, SIEMPRE
//      numérico (a diferencia de BBVA, que sí tiene casos no numéricos como
//      "Ref. COMP SPEI").
//   3. El patrón `HORA hh:mm SUC nnnn <importe>[ <saldo>]` fue consistente en
//      las 1762 líneas HORA reales revisadas (0 excepciones a un regex
//      estricto).
//
// Dos hallazgos NUEVOS no documentados literalmente en design.md, producto
// de esta misma verificación, que SÍ cambian cómo se implementa esta máquina
// de estados (ver bloque "Decisiones de diseño" más abajo):
//   a) Un nombre de sucursal puede contener la subcadena "AUT" como texto
//      narrativo plano ("SUC. SUC AUTOBANAMEX", partido en 2 líneas por el
//      ajuste de línea del PDF) — una búsqueda por subcadena "AUT" sin
//      anclar al patrón completo `CAJA nnnn AUT nnnnnnnn` lo confundiría.
//   b) Texto narrativo envuelto (el cuerpo de una SPEI) puede coincidir por
//      casualidad con un patrón "NN XXX" que luce como una fecha de inicio
//      de movimiento (ej. "72 SIN INFORM", resultado de partir "CAMPO 72 SIN
//      INFORM" en 2 líneas) — SOLO la posición X (banda de la columna FECHA)
//      distingue esto de una fecha real; un regex de texto puro sobre los 2
//      primeros tokens NO alcanza (a diferencia de BBVA, que tiene 2 tokens
//      de fecha consecutivos al inicio real, lo que ya lo hace mucho menos
//      propenso a este falso positivo).
//
// Decisiones de diseño (flaggeadas para revisión, igual que bbva.estado-cuenta.js):
//
// 1. Detección de inicio de movimiento por POSICIÓN, no solo por patrón de
//    texto: además de que los primeros 2 tokens matcheen `DD` + `MMM`, el
//    primer token debe caer dentro de una tolerancia de la banda de la
//    columna FECHA (`xInicioFecha`, capturada del encabezado de columnas).
//    Esto es NUEVO respecto a bbva.estado-cuenta.js (que no lo necesita: sus
//    2 tokens de fecha consecutivos al inicio ya son un disambiguador fuerte
//    por sí solos) y es la defensa directa contra el hallazgo (b) de arriba.
//
// 2. Banamex CIERRA el movimiento en la línea `HORA ...` (a diferencia de
//    BBVA, que cierra al ver la SIGUIENTE línea de inicio). La línea HORA es
//    100% metadata estructural (hora, sucursal, importe, saldo opcional) sin
//    valor narrativo — se extrae el importe/saldo de ella pero NO se agrega
//    su texto a `concepto` (misma decisión que bbva.estado-cuenta.js, que
//    tampoco incluye el token COD/fechas duplicadas del inicio en el
//    concepto).
//
// 3. El bloque de encabezado repetido por página (`ESTADO DE CUENTA AL...` /
//    `CLIENTE:...` / `Página: n de N` / nombre-y-dirección-del-cliente en
//    texto libre / `DETALLE DE OPERACIONES` / encabezado de columnas) NO se
//    puede descartar línea por línea con un denylist de regex, porque
//    incluye texto libre arbitrario (nombre/dirección del cliente) que no es
//    matcheable de forma genérica. En cambio, se descarta por POSICIÓN
//    ESTRUCTURAL: al detectar un cambio de página dentro de DETALLE, se
//    entra en modo "saltando encabezado" y se descarta TODO hasta volver a
//    ver el encabezado de columnas (que sí es reconocible), momento en el
//    que se reanuda el procesamiento normal. Esto asume que el encabezado de
//    columnas se repite en CADA página del documento (verificado
//    empíricamente: así ocurre en las 237 páginas de la muestra real). Esa
//    asunción NO tenía guard de límite por sí sola: si alguna página futura
//    no repitiera el encabezado, el modo "saltando" quedaba en `true` para
//    siempre y descartaba en silencio el resto del documento. Por eso el
//    modo "saltando" también vigila si aparece una línea HORA de cierre o un
//    inicio de movimiento real (contenido real de la sección DETALLE) antes
//    de volver a ver el encabezado: en ese caso la asunción falló y se falla
//    ruidosamente (422 LAYOUT_NO_RECONOCIDO) en vez de seguir descartando.
//
// 4. Los totales declarados (`( + ) N Depósitos $X` / `( - ) N Retiros $Y`)
//    aparecen en Banamex ANTES del encabezado de columnas (en el resumen de
//    la primera página), a diferencia de BBVA, que los imprime AL FINAL de
//    la sección de detalle. Por eso se capturan durante PREAMBULO, no al
//    cerrar la sección en FIN. El self-check de totales/saldo (tasks.md
//    3.10, todavía no existe) es quien los compara contra la suma real.
//
// 5. "SALDO ANTERIOR" (el saldo de apertura) aparece DOS VECES en el PDF
//    real: una vez con signo "$" en el resumen de la primera página (ANTES
//    del encabezado de columnas, capturado en PREAMBULO como
//    `saldoAnterior`) y una segunda vez, SIN signo "$", inmediatamente
//    DESPUÉS del encabezado de columnas (ya dentro de DETALLE). Esta segunda
//    aparición es puramente redundante y se descarta como ruido genérico
//    (no hay movimiento abierto en ese punto, cae en la rama de descarte ya
//    existente). `saldoAnterior` es un campo NUEVO, puramente aditivo
//    (ningún consumidor existente de Fase 4 lo usa todavía), pensado para
//    que el self-check compartido (3.10) tenga de dónde partir la validación
//    de saldo corrido sin tener que re-parsear las VisualLines.
//
// 6. Una línea de inicio de movimiento mientras OTRO sigue abierto (sin su
//    línea HORA de cierre), una línea HORA sin ningún movimiento abierto, o
//    el fin de la sección con un movimiento todavía abierto son todos casos
//    de dato corrupto/layout no reconocido — igual que las guardas
//    CRITICAL #1/#2 de bbva.estado-cuenta.js, se falla ruidosamente
//    (422 LAYOUT_NO_RECONOCIDO) en vez de descartar en silencio o devolver
//    un movimiento sin importe.
//
// El self-check obligatorio de totales/saldo (design.md D.2 punto 6, tasks.md
// 3.10, PR3e) sigue siendo un helper COMPARTIDO con bbva.estado-cuenta.js
// (self-check.js). A diferencia de BBVA, acá `totalesDeclarados` YA usa los
// mismos nombres de campo que espera self-check.js (`depositos`/`retiros`),
// así que se pasa directo sin normalizar. `saldoAnterior` (campo propio de
// este banco, ver decisión de diseño #5) se pasa como `saldoInicial` — a
// diferencia de BBVA, que no declara un saldo de apertura separado y por eso
// ancla al primer saldo impreso.

const { UnprocessableError } = require('../../../shared/errors/AppError');
const { derivarBandasColumna, asignarColumnaPorX } = require('./pdf-lines');
const { derivarIdsBanamex } = require('../bank-ids');
const { validarEstadoCuenta } = require('./self-check');

const MESES_ABREV = {
  ENE: 1, FEB: 2, MAR: 3, ABR: 4, MAY: 5, JUN: 6,
  JUL: 7, AGO: 8, SEP: 9, OCT: 10, NOV: 11, DIC: 12,
};

const MESES_NOMBRE = {
  ENERO: 1, FEBRERO: 2, MARZO: 3, ABRIL: 4, MAYO: 5, JUNIO: 6,
  JULIO: 7, AGOSTO: 8, SEPTIEMBRE: 9, OCTUBRE: 10, NOVIEMBRE: 11, DICIEMBRE: 12,
};

const RE_CORTE = /ESTADO\s+DE\s+CUENTA\s+AL\s+(\d{1,2})\s+DE\s+([A-ZÑ]+)\s+DE\s+(\d{4})/i;
const RE_FECHA_TOKEN = /^(\d{2})$/;
const RE_MES_TOKEN = /^[A-ZÑ]{3}$/i;
// Verificación empírica 2026-12-09 contra el PDF real de Banamex (hallazgo
// confirmado, ver cabecera del archivo): pdfjs funde "DD MES" en UN solo
// TextItem (ej. "01 OCT"), a diferencia de los 2 tokens separados ("01" y
// "OCT") que asumían los fixtures sintéticos de PR3d.
const RE_FECHA_MES_UNIDO = /^(\d{2})\s+([A-ZÑ]{3})$/i;
const RE_FIN_SECCION = /\bSALDO\s+MINIMO\s+REQUERIDO\b|\bCOMISIONES\s+COBRADAS\b/i;
const RE_PIE_CONTROL = /^\d{6}\.[A-Z0-9]+\.OD\.\d{4}\.\d{2}$/i;
const RE_MONTO = /^\d{1,3}(,\d{3})*\.\d{2}$/;
const RE_HORA = /^HORA\s+\d{2}:\d{2}\s+SUC\s+\S+/i;
const RE_SALDO_ANTERIOR_DETALLE = /^SALDO\s+ANTERIOR\s+[\d,]+\.\d{2}$/i;
const RE_TOTAL_DEPOSITOS = /\(\s*\+\s*\)\s*(\d+)\s*Dep[oó]sitos\s*\$?([\d,]+\.\d{2})/i;
const RE_TOTAL_RETIROS = /\(\s*-\s*\)\s*(\d+)\s*Retiros\s*\$?([\d,]+\.\d{2})/i;
const RE_SALDO_ANTERIOR_RESUMEN = /Saldo\s+Anterior\s*\$?([\d,]+\.\d{2})/i;

// Tolerancia en puntos para considerar que el primer token de una línea cae
// dentro de la banda de la columna FECHA (decisión de diseño #1 — ver
// cabecera del archivo).
const TOLERANCIA_X_FECHA = 5;

const COLUMNAS_MONTO = [
  { nombre: 'retiros', patron: /^RETIROS$/i },
  { nombre: 'depositos', patron: /^DEP[OÓ]SITOS$/i },
];

function _parseMonto(str) {
  return parseFloat(String(str).replace(/,/g, ''));
}

function _lanzarLayoutNoReconocido(mensaje) {
  const err = new UnprocessableError(mensaje);
  err.code = 'LAYOUT_NO_RECONOCIDO';
  throw err;
}

function _esEncabezadoColumnas(linea) {
  const texto = linea.text.toUpperCase();
  return texto.includes('FECHA') && texto.includes('CONCEPTO')
    && texto.includes('RETIROS') && texto.includes('DEPOSITOS');
}

/**
 * Detección de inicio de movimiento: decisión de diseño #1 (ver cabecera del
 * archivo) — además del patrón de texto `DD MMM`, el primer token debe caer
 * dentro de la banda de la columna FECHA. Sin este chequeo de posición, texto
 * narrativo envuelto que coincide por casualidad con "NN XXX" (hallazgo
 * empírico real, ver cabecera) se confundiría con un inicio de movimiento.
 */
function _esInicioMovimiento(linea, xInicioFecha) {
  if (linea.tokens.length < 1) return false;
  if (xInicioFecha !== null && Math.abs(linea.tokens[0].x - xInicioFecha) > TOLERANCIA_X_FECHA) {
    return false;
  }
  // Formato real (verificación empírica 2026-12-09, ver RE_FECHA_MES_UNIDO):
  // "DD MES" fundido en UN solo token.
  if (RE_FECHA_MES_UNIDO.test(linea.tokens[0].str)) return true;
  // Formato legado/sintético (fixtures PR3d): "DD" y "MES" en 2 tokens
  // separados.
  if (linea.tokens.length < 2) return false;
  return RE_FECHA_TOKEN.test(linea.tokens[0].str) && RE_MES_TOKEN.test(linea.tokens[1].str);
}

/**
 * Resuelve el año calendario de un movimiento cuyo texto en el PDF solo trae
 * día+mes (sin año) — mismo criterio que bbva.estado-cuenta.js: el "corte"
 * es la fecha declarada en "ESTADO DE CUENTA AL", y un mes mayor al mes de
 * corte pertenece al año ANTERIOR (caso dic->ene).
 */
function _resolverAnio(mes, corte) {
  return mes > corte.mes ? corte.anio - 1 : corte.anio;
}

/**
 * Cierra (finaliza) un movimiento acumulado al llegar a su línea HORA y lo
 * convierte al shape de salida del contrato (design.md D.3).
 */
function _cerrarMovimiento(acumulado, idx, corte) {
  const concepto = [acumulado.descripcionBase, ...acumulado.cuerpo]
    .filter((t) => t && t.trim())
    .join(' | ');

  const columna = asignarColumnaPorX(acumulado.importeToken.xEnd, acumulado.bandasColumna);
  if (!columna) {
    _lanzarLayoutNoReconocido(
      `No se pudo determinar si el movimiento #${idx} es retiro o depósito (columna no reconocida).`,
    );
  }
  const monto = _parseMonto(acumulado.importeToken.str);
  const deposito = columna === 'depositos' ? monto : null;
  const retiro = columna === 'retiros' ? monto : null;

  const saldo = acumulado.saldoToken ? _parseMonto(acumulado.saldoToken.str) : null;

  const { numeroAutorizacion, referenciaNumerica } = derivarIdsBanamex(concepto);

  const anio = _resolverAnio(acumulado.mes, corte);
  const fecha = new Date(Date.UTC(anio, acumulado.mes - 1, acumulado.dia, 12));

  return {
    idx,
    fecha,
    concepto,
    deposito,
    retiro,
    saldo,
    numeroAutorizacion,
    referenciaNumerica,
  };
}

/**
 * Propaga el saldo del ÚLTIMO movimiento de cada día (el único donde Banamex
 * lo imprime) hacia atrás, a los movimientos anteriores del MISMO día que no
 * lo traen impreso — mismo criterio que bbva.estado-cuenta.js#_propagarSaldoDiario.
 */
function _propagarSaldoDiario(movimientos) {
  let saldoVigente = null;
  let claveDiaVigente = null;

  for (let i = movimientos.length - 1; i >= 0; i--) {
    const mov = movimientos[i];
    const claveDia = mov.fecha.getTime();
    if (mov.saldo !== null) {
      saldoVigente = mov.saldo;
      claveDiaVigente = claveDia;
    } else if (claveDia === claveDiaVigente) {
      mov.saldo = saldoVigente;
    }
  }
}

/**
 * Parsea las `VisualLine[]` de un estado de cuenta Banamex (ya extraídas por
 * pdf-lines.js#extraerLineasPdf) en movimientos estructurados.
 *
 * @param {Array} lineasVisuales - VisualLine[] en orden de aparición (página,
 *   luego Y descendente), tal como las devuelve extraerLineasPdf.
 * @returns {{ lineas: Array, corte: {dia:number,mes:number,anio:number},
 *   totalesDeclarados: ?Object, saldoAnterior: ?number }}
 */
function parseEstadoCuentaBanamex(lineasVisuales) {
  let estado = 'PREAMBULO';
  let corte = null;
  let bandasColumna = null;
  let xInicioFecha = null;
  let movimientoAbierto = null;
  let totalesDeclarados = { depositos: null, retiros: null };
  let saldoAnterior = null;
  let paginaActual = null;
  let saltandoEncabezadoPagina = false;

  const movimientos = [];
  let siguienteIdx = 1;

  for (const linea of lineasVisuales) {
    const texto = linea.text;

    if (estado === 'PREAMBULO') {
      const corteMatch = texto.match(RE_CORTE);
      if (corteMatch) {
        const [, dia, mesNombre, anio] = corteMatch;
        const mes = MESES_NOMBRE[mesNombre.toUpperCase()];
        if (!mes) {
          _lanzarLayoutNoReconocido(`Nombre de mes no reconocido ("${mesNombre}") en el corte del estado de cuenta Banamex.`);
        }
        corte = { dia: Number(dia), mes, anio: Number(anio) };
        continue;
      }

      const depMatch = texto.match(RE_TOTAL_DEPOSITOS);
      if (depMatch) {
        totalesDeclarados.depositos = { cantidad: Number(depMatch[1]), monto: _parseMonto(depMatch[2]) };
        continue;
      }
      const retMatch = texto.match(RE_TOTAL_RETIROS);
      if (retMatch) {
        totalesDeclarados.retiros = { cantidad: Number(retMatch[1]), monto: _parseMonto(retMatch[2]) };
        continue;
      }
      const saldoAnteriorMatch = texto.match(RE_SALDO_ANTERIOR_RESUMEN);
      if (saldoAnteriorMatch) {
        saldoAnterior = _parseMonto(saldoAnteriorMatch[1]);
        continue;
      }

      if (_esEncabezadoColumnas(linea)) {
        if (!corte) {
          _lanzarLayoutNoReconocido(
            'Se encontró el encabezado de columnas antes que el corte (ESTADO DE CUENTA AL) del estado de cuenta Banamex.',
          );
        }
        bandasColumna = derivarBandasColumna(linea, COLUMNAS_MONTO);
        const nombresFaltantes = COLUMNAS_MONTO
          .map((c) => c.nombre)
          .filter((nombre) => !(nombre in bandasColumna));
        if (nombresFaltantes.length > 0) {
          _lanzarLayoutNoReconocido(
            `No se reconocieron todas las columnas de monto esperadas del estado de cuenta Banamex (faltan: ${nombresFaltantes.join(', ')}).`,
          );
        }
        xInicioFecha = linea.tokens[0].x;
        paginaActual = linea.page;
        estado = 'DETALLE';
      }
      continue;
    }

    if (estado === 'DETALLE') {
      // Decisión de diseño #3 (ver cabecera): al cambiar de página, descartar
      // todo hasta volver a ver el encabezado de columnas repetido — esto
      // cubre el nombre/dirección del cliente (texto libre, no matcheable).
      // Este chequeo (y el modo "saltando" que dispara) se evalúa ANTES que
      // cualquier otro chequeo de esta sección — incluido RE_FIN_SECCION —
      // porque si el fin de la sección aparece mientras el encabezado
      // todavía no se volvió a reconocer en la página nueva, la asunción de
      // la decisión #3 ya falló igual que si hubiera aparecido contenido
      // real de movimientos (ver guard de abajo). Evaluar RE_FIN_SECCION
      // antes de este chequeo dejaría pasar ese caso sin ninguna señal.
      if (linea.page !== paginaActual) {
        paginaActual = linea.page;
        saltandoEncabezadoPagina = true;
      }
      if (saltandoEncabezadoPagina) {
        if (_esEncabezadoColumnas(linea)) {
          saltandoEncabezadoPagina = false;
        } else if (RE_FIN_SECCION.test(texto) || RE_HORA.test(texto) || _esInicioMovimiento(linea, xInicioFecha)) {
          // Guard: si en modo "saltando encabezado" aparece el fin de la
          // sección, una línea HORA de cierre o un inicio de movimiento
          // real, el encabezado de columnas esperado NUNCA se volvió a
          // encontrar en esta página nueva (la asunción de la decisión de
          // diseño #3 falló) y seguir descartando líneas perdería contenido
          // real en silencio (o, en el caso del fin de sección, cerraría la
          // sección como si todo estuviera en orden). Fallar ruidosamente en
          // vez de devolver `movimientos[]` truncado sin ninguna señal.
          _lanzarLayoutNoReconocido(
            'Se cambió de página dentro de la sección DETALLE del estado de cuenta Banamex y nunca se volvió a encontrar el encabezado de columnas antes de contenido real de movimientos (layout no reconocido).',
          );
        }
        continue;
      }

      if (RE_FIN_SECCION.test(texto)) {
        if (movimientoAbierto) {
          _lanzarLayoutNoReconocido(
            'El estado de cuenta Banamex terminó con un movimiento abierto que nunca recibió su línea HORA de cierre.',
          );
        }
        estado = 'FIN';
        continue;
      }

      if (RE_PIE_CONTROL.test(texto)) continue; // código de control de pie de página

      if (RE_SALDO_ANTERIOR_DETALLE.test(texto)) continue; // redundante con PREAMBULO (decisión #5)

      if (RE_HORA.test(texto)) {
        if (!movimientoAbierto) {
          _lanzarLayoutNoReconocido(
            'Se encontró una línea HORA de cierre sin ningún movimiento abierto en el estado de cuenta Banamex.',
          );
        }
        const montos = linea.tokens.filter((t) => RE_MONTO.test(t.str));
        if (montos.length === 0) {
          _lanzarLayoutNoReconocido(
            'No se encontró el importe de un movimiento Banamex (línea HORA sin importe reconocible).',
          );
        }
        movimientoAbierto.importeToken = montos[0];
        movimientoAbierto.saldoToken = montos[1] || null;

        movimientos.push(_cerrarMovimiento(movimientoAbierto, siguienteIdx, corte));
        siguienteIdx += 1;
        movimientoAbierto = null;
        continue;
      }

      if (_esInicioMovimiento(linea, xInicioFecha)) {
        if (movimientoAbierto) {
          _lanzarLayoutNoReconocido(
            'Se encontró un nuevo movimiento Banamex antes de cerrar el anterior con su línea HORA.',
          );
        }

        // Formato real vs. legado/sintético (ver RE_FECHA_MES_UNIDO y nota de
        // cabecera, verificación empírica 2026-12-09): "DD MES" puede venir
        // en 1 solo token fundido (real) o en 2 tokens separados (fixtures
        // de PR3d).
        const matchUnido = linea.tokens[0].str.match(RE_FECHA_MES_UNIDO);
        let diaStr;
        let mesAbrevStr;
        let resto;
        if (matchUnido) {
          [, diaStr, mesAbrevStr] = matchUnido;
          resto = linea.tokens.slice(1);
        } else {
          diaStr = linea.tokens[0].str;
          mesAbrevStr = linea.tokens[1].str;
          resto = linea.tokens.slice(2);
        }

        const mes = MESES_ABREV[mesAbrevStr.toUpperCase()];
        if (!Number.isInteger(mes) || mes < 1 || mes > 12) {
          _lanzarLayoutNoReconocido(
            `Abreviatura de mes no reconocida ("${mesAbrevStr}") en una fecha de movimiento Banamex.`,
          );
        }

        movimientoAbierto = {
          dia: Number(diaStr),
          mes,
          descripcionBase: resto.map((t) => t.str).join(' '),
          cuerpo: [],
          bandasColumna,
        };
        continue;
      }

      if (movimientoAbierto) {
        movimientoAbierto.cuerpo.push(texto);
      }
      // Sin movimiento abierto y sin match de lo anterior: ruido de layout
      // (ej. línea en blanco residual) -> descartar.
      continue;
    }

    // estado === 'FIN': páginas de CFDI/comisiones/glosario, se descartan todas.
  }

  if (!bandasColumna) {
    _lanzarLayoutNoReconocido(
      'No se encontró el encabezado de columnas (FECHA/CONCEPTO/RETIROS/DEPOSITOS/SALDO) del estado de cuenta Banamex.',
    );
  }

  // Guard POST-LOOP (mismo nivel que los de !bandasColumna y
  // movimientoAbierto): si el documento se terminó (EOF) mientras el modo
  // "saltando encabezado" seguía activo (la asunción de la decisión de
  // diseño #3 falló y el documento nunca llegó siquiera a RE_FIN_SECCION ni
  // a una línea HORA/inicio de movimiento reconocible), fallar ruidosamente
  // en vez de devolver `movimientos[]` truncado en silencio.
  if (saltandoEncabezadoPagina) {
    _lanzarLayoutNoReconocido(
      'El estado de cuenta Banamex terminó (EOF) dentro de la sección DETALLE sin que el encabezado de columnas volviera a aparecer tras un cambio de página (layout no reconocido).',
    );
  }

  if (movimientoAbierto) {
    _lanzarLayoutNoReconocido(
      'El estado de cuenta Banamex terminó con un movimiento abierto que nunca recibió su línea HORA de cierre.',
    );
  }

  // Self-check obligatorio (design.md D.2 punto 6, tasks.md 3.10): se corre
  // SIEMPRE, ANTES de propagar el saldo (ver contrato de llamada en
  // self-check.js), para poder distinguir un saldo REALMENTE impreso de uno
  // rellenado por `_propagarSaldoDiario`.
  validarEstadoCuenta({
    lineas: movimientos,
    totalesDeclarados,
    saldoInicial: saldoAnterior,
  });

  _propagarSaldoDiario(movimientos);

  return {
    lineas: movimientos,
    corte,
    totalesDeclarados,
    saldoAnterior,
  };
}

module.exports = {
  parseEstadoCuentaBanamex,
};
