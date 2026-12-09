'use strict';

// bbva.estado-cuenta.js — Fase 3 (PR3c) de "Conciliación Bancaria contra
// Estado de Cuenta Real" (design.md sección D.2, tasks.md 3.6-3.7, topic
// sdd/conciliacion-bancaria-estado-cuenta-real).
//
// Máquina de estados PURA (sin I/O) que interpreta las `VisualLine[]` que
// produce pdf-lines.js#extraerLineasPdf para el layout específico de BBVA, y
// arma movimientos estructurados con la forma EXACTA que ya consume
// conciliacion-real.service.js (Fase 4, NO MODIFICAR esa forma):
// `{idx,fecha,concepto,deposito,retiro,saldo,numeroAutorizacion,
// referenciaNumerica}`, MÁS el campo nuevo y opcional `saldoOperacion`
// (ver bloque "Dos saldos por día" más abajo).
//
// Dos saldos por día (verificación empírica contra PDF real de BBVA,
// 2026-12-09, confirmado por el usuario): el encabezado de columnas imprime
// DOS saldos en este orden, inmediatamente después del monto cargo/abono de
// la línea de cierre del día: `SALDO OPERACIÓN` y luego `SALDO LIQUIDACIÓN`.
// Cuando la fecha OPER != fecha LIQ (algo frecuente: ~17/29 días en una
// muestra real) ambos valores DIFIEREN, a veces por montos grandes. Decisión
// de diseño confirmada con el usuario:
//   - `saldo` (el campo YA consumido por conciliacion-real.service.js, Fase 4
//     cerrada) pasa a representar el SALDO LIQUIDACIÓN — es el saldo
//     relevante para conciliación bancaria real (dinero ya aplicado), no el
//     de operación (puede incluir movimientos del mismo día aún no
//     liquidados). Esto NO rompe Fase 4: se confirmó por lectura/grep que
//     conciliacion-real.service.js solo pasa `linea.saldo` tal cual, sin
//     asumir en ningún lado que significaba "operación".
//   - `saldoOperacion` es un campo NUEVO y OPCIONAL, puramente aditivo, que
//     expone el SALDO OPERACIÓN por separado (el usuario pidió explícitamente
//     guardar AMBOS valores, no elegir uno solo). Solo existe en BBVA por
//     ahora; Banamex (PR3d, tasks.md 3.8-3.9) no tiene por qué reproducir este
//     mismo layout de 2 saldos sin verificarlo primero contra su propio PDF
//     real.
//   - Si la línea de cierre del día solo trae UN token numérico de saldo (en
//     vez de 2), se asume que ese día OPER y LIQ coincidieron y el banco
//     colapsó visualmente ambos saldos en un solo valor: `saldoOperacion`
//     queda IGUAL a `saldo` (nunca `null` cuando sí hubo saldo impreso ese
//     día) — no se asume "dato faltante", porque BBVA siempre imprime saldo
//     en el último movimiento del día (design.md D.1) y la ausencia de un
//     segundo token es la única explicación consistente con esa garantía.
//
// Estados: PREAMBULO (antes del encabezado de columnas: lee el período y
// deriva las bandas de columna CARGOS/ABONOS) -> DETALLE (movimientos reales,
// agrupando 1-4 líneas de continuación por movimiento, un movimiento abierto
// se mantiene a través de saltos de página) -> FIN (a partir de "Total de
// Movimientos": el resto del documento son páginas de resumen/glosario, se
// descartan por completo).
//
// Identificadores (design.md D.2 punto 4): `numeroAutorizacion` reusa
// VERBATIM las guardas de bank-ids.js#derivarIdsBBVA sobre el `concepto` ya
// armado (mismas guardas que protegen el dedup de bank.service.js: FUNDACION
// BBVA, TPV, SICOCO, TARJETAS BANCARIAS, cuenta enmascarada — ver ese archivo
// para el detalle de cada caso real). `referenciaNumerica`, en cambio, NO usa
// el `referenciaNumerica` que devuelve `derivarIdsBBVA`: esa parte de la
// función fue diseñada para el Excel viejo, que NUNCA traía un campo "Ref."
// propio y solo infiere referencia de patrones como "COMPENSACION DE"/
// "FOLIO:" dentro del concepto. El PDF real SÍ imprime un campo "Ref. X"
// explícito por movimiento (design.md D.1), así que acá se extrae directo de
// ese token: numérico -> normalizado (ceros a la izquierda fuera, todo-ceros
// -> null, mismo criterio que normalizeAuthNum/buildBanamex); no numérico
// (ej. "Ref. COMP SPEI") -> null, porque design.md dice literalmente
// "referenciaNumerica = numeric Ref. value" (tasks.md 3.6 lista explícitamente
// este caso como fixture a cubrir). Esto significa que un patrón tipo
// "FOLIO:0097" dentro del concepto NUNCA alimenta referenciaNumerica acá
// (a diferencia del Excel viejo) — es una decisión deliberada, no un olvido.
//
// El self-check obligatorio de totales/saldo (design.md D.2 punto 6, tasks.md
// 3.10, PR3e) es un helper COMPARTIDO con banamex.estado-cuenta.js
// (self-check.js). Se invoca ACÁ mismo, al final de parseEstadoCuentaBBVA,
// usando `movimientos` SIN PROPAGAR (antes de `_propagarSaldoDiario`, ver
// contrato de llamada documentado en self-check.js) y pasándole
// `totalesDeclarados` ya NORMALIZADO de `{cargos,abonos}` a
// `{retiros,depositos}` (self-check.js no sabe de bancos). BBVA no declara un
// saldo de apertura separado (a diferencia de Banamex, que sí imprime "Saldo
// Anterior"), así que se le pasa `saldoInicial: null` — self-check.js ancla
// entonces al primer saldo impreso del documento.

const { UnprocessableError } = require('../../../shared/errors/AppError');
const { derivarBandasColumna, asignarColumnaPorX } = require('./pdf-lines');
const { derivarIdsBBVA, normalizeAuthNum } = require('../bank-ids');
const { validarEstadoCuenta } = require('./self-check');

const MESES = {
  ENE: 1, FEB: 2, MAR: 3, ABR: 4, MAY: 5, JUN: 6,
  JUL: 7, AGO: 8, SEP: 9, OCT: 10, NOV: 11, DIC: 12,
};

const RE_PERIODO = /PERIODO\s+DEL\s+(\d{2})\/(\d{2})\/(\d{4})\s+AL\s+(\d{2})\/(\d{2})\/(\d{4})/i;
const RE_FECHA_TOKEN = /^(\d{2})\/([A-ZÑ]{3})$/i;
const RE_PIE_BANCO = /^BBVA\s+MEXICO\b/i;
const RE_FIN_SECCION = /\bTOTAL\s+DE\s+MOVIMIENTOS\b/i;
const RE_MONTO = /^\d{1,3}(,\d{3})*\.\d{2}$/;
const RE_REF = /\bRef\.\s*(\S+)/i;
const RE_TOTALES = /CARGOS\s+(\d+)\s+\$?([\d,]+\.\d{2}).*ABONOS\s+(\d+)\s+\$?([\d,]+\.\d{2})/is;

// Tolerancia del "margen" de descarte por banda-X del aviso de página 1
// (design.md D.2 punto 3: "lines outside the description band"). El aviso se
// imprime a la izquierda del borde de la columna FECHA — cualquier línea cuyo
// primer token caiga más a la izquierda que ese borde (con este margen) se
// descarta como ruido, SIN IMPORTAR si hay o no un movimiento abierto en ese
// momento — así se cubre también el caso "interleaved" entre 2 movimientos,
// no solo antes del primero.
const MARGEN_BANDA_DESCRIPCION = 5;

const COLUMNAS_MONTO = [
  { nombre: 'cargos', patron: /^CARGOS$/i },
  { nombre: 'abonos', patron: /^ABONOS$/i },
];

function _parseMonto(str) {
  return parseFloat(String(str).replace(/,/g, ''));
}

function _esInicioMovimiento(linea) {
  return linea.tokens.length >= 4
    && RE_FECHA_TOKEN.test(linea.tokens[0].str)
    && RE_FECHA_TOKEN.test(linea.tokens[1].str);
}

function _esEncabezadoColumnas(linea) {
  const texto = linea.text.toUpperCase();
  return texto.includes('FECHA') && texto.includes('CARGOS') && texto.includes('ABONOS');
}

function _lanzarLayoutNoReconocido(mensaje) {
  const err = new UnprocessableError(mensaje);
  err.code = 'LAYOUT_NO_RECONOCIDO';
  throw err;
}

/**
 * Resuelve el año calendario de un movimiento cuyo texto en el PDF solo trae
 * día+mes (sin año) — design.md D.1: "the year comes from the period header
 * ... a month later than the cut-off month means the previous year". El
 * "corte" es el FIN del período declarado (`periodo.hasta`): un mes mayor al
 * mes de corte pertenece al año ANTERIOR (caso dic->ene: corte = enero, un
 * movimiento de diciembre usa el año anterior al de corte; un movimiento de
 * enero usa el mismo año que el corte).
 */
function _resolverAnio(mes, periodoHasta) {
  return mes > periodoHasta.mes ? periodoHasta.anio - 1 : periodoHasta.anio;
}

/**
 * Cierra (finaliza) un movimiento acumulado y lo convierte al shape de salida
 * del contrato (design.md D.3). `idx` ya viene asignado por el caller
 * (contador global y secuencial del documento completo).
 */
function _cerrarMovimiento(acumulado, idx, periodoHasta) {
  const concepto = [acumulado.descripcionBase, ...acumulado.cuerpo]
    .filter((t) => t && t.trim())
    .join(' | ');

  const columna = asignarColumnaPorX(acumulado.importeToken.xEnd, acumulado.bandasColumna);
  if (!columna) {
    _lanzarLayoutNoReconocido(
      `No se pudo determinar si el movimiento #${idx} es cargo o abono (columna no reconocida).`,
    );
  }
  const monto = _parseMonto(acumulado.importeToken.str);
  const deposito = columna === 'abonos' ? monto : null;
  const retiro = columna === 'cargos' ? monto : null;

  // saldoOperacion/saldo (=LIQUIDACIÓN): ver bloque "Dos saldos por día" en
  // la cabecera del archivo. Si solo se imprimió un token de saldo, se asume
  // colapso OPER=LIQ y saldoOperacion queda igual a saldo (nunca null cuando
  // sí hubo saldo impreso).
  const saldoOperacion = acumulado.saldoOperacionToken
    ? _parseMonto(acumulado.saldoOperacionToken.str)
    : null;
  const saldo = acumulado.saldoLiquidacionToken
    ? _parseMonto(acumulado.saldoLiquidacionToken.str)
    : saldoOperacion;

  // numeroAutorizacion: reusa VERBATIM las guardas de bank-ids.js sobre el
  // concepto ya armado. Se descarta deliberadamente el `referenciaNumerica`
  // que también devuelve derivarIdsBBVA (ver comentario de cabecera: ese
  // campo era un fallback del Excel viejo sin "Ref." propio).
  const { numeroAutorizacion: autBruto } = derivarIdsBBVA(concepto);
  const numeroAutorizacion = normalizeAuthNum(autBruto);

  let referenciaNumerica = null;
  const refMatch = concepto.match(RE_REF);
  if (refMatch) {
    const refBruto = refMatch[1];
    if (/^\d+$/.test(refBruto)) {
      const normalizada = normalizeAuthNum(refBruto);
      referenciaNumerica = normalizada === '0' ? null : normalizada;
    }
    // No numérico (ej. "Ref. COMP SPEI") -> queda null: design.md dice
    // literalmente "referenciaNumerica = numeric Ref. value".
  }

  const anio = _resolverAnio(acumulado.mes, periodoHasta);
  const fecha = new Date(Date.UTC(anio, acumulado.mes - 1, acumulado.dia, 12));

  return {
    idx,
    fecha,
    concepto,
    deposito,
    retiro,
    saldo,
    saldoOperacion,
    numeroAutorizacion,
    referenciaNumerica,
  };
}

/**
 * Propaga el saldo del ÚLTIMO movimiento de cada día (el único donde BBVA lo
 * imprime, design.md D.1) hacia atrás, a los movimientos anteriores del MISMO
 * día que no lo traen impreso (design.md D.2 punto 5 / tasks.md paso 5).
 * Recorre de atrás hacia adelante: el saldo "vigente" se resetea en cuanto
 * cambia el día (vía `fecha.getTime()` como clave), para no filtrar el saldo
 * de un día a los movimientos sin saldo de OTRO día.
 *
 * Propaga TAMBIÉN `saldoOperacion` con la misma lógica (mismo movimiento de
 * cierre de día que trae `saldo` es el que trae `saldoOperacion`, así que
 * comparten el mismo "vigente" y la misma clave de día — ver bloque "Dos
 * saldos por día" en la cabecera del archivo).
 */
function _propagarSaldoDiario(movimientos) {
  let saldoVigente = null;
  let saldoOperacionVigente = null;
  let claveDiaVigente = null;

  for (let i = movimientos.length - 1; i >= 0; i--) {
    const mov = movimientos[i];
    const claveDia = mov.fecha.getTime();
    if (mov.saldo !== null) {
      saldoVigente = mov.saldo;
      saldoOperacionVigente = mov.saldoOperacion;
      claveDiaVigente = claveDia;
    } else if (claveDia === claveDiaVigente) {
      mov.saldo = saldoVigente;
      mov.saldoOperacion = saldoOperacionVigente;
    }
  }
}

/**
 * Parsea las `VisualLine[]` de un estado de cuenta BBVA (ya extraídas por
 * pdf-lines.js#extraerLineasPdf) en movimientos estructurados.
 *
 * @param {Array} lineasVisuales - VisualLine[] en orden de aparición (página,
 *   luego Y descendente), tal como las devuelve extraerLineasPdf.
 * @returns {{ lineas: Array, periodo: {desde:Object,hasta:Object},
 *   totalesDeclarados: ?Object }}
 */
function parseEstadoCuentaBBVA(lineasVisuales) {
  let estado = 'PREAMBULO';
  let periodo = null;
  let bandasColumna = null;
  let xInicioDescripcion = null;
  let movimientoAbierto = null;
  let totalesDeclarados = null;

  const movimientos = [];
  let siguienteIdx = 1;

  const cerrarSiHayAbierto = () => {
    if (movimientoAbierto) {
      movimientos.push(_cerrarMovimiento(movimientoAbierto, siguienteIdx, periodo.hasta));
      siguienteIdx += 1;
      movimientoAbierto = null;
    }
  };

  for (const linea of lineasVisuales) {
    const texto = linea.text;

    if (estado === 'PREAMBULO') {
      const periodoMatch = texto.match(RE_PERIODO);
      if (periodoMatch) {
        const [, dD, mD, aD, dH, mH, aH] = periodoMatch;
        periodo = {
          desde: { dia: Number(dD), mes: Number(mD), anio: Number(aD) },
          hasta: { dia: Number(dH), mes: Number(mH), anio: Number(aH) },
        };
        continue;
      }
      if (_esEncabezadoColumnas(linea)) {
        if (!periodo) {
          _lanzarLayoutNoReconocido(
            'Se encontró el encabezado de columnas antes que el período del estado de cuenta BBVA.',
          );
        }
        bandasColumna = derivarBandasColumna(linea, COLUMNAS_MONTO);
        // Guard de confianza (CRITICAL #1, revisión de risk/resilience/
        // reliability sobre c8facfc0): el encabezado puede dar `true` en
        // _esEncabezadoColumnas (match por subcadena sobre el texto
        // concatenado) incluso si BBVA tokeniza CARGOS/ABONOS distinto y
        // derivarBandasColumna solo matchea UNA de las 2 columnas. Sin este
        // guard, asignarColumnaPorX siempre devuelve la banda más cercana
        // (nunca null con al menos 1 banda) y TODOS los movimientos del
        // documento terminarían clasificados bajo esa única columna. Se
        // valida acá, apenas reconocido el encabezado, para fallar de
        // inmediato en vez de esperar a que cada _cerrarMovimiento falle en
        // silencio.
        const nombresFaltantes = COLUMNAS_MONTO
          .map((c) => c.nombre)
          .filter((nombre) => !(nombre in bandasColumna));
        if (nombresFaltantes.length > 0) {
          _lanzarLayoutNoReconocido(
            `No se reconocieron todas las columnas de monto esperadas del estado de cuenta BBVA (faltan: ${nombresFaltantes.join(', ')}).`,
          );
        }
        xInicioDescripcion = linea.tokens[0].x;
        estado = 'DETALLE';
      }
      continue;
    }

    if (estado === 'DETALLE') {
      if (RE_FIN_SECCION.test(texto)) {
        cerrarSiHayAbierto();
        const totalesMatch = texto.match(RE_TOTALES);
        if (totalesMatch) {
          const [, cCant, cMonto, aCant, aMonto] = totalesMatch;
          totalesDeclarados = {
            cargos: { cantidad: Number(cCant), monto: _parseMonto(cMonto) },
            abonos: { cantidad: Number(aCant), monto: _parseMonto(aMonto) },
          };
        }
        estado = 'FIN';
        continue;
      }
      if (RE_PIE_BANCO.test(texto)) continue; // pie de página repetido
      if (_esEncabezadoColumnas(linea)) continue; // encabezado repetido por página
      if (linea.tokens[0] && linea.tokens[0].x < xInicioDescripcion - MARGEN_BANDA_DESCRIPCION) {
        continue; // aviso de página 1 (u otro texto fuera de la banda de descripción)
      }

      if (_esInicioMovimiento(linea)) {
        cerrarSiHayAbierto();

        const [t1, , , ...resto] = linea.tokens; // t1=fecha OPER; tokens[1]=fecha LIQ (descartada); tokens[2]=COD (descartado)
        const [dia, mesAbrev] = t1.str.split('/');
        const mes = MESES[mesAbrev.toUpperCase()];
        // CRITICAL #2 (revisión de risk/resilience/reliability sobre
        // c8facfc0): RE_FECHA_TOKEN acepta cualquier 2 dígitos + 3 letras, no
        // valida que sea una abreviatura de mes real. Sin este guard, un `mes`
        // undefined se propagaba sin validación hasta Date.UTC(anio, NaN,
        // dia, 12) -> Invalid Date silencioso, a diferencia de todos los
        // demás casos de layout mal formado de este archivo.
        if (!Number.isInteger(mes) || mes < 1 || mes > 12) {
          _lanzarLayoutNoReconocido(
            `Abreviatura de mes no reconocida ("${mesAbrev}") en una fecha de movimiento BBVA.`,
          );
        }

        const montoIdx = resto.findIndex((t) => RE_MONTO.test(t.str));
        if (montoIdx === -1) {
          _lanzarLayoutNoReconocido(
            'No se encontró el monto de un movimiento BBVA (línea de inicio sin importe reconocible).',
          );
        }
        const descripcionBase = resto.slice(0, montoIdx).map((t) => t.str).join(' ');
        const importeToken = resto[montoIdx];
        // BBVA imprime (cuando imprime saldo ese día) DOS tokens numéricos
        // seguidos tras el monto, en este orden: SALDO OPERACIÓN, luego
        // SALDO LIQUIDACIÓN (ver bloque "Dos saldos por día" en la cabecera
        // del archivo). Si solo hay un token, `saldoLiquidacionToken` queda
        // `null` acá y `_cerrarMovimiento` decide el colapso OPER=LIQ.
        const saldoOperacionToken = resto[montoIdx + 1] && RE_MONTO.test(resto[montoIdx + 1].str)
          ? resto[montoIdx + 1]
          : null;
        const saldoLiquidacionToken = resto[montoIdx + 2] && RE_MONTO.test(resto[montoIdx + 2].str)
          ? resto[montoIdx + 2]
          : null;

        movimientoAbierto = {
          dia: Number(dia),
          mes,
          descripcionBase,
          cuerpo: [],
          importeToken,
          saldoOperacionToken,
          saldoLiquidacionToken,
          bandasColumna,
        };
        continue;
      }

      if (movimientoAbierto) {
        movimientoAbierto.cuerpo.push(texto);
      }
      // Si no hay movimiento abierto y la línea no matchea nada de lo de
      // arriba, es ruido de layout (ej. línea en blanco residual) -> descartar.
      continue;
    }

    // estado === 'FIN': páginas de resumen/CFDI/glosario, se descartan todas.
  }

  if (!bandasColumna) {
    _lanzarLayoutNoReconocido(
      'No se encontró el encabezado de columnas (FECHA/CARGOS/ABONOS) del estado de cuenta BBVA.',
    );
  }

  cerrarSiHayAbierto(); // documento sin marcador de fin explícito (defensivo)

  // Self-check obligatorio (design.md D.2 punto 6, tasks.md 3.10): se corre
  // SIEMPRE, ANTES de propagar el saldo (ver contrato de llamada en
  // self-check.js), para poder distinguir un saldo REALMENTE impreso de uno
  // rellenado por `_propagarSaldoDiario`. `totalesDeclarados` se normaliza
  // acá de los nombres de campo de BBVA (cargos/abonos) a los nombres
  // bank-agnósticos que espera self-check.js (retiros/depositos) — cargos
  // son retiros, abonos son depósitos (ver design.md D.1/D.2).
  validarEstadoCuenta({
    lineas: movimientos,
    totalesDeclarados: totalesDeclarados
      ? { depositos: totalesDeclarados.abonos, retiros: totalesDeclarados.cargos }
      : null,
    saldoInicial: null, // BBVA no declara un saldo de apertura separado (ver cabecera del archivo)
  });

  _propagarSaldoDiario(movimientos);

  return { lineas: movimientos, periodo, totalesDeclarados };
}

module.exports = {
  parseEstadoCuentaBBVA,
};
