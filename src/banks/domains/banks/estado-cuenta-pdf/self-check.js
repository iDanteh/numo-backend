'use strict';

// self-check.js — Fase 3 (PR3e) de "Conciliación Bancaria contra Estado de
// Cuenta Real" (design.md sección D.2 punto 6, tasks.md 3.10, topic
// sdd/conciliacion-bancaria-estado-cuenta-real).
//
// Self-check OBLIGATORIO, COMPARTIDO entre bbva.estado-cuenta.js y
// banamex.estado-cuenta.js (ambos ya extraen fielmente `totalesDeclarados`
// —y Banamex además `saldoAnterior`— sin validarlos contra la suma real,
// delegando esa responsabilidad acá). Guarda contra el riesgo de fondo
// señalado repetidamente por 4R en PR3c/PR3d: ningún mecanismo detectaba
// automáticamente que el parser hubiera producido un resultado incorrecto o
// incompleto (columna mal asignada, movimiento perdido/duplicado) — hasta
// ahora todo dependía de guards puntuales de "layout no reconocido" que
// cubren casos específicos ya conocidos, pero nunca validaban el resultado
// AGREGADO contra lo que el propio PDF afirma que debería ser.
//
// CONTRATO DE LLAMADA (IMPORTANTE): cada máquina de estados debe invocar
// `validarEstadoCuenta` con `lineas` SIN PROPAGAR — es decir, ANTES de correr
// su `_propagarSaldoDiario` interno. Antes de propagar, `linea.saldo === null`
// significa "este movimiento no es el cierre del día" (dato real del PDF);
// después de propagar, todos los movimientos de un día comparten el mismo
// valor y esa distinción se pierde, lo que haría inútil el chequeo (b) de
// abajo (ya no se podría saber cuáles eran los saldos REALMENTE impresos).
//
// `totalesDeclarados` debe venir ya NORMALIZADO por el caller (bank-specific)
// a la forma `{depositos:{cantidad,monto}|null, retiros:{cantidad,monto}|null}`
// — BBVA mapea cargos->retiros/abonos->depositos antes de llamar acá (ver
// bbva.estado-cuenta.js), Banamex ya usa esos mismos nombres de campo
// directamente (ver banamex.estado-cuenta.js). Este módulo no sabe nada de
// bancos.

const { UnprocessableError } = require('../../../shared/errors/AppError');

// (a) Tolerancia para la suma de montos declarados vs. parseados: estos
// valores ya vienen a precisión de centavos en ambos lados (impreso por el
// banco / sumado por este código), así que 1 centavo cubre drift de punto
// flotante por acumulación de `+=` sobre cientos/miles de movimientos, sin
// esconder una discrepancia real (que, de existir, casi siempre es de pesos
// completos por un movimiento mal clasificado o faltante).
const TOLERANCIA_MONTO = 0.01;

// (b) Tolerancia para el saldo corrido: design.md D.2 punto 6 la fija
// explícitamente en ±0.005 (medio centavo) — más laxa que (a) porque acá el
// acumulado atraviesa TODO el período (cientos de movimientos) en vez de un
// subtotal por columna, así que se tolera medio centavo de drift de float
// antes de reportarlo como inconsistencia real.
const TOLERANCIA_SALDO = 0.005;

function _lanzarInconsistente(mensaje) {
  const err = new UnprocessableError(mensaje);
  err.code = 'ESTADO_CUENTA_INCONSISTENTE';
  throw err;
}

/**
 * (a) Valida que la CANTIDAD y la SUMA de depósitos/retiros de `lineas[]`
 * coincidan con los totales que el propio estado de cuenta declara (BBVA:
 * "Total de Movimientos"; Banamex: "( + ) N Depósitos" / "( - ) N Retiros").
 * Un lado `null` (el banco no imprimió ese total, o el regex que lo busca no
 * matcheó en este documento) se salta sin fallar: no hay nada contra qué
 * comparar, y fallar por un total ausente sería un falso positivo.
 *
 * @param {Array} lineas - movimientos ya parseados (`{deposito,retiro,...}`)
 * @param {{depositos:?{cantidad:number,monto:number}, retiros:?{cantidad:number,monto:number}}} totalesDeclarados
 */
function validarTotales(lineas, totalesDeclarados) {
  if (!totalesDeclarados) return;

  const grupos = [
    { nombre: 'depósitos', campo: 'deposito', declarado: totalesDeclarados.depositos },
    { nombre: 'retiros', campo: 'retiro', declarado: totalesDeclarados.retiros },
  ];

  for (const { nombre, campo, declarado } of grupos) {
    if (!declarado) continue;

    const coincidentes = lineas.filter((l) => l[campo] !== null && l[campo] !== undefined);
    const cantidad = coincidentes.length;
    const monto = coincidentes.reduce((acc, l) => acc + l[campo], 0);

    if (cantidad !== declarado.cantidad) {
      _lanzarInconsistente(
        `El conteo de ${nombre} no cuadra: el estado de cuenta declara ${declarado.cantidad} movimiento(s) pero se parsearon ${cantidad}.`,
      );
    }
    if (Math.abs(monto - declarado.monto) > TOLERANCIA_MONTO) {
      _lanzarInconsistente(
        `La suma de ${nombre} no cuadra: el estado de cuenta declara $${declarado.monto.toFixed(2)} pero la suma de los movimientos parseados es $${monto.toFixed(2)}.`,
      );
    }
  }
}

/**
 * (b) Valida un saldo corrido contra CADA saldo de cierre de día impreso en
 * el documento (±0.005). Arranca del saldo inicial (`saldoInicial`) si el
 * banco lo declara (Banamex: "Saldo Anterior"); si no (BBVA no imprime un
 * saldo de apertura separado), usa el PRIMER saldo impreso como ancla — eso
 * no valida que ese primer saldo en sí sea correcto, pero sí detecta
 * exactamente el mismo tipo de error (columna cargo/abono invertida, un
 * movimiento perdido o duplicado) en todo el resto del documento, que es el
 * objetivo real de esta guarda.
 *
 * Se RE-SINCRONIZA al valor impreso en cada punto de anclaje (en vez de
 * seguir acumulando sobre el valor calculado) para no arrastrar drift de
 * float entre muchos días — cada día parte "limpio" del último valor
 * confirmado por el propio PDF.
 *
 * @param {Array} lineas - movimientos ya parseados, en orden, SIN PROPAGAR
 *   (ver contrato de llamada en la cabecera del archivo)
 * @param {?number} saldoInicial - saldo de apertura declarado, o null si el
 *   banco no lo imprime por separado
 */
function validarSaldoCorrido(lineas, saldoInicial) {
  let saldoEsperado = saldoInicial !== null && saldoInicial !== undefined ? saldoInicial : null;

  for (const linea of lineas) {
    const delta = (linea.deposito || 0) - (linea.retiro || 0);
    if (saldoEsperado !== null) {
      saldoEsperado += delta;
    }

    const saldoImpreso = linea.saldo;
    if (saldoImpreso === null || saldoImpreso === undefined) continue;

    if (saldoEsperado === null) {
      // Sin ancla previa (ni saldoInicial ni un saldo impreso anterior): este
      // es el primer punto conocido del documento, se usa como ancla y no se
      // compara contra nada todavía.
      saldoEsperado = saldoImpreso;
      continue;
    }

    if (Math.abs(saldoEsperado - saldoImpreso) > TOLERANCIA_SALDO) {
      const fechaTxt = linea.fecha instanceof Date ? linea.fecha.toISOString().slice(0, 10) : String(linea.fecha);
      _lanzarInconsistente(
        `El saldo corrido no cuadra en el movimiento #${linea.idx} (${fechaTxt}): se esperaba $${saldoEsperado.toFixed(2)} pero el estado de cuenta imprime $${saldoImpreso.toFixed(2)}.`,
      );
    }
    saldoEsperado = saldoImpreso; // re-sincroniza al valor impreso, no arrastra drift
  }
}

/**
 * Self-check obligatorio (design.md D.2 punto 6): corre ambas validaciones,
 * (a) totales y (b) saldo corrido. Nunca devuelve nada — lanza 422
 * `ESTADO_CUENTA_INCONSISTENTE` ante CUALQUIER mismatch (nunca una respuesta
 * parcial). Si no lanza, el caller puede confiar en `lineas[]`.
 *
 * @param {{lineas:Array, totalesDeclarados:?Object, saldoInicial:?number}} args
 */
function validarEstadoCuenta({ lineas, totalesDeclarados, saldoInicial = null }) {
  validarTotales(lineas, totalesDeclarados);
  validarSaldoCorrido(lineas, saldoInicial);
}

module.exports = {
  validarEstadoCuenta,
  validarTotales,
  validarSaldoCorrido,
};
