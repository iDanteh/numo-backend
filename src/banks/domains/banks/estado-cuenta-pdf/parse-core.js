'use strict';

// parse-core.js — implementación REAL (pesada, CPU-bound) de parseEstadoCuentaReal,
// extraída verbatim de index.js (Fase 3, PR3e) para que pueda correr DENTRO de un
// worker thread (ver pdf-worker-entry.js/pdf-worker-pool.js, Fase 5 — fix del
// hallazgo BLOCKER de resiliencia: un PDF de 200+ páginas bloqueaba el único hilo
// de Node, congelando TODO el backend mientras se parseaba). `index.js` sigue
// siendo el único punto de entrada público (mismo nombre/contrato
// `parseEstadoCuentaReal(buffer, banco)`), ahora como un dispatcher delgado hacia
// el pool — este archivo es un detalle de implementación interno, nunca se
// importa fuera de este directorio.

const { extraerLineasPdf } = require('./pdf-lines');
const { parseEstadoCuentaBBVA } = require('./bbva.estado-cuenta');
const { parseEstadoCuentaBanamex } = require('./banamex.estado-cuenta');
const { parseEstadoCuentaAzteca } = require('./azteca.estado-cuenta');
const { parseEstadoCuentaSantander } = require('./santander.estado-cuenta');
const { BadRequestError } = require('../../../shared/errors/AppError');

// Cada entrada adapta la forma de salida propia de su máquina de estados al
// contrato COMÚN que esta función necesita armar: `{lineas, periodo, totalesDeclarados}`.
// `periodo` se normaliza acá a `{desde, hasta}` para todos los bancos (design.md
// D.3 "meta.periodo"), aunque Banamex solo declara el corte (`hasta`) — su
// estado de cuenta nunca imprime una fecha de inicio explícita (a diferencia
// de BBVA, que sí imprime "Periodo DEL ... AL ..."), así que `desde` queda
// `null` para Banamex: es fiel a lo que el PDF realmente declara, no un dato
// inventado. Azteca (PR3g) sí declara periodo completo (desde/hasta), igual
// que BBVA, pero su `totalesDeclarados` siempre es `null` — ver
// azteca.estado-cuenta.js punto 6 de su cabecera (sin `cantidad` declarada, el
// self-check compartido no puede validar esa pieza honestamente).
const PARSERS = {
  BBVA: (lineasVisuales) => {
    const { lineas, periodo, totalesDeclarados } = parseEstadoCuentaBBVA(lineasVisuales);
    return { lineas, periodo, totalesDeclarados };
  },
  Banamex: (lineasVisuales) => {
    const { lineas, corte, totalesDeclarados } = parseEstadoCuentaBanamex(lineasVisuales);
    return { lineas, periodo: { desde: null, hasta: corte }, totalesDeclarados };
  },
  Azteca: (lineasVisuales) => {
    const { lineas, periodo, totalesDeclarados } = parseEstadoCuentaAzteca(lineasVisuales);
    return { lineas, periodo, totalesDeclarados };
  },
  Santander: (lineasVisuales) => {
    const { lineas, periodo, totalesDeclarados } = parseEstadoCuentaSantander(lineasVisuales);
    return { lineas, periodo, totalesDeclarados };
  },
};

/**
 * Parsea un estado de cuenta real en PDF (BBVA o Banamex) a movimientos
 * estructurados, con el self-check obligatorio de totales/saldo ya aplicado
 * (design.md D.2 punto 6 / D.3, tasks.md 3.10 — corre DENTRO de cada máquina
 * de estados, ver bbva.estado-cuenta.js/banamex.estado-cuenta.js).
 *
 * Tabla de errores completa (design.md D.4): `banco` no soportado -> 400
 * `BANCO_NO_SOPORTADO` (este módulo); buffer no-PDF/cifrado-corrupto/sin
 * texto/demasiado grande -> 422 (pdf-lines.js, PR3b); encabezado de columnas
 * no reconocido o layout inesperado -> 422 `LAYOUT_NO_RECONOCIDO` (máquina de
 * estados del banco); totales o saldo que no cuadran -> 422
 * `ESTADO_CUENTA_INCONSISTENTE` (self-check.js).
 *
 * @param {Buffer} buffer - contenido del PDF
 * @param {string} banco - 'BBVA' | 'Banamex' | 'Azteca', elegido por el usuario al subir
 *   el archivo (ver nota de detección de banco en la cabecera del archivo)
 * @returns {Promise<{
 *   lineas: Array<{idx:number,fecha:Date,concepto:string,deposito:?number,retiro:?number,saldo:?number,numeroAutorizacion:?string,referenciaNumerica:?string}>,
 *   meta: {banco:string, periodo:{desde:?Object,hasta:Object}, cuentaUltimos4:?string, totalesDeclarados:?Object, paginas:number}
 * }>}
 */
async function parseEstadoCuentaReal(buffer, banco) {
  const parser = PARSERS[banco];
  if (!parser) {
    const err = new BadRequestError(`Banco no soportado para estado de cuenta real: ${banco}`);
    err.code = 'BANCO_NO_SOPORTADO';
    throw err;
  }

  const { lineas: lineasVisuales, numPaginas } = await extraerLineasPdf(buffer);
  const { lineas, periodo, totalesDeclarados } = parser(lineasVisuales);

  return {
    lineas,
    meta: {
      banco,
      periodo,
      // GAP CONOCIDO (flaggeado, no inventado): ni bbva.estado-cuenta.js ni
      // banamex.estado-cuenta.js extraen hoy la cuenta enmascarada del
      // encabezado del PDF (design.md D.3 la lista en `meta`, pero ninguna
      // máquina de estados la captura todavía — tarea no asignada a PR3e).
      // `null` es más honesto que inventar un regex sin verificación
      // empírica contra el PDF real de cada banco.
      cuentaUltimos4: null,
      totalesDeclarados,
      paginas: numPaginas,
    },
  };
}

module.exports = {
  parseEstadoCuentaReal,
};
