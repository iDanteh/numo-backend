'use strict';

// index.js — Fase 3 (PR3e) de "Conciliación Bancaria contra Estado de Cuenta
// Real" (design.md sección D.3, tasks.md 3.11-3.13, topic
// sdd/conciliacion-bancaria-estado-cuenta-real).
//
// Único punto de entrada del pipeline de parseo de PDF. Desde la Fase 5 (fix
// del hallazgo BLOCKER de resiliencia de la review: parsear un PDF de 200+
// páginas es CPU-bound y síncrono, y antes corría en el único hilo de Node,
// bloqueando TODO el backend) este archivo es un dispatcher DELGADO: el
// contrato público `parseEstadoCuentaReal(buffer, banco) -> {lineas, meta}` no
// cambió, pero el trabajo pesado ahora corre en un worker thread dedicado
// (parse-core.js, vía pdf-worker-pool.js/pdf-worker-entry.js — mismo patrón
// que collection-requests/ocr-worker-pool.js). Quien ya importaba
// `parseEstadoCuentaReal` de acá (bank.routes.js) no necesita cambiar nada.
//
// Detección de banco (NO inventada acá): `banco` es un parámetro EXPLÍCITO
// que el caller debe pasar, exactamente como ya hace
// `bank.parser.js#parseBankFile(buffer, banco)` para el flujo Excel. El
// usuario elige el banco al subir el archivo (design.md Data Flow: "POST
// /conciliacion-real/correr (pdf, banco, year, month)") — este módulo nunca
// intenta adivinar el banco a partir del contenido del PDF.
const { runInPool } = require('./pdf-worker-pool');

/**
 * Parsea un estado de cuenta real en PDF (BBVA o Banamex) a movimientos
 * estructurados, con el self-check obligatorio de totales/saldo ya aplicado.
 * Ver parse-core.js para la implementación real (tabla de errores completa
 * en su JSDoc) — este archivo solo despacha al pool de workers.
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
  return runInPool(buffer, banco);
}

module.exports = {
  parseEstadoCuentaReal,
};
