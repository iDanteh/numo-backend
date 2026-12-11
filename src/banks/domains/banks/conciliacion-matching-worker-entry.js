'use strict';

// conciliacion-matching-worker-entry.js — código que corre DENTRO de cada
// hilo del pool (ver conciliacion-matching-worker-pool.js). Mismo patrón que
// collection-requests/ocr-worker-entry.js y
// estado-cuenta-pdf/pdf-worker-entry.js: un solo trabajo a la vez por hilo.
const { parentPort } = require('worker_threads');
const { calcularMatching } = require('./conciliacion-matching.pure');

parentPort.on('message', (job) => {
  const {
    id, lineas, candidatos, rangoMes, banco, runId,
  } = job;
  try {
    const {
      lineasFinal, resumen, movUpdates, sobraIds,
    } = calcularMatching({
      lineas, candidatos, rangoMes, banco, runId,
    });
    // Map sobrevive structured clone tal cual (V8 lo soporta nativamente),
    // así que viaja de vuelta sin conversión — ver pdf-worker-entry.js para
    // el caso contrario (Buffer SÍ pierde su prototipo y hay que
    // reconstruirlo), Map no tiene ese problema.
    parentPort.postMessage({
      id, ok: true, result: {
        lineasFinal, resumen, movUpdates, sobraIds,
      },
    });
  } catch (err) {
    parentPort.postMessage({
      id,
      ok: false,
      error: { message: err.message, statusCode: err.statusCode ?? null, name: err.name },
    });
  }
});
