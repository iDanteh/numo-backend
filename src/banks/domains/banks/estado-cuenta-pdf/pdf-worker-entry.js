'use strict';

// pdf-worker-entry.js — código que corre DENTRO de cada hilo del pool (ver
// pdf-worker-pool.js). Mismo patrón que
// collection-requests/ocr-worker-entry.js: un solo trabajo a la vez por hilo,
// nada de lógica de cola acá adentro.
const { parentPort } = require('worker_threads');
const { parseEstadoCuentaReal } = require('./parse-core');

parentPort.on('message', async (job) => {
  const { id, buffer, banco } = job;
  try {
    // El structured clone de worker_threads entrega `buffer` como un
    // Uint8Array plano, NO como una instancia real de Buffer (pierde su
    // prototipo) — pdf-lines.js exige `Buffer.isBuffer(buffer)` (firma
    // %PDF- vía `Buffer.from('%PDF-', 'latin1')`), así que hay que
    // reconstruirlo acá antes de parsear. `Buffer.from(buffer)` sobre un
    // Uint8Array ya existente copia sin reinterpretar bytes.
    const bufferReal = Buffer.isBuffer(buffer) ? buffer : Buffer.from(buffer);
    const result = await parseEstadoCuentaReal(bufferReal, banco);
    parentPort.postMessage({ id, ok: true, result });
  } catch (err) {
    // Un Error no sobrevive structured clone con sus propiedades custom (ej.
    // err.statusCode/err.code de BadRequestError/UnprocessableError, ver
    // AppError.js y parse-core.js#BANCO_NO_SOPORTADO) — se serializan a mano
    // los campos que pdf-worker-pool.js necesita para reconstruir un Error
    // equivalente del lado del hilo principal (mismo mensaje, mismo
    // statusCode/name/code de negocio).
    parentPort.postMessage({
      id,
      ok: false,
      error: {
        message: err.message, statusCode: err.statusCode ?? null, name: err.name, code: err.code ?? null,
      },
    });
  }
});
