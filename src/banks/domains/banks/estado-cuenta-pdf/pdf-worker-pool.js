'use strict';

// pdf-worker-pool.js — pool fijo de worker_threads para correr el parseo real
// del estado de cuenta (parse-core.js, vía pdf-worker-entry.js) FUERA del hilo
// principal. Mismo patrón y misma razón que
// collection-requests/ocr-worker-pool.js (revisión 2026-07-28 de Solicitudes
// de Cobro): este backend corre en UN SOLO proceso Node sin cluster/PM2 (ver
// Dockerfile: `CMD ["node", "src/app.js"]`). El parseo de un estado de cuenta
// real de 200+ páginas (~3700 movimientos) es CPU-bound y síncrono — sin este
// pool, corría en el hilo principal, bloqueando a TODOS los usuarios del
// backend (Bancos, ERP-Kore, Solicitudes de Cobro) durante esos segundos
// (hallazgo BLOCKER de resiliencia, review de la Fase 5 de
// conciliacion-bancaria-estado-cuenta-real). Este pool saca ese trabajo a
// hilos separados: mientras un worker parsea un PDF, el hilo principal sigue
// respondiendo con normalidad.
//
// Tamaño del pool = CONCILIACION_REAL_PDF_MAX_CONCURRENCY — mismo criterio que
// OCR_MAX_CONCURRENCY: el pool en sí YA es el límite de concurrencia; si los N
// workers están ocupados, el siguiente trabajo espera en cola (FIFO) en vez de
// crear un worker N+1.
const { Worker } = require('worker_threads');
const path        = require('path');
const { withTimeout } = require('../../../../shared/utils/with-timeout');
const { logger }      = require('../../../../shared/utils/logger');

const WORKER_ENTRY = path.join(__dirname, 'pdf-worker-entry.js');
const POOL_SIZE     = parseInt(process.env.CONCILIACION_REAL_PDF_MAX_CONCURRENCY, 10) || 2;
// Un estado de cuenta normal tarda segundos; uno de 200+ páginas puede tardar
// bastante más. Generoso a propósito, mismo criterio que OCR_JOB_TIMEOUT_MS:
// defensa en profundidad contra un parseo colgado (ej. un PDF patológico) —
// a lo sumo cuelga UN worker, que este timeout detecta y reemplaza sin
// afectar a los demás trabajos que sí están corriendo bien en otros workers.
const JOB_TIMEOUT_MS = parseInt(process.env.CONCILIACION_REAL_PDF_JOB_TIMEOUT_MS, 10) || 120_000;

let _jobIdSeq   = 0;
const _cola     = []; // trabajos esperando un worker libre: { job, resolve, reject }
const _workers  = []; // entries: { worker, busy, currentJobId, resolve, reject }

function _crearWorkerEntry() {
  const worker = new Worker(WORKER_ENTRY);
  const entry  = { worker, busy: false, currentJobId: null, resolve: null, reject: null };

  worker.on('message', (msg) => {
    const { resolve, reject } = entry;
    entry.busy         = false;
    entry.currentJobId = null;
    entry.resolve      = null;
    entry.reject       = null;
    if (!resolve) return; // mensaje inesperado sin trabajo pendiente (ej. llegó tarde tras un timeout) — ignorar
    if (msg.ok) {
      resolve(msg.result);
    } else {
      const err = new Error(msg.error.message);
      if (msg.error.statusCode != null) err.statusCode = msg.error.statusCode;
      if (msg.error.name) err.name = msg.error.name;
      if (msg.error.code != null) err.code = msg.error.code;
      reject(err);
    }
    _despacharSiguiente(entry);
  });

  // Un worker puede morir por una excepción no capturada o un crash nativo —
  // se rechaza el trabajo que tenía pendiente (si había uno) y se reemplaza
  // el worker para que el pool no encoja para siempre.
  worker.on('error', (err) => {
    logger.warn(`[conciliacionRealPdfWorkerPool] worker de parseo falló: ${err.message}`);
    if (entry.reject) entry.reject(err);
    _reemplazarWorkerMuerto(entry);
  });

  worker.on('exit', (code) => {
    if (code === 0) return; // salida normal (terminate() explícito, ver timeout de abajo)
    logger.warn(`[conciliacionRealPdfWorkerPool] worker de parseo terminó con código ${code} inesperadamente.`);
    if (entry.reject) entry.reject(new Error(`Worker de parseo terminó inesperadamente (código ${code})`));
    _reemplazarWorkerMuerto(entry);
  });

  // No debe mantener vivo el proceso por sí solo — mismo criterio que
  // ocr-worker-pool.js (importante para Jest y para que cerrar el servidor no
  // tenga que esperar nada).
  worker.unref();
  return entry;
}

function _reemplazarWorkerMuerto(entryMuerto) {
  const idx = _workers.indexOf(entryMuerto);
  if (idx === -1) return; // ya reemplazado (ej. 'error' y 'exit' dispararon los dos)
  _workers[idx] = _crearWorkerEntry();
  _despacharSiguiente(_workers[idx]);
}

function _despacharSiguiente(entry) {
  if (entry.busy) return;
  const siguiente = _cola.shift();
  if (!siguiente) return;
  entry.busy         = true;
  entry.currentJobId = siguiente.job.id;
  entry.resolve      = siguiente.resolve;
  entry.reject       = siguiente.reject;
  entry.worker.postMessage(siguiente.job);
}

function _pool() {
  if (_workers.length === 0) {
    for (let i = 0; i < POOL_SIZE; i++) _workers.push(_crearWorkerEntry());
  }
  return _workers;
}

// Punto de entrada público — mismo contrato que parseEstadoCuentaReal
// (parse-core.js): (buffer, banco) → {lineas, meta}, o rechaza con el mismo
// tipo de error (statusCode/name/code preservados) que si hubiera corrido en
// el hilo principal.
function runInPool(buffer, banco) {
  const id  = ++_jobIdSeq;
  const job = { id, buffer, banco };

  const promesaTrabajo = new Promise((resolve, reject) => {
    const libre = _pool().find((e) => !e.busy);
    if (libre) {
      libre.busy         = true;
      libre.currentJobId = id;
      libre.resolve       = resolve;
      libre.reject        = reject;
      libre.worker.postMessage(job);
    } else {
      logger.info(`[conciliacionRealPdfWorkerPool] los ${POOL_SIZE} workers están ocupados — encolando trabajo #${id}, ${_cola.length + 1} en espera.`);
      _cola.push({ job, resolve, reject });
    }
  });

  return withTimeout(promesaTrabajo, JOB_TIMEOUT_MS, `[conciliacionRealPdfWorkerPool] trabajo #${id}`, () => {
    // Termina SOLO el worker que tenía asignado ESTE job.id — un timeout de
    // este trabajo no debe afectar a otros trabajos que sigan corriendo bien
    // en otros workers del pool.
    const conEsteTrabajo = _workers.find((e) => e.currentJobId === id);
    if (conEsteTrabajo) {
      logger.warn(`[conciliacionRealPdfWorkerPool] trabajo #${id}: terminando worker colgado tras ${JOB_TIMEOUT_MS}ms.`);
      conEsteTrabajo.worker.terminate();
    }
  });
}

module.exports = { runInPool };
