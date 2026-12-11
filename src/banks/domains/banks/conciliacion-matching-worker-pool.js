'use strict';

// conciliacion-matching-worker-pool.js — pool fijo de worker_threads para
// correr el matching (Capa A + Capa B, conciliacion-matching.pure.js) FUERA
// del hilo principal. Mismo patrón y misma razón que
// collection-requests/ocr-worker-pool.js y
// estado-cuenta-pdf/pdf-worker-pool.js (ver sus comentarios de cabecera): el
// loop O(n×m) sobre lineasProcesadas×candidatos (un mes son unos pocos miles
// de cada uno) es CPU-bound y síncrono — sin este pool, corría en el hilo
// principal, bloqueando a TODOS los usuarios del backend mientras se
// procesaba (hallazgo BLOCKER de resiliencia, review de la Fase 5 de
// conciliacion-bancaria-estado-cuenta-real, mismo hallazgo que el del parseo
// del PDF).
//
// Tamaño del pool = CONCILIACION_REAL_MATCH_MAX_CONCURRENCY — mismo criterio
// que los otros dos pools: el pool en sí YA es el límite de concurrencia.
const { Worker } = require('worker_threads');
const path        = require('path');
const { withTimeout } = require('../../../shared/utils/with-timeout');
const { logger }      = require('../../../shared/utils/logger');

const WORKER_ENTRY = path.join(__dirname, 'conciliacion-matching-worker-entry.js');
const POOL_SIZE     = parseInt(process.env.CONCILIACION_REAL_MATCH_MAX_CONCURRENCY, 10) || 2;
// El matching en sí es más rápido que el parseo del PDF (sin I/O, solo CPU
// sobre arreglos ya en memoria), pero se deja un timeout igual de generoso
// como defensa en profundidad — mismo criterio que los otros dos pools.
const JOB_TIMEOUT_MS = parseInt(process.env.CONCILIACION_REAL_MATCH_JOB_TIMEOUT_MS, 10) || 60_000;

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
      reject(err);
    }
    _despacharSiguiente(entry);
  });

  worker.on('error', (err) => {
    logger.warn(`[conciliacionMatchingWorkerPool] worker de matching falló: ${err.message}`);
    if (entry.reject) entry.reject(err);
    _reemplazarWorkerMuerto(entry);
  });

  worker.on('exit', (code) => {
    if (code === 0) return; // salida normal (terminate() explícito, ver timeout de abajo)
    logger.warn(`[conciliacionMatchingWorkerPool] worker de matching terminó con código ${code} inesperadamente.`);
    if (entry.reject) entry.reject(new Error(`Worker de matching terminó inesperadamente (código ${code})`));
    _reemplazarWorkerMuerto(entry);
  });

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

/**
 * Punto de entrada público — mismo contrato que
 * conciliacion-matching.pure.js#calcularMatching, solo que despachado a un
 * worker thread: recibe el mismo payload (`{lineas, candidatos, rangoMes,
 * banco, runId}`, con `candidatos[]._id` ya convertido a String por el
 * caller) y devuelve una Promise con `{lineasFinal, resumen, movUpdates,
 * sobraIds}`.
 */
function runMatchInPool(payload) {
  const id  = ++_jobIdSeq;
  const job = { id, ...payload };

  const promesaTrabajo = new Promise((resolve, reject) => {
    const libre = _pool().find((e) => !e.busy);
    if (libre) {
      libre.busy         = true;
      libre.currentJobId = id;
      libre.resolve       = resolve;
      libre.reject        = reject;
      libre.worker.postMessage(job);
    } else {
      logger.info(`[conciliacionMatchingWorkerPool] los ${POOL_SIZE} workers están ocupados — encolando trabajo #${id}, ${_cola.length + 1} en espera.`);
      _cola.push({ job, resolve, reject });
    }
  });

  return withTimeout(promesaTrabajo, JOB_TIMEOUT_MS, `[conciliacionMatchingWorkerPool] trabajo #${id}`, () => {
    const conEsteTrabajo = _workers.find((e) => e.currentJobId === id);
    if (conEsteTrabajo) {
      logger.warn(`[conciliacionMatchingWorkerPool] trabajo #${id}: terminando worker colgado tras ${JOB_TIMEOUT_MS}ms.`);
      conEsteTrabajo.worker.terminate();
    }
  });
}

module.exports = { runMatchInPool };
