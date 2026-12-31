'use strict';

/**
 * shared/utils/cache-compartido.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Caché de resultados pesados compartido entre los workers del cluster.
 *
 * (2026-12-31) El caché del dashboard vivía en un Map de cada worker (3 en
 * producción): la misma pantalla se recalculaba en cada uno y limpiarlo tras una
 * comparación solo limpiaba el del worker que la corrió. Ahora se guarda en Redis;
 * sin Redis (local, pruebas, caído) queda en memoria del proceso, como antes.
 *
 * - `obtener(grupo, clave, ttlMs, calcular)`: devuelve lo guardado o lo calcula.
 *   Si ya se está calculando esa misma clave en este worker, espera ese cálculo en
 *   vez de lanzar otro (recargar una pantalla lenta duplicaba la carga).
 * - `limpiar(grupo)`: invalida todo el grupo en todos los workers. Cada grupo tiene
 *   una "generación" que forma parte de la clave: un cálculo que empezó antes de
 *   limpiar se guarda con la generación vieja y nadie lo vuelve a leer.
 */
const { logger } = require('./logger');

const PREFIJO = 'numo:cache';
const _memoria = new Map();      // clave completa → { json, vence }
const _enCurso = new Map();      // clave completa → Promise
const _generacionLocal = new Map();

const _redis = () => {
  let cliente = null;
  // Ramas sin Redis: solo en memoria.
  try { cliente = require('./redis-client'); } catch { return null; }
  return cliente?.isReady ? cliente : null;
};

const _avisar = (accion, err) =>
  logger.warn(`[CacheCompartido] No se pudo ${accion} en Redis: ${err?.message ?? err}`);

async function _generacion(grupo) {
  const local = _generacionLocal.get(grupo) ?? 0;
  const cliente = _redis();
  if (!cliente) return `m${local}`;
  try {
    return `r${(await cliente.get(`${PREFIJO}:${grupo}:generacion`)) ?? 0}.${local}`;
  } catch (err) {
    _avisar('leer la generación', err);
    return `m${local}`;
  }
}

async function _leer(clave) {
  const cliente = _redis();
  if (cliente) {
    try { return (await cliente.get(clave)) ?? null; } catch (err) { _avisar('leer', err); }
  }
  const local = _memoria.get(clave);
  if (!local) return null;
  if (Date.now() > local.vence) { _memoria.delete(clave); return null; }
  return local.json;
}

async function _guardar(clave, json, ttlMs) {
  const cliente = _redis();
  if (cliente) {
    try { await cliente.set(clave, json, { PX: ttlMs }); return; } catch (err) { _avisar('guardar', err); }
  }
  const ahora = Date.now();
  for (const [k, v] of _memoria) if (ahora > v.vence) _memoria.delete(k);
  _memoria.set(clave, { json, vence: ahora + ttlMs });
}

async function obtener(grupo, clave, ttlMs, calcular) {
  const completa = `${PREFIJO}:${grupo}:${await _generacion(grupo)}:${clave}`;
  const enCurso = _enCurso.get(completa);
  if (enCurso) return enCurso;

  const promesa = (async () => {
    const guardado = await _leer(completa);
    if (guardado != null) return JSON.parse(guardado);
    // Se devuelve lo mismo que se guarda (pasado por JSON), para que la primera
    // respuesta y las siguientes sean idénticas. Un error no se guarda.
    const json = JSON.stringify(await calcular());
    await _guardar(completa, json, ttlMs);
    return JSON.parse(json);
  })();
  _enCurso.set(completa, promesa);
  try { return await promesa; } finally { _enCurso.delete(completa); }
}

async function limpiar(grupo) {
  const cliente = _redis();
  if (cliente) {
    try { await cliente.incr(`${PREFIJO}:${grupo}:generacion`); return; } catch (err) { _avisar('limpiar', err); }
  }
  _generacionLocal.set(grupo, (_generacionLocal.get(grupo) ?? 0) + 1);
}

module.exports = { obtener, limpiar };
