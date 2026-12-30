'use strict';

// traffic-tracker.middleware.js — captura EN MEMORIA (sin persistencia, es "tráfico
// actual" no historial) cada request que pasa por el servidor. Dos ring buffers de
// tamaño fijo (60 slots cada uno, indexados por epoch % ventana, mismo criterio que un
// rate-limiter de ventana deslizante): uno por segundo (últimos 60s, para la sensación
// de tiempo real) y uno por minuto (últimos 60min, para el gráfico y la tasa de error).
// El tamaño NUNCA crece con el volumen de tráfico — un slot se resetea solo la primera
// vez que le toca turno de nuevo con un `ts` distinto al que tenía guardado.

const { logger } = require('../shared/utils/logger');
const historialSvc = require('./system-monitor-historial.service');

const VENTANA_SEGUNDOS = 60;
const VENTANA_MINUTOS = 60;
const MAX_ERRORES_RECIENTES = 20;
// A diferencia de erroresRecientes (solo errores), este buffer guarda TODAS las
// requests — necesita más margen para que "IPs recientes" (top por volumen) tenga
// señal real incluso con varias decenas de requests/minuto. Mismo criterio de
// tamaño fijo que el resto del archivo: nunca crece con el tráfico.
const MAX_IPS_RECIENTES_BUFFER = 500;

// Códigos de negocio (AppError: BadRequestError/ConflictError/UnprocessableError)
// que SÍ interesa poder consultar en el panel, además de cualquier 5xx. Deja afuera
// a propósito 401/403/404 (ForbiddenError, tokens, recursos no encontrados) — son
// ruido normal de uso, no incidentes a investigar (decisión del usuario, 2026-10-09).
const CODIGOS_NEGOCIO_A_REGISTRAR = new Set([400, 409, 422]);

function _esErrorARegistrar(statusCode) {
  return statusCode >= 500 || CODIGOS_NEGOCIO_A_REGISTRAR.has(statusCode);
}

function _bucketVacio() {
  return { ts: null, total: 0, c2xx: 0, c3xx: 0, c4xx: 0, c5xx: 0, sumaDuracionMs: 0, muestrasDuracion: 0 };
}

const segundos = Array.from({ length: VENTANA_SEGUNDOS }, _bucketVacio);
const minutos = Array.from({ length: VENTANA_MINUTOS }, _bucketVacio);

let enCurso = 0;
// Más antiguo primero, más reciente al final — se recorta a MAX_ERRORES_RECIENTES.
const erroresRecientes = [];
// Más antiguo primero, más reciente al final — se recorta a MAX_IPS_RECIENTES_BUFFER.
// Solo visibilidad (quién pega qué ruta) — NO alimenta ni modifica el rate-limiter.
const ipsRecientesBuffer = [];

function _registrar(bucketArr, ventana, tsUnidad, statusCode, duracionMs) {
  const idx = ((tsUnidad % ventana) + ventana) % ventana;
  const slot = bucketArr[idx];
  if (slot.ts !== tsUnidad) {
    slot.ts = tsUnidad;
    slot.total = 0; slot.c2xx = 0; slot.c3xx = 0; slot.c4xx = 0; slot.c5xx = 0;
    slot.sumaDuracionMs = 0; slot.muestrasDuracion = 0;
  }
  slot.total += 1;
  if (statusCode >= 500) slot.c5xx += 1;
  else if (statusCode >= 400) slot.c4xx += 1;
  else if (statusCode >= 300) slot.c3xx += 1;
  else slot.c2xx += 1;
  slot.sumaDuracionMs += duracionMs;
  slot.muestrasDuracion += 1;
}

/**
 * Middleware Express — se monta LO MÁS TEMPRANO posible en app.js (antes incluso
 * de helmet/rate-limit) para que también cuente requests que el rate-limiter
 * corta con 429: esas también son tráfico real y justo las que más importa ver
 * en un pico de caída.
 */
function trafficTracker(req, res, next) {
  enCurso += 1;
  // 'finish' NO se emite si la conexión se aborta/cancela (ej. el frontend corta un
  // /snapshot lento en el siguiente tick de su propio polling) — Node sí emite
  // 'close' en ese caso. Ambos pueden dispararse en el camino feliz (finish y
  // después close), así que se decrementa UNA sola vez con esta bandera.
  let decrementado = false;
  const decrementarEnCurso = () => {
    if (decrementado) return;
    decrementado = true;
    enCurso -= 1;
  };
  const inicioNs = process.hrtime.bigint();

  res.on('finish', () => {
    decrementarEnCurso();
    // Este middleware corre en TODAS las requests, montado antes que
    // helmet/rate-limit — una excepción acá (aunque hoy no se ve ninguna) no debe
    // poder tumbar el proceso entero vía el uncaughtException/shutdown de app.js.
    try {
      const duracionMs = Number(process.hrtime.bigint() - inicioNs) / 1e6;
      const ahoraMs = Date.now();
      const tsSeg = Math.floor(ahoraMs / 1000);
      const tsMin = Math.floor(ahoraMs / 60000);
      _registrar(segundos, VENTANA_SEGUNDOS, tsSeg, res.statusCode, duracionMs);
      _registrar(minutos, VENTANA_MINUTOS, tsMin, res.statusCode, duracionMs);

      const metodo = req.method;
      const path = req.originalUrl || req.path;

      // Visibilidad de IPs — TODA request, sin importar el status (a diferencia de
      // erroresRecientes). req.ip ya refleja la IP real detrás de Nginx gracias a
      // `trust proxy` (ver app.js). Solo lectura para el panel: esto NUNCA debe
      // tocarse para implementar rate-limiting por IP (tarea futura, separada).
      // Se guarda COMPLETA, sin enmascarar octetos: decisión explícita, no
      // descuido — esta ruta ya exige SYSTEM_MONITOR_READ (ver system-monitor.
      // routes.js), reservado a administradores.
      ipsRecientesBuffer.push({ ip: req.ip, metodo, path, ts: ahoraMs });
      if (ipsRecientesBuffer.length > MAX_IPS_RECIENTES_BUFFER) ipsRecientesBuffer.shift();

      if (_esErrorARegistrar(res.statusCode)) {
        const status = res.statusCode;

        erroresRecientes.push({ ts: ahoraMs, metodo, path, status });
        if (erroresRecientes.length > MAX_ERRORES_RECIENTES) erroresRecientes.shift();

        // Persistencia fire-and-forget: la respuesta ya se mandó (estamos en
        // 'finish'), así que esto NUNCA debe bloquearla ni, si falla, tumbar el
        // proceso — el mismo 5xx puede ser justo PORQUE Mongo está caído. Sin
        // await, con .catch() propio (no alcanza con el try/catch de afuera: ese
        // solo atrapa errores síncronos, no el rechazo de esta promesa).
        historialSvc.guardarError({ ts: new Date(ahoraMs), metodo, path, status })
          .catch((err) => {
            logger.error('[system-monitor] Error persistiendo error en Mongo (no bloqueante):', err.message);
          });
      }
    } catch (err) {
      logger.error('[system-monitor] Error registrando métricas de tráfico (request de negocio no afectada):', err.message);
    }
  });

  res.on('close', decrementarEnCurso);

  next();
}

/**
 * Filtra los slots VÁLIDOS (no obsoletos) de un ring buffer dentro de la ventana
 * [ahoraUnidad - ventana + 1, ahoraUnidad], en orden cronológico ascendente. Un slot
 * con `ts` fuera de ese rango es descarte de una vuelta anterior del buffer, no
 * tráfico real — se omite en vez de devolverse en cero, así el consumidor (pure
 * builder de system-monitor.service.js) decide cómo rellenar huecos.
 */
function _bucketsValidos(bucketArr, ventana, ahoraUnidad) {
  const out = [];
  for (let i = 0; i < ventana; i++) {
    const unidad = ahoraUnidad - (ventana - 1) + i;
    const slot = bucketArr[((unidad % ventana) + ventana) % ventana];
    if (slot.ts === unidad) out.push({ ...slot });
  }
  return out;
}

function getEstadoCrudo(ahoraMs = Date.now()) {
  const tsSeg = Math.floor(ahoraMs / 1000);
  const tsMin = Math.floor(ahoraMs / 60000);
  return {
    ahoraMs,
    enCurso,
    segundos: _bucketsValidos(segundos, VENTANA_SEGUNDOS, tsSeg),
    minutos: _bucketsValidos(minutos, VENTANA_MINUTOS, tsMin),
    erroresRecientes: [...erroresRecientes],
    ipsRecientes: [...ipsRecientesBuffer],
  };
}

// Solo para tests — limpia el estado del módulo (singleton, vive mientras el proceso
// esté arriba) entre casos.
function _resetParaTests() {
  for (let i = 0; i < VENTANA_SEGUNDOS; i++) segundos[i] = _bucketVacio();
  for (let i = 0; i < VENTANA_MINUTOS; i++) minutos[i] = _bucketVacio();
  enCurso = 0;
  erroresRecientes.length = 0;
  ipsRecientesBuffer.length = 0;
}

module.exports = { trafficTracker, getEstadoCrudo, _resetParaTests };
