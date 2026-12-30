'use strict';

const os = require('os');
const { checkMongoOk, checkPostgresOk } = require('../shared/utils/db-health');
const tracker = require('./traffic-tracker.middleware');
const eventLoopLag = require('./event-loop-lag.util');
const historialSvc = require('./system-monitor-historial.service');

// Ventana (minutos hacia atrás, SIN contar el minuto en curso — está incompleto y
// distorsiona la tasa) usada para tasa de error y tiempo de respuesta promedio.
const VENTANA_TASA_ERROR_MIN = 5;
// Con menos muestras que esto en la ventana, no se declara "degradado" por tasa de
// error — 1 error de 1 request es 100% pero no dice nada real del sistema.
const MIN_MUESTRAS_TASA_ERROR = 5;
const UMBRAL_TASA_ERROR_DEGRADADO = 0.10; // 10%
const UMBRAL_LAG_DEGRADADO_MS = 200;
// Minutos consecutivos SIN ninguna request (excluyendo el minuto en curso) que,
// habiendo habido tráfico en la última hora, se interpretan como una caída real —
// no un rato tranquilo cualquiera.
const MINUTOS_SIN_TRAFICO_CAIDO = 2;

// Ventana para considerar un shutdown/snapshot registrado como "de este arranque" —
// más allá de esto, es historial viejo, no la causa de por qué el proceso está
// arrancando ahora.
const UMBRAL_REINICIO_MS = 15 * 60 * 1000;

const MAX_IPS_RECIENTES_RESULTADO = 10;
const MAX_RUTAS_TOP_POR_IP = 3;

function _sumar(buckets, campo) {
  return buckets.reduce((acc, b) => acc + b[campo], 0);
}

/** true si ninguno de los últimos `n` minutos COMPLETOS (excluye el actual, en
 *  curso) tuvo tráfico. */
function _minutosRecientesSinTrafico(minutosValidos, ahoraMinuto, n) {
  const porTs = new Map(minutosValidos.map((b) => [b.ts, b]));
  for (let i = 1; i <= n; i += 1) {
    if ((porTs.get(ahoraMinuto - i)?.total ?? 0) > 0) return false;
  }
  return true;
}

/**
 * Clasifica el estado general del sistema. Umbrales explícitos y deliberadamente
 * conservadores (pocos falsos positivos > detectar todo): Mongo caído es SIEMPRE
 * "caido" (el sistema no funciona sin él); silencio total tras haber tenido
 * tráfico es la señal de "se cayó" que pidió el usuario; Postgres caído o tasa de
 * error/lag altos son "degradado" (el sistema funciona pero mal).
 */
function calcularEstadoGeneral({ huboTraficoEnLaHora, sinTraficoReciente, mongoOk, pgOk, tasaErrorFraccion, muestrasTasaError, lagMs, load1, cpuCores }) {
  if (!mongoOk) return 'caido';
  if (huboTraficoEnLaHora && sinTraficoReciente) return 'caido';
  if (!pgOk) return 'degradado';
  if (muestrasTasaError >= MIN_MUESTRAS_TASA_ERROR && tasaErrorFraccion > UMBRAL_TASA_ERROR_DEGRADADO) return 'degradado';
  if (lagMs > UMBRAL_LAG_DEGRADADO_MS) return 'degradado';
  // load1 (carga promedio del último minuto, os.loadavg()[0]) YA es un promedio
  // sostenido de 1 minuto completo — a diferencia de un % de CPU instantáneo, un
  // pico de una sola muestra no puede disparar esto solo, no hace falta debounce
  // extra. cpuCores<=0 (entorno raro, o Windows en dev donde loadavg() siempre da
  // 0) nunca dispara esta condición.
  if (cpuCores > 0 && load1 > cpuCores) return 'degradado';
  return 'normal';
}

/**
 * Función PURA — arma el snapshot completo a partir de datos ya leídos (nunca lee
 * process/mongoose/sequelize directo), para poder testear cada escenario de
 * `estadoGeneral` con buckets construidos a mano, sin mockear el mundo real.
 */
function construirSnapshot({
  ahoraMs, enCurso, segundosValidos, minutosValidos, erroresRecientes, mongoOk, pgOk, lagMs, memoryUsage, uptimeSegundos,
  // Defaults por compatibilidad con los tests/llamadas previas a esta métrica —
  // ver mejora #4 (2026-09-24): CPU/memoria REALES del host, no del proceso Node.
  loadavg = [0, 0, 0], cpuCores = 0, memHostTotalBytes = 0, memHostFreeBytes = 0,
}) {
  const ahoraMinuto = Math.floor(ahoraMs / 60000);

  const requestsPorMinuto = _sumar(segundosValidos, 'total');

  // Ventana de tasa de error / tiempo de respuesta: minutos completos, excluye el actual.
  const ventana = minutosValidos.filter((b) => b.ts >= ahoraMinuto - VENTANA_TASA_ERROR_MIN && b.ts < ahoraMinuto);
  const totalVentana = _sumar(ventana, 'total');
  const erroresVentana = _sumar(ventana, 'c5xx');
  const sumaDuracionVentana = _sumar(ventana, 'sumaDuracionMs');
  const muestrasDuracionVentana = _sumar(ventana, 'muestrasDuracion');

  const tasaErrorFraccion = totalVentana > 0 ? erroresVentana / totalVentana : 0;
  const tiempoRespuestaPromedioMs = muestrasDuracionVentana > 0 ? sumaDuracionVentana / muestrasDuracionVentana : null;

  const huboTraficoEnLaHora = minutosValidos.some((b) => b.total > 0);
  const sinTraficoReciente = _minutosRecientesSinTrafico(minutosValidos, ahoraMinuto, MINUTOS_SIN_TRAFICO_CAIDO);

  const estadoGeneral = calcularEstadoGeneral({
    huboTraficoEnLaHora,
    sinTraficoReciente,
    mongoOk,
    pgOk,
    tasaErrorFraccion,
    muestrasTasaError: totalVentana,
    lagMs,
    load1: loadavg[0],
    cpuCores,
  });

  // 60 puntos (más viejo → más nuevo), rellenando con 0 los minutos sin tráfico.
  const porTs = new Map(minutosValidos.map((b) => [b.ts, b]));
  const serieUltimaHora = [];
  for (let i = 59; i >= 0; i -= 1) {
    const ts = ahoraMinuto - i;
    const b = porTs.get(ts);
    serieUltimaHora.push({ ts: ts * 60000, total: b?.total ?? 0, errores: b?.c5xx ?? 0 });
  }

  return {
    generadoEn: new Date(ahoraMs).toISOString(),
    estadoGeneral,
    requestsPorMinuto,
    requestsEnCurso: enCurso,
    tasaErrorPct: Math.round(tasaErrorFraccion * 10000) / 100,
    tiempoRespuestaPromedioMs: tiempoRespuestaPromedioMs != null ? Math.round(tiempoRespuestaPromedioMs) : null,
    uptimeSegundos: Math.round(uptimeSegundos),
    // memoria: SOLO del proceso Node (heap/rss) — cuánta RAM usa Numo puntualmente.
    // memoriaHost: la RAM del SERVIDOR completo (otros procesos, SO, caché de
    // disco, etc.) — son métricas DISTINTAS a propósito, no confundir una con
    // otra: un proceso Node liviano puede convivir con un host casi sin memoria
    // libre por otra causa.
    memoria: {
      rssMb: Math.round(memoryUsage.rss / 1048576),
      heapUsedMb: Math.round(memoryUsage.heapUsed / 1048576),
      heapTotalMb: Math.round(memoryUsage.heapTotal / 1048576),
    },
    memoriaHost: {
      totalMb: Math.round(memHostTotalBytes / 1048576),
      freeMb: Math.round(memHostFreeBytes / 1048576),
      usadoPct: memHostTotalBytes > 0
        ? Math.round(((memHostTotalBytes - memHostFreeBytes) / memHostTotalBytes) * 10000) / 100
        : 0,
    },
    // Carga promedio del SISTEMA OPERATIVO (1/5/15 min) — en Windows, Node
    // siempre devuelve [0,0,0] (no soportado por el SO), inofensivo: nunca da
    // falso positivo de degradación, solo no aporta señal en desarrollo local.
    cpu: { load1: loadavg[0], load5: loadavg[1], load15: loadavg[2], cores: cpuCores },
    eventLoopLagMs: Math.round(lagMs * 10) / 10,
    salud: {
      mongo: mongoOk ? 'conectado' : 'desconectado',
      postgres: pgOk ? 'conectado' : 'desconectado',
    },
    serieUltimaHora,
    // Más reciente primero — es como se lee una tabla de "errores recientes".
    erroresRecientes: erroresRecientes.slice().reverse(),
  };
}

/**
 * Función PURA — dado lo que ya se leyó (el último shutdown ordenado registrado, el
 * timestamp del snapshot persistido más reciente, y "ahora"), decide el diagnóstico
 * del reinicio actual. 4 desenlaces:
 *   - 'despliegue': hubo un SIGTERM/SIGINT reciente — un `docker compose stop`
 *     deliberado (auto-update.sh), no una caída.
 *   - 'crash_detectado': el último shutdown reciente fue un uncaughtException — el
 *     proceso se cayó solo, pero alcanzó a loguear la causa antes de salir.
 *   - 'caida_silenciosa': NO hubo ningún shutdown ordenado reciente, pero sí un
 *     snapshot persistido reciente (el proceso estaba vivo hace poco) — la señal de
 *     un SIGKILL/OOM-kill, que no puede loguear nada porque ningún handler de JS
 *     llega a correr. Es el caso que antes era invisible.
 *   - 'arranque_normal': ni lo uno ni lo otro — primer arranque real, o el host
 *     estuvo apagado un buen rato.
 */
function construirDiagnosticoReinicio({ ahoraMs, shutdownDoc, ultimoSnapshotTs }) {
  const detectadoEn = new Date(ahoraMs).toISOString();

  if (shutdownDoc && ahoraMs - shutdownDoc.ts.getTime() <= UMBRAL_REINICIO_MS) {
    const tipo = shutdownDoc.razon === 'uncaughtException' ? 'crash_detectado' : 'despliegue';
    return { tipo, razonCruda: shutdownDoc.razon, detectadoEn };
  }

  if (ultimoSnapshotTs && ahoraMs - ultimoSnapshotTs.getTime() <= UMBRAL_REINICIO_MS) {
    return { tipo: 'caida_silenciosa', razonCruda: null, detectadoEn };
  }

  return { tipo: 'arranque_normal', razonCruda: null, detectadoEn };
}

// Memoizado UNA vez por vida del proceso — el diagnóstico es sobre CÓMO arrancó
// este proceso, no cambia mientras siga arriba. Solo se cachea un resultado
// EXITOSO: si Mongo no respondió a tiempo (ej. justo al arrancar, antes de que la
// conexión termine de establecerse), se devuelve 'desconocido' SIN cachearlo, para
// poder reintentar en el próximo poll en vez de quedar pegado a un error transitorio.
let _diagnosticoReinicio = null;

async function obtenerDiagnosticoReinicio() {
  if (_diagnosticoReinicio) return _diagnosticoReinicio;

  try {
    const [shutdownDoc, ultimoSnapshotTs] = await Promise.all([
      historialSvc.getUltimoShutdown(),
      historialSvc.getUltimoSnapshotTs(),
    ]);
    const resultado = construirDiagnosticoReinicio({ ahoraMs: Date.now(), shutdownDoc, ultimoSnapshotTs });
    _diagnosticoReinicio = resultado;
    return resultado;
  } catch {
    return { tipo: 'desconocido', razonCruda: null, detectadoEn: new Date().toISOString() };
  }
}

function _resetDiagnosticoReinicioParaTests() {
  _diagnosticoReinicio = null;
}

/**
 * Función PURA — agrega el buffer crudo de requests (ip/path/metodo/ts, ver
 * traffic-tracker.middleware.js) a un top de IPs por volumen. Solo visibilidad para
 * el panel (de cara a evaluar más adelante un rate-limiting por IP, tarea separada
 * y futura) — nunca alimenta ni modifica el rate-limiter real.
 */
function calcularIpsRecientes(buffer = []) {
  const porIp = new Map();

  for (const { ip, path, ts } of buffer) {
    if (!porIp.has(ip)) porIp.set(ip, { ip, totalRequests: 0, rutas: new Map(), ultimaVez: ts });
    const entrada = porIp.get(ip);
    entrada.totalRequests += 1;
    entrada.rutas.set(path, (entrada.rutas.get(path) ?? 0) + 1);
    if (ts > entrada.ultimaVez) entrada.ultimaVez = ts;
  }

  return Array.from(porIp.values())
    .map((entrada) => ({
      ip: entrada.ip,
      totalRequests: entrada.totalRequests,
      rutasTop: Array.from(entrada.rutas.entries())
        .map(([path, count]) => ({ path, count }))
        .sort((a, b) => b.count - a.count)
        .slice(0, MAX_RUTAS_TOP_POR_IP),
      ultimaVez: entrada.ultimaVez,
    }))
    .sort((a, b) => b.totalRequests - a.totalRequests)
    .slice(0, MAX_IPS_RECIENTES_RESULTADO);
}

/** Orquestador impuro: junta el estado crudo del tracker con el estado real de
 *  Mongo/Postgres/proceso y arma el snapshot. Es lo que consume la ruta HTTP. */
async function getSnapshot() {
  const raw = tracker.getEstadoCrudo();
  const mongoOk = checkMongoOk();
  const pgOk = await checkPostgresOk();
  const lagMs = eventLoopLag.leerYReiniciarLagMs();
  const ultimoReinicio = await obtenerDiagnosticoReinicio();
  const ipsRecientes = calcularIpsRecientes(raw.ipsRecientes);

  const snapshot = construirSnapshot({
    ahoraMs: raw.ahoraMs,
    enCurso: raw.enCurso,
    segundosValidos: raw.segundos,
    minutosValidos: raw.minutos,
    erroresRecientes: raw.erroresRecientes,
    mongoOk,
    pgOk,
    lagMs,
    memoryUsage: process.memoryUsage(),
    uptimeSegundos: process.uptime(),
    loadavg: os.loadavg(),
    cpuCores: os.cpus().length,
    memHostTotalBytes: os.totalmem(),
    memHostFreeBytes: os.freemem(),
  });

  return {
    ...snapshot,
    ultimoReinicio,
    ipsRecientes,
    // os.uptime() lee /proc/uptime del KERNEL del host — no namespaced por
    // contenedor en Docker estándar (sin "time namespaces" explícitos). A
    // diferencia de process.uptime() (arriba), NO se resetea con un deploy
    // (docker compose stop/up recrea el contenedor, no el host) — es la señal
    // de "¿el servidor en sí sigue arriba?" que pidió el usuario. Solo un
    // reinicio real de la máquina la resetea.
    uptimeServidorSegundos: Math.round(os.uptime()),
  };
}

module.exports = {
  getSnapshot,
  construirSnapshot,
  calcularEstadoGeneral,
  construirDiagnosticoReinicio,
  obtenerDiagnosticoReinicio,
  calcularIpsRecientes,
  _resetDiagnosticoReinicioParaTests,
};
