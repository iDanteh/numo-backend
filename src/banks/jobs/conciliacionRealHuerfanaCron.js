'use strict';

// conciliacionRealHuerfanaCron.js — recupera corridas de ConciliacionRealRun
// que quedaron huérfanas en 'procesando' (hallazgo CRITICAL de resiliencia,
// review de la Fase 5 de conciliacion-bancaria-estado-cuenta-real):
// `ConciliacionRealRun.model.js` tiene un índice único parcial sobre
// `estado:'procesando'` (banco+year+month) que es el MUTEX UNIVERSAL de
// conciliacion-real.service.js#correrConciliacion — si el proceso muere
// (deploy, OOM, SIGKILL) entre el paso 1 (insert 'procesando') y el paso 5
// (promover a 'aplicada'), la corrida queda 'procesando' PARA SIEMPRE: sin
// este sweep, bloquea cualquier corrida futura de ese mismo banco+mes
// (el índice único lo impide) sin ninguna forma de desbloquearlo.
//
// Mismo patrón que satSyncJob.js#liberarVerificandoHuerfanos (checkpoint
// 'verificando' huérfano al reiniciar) y cajaTransferenciaSyncCron.js
// (node-cron con timezone explícito, try/catch para que un error acá jamás
// escale a uncaughtException): se expone la función de recuperación por
// separado para poder llamarla UNA VEZ al arrancar el proceso (ver app.js,
// mismo gate `ES_WORKER_PRIMARIO` que ya usan los demás jobs de
// src/banks/jobs/) y ADEMÁS se registra como cron recurrente — una corrida
// puede quedar huérfana en cualquier momento de la vida del proceso, no solo
// justo antes de un reinicio, así que el sweep de arranque solo no alcanza.
//
// Umbral (`CONCILIACION_REAL_HUERFANA_UMBRAL_MS`, default 15 min): generoso a
// propósito — el parseo del PDF + matching (Fase 5, ahora en worker threads
// dedicados, ver estado-cuenta-pdf/pdf-worker-pool.js/
// conciliacion-matching-worker-pool.js) más el bulkWrite real de un mes
// completo tardan segundos, no minutos; 15 min da margen de sobra para no
// confundir una corrida legítima lenta con una huérfana real.
//
// Defecto real encontrado por un validador de fix-delta detached sobre este
// mismo fix, y su mitigación ("Ronda 4", ver conciliacion-real.service.js): el
// parseo/matching corren en pools de worker threads de tamaño fijo (POOL_SIZE,
// cola FIFO) ANTES de que correrConciliacion() inserte la corrida como
// 'procesando' en este modelo — así que, hoy, su cola NO puede inflar la
// ventana 'procesando' que este sweep mira. Como defensa en profundidad contra
// cualquier otra causa de contención real dentro de esa ventana (Mongo lento,
// carga del proceso, o un reordenamiento futuro del pipeline),
// conciliacion-real.service.js#persistir mantiene un heartbeat que refresca
// `updatedAt` mientras la corrida sigue 'procesando' EN ESE proceso — este
// sweep no necesita saber nada de eso: simplemente nunca ve como vencida una
// corrida cuyo heartbeat sigue latiendo. Y si, pese al heartbeat, este sweep
// gana la carrera justo entre el bulkWrite (paso 4, ya comiteado en standalone)
// y la promoción final (paso 5), persistir() lo detecta y recupera la corrida a
// 'aplicada' en vez de dejarla 'fallida' con BankMovement huérfanos — ver
// `recuperacionCarreraCron` en ConciliacionRealRun.model.js.
const cron = require('node-cron');
const ConciliacionRealRun = require('../domains/banks/ConciliacionRealRun.model');
const { logger } = require('../../shared/utils/logger');

const UMBRAL_MS = parseInt(process.env.CONCILIACION_REAL_HUERFANA_UMBRAL_MS, 10) || 15 * 60 * 1000;

/**
 * Marca 'fallida' cualquier corrida 'procesando' cuyo `updatedAt` ya venció el
 * umbral — libera el índice único parcial de 'procesando' para que una
 * re-subida de ese banco+mes pueda volver a intentarse. Nunca lanza (mismo
 * criterio que liberarVerificandoHuerfanos): un fallo acá se loguea y se
 * sigue, no debe tumbar el arranque del proceso ni el cron.
 *
 * @returns {Promise<number>} cantidad de corridas recuperadas.
 */
async function recuperarCorridasHuerfanas() {
  try {
    const limite = new Date(Date.now() - UMBRAL_MS);
    const { modifiedCount } = await ConciliacionRealRun.updateMany(
      { estado: 'procesando', updatedAt: { $lt: limite } },
      {
        $set: {
          estado: 'fallida',
          error: `Corrida huérfana recuperada automáticamente: quedó en 'procesando' sin avance por más de ${Math.round(UMBRAL_MS / 60000)} minuto(s) (el proceso que la corría probablemente murió antes de promoverla o marcarla 'fallida').`,
        },
      },
    );
    if (modifiedCount > 0) {
      logger.warn(`[conciliacionRealHuerfanaCron] ${modifiedCount} corrida(s) 'procesando' huérfana(s) recuperada(s) como 'fallida'.`);
    }
    return modifiedCount;
  } catch (err) {
    logger.error(`[conciliacionRealHuerfanaCron] Error recuperando corridas huérfanas (no fatal): ${err.message}`);
    return 0;
  }
}

cron.schedule('*/5 * * * *', async () => {
  await recuperarCorridasHuerfanas();
}, { timezone: 'America/Mexico_City' });

module.exports = { recuperarCorridasHuerfanas };
