'use strict';

// conciliacionBorradorCron.js — conciliacion-bancaria-persistencia-sin-estado-cuenta
// (sesión 2026-12-29, batch 2 del plan): corre una vez al día, a las 8PM hora
// México (cierre de jornada, decisión explícita del usuario), y congela un
// snapshot de "Conciliación Manual sin estado de cuenta"
// (conciliacion-borrador.service.js#tomarSnapshotBorrador) para cada banco+mes
// que todavía esté "sin estado de cuenta real aplicado" -- un banco+mes con una
// ConciliacionRealRun `estado:'aplicada'` ya tiene el cruce real contra el banco,
// así que dejó de necesitar snapshots de borrador (ver conciliacion-real.service.js
// para el significado de 'aplicada').
//
// Mismo patrón que el resto de src/banks/jobs/ (node-cron con timezone explícito,
// try/catch que nunca lanza -- un error acá jamás debe escalar a uncaughtException
// ni tumbar el cron en sí) y mismo criterio de export que
// conciliacionRealHuerfanaCron.js#recuperarCorridasHuerfanas: la función principal
// se expone por separado para poder testearla sin esperar al cron real.
const cron = require('node-cron');
const BankMovement = require('../domains/banks/BankMovement.model');
const ConciliacionRealRun = require('../domains/banks/ConciliacionRealRun.model');
const { tomarSnapshotBorrador } = require('../domains/banks/conciliacion-borrador.service');
const { logger } = require('../../shared/utils/logger');

// Snapshot sintético de usuario para origen='cron' -- mismo patrón que
// USUARIO_MOTOR_EVALUACION (netpay-evaluacion.service.js).
const USUARIO_CRON_BORRADOR = Object.freeze({ userId: null, nombre: 'Cron Conciliación Borrador' });

function _claveBancoMes(banco, year, month) {
  return `${banco}|${year}|${month}`;
}

/**
 * Encuentra los banco+mes con al menos 1 BankMovement activo que NO tengan ya una
 * ConciliacionRealRun 'aplicada' para ese mismo banco+mes, y toma un snapshot de
 * borrador de cada uno. Nunca lanza: un error en un banco+mes individual se
 * loguea y se sigue con los demás (mismo criterio que el resto de los jobs de este
 * dominio).
 *
 * @returns {Promise<{procesados:number, fallidos:number}>}
 */
async function tomarSnapshotsBorradorDelDia() {
  let combos;
  try {
    combos = await BankMovement.aggregate([
      { $match: { isActive: true } },
      { $group: { _id: { banco: '$banco', year: { $year: '$fecha' }, month: { $month: '$fecha' } } } },
    ]);
  } catch (err) {
    logger.error(`[conciliacionBorradorCron] Error agregando banco+mes de BankMovement (no fatal, no se tomó ningún snapshot): ${err.message}`);
    return { procesados: 0, fallidos: 0 };
  }

  let corridasAplicadas;
  try {
    corridasAplicadas = await ConciliacionRealRun.find({ estado: 'aplicada' }, 'banco year month').lean();
  } catch (err) {
    logger.error(`[conciliacionBorradorCron] Error consultando corridas 'aplicada' (no fatal, no se tomó ningún snapshot): ${err.message}`);
    return { procesados: 0, fallidos: 0 };
  }
  const yaAplicadas = new Set(
    corridasAplicadas.map((r) => _claveBancoMes(r.banco, r.year, r.month)),
  );

  let procesados = 0;
  let fallidos = 0;
  for (const { _id } of combos) {
    const { banco, year, month } = _id;
    if (yaAplicadas.has(_claveBancoMes(banco, year, month))) continue; // ya tiene estado de cuenta real -- dejó de ser "sin estado de cuenta"

    try {
      // rolActual=null EXPLÍCITO (no por omisión): snapshot de sistema, ve todo —
      // mismo criterio que el resto de los jobs de este dominio que no escopean
      // por rol. El filtro de oculto-por-rol (ver tomarSnapshotBorrador/
      // obtenerCruceSinEstadoCuenta) es un concepto de UI/HTTP para lo que un
      // ROL ve en pantalla, no de auditoría interna del propio sistema.
      await tomarSnapshotBorrador(banco, year, month, USUARIO_CRON_BORRADOR, 'cron', null);
      procesados += 1;
    } catch (err) {
      fallidos += 1;
      logger.error(`[conciliacionBorradorCron] Error tomando snapshot de ${banco} ${year}-${month} (no fatal, se sigue con los demás): ${err.message}`);
    }
  }

  if (fallidos > 0) {
    logger.warn(`[conciliacionBorradorCron] ${procesados} snapshot(s) tomados, ${fallidos} fallido(s) de ${combos.length} banco+mes evaluados.`);
  }
  return { procesados, fallidos };
}

cron.schedule('0 20 * * *', async () => {
  await tomarSnapshotsBorradorDelDia();
}, { timezone: 'America/Mexico_City' });

module.exports = { tomarSnapshotsBorradorDelDia };
