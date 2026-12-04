'use strict';

// Conciliación Bancaria fase 1 (2026-12-01): reclasifica los movimientos que quedaron en
// 'nuevo' al importar (ver bank.service.js#importFile/importIndividual) una vez que pasó
// DIAS_GRACIA_NUEVO días sin que nadie los toque a mano — reaplica las reglas de
// categorizar/cambiar_estado (bank-rules.service.js#applyRules) para resolverlos a
// 'no_identificado'/'reclasificado' (o 'otros', aunque ese ya se aplica de inmediato al
// importar y no debería quedar ningún 'nuevo' pendiente de llegar ahí). Mismo patrón que
// cajaTransferenciaSyncCron.js — node-cron con timezone explícito, try/catch por paso para
// que un error acá jamás escale a uncaughtException.
//
// BUG REAL ENCONTRADO Y CORREGIDO (2026-12-04, reportado por el usuario: "sigo viendo el
// mismo valor de 'nuevo'"): `applyRules()` SOLO cambia `status` cuando una regla
// `cambiar_estado` matchea explícitamente (ver bank-rules.service.js#applyRules, `statusChanged
// = matchedEstado !== null && ...`) — fue diseñada para el botón manual "Aplicar reglas"
// (re-aplicar reglas sobre movimientos que YA tienen un status base), nunca tuvo la noción de
// "default sin regla". Antes de que existiera 'nuevo', ese default lo ponía el propio schema
// (`default: 'no_identificado'`) en el momento del import — acá nadie lo reemplazó. Resultado:
// un movimiento que no matchea NINGUNA regla (la inmensa mayoría — las reglas son para casos
// puntuales tipo "SPEI COMPENSACION") se quedaba en 'nuevo' para siempre, sin importar cuántos
// días pasaran. Fix: después de `applyRules()`, un `updateMany` explícito fuerza a
// 'no_identificado' cualquier movimiento que SIGA en 'nuevo' vencido con el mismo filtro —
// vuelve a aplicar el mismo default que tenía el schema antes de esta feature.
//
// Corte de antigüedad: SOLO fecha (sin horas/minutos, pedido explícito del usuario) — inicio
// del día de hoy (America/Mexico_City) menos DIAS_GRACIA_NUEVO días. Así, un movimiento
// importado en cualquier momento de "hace N días" es elegible desde la medianoche de hoy,
// sin depender de a qué hora exacta se importó.
//
// Protegido por el gate de cluster-primario: igual que erpSyncCron/cajaTransferenciaSyncCron/
// estadisticaPorFacturarCron/anticipoGeneradoReconciliacionCron, el require() de este archivo
// en app.js ya vive dentro de `if (ES_WORKER_PRIMARIO)` — ninguno de esos 4 agrega además un
// gate inline porque ninguno se requiere desde otro lado sin ese wrapper (confirmado con
// grep: los 4 solo se requieren desde app.js). Este archivo sigue el mismo criterio, sin
// gate inline redundante.
const cron = require('node-cron');
const BankMovement             = require('../domains/banks/BankMovement.model');
const rulesService              = require('../domains/banks/bank-rules.service');
const { getValue }              = require('../../shared/services/global-config.service');

async function reclasificarNuevos() {
  const diasGracia = Number(await getValue('bancos', 'DIAS_GRACIA_NUEVO'));
  if (!Number.isFinite(diasGracia) || diasGracia < 0) {
    console.error(`[CronBankNuevoReclasificacion] DIAS_GRACIA_NUEVO inválido ("${diasGracia}") — se aborta esta corrida.`);
    return;
  }

  const ahora       = new Date();
  const inicioHoy   = new Date(ahora.getFullYear(), ahora.getMonth(), ahora.getDate());
  const corte       = new Date(inicioHoy.getTime() - diasGracia * 24 * 60 * 60 * 1000);

  const bancos = await BankMovement.distinct('banco', { status: 'nuevo', createdAt: { $lt: corte } });
  if (bancos.length === 0) {
    console.log('[CronBankNuevoReclasificacion] Sin movimientos "nuevo" vencidos — nada que reclasificar.');
    return;
  }

  let totalActualizados  = 0;
  let totalPorDefault    = 0;
  let bancosConError     = 0;
  for (const banco of bancos) {
    try {
      const matchExtra = { status: 'nuevo', createdAt: { $lt: corte } };
      // eslint-disable-next-line no-await-in-loop
      const { actualizados } = await rulesService.applyRules(banco, { matchExtra });
      totalActualizados += actualizados;

      // Fix 2026-12-04 (ver comentario arriba): applyRules() no asigna ningún default cuando
      // ninguna regla matchea — se re-consulta el MISMO filtro que usa internamente applyRules
      // (banco + isActive + matchExtra; ya sin los movimientos que applyRules() sí resolvió) y
      // se fuerza 'no_identificado' al resto.
      // eslint-disable-next-line no-await-in-loop
      const resultadoDefault = await BankMovement.updateMany(
        { banco, isActive: true, ...matchExtra },
        { $set: { status: 'no_identificado' } },
      );
      totalPorDefault += resultadoDefault?.modifiedCount ?? 0;
    } catch (err) {
      bancosConError++;
      console.error(`[CronBankNuevoReclasificacion] Error reclasificando banco "${banco}": ${err.message}`);
    }
  }

  console.log(
    `[CronBankNuevoReclasificacion] ${bancos.length} banco(s) procesado(s) `
    + `(${bancosConError} con error), ${totalActualizados} movimiento(s) reclasificado(s) por regla, `
    + `${totalPorDefault} movimiento(s) a 'no_identificado' por default (sin regla). `
    + `Corte: ${corte.toISOString()} (DIAS_GRACIA_NUEVO=${diasGracia}).`,
  );
}

cron.schedule('10 7 * * *', async () => {
  try {
    await reclasificarNuevos();
  } catch (err) {
    console.error(`[CronBankNuevoReclasificacion] Error fatal: ${err.message}`);
  }
}, { timezone: 'America/Mexico_City' });

module.exports = { reclasificarNuevos };
