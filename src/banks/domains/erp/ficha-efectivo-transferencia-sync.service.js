'use strict';

// ficha-efectivo-transferencia-sync.service.js — reemplazo de caja-transferencia-sync.service.js
// (2026-12-17, roadmap avisado por el usuario: deprecar "Transferencias entre cajas" en favor
// de sugerencias basadas en Fichas de efectivo). A diferencia del original, NO hay nada que
// sincronizar desde un sistema externo (Kore) — FichaEfectivo (reportes-por-facturar, feature
// de Daniel, SOLO LECTURA acá) ya vive local en Mongo, se guarda al imprimir la ficha. Por eso
// esto NO es un cron: es un upsert idempotente que se puede llamar tanto manualmente como en
// cada carga de la bandeja (GET .../bandeja), sin costo real de llamarlo de más.

const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const FichaEfectivoBancoMatch = require('./FichaEfectivoBancoMatch.model');

// Crea un FichaEfectivoBancoMatch 'pendiente' por cada (ficha vigente, banco) que todavía no
// tenga uno — $setOnInsert asegura que un match ya confirmado/descartado NUNCA se pisa, igual
// que el $setOnInsert de caja-transferencia-sync.service.js con CajaTransferencia.
async function sincronizarPendientes() {
  const fichas = await FichaEfectivo.find({ estado: 'vigente', 'bancos.0': { $exists: true } })
    .select('folio anio sucursal centroCostoId fechaFin bancos')
    .lean();

  let nuevos = 0;
  for (const ficha of fichas) {
    const fichaEfectivoId = String(ficha._id);
    for (let bancoIndex = 0; bancoIndex < ficha.bancos.length; bancoIndex++) {
      const b = ficha.bancos[bancoIndex];
      // eslint-disable-next-line no-await-in-loop
      const resultado = await FichaEfectivoBancoMatch.findOneAndUpdate(
        { fichaEfectivoId, bancoIndex },
        {
          $setOnInsert: {
            fichaEfectivoId,
            bancoIndex,
            folio:         ficha.folio         ?? null,
            anio:          ficha.anio          ?? null,
            sucursal:      ficha.sucursal      ?? null,
            centroCostoId: ficha.centroCostoId ?? null,
            banco:         b.banco             ?? null,
            numeroCuenta:  b.numeroCuenta      ?? null,
            importe:       b.importe           ?? 0,
            fechaFin:      ficha.fechaFin      ?? null,
            estatusMatch:  'pendiente',
          },
        },
        { upsert: true, new: false, rawResult: true },
      );
      // rawResult.lastErrorObject.upserted trae el _id SOLO cuando el upsert insertó un
      // documento nuevo — si ya existía, viene undefined (mismo criterio para contar
      // "nuevos" que el resto de servicios de sincronización idempotente del dominio).
      if (resultado?.lastErrorObject?.upserted) nuevos++;
    }
  }

  return { nuevos };
}

module.exports = { sincronizarPendientes };
