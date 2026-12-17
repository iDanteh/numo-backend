'use strict';

// ficha-efectivo-transferencia-sync.service.js — reemplazo de caja-transferencia-sync.service.js
// (2026-12-17, roadmap avisado por el usuario: deprecar "Transferencias entre cajas" en favor
// de sugerencias basadas en Fichas de efectivo). A diferencia del original, NO hay nada que
// sincronizar desde un sistema externo (Kore) — FichaEfectivo (reportes-por-facturar, feature
// de Daniel, SOLO LECTURA acá) ya vive local en Mongo, se guarda al imprimir la ficha. Por eso
// esto NO es un cron: es un upsert idempotente que se puede llamar tanto manualmente como en
// cada carga de la bandeja (GET .../bandeja), sin costo real de llamarlo de más.
//
// CORRECCIÓN 2026-12-17 (bug real reportado por el usuario): 1 match por FICHA completa, no
// por banco — ver el comentario largo en FichaEfectivoMatch.model.js. El importe a matchear es
// totales.totalEntregar; bancos[] se guarda SIN importe (es puramente informativo).

const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const FichaEfectivoMatch = require('./FichaEfectivoMatch.model');

// Crea un FichaEfectivoMatch 'pendiente' por cada ficha vigente que todavía no tenga uno —
// $setOnInsert asegura que un match ya confirmado/descartado NUNCA se pisa, igual que el
// $setOnInsert de caja-transferencia-sync.service.js con CajaTransferencia.
async function sincronizarPendientes() {
  const fichas = await FichaEfectivo.find({ estado: 'vigente', 'bancos.0': { $exists: true } })
    .select('folio anio sucursal centroCostoId fechaFin bancos totales.totalEntregar')
    .lean();

  let nuevos = 0;
  for (const ficha of fichas) {
    const fichaEfectivoId = String(ficha._id);
    // eslint-disable-next-line no-await-in-loop
    const resultado = await FichaEfectivoMatch.findOneAndUpdate(
      { fichaEfectivoId },
      {
        $setOnInsert: {
          fichaEfectivoId,
          folio:         ficha.folio         ?? null,
          anio:          ficha.anio          ?? null,
          sucursal:      ficha.sucursal      ?? null,
          centroCostoId: ficha.centroCostoId ?? null,
          bancos:        ficha.bancos.map(b => ({ banco: b.banco ?? null, numeroCuenta: b.numeroCuenta ?? null })),
          importe:       ficha.totales?.totalEntregar ?? 0,
          fechaFin:      ficha.fechaFin      ?? null,
          estatusMatch:  'pendiente',
        },
      },
      { upsert: true, new: false, rawResult: true },
    );
    // rawResult.lastErrorObject.upserted trae el _id SOLO cuando el upsert insertó un
    // documento nuevo — si ya existía, viene undefined (mismo criterio para contar "nuevos"
    // que el resto de servicios de sincronización idempotente del dominio).
    if (resultado?.lastErrorObject?.upserted) nuevos++;
  }

  return { nuevos };
}

module.exports = { sincronizarPendientes };
