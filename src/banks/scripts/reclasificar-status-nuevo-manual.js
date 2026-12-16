'use strict';

/**
 * banks/scripts/reclasificar-status-nuevo-manual.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Script de UN SOLO USO, para correr manualmente en producción justo ANTES de
 * mergear a `main` el revert que elimina el status 'nuevo' de BankMovement
 * (Conciliación Bancaria — se vuelve al comportamiento previo a 2026-12-01).
 *
 * Por qué hace falta: producción lleva desde 2026-12-01 importando movimientos
 * con `status:'nuevo'` por default (ver BankMovement.model.js / bank.service.js
 * #importFile-importIndividual). El cron que los reclasifica a diario
 * (bankNuevoReclasificacionCron.js, 7:10am America/Mexico_City) se borra en el
 * mismo revert — cualquier movimiento que siga en 'nuevo' en el momento del
 * deploy queda huérfano para siempre (el schema deja de aceptar ese valor en
 * escrituras nuevas, pero Mongo no borra ni corrige lo que ya existe).
 *
 * Qué hace: reutiliza LA MISMA lógica que bankNuevoReclasificacionCron.js
 * (bank-rules.service.js#applyRules, reglas categorizar/cambiar_estado, luego
 * default a 'no_identificado' para lo que ninguna regla resuelva) pero SIN el
 * corte de antigüedad (DIAS_GRACIA_NUEVO) — acá queremos vaciar 'nuevo' por
 * completo, sin importar cuándo se importó cada movimiento.
 *
 * Uso:
 *   node src/banks/scripts/reclasificar-status-nuevo-manual.js          (dry-run: solo cuenta, no escribe nada)
 *   node src/banks/scripts/reclasificar-status-nuevo-manual.js --run    (escribe de verdad)
 *
 * Idempotente / re-ejecutable: una corrida con --run que no encuentra ningún
 * banco con status:'nuevo' pendiente no hace nada y lo reporta como tal.
 *
 * IMPORTANTE — orden de operación: correr esto ANTES de que el código que
 * borra el enum 'nuevo' y bank-rules.service.js#applyRules()'s matchExtra se
 * despliegue — el script asume que el código activo en el momento de
 * ejecutarlo todavía soporta 'nuevo' (es decir, correrlo contra el `main`
 * actual, antes del revert).
 *
 * Variable de entorno requerida: MONGODB_URI
 */

require('dotenv').config();

const mongoose      = require('mongoose');
const BankMovement  = require('../domains/banks/BankMovement.model');
const rulesService  = require('../domains/banks/bank-rules.service');

async function run({
  dryRun     = !process.argv.includes('--run'),
  mongodbUri = process.env.MONGODB_URI,
} = {}) {
  if (!mongodbUri) {
    console.error('ERROR: MONGODB_URI no está configurado.');
    process.exit(1);
    return;
  }

  await mongoose.connect(mongodbUri);
  console.log(`Conectado a MongoDB. Modo: ${dryRun ? 'DRY-RUN (no escribe nada)' : 'RUN (escribe de verdad)'}`);

  const bancos = await BankMovement.distinct('banco', { status: 'nuevo' });

  if (bancos.length === 0) {
    console.log('Sin movimientos "nuevo" pendientes — nada que reclasificar.');
    await mongoose.disconnect();
    return;
  }

  console.log(`Banco(s) con movimientos "nuevo": ${bancos.length}`);

  if (dryRun) {
    for (const banco of bancos) {
      // eslint-disable-next-line no-await-in-loop
      const count = await BankMovement.countDocuments({ banco, isActive: true, status: 'nuevo' });
      console.log(`  [dry-run] ${banco}: ${count} movimiento(s) en 'nuevo'`);
    }
    await mongoose.disconnect();
    return;
  }

  let totalActualizados = 0;
  let totalPorDefault   = 0;
  let bancosConError    = 0;

  for (const banco of bancos) {
    try {
      const matchExtra = { status: 'nuevo' };
      // eslint-disable-next-line no-await-in-loop
      const { actualizados } = await rulesService.applyRules(banco, { matchExtra });
      totalActualizados += actualizados;

      // Mismo fix que bankNuevoReclasificacionCron.js (2026-12-04): applyRules()
      // solo cambia status cuando una regla cambiar_estado matchea — el resto
      // (la inmensa mayoría) se fuerza acá al default histórico.
      // eslint-disable-next-line no-await-in-loop
      const resultadoDefault = await BankMovement.updateMany(
        { banco, isActive: true, ...matchExtra },
        { $set: { status: 'no_identificado' } },
      );
      totalPorDefault += resultadoDefault?.modifiedCount ?? 0;
    } catch (err) {
      bancosConError++;
      console.error(`  ERROR reclasificando banco "${banco}": ${err.message}`);
    }
  }

  console.log(
    `\nReclasificación completada. Banco(s): ${bancos.length} (${bancosConError} con error), `
    + `${totalActualizados} movimiento(s) reclasificado(s) por regla, `
    + `${totalPorDefault} movimiento(s) a 'no_identificado' por default (sin regla).`,
  );

  const restantes = await BankMovement.countDocuments({ status: 'nuevo' });
  console.log(`Movimientos que siguen en 'nuevo' tras la corrida: ${restantes}`);

  await mongoose.disconnect();
}

if (require.main === module) {
  run().catch(err => {
    console.error('Error en la reclasificación manual:', err);
    process.exit(1);
  });
}

module.exports = { run };
