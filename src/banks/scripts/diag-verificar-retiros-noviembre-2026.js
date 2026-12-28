'use strict';

/**
 * banks/scripts/diag-verificar-retiros-noviembre-2026.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Solo lectura. Confirma si los 7 retiros BBVA de noviembre 2026 que
 * backfill-retiros-sin-registro-noviembre-2026.js esperaba insertar YA
 * existen en BankMovement (y con qué folio/concepto/hash/origen real),
 * tras el dry-run que mostró 0 candidatos faltantes.
 *
 * Uso: docker exec numo-backend node src/banks/scripts/diag-verificar-retiros-noviembre-2026.js
 */

require('dotenv').config();

const BankMovement = require('../domains/banks/BankMovement.model');
const { connectMongo, disconnectMongo } = require('../../config/database.mongo');

const BANCO = 'BBVA';
const TOLERANCIA_MONTO = 0.02;

const ESPERADOS = [
  { fecha: '2026-11-03', retiro: 3617.00 },
  { fecha: '2026-11-03', retiro: 7642.50 },
  { fecha: '2026-11-03', retiro: 99575.63 },
  { fecha: '2026-11-05', retiro: 8352.00 },
  { fecha: '2026-11-11', retiro: 119433.69 },
  { fecha: '2026-11-18', retiro: 33825.62 },
  { fecha: '2026-11-28', retiro: 2600000.00 },
];

async function run() {
  await connectMongo();
  try {
    for (const { fecha, retiro } of ESPERADOS) {
      const dia0 = new Date(`${fecha}T00:00:00Z`);
      const dia1 = new Date(dia0); dia1.setUTCDate(dia1.getUTCDate() + 1);

      const docs = await BankMovement.find({
        banco: BANCO,
        fecha: { $gte: dia0, $lt: dia1 },
        retiro: { $gte: retiro - TOLERANCIA_MONTO, $lte: retiro + TOLERANCIA_MONTO },
      }, { folio: 1, concepto: 1, retiro: 1, hash: 1, createdAt: 1, numeroAutorizacion: 1, _changelog: 1 }).lean();

      console.log(`\n${fecha} | retiro esperado: ${retiro}`);
      if (docs.length === 0) {
        console.log('  -> SIN equivalente real (sigue faltando, el dry-run estaba mal o cambió algo).');
      }
      for (const d of docs) {
        console.log(
          `  -> folio ${d.folio} | retiro:${d.retiro} | auth:${d.numeroAutorizacion} | ` +
          `concepto:"${d.concepto}" | creado:${d.createdAt?.toISOString()} | ` +
          `via:${d._changelog?.[0]?.via ?? 'import normal (sin _changelog de backfill)'}`,
        );
      }
    }
  } finally {
    await disconnectMongo();
  }
}

if (require.main === module) {
  run().catch(err => {
    console.error('Error en el diagnóstico:', err);
    process.exit(1);
  });
}

module.exports = { run };
