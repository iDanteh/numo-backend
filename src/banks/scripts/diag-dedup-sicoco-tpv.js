'use strict';

/**
 * diag-dedup-sicoco-tpv.js
 *
 * Diagnostico de solo lectura: confirmar si "00500224" y "005092781" (tokens
 * extraidos tras '/' en comisiones BBVA "... / 00500224 SICOCO <MES> <ANIO>" y
 * "... / 005092781 TARJETAS BANCARIAS (TPV) MES ANTERIOR") son un folio de
 * contrato/cliente FIJO que se repite cada mes, en vez de un numero de
 * autorizacion por transaccion.
 *
 * Uso:
 *   node src/banks/scripts/diag-dedup-sicoco-tpv.js
 */

require('dotenv').config();

const { connectMongo, disconnectMongo } = require('../../config/database.mongo');
const BankMovement = require('../domains/banks/BankMovement.model');

async function reportarToken(token) {
  console.log(`\n== Historial completo en BD con numeroAutorizacion ~ ${token} ==`);
  const authNorm = token.replace(/^0+/, '');
  const movs = await BankMovement.find({
    isActive: true,
    banco: 'BBVA',
    numeroAutorizacion: { $regex: `^0*${authNorm}$` },
  }, 'fecha retiro deposito saldo numeroAutorizacion concepto').sort({ fecha: 1 }).lean();
  console.log(`Encontrados: ${movs.length}`);
  for (const m of movs) {
    console.log(`  ${m.fecha?.toISOString?.().slice(0, 10)} | retiro=${m.retiro} deposito=${m.deposito} saldo=${m.saldo} | auth=${m.numeroAutorizacion} | ${(m.concepto || '').slice(0, 70)}`);
  }
}

async function main() {
  await connectMongo();
  await reportarToken('00500224');
  await reportarToken('005092781');
  await disconnectMongo();
  process.exit(0);
}

main().catch((err) => { console.error(err); process.exit(1); });
