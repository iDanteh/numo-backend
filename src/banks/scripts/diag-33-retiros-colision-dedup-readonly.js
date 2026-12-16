'use strict';

// Script de SOLO LECTURA (find/aggregate únicamente). Cruza los 33 montos
// confirmados como "ausentes" en Numo contra TODOS los documentos existentes
// con el mismo concepto BMRCASH/SICOCO, para ver si el mismo monto ya figura
// en otro mes -- la firma exacta de la colisión de dedup Capa 1b (auth+monto,
// sin ventana de fecha) corregida el 2026-12-02.

require('dotenv').config();

const { connectMongo, disconnectMongo } = require('../../config/database.mongo');
const BankMovement = require('../domains/banks/BankMovement.model');

const CASOS = require('C:/Users/proye/AppData/Local/Temp/claude/s/676601276477/scratchpad/retiros33.json');

async function main() {
  await connectMongo();

  const docs = await BankMovement.find({
    isActive: true,
    banco: 'BBVA',
    $or: [
      { concepto: { $regex: 'REFBNTC00500224', $options: 'i' } },
      { concepto: { $regex: 'SICOCO', $options: 'i' } },
    ],
  }, 'folio fecha concepto deposito retiro numeroAutorizacion').lean();

  console.log(`Universo de comparación (BMRCASH+SICOCO): ${docs.length} documentos\n`);

  for (const caso of CASOS) {
    const monto = Math.abs(caso.Monto);
    const coincidencias = docs.filter(d => Math.abs((d.deposito ?? d.retiro ?? 0) - monto) < 0.005);
    console.log(`--- ${caso.Categoria} | ${caso['Fecha banco']} | monto=${monto} ---`);
    console.log(`    "${caso.Concepto}"`);
    if (!coincidencias.length) {
      console.log('    SIN COINCIDENCIA DE MONTO en ningún mes -> consistente con "nunca se envió a Numo"');
    } else {
      console.log(`    COINCIDENCIA(S) DE MONTO EXACTO en otro(s) documento(s) ya existente(s):`);
      for (const c of coincidencias) {
        console.log(`      folio=${c.folio} fecha=${new Date(c.fecha).toISOString().slice(0, 10)} auth=${c.numeroAutorizacion} concepto="${(c.concepto || '').slice(0, 75)}"`);
      }
    }
    console.log('');
  }

  await disconnectMongo();
  process.exit(0);
}

main().catch((err) => { console.error('ERROR:', err.message); process.exit(1); });
