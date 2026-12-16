'use strict';

// Script de SOLO LECTURA (confirmado explícitamente con el usuario: no
// modifica, borra ni altera nada). Solo .find()/.aggregate()/.lean().
// Confirma o descarta si las cargas SICOCO/TPV/BMRCASH de octubre 2026
// quedaron tragadas por el bug de dedup (Capa 1b, numeroAutorizacion+monto sin
// ventana de fecha) corregido el 2026-12-02 -- ver memoria
// project/banks-bbva-dedup-folios-recurrentes, pendiente explícito sin cerrar.

require('dotenv').config();

const { connectMongo, disconnectMongo } = require('../../config/database.mongo');
const BankMovement = require('../domains/banks/BankMovement.model');

async function main() {
  await connectMongo();

  console.log('=== 0. Control de sanidad: folio 50414 (deposito $5582.29, 02/10/2026) ===');
  const control = await BankMovement.findOne({ folio: '50414' }, 'folio fecha concepto deposito retiro banco status').lean();
  console.log(control || '(NO ENCONTRADO -- revisar si el tunel apunta a la BD correcta)');

  console.log('\n=== 1. SICOCO: auth normalizado "500224" o concepto SICOCO (toda fecha) ===');
  const sicoco = await BankMovement.find({
    isActive: true,
    banco: 'BBVA',
    $or: [
      { numeroAutorizacion: { $regex: '^0*500224$' } },
      { concepto: { $regex: 'SICOCO', $options: 'i' } },
    ],
  }, 'folio fecha concepto deposito retiro numeroAutorizacion referenciaNumerica status').sort({ fecha: 1 }).lean();
  if (!sicoco.length) {
    console.log('(ningun documento encontrado)');
  } else {
    for (const d of sicoco) {
      console.log(`  folio=${d.folio} fecha=${new Date(d.fecha).toISOString().slice(0, 10)} monto=${d.deposito ?? d.retiro} auth=${d.numeroAutorizacion} ref=${d.referenciaNumerica} status=${d.status} concepto="${(d.concepto || '').slice(0, 70)}"`);
    }
    const meses = [...new Set(sicoco.map(d => new Date(d.fecha).toISOString().slice(0, 7)))].sort();
    console.log(`  Meses con documento SICOCO: ${meses.join(', ')}`);
    console.log(`  ¿Existe 2026-10? ${meses.includes('2026-10') ? 'SI' : 'NO -- confirma el hueco'}`);
  }

  console.log('\n=== 2. TERMINALES PUNTO DE VENTA, octubre 2026 ===');
  const inicio = new Date(Date.UTC(2026, 9, 1, 0));
  const fin = new Date(Date.UTC(2026, 10, 1, 0));
  const tpvOct = await BankMovement.find({
    isActive: true,
    banco: 'BBVA',
    concepto: { $regex: 'TERMINALES PUNTO DE VENTA', $options: 'i' },
    fecha: { $gte: inicio, $lt: fin },
  }, 'folio fecha concepto deposito retiro').sort({ fecha: 1 }).lean();
  console.log(`  Documentos TPV en octubre 2026: ${tpvOct.length}`);
  for (const d of tpvOct.slice(0, 20)) {
    console.log(`  folio=${d.folio} fecha=${new Date(d.fecha).toISOString().slice(0, 10)} monto=${d.deposito ?? d.retiro} concepto="${(d.concepto || '').slice(0, 70)}"`);
  }

  console.log('\n=== 3. BMRCASH (REFBNTC00500224): colisiones auth+monto entre meses distintos ===');
  const bmrcash = await BankMovement.aggregate([
    { $match: { isActive: true, banco: 'BBVA', concepto: { $regex: 'REFBNTC00500224', $options: 'i' } } },
    {
      $project: {
        folio: 1, fecha: 1, concepto: 1, deposito: 1, retiro: 1, numeroAutorizacion: 1,
        mes: { $dateToString: { format: '%Y-%m', date: '$fecha' } },
      },
    },
    { $sort: { fecha: 1 } },
  ]);
  console.log(`  Total documentos con REFBNTC00500224 en el concepto: ${bmrcash.length}`);
  const byAuthMonto = new Map();
  for (const d of bmrcash) {
    const k = `${d.numeroAutorizacion}|${d.deposito ?? d.retiro}`;
    if (!byAuthMonto.has(k)) byAuthMonto.set(k, []);
    byAuthMonto.get(k).push(d);
  }
  for (const [k, docs] of byAuthMonto) {
    if (docs.length < 2) continue;
    const meses = [...new Set(docs.map(d => d.mes))];
    if (meses.length < 2) continue;
    console.log(`  COLISION auth+monto=${k} en ${meses.length} meses (${meses.sort().join(', ')}):`);
    for (const d of docs) console.log(`      folio=${d.folio} fecha=${d.mes} concepto="${(d.concepto || '').slice(0, 80)}"`);
  }
  console.log('\n  Meses con al menos un documento REFBNTC00500224:', [...new Set(bmrcash.map(d => d.mes))].sort().join(', '));
  console.log('  ¿Existe 2026-10?', bmrcash.some(d => d.mes === '2026-10') ? 'SI' : 'NO -- ningun BMRCASH de octubre esta en la BD');

  await disconnectMongo();
  process.exit(0);
}

main().catch((err) => { console.error('ERROR:', err.message); process.exit(1); });
