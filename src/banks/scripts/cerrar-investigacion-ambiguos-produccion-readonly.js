'use strict';

// Script de SOLO LECTURA contra el Mongo de PRODUCCION (vía túnel SSH ya
// abierto, localhost:37018). Objetivo: cerrar la investigación de los 6,324
// casos 'ambiguo' de Fase B, buscando en producción real los 2,915 UUID que
// no se encontraron en el Mongo local de dev. SOLO .find()/.countDocuments(),
// jamás updateOne/deleteOne/bulkWrite/insertOne. Las credenciales se leen de
// process.env (MONGO_USER_PROD/MONGO_PASS_PROD) -- NUNCA se imprimen ni se
// loguean, tampoco la connection string completa.

require('dotenv').config();
const { Client } = require('pg');
const mongoose = require('mongoose');

const BASE_URI = process.env.POSTGRES_URI || 'postgres://postgres:postgres@localhost:5432/numo';
const PG_URI = BASE_URI.replace(/\/[^/]*$/, '/numo_fase_b_test');
const RFC_FACTURA_GLOBAL = 'XAXX010101000';

async function obtenerAmbiguosReales(pg) {
  const { rows } = await pg.query(`
    SELECT uuid FROM (
      SELECT UPPER(cfdi_uuid) AS uuid, poliza_id FROM poliza_movimientos pm JOIN polizas p ON p.id = pm.poliza_id WHERE cfdi_uuid IS NOT NULL AND p.estado <> 'cancelada'
      UNION
      SELECT UPPER(factura_uuid) AS uuid, poliza_id FROM poliza_movimientos pm JOIN polizas p ON p.id = pm.poliza_id WHERE factura_uuid IS NOT NULL AND p.estado <> 'cancelada'
    ) t
    GROUP BY uuid HAVING COUNT(DISTINCT poliza_id) > 1
  `);
  return rows.map((r) => r.uuid);
}

async function buscarEnMongo(db, uuids) {
  const encontrados = new Map();
  for (let i = 0; i < uuids.length; i += 1000) {
    const tanda = uuids.slice(i, i + 1000);
    const docs = await db.collection('cfdis').find(
      { uuid: { $in: tanda } },
      { projection: { uuid: 1, 'receptor.rfc': 1 } },
    ).toArray();
    for (const d of docs) {
      const esGlobal = d.receptor?.rfc === RFC_FACTURA_GLOBAL;
      if (!encontrados.has(d.uuid)) encontrados.set(d.uuid, esGlobal);
      else if (esGlobal) encontrados.set(d.uuid, true);
    }
  }
  return encontrados;
}

async function main() {
  const pg = new Client({ connectionString: PG_URI });
  await pg.connect();
  console.log('=== 1. Recalculando el universo de 6,324 ambiguos reales (Postgres, copia local) ===');
  const todosLosAmbiguos = await obtenerAmbiguosReales(pg);
  console.log(`  Total: ${todosLosAmbiguos.length}\n`);
  await pg.end();

  console.log('=== 2. Separando: ¿cuáles ya resolvimos contra el Mongo LOCAL de dev? ===');
  await mongoose.connect(process.env.MONGODB_URI || 'mongodb://localhost:27017/cfdi_comparator');
  const resueltoLocal = await buscarEnMongo(mongoose.connection.db, todosLosAmbiguos);
  const pendientes = todosLosAmbiguos.filter((u) => !resueltoLocal.has(u));
  console.log(`  Resueltos con Mongo local: ${resueltoLocal.size}`);
  console.log(`  Pendientes (van a producción): ${pendientes.length}\n`);
  await mongoose.disconnect();

  console.log('=== 3. Conectando a Mongo de PRODUCCIÓN vía túnel (localhost:37018), SOLO LECTURA ===');
  if (!process.env.MONGO_USER_PROD || !process.env.MONGO_PASS_PROD) {
    throw new Error('Faltan MONGO_USER_PROD / MONGO_PASS_PROD en el entorno.');
  }
  const prodConn = mongoose.createConnection('mongodb://localhost:37018/cfdi_comparator', {
    user: process.env.MONGO_USER_PROD,
    pass: process.env.MONGO_PASS_PROD,
    authSource: 'admin',
  });
  await prodConn.asPromise();
  console.log('  Conectado.\n');

  console.log(`=== 4. Buscando los ${pendientes.length} UUID pendientes en producción real ===`);
  const resueltoProd = await buscarEnMongo(prodConn.db, pendientes);
  const siguenSinAparecer = pendientes.filter((u) => !resueltoProd.has(u));

  // Consolidado final
  let global = 0, noGlobal = 0;
  for (const esGlobal of resueltoLocal.values()) { if (esGlobal) global++; else noGlobal++; }
  for (const esGlobal of resueltoProd.values()) { if (esGlobal) global++; else noGlobal++; }

  console.log('\n=== CIERRE DE LA INVESTIGACIÓN ===');
  console.log(`  Total ambiguo original: ${todosLosAmbiguos.length}`);
  console.log(`  Factura GLOBAL confirmada (dev + prod): ${global}`);
  console.log(`  Contradicción REAL confirmada (receptor específico, dev + prod): ${noGlobal}`);
  console.log(`  Ni siquiera existen en producción (UUID fantasma, ni dev ni prod): ${siguenSinAparecer.length}`);

  if (siguenSinAparecer.length) {
    console.log('\n  Ejemplos de UUID que NO existen ni en producción (primeros 10):');
    for (const u of siguenSinAparecer.slice(0, 10)) console.log(`    ${u}`);
  }

  await prodConn.close();
  console.log('\nListo. Conexión a producción cerrada. Ninguna escritura realizada.');
}

main().catch((err) => {
  // Nunca loguear err completo (el driver a veces incluye la connection string con credenciales).
  console.error('ERROR:', (err.message || '').replace(/mongodb:\/\/[^@]+@/, 'mongodb://***:***@'));
  process.exit(1);
});
