'use strict';

// Seed de datos de PRUEBA para poder ejercitar /api/polizas/busqueda-por-cxc
// en LOCAL sin depender del túnel a producción (2026-12-16, a pedido
// explícito del usuario). Escribe SOLO en las bases de DESARROLLO locales
// (POSTGRES_URI/MONGODB_URI del .env de este repo) -- nunca en
// numo_fase_b_test (esa es la copia de solo lectura de producción) ni en
// producción real. Idempotente: borra sus propias filas de pruebas anteriores
// (numero 999001/999002) antes de volver a insertarlas.
//
// Escenario sembrado (calca el patrón real encontrado en producción):
//   - Póliza 999001: estado 'cancelada'.
//   - Póliza 999002: estado 'borrador', folio CONTPAQ 999002 -- el "reemplazo".
//   - Ambas tienen una línea en poliza_movimientos con la MISMA serie
//     ('T0-999900001') y el mismo cfdi_uuid -- el endpoint debe devolver
//     SOLO la 999002 (la no cancelada).
//   - Una segunda Serie-Folio ('T0-999900002') que no existe en ninguna
//     póliza, para probar el caso "no encontrado".

require('dotenv').config();
const { Client } = require('pg');
const mongoose = require('mongoose');

const CFDI_UUID_PRUEBA = 'AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEE01';
const RFC_PRUEBA = 'CCO011113663'; // RFC real ya usado extensivamente en esta misma base de dev

async function seedPostgres() {
  const client = new Client({ connectionString: process.env.POSTGRES_URI });
  await client.connect();

  await client.query('DELETE FROM poliza_movimientos WHERE poliza_id IN (SELECT id FROM polizas WHERE numero IN (999001, 999002) AND rfc = $1)', [RFC_PRUEBA]);
  await client.query('DELETE FROM polizas WHERE numero IN (999001, 999002) AND rfc = $1', [RFC_PRUEBA]);

  const { rows: [cancelada] } = await client.query(
    `INSERT INTO polizas (tipo, numero, fecha, concepto, ejercicio, periodo, rfc, estado, created_at, updated_at)
     VALUES ('I', 999001, '2026-12-01', 'PRUEBA FASE B -- NO ES REAL -- Ingresos ficticio (cancelada)', 2026, 12, $1, 'cancelada', now(), now())
     RETURNING id`,
    [RFC_PRUEBA],
  );
  const { rows: [reemplazo] } = await client.query(
    `INSERT INTO polizas (tipo, numero, fecha, concepto, ejercicio, periodo, rfc, estado, contpaq_folio_contado, created_at, updated_at)
     VALUES ('I', 999002, '2026-12-01', 'PRUEBA FASE B -- NO ES REAL -- Ingresos ficticio (reemplazo)', 2026, 12, $1, 'borrador', 999002, now(), now())
     RETURNING id`,
    [RFC_PRUEBA],
  );

  for (const poliza of [cancelada, reemplazo]) {
    await client.query(
      `INSERT INTO poliza_movimientos (poliza_id, orden, cuenta_faltante, concepto, debe, haber, serie, cfdi_uuid, created_at, updated_at)
       VALUES ($1, 1, false, 'PRUEBA FASE B -- NO ES REAL', 100.00, 0, 'T0-999900001', $2, now(), now())`,
      [poliza.id, CFDI_UUID_PRUEBA],
    );
  }

  console.log('Postgres (numo, local dev) sembrado:');
  console.log(`  Póliza 999001 (cancelada) id=${cancelada.id}`);
  console.log(`  Póliza 999002 (borrador, contpaq_folio_contado=999002) id=${reemplazo.id}`);
  console.log('  Ambas con serie=T0-999900001, cfdi_uuid=' + CFDI_UUID_PRUEBA);

  await client.end();
}

async function seedMongo() {
  await mongoose.connect(process.env.MONGODB_URI);
  const db = mongoose.connection.db;
  const CR = db.collection('collectionrequests');

  await CR.deleteMany({ 'cxcs.serie': 'T0', 'cxcs.folioExterno': { $in: ['999900001', '999900002'] } });
  await CR.insertOne({
    _id: new mongoose.Types.ObjectId(),
    estado: 'identificado',
    nota: 'PRUEBA FASE B -- NO ES REAL',
    cxcs: [
      { serie: 'T0', folioExterno: '999900001', folioFiscal: CFDI_UUID_PRUEBA },
      { serie: 'T0', folioExterno: '999900002', folioFiscal: null }, // a propósito: no tiene póliza
    ],
    createdAt: new Date(),
    updatedAt: new Date(),
  });

  console.log('\nMongo (cfdi_comparator, local dev) sembrado: 1 CollectionRequest de prueba con 2 CxC.');
  await mongoose.disconnect();
}

async function main() {
  await seedPostgres();
  await seedMongo();
  console.log('\nListo. Probar con body: { "cxcs": [ { "serie": "T0", "folioExterno": "999900001" }, { "serie": "T0", "folioExterno": "999900002" } ] }');
}

main().catch((err) => { console.error('ERROR:', err.message); process.exit(1); });
