'use strict';

// Script de SOLO LECTURA. Mide cuántos de los 6,324 UUID 'ambiguo' de Fase B
// son en realidad facturas globales (receptor.rfc === 'XAXX010101000', marcador
// ya usado en cfdi-mapping/cfdi-poliza-generator.service.js#_esFacturaGlobalRefacturacion)
// -- hipótesis del usuario 2026-12-16, confirmada en 3 muestras. Cruza Postgres
// (numo_fase_b_test, copia real) con Mongo local (CFDI real, 673K docs).

require('dotenv').config();
const { Client } = require('pg');
const mongoose = require('mongoose');

const BASE_URI = process.env.POSTGRES_URI || 'postgres://postgres:postgres@localhost:5432/numo';
const PG_URI = BASE_URI.replace(/\/[^/]*$/, '/numo_fase_b_test');
const RFC_FACTURA_GLOBAL = 'XAXX010101000';

async function main() {
  const pg = new Client({ connectionString: PG_URI });
  await pg.connect();

  console.log('=== Obteniendo UUID ambiguos reales (misma query que ya validamos) ===');
  const { rows } = await pg.query(`
    SELECT uuid FROM (
      SELECT UPPER(cfdi_uuid) AS uuid, poliza_id FROM poliza_movimientos pm JOIN polizas p ON p.id = pm.poliza_id WHERE cfdi_uuid IS NOT NULL AND p.estado <> 'cancelada'
      UNION
      SELECT UPPER(factura_uuid) AS uuid, poliza_id FROM poliza_movimientos pm JOIN polizas p ON p.id = pm.poliza_id WHERE factura_uuid IS NOT NULL AND p.estado <> 'cancelada'
    ) t
    GROUP BY uuid HAVING COUNT(DISTINCT poliza_id) > 1
  `);
  const uuidsAmbiguos = rows.map((r) => r.uuid);
  console.log(`  Total: ${uuidsAmbiguos.length}\n`);
  await pg.end();

  await mongoose.connect(process.env.MONGODB_URI || 'mongodb://localhost:27017/cfdi_comparator');
  const CFDI = mongoose.connection.db.collection('cfdis');

  console.log('=== Cruzando contra CFDI real (receptor.rfc) en tandas de 1000 ===');
  const esGlobalPorUuid = new Map();
  const noEncontrados = new Set(uuidsAmbiguos);
  for (let i = 0; i < uuidsAmbiguos.length; i += 1000) {
    const tanda = uuidsAmbiguos.slice(i, i + 1000);
    const docs = await CFDI.find(
      { uuid: { $in: tanda } },
      { projection: { uuid: 1, 'receptor.rfc': 1 } },
    ).toArray();
    for (const d of docs) {
      noEncontrados.delete(d.uuid);
      const esGlobal = d.receptor?.rfc === RFC_FACTURA_GLOBAL;
      // Si CUALQUIER documento con ese uuid es factura global, lo marcamos así
      // (todas las copias del mismo CFDI deberían compartir receptor, pero por
      // las dudas no asumimos consistencia perfecta entre docs duplicados).
      if (esGlobal || !esGlobalPorUuid.has(d.uuid)) {
        esGlobalPorUuid.set(d.uuid, esGlobalPorUuid.get(d.uuid) || esGlobal);
      }
    }
  }

  let global = 0, noGlobal = 0;
  for (const uuid of uuidsAmbiguos) {
    if (!esGlobalPorUuid.has(uuid)) continue;
    if (esGlobalPorUuid.get(uuid)) global++; else noGlobal++;
  }

  console.log(`  UUID encontrados en CFDI local: ${uuidsAmbiguos.length - noEncontrados.size}`);
  console.log(`  UUID NO encontrados en CFDI local (sin dato para decidir): ${noEncontrados.size}`);
  console.log(`  De los encontrados -> Factura GLOBAL (XAXX010101000): ${global}`);
  console.log(`  De los encontrados -> Factura NO global (receptor real): ${noGlobal}`);
  console.log(`\n  Si se excluye 'factura global' del ambiguo: quedarían ${noGlobal} casos realmente ambiguos (+ ${noEncontrados.size} sin dato para decidir), de los 6,324 originales.`);

  if (noGlobal > 0) {
    console.log('\n=== Ejemplos de ambiguo REAL (receptor NO genérico) ===');
    let shown = 0;
    for (const uuid of uuidsAmbiguos) {
      if (esGlobalPorUuid.get(uuid) === false) {
        console.log(`  ${uuid}`);
        if (++shown >= 10) break;
      }
    }
  }

  await mongoose.disconnect();
}

main().catch((err) => { console.error('ERROR:', err.message); process.exit(1); });
