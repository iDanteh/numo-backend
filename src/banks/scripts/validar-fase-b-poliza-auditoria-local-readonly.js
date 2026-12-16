'use strict';

// Script de SOLO LECTURA. Valida la Fase B (poliza-auditoria.pure.js) contra
// la copia real de producción cargada en el Postgres local `numo_fase_b_test`
// (762,510 filas en poliza_movimientos al 2026-12-16). NO usa connectPostgres()
// de la app (ese método corre syncModels() -- ALTER/CREATE TABLE -- y jamás
// debe tocar una base con datos reales, aunque sea una copia local). Usa
// `pg.Client` crudo, apuntado explícitamente a numo_fase_b_test, SOLO SELECT.
//
// Nota: la copia de producción fue solo de Postgres (tablas). El Mongo local
// de dev (cfdi_comparator) no tiene folioFiscal reales (CollectionRequest y
// BankMovement devuelven 0 documentos con folioFiscal no nulo) -- por eso
// este script valida con los propios UUID de poliza_movimientos como entrada
// (auto-consistencia contra datos reales), no con un cruce Mongo real.

require('dotenv').config();
const { Client } = require('pg');
const crypto = require('crypto');
const { construirMapas, clasificarFolioFiscal } = require('../domains/polizas/poliza-auditoria.pure');

// Reusa el usuario/password del .env local (ya autenticado contra este mismo
// Postgres), solo pisa el nombre de la base por numo_fase_b_test.
const BASE_URI = process.env.POSTGRES_URI || 'postgres://postgres:postgres@localhost:5432/numo';
const LOCAL_PG_URI = BASE_URI.replace(/\/[^/]*$/, '/numo_fase_b_test');

async function main() {
  const client = new Client({ connectionString: LOCAL_PG_URI });
  await client.connect();
  console.log('Conectado a numo_fase_b_test (copia local de producción, solo lectura)\n');

  console.log('=== 0. Tamaño real de la tabla ===');
  const total = await client.query('SELECT COUNT(*) FROM poliza_movimientos');
  const conUuid = await client.query(
    'SELECT COUNT(*) FROM poliza_movimientos WHERE cfdi_uuid IS NOT NULL OR factura_uuid IS NOT NULL'
  );
  console.log(`  Total filas: ${total.rows[0].count}`);
  console.log(`  Filas con cfdi_uuid y/o factura_uuid: ${conUuid.rows[0].count}\n`);

  console.log('=== 1. Cargando filas reales (excluyendo pólizas canceladas) y construyendo mapas ===');
  // Mismo JOIN+filtro que ya aplica poliza-auditoria.repository.js (confirmado
  // con el usuario 2026-12-16): una póliza cancelada no cuenta como contabilizada.
  const { rows } = await client.query(
    `SELECT pm.poliza_id AS "polizaId", pm.cfdi_uuid AS "cfdiUuid", pm.factura_uuid AS "facturaUuid"
     FROM poliza_movimientos pm
     JOIN polizas p ON p.id = pm.poliza_id
     WHERE (pm.cfdi_uuid IS NOT NULL OR pm.factura_uuid IS NOT NULL)
       AND p.estado <> 'cancelada'`
  );
  const mapas = construirMapas(rows);
  console.log(`  UUID distintos en cfdi_uuid: ${mapas.porCfdiUuid.size}`);
  console.log(`  UUID distintos en factura_uuid: ${mapas.porFacturaUuid.size}\n`);

  console.log('=== 2. Auto-consistencia: clasificar cada UUID real contra sus propios mapas ===');
  const todosLosUuid = new Set([...mapas.porCfdiUuid.keys(), ...mapas.porFacturaUuid.keys()]);
  const conteo = { contabilizado: 0, sin_poliza: 0, ambiguo: 0 };
  const porVia = { cfdi_uuid: 0, factura_uuid: 0, ambas: 0 };
  const ejemplosAmbiguos = [];

  for (const uuid of todosLosUuid) {
    const r = clasificarFolioFiscal(uuid, mapas);
    conteo[r.estado]++;
    if (r.estado === 'contabilizado') porVia[r.via]++;
    if (r.estado === 'ambiguo' && ejemplosAmbiguos.length < 10) {
      ejemplosAmbiguos.push({
        uuid,
        polizaIdsPorCfdi: [...(mapas.porCfdiUuid.get(uuid) || [])],
        polizaIdsPorFactura: [...(mapas.porFacturaUuid.get(uuid) || [])],
      });
    }
  }

  console.log(`  Total UUID distintos evaluados: ${todosLosUuid.size}`);
  console.log(`  contabilizado: ${conteo.contabilizado} | ambiguo: ${conteo.ambiguo} | sin_poliza: ${conteo.sin_poliza}`);
  console.log(`  (sin_poliza debería ser 0 acá -- si no lo es, hay un bug real en clasificarFolioFiscal)`);
  console.log(`  Vía de match entre los contabilizados: cfdi_uuid=${porVia.cfdi_uuid} | factura_uuid=${porVia.factura_uuid} | ambas=${porVia.ambas}`);
  console.log(`  (factura_uuid=${porVia.factura_uuid} es el caso de Cobranza que el cruce viejo de poliza.repository.js NO detectaba)\n`);

  if (ejemplosAmbiguos.length) {
    console.log(`=== 3. Ejemplos reales de 'ambiguo' encontrados en producción (máx 10 de ${conteo.ambiguo}) ===`);
    for (const ej of ejemplosAmbiguos) {
      console.log(`  uuid=${ej.uuid} poliza_id(s) vía cfdi_uuid=[${ej.polizaIdsPorCfdi}] vía factura_uuid=[${ej.polizaIdsPorFactura}]`);
    }
  } else {
    console.log('=== 3. No se encontraron casos de "ambiguo" en los datos reales de producción ===');
  }

  console.log('\n=== 4. Caso sin_poliza: UUID que nunca existieron en la tabla ===');
  for (let i = 0; i < 3; i++) {
    const inventado = crypto.randomUUID();
    const r = clasificarFolioFiscal(inventado, mapas);
    console.log(`  ${inventado} -> ${r.estado} (esperado: sin_poliza)`);
  }

  await client.end();
  console.log('\nListo. No se escribió nada (solo SELECT).');
}

main().catch((err) => { console.error('ERROR:', err.message); process.exit(1); });
