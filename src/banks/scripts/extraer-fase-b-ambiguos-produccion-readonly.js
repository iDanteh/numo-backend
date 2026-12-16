'use strict';

// Script de SOLO LECTURA. Extrae el detalle completo de los casos 'ambiguo'
// de Fase B (poliza-auditoria) contra la copia real de producción en
// numo_fase_b_test, para que el equipo de contabilidad revise si son
// duplicados reales o ventas originadas en una sucursal y cobradas en otra
// (hipótesis del usuario, 2026-12-16). NO usa connectPostgres() de la app.
// Solo SELECT. Exporta un Excel a la raíz del proyecto.

require('dotenv').config();
const { Client } = require('pg');
const ExcelJS = require('exceljs');
const path = require('path');

const BASE_URI = process.env.POSTGRES_URI || 'postgres://postgres:postgres@localhost:5432/numo';
const LOCAL_PG_URI = BASE_URI.replace(/\/[^/]*$/, '/numo_fase_b_test');

function extraerSucursal(concepto) {
  const m = (concepto || '').match(/Suc\.\s*([^\d]+?)\s+D[ií]a/i);
  return m ? m[1].trim() : '(no parseable)';
}

async function main() {
  const client = new Client({ connectionString: LOCAL_PG_URI });
  await client.connect();
  console.log('Conectado a numo_fase_b_test (solo lectura)\n');

  // Mismo criterio que poliza-auditoria.repository.js: excluye pólizas canceladas.
  console.log('=== Buscando UUID ambiguos reales (poliza.estado <> cancelada) ===');
  const { rows: pares } = await client.query(`
    SELECT uuid, via, pm.poliza_id AS "polizaId"
    FROM (
      SELECT UPPER(cfdi_uuid) AS uuid, 'cfdi_uuid' AS via, poliza_id
      FROM poliza_movimientos pm JOIN polizas p ON p.id = pm.poliza_id
      WHERE cfdi_uuid IS NOT NULL AND p.estado <> 'cancelada'
      UNION
      SELECT UPPER(factura_uuid) AS uuid, 'factura_uuid' AS via, poliza_id
      FROM poliza_movimientos pm JOIN polizas p ON p.id = pm.poliza_id
      WHERE factura_uuid IS NOT NULL AND p.estado <> 'cancelada'
    ) pm
    WHERE uuid IN (
      SELECT uuid FROM (
        SELECT UPPER(cfdi_uuid) AS uuid, poliza_id FROM poliza_movimientos pm JOIN polizas p ON p.id = pm.poliza_id WHERE cfdi_uuid IS NOT NULL AND p.estado <> 'cancelada'
        UNION
        SELECT UPPER(factura_uuid) AS uuid, poliza_id FROM poliza_movimientos pm JOIN polizas p ON p.id = pm.poliza_id WHERE factura_uuid IS NOT NULL AND p.estado <> 'cancelada'
      ) t
      GROUP BY uuid HAVING COUNT(DISTINCT poliza_id) > 1
    )
  `);

  // Agrupar por uuid
  const porUuid = new Map();
  for (const r of pares) {
    if (!porUuid.has(r.uuid)) porUuid.set(r.uuid, { vias: new Set(), polizaIds: new Set() });
    porUuid.get(r.uuid).vias.add(r.via);
    porUuid.get(r.uuid).polizaIds.add(r.polizaId);
  }
  console.log(`  UUID ambiguos encontrados: ${porUuid.size}\n`);

  // Traer detalle de todas las pólizas involucradas de una sola vez
  const todosLosPolizaIds = [...new Set([...porUuid.values()].flatMap((v) => [...v.polizaIds]))];
  const { rows: polizasDetalle } = await client.query(
    `SELECT id, numero, estado, concepto, fecha, rfc FROM polizas WHERE id = ANY($1::int[])`,
    [todosLosPolizaIds],
  );
  const polizaPorId = new Map(polizasDetalle.map((p) => [p.id, p]));

  // Construir filas del reporte
  const filas = [];
  for (const [uuid, info] of porUuid) {
    const polizas = [...info.polizaIds].map((id) => polizaPorId.get(id)).filter(Boolean);
    const sucursales = polizas.map((p) => extraerSucursal(p.concepto));
    const fechas = polizas.map((p) => new Date(p.fecha).toISOString().slice(0, 10));
    const mismaSucursal = new Set(sucursales).size === 1;
    const mismaFecha = new Set(fechas).size === 1;
    filas.push({
      uuid,
      via: [...info.vias].join('+'),
      poliza_ids: [...info.polizaIds].join(', '),
      sucursales: sucursales.join(' / '),
      fechas: fechas.join(' / '),
      conceptos: polizas.map((p) => p.concepto).join(' || '),
      mismaSucursal: mismaSucursal ? 'SI' : 'NO',
      mismaFecha: mismaFecha ? 'SI' : 'NO',
      categoria: !mismaSucursal
        ? 'Distinta sucursal (posible venta cobrada en otra sucursal)'
        : (mismaFecha ? 'Misma sucursal y fecha (revisar duplicado)' : 'Misma sucursal, distinta fecha'),
    });
  }

  const resumen = {};
  for (const f of filas) resumen[f.categoria] = (resumen[f.categoria] || 0) + 1;
  console.log('=== Resumen por categoría ===');
  for (const [cat, n] of Object.entries(resumen)) console.log(`  ${cat}: ${n}`);

  // Excel
  const wb = new ExcelJS.Workbook();
  const ws = wb.addWorksheet('Ambiguos Fase B');
  ws.columns = [
    { header: 'UUID', key: 'uuid', width: 38 },
    { header: 'Vía', key: 'via', width: 14 },
    { header: 'poliza_id(s)', key: 'poliza_ids', width: 16 },
    { header: 'Sucursales', key: 'sucursales', width: 30 },
    { header: 'Fechas póliza', key: 'fechas', width: 24 },
    { header: 'Categoría', key: 'categoria', width: 45 },
    { header: 'Conceptos completos', key: 'conceptos', width: 80 },
  ];
  ws.addRows(filas);
  ws.getRow(1).font = { bold: true };

  const outPath = path.resolve(__dirname, '../../../../Fase-B-Ambiguos-Produccion-2026-12-16.xlsx');
  await wb.xlsx.writeFile(outPath);
  console.log(`\nExcel generado: ${outPath}`);
  console.log(`Total filas exportadas: ${filas.length}`);

  await client.end();
}

main().catch((err) => { console.error('ERROR:', err.message); process.exit(1); });
