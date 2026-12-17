'use strict';

/**
 * banks/scripts/backfill-ficha-ventas-deposito.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Llena `deposito` (ventas que suman a lo que se deposita) en las fichas de efectivo guardadas antes del
 * 2026-12-17. Las nuevas ya lo guardan al guardar / actualizar. Solo agrega ese campo: no cambia totales,
 * detalle ni estado.
 *
 * Idempotente: solo toca fichas sin `deposito.total`.
 *
 * Uso:
 *   node src/banks/scripts/backfill-ficha-ventas-deposito.js          (dry-run, no escribe nada)
 *   node src/banks/scripts/backfill-ficha-ventas-deposito.js --apply  (escribe de verdad)
 */

require('dotenv').config();

const mongoose = require('mongoose');
const FichaEfectivo = require('../domains/reportes-por-facturar/FichaEfectivo.model');
const { ventasDeposito } = require('../domains/reportes-por-facturar/reportes-por-facturar.fichas-guardadas');

(async () => {
  const apply = process.argv.includes('--apply');
  await mongoose.connect(process.env.MONGODB_URI || process.env.MONGO_URI);
  const docs = await FichaEfectivo.find({ $or: [{ 'deposito.total': null }, { 'deposito.total': { $exists: false } }] })
    .select('folio sucursal estado totales.totalEntregar detalle').lean();
  let n = 0;
  for (const d of docs) {
    const dep = ventasDeposito(d.detalle, d.totales?.totalEntregar);
    console.log(`${String(d.folio).padStart(5, '0')} ${d.sucursal} ${d.estado} total=${d.totales?.totalEntregar} ventas=${dep.ventas.length} suma=${dep.total} cuadra=${dep.cuadra}`);
    if (apply) { await FichaEfectivo.updateOne({ _id: d._id }, { $set: { deposito: dep } }); n++; }
  }
  console.log(apply ? `Actualizadas: ${n}` : `Dry-run: ${docs.length} fichas por llenar (usa --apply)`);
  await mongoose.disconnect();
})().catch(err => { console.error(err); process.exit(1); });
