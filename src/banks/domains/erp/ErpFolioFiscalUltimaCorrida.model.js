'use strict';
const mongoose = require('mongoose');

/**
 * Resumen de la ÚLTIMA corrida de _recuperarFolioFiscalJob (erp.routes.js) — pedido
 * explícito del usuario (2026-12-07): NO quiere un historial que crezca, solo poder
 * consultar "cuándo corrió por última vez y qué pasó" sin depender de SYNC_JOBS (Map en
 * memoria con TTL de 2h — el cron corre a las 7am, para la tarde ya se perdió). Por eso
 * esta colección nunca tiene más de 1 documento: cada corrida (manual o automática) lo
 * pisa entero con upsert sin filtro — ver _guardarUltimaCorridaFolioFiscal() en
 * erp.routes.js, llamado desde el mismo lugar donde ya se hacía SYNC_JOBS.set(...).
 *
 * `detalles` guarda el mismo shape que ya arma _recuperarFolioFiscalJob para SYNC_JOBS
 * (un objeto por movimiento, con sus links) — se reutiliza tal cual para poder regenerar
 * el Excel de esa corrida en cualquier momento, no solo mientras el job siga vivo en
 * memoria.
 */
const erpFolioFiscalUltimaCorridaSchema = new mongoose.Schema({
  horaInicio:   { type: Date,   required: true },
  horaFin:      { type: Date,   default: null }, // null si la corrida quedó a medias (crash)
  status:       { type: String, enum: ['done', 'error', 'stopped'], required: true },
  error:        { type: String, default: null },
  total:        { type: Number, default: 0 },
  actualizados: { type: Number, default: 0 },
  pendientes:   { type: Number, default: 0 },
  errores:      { type: Number, default: 0 },
  detalles:     { type: [mongoose.Schema.Types.Mixed], default: [] },
}, { timestamps: true, collection: 'erp_folio_fiscal_ultima_corrida' });

module.exports = mongoose.model('ErpFolioFiscalUltimaCorrida', erpFolioFiscalUltimaCorridaSchema);
