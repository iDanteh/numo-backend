'use strict';

const mongoose = require('mongoose');

/**
 * Depósito que está en un estado de cuenta subido a Bancos › Conciliación real pero que NO está en
 * Bancos (línea 'falta' de conciliacion_real_runs). Copia que arma estado-cuenta-real.sync.js para la
 * pestaña "Faltan en Bancos" de Reportes › Cuentas y clientes (2026-12-18). Se rehace con cada corrida
 * 'aplicada' y se borra si la corrida se reemplaza o se revierte.
 */
const estadoCuentaFaltanteSchema = new mongoose.Schema({
  runId:              { type: String, required: true, index: true },
  banco:              { type: String, required: true },
  year:               { type: Number, required: true },
  month:              { type: Number, required: true },
  idx:                { type: Number, required: true },  // renglón dentro del estado de cuenta
  fecha:              { type: Date, default: null },
  concepto:           { type: String, default: null },
  deposito:           { type: Number, required: true },
  numeroAutorizacion: { type: String, default: null },
  referenciaNumerica: { type: String, default: null },
  ordenante:          { type: { nombre: String, cuenta: String }, default: null },
  clave:              { type: String, default: null },   // CLABE:… (rastro cuenta → cliente)
}, { timestamps: true, collection: 'estado_cuenta_faltantes' });

estadoCuentaFaltanteSchema.index({ runId: 1, idx: 1 }, { unique: true });
estadoCuentaFaltanteSchema.index({ banco: 1, fecha: -1 });

module.exports = mongoose.model('EstadoCuentaFaltante', estadoCuentaFaltanteSchema);
