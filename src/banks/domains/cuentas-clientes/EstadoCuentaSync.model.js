'use strict';

const mongoose = require('mongoose');

/**
 * Qué corridas de Bancos › Conciliación real (conciliacion_real_runs) ya se copiaron a Cuentas y
 * clientes (2026-12-18, ver estado-cuenta-real.sync.js). Una por corrida 'aplicada'; si la corrida se
 * actualiza después (updatedAt) se vuelve a copiar.
 */
const estadoCuentaSyncSchema = new mongoose.Schema({
  runId:                { type: String, required: true, unique: true },
  banco:                { type: String, default: null },
  year:                 { type: Number, default: null },
  month:                { type: Number, default: null },
  corridaActualizadaEn: { type: Date, default: null },
  sincronizadoEn:       { type: Date, default: null },
  ordenantes:           { type: Number, default: 0 },  // depósitos de Bancos con quién pagó copiado
  faltantes:            { type: Number, default: 0 },  // depósitos del estado de cuenta que no están en Bancos
}, { timestamps: true, collection: 'estado_cuenta_sync' });

module.exports = mongoose.model('EstadoCuentaSync', estadoCuentaSyncSchema);
