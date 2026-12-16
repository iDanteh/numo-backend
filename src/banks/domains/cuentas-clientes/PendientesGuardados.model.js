'use strict';

const mongoose = require('mongoose');

/**
 * Última consulta a Kore de las cuentas con saldo de un cliente (Reportes › Cuentas y
 * clientes, 2026-12-11). Se guarda cada vez que se consulta completa (de noche, cada
 * 2 h y al abrir un depósito) para mostrarla al instante mientras se actualiza en vivo.
 */
const schema = new mongoose.Schema({
  clave:   { type: String, required: true, unique: true }, // NOMBRE|meses
  r:       { type: mongoose.Schema.Types.Mixed, required: true },
  en:      { type: Date, required: true },
}, { collection: 'cuentas_clientes_pendientes', minimize: false });

module.exports = mongoose.model('CuentasClientesPendientes', schema);
