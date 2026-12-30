'use strict';

const mongoose = require('mongoose');

/**
 * SystemMonitorProcessState.model.js — UN solo documento (_id fijo 'estado') que
 * guarda la razón del ÚLTIMO shutdown ordenado del proceso (SIGTERM/SIGINT de un
 * despliegue, o uncaughtException de un crash real que alcanzó a loguearse). Se
 * escribe en app.js#shutdown() justo antes de salir, y se lee al arrancar para
 * diagnosticar "despliegue" vs. "crash_detectado" vs. "caída silenciosa" (ver
 * construirDiagnosticoReinicio() en system-monitor.service.js).
 *
 * Sin TTL a propósito: a diferencia de SystemMonitorSnapshot/SystemMonitorErrorLog
 * (historial que debe expirar), este documento debe SOBREVIVIR el reinicio que
 * motivó escribirlo — es lo único persistido que lo hace.
 */
const systemMonitorProcessStateSchema = new mongoose.Schema({
  _id: { type: String, default: 'estado' },
  ultimoShutdown: {
    ts:     { type: Date, required: true },
    razon:  { type: String, required: true }, // 'SIGTERM' | 'SIGINT' | 'uncaughtException'
  },
}, { versionKey: false });

module.exports = mongoose.model('SystemMonitorProcessState', systemMonitorProcessStateSchema);
