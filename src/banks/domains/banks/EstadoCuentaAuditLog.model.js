'use strict';
const mongoose = require('mongoose');

// EstadoCuentaAuditLog — registro de auditoría de "qué venía exactamente en el
// archivo" subido a conciliacion-real.service.js#correrConciliacion, DESACOPLADO
// de ConciliacionRealRun a propósito: ConciliacionRealRun es la corrida de
// negocio (mutex por banco+mes, 'reemplazada'/'revertida', etc. — ver ese
// modelo); una falla, un conflicto (409 por carrera) o un rechazo de
// correrConciliacion ahí NUNCA deja rastro de qué había en el archivo. Este
// log se escribe ANTES de invocar correrConciliacion (ver bank.routes.js),
// best-effort (nunca bloquea ni revierte la conciliación si la escritura
// falla), así que sobrevive incluso cuando la corrida de negocio no se llega
// a crear. Append-only: nunca se actualiza ni se borra un documento existente.
const estadoCuentaAuditLogSchema = new mongoose.Schema({
  banco: { type: String, required: true, index: true },
  year:  { type: Number, required: true },
  month: { type: Number, required: true },

  archivo: {
    nombre: { type: String, default: null },
    sha256: { type: String, default: null, index: true },
  },

  usuario: {
    userId: { type: String, default: null },
    nombre: { type: String, default: null },
  },

  totalLineas: { type: Number, required: true },

  // Snapshot crudo tal como el parser lo leyó — sin resultado/movementIds/capa
  // (esos no existen todavía en este punto del flujo, el matching corre después
  // en correrConciliacion). Mismos campos base que ConciliacionRealRun.lineas[].
  lineas: {
    type: [{
      idx:                { type: Number, required: true },
      fecha:               { type: Date,   default: null },
      concepto:            { type: String, default: null },
      deposito:            { type: Number, default: null },
      retiro:              { type: Number, default: null },
      saldo:               { type: Number, default: null },
      numeroAutorizacion:  { type: String, default: null },
      referenciaNumerica:  { type: String, default: null },
    }],
    default: [],
  },
}, {
  timestamps: true,
  collection: 'estado_cuenta_audit_logs',
});

module.exports = mongoose.model('EstadoCuentaAuditLog', estadoCuentaAuditLogSchema);
