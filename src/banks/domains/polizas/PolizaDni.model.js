'use strict';

// Pólizas DNI — Depósitos No Identificados (2026-12-21, pedido del usuario). Una corrida por
// periodo: una póliza por banco (una pestaña del Excel por banco), cada depósito con su cargo a
// la cuenta del banco y su abono a 2103030001 "Depositos No Identificados". Solo REGISTRA qué
// depósitos entraron (no cambia nada en Bancos): sirve para no volver a meterlos en otra póliza
// y para avisar cuáles se identificaron después.

const mongoose = require('mongoose');

const movimientoSchema = new mongoose.Schema({
  movimientoId: { type: String, required: true },
  fecha:        Date,
  folio:        String,   // folio NUMO del movimiento de Bancos
  referencia:   String,   // referencia numérica / autorización del banco
  concepto:     String,
  deposito:     Number,
  monto:        Number,   // lo no identificado (depósito menos lo ya cubierto por CxC)
  // Solo en reversiones: de qué póliza DNI sale y cuándo / cómo se identificó.
  polizaDniId:     String,
  folioPolizaDni:  Number,
  identificadoEn:  Date,
  estadoAlRevertir: String,
}, { _id: false });

const bancoSchema = new mongoose.Schema({
  banco:        { type: String, required: true },
  cuenta:       { type: String, required: true },
  folio:        { type: Number, required: true },
  total:        Number,
  movimientos:  [movimientoSchema],
}, { _id: false });

const polizaDniSchema = new mongoose.Schema({
  // 'dni' = cargo banco / abono 2103030001; 'reversion' (2026-12-21) = cargo 2103030001 / abono
  // banco de los depósitos de pólizas DNI que se identificaron dentro del periodo.
  tipo:         { type: String, enum: ['dni', 'reversion'], default: 'dni', index: true },
  fechaInicio:  { type: String, required: true },   // YYYY-MM-DD
  fechaFin:     { type: String, required: true },
  fecha:        { type: String, required: true },   // fecha de la póliza (fin del periodo)
  estado:       { type: String, enum: ['vigente', 'cancelada'], default: 'vigente', index: true },
  bancos:       [bancoSchema],
  total:        Number,
  movimientos:  Number,
  generadoPor:  { userId: String, nombre: String },
  canceladaPor: { userId: String, nombre: String },
  canceladaEn:  Date,
  actualizadaPor: { userId: String, nombre: String },
  actualizadaEn:  Date,
  motivoCancelacion: String,
}, { timestamps: true, collection: 'polizas_dni' });

polizaDniSchema.index({ estado: 1, 'bancos.movimientos.movimientoId': 1 });
polizaDniSchema.index({ createdAt: -1 });

module.exports = mongoose.models.PolizaDni || mongoose.model('PolizaDni', polizaDniSchema);
