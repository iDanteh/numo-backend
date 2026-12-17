'use strict';
const mongoose = require('mongoose');

// FichaEfectivoBancoMatch — reemplazo de CajaTransferencia (2026-12-17, roadmap avisado por
// el usuario: deprecar "Transferencias entre cajas" en favor de sugerencias basadas en
// Fichas de efectivo). Mismo propósito: persistencia local del estado de matching contra
// BankMovement, pero la "transferencia" acá es cada entrada de FichaEfectivo.bancos[] — una
// ficha guardada (reportes-por-facturar, feature de Daniel, NO se toca su modelo) puede
// traer 2+ bancos, cada uno con su propio importe a depositar, así que cada (fichaEfectivoId,
// bancoIndex) es su propia unidad de matching independiente, igual que antes era cada
// CajaTransferencia.koreId.
//
// A diferencia de CajaTransferencia, acá NO hace falta sync externo (Kore) — FichaEfectivo ya
// vive local en Mongo (se guarda al imprimir la ficha) — ver ficha-efectivo-transferencia-sync.service.js.
const fichaEfectivoBancoMatchSchema = new mongoose.Schema({
  // _id de FichaEfectivo como string (NO ref/populate — dominio separado del de Daniel,
  // mismo criterio que ficha-efectivo-candidatas.service.js: solo se lee, nunca se acopla).
  fichaEfectivoId: { type: String, required: true, index: true },
  // Índice dentro de FichaEfectivo.bancos[] al momento de sincronizar.
  bancoIndex:      { type: Number, required: true },

  // Snapshot denormalizado de la ficha y el banco (evita releer FichaEfectivo en cada
  // listado de la bandeja) — se graba una sola vez al sincronizar (ver $setOnInsert en el
  // servicio de sync), nunca se actualiza después.
  folio:         { type: Number, default: null },
  anio:          { type: Number, default: null },
  sucursal:      { type: String, default: null },
  centroCostoId: { type: Number, default: null },
  banco:         { type: String, default: null },
  numeroCuenta:  { type: String, default: null },
  importe:       { type: Number, required: true },
  fechaFin:      { type: String, default: null },

  // Estado interno del matching — nunca se toca desde el sync (ver $setOnInsert), solo se
  // setea al insertar, para que un re-sync no pise el resultado de un matching ya resuelto.
  // Mismos 4 valores que CajaTransferencia.estatusMatch, mismo significado.
  estatusMatch: {
    type:    String,
    enum:    ['pendiente', 'matcheada', 'descartada', 'descartada-manual'],
    default: 'pendiente',
    index:   true,
  },

  // Trazabilidad de la confirmación humana — mismo patrón que CajaTransferencia.
  confirmadoPor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  confirmadoEn: { type: Date, default: null },
  movementIdConfirmado: { type: mongoose.Schema.Types.ObjectId, ref: 'BankMovement', default: null },

  // Trazabilidad del descarte manual — mismo patrón que CajaTransferencia.
  descartadoManualmentePor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  descartadoManualmenteEn: { type: Date, default: null },
}, { timestamps: true, collection: 'ficha_efectivo_banco_matches' });

fichaEfectivoBancoMatchSchema.index({ fichaEfectivoId: 1, bancoIndex: 1 }, { unique: true });

module.exports = mongoose.model('FichaEfectivoBancoMatch', fichaEfectivoBancoMatchSchema);
