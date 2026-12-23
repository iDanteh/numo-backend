'use strict';
const mongoose = require('mongoose');

/**
 * Historial de las ventas retiradas de fichas (2026-12-23, pedido del usuario: botón "Historial"). Un
 * documento por movimiento; solo se agregan, nunca se cambian ni se borran. Va aparte de
 * fichas_ventas_quitadas porque cancelar la ficha que retiró la venta borra aquel registro (la venta
 * vuelve a sumar en su día) y con él se perdía el rastro.
 */
const schema = new mongoose.Schema({
  // Identifica el movimiento: registrarlo dos veces no lo duplica.
  huella:        { type: String, required: true, unique: true },
  // La venta: rfc|serie|dia|concepto|remision|cobro (igual que el índice único de la retirada).
  clave:         { type: String, required: true },
  rfc:           { type: String, required: true },
  centroCostoId: { type: Number, default: null },
  sucursal:      { type: String, default: null },
  serie: String, dia: String, concepto: String,
  remision:      { type: String, default: null },
  factura:       { type: String, default: null },
  cobro:         { type: String, default: null },
  cliente:       { type: String, default: null },
  importe:       { type: Number, default: 0 },
  tipo:          { type: String, required: true },
  en:            { type: Date, required: true },
  por:           { type: String, default: null },
  motivo:        { type: String, default: null },
  fichaFolio:    { type: Number, default: null },
  // Autorización AUT (liberada / revertida): número y formato.
  autorizacion:  { type: Object, default: null },
}, { timestamps: { createdAt: true, updatedAt: false }, collection: 'fichas_ventas_historial' });

schema.index({ rfc: 1, clave: 1, en: 1 });

module.exports = mongoose.models.VentaQuitadaHistorial || mongoose.model('VentaQuitadaHistorial', schema);
