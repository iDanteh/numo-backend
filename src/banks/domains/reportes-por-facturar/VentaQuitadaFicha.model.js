'use strict';
const mongoose = require('mongoose');

/**
 * Venta QUITADA de una ficha de efectivo (2026-12-17, pedido del usuario: botón "Ventas" antes de
 * guardar e imprimir). Un renglón facturado que sumaba en la ficha se quita con un motivo ("por qué no
 * entra"): deja de sumar en la ficha de su día (ahí va como informativo) y queda PENDIENTE para la
 * sucursal; después se puede AGREGAR a la ficha que se esté haciendo (suma ahí, con el día en que se
 * cobró). Cancelar la ficha que la quitó la borra (si no se ha agregado); cancelar la que la agregó la
 * regresa a pendiente.
 */
const ventaQuitadaFichaSchema = new mongoose.Schema({
  rfc:           { type: String, required: true },
  centroCostoId: { type: Number, default: null },
  sucursal:      { type: String, default: null },
  // Renglón de la ficha del día del cobro (serie de la caja + día) y su concepto original.
  serie:         { type: String, required: true },
  dia:           { type: String, required: true },
  concepto:      { type: String, required: true },
  remision:      { type: String, default: null },
  factura:       { type: String, default: null },
  cobro:         { type: String, default: null },
  cliente:       { type: String, default: null },
  fecha:         { type: Date, default: null },
  // Día del cobro cuando no es el de la ficha: cobrado antes y facturado ese día (2026-12-28).
  cobradoEl:     { type: String, default: null },
  // Lo que sumaba (facturado = cobrado − BN).
  importe:       { type: Number, required: true },
  motivo:        { type: String, required: true },
  quitadaPor:    { id: String, nombre: String },
  quitadaEn:     { type: Date, default: Date.now },
  fichaQuitaId:    { type: mongoose.Schema.Types.ObjectId, default: null },
  fichaQuitaFolio: { type: Number, default: null },
  // 'liberada' (2026-12-17): fuera de plazo que quien desbloquea decidió NO agregar; se libera con una
  // autorización numerada (formato llenado) y ya no está pendiente ni bloquea.
  estado:        { type: String, enum: ['quitada', 'agregada', 'liberada'], default: 'quitada', index: true },
  agregadaDia:     { type: String, default: null },
  agregadaSerie:   { type: String, default: null },
  agregadaPor:     { id: String, nombre: String },
  agregadaEn:      { type: Date, default: null },
  // Por qué se agrega (obligatorio desde 2026-12-17, pedido del usuario).
  agregadaMotivo:  { type: String, default: null },
  fichaAgregaId:    { type: mongoose.Schema.Types.ObjectId, default: null },
  fichaAgregaFolio: { type: Number, default: null },
  // Fuera de plazo (2026-12-17, pedido del usuario): retirada que pasó el periodo de Alertas de efectivo
  // sin agregarse → la sucursal no puede generar fichas hasta que alguien con el permiso
  // reportes:fichas-efectivo:fuera-plazo la autorice con el motivo del vencimiento; autorizada, debe
  // agregarse a la siguiente ficha de la sucursal.
  bloqueoAvisadoEn:  { type: Date, default: null },
  fueraPlazo: {
    autorizadaPor: { id: String, nombre: String },
    autorizadaEn:  { type: Date, default: null },
    motivo:        { type: String, default: null },
  },
  // Autorización de liberación (2026-12-17, pedido del usuario): número + formato que llenó quien libera.
  liberacion: {
    numero:      { type: String, default: null, index: true },
    en:          { type: Date, default: null },
    por:         { id: String, nombre: String },
    destino:     { type: String, default: null },
    responsable: { type: String, default: null },
    referencia:  { type: String, default: null },
    explicacion: { type: String, default: null },
  },
  // Liberaciones revertidas (2026-12-18, pedido del usuario): al revertir, la venta vuelve a 'quitada' sin
  // autorizar (otra vez bloquea a su sucursal) y aquí queda el historial de la autorización anulada.
  liberacionesRevertidas: [{
    _id: false,
    numero: String, en: Date, por: { id: String, nombre: String }, destino: String, responsable: String,
    referencia: String, explicacion: String, motivoPlazo: String,
    revertidaEn: Date, revertidaPor: { id: String, nombre: String }, motivo: String,
  }],
}, { timestamps: true, collection: 'fichas_ventas_quitadas' });

// Un renglón solo se quita una vez.
ventaQuitadaFichaSchema.index({ rfc: 1, serie: 1, dia: 1, concepto: 1, remision: 1, cobro: 1 }, { unique: true });
ventaQuitadaFichaSchema.index({ rfc: 1, centroCostoId: 1, estado: 1 });

module.exports = mongoose.models.VentaQuitadaFicha || mongoose.model('VentaQuitadaFicha', ventaQuitadaFichaSchema);
