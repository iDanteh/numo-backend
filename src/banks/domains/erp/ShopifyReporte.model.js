'use strict';
const mongoose = require('mongoose');

// ShopifyReporte — design.md "Shopify Payments payout reconciliation": clon liviano de
// NetpayReporte.model.js (Approach 3), un documento por `Payout ID` con `items[]`
// embebidos. A diferencia de Netpay (matching 1-a-N, bucket por marca/cobertura parcial),
// acá el matching es SIEMPRE 1:1 contra UN BankMovement — por eso el enum de estatus es más
// simple (4 estados, sin pendiente_por_marca/resuelto_por_reporte) y motivoDiscrepancia no
// necesita folio_duplicado/cobertura_parcial/vinculo_huerfano.
const shopifyReporteSchema = new mongoose.Schema({
  // Natural key del payout (columna "Payout ID" del CSV) — único índice que bloquea cargar
  // el mismo payout dos veces (ver shopify-reporte.service.js#cargarReporte, PR2: misma
  // huella -> ya_cargado; huella distinta -> conflicto, nunca sobreescribe).
  payoutId: { type: String, required: true },
  payoutDate: { type: Date, required: true },

  // Monto real depositado por Shopify — round2 de la suma de `Net` de todas las filas del
  // payout (refunds netados, nunca excluidos). Fuente de verdad contra la que se buscan
  // candidatos BankMovement.
  montoNeto: { type: Number, required: true },
  montoBruto: { type: Number, default: null },
  feeTotal: { type: Number, default: null },
  // true si CUALQUIER item del payout tuvo su Fee estimado (columna en blanco) — ver
  // shopify-reporte-parser.service.js#_itemDesdeFila. El matching SIEMPRE usa `montoNeto`
  // (Net), nunca el fee, así que esta bandera es puramente informativa/de auditoría.
  tieneFeeEstimado: { type: Boolean, default: false },

  // sha256 canónico de items[] (shopify-reporte-parser.service.js#huella) — idempotencia:
  // mismo payoutId + misma huella -> ya_cargado; mismo payoutId + huella distinta ->
  // conflicto (PR2, nunca sobreescribe).
  huella: { type: String, required: true },
  moneda: { type: String, default: null },

  // Detalle completo parseado (no solo un agregado) — un elemento por fila del CSV que
  // pertenece a este Payout ID.
  items: [{
    transactionDate: { type: Date, default: null },
    type: { type: String, default: null },
    order: { type: String, default: null },
    cardBrand: { type: String, default: null },
    availableOn: { type: Date, default: null },
    amount: { type: Number, default: null },
    fee: { type: Number, default: null },
    feeEstimado: { type: Boolean, default: false },
    net: { type: Number, default: null },
    checkout: { type: String, default: null },
    paymentMethod: { type: String, default: null },
    currency: { type: String, default: null },
  }],

  // design.md "Model": enum de 4 estados (más simple que NetpayReporte — acá nunca hay
  // pendiente_por_marca ni resuelto_por_reporte, el matching es siempre 1:1 directo).
  estatus: {
    type: String,
    enum: ['confirmado_automatico', 'discrepancia', 'resuelto_manual', 'rechazado'],
    default: 'discrepancia',
    required: true,
  },
  motivoDiscrepancia: {
    type: String,
    enum: ['sin_candidato', 'multiples_candidatos', 'monto_no_positivo', 'revertido'],
    default: null,
  },

  // Trazabilidad de confirmación automática (solo si estatus:'confirmado_automatico') —
  // mismo patrón que NetpayReporte.model.js#movementIdConfirmado/confirmadoPor/En.
  movementIdConfirmado: { type: mongoose.Schema.Types.ObjectId, ref: 'BankMovement', default: null },
  confirmadoPor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  confirmadoEn: { type: Date, default: null },

  // Trazabilidad de resolución manual (solo si estatus:'resuelto_manual') — justificación
  // obligatoria (spec.md "Manual Resolution Requires Justification").
  resueltoManualPor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  resueltoManualEn: { type: Date, default: null },
  justificacion: { type: String, default: null },

  // Trazabilidad de rechazo (solo si estatus:'rechazado') — `motivo` obligatorio a nivel
  // service (PR2), igual que NetpayReporte.model.js#descartadoMotivo.
  descartadoPor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  descartadoEn: { type: Date, default: null },
  descartadoMotivo: { type: String, default: null },

  // Marcado por el unlink hook `SHOPIFYRPT-` (shopify-reporte-revert.service.js, PR2) — el
  // payout vuelve a discrepancia y NUNCA se re-resuelve automáticamente (spec.md "Revert
  // Returns to Discrepancia"). Mismo patrón que NetpayReporte.model.js#revertido.
  revertido: {
    type: {
      en: { type: Date, default: null },
      movementIds: { type: [mongoose.Schema.Types.ObjectId], ref: 'BankMovement', default: [] },
    },
    default: null,
  },

  // Soft-delete (mismo patrón que NetpayReporte.model.js#eliminado) — oculta el payout de
  // listados/cierres sin tocar su estatus/links; nunca revierte un match ya resuelto.
  eliminado: { type: Boolean, default: false },
  eliminadoPor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  eliminadoEn: { type: Date, default: null },
  eliminadoMotivo: { type: String, default: null },

  cargadoPor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  cargadoEn: { type: Date, default: null },
  nombreArchivoOriginal: { type: String, default: null },
}, { timestamps: true, collection: 'shopify_reportes' });

// Bloquea cargar el mismo payout (mismo payoutId) dos veces a nivel de datos —
// shopify-reporte.service.js (PR2) igual re-valida antes de escribir, para devolver un
// estatusCarga legible ('ya_cargado'/'conflicto') en vez del error crudo de Mongo.
shopifyReporteSchema.index({ payoutId: 1 }, { unique: true });

// Navegación desde el modal ERP de Bancos (mismo criterio que
// NetpayReporte.model.js#movementIdConfirmado): no único, varios payouts sin vincular
// comparten movementIdConfirmado:null.
shopifyReporteSchema.index({ movementIdConfirmado: 1 });

// Listado/filtro por fecha de depósito (mismo criterio que NetpayReporte.model.js#fechaMovimiento).
shopifyReporteSchema.index({ payoutDate: -1 });

module.exports = mongoose.model('ShopifyReporte', shopifyReporteSchema);
