'use strict';

// shopify-reporte-revert.service.js — design.md "Revert": reversión de un ShopifyReporte
// cuando el usuario desvincula el erpId sintético SHOPIFYRPT-<payoutId>[-MANUAL] desde "IDs
// ERP" (Bancos). Mismo mecanismo de hook que netpay-reporte-revert.service.js (registrado en
// bank.service.js#registerErpUnlinkHook).
//
// DEVIATION de diseño respecto a Netpay (design.md "Architecture Decisions", "Revert"): acá
// se revierten AMBOS estados (`confirmado_automatico` Y `resuelto_manual`) — un payout
// resuelto a mano también escribió el prefijo SHOPIFYRPT- (sufijo -MANUAL), así que también
// debe poder revertirse. netpay-reporte-revert.service.js solo revierte el estado automático
// porque su resolución manual vive en otro documento (NetpayMatch/bucket), no en el mismo
// NetpayReporte.
//
// El payout vuelve a discrepancia/revertido y NUNCA se re-auto-resuelve (evaluarReporte lo
// salta a propósito por motivoDiscrepancia==='revertido', ver shopify-reporte.service.js).
// Sin buckets que cerrar/reabrir — el matching de Shopify es siempre 1:1, no hay nada
// equivalente a NetpayMatch que revertir en cascada.

const ShopifyReporte = require('./ShopifyReporte.model');
const { registerErpUnlinkHook } = require('../banks/bank.service');
const { emitToAll } = require('../../shared/socket');

const PREFIJO_ERP_ID_REPORTE = 'SHOPIFYRPT-';

async function _revertirPorDesvinculacion({ erpId, movementId, session }) {
  if (!erpId || !erpId.startsWith(PREFIJO_ERP_ID_REPORTE)) return;

  const query = ShopifyReporte.findOne({
    movementIdConfirmado: movementId, estatus: { $in: ['confirmado_automatico', 'resuelto_manual'] },
  });
  const reporte = await (session ? query.session(session) : query);
  // No existe (ej. ya se había revertido antes, o es un erpId huérfano) — no hay nada que
  // revertir.
  if (!reporte) return;

  reporte.estatus = 'discrepancia';
  reporte.motivoDiscrepancia = 'revertido';
  reporte.revertido = { en: new Date(), movementIds: [movementId] };
  await reporte.save(session ? { session } : undefined);

  // Señal cross-banco (mismo criterio que netpay-reporte-revert.service.js): al revertir, el
  // movimiento deja de calificar para "pendientes de ficha" — refrescar la bandeja igual que
  // al confirmar.
  emitToAll('bank:ficha-pendiente:changed', { movementId });
}

function init() {
  registerErpUnlinkHook(_revertirPorDesvinculacion);
}

module.exports = { init, _revertirPorDesvinculacion };
