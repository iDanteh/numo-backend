'use strict';

// poliza-busqueda-por-cxc.pure.js — cruce simplificado (2026-12-16, a pedido
// explícito del usuario, reemplaza el enfoque por cfdi_uuid/factura_uuid que
// resultó demasiado ambiguo de resolver): dado el Serie-Folio de una CxC,
// arma la clave que debe calzar contra `poliza_movimientos.serie` -- misma
// convención ya usada en cfdi-poliza-generator.service.js (serieFolioVenta =
// [serie, folio].filter(Boolean).join('-')).
//
// Sin taxonomía de ambiguo/contabilizado: se devuelve lo que haya. Si una
// misma Serie-Folio aparece en más de una póliza no cancelada, eso se reporta
// tal cual (lista con más de un elemento), no se intenta resolver acá.

/** @param {{serie?: string|null, folioExterno?: string|null}} cxc */
function construirSerieFolio({ serie, folioExterno }) {
  return [serie, folioExterno].filter(Boolean).join('-') || null;
}

/**
 * Elige el folio de CONTPAQ a mostrar: contado si existe, si no crédito.
 * @param {{contpaqFolioContado?: number|null, contpaqFolioCredito?: number|null}} poliza
 */
function elegirFolioContpaq({ contpaqFolioContado, contpaqFolioCredito }) {
  return contpaqFolioContado ?? contpaqFolioCredito ?? null;
}

module.exports = { construirSerieFolio, elegirFolioContpaq };
