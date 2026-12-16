'use strict';

// poliza-busqueda-por-cxc.pure.js — cruce simplificado (2026-12-16, a pedido
// explícito del usuario, reemplaza el enfoque por cfdi_uuid/factura_uuid que
// resultó demasiado ambiguo de resolver): dado el Serie-Folio de una CxC,
// arma la clave que debe calzar contra `poliza_movimientos.serie_venta_ticket`
// + '-' + `.folio_venta_ticket` (NO contra `.serie`, ver
// poliza-busqueda-por-cxc.repository.js) -- misma convención ya usada en
// cfdi-poliza-generator.service.js (serieFolioVenta =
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
 * Elige el folio de CONTPAQ a mostrar: contado si existe, si no crédito. Devuelve
 * también el tipo elegido -- un folio pelado es ambiguo para quien lo lee, ya que
 * CONTPAQ lleva folio de contado y de crédito en columnas separadas (pedido
 * explícito del usuario, 2026-12-16).
 * @param {{contpaqFolioContado?: number|null, contpaqFolioCredito?: number|null}} poliza
 * @returns {{folio: number, tipo: 'contado'|'credito'}|null}
 */
function elegirFolioContpaq({ contpaqFolioContado, contpaqFolioCredito }) {
  if (contpaqFolioContado != null) return { folio: contpaqFolioContado, tipo: 'contado' };
  if (contpaqFolioCredito != null) return { folio: contpaqFolioCredito, tipo: 'credito' };
  return null;
}

module.exports = { construirSerieFolio, elegirFolioContpaq };
