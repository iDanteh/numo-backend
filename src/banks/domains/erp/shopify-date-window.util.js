'use strict';

// shopify-date-window.util.js — design.md "Window": "+/-3 business days (Mon-Fri, UTC days,
// no holidays)" alrededor de `Payout Date`, GlobalConfig sección `bancos`, clave
// `SHOPIFY_DATE_WINDOW_BUSINESS_DAYS` (fallback 3 cuando no está sembrada — mismo patrón
// EXACTO que `_ventanaDiasNetpay` en netpay-match.service.js, salvo que acá la unidad es
// días HÁBILES, no días de calendario).

const globalConfigService = require('../../../shared/services/global-config.service');

const VENTANA_DEFAULT_DIAS_HABILES = 3;

async function _diasHabilesVentanaShopify() {
  let valor;
  try {
    valor = await globalConfigService.getValue('bancos', 'SHOPIFY_DATE_WINDOW_BUSINESS_DAYS');
  } catch (err) {
    if (err.message?.includes('No existe la configuración')) return VENTANA_DEFAULT_DIAS_HABILES;
    throw err;
  }
  const dias = parseInt(valor, 10);
  return Number.isFinite(dias) && dias > 0 ? dias : VENTANA_DEFAULT_DIAS_HABILES;
}

// _sumarDiasHabiles — función pura: suma (o resta, si `n` es negativo) `n` días HÁBILES
// (lunes-viernes, UTC, sin feriados) a una fecha UTC-medianoche. Avanza/retrocede de a un día
// calendario por vez, saltando sábado/domingo, hasta acumular `|n|` días hábiles.
function _sumarDiasHabiles(fechaUTC, n) {
  let resultado = new Date(fechaUTC.getTime());
  const paso = n >= 0 ? 1 : -1;
  let restantes = Math.abs(n);

  while (restantes > 0) {
    resultado = new Date(resultado.getTime() + paso * 24 * 60 * 60 * 1000);
    const diaSemana = resultado.getUTCDay(); // 0=domingo, 6=sábado
    if (diaSemana !== 0 && diaSemana !== 6) restantes--;
  }

  return resultado;
}

// ventanaFechasShopify — ventana [desde, hasta] de días hábiles alrededor de `payoutDate`
// (shopify-reporte.service.js#_buscarCandidatosParaPayout / _buscarCandidatosEnVentana).
async function ventanaFechasShopify(payoutDate) {
  const diasHabiles = await _diasHabilesVentanaShopify();
  return {
    desde: _sumarDiasHabiles(payoutDate, -diasHabiles),
    hasta: _sumarDiasHabiles(payoutDate, diasHabiles),
  };
}

module.exports = {
  VENTANA_DEFAULT_DIAS_HABILES,
  _diasHabilesVentanaShopify,
  _sumarDiasHabiles,
  ventanaFechasShopify,
};
