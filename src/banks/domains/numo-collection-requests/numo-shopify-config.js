'use strict';

// numo-shopify-config.js — solicitud-cobro-numo-shopify (ronda "fee por forma de pago" +
// recálculo retroactivo). Único lugar que lee GlobalConfig sección `bancos` para este dominio
// — tanto numo-collection-request.service.js (create/agregarCxcs) como
// numoShopifyMatchCron.js (cada corrida) importan ESTE módulo en vez de duplicar la lectura,
// para que el cron pueda recomputar sin tener que requerir el service completo (evita un
// ciclo service->cron o un import pesado solo para 2 funciones puras de config).

const globalConfigService = require('../../../shared/services/global-config.service');

// ── Ventana de búsqueda (movido TAL CUAL desde numo-collection-request.service.js#_ventanaDiasConfig,
// sin cambio de comportamiento — mismo nombre de clave/default/try-catch) ──────────────────

const VENTANA_DIAS_DEFAULT = 12;

// Misma forma EXACTA que shopify-date-window.util.js#_diasHabilesVentanaShopify, salvo que
// acá la unidad es días de CALENDARIO (design.md "Window"), no días hábiles — GlobalConfig
// sección `bancos`, clave `NUMO_SHOPIFY_VENTANA_DIAS` (Phase 4: seed manual, default 12 si
// no está sembrada).
async function ventanaDiasConfig() {
  let valor;
  try {
    valor = await globalConfigService.getValue('bancos', 'NUMO_SHOPIFY_VENTANA_DIAS');
  } catch (err) {
    if (err.message?.includes('No existe la configuración')) return VENTANA_DIAS_DEFAULT;
    throw err;
  }
  const dias = parseInt(valor, 10);
  return Number.isFinite(dias) && dias > 0 ? dias : VENTANA_DIAS_DEFAULT;
}

// ── Tarifas por forma de pago (fee real, confirmado contra el PDF de Shopify Payments) ─────
// Defaults = catálogo confirmado con el usuario — usados mientras la clave correspondiente no
// esté sembrada en Configuraciones Globales (Phase 4-style: seed manual, sin código).
const TARIFAS_DEFAULT = {
  tarjeta_nacional: { pct: 0.034, fijo: 3.00 },
  tarjeta_internacional: { pct: 0.039, fijo: 3.00 },
  amex: { pct: 0.039, fijo: 3.00 },
  usdc: { pct: 0.034, fijo: 3.00 },
  oxxo: { pct: 0.038, fijo: 4.00 },
};

// Clave base de GlobalConfig por forma de pago — se le concatena _PCT/_FIJO.
const CLAVE_BASE_POR_FORMA_PAGO = {
  tarjeta_nacional: 'NUMO_SHOPIFY_FEE_TARJETA_NACIONAL',
  tarjeta_internacional: 'NUMO_SHOPIFY_FEE_TARJETA_INTERNACIONAL',
  amex: 'NUMO_SHOPIFY_FEE_AMEX',
  usdc: 'NUMO_SHOPIFY_FEE_USDC',
  oxxo: 'NUMO_SHOPIFY_FEE_OXXO',
};

// _leerNumero — mismo patrón try/catch que ventanaDiasConfig(): "no existe la configuración"
// (clave sin sembrar todavía) usa el default sin tirar error; CUALQUIER otro error (Postgres
// caído, CONFIG_MASTER_KEY faltante, etc.) se relanza. Cada llamada es un try/catch
// INDEPENDIENTE — una clave sin sembrar nunca tumba la lectura de las otras 9 (requisito de la
// tarea: "cada una con su propio try/catch").
async function _leerNumero(clave, valorDefault) {
  let valor;
  try {
    valor = await globalConfigService.getValue('bancos', clave);
  } catch (err) {
    if (err.message?.includes('No existe la configuración')) return valorDefault;
    throw err;
  }
  // Guard explícito: Number('') y Number(null) dan 0 (finito), así que sin este chequeo
  // una clave sembrada vacía/solo-espacios/null caería silenciosamente a fee=0 en vez de al
  // default — hallazgo RES-001 (4R review, CRITICAL): un valor vacío en Configuraciones
  // Globales ponía montoEsperado = monto bruto, sin señal de error.
  if (valor === null || valor === undefined || (typeof valor === 'string' && valor.trim() === '')) {
    return valorDefault;
  }
  const numero = Number(valor);
  return Number.isFinite(numero) ? numero : valorDefault;
}

// Fix 3 (ronda de corrección post-4R, RISK-F02 WARNING): rango de sanidad sobre el valor YA
// leído de GlobalConfig — sin esto, una clave sembrada como "3.4" en vez de "0.034" pasaba sin
// aviso, multiplicando la comisión calculada x100 para TODO el libro de solicitudes abiertas de
// una sola vez. `_PCT` en (0, 0.15] (15% de techo, con margen sobre el 3.8%-3.9% real
// conocido); `_FIJO` en [0, 20] (pesos, con margen sobre el $3-$4 real conocido). Un valor fuera
// de rango NUNCA aborta tarifasConfig() completo — cae al default del catálogo para ESA clave
// puntual, logueando un console.error claro, igual que _leerNumero ya hace para "no numérico".
const RANGO_SANIDAD_PCT = { min: 0, max: 0.15 };
const RANGO_SANIDAD_FIJO = { min: 0, max: 20 };

function _dentroDeRangoSanidad(valor, { min, max }, incluirMin) {
  if (incluirMin ? valor < min : !(valor > min)) return false;
  return valor <= max;
}

function _sanitizarTarifaNumero(clave, valor, valorDefault, { tipo }) {
  const rango = tipo === 'PCT' ? RANGO_SANIDAD_PCT : RANGO_SANIDAD_FIJO;
  const incluirMin = tipo !== 'PCT'; // PCT: (0, max] exclusivo abajo; FIJO: [0, max] inclusivo.
  if (_dentroDeRangoSanidad(valor, rango, incluirMin)) return valor;

  const rangoTexto = incluirMin ? `[${rango.min}, ${rango.max}]` : `(${rango.min}, ${rango.max}]`;
  console.error(
    `[numo-shopify-config] Valor fuera de rango de sanidad para '${clave}': ${valor} `
    + `(esperado: ${rangoTexto}) — se usa el default del catálogo (${valorDefault}) para esta clave.`,
  );
  return valorDefault;
}

// tarifasConfig — resuelve las 10 claves (5 formas de pago x pct/fijo) en paralelo; cada una
// cae a su propio default si no está sembrada o si su valor sembrado es sospechoso (fuera del
// rango de sanidad), sin afectar a las demás.
async function tarifasConfig() {
  const formasPago = Object.keys(CLAVE_BASE_POR_FORMA_PAGO);
  const entradas = await Promise.all(formasPago.map(async (formaPago) => {
    const claveBase = CLAVE_BASE_POR_FORMA_PAGO[formaPago];
    const clavePct = `${claveBase}_PCT`;
    const claveFijo = `${claveBase}_FIJO`;
    const [pctLeido, fijoLeido] = await Promise.all([
      _leerNumero(clavePct, TARIFAS_DEFAULT[formaPago].pct),
      _leerNumero(claveFijo, TARIFAS_DEFAULT[formaPago].fijo),
    ]);
    const pct = _sanitizarTarifaNumero(clavePct, pctLeido, TARIFAS_DEFAULT[formaPago].pct, { tipo: 'PCT' });
    const fijo = _sanitizarTarifaNumero(claveFijo, fijoLeido, TARIFAS_DEFAULT[formaPago].fijo, { tipo: 'FIJO' });
    return [formaPago, { pct, fijo }];
  }));
  return Object.fromEntries(entradas);
}

module.exports = {
  ventanaDiasConfig,
  tarifasConfig,
  VENTANA_DIAS_DEFAULT,
  TARIFAS_DEFAULT,
};
