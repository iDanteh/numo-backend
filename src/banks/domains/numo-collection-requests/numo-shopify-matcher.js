'use strict';

// numo-shopify-matcher.js — solicitud-cobro-numo-shopify (PR1, Phase 2.1; extendido en una
// ronda posterior para fees POR forma de pago). Lógica PURA de matching: agrupar CxC por
// `pedidoShopify`, estimar el neto esperado, calcular tolerancia y ventana de búsqueda, y
// rankear candidatos ya traídos de BankMovement. Nunca toca Mongo ni Kore ni GlobalConfig —
// eso es responsabilidad de numo-collection-request.service.js (create/agregarCxcs),
// numo-shopify-config.js (lectura de config) y numoShopifyMatchCron.js (Phase 3).
//
// design.md "Fixed fee (risk 1)": mismo order Shopify = mismo fee fijo (salvo `msi`, que no
// tiene fee fijo — ver estimarNetoShopifyPorFormaPago). Agrupar por `pedidoShopify` (blanco =
// grupo propio de 1 CxC) ANTES de estimar el neto evita cobrar el fee fijo una vez por CxC
// cuando en realidad Shopify solo lo cobró una vez por order real — ver estimarMontoEsperado()
// vs. sumar netos individuales.
//
// Decisión de diseño (ronda "fee por forma de pago"): este archivo YA NO importa
// `estimarNetoShopify` de shopify-reporte-parser.service.js — un grep de todo src/ confirmó
// que nada importa esa función específicamente DESDE numo-shopify-matcher.js (este módulo
// nunca la re-exportaba), así que no hay ningún caller externo que dependiera de ese import.
// La función original en shopify-reporte-parser.service.js queda 100% intacta (la sigue
// usando el parser de ShopifyReporte/payout reconciliation, un feature distinto) — acá se
// reemplaza por estimarNetoShopifyPorFormaPago(), que usa las tarifas reales por forma de
// pago en vez del fee genérico estimado del CSV de payouts.

const FORMA_PAGO_DEFAULT = 'tarjeta_nacional';
const FORMAS_PAGO_CON_TARIFA_FIJA = ['tarjeta_nacional', 'tarjeta_internacional', 'amex', 'usdc', 'oxxo'];
const FORMA_PAGO_MSI = 'msi';

// Fix 1 (ronda de corrección post-4R, RISK-F01 CRITICAL): rango REAL de comisión msi
// confirmado contra el PDF de tarifas de Shopify Payments — 5.0% a 12.5%, AMBOS extremos
// válidos. Antes se validaba solo "0 < x < 1", lo que permitía declarar una comisión absurda
// (ej. 95%) que, combinado con que confirm() liquida contra montoEsperado sin comparar contra
// el % real cobrado, dejaba cerrar una CxC como pagada con un depósito muy por debajo del
// real. Exportadas para que el service las reuse sin duplicar el literal.
const MSI_PCT_MIN = 0.05;
const MSI_PCT_MAX = 0.125;

function _redondear2(n) {
  return Math.round((n + Number.EPSILON) * 100) / 100;
}

// _formaPagoEfectiva — una CxC sin formaPago capturada (creada antes de esta ronda de cambios)
// default a 'tarjeta_nacional' — mismo criterio que el fee fijo hardcodeado que este dominio
// ya usaba antes de que existiera el concepto de forma de pago, para no romper solicitudes
// viejas.
function _formaPagoEfectiva(cxc) {
  return cxc?.formaPago || FORMA_PAGO_DEFAULT;
}

// agruparPorPedidoShopify — agrupa cxcs[] por `pedidoShopify` (trim). Un `pedidoShopify`
// vacío/null NUNCA se agrupa con otro vacío — cada CxC sin pedido declarado es su PROPIO
// grupo de 1 (design.md: "blank = own group"), a diferencia de un Map que colapsaría todas
// las claves '' en una sola entrada.
//
// Validación (ronda "fee por forma de pago"): un pedido Shopify real tiene UNA sola forma de
// pago — 2+ CxC que comparten el MISMO `pedidoShopify` con `formaPago` DISTINTA son un dato
// inconsistente (no se puede partir un pedido real entre 2 formas de pago), se rechaza con un
// Error plano ANTES de calcular nada — el caller (service) decide si lo envuelve como
// BadRequestError.
function agruparPorPedidoShopify(cxcs) {
  const porPedido = new Map();
  const grupos = [];

  for (const cxc of cxcs ?? []) {
    const pedido = (cxc.pedidoShopify ?? '').toString().trim();
    if (!pedido) {
      grupos.push({ pedidoShopify: null, cxcs: [cxc] });
      continue;
    }
    if (!porPedido.has(pedido)) {
      const grupo = { pedidoShopify: pedido, cxcs: [] };
      porPedido.set(pedido, grupo);
      grupos.push(grupo);
    }
    porPedido.get(pedido).cxcs.push(cxc);
  }

  for (const grupo of grupos) {
    if (grupo.cxcs.length < 2) continue;
    const formasPago = new Set(grupo.cxcs.map(_formaPagoEfectiva));
    if (formasPago.size > 1) {
      throw new Error(
        `Las CxC del pedido Shopify '${grupo.pedidoShopify}' tienen formas de pago distintas `
        + `(${[...formasPago].join(', ')}) — un mismo pedido Shopify solo puede tener una forma de pago`,
      );
    }

    // Fix 2 (ronda de corrección post-4R, RELIABILITY-001 CRITICAL): formaPago YA se valida
    // consistente arriba, pero feeManualPct (solo relevante para msi, sin tarifa de catálogo)
    // no tenía ninguna validación — 2+ CxC msi del MISMO pedidoShopify con feeManualPct
    // DISTINTO usaban en silencio el de la primera CxC del grupo (ver estimarMontoEsperado).
    // Irrelevante para cualquier otra formaPago, no se valida ahí.
    const [formaPago] = formasPago;
    if (formaPago === FORMA_PAGO_MSI) {
      const feeManualPcts = new Set(grupo.cxcs.map((c) => c.feeManualPct));
      if (feeManualPcts.size > 1) {
        throw new Error(
          `Las CxC del pedido Shopify '${grupo.pedidoShopify}' (forma de pago 'msi') tienen `
          + `feeManualPct distinto entre sí (${[...feeManualPcts].join(', ')}) — un mismo pedido `
          + 'Shopify debe tener una sola comisión manual',
        );
      }
    }
  }

  return grupos;
}

// estimarNetoShopifyPorFormaPago — fee real por forma de pago (confirmado contra el PDF de
// tarifas de Shopify Payments): catálogo fijo (%+$ fijo) para las 5 formas con tarifa
// publicada, o `feeManualPct` capturado a mano para `msi` (tasa variable 5%-12.5% SIN cargo
// fijo, el vendedor conoce la comisión real de esa venta puntual al momento de crear la
// solicitud — no existe una tasa de catálogo única para msi).
function estimarNetoShopifyPorFormaPago(amount, formaPago, tarifas, feeManualPct) {
  if (!(amount > 0)) return amount || 0;

  if (formaPago === FORMA_PAGO_MSI) {
    if (typeof feeManualPct !== 'number' || Number.isNaN(feeManualPct)) {
      throw new Error('feeManualPct es requerido para la forma de pago "msi" y debe ser un número');
    }
    // Fix 1 (RISK-F01): rango real 5%-12.5% (MSI_PCT_MIN/MSI_PCT_MAX), ambos extremos válidos.
    if (feeManualPct < MSI_PCT_MIN || feeManualPct > MSI_PCT_MAX) {
      throw new Error(
        "El % de comisión para 'Meses sin intereses' debe estar entre 5% y 12.5% "
        + `(recibido: ${_redondear2(feeManualPct * 100)}%)`,
      );
    }
    return _redondear2(amount - _redondear2(amount * feeManualPct));
  }

  const tarifa = (tarifas && tarifas[formaPago]) ? tarifas[formaPago] : tarifas?.[FORMA_PAGO_DEFAULT];
  return _redondear2(amount - _redondear2(tarifa.fijo + tarifa.pct * amount));
}

// estimarMontoEsperado — spec.md "Multi-CxC sum": suma, POR GRUPO (pedidoShopify), el neto
// estimado del total del grupo — no neto(individual) por cada CxC por separado, salvo que
// cada una esté en su propio grupo (pedidoShopify vacío, el caso común). `formaPago`/
// `feeManualPct` del grupo salen de su primera CxC (agruparPorPedidoShopify ya validó que
// `formaPago` es consistente dentro del grupo). `tarifas` llega YA resuelto por el caller
// (numo-shopify-config.js#tarifasConfig(), vía el service o el cron) — este módulo se
// mantiene puro, sin tocar GlobalConfig.
function estimarMontoEsperado(cxcs, tarifas) {
  const grupos = agruparPorPedidoShopify(cxcs);
  const total = grupos.reduce((acc, grupo) => {
    const sumaGrupo = grupo.cxcs.reduce((s, c) => s + (c.montoVenta ?? 0), 0);
    const formaPago = _formaPagoEfectiva(grupo.cxcs[0]);
    const feeManualPct = grupo.cxcs[0].feeManualPct;
    return acc + estimarNetoShopifyPorFormaPago(sumaGrupo, formaPago, tarifas, feeManualPct);
  }, 0);
  return _redondear2(total);
}

// design.md "Tolerance": max(2% del esperado, $5 MXN) — piso fijo para montos esperados
// pequeños, donde el 2% sería irrisorio frente a redondeos/centavos reales de Shopify.
const TOLERANCIA_PCT = 0.02;
const TOLERANCIA_MINIMA = 5;

function calcularTolerancia(montoEsperado) {
  return _redondear2(Math.max(TOLERANCIA_PCT * (montoEsperado ?? 0), TOLERANCIA_MINIMA));
}

const MS_POR_DIA = 24 * 60 * 60 * 1000;

// _medianocheMX — instante UTC de la medianoche de `fecha` en America/Mexico_City. México
// fijó su huso en UTC-6 todo el año desde la reforma de 2022 (sin horario de verano) — mismo
// supuesto "UTC-6 fijo" que ya usan otros módulos de este repo (ver
// bank.service.exportMovements.test.js) — por eso medianoche MX = 06:00 UTC, sin depender de
// Intl/timeZone en runtime para el cálculo en sí (solo para leer el día calendario real).
function _medianocheMX(fecha) {
  const ymd = new Date(fecha).toLocaleDateString('en-CA', { timeZone: 'America/Mexico_City' });
  const [anio, mes, dia] = ymd.split('-').map(Number);
  return new Date(Date.UTC(anio, mes - 1, dia, 6, 0, 0, 0));
}

// calcularVentana — design.md "Window": calendario [fechaVenta-1d, fechaVenta+VENTANA_DIAS],
// anclada a medianoche MX (no a la hora exacta de la venta) para que la ventana cubra el día
// calendario completo de la venta y del límite superior, sin importar a qué hora del día se
// vendió. `ventanaDias` llega YA resuelto (GlobalConfig `bancos.NUMO_SHOPIFY_VENTANA_DIAS` —
// lectura real es responsabilidad del caller/cron, Phase 3, fuera de alcance de este PR; acá
// se mantiene puro).
function calcularVentana(fechaVenta, ventanaDias) {
  const medianoche = _medianocheMX(fechaVenta);
  return {
    desde: new Date(medianoche.getTime() - MS_POR_DIA),
    hasta: new Date(medianoche.getTime() + (ventanaDias ?? 0) * MS_POR_DIA),
  };
}

// _esConceptoShopify — design.md "Query cost": "/shopify/i es solo una clave de ranking", no
// un filtro — un movimiento sin esa palabra en el concepto igual puede ser el depósito real.
function _esConceptoShopify(concepto) {
  return /shopify/i.test(concepto ?? '');
}

// rankearCandidatos — ordena movimientos YA filtrados (ventana/tolerancia resueltas por el
// caller — ver design.md "Query cost": una sola query batched por cron, Phase 3) por: 1)
// concepto que menciona "shopify" primero, 2) menor |diferencia| absoluta. `diferencia` =
// deposito - montoEsperado (signo: positivo = el banco pagó MÁS de lo esperado), mismo
// criterio de signo que erpDiferencia() en erp-cuadre.util.js (bankAmount - referencia).
function rankearCandidatos(movimientos, montoEsperado) {
  return (movimientos ?? [])
    .map((m) => ({ ...m, diferencia: _redondear2((m.deposito ?? 0) - (montoEsperado ?? 0)) }))
    .sort((a, b) => {
      const prioridadA = _esConceptoShopify(a.concepto) ? 0 : 1;
      const prioridadB = _esConceptoShopify(b.concepto) ? 0 : 1;
      if (prioridadA !== prioridadB) return prioridadA - prioridadB;
      return Math.abs(a.diferencia) - Math.abs(b.diferencia);
    });
}

// recalcularEstimacion — RETROACTIVO (ver numo-collection-request.service.js y
// numoShopifyMatchCron.js): envuelve estimarMontoEsperado/calcularTolerancia/calcularVentana
// en un solo punto, para que el service (create/agregarCxcs) Y el cron (cada corrida, no solo
// al crear) recalculen SIEMPRE contra la config/tarifas VIGENTES — nunca contra un snapshot
// congelado — sin duplicar estas 3 líneas en 2 archivos distintos.
function recalcularEstimacion(cxcs, fechaVenta, ventanaDias, tarifas) {
  const montoEsperado = estimarMontoEsperado(cxcs, tarifas);
  const tolerancia = calcularTolerancia(montoEsperado);
  const ventana = calcularVentana(fechaVenta, ventanaDias);
  return { montoEsperado, tolerancia, ventana };
}

module.exports = {
  agruparPorPedidoShopify,
  estimarMontoEsperado,
  estimarNetoShopifyPorFormaPago,
  recalcularEstimacion,
  calcularTolerancia,
  calcularVentana,
  rankearCandidatos,
  TOLERANCIA_PCT,
  TOLERANCIA_MINIMA,
  FORMAS_PAGO_CON_TARIFA_FIJA,
  FORMA_PAGO_MSI,
  MSI_PCT_MIN,
  MSI_PCT_MAX,
};
