'use strict';

// numo-shopify-matcher.js — solicitud-cobro-numo-shopify (PR1, Phase 2.1). Lógica PURA de
// matching: agrupar CxC por `pedidoShopify`, estimar el neto esperado, calcular tolerancia
// y ventana de búsqueda, y rankear candidatos ya traídos de BankMovement. Nunca toca Mongo
// ni Kore — eso es responsabilidad de numo-collection-request.service.js (create/confirm) y
// del cron (Phase 3, fuera de alcance de este PR).
//
// design.md "Fixed fee $3.02 (risk 1)": mismo order Shopify = mismo fee fijo. Agrupar por
// `pedidoShopify` (blanco = grupo propio de 1 CxC) ANTES de estimar el neto evita cobrar el
// fee fijo ($3.02) una vez por CxC cuando en realidad Shopify solo lo cobró una vez por
// order real — ver estimarMontoEsperado() vs. sumar netos individuales.

const { estimarNetoShopify } = require('../erp/shopify-reporte-parser.service');

function _redondear2(n) {
  return Math.round((n + Number.EPSILON) * 100) / 100;
}

// agruparPorPedidoShopify — agrupa cxcs[] por `pedidoShopify` (trim). Un `pedidoShopify`
// vacío/null NUNCA se agrupa con otro vacío — cada CxC sin pedido declarado es su PROPIO
// grupo de 1 (design.md: "blank = own group"), a diferencia de un Map que colapsaría todas
// las claves '' en una sola entrada.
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

  return grupos;
}

// estimarMontoEsperado — spec.md "Multi-CxC sum": suma, POR GRUPO (pedidoShopify), el neto
// estimado del total del grupo — no neto(individual) por cada CxC por separado, salvo que
// cada una esté en su propio grupo (pedidoShopify vacío, el caso común).
function estimarMontoEsperado(cxcs) {
  const grupos = agruparPorPedidoShopify(cxcs);
  const total = grupos.reduce((acc, grupo) => {
    const sumaGrupo = grupo.cxcs.reduce((s, c) => s + (c.montoVenta ?? 0), 0);
    return acc + estimarNetoShopify(sumaGrupo);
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

module.exports = {
  agruparPorPedidoShopify,
  estimarMontoEsperado,
  calcularTolerancia,
  calcularVentana,
  rankearCandidatos,
  TOLERANCIA_PCT,
  TOLERANCIA_MINIMA,
};
