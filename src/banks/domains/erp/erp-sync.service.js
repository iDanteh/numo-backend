'use strict';

const axios = require('axios');
const globalConfigService = require('../../../shared/services/global-config.service');

// Configuraciones Globales, sección `bancos` (runtime/DB, ver
// shared/services/global-config.service.js — reemplaza lo que antes eran
// ERP_CAJA_BASE_URL/ERP_CAJA_BASE_TEST_URL en el .env) — EXCLUSIVA de Bancos /
// Solicitudes de Cobro / Reversiones (decisión explícita del usuario 2026-08-25:
// una sección de Configuraciones Globales no debe mezclar uso con otros módulos).
// Consolidada 2026-08-25 en una sola sección `bancos` junto con kore-formaspago
// y erp-fact — antes eran 3 secciones separadas, ahora es una sola con más claves.
//   - CUENTAS_PENDIENTES_URL: base para /cuentas-pendientes (sincronizarCuentasPendientes,
//     usado por solicitudes de cobro/reversiones/bank-sync). Cada ambiente (staging/prod)
//     tiene su propia fila en su propia Postgres con el valor correcto — ya no hace falta
//     branching por DEPLOY_ENV en el código, cada Postgres ya sabe cuál le corresponde.
//   - TOKEN: token del ERP para autenticar sincronizarCuentasPendientes — reemplaza
//     process.env.ERP_TOKEN SOLO para esta función; visor/services/erp.service.js sigue
//     leyendo el .env directo (mismo valor físico, dos consumidores independientes
//     durante la migración gradual).
async function _cuentasPendientesUrl() {
  const valor = await globalConfigService.getValue('bancos', 'CUENTAS_PENDIENTES_URL');
  return valor.replace(/\/$/, '');
}

async function _token() {
  return globalConfigService.getValue('bancos', 'TOKEN');
}

// obtenerDesglosesCobroAlmacen/obtenerSaldosFavor/*PorCentro (más abajo) son EXCLUSIVAS
// de Pólizas (cobros-sucursal-puente.service.js / cfdi-poliza-generator.service.js,
// dominio cfdi-mapping/polizas). Migradas 2026-08-28 a Configuraciones Globales, sección
// propia `polizas` (antes leían ERP_CAJA_BASE_URL/ERP_TOKEN del .env directo por decisión
// explícita del usuario de dejarlas fuera — esa decisión ya no aplica: "no funciona nada
// si no está ahí"). Nunca comparten sección con `bancos` (esa es solo Bancos/Cobro/Reversiones).
async function _cajaBaseUrlPolizas() {
  const valor = await globalConfigService.getValue('polizas', 'CAJA_BASE_URL');
  return valor.replace(/\/$/, '');
}

async function _tokenPolizas() {
  return globalConfigService.getValue('polizas', 'TOKEN');
}

// BUG CORREGIDO 2026-09-04 (caso real HORIZONTE HOTELERO B0-260900010/anticipo
// B0-260900009): esta era la ÚNICA función de este archivo que llamaba al ERP
// sin el reintento con backoff que ya usan `obtenerDesglosesCobroAlmacen`/
// `obtenerSaldosFavor` (ver `_getConReintento` más abajo) — y con un timeout
// más corto (15s vs 30s). `/cuentas-pendientes` es además la consulta MÁS
// PESADA de todas (12,833 cuentas en una prueba real con solo ±5 días de
// rango) — bajo la carga real de una regeneración completa de póliza, un
// timeout aquí se traga en silencio y el caller termina usando datos menos
// confiables. No se reutiliza `_getConReintento` tal cual porque esa usa
// `ERP_TOKEN_POLIZAS` — este endpoint es de la sección `bancos` (`_token()`),
// su propio token/URL no se tocan, solo el reintento+timeout.
//
// Portado a `Lenin` 2026-09-15 desde `main` (donde ya estaba, confirmado que
// el contenedor de producción corre esta versión — ver
// project_sync_erp_kore_finalizado_manualmente_gap.md, el backfill de los 10
// movimientos mostraba el log "verificando completitud cruzada" que no
// existía en este archivo). Puramente un port de resiliencia contra Kore, sin
// cambiar el contrato de la función (sigue devolviendo `{ raw }`).
async function sincronizarCuentasPendientes(params = {}) {
  const cuentasPendientesUrl = await _cuentasPendientesUrl();

  const queryParams = {};
  if (params.fechaDesde)    queryParams.fechaDesde    = params.fechaDesde;
  if (params.fechaHasta)    queryParams.fechaHasta    = params.fechaHasta;
  if (params.estadoCobro)   queryParams.estadoCobro   = params.estadoCobro;
  if (params.serieExterna)  queryParams.serieExterna  = String(params.serieExterna).trim();
  if (params.folioExterno)  queryParams.folioExterno  = String(params.folioExterno).trim();
  if (params.nombrePersona) queryParams.nombrePersona = String(params.nombrePersona).trim();
  if (params.origen)        queryParams.origen        = String(params.origen).trim();

  const token = await _token();
  const MAX_INTENTOS = 3;
  // BUG CORREGIDO 2026-09-04 (caso real Reforma, JOSE IRAN SUAREZ LINARES):
  // el fix anterior (comparar Data.totalCount contra Data.cuentas.length de
  // UNA sola llamada) no basta — confirmado con datos reales que, bajo la
  // carga real de una regeneración completa, el ERP puede responder
  // `totalCount=214` (coincide exacto con las 214 cuentas que trae) cuando el
  // universo real es 11,640 — el conteo mismo viene degradado junto con la
  // lista, así que comparar la respuesta contra sí misma no detecta nada.
  // Se hacen SIEMPRE al menos `MIN_INTENTOS_CRUZADOS` llamadas independientes
  // (con backoff entre ellas) y se toma la que reporte el `totalCount` MÁS
  // ALTO — una respuesta degradada nunca reporta de más, solo de menos, así
  // que el máximo entre varias llamadas es siempre la mejor aproximación
  // disponible al universo real.
  const MIN_INTENTOS_CRUZADOS = 2;
  let mejorResponse = null;
  let mejorTotal = -1;
  for (let intento = 1; intento <= MAX_INTENTOS; intento++) {
    let response;
    const inicioCp = Date.now();
    try {
      response = await axios.get(`${cuentasPendientesUrl}/cuentas-pendientes`, {
        params:  queryParams,
        headers: { Authorization: `Bearer ${token}` },
        timeout: 30000,
      });
      _registrarLlamadaErp('/cuentas-pendientes', Date.now() - inicioCp);
    } catch (axErr) {
      _registrarLlamadaErp('/cuentas-pendientes (falló)', Date.now() - inicioCp);
      const status    = axErr.response?.status;
      const esTimeout = axErr.code === 'ECONNABORTED' || /timeout/i.test(axErr.message || '');
      const { logger } = require('../../../shared/utils/logger');
      if (status === 429 && intento < MAX_INTENTOS) {
        const dataMsg   = String(axErr.response?.data?.Data ?? '');
        const match     = /retry after:\s*([\d.]+)/i.exec(dataMsg);
        const esperaSeg = Math.min((match ? Number(match[1]) : 10) + 1, 60);
        logger.warn(`[ErpSync] 429 en /cuentas-pendientes, reintentando en ${esperaSeg.toFixed(1)}s (intento ${intento}/${MAX_INTENTOS})`);
        await new Promise(r => setTimeout(r, esperaSeg * 1000));
        continue;
      }
      if (esTimeout && intento < MAX_INTENTOS) {
        const esperaSeg = 3 * intento;
        logger.warn(`[ErpSync] timeout en /cuentas-pendientes, reintentando en ${esperaSeg}s (intento ${intento}/${MAX_INTENTOS})`);
        await new Promise(r => setTimeout(r, esperaSeg * 1000));
        continue;
      }
      if (mejorResponse) break; // ya hay al menos una respuesta buena, no tirar todo por un error tardío
      const body = JSON.stringify(axErr.response?.data ?? {});
      logger.error(`[ErpSync] ERP /cuentas-pendientes ${status}: ${body} | params=${JSON.stringify(queryParams)}`);
      throw axErr;
    }

    const totalCount = response.data?.Data?.totalCount;
    const cuentasLen = (response.data?.Data?.cuentas ?? []).length;
    const totalEfectivo = Number.isFinite(totalCount) ? totalCount : cuentasLen;

    // Señal de convergencia real: esta llamada coincide con la MEJOR que ya
    // teníamos (no solo "es consistente consigo misma", que un intento
    // degradado también puede parecer serlo — confirmado con datos reales:
    // 214/214 y 11,640/11,640 son AMBOS "consistentes consigo mismos", solo
    // uno es real). Dos intentos independientes de acuerdo en el mismo
    // número es la señal más fuerte disponible sin un oráculo externo.
    const coincideConMejorAnterior = totalEfectivo === mejorTotal;
    if (totalEfectivo > mejorTotal) { mejorTotal = totalEfectivo; mejorResponse = response; }

    if (intento >= MIN_INTENTOS_CRUZADOS && coincideConMejorAnterior && cuentasLen >= totalEfectivo) {
      break;
    }
    if (intento < MAX_INTENTOS) {
      const { logger } = require('../../../shared/utils/logger');
      const esperaSeg = 3 * intento;
      logger.warn(`[ErpSync] /cuentas-pendientes verificando completitud cruzada (intento ${intento}/${MAX_INTENTOS}, totalCount=${totalEfectivo}), reintentando en ${esperaSeg}s`);
      await new Promise(r => setTimeout(r, esperaSeg * 1000));
    }
  }

  const raw = mejorResponse?.data?.Data?.cuentas || [];
  return { raw };
}

// ── Reintento con backoff para 429 y timeouts ───────────────────────────────
// El ERP regresa "retry after: X segundos" en el cuerpo del 429 (campo Data).
// Antes un solo 429 tronaba toda la generación de la póliza — ahora se
// espera el tiempo indicado (+1s de margen, tope 60s) y se reintenta, hasta
// MAX_INTENTOS veces (confirmado con el usuario 2026-08-05, después de que
// generar las 11 sucursales de un mismo periodo saturó el ERP).
//
// Timeouts (2026-08-14, confirmado con el usuario): un timeout aislado de
// 15s en un endpoint "por centro" (consulta pesada, ej. un día completo de
// una sucursal grande) no debe hacer que el caller se rinda de inmediato y
// caiga al camino viejo/menos preciso — primero vale la pena reintentar,
// igual que ya se hace con 429, antes de darse por vencido. Backoff fijo (no
// hay "retry after" para un timeout) con un pequeño incremento por intento.
//
// 2026-08-24: 30s tampoco alcanzaba contra el ERP REAL de producción —
// medido con curl: /desgloses-cobro/saldos-favor (por centro) tardó 35.75s
// en responder (caso real Viguera/Hidalgo, ~24 días de rango). Con 30s, las
// 3 reintentos hacían timeout igual y el caller caía al camino "por
// serie/folio" (incompleto), dejando cobros reales sin encontrar y
// fragmentando la venta en líneas "Venta Sin Cobro" (caso real B0-260803791,
// $24,981.27 cobrados en Efectivo, solo $1,462.89 se reconciliaban).
//
// 2026-09-18: el hallazgo de arriba nunca se tradujo en cambiar el timeout
// real — seguía en 30000. Confirmado que sigue insuficiente para consultas
// "por centro" de un día completo en sucursales grandes (D0/Hidalgo,
// H0/Tehuantepec): 3 intentos de 30s agotados igual, generarYGuardar
// terminaba en 500. Subido a 45000 (un intento aislado SÍ respondió en ~47s
// totales incluyendo backoff, probado en vivo contra el ERP real ese mismo
// día) y luego a 60000 (confirmado con el usuario, mismo día, tras seguir
// viendo timeouts con 45000).
// Acumulado de llamadas reales al ERP (no cuenta aciertos de caché) por
// endpoint — solo para el log `[PolizaTiempos]` (2026-10-08): la póliza toma
// una foto antes y después y reporta la diferencia.
const _estadisticasErp = new Map(); // etiqueta → { n, ms }
function _registrarLlamadaErp(etiqueta, ms) {
  const e = _estadisticasErp.get(etiqueta) ?? { n: 0, ms: 0 };
  e.n += 1; e.ms += ms;
  _estadisticasErp.set(etiqueta, e);
}
function fotoEstadisticasErp() {
  return new Map([..._estadisticasErp].map(([k, v]) => [k, { ...v }]));
}

const MAX_INTENTOS_429 = 3;
async function _getConReintento(url, params, logLabel) {
  const token = await _tokenPolizas();
  for (let intento = 1; intento <= MAX_INTENTOS_429; intento++) {
    const inicioLlamada = Date.now();
    try {
      const resp = await axios.get(url, {
        params,
        headers: { Authorization: `Bearer ${token}` },
        timeout: 60000,
      });
      // Solo log (2026-10-08): llamadas lentas al ERP, para medir qué hace
      // lenta la generación de pólizas — ver `[PolizaTiempos]`.
      const segLlamada = (Date.now() - inicioLlamada) / 1000;
      _registrarLlamadaErp(logLabel, Date.now() - inicioLlamada);
      if (segLlamada >= 2) {
        const { logger } = require('../../../shared/utils/logger');
        logger.info(`[ErpTiempos] ${logLabel} ${segLlamada.toFixed(1)}s (intento ${intento}) ${params?.centro ? `centro=${params.centro}` : ''}`.trim());
      }
      return resp;
    } catch (axErr) {
      _registrarLlamadaErp(`${logLabel} (falló)`, Date.now() - inicioLlamada);
      const status    = axErr.response?.status;
      const esTimeout = axErr.code === 'ECONNABORTED' || /timeout/i.test(axErr.message || '');
      const { logger } = require('../../../shared/utils/logger');
      if (status === 429 && intento < MAX_INTENTOS_429) {
        const dataMsg   = String(axErr.response?.data?.Data ?? '');
        const match     = /retry after:\s*([\d.]+)/i.exec(dataMsg);
        const esperaSeg = Math.min((match ? Number(match[1]) : 10) + 1, 60);
        logger.warn(`[ErpSync] 429 en ${logLabel}, reintentando en ${esperaSeg.toFixed(1)}s (intento ${intento}/${MAX_INTENTOS_429})`);
        await new Promise(r => setTimeout(r, esperaSeg * 1000));
        continue;
      }
      if (esTimeout && intento < MAX_INTENTOS_429) {
        const esperaSeg = 3 * intento;
        logger.warn(`[ErpSync] timeout en ${logLabel}, reintentando en ${esperaSeg}s (intento ${intento}/${MAX_INTENTOS_429})`);
        await new Promise(r => setTimeout(r, esperaSeg * 1000));
        continue;
      }
      throw axErr;
    }
  }
}

// BUG CORREGIDO 2026-09-04 (caso real Reforma/Hidalgo, cobro cruzado
// B0-260900438 nunca capturado): confirmado con datos reales que las
// consultas "por centro" (que traen TODAS las cuentas de un rango de fechas,
// no una lista acotada de series/folios conocidos) pueden responder 200 OK
// con una lista PARCIAL bajo la carga real de una regeneración completa de
// póliza — sin 429 ni timeout que `_getConReintento` pueda detectar. Mismo
// patrón ya confirmado y corregido en `sincronizarCuentasPendientes`
// (221 cuentas bajo carga real vs 12,833 en consulta aislada). El ERP manda
// `Data.totalCount` junto con `Data.cuentas` en AMBOS endpoints "por centro"
// (confirmado con una consulta real a /desgloses-cobro/almacen) — si no
// coinciden, se reintenta la llamada completa (con su propio backoff interno)
// en vez de confiar en la lista incompleta.
const MAX_INTENTOS_COMPLETO = 3;
async function _getConReintentoCompleto(url, params, logLabel) {
  let response;
  for (let intento = 1; intento <= MAX_INTENTOS_COMPLETO; intento++) {
    response = await _getConReintento(url, params, logLabel);
    const totalCount = response.data?.Data?.totalCount;
    const cuentasLen = (response.data?.Data?.cuentas ?? []).length;
    if (!Number.isFinite(totalCount) || cuentasLen >= totalCount || intento >= MAX_INTENTOS_COMPLETO) {
      return response;
    }
    const { logger } = require('../../../shared/utils/logger');
    const esperaSeg = 3 * intento;
    logger.warn(`[ErpSync] ${logLabel} respuesta incompleta (${cuentasLen}/${totalCount}), reintentando en ${esperaSeg}s (intento ${intento}/${MAX_INTENTOS_COMPLETO})`);
    await new Promise(r => setTimeout(r, esperaSeg * 1000));
  }
  return response;
}

// ── Caché en memoria por lote de serie/folio ────────────────────────────────
// Generar las N sucursales de un mismo periodo repetía, para cada una, la
// MISMA consulta al ERP (mismo universo de CFDIs company-wide, ver
// `_fetchCfdisParaPuenteAmplio` en cfdi-poliza-generator.service.js) —
// multiplicaba la carga ×N y saturaba el ERP con 429 (confirmado con el
// usuario 2026-08-05). Se cachea por la clave de los PARES serie|folio
// consultados (ordenados, no depende del orden en que llegue cada lote) —
// TTL corto: cubre una sesión de generación de todas las sucursales sin
// arriesgar servir datos desactualizados por mucho tiempo.
//
// `rfc` es OBLIGATORIO en la clave — aunque hoy este sistema solo maneja un
// RFC, dos empresas distintas numeran folios por su cuenta y perfectamente
// podrían coincidir en "serie I0, folio 183"; sin el RFC en la clave, una
// respondería con los datos de la OTRA (confirmado el riesgo con el usuario
// 2026-08-05, corregido antes de que llegara a pasar).
const TTL_CACHE_MS = 20 * 60 * 1000;
const _cacheAlmacen     = new Map(); // clave → { data, ts }
const _cacheSaldosFavor = new Map();
// Caché de las variantes "por centro + rango de fechas" (ver
// obtenerDesglosesCobroAlmacenPorCentro/obtenerSaldosFavorPorCentro) — clave
// distinta a la de series/folios porque el criterio de búsqueda es otro.
const _cacheAlmacenPorCentro     = new Map();
const _cacheSaldosFavorPorCentro = new Map();

function _claveLote(rfc, series, folios) {
  const pares = series.map((s, i) => `${s}|${folios[i]}`).sort();
  return `${rfc}::${pares.join(',')}`;
}

// El ERP rechaza con HTTP 400 "rango de fechas mayor a 31 días sin criterio
// de factura" cualquier consulta "por centro" más amplia — y la generación
// de pólizas amplía el período ±1 día de tolerancia
// (TOLERANCIA_DIAS_FACTURACION_DIFERIDA en cfdi-poliza-generator.service.js),
// así que CUALQUIER mes de 30 o 31 días ya excede el límite (confirmado
// 2026-08-24, caso real Viguera/Hidalgo agosto: rango ampliado 31-jul a
// 1-sep = 33 días → HTTP 400 → el catch de `_prefetchAjustesFacturaPropia`
// lo trataba como falla genérica y caía en silencio al camino "por
// serie/folio", incompleto — de ahí las líneas "Venta Sin Cobro" recurrentes
// cada mes, no solo en agosto). Se trocea el rango en bloques ≤30 días y se
// combinan los resultados — transparente para el caller.
const MS_UN_DIA = 24 * 60 * 60 * 1000;
const MAX_DIAS_RANGO_ERP = 30;
function _trocearRango(fechaDesdeIso, fechaHastaIso) {
  const desde = new Date(fechaDesdeIso);
  const hasta = new Date(fechaHastaIso);
  const bloques = [];
  let cursor = desde;
  while (cursor < hasta) {
    const finBloque = new Date(Math.min(cursor.getTime() + MAX_DIAS_RANGO_ERP * MS_UN_DIA, hasta.getTime()));
    bloques.push({ fechaDesde: cursor.toISOString(), fechaHasta: finBloque.toISOString() });
    cursor = new Date(finBloque.getTime() + 1);
  }
  return bloques;
}

// Barrido de entradas vencidas (2026-11-27): antes solo se borraba una entrada al volver a
// pedir la MISMA clave, así que las de otros días / rangos se quedaban en memoria para
// siempre (la ficha de efectivo pide 15 días de la caja: ~1.3 MB por consulta de CEDIS).
const _ultimoBarrido = new WeakMap();
function _barrerVencidas(cache, ahora = Date.now()) {
  if (ahora - (_ultimoBarrido.get(cache) ?? 0) < 60 * 1000) return;
  _ultimoBarrido.set(cache, ahora);
  for (const [k, e] of cache) if (ahora - e.ts >= TTL_CACHE_MS) cache.delete(k);
}

function _leerCache(cache, clave) {
  _barrerVencidas(cache);
  const entry = cache.get(clave);
  if (!entry) return undefined;
  if (Date.now() - entry.ts >= TTL_CACHE_MS) { cache.delete(clave); return undefined; }
  return entry.data;
}

// Consulta, en lote, el desglose de cobros de almacén hechos en OTRAS
// sucursales para una lista de documentos (serie+folio del "documento
// relacionado" del CFDI, no el serie/folio propio de la factura). Usado por
// cobros-sucursal-puente.service.js para armar las líneas de Caja/Bancos
// por identificar en la póliza de Ingreso.
async function obtenerDesglosesCobroAlmacen({ rfc, series, folios }) {
  if (!rfc) throw new Error('obtenerDesglosesCobroAlmacen: rfc requerido (aísla la caché por empresa)');
  if (!series?.length || !folios?.length) return [];

  const clave = _claveLote(rfc, series, folios);
  const cacheado = _leerCache(_cacheAlmacen, clave);
  if (cacheado !== undefined) return cacheado;

  const baseUrl = await _cajaBaseUrlPolizas();
  let response;
  try {
    // NO usar `_getConReintentoCompleto` aquí (intento real 2026-09-08,
    // revertido el mismo día): esa función llama a `_getConReintento` —que
    // YA reintenta hasta MAX_INTENTOS_429 veces ante 429/timeout— hasta
    // MAX_INTENTOS_COMPLETO veces MÁS por fuera, multiplicando los intentos
    // (y el tiempo de espera) contra un ERP que además ya está rate-limitado.
    // Caso real: bajo carga, esto agotaba los reintentos y tiraba la
    // generación de póliza por completo en vez de solo devolver datos
    // incompletos. Se usa el mismo `_getConReintento` de siempre (un solo
    // ciclo de reintentos) — la protección contra respuesta parcial (abajo)
    // es NO CACHEARLA, no reintentar más de lo que ya se reintentaba.
    response = await _getConReintento(`${baseUrl}/desgloses-cobro/almacen`, {
      series: series.join(','),
      folios: folios.join(','),
    }, '/desgloses-cobro/almacen');
  } catch (axErr) {
    const status = axErr.response?.status;
    const body   = JSON.stringify(axErr.response?.data ?? {});
    const { logger } = require('../../../shared/utils/logger');
    logger.error(`[ErpSync] ERP /desgloses-cobro/almacen ${status}: ${body} | series=${series.join(',')} folios=${folios.join(',')}`);
    throw axErr;
  }

  const cuentas = response.data?.Data?.cuentas || [];
  // BUG CORREGIDO 2026-09-08 (caso real VIGUERA, Factura Global
  // N0-260900007/78 tickets): bajo carga real el ERP puede responder 200 OK
  // con MENOS `cuentas` que folios pedidos, sin que `_getConReintento` lo
  // detecte (no es un 429/timeout). Antes esto se cacheaba 20 minutos
  // (TTL_CACHE_MS) tal cual venía, "contaminando" cualquier otra póliza que
  // regenerara dentro de esa ventana con el mismo lote incompleto — sin
  // reintentar más (eso fue lo que se revirtió arriba), simplemente no se
  // guarda en caché para que la siguiente llamada lo intente fresco.
  const totalCount = response.data?.Data?.totalCount;
  const incompleta = Number.isFinite(totalCount) && cuentas.length < totalCount;
  if (!incompleta) _cacheAlmacen.set(clave, { data: cuentas, ts: Date.now() });
  return cuentas;
}

// Remisiones que ampara UNA factura (serie+folio de la factura, no de la
// venta), con sus cobros y formas de pago — mismo endpoint y forma de cuenta
// que `obtenerDesglosesCobroAlmacen`. Reporte "Por facturar" (2026-10-29):
// cobros en efectivo / saldo a favor de las remisiones de cada factura global.
async function obtenerDesglosesCobroPorFactura({ rfc, serieFactura, folioFactura }) {
  if (!rfc) throw new Error('obtenerDesglosesCobroPorFactura: rfc requerido (aísla la caché por empresa)');
  if (!serieFactura || !folioFactura) return [];

  const clave = `${rfc}::factura::${serieFactura}-${folioFactura}`;
  const cacheado = _leerCache(_cacheAlmacen, clave);
  if (cacheado !== undefined) return cacheado;

  const baseUrl = await _cajaBaseUrlPolizas();
  const response = await _getConReintento(`${baseUrl}/desgloses-cobro/almacen`, {
    serieFactura: String(serieFactura).trim(),
    folioFactura: String(folioFactura).trim(),
  }, '/desgloses-cobro/almacen (por factura)');

  const cuentas = response.data?.Data?.cuentas || [];
  // Respuesta parcial (ver `obtenerDesglosesCobroAlmacen`): no se cachea.
  const totalCount = response.data?.Data?.totalCount;
  if (!(Number.isFinite(totalCount) && cuentas.length < totalCount)) _cacheAlmacen.set(clave, { data: cuentas, ts: Date.now() });
  return cuentas;
}

// Consulta, en lote, saldos a favor GENERADOS (por una Devolución) y USADOS
// (aplicados a otra venta) para una lista de ventas (serie+folio interno,
// mismo `serieVenta`/`folioVenta` que `obtenerDesglosesCobroAlmacen`). Usado
// por cfdi-poliza-generator.service.js para registrar el pasivo de saldo a
// favor cuando una Devolución lo genera (confirmado con el usuario
// 2026-08-04) — antes solo se inferían de forma heurística desde el texto de
// `formasPago` en /desgloses-cobro/almacen, sin saber a qué Devolución/venta
// remontaban.
async function obtenerSaldosFavor({ rfc, series, folios }) {
  if (!rfc) throw new Error('obtenerSaldosFavor: rfc requerido (aísla la caché por empresa)');
  if (!series?.length || !folios?.length) return [];

  const clave = _claveLote(rfc, series, folios);
  const cacheado = _leerCache(_cacheSaldosFavor, clave);
  if (cacheado !== undefined) return cacheado;

  const baseUrl = await _cajaBaseUrlPolizas();
  let response;
  try {
    // Ver comentario equivalente en `obtenerDesglosesCobroAlmacen` (bug real
    // 2026-09-08, VIGUERA, y su revert el mismo día) — NO usar
    // `_getConReintentoCompleto` aquí, multiplica los reintentos ante 429
    // contra un ERP ya rate-limitado.
    response = await _getConReintento(`${baseUrl}/desgloses-cobro/saldos-favor`, {
      series: series.join(','),
      folios: folios.join(','),
    }, '/desgloses-cobro/saldos-favor');
  } catch (axErr) {
    const status = axErr.response?.status;
    const body   = JSON.stringify(axErr.response?.data ?? {});
    const { logger } = require('../../../shared/utils/logger');
    logger.error(`[ErpSync] ERP /desgloses-cobro/saldos-favor ${status}: ${body} | series=${series.join(',')} folios=${folios.join(',')}`);
    throw axErr;
  }

  const cuentas = response.data?.Data?.cuentas || [];
  // Ver comentario equivalente en `obtenerDesglosesCobroAlmacen`.
  const totalCount = response.data?.Data?.totalCount;
  const incompleta = Number.isFinite(totalCount) && cuentas.length < totalCount;
  if (!incompleta) _cacheSaldosFavor.set(clave, { data: cuentas, ts: Date.now() });
  return cuentas;
}

// Consulta, por CENTRO (clave de serie de facturación, ej. "A0"/"B0"/"E0") y
// rango de fechas (ISO, ej. "2024-01-01T00:00:00Z"), todos los cobros de
// almacén hechos FÍSICAMENTE en ese centro — a diferencia de
// `obtenerDesglosesCobroAlmacen` (que requiere conocer de antemano series y
// folios de los documentos relacionados), esta variante no depende de que la
// sucursal VENDEDORA ya se haya generado: permite a la sucursal COBRADORA
// descubrir directamente lo que cobró de otras sucursales sin pasar por la
// cola `CobroSucursalPendiente` (ver cobros-sucursal-puente.service.js).
// Ya liberado en producción (confirmado con el usuario 2026-08-14) —
// polizas.CAJA_BASE_URL debe apuntar a https://app.cajas.tubosyconexiones.mx
// igual que el resto de los endpoints de este archivo.
// `sinCache` (2026-11-06, Fichas de efectivo › Actualizar anexo): pregunta a
// Kore aunque haya caché, para ver si una remisión ya se facturó.
async function obtenerDesglosesCobroAlmacenPorCentro({ rfc, centro, fechaDesde, fechaHasta, sinCache = false }) {
  if (!rfc) throw new Error('obtenerDesglosesCobroAlmacenPorCentro: rfc requerido (aísla la caché por empresa)');
  if (!centro || !fechaDesde || !fechaHasta) return [];

  const clave = `${rfc}::${centro}::${fechaDesde}::${fechaHasta}`;
  if (sinCache) _barrerVencidas(_cacheAlmacenPorCentro);
  const cacheado = sinCache ? undefined : _leerCache(_cacheAlmacenPorCentro, clave);
  if (cacheado !== undefined) return cacheado;

  const baseUrl = await _cajaBaseUrlPolizas();
  let response;
  try {
    response = await _getConReintentoCompleto(`${baseUrl}/desgloses-cobro/almacen`, {
      centro, fechaDesde, fechaHasta,
    }, '/desgloses-cobro/almacen (por centro)');
  } catch (axErr) {
    const status = axErr.response?.status;
    const body   = JSON.stringify(axErr.response?.data ?? {});
    const { logger } = require('../../../shared/utils/logger');
    logger.error(`[ErpSync] ERP /desgloses-cobro/almacen (por centro) ${status}: ${body} | centro=${centro} fechaDesde=${fechaDesde} fechaHasta=${fechaHasta}`);
    throw axErr;
  }

  const cuentas = response.data?.Data?.cuentas || [];
  _cacheAlmacenPorCentro.set(clave, { data: cuentas, ts: Date.now() });
  return cuentas;
}

// Misma idea que `obtenerDesglosesCobroAlmacenPorCentro`, para saldos a
// favor generados/usados en un centro y rango de fechas — ver notas ahí.
async function obtenerSaldosFavorPorCentro({ rfc, centro, fechaDesde, fechaHasta }) {
  if (!rfc) throw new Error('obtenerSaldosFavorPorCentro: rfc requerido (aísla la caché por empresa)');
  if (!centro || !fechaDesde || !fechaHasta) return [];

  const clave = `${rfc}::${centro}::${fechaDesde}::${fechaHasta}`;
  const cacheado = _leerCache(_cacheSaldosFavorPorCentro, clave);
  if (cacheado !== undefined) return cacheado;

  const baseUrl = await _cajaBaseUrlPolizas();
  let response;
  try {
    response = await _getConReintentoCompleto(`${baseUrl}/desgloses-cobro/saldos-favor`, {
      centro, fechaDesde, fechaHasta,
    }, '/desgloses-cobro/saldos-favor (por centro)');
  } catch (axErr) {
    const status = axErr.response?.status;
    const body   = JSON.stringify(axErr.response?.data ?? {});
    const { logger } = require('../../../shared/utils/logger');
    logger.error(`[ErpSync] ERP /desgloses-cobro/saldos-favor (por centro) ${status}: ${body} | centro=${centro} fechaDesde=${fechaDesde} fechaHasta=${fechaHasta}`);
    throw axErr;
  }

  const cuentas = response.data?.Data?.cuentas || [];
  _cacheSaldosFavorPorCentro.set(clave, { data: cuentas, ts: Date.now() });
  return cuentas;
}

// Consulta, por ALMACÉN (misma clave de serie que "centro" en las funciones
// de arriba) y rango de fechas, las SALIDAS de caja registradas por Kore —
// endpoint nuevo confirmado 2026-09-08 (`/desgloses-salidas/caja`, requirió
// que el usuario pidiera el permiso al rol de la integración, antes daba
// 403). A diferencia de un retiro de saldo a favor de un cliente (que NO
// aparece aquí, confirmado con datos reales), esto reporta movimientos de
// MANEJO de la caja registradora en sí: depósitos de efectivo al banco
// ("Salida por Transferencia"), cierres de turno ("CIERRE CAJA") y ajustes
// por faltante ("RETIRO POR FALTANTE DE EFECTIVO") — útil para cruzar contra
// el consolidado de Efectivo/Tarjeta, no para saldos a favor.
//
// Misma forma de respuesta "por centro+fecha" que puede venir PARCIAL bajo
// carga (ver `_getConReintentoCompleto`), pero con una forma de datos
// distinta (`Data.cajas[].salidas[]` en vez de `Data.cuentas[]`) — no se
// reutiliza `_getConReintentoCompleto` tal cual, se cuenta `salidas` de
// todas las cajas contra `Data.totalCount`.
const MAX_INTENTOS_SALIDAS_CAJA = 3;
const _cacheSalidasCajaPorAlmacen = new Map();
async function obtenerDesglosesSalidasCajaPorAlmacen({ rfc, almacen, fechaDesde, fechaHasta }) {
  if (!rfc) throw new Error('obtenerDesglosesSalidasCajaPorAlmacen: rfc requerido (aísla la caché por empresa)');
  if (!almacen || !fechaDesde || !fechaHasta) return [];

  const clave = `${rfc}::${almacen}::${fechaDesde}::${fechaHasta}`;
  const cacheado = _leerCache(_cacheSalidasCajaPorAlmacen, clave);
  if (cacheado !== undefined) return cacheado;

  const baseUrl = await _cajaBaseUrlPolizas();
  const { logger } = require('../../../shared/utils/logger');
  let cajas = [];
  for (let intento = 1; intento <= MAX_INTENTOS_SALIDAS_CAJA; intento++) {
    let response;
    try {
      response = await _getConReintento(`${baseUrl}/desgloses-salidas/caja`, {
        almacen, fechaDesde, fechaHasta,
      }, '/desgloses-salidas/caja');
    } catch (axErr) {
      const status = axErr.response?.status;
      const body   = JSON.stringify(axErr.response?.data ?? {});
      logger.error(`[ErpSync] ERP /desgloses-salidas/caja ${status}: ${body} | almacen=${almacen} fechaDesde=${fechaDesde} fechaHasta=${fechaHasta}`);
      throw axErr;
    }
    cajas = response.data?.Data?.cajas || [];
    const totalCount = response.data?.Data?.totalCount;
    const salidasLen = cajas.reduce((s, c) => s + (c.salidas ?? []).length, 0);
    if (!Number.isFinite(totalCount) || salidasLen >= totalCount || intento >= MAX_INTENTOS_SALIDAS_CAJA) break;
    const esperaSeg = 3 * intento;
    logger.warn(`[ErpSync] /desgloses-salidas/caja respuesta incompleta (${salidasLen}/${totalCount}), reintentando en ${esperaSeg}s (intento ${intento}/${MAX_INTENTOS_SALIDAS_CAJA})`);
    await new Promise(r => setTimeout(r, esperaSeg * 1000));
  }

  // Se aplana con cajaId/nombreCaja anotados en cada salida — más útil para
  // el caller que la agrupación por caja, que ningún consumidor necesita hoy.
  const salidas = cajas.flatMap(c => (c.salidas ?? []).map(s => ({
    ...s, cajaId: c.cajaId, nombreCaja: c.nombreCaja, almacen: c.almacen,
  })));
  _cacheSalidasCajaPorAlmacen.set(clave, { data: salidas, ts: Date.now() });
  return salidas;
}

// Nombre del cliente de UN ticket SIN factura (2026-09-23, confirmado con el
// usuario: caso real I0-260400001, salía "CLIENTE NO IDENTIFICADO" en vez de
// DIEGO MARTIN ALEJANDRO ALVAREZ ROMO DE VIVAR). `/desgloses-cobro/almacen`
// no trae el cliente; `/cuentas-pendientes` sí (`nombrePersona`), filtrando
// por el folio del ticket y un rango de ±1 día sobre su `fechaCreacion`.
// Una sola llamada (sin la verificación cruzada de `sincronizarCuentasPendientes`,
// pensada para descargas masivas): es solo el nombre para el concepto — si
// falla o no viene, el caller conserva "CLIENTE NO IDENTIFICADO". Las fallas
// no se cachean, así una regeneración posterior lo vuelve a intentar.
// `obtenerCuentaTicket` devuelve además `tipoPago`, `nombreTipoMovimiento`,
// `saldoActual` y `factura` de la misma cuenta (hoja MOSTRADOR, 2026-10-22).
const _cacheNombrePersona = new Map();
async function obtenerCuentaTicket({ rfc, serie, folio, fechaCreacion }) {
  if (!rfc || !serie || !folio || !fechaCreacion) return null;
  const creada = new Date(fechaCreacion);
  if (Number.isNaN(creada.getTime())) return null;
  const clave = `${rfc}::${serie}|${folio}`;
  const cacheado = _leerCache(_cacheNombrePersona, clave);
  if (cacheado !== undefined) return cacheado;

  let info = null;
  const inicioNombre = Date.now();
  try {
    // 429 (rate limit de Kore): espera lo que indique "retry after" y
    // reintenta, mismo criterio que `_getConReintento` — la hoja MOSTRADOR
    // consulta cientos de remisiones seguidas (caso real 2026-10-22: 231 de
    // 347 sin respuesta por 429 sin este reintento).
    let response;
    for (let intento = 1; ; intento++) {
      try {
        response = await axios.get(`${await _cuentasPendientesUrl()}/cuentas-pendientes`, {
          params: {
            fechaDesde:   new Date(creada.getTime() - MS_UN_DIA).toISOString(),
            fechaHasta:   new Date(creada.getTime() + MS_UN_DIA).toISOString(),
            serieExterna: String(serie).trim(),
            folioExterno: String(folio).trim(),
          },
          headers: { Authorization: `Bearer ${await _token()}` },
          timeout: 15000,
        });
        break;
      } catch (axErr) {
        if (axErr.response?.status !== 429 || intento >= MAX_INTENTOS_429) throw axErr;
        const match = /retry after:\s*([\d.]+)/i.exec(String(axErr.response?.data?.Data ?? ''));
        await new Promise(r => setTimeout(r, Math.min((match ? Number(match[1]) : 10) + 1, 60) * 1000));
      }
    }
    _registrarLlamadaErp('/cuentas-pendientes (nombre cliente)', Date.now() - inicioNombre);
    const cuenta = (response.data?.Data?.cuentas ?? [])
      .find(c => c.serieExterna === serie && String(c.folioExterno) === String(folio));
    info = {
      nombre:               (cuenta?.nombrePersona ?? '').trim() || null,
      tipoPago:             cuenta?.tipoPago ?? null,
      nombreTipoMovimiento: cuenta?.nombreTipoMovimiento ? String(cuenta.nombreTipoMovimiento).trim().toUpperCase() : null,
      saldoActual:          cuenta ? Number(cuenta.saldoActual) : null,
      factura:              cuenta?.serieFactura ? `${cuenta.serieFactura}-${cuenta.folioFactura ?? ''}` : null,
      liquidadaEl:          _liquidadaEl(cuenta),
      abonos:               cuenta ? _abonosDeCuenta(cuenta) : null,
    };
  } catch (err) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn(`[ErpSync] nombre de cliente para ${serie}-${folio} no disponible (${err.response?.status ?? err.message})`);
    return null;
  }
  _cacheNombrePersona.set(clave, { data: info, ts: Date.now() });
  return info;
}

/**
 * UNA cuenta de Kore por serie y folio cuando no se sabe el día (2026-12-15, Cuentas y clientes:
 * "pago nota A0261005401" en el concepto del depósito). El folio dice año y mes (26 10 …): se busca
 * en ese mes y, si no está, el día 1 del siguiente (desfase de fin de mes del reloj de Kore).
 * Una sola llamada por rango (sin la verificación cruzada de las descargas masivas). Kore no
 * devuelve las ya liquidadas: null. Lanza si Kore no responde (el llamador decide).
 */
async function obtenerCuentaPorSerieFolio({ serie, folio }) {
  const s = String(serie ?? '').trim().toUpperCase();
  const f = String(folio ?? '').trim();
  const m = /^(\d{2})(\d{2})\d+$/.exec(f);
  if (!s || !m || Number(m[2]) < 1 || Number(m[2]) > 12) return null;
  const anio = 2000 + Number(m[1]);
  const mes = Number(m[2]);
  const rangos = [
    { fechaDesde: new Date(Date.UTC(anio, mes - 1, 1)).toISOString(), fechaHasta: new Date(Date.UTC(anio, mes, 0, 23, 59, 59)).toISOString() },
    { fechaDesde: new Date(Date.UTC(anio, mes, 1)).toISOString(), fechaHasta: new Date(Date.UTC(anio, mes, 1, 23, 59, 59)).toISOString() },
  ];
  for (const rango of rangos) {
    let response;
    const inicio = Date.now();
    for (let intento = 1; ; intento++) {
      try {
        response = await axios.get(`${await _cuentasPendientesUrl()}/cuentas-pendientes`, {
          params: { ...rango, serieExterna: s, folioExterno: f },
          headers: { Authorization: `Bearer ${await _token()}` },
          timeout: 20000,
        });
        break;
      } catch (axErr) {
        if (axErr.response?.status !== 429 || intento >= MAX_INTENTOS_429) throw axErr;
        const match = /retry after:\s*([\d.]+)/i.exec(String(axErr.response?.data?.Data ?? ''));
        await new Promise(r => setTimeout(r, Math.min((match ? Number(match[1]) : 10) + 1, 60) * 1000));
      }
    }
    _registrarLlamadaErp('/cuentas-pendientes (nota por folio)', Date.now() - inicio);
    const cuenta = (response.data?.Data?.cuentas ?? [])
      .find(c => String(c.serieExterna).trim().toUpperCase() === s && String(c.folioExterno).trim() === f);
    if (cuenta) {
      return {
        nombre:               (cuenta.nombrePersona ?? '').trim() || null,
        personaId:            cuenta.personaId != null ? String(cuenta.personaId) : null,
        tipoPago:             cuenta.tipoPago ?? null,
        nombreTipoMovimiento: cuenta.nombreTipoMovimiento ? String(cuenta.nombreTipoMovimiento).trim().toUpperCase() : null,
        saldoActual:          Number(cuenta.saldoActual),
        factura:              cuenta.serieFactura ? `${cuenta.serieFactura}-${cuenta.folioFactura ?? ''}` : null,
        liquidadaEl:          _liquidadaEl(cuenta),
      };
    }
  }
  return null;
}

// Cuándo quedó en saldo 0 la cuenta (2026-10-30, reporte "Por facturar"):
// fecha del último movimiento que la llevó de un saldo a 0 — p. ej. el RET
// del 30-oct de A0-260902996 (depósito 053049 del 15-oct). null si debe algo.
function _liquidadaEl(cuenta) {
  if (!cuenta || Math.abs(Number(cuenta.saldoActual) || 0) >= 0.005) return null;
  const cierre = (cuenta.movimientos ?? [])
    .filter(m => m.fecha && Math.abs(Number(m.saldoActual) || 0) < 0.005 && Math.abs(Number(m.saldoAnterior) || 0) >= 0.005)
    .map(m => new Date(m.fecha)).filter(f => !isNaN(f))
    .sort((a, b) => a - b).pop();
  return cierre ?? null;
}

// Historial de abonos de la cuenta (2026-11-10, reporte "Por facturar", pedido
// del usuario: "la fecha y el movimiento de todos los abonos hasta que quedó
// saldada"): cada movimiento de Kore menos el cargo de la venta, en orden —
// p. ej. A0-260902996: CPF-261003396 19-oct DEPÓSITO EN EFECTIVO $1,663.32
// (saldo $69.31) y RET-261024429 30-oct $69.31 (saldo 0). `importe` positivo
// = abona; negativo = vuelve a cargar (p. ej. un abono cancelado).
function _abonosDeCuenta(cuenta) {
  const r2 = n => Math.round((Number(n) || 0) * 100) / 100;
  const serieVenta = String(cuenta.serieExterna ?? '').trim().toUpperCase();
  const folioVenta = String(cuenta.folioExterno ?? '').trim();
  return (cuenta.movimientos ?? [])
    // El cargo de la venta (origen = la propia remisión, saldo de 0 a total).
    .filter(m => !(String(m.serieOrigen ?? '').trim().toUpperCase() === serieVenta && String(m.folioOrigen ?? '').trim() === folioVenta
      && Math.abs(Number(m.saldoAnterior) || 0) < 0.005))
    .map(m => {
      const fps = m.formasPago ?? [];
      const adicional = nombre => fps.flatMap(f => f.adicionales ?? [])
        .find(a => String(a.nombre ?? '').trim().toLowerCase() === nombre && a.valor && a.valor !== 'NULL')?.valor ?? null;
      return {
        fecha:         m.fecha ?? null,
        movimiento:    `${m.serie ?? ''}-${m.folio ?? ''}`,
        origen:        m.serieOrigen ? `${m.serieOrigen}-${m.folioOrigen ?? ''}` : null,
        forma:         fps.map(f => String(f.nombreFormaPago ?? f.nombre ?? '').trim()).filter(Boolean).join(' + ') || null,
        importe:       r2(-(Number(m.total) || 0)),
        saldoAnterior: r2(m.saldoAnterior),
        saldo:         r2(m.saldoActual),
        idNumo:        adicional('numo'),
        banco:         adicional('banco'),
      };
    })
    .sort((a, b) => new Date(a.fecha ?? 0) - new Date(b.fecha ?? 0));
}

async function obtenerNombrePersonaTicket(params) {
  return (await obtenerCuentaTicket(params))?.nombre ?? null;
}

module.exports = {
  sincronizarCuentasPendientes, obtenerDesglosesCobroAlmacen, obtenerDesglosesCobroPorFactura, obtenerSaldosFavor, obtenerNombrePersonaTicket, obtenerCuentaTicket, obtenerCuentaPorSerieFolio,
  obtenerDesglosesCobroAlmacenPorCentro, obtenerSaldosFavorPorCentro,
  obtenerDesglosesSalidasCajaPorAlmacen,
  fotoEstadisticasErp,
};
