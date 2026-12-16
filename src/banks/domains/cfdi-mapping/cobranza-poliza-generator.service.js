'use strict';

/**
 * cobranza-poliza-generator.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Generación de pólizas de Cobranza (Pagos, CFDI tipoDeComprobante='P') —
 * COMPLETAMENTE INDEPENDIENTE de cfdi-poliza-generator.service.js/
 * cfdi-mapping.service.js (Ingreso/Egreso): no comparte `cfdiToMovimientos`
 * ni el pipeline de `generarPropuesta`/`generarYGuardar` de esos archivos,
 * cada uno tiene su propia copia de la lógica que necesita (mismo criterio ya
 * usado en este código para constantes pequeñas — "duplicado a propósito,
 * archivos independientes"). Decisión del usuario 2026-09-01: lo que se haga
 * aquí NO debe poder afectar la generación de pólizas de Ingreso.
 *
 * Lo único que se REUTILIZA (vía require, nunca copiando lógica de negocio)
 * es utilería genérica sin conocimiento de Ingreso/Egreso/Cobranza:
 *   - `findRuleInList` (cfdi-mapping.service.js) — empareja CFDI↔regla, es
 *     genérico para cualquier tipoComprobante.
 *   - `_extraerSustitutos`/`_enriquecerSustitutosConPeriodoOriginal`/
 *     `_particionarSustitutosPorRiesgo` (sustitutos-cfdi.util.js) — ya vive en
 *     su propio módulo justo para evitar acoplarse a los generadores.
 *   - `centrosSvc.resolveBySerieMap` — catálogo de sucursales.
 *   - `_getRulesActive` (balanza-preliminar.service.js) — catálogo de reglas
 *     activas, cacheado.
 *   - `obtenerSaldosFavor`/`obtenerDesglosesCobroAlmacen` (erp-sync.service.js)
 *     — cliente ERP genérico.
 *   - Numeración de folio (`_folioSiguienteDisponible` y utilidades de fecha)
 *     — se REQUIERE (perezosamente, ver abajo) desde
 *     cfdi-poliza-generator.service.js porque Ingreso y Cobranza comparten el
 *     MISMO contador/rango de folio por sucursal — duplicarla arriesgaría
 *     folios chocados entre ambos tipos de póliza.
 */

const { Op } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');
const { Poliza, PolizaMovimiento, AccountPlan, CfdiMappingRule, CobroSucursalPendienteCobranza } = require('../../../shared/models/postgres');
const CFDI = require('../../../visor/models/CFDI');
const { BadRequestError } = require('../../shared/errors/AppError');
const centrosSvc = require('../centros-costo/centros-costo.service');
const mappingSvc = require('./cfdi-mapping.service');
const fichaEfectivoSvc = require('./cobranza-ficha-efectivo.service');
const opaCobranzaSvc = require('./opa-cobranza.service');
const { _getRulesActive } = require('./balanza-preliminar.service');
const { obtenerSaldosFavor, obtenerDesglosesCobroAlmacen } = require('../erp/erp-sync.service');
const {
  _extraerSustitutos, _enriquecerSustitutosConPeriodoOriginal, _particionarSustitutosPorRiesgo,
} = require('./sustitutos-cfdi.util');

// ── Constantes propias (duplicadas a propósito — ver docstring de arriba) ──
const CODIGO_CUENTA_CAJA            = '1101010003';
const CODIGO_CUENTA_BANCOS          = '1102011005';
const CODIGO_CUENTA_SALDO_FAVOR     = '2103090001';
const CODIGO_CUENTA_IVA_SALDO_FAVOR = '2104010002';
// "Cobros De Sucursales Por Identificar" — mismo código que usa Ingreso
// (cobros-sucursal-puente.service.js), duplicado a propósito. Es una cuenta
// puente genérica del catálogo, no lógica de negocio de Ingreso: no hay
// riesgo real en reutilizar el mismo código de cuenta contable aquí.
const CODIGO_CUENTA_PUENTE_SUCURSALES = '2103040001';
// Cuentas estándar de tasa 16% usadas para cerrar un cobro de otra sucursal
// (ver `CobroSucursalPendienteCobranza`) — el registro encolado no conserva
// qué regla/tasa usó la factura original, así que el cierre siempre usa las
// cuentas estándar (estas mismas en TODOS los ejemplos reales vistos hasta
// ahora). Si una factura a tasa 0%/mixta llega a cobrarse cruzada, quedaría
// mal clasificada aquí — no hay caso real confirmado todavía de esa
// combinación, se deja como limitación conocida.
const CODIGO_CUENTA_IVA_POR_TRASLADAR = '2105010001';
const CODIGO_CUENTA_IVA_TRASLADADO    = '2104010001';
const CODIGO_CUENTA_CLIENTES          = '1103010001';
// Cobro de un mes ANTERIOR al del complemento (2026-09-29, pedido del usuario,
// ejemplo real "9 (4).xls" — ERIK WILVER TORRES HERNANDEZ, cobro 28-jun,
// complemento A0-260704498 del 10-jul): ese depósito ya quedó al cierre de su
// mes como no identificado, así que el Cargo del cobro va contra "Depósitos No
// Identificados" (subtotal) + "IVA Trasladado - Anticipos" (IVA, columna C
// "NI") en vez de al banco.
const CODIGO_CUENTA_DEPOSITOS_NO_IDENTIFICADOS = '2103030001';
const REGLA_NO_IDENTIFICADO = 'NI';
// OPA nacida del sobrante de un depósito de cobranza (ver opa-cobranza.service.js):
// se registra en Cobranza con el complemento que liquida las cuentas de ese
// depósito — Cargo por su monto (banco o NI, igual que el resto del depósito)
// y Abono a Anticipos de Clientes + IVA de anticipos. Ingreso ya no la registra.
const CODIGO_CUENTA_ANTICIPOS_CLIENTES = '2103010001';
const REGLA_OPA_COBRANZA = 'OPA-COBRANZA';
// Saldo a favor del sobrante de un depósito (ver `_movimientosSfSobranteDeCobranza`).
const REGLA_SF_COBRANZA = 'SF-COBRANZA';
const SF_SOBRANTE_DESDE = '2026-11-01';
const TASA_IVA_SALDO_FAVOR          = 0.16;
const TIPO_ORIGEN_CARGO_ESPECIAL    = 'Cargo Especial';
const CHUNK_SIZE                    = 200;

function _fmtDMY(fechaISO) {
  const [y, m, d] = fechaISO.split('-');
  return `${d}/${m}/${y}`;
}

// Mismo criterio que `_diaMx`/`_diferenciaDiasMx` en cfdi-poliza-generator.
// service.js (duplicado a propósito) — día calendario en México (UTC-6 fijo,
// sin horario de verano desde 2022).
function _diaMx(fechaIso) {
  if (!fechaIso) return null;
  return new Date(new Date(fechaIso).getTime() - 6 * 3600 * 1000).toISOString().slice(0, 10);
}
function _diferenciaDiasMx(fechaIso, diaYaResuelto) {
  const diaCobro = _diaMx(fechaIso);
  if (!diaCobro || !diaYaResuelto) return null;
  const msCobro     = new Date(`${diaCobro}T00:00:00Z`).getTime();
  const msObjetivo  = new Date(`${diaYaResuelto}T00:00:00Z`).getTime();
  return Math.round(Math.abs(msCobro - msObjetivo) / (24 * 3600 * 1000));
}

// Mismo criterio que `_referenciaDocRelacionado` en cfdi-mapping.service.js
// (duplicado a propósito): un CFDI con `documentosRelacionados` (ajuste del
// ERP) muestra esa referencia en el concepto en vez de la descripción.
function _referenciaDocRelacionado(documentosRelacionados, serieCfdiPropia) {
  const lista = documentosRelacionados || [];
  const esAmbiguo = lista.length > 1;
  for (const d of lista) {
    if (!d.Serie) continue;
    const mismaSerie = (d.Serie ?? '').toUpperCase() === (serieCfdiPropia ?? '').toUpperCase();
    if (mismaSerie && esAmbiguo) continue;
    return d.Folio ? `${d.Serie}-${d.Folio}`.slice(0, 25) : d.Serie;
  }
  return null;
}

/**
 * Para cada CFDI tipo P (Complemento de Pago), extrae de
 * `complementoPago.pagos[].doctosRelacionados[]` la serie/folio/monto de CADA
 * factura que ese Pago liquida (`doctosPorUuid`, indexado por el UUID del
 * propio Pago) — usado por `cfdiToMovimientosCobranza` para armar un asiento
 * completo POR FACTURA liquidada (Cargo + IVA + Abono), en vez de una sola
 * línea agregada con el concepto genérico del Pago completo.
 *
 * También adjunta a cada factura `montoSF` (saldo a favor usado en ESA
 * liquidación puntual, vía `/desgloses-cobro/saldos-favor`) y
 * `desglosePagoReal` (forma de pago real de ESA liquidación — Efectivo/
 * Tarjeta/Transferencia —, vía `/desgloses-cobro/almacen`, filtrado por el
 * día calendario del Pago: ese endpoint responde por serie/folio de la
 * FACTURA, así que sin este filtro se arrastraría el historial COMPLETO de
 * cobros de la factura — incluidos pagos parciales previos — en vez de solo
 * el de hoy, desbalanceando el asiento).
 */
async function _prefetchDoctosPago(cfdiConRegla, rfc) {
  const pagos = cfdiConRegla.filter(({ cfdi }) => cfdi.tipoDeComprobante === 'P');
  const doctosPorUuid    = new Map(); // uuid del Pago → [{ serie, folio, monto, montoSF, ivaDoc, desglosePagoReal }]
  const paresVistos      = new Map(); // `${serie}|${folio}` → { serie, folio } (dedup entre Pagos)
  const fechaPagoPorUuid = new Map(); // uuid del Pago → cfdi.fecha

  for (const { cfdi } of pagos) {
    fechaPagoPorUuid.set(cfdi.uuid, cfdi.fecha ?? null);
    const doctos = [];
    for (const pago of (cfdi.complementoPago?.pagos ?? [])) {
      for (const dr of (pago.doctosRelacionados ?? [])) {
        const serie = dr.serie ?? null;
        const folio = dr.folio ?? null;
        const monto = Number(dr.impPagado ?? 0);
        if (!serie || !folio || monto <= 0) continue;
        const ivaDoc = (dr.trasladosDR ?? [])
          .filter(t => (t.impuesto || t.Impuesto || '') === '002' && Number(t.tasaOCuota ?? t.TasaOCuota ?? 0) > 0)
          .reduce((s, t) => s + Number(t.importe || t.importeDR || t.ImporteDR || 0), 0);
        // uuid REAL de la factura (SAT IdDocumento, ver CFDI.js doctoRelacionadoSchema)
        // — necesario para cruzar contra bank_movements.erpLinks.folioFiscal en el
        // export: ese campo se liga al uuid de la FACTURA original, no al del Pago
        // (confirmado con datos reales 2026-09-01, ver diag-bancario-pago.js).
        const idDocumento = dr.idDocumento ? String(dr.idDocumento).toUpperCase() : null;
        doctos.push({ serie, folio, monto, montoSF: 0, ivaDoc, desglosePagoReal: [], idDocumento, fechaPagoReal: pago.fechaPago ?? null });
        paresVistos.set(`${serie}|${folio}`, { serie, folio });
      }
    }
    if (doctos.length > 0 && cfdi.uuid) doctosPorUuid.set(cfdi.uuid, doctos);
  }

  if (paresVistos.size === 0) return { doctosPorUuid };

  // Ticket(s) de cada factura liquidada (2026-09-29, pedido del usuario,
  // ejemplo real "9 (4).xls"): la columna H de Cobranza lleva
  // "cliente / ticket" (ej. ERIK WILVER TORRES HERNANDEZ / A0-260604681), no
  // la factura. Kore relaciona los tickets en `documentosRelacionados` de SU
  // copia (source ERP) — serie de almacén (A0, B0, G1…), nunca las marcas de
  // ajuste (BON, DEV, CANCELACION…).
  const uuidsFactura = [...new Set([...doctosPorUuid.values()].flat().map(d => d.idDocumento).filter(Boolean))];
  if (uuidsFactura.length) {
    const facturasErp = await CFDI.find({ uuid: { $in: uuidsFactura.flatMap(u => [u, u.toLowerCase()]) }, source: 'ERP' })
      .select('uuid documentosRelacionados').lean();
    const ticketsPorFactura = new Map();
    for (const f of facturasErp) {
      const tickets = (f.documentosRelacionados ?? [])
        .filter(r => /^[A-Z]\d$/.test(String(r.Serie ?? '').toUpperCase()) && r.Folio)
        .map(r => `${String(r.Serie).toUpperCase()}-${r.Folio}`);
      if (tickets.length) ticketsPorFactura.set(String(f.uuid).toUpperCase(), [...new Set(tickets)]);
    }
    for (const d of [...doctosPorUuid.values()].flat()) {
      const t = d.idDocumento ? ticketsPorFactura.get(d.idDocumento) : null;
      if (t) d.tickets = t;
    }
  }

  // Kore responde `/saldos-favor` y `/desgloses-cobro/almacen` por VENTA
  // (ticket), no por factura (2026-09-29, confirmado con datos reales, póliza
  // Cobranza CEDIS 10-jul vs ejemplo del usuario "9 (4).xls"): consultar con
  // el serie-folio de la FACTURA traía el TICKET que casualmente tiene ese
  // mismo número — otra venta (ej. factura I0-260700127 → ticket
  // I0-260700127 de otra venta, con $2,714.05 de SF del 16-jul). Se consulta
  // por los tickets de la factura (`d.tickets`); sin ticket conocido, por la
  // factura como antes.
  const ventasDe = d => (d.tickets?.length
    ? d.tickets.map(t => { const i = t.indexOf('-'); return { serie: t.slice(0, i), folio: t.slice(i + 1) }; })
    : [{ serie: d.serie, folio: d.folio }]);
  const paresVenta = new Map();
  for (const d of [...doctosPorUuid.values()].flat()) for (const v of ventasDe(d)) paresVenta.set(`${v.serie}|${v.folio}`, v);
  const pares = [...paresVenta.values()];
  const LOTE  = 150;
  const saldosFavorUsadosPorVenta = new Map(); // `${serie}|${folio}` (venta) → usos[] crudos (con su `fecha`)
  const cobrosCrudosPorFactura    = new Map(); // `${serie}|${folio}` (venta) → cobro[] crudos (con su `fecha`)
  for (let i = 0; i < pares.length; i += LOTE) {
    const lote = pares.slice(i, i + LOTE);
    const [resultadoSF, resultadoAlmacen] = await Promise.all([
      obtenerSaldosFavor({ rfc, series: lote.map(p => p.serie), folios: lote.map(p => p.folio) }),
      obtenerDesglosesCobroAlmacen({ rfc, series: lote.map(p => p.serie), folios: lote.map(p => p.folio) }),
    ]);
    for (const cuenta of resultadoSF) {
      const usados = cuenta.saldosFavorUsados ?? [];
      if (!usados.length) continue;
      const key = `${cuenta.serieVenta}|${cuenta.folioVenta}`;
      saldosFavorUsadosPorVenta.set(key, [...(saldosFavorUsadosPorVenta.get(key) ?? []), ...usados]);
    }
    for (const cuenta of resultadoAlmacen) {
      const key = `${cuenta.serieVenta}|${cuenta.folioVenta}`;
      const cobros = cuenta.cobros ?? [];
      if (!cobros.length) continue;
      cobrosCrudosPorFactura.set(key, [...(cobrosCrudosPorFactura.get(key) ?? []), ...cobros]);
    }
  }

  const extraerFormasPagoDelDia = (cobros, fechaPago) => {
    const diaPago = _diaMx(fechaPago);
    const formasPago = [];
    for (const cobro of cobros) {
      if (diaPago && _diferenciaDiasMx(cobro.fecha, diaPago) !== 0) continue;
      const cobrosFormaPago = cobro.formasPago ?? [];
      for (const fp of cobrosFormaPago) {
        if (/puntos/i.test(fp.nombre ?? '')) continue;
        if (/saldo\s*a\s*favor/i.test(fp.nombre ?? '')) continue;
        if (/anticipo/i.test(fp.nombre ?? '')) continue;
        const monto = (cobrosFormaPago.length === 1 && cobro.monto != null)
          ? Math.abs(Number(cobro.monto) || 0)
          : (Number(fp.monto) || 0);
        // Caja donde se cobró + identidad del pago completo (un pago en caja
        // puede liquidar varios tickets: Kore repite el total del pago en
        // `fp.monto` de cada uno) — ver cobranza-ficha-efectivo.service.js.
        const grupoPago = `${cobro.claveCentro ?? ''}|${String(cobro.fecha ?? '').slice(0, 16)}|${(Number(fp.monto) || 0).toFixed(2)}`;
        if (monto > 0) formasPago.push({ monto, claveSat: (fp.claveSat ?? '').trim() || null, nombre: fp.nombre ?? null, claveCentro: cobro.claveCentro ?? null, grupoPago });
      }
    }
    return formasPago;
  };

  // Un ticket liquidado por 2+ complementos el mismo día (2026-10-01, GERARDO
  // SEUL VEGA ORTEGA, Cobranza 29-sep: factura A0-260917036 pagada con
  // A0-260917747 $478.83 y A0-260917748 $186.44): cada complemento tomaba
  // TODOS los cobros del día del ticket y el Cargo a banco salía doble
  // ($1,330.54 en vez de $665.27). Ahora cada complemento toma solo los
  // cobros que suman lo que él paga, y un cobro ya tomado no lo repite otro.
  const cobrosYaAsignados = new Set();
  const montoCobro = (cobro, fechaPago) => extraerFormasPagoDelDia([cobro], fechaPago).reduce((s, fp) => s + fp.monto, 0);
  const elegirCobrosDelPago = (cobros, objetivo, fechaPago) => {
    const conMonto = cobros.map(c => ({ c, monto: montoCobro(c, fechaPago) })).filter(x => x.monto > 0);
    const total = conMonto.reduce((s, x) => s + x.monto, 0);
    // Solo los cobros del día (monto > 0) cuentan como tomados por este Pago.
    if (Math.abs(total - objetivo) < 0.02) return { cobros: conMonto.map(x => x.c), exacto: true };
    if (conMonto.length <= 1 || conMonto.length > 10) return { cobros, exacto: false };
    for (let mask = 1; mask < (1 << conMonto.length); mask++) {
      let suma = 0;
      for (let i = 0; i < conMonto.length; i++) if (mask & (1 << i)) suma += conMonto[i].monto;
      if (Math.abs(suma - objetivo) < 0.02) return { cobros: conMonto.filter((_, i) => mask & (1 << i)).map(x => x.c), exacto: true };
    }
    return { cobros, exacto: false }; // ninguna combinación explica el monto: comportamiento previo
  };

  const porAsignar = [];
  for (const [uuid, doctos] of doctosPorUuid.entries()) {
    const fechaPago = fechaPagoPorUuid.get(uuid);
    const diaPago = _diaMx(fechaPago);
    for (const d of doctos) {
      const ventas = ventasDe(d).map(v => `${v.serie}|${v.folio}`);
      // Solo el SF usado el MISMO día del Pago (mismo filtro que el desglose
      // de abajo) — antes se sumaba el de cualquier fecha. Agrupado por la
      // venta que GENERÓ el saldo (`serieVenta/folioVenta` del uso = origen):
      // el concepto del SF lleva esa venta, mismo criterio que Ingreso
      // (2026-09-24) y que el ejemplo del usuario.
      const usos = ventas.flatMap(k => saldosFavorUsadosPorVenta.get(k) ?? [])
        .filter(u => !diaPago || _diferenciaDiasMx(u.fecha, diaPago) === 0);
      const porOrigen = new Map();
      for (const u of usos) {
        const monto = Math.abs(Number(u.montoUsado)) || 0;
        if (monto <= 0) continue;
        const origen = [u.serieVenta, u.folioVenta].filter(Boolean).join('-')
          || [u.serieOrigen, u.folioOrigen].filter(Boolean).join('-');
        porOrigen.set(origen, (porOrigen.get(origen) ?? 0) + monto);
      }
      const sf = [...porOrigen.values()].reduce((a, b) => a + b, 0);
      if (sf > 0) {
        d.montoSF = Math.round(sf * 100) / 100;
        d.sfOrigenes = [...porOrigen.entries()].map(([origen, monto]) => ({ origen, monto: Math.round(monto * 100) / 100 }));
      }
      porAsignar.push({ d, ventas, fechaPago, objetivo: Math.round((d.monto - (d.montoSF || 0)) * 100) / 100 });
    }
  }
  // Primero los complementos que tienen cobros que cuadran exacto, después el
  // resto con lo que sobre (2026-12-09, AUTOOBRA A0-261204346, Cobranza 8-dic:
  // complementos A0-261205211 $250.12 y A0-261205210 $4,792.70 de la misma
  // factura; Kore solo tiene el cobro de $4,792.70. El de $250.12 iba primero,
  // no cuadraba y tomaba ese cobro → banco $4,792.70 dos veces).
  const asignar = (p, soloExacto) => {
    const cobrosDisponibles = p.ventas.flatMap(k => cobrosCrudosPorFactura.get(k) ?? []).filter(c => !cobrosYaAsignados.has(c));
    const { cobros: cobrosDelPago, exacto } = elegirCobrosDelPago(cobrosDisponibles, p.objetivo, p.fechaPago);
    if (soloExacto && !exacto) return false;
    if (exacto) cobrosDelPago.forEach(c => cobrosYaAsignados.add(c));
    p.d.desglosePagoReal = extraerFormasPagoDelDia(cobrosDelPago, p.fechaPago);
    return true;
  };
  const pendientesDesglose = porAsignar.filter(p => !asignar(p, true));
  for (const p of pendientesDesglose) asignar(p, false);

  return { doctosPorUuid };
}

// Cobro hecho en la caja de una sucursal que no es CEDIS (2026-10-05, pólizas
// manuales del usuario 19-29/sep): el Cargo va con el centro de la sucursal
// donde se cobró, según cómo se mueve ese dinero:
//   - efectivo en Puerto (O0): se deposita → 1102011001 "EFECTIVO-COS" (centro
//     120; antes "DEP. PTO", el usuario pidió EFECTIVO-COS el 2026-10-06)
//   - efectivo en otra caja (C0, F0…): "EFECTIVO-COS" en Caja aquí; desde
//     2026-10-14 `_efectivoABanco` lo pasa a 1102011001 como todo el efectivo
//   - tarjeta: 1101010001 "TARJETA DE CREDITO"/"TARJETA DE DEBITO"
const ETIQUETA_DEPOSITO_POR_CAJA = { O0: 'EFECTIVO-COS' };
const CODIGO_CUENTA_BANCO_DEPOSITO_CAJA = '1102011001';
const CODIGO_CUENTA_CAJA_GENERAL        = '1101010001';
const ETIQUETA_EFECTIVO_OTRA_CAJA       = 'EFECTIVO-COS';
const ETIQUETA_TARJETA = { '04': 'TARJETA DE CREDITO', '28': 'TARJETA DE DEBITO' };
function _cargoCobroOtraCaja(fp, cuentaMap, ccBySerieMap) {
  const caja = fp.claveCentro;
  if (!caja || caja === fichaEfectivoSvc.CAJA_COBRANZA_CEDIS) return null;
  const ccCaja = ccBySerieMap?.[caja] ?? null;
  const centro = ccCaja ? { _centroCostoFijo: ccCaja } : {};
  if (fp.claveSat === '01') {
    const etiquetaDeposito = ETIQUETA_DEPOSITO_POR_CAJA[caja];
    if (etiquetaDeposito && cuentaMap[CODIGO_CUENTA_BANCO_DEPOSITO_CAJA]) {
      return { cuentaId: cuentaMap[CODIGO_CUENTA_BANCO_DEPOSITO_CAJA], serie: etiquetaDeposito, ...centro };
    }
    return { serie: ETIQUETA_EFECTIVO_OTRA_CAJA, ...centro };
  }
  if (ETIQUETA_TARJETA[fp.claveSat] && cuentaMap[CODIGO_CUENTA_CAJA_GENERAL]) {
    return { cuentaId: cuentaMap[CODIGO_CUENTA_CAJA_GENERAL], serie: ETIQUETA_TARJETA[fp.claveSat], ...centro };
  }
  return null;
}

// Todo el efectivo de Cobranza va a BBVA 1102011001 (2026-10-14, pedido del
// usuario, póliza 1247 del 13-oct): el de la caja A0 que no se pudo cuadrar
// con una ficha (o sin ficha capturada aún), el de cada sucursal ("EFECTIVO
// 111") y el EFECTIVO-COS de cualquier caja — antes se quedaban en Caja
// 1101010003 y solo Puerto iba a BBVA. Muta `movs`.
function _efectivoABanco(movs, cuentaMap) {
  const idCaja = cuentaMap[CODIGO_CUENTA_CAJA];
  const idBanco = cuentaMap[CODIGO_CUENTA_BANCO_DEPOSITO_CAJA];
  if (!idCaja || !idBanco) return;
  for (const m of movs) {
    // Con desglose real solo el efectivo (una tarjeta puede caer en la cuenta
    // de la regla, que para Reg 7A es esta misma Caja).
    const esEfectivo = m._formaPagoReal == null || m._formaPagoReal === '01';
    if (m.cuentaId === idCaja && Number(m.debe) > 0 && esEfectivo) m.cuentaId = idBanco;
  }
}

/**
 * Convierte un CFDI tipo P (Complemento de Pago) en sus movimientos
 * contables — equivalente independiente de `cfdiToMovimientos` (cfdi-mapping.
 * service.js) pero SOLO para Pagos: sin las ramas de Ingreso/Egreso (NC,
 * anticipo Reg 22C completo, aplicación de saldo a nueva venta, tasa mixta
 * genérica, desglose real por ticket de Factura Global) que no aplican aquí.
 *
 * `context.doctosPago` (ver `_prefetchDoctosPago`) es lo único que este
 * generador inyecta — cuando viene poblado, arma un asiento completo POR
 * FACTURA liquidada (`esSplitPagoPorFactura`); si no, cae al camino genérico
 * (un solo Cargo + IVA + Abono para todo el Pago).
 */
function cfdiToMovimientosCobranza(cfdi, rule, cuentaMap, context = {}) {
  const cpTotales = cfdi.complementoPago?.totales;
  const cpPagos   = cfdi.complementoPago?.pagos ?? [];

  const total = cpTotales
    ? Number(cpTotales.montoTotalPagos || 0)
    : cpPagos.length > 0
      ? cpPagos.reduce((s, p) => s + Number(p.monto || 0), 0)
      : Number(cfdi.total || 0); // fallback: Descarga Metadata sin complemento

  const iva = cpTotales
    ? Number(cpTotales.totalTrasladosImpuestoIVA16 || 0) + Number(cpTotales.totalTrasladosImpuestoIVA8 || 0)
    : cpPagos.reduce((sum, pago) => sum + (pago.doctosRelacionados ?? []).reduce((s2, dr) =>
        s2 + (dr.trasladosDR ?? [])
          .filter(t => (t.impuesto || t.Impuesto || '') === '002' && Number(t.tasaOCuota ?? t.TasaOCuota ?? 0) > 0)
          .reduce((s3, t) => s3 + Number(t.importe || t.importeDR || t.ImporteDR || 0), 0)
      , 0), 0);

  const ivaRet = Number(cpTotales?.totalRetencionesImpuestoIVA || 0);
  const isrRet = Number(cpTotales?.totalRetencionesImpuestoISR || 0);

  const rfcTercero = cfdi.emisor?.rfc === cfdi.receptor?.rfc ? null : cfdi.receptor?.rfc;

  const descRaw = cfdi.conceptos?.[0]?.descripcion || cfdi.conceptos?.[0]?.Descripcion || '';
  const marcadorAjuste = _referenciaDocRelacionado(cfdi.documentosRelacionados, cfdi.serie);
  const concepto = marcadorAjuste ?? (descRaw.trim() ? descRaw.trim().slice(0, 200) : `CFDI P ${cfdi.uuid?.slice(0, 8)}`);
  const centroCosto = rule?.centroCosto ?? '';
  const ventaFecha  = cfdi.fecha ? new Date(cfdi.fecha).toISOString().slice(0, 10) : null;
  const serieCfdi   = [cfdi.serie, cfdi.folio].filter(Boolean).join('-').slice(0, 25) || null;

  if (!rule) {
    return {
      movs: [
        { cuentaId: null, concepto, centroCosto: '', debe: total, haber: 0,     cfdiUuid: cfdi.uuid, rfcTercero, _sinRegla: true },
        { cuentaId: null, concepto, centroCosto: '', debe: 0,     haber: total, cfdiUuid: cfdi.uuid, rfcTercero, _sinRegla: true },
      ],
      pendientesCruzados: [],
    };
  }

  const movs = [];

  // Anticipo aplicado vía Pago (rarísimo — ninguna regla real de Cobranza lo
  // usa hasta donde se ha confirmado, pero se soporta por si acaso: si la
  // regla trae `cuentaIvaAnticipo`, el swap de IVA se hace igual que en
  // Ingreso, y el split por factura se desactiva, como en el motor original).
  const esAnticipo = !!(rule.cuentaIvaAnticipo && iva > 0);

  // montoCargo/montoAbono para Pago SIEMPRE son estas dos fórmulas — sin
  // importar esAnticipo, ver `cfdiToMovimientos` (cfdi-mapping.service.js):
  // ambas ramas del `if(esAnticipo)` colapsan al mismo valor cuando esPago.
  const montoCargo = total;
  const montoAbono = total - ivaRet - isrRet;

  const esSplitPagoPorFactura = !esAnticipo && rule.tasaIva !== 'mixto'
    && Array.isArray(context.doctosPago) && context.doctosPago.length > 0;

  // Columna H de las líneas que NO van por factura (IVA cobrado, 0% de tasa
  // mixta, retenciones, Cargo/Abono del Pago completo): "cliente / ticket(s)"
  // como en el split por factura (2026-10-19, pedido del usuario: FRIDA SOFIA
  // FERRER ORTEGA, regla mixto, salía "IVA cobrado - Pago" / "Pago (0%)" y
  // debía ser "FRIDA SOFIA FERRER ORTEGA / A0-261001422"). Factura sin ticket
  // conocido → su serie-folio; sin doctosPago → serie-folio del propio Pago.
  const refsPago = Array.isArray(context.doctosPago) && context.doctosPago.length > 0
    ? [...new Set(context.doctosPago.flatMap(d => (d.tickets?.length ? d.tickets : [`${d.serie}-${d.folio}`])))]
    : [serieCfdi];
  const conceptoPago = [cfdi.receptor?.nombre ?? '', ...refsPago].filter(Boolean).join(' / ').slice(0, 500) || concepto;

  if (esAnticipo) {
    movs.push({ cuentaId: cuentaMap[rule.cuentaIvaAnticipo] ?? null, concepto: conceptoPago, centroCosto, ventaFecha, serie: serieCfdi, debe: iva, haber: 0, cfdiUuid: cfdi.uuid, rfcTercero });
    if (rule.cuentaIva) {
      movs.push({ cuentaId: cuentaMap[rule.cuentaIva] ?? null, concepto: conceptoPago, centroCosto, ventaFecha, serie: serieCfdi, debe: 0, haber: iva, cfdiUuid: cfdi.uuid, rfcTercero });
    }
  }

  // Motor de tasa mixta (16%/0%) para Cobranza — divide el Abono de CxC entre
  // ambas tasas usando los totales del propio Complemento de Pago. Solo
  // aplica cuando NO se hace split por factura (esSplitPagoPorFactura ya
  // excluye tasaIva='mixto' arriba, igual que en el motor original).
  let montoAbonoFinal = montoAbono;
  if (rule.tasaIva === 'mixto' && rule.cuentaAbono2 && cpTotales) {
    const base16CP = Number(cpTotales.totalTrasladosBaseIVA16 || 0);
    const iva16CP  = Number(cpTotales.totalTrasladosImpuestoIVA16 || 0);
    const monto16  = parseFloat((base16CP + iva16CP).toFixed(2));
    const monto0   = parseFloat((montoAbonoFinal - monto16).toFixed(2));
    if (monto0 > 0.01) {
      montoAbonoFinal = monto16;
      movs.push({ cuentaId: cuentaMap[rule.cuentaAbono2] ?? null, concepto: conceptoPago, centroCosto, ventaFecha, serie: serieCfdi, debe: 0, haber: monto0, cfdiUuid: cfdi.uuid, rfcTercero });
    }
  }

  // IVA cobrado sin split por factura (fallback cuando no hay doctosPago).
  if (!esAnticipo && iva > 0 && rule.cuentaIvaPPD && rule.cuentaIva && !esSplitPagoPorFactura) {
    movs.push({ cuentaId: cuentaMap[rule.cuentaIvaPPD] ?? null, concepto: conceptoPago, centroCosto, ventaFecha, serie: serieCfdi, debe: iva, haber: 0, cfdiUuid: cfdi.uuid, rfcTercero });
    movs.push({ cuentaId: cuentaMap[rule.cuentaIva] ?? null, concepto: conceptoPago, centroCosto, ventaFecha, serie: serieCfdi, debe: 0, haber: iva, cfdiUuid: cfdi.uuid, rfcTercero });
  }

  if (rule.cuentaIvaRetenido && ivaRet > 0) {
    movs.push({ cuentaId: cuentaMap[rule.cuentaIvaRetenido] ?? null, concepto: conceptoPago, centroCosto, ventaFecha, serie: serieCfdi, debe: 0, haber: ivaRet, cfdiUuid: cfdi.uuid, rfcTercero });
  }
  if (rule.cuentaIsrRetenido && isrRet > 0) {
    movs.push({ cuentaId: cuentaMap[rule.cuentaIsrRetenido] ?? null, concepto: conceptoPago, centroCosto, ventaFecha, serie: serieCfdi, debe: 0, haber: isrRet, cfdiUuid: cfdi.uuid, rfcTercero });
  }

  const pendientesCruzados = [];
  if (esSplitPagoPorFactura) {
    const nombreCliente  = cfdi.receptor?.nombre ?? 'CLIENTE NO IDENTIFICADO';
    const totalDoctos    = context.doctosPago.reduce((s, d) => s + d.monto, 0);
    const aplicaIvaCobrado = iva > 0 && rule.cuentaIvaPPD && rule.cuentaIva;
    let acumuladoCargo = 0;
    let acumuladoAbono = 0;
    context.doctosPago.forEach((d, idx) => {
      const esUltimo = idx === context.doctosPago.length - 1;
      const share = totalDoctos > 0 ? d.monto / totalDoctos : 1 / context.doctosPago.length;
      // Columna H = "cliente / ticket(s)" y columna C = la factura (2026-09-29,
      // ver `_prefetchDoctosPago`); sin ticket conocido, la factura como antes.
      const serieFolioFactura = `${d.serie}-${d.folio}`;
      const conceptoFactura = [nombreCliente, ...(d.tickets?.length ? d.tickets : [serieFolioFactura])].filter(Boolean).join(' / ').slice(0, 500);
      // `facturaUuid` (uuid real de la factura, ver `_prefetchDoctosPago`) viaja
      // en cada línea de esta factura para que el export (poliza.service.js,
      // `anotarCargosPorFacturaSinAgrupar`) pueda cruzar el depósito bancario
      // real por el uuid correcto en vez del uuid del Pago (`cfdiUuid`).
      const baseFactura = { concepto: conceptoFactura, centroCosto, ventaFecha, serie: serieFolioFactura.slice(0, 25), cfdiUuid: cfdi.uuid, facturaUuid: d.idDocumento ?? null, rfcTercero };

      // Cobro de otra sucursal (2026-09-01): la factura que este Pago liquida
      // puede haber sido emitida por una sucursal DISTINTA a la que procesó
      // el cobro (`context.ccActual`, resuelta por la serie del propio Pago
      // en `_procesarCobranza`) — mismo problema que ya resuelve Ingreso para
      // ventas, pero aquí a nivel factura liquidada, no ticket. Cuando hay
      // cruce: el Cargo real (banco/efectivo/SF) se queda en ESTA póliza (el
      // dinero sí entró aquí), pero el cierre de la CxC (Abono Clientes + IVA
      // reclasificado) NO — esa es responsabilidad de la sucursal vendedora,
      // así que se reemplaza por un Abono a la cuenta puente (2103040001) y
      // se encola en `pendientesCruzados` para que `_procesarCobranza` lo
      // guarde en CobroSucursalPendienteCobranza; la vendedora lo consume al
      // generar su propia póliza.
      // Póliza única del día con TODAS las sucursales (`context.porSucursal`
      // false, la forma normal desde oct-2026): no hay otra póliza que vaya a
      // cerrar la CxC, así que la factura de otra sucursal cierra aquí igual
      // que una propia (IVA + Clientes), solo con el centro de costo de la
      // vendedora (caso real QUELONIA 15-oct, Pago E0-261000191 con facturas
      // I0 de Promotoria que se quedaban en el puente).
      const ccVendedora = context.ccBySerieMap?.[d.serie] ?? null;
      const deOtraSucursal = !!(ccVendedora && context.ccActual && String(ccVendedora.id) !== String(context.ccActual.id));
      const esCruzada = deOtraSucursal && context.porSucursal !== false;
      const centroFactura = deOtraSucursal && !esCruzada ? { _centroCostoFijo: ccVendedora } : {};

      // 1. Cargo (+SF si esta factura se pagó con saldo a favor).
      const montoLineaCargo = esUltimo
        ? parseFloat((montoCargo - acumuladoCargo).toFixed(2))
        : parseFloat((montoCargo * share).toFixed(2));
      acumuladoCargo += montoLineaCargo;
      if (montoLineaCargo > 0) {
        const montoSFLinea = cuentaMap[CODIGO_CUENTA_SALDO_FAVOR] && cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR]
          ? Math.min(Number(d.montoSF) || 0, montoLineaCargo)
          : 0;
        let restanteLinea = montoLineaCargo;
        if (montoSFLinea > 0) {
          // Un par de renglones POR venta que generó el saldo: columna C "SF"
          // y columna H "cliente / venta origen" (2026-09-29, ejemplo del
          // usuario: "2103090001 | SF | 90.29 | JONATAN JUAREZ MENDOZA /
          // I0-260700186"). Sin origen conocido, un solo par como antes.
          const origenes = d.sfOrigenes?.length ? d.sfOrigenes : [{ origen: null, monto: montoSFLinea }];
          const totalOrigenes = origenes.reduce((a, o) => a + o.monto, 0) || montoSFLinea;
          let acumuladoSF = 0;
          origenes.forEach((o, iO) => {
            const montoO = iO === origenes.length - 1
              ? parseFloat((montoSFLinea - acumuladoSF).toFixed(2))
              : Math.round(montoSFLinea * (o.monto / totalOrigenes) * 100) / 100;
            acumuladoSF += montoO;
            if (montoO <= 0) return;
            const subtotalSF = Math.round((montoO / (1 + TASA_IVA_SALDO_FAVOR)) * 100) / 100;
            const ivaSF      = Math.round((montoO - subtotalSF) * 100) / 100;
            const baseSF = o.origen
              ? { ...baseFactura, serie: 'SF', concepto: [nombreCliente, o.origen].filter(Boolean).join(' / ') }
              : baseFactura;
            movs.push({ ...baseSF, cuentaId: cuentaMap[CODIGO_CUENTA_SALDO_FAVOR],    debe: subtotalSF, haber: 0, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'SF' });
            movs.push({ ...baseSF, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR], debe: ivaSF,      haber: 0, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'SF' });
          });
          restanteLinea = parseFloat((restanteLinea - montoSFLinea).toFixed(2));
        }
        // Cobro de un mes anterior al del complemento — ver
        // `CODIGO_CUENTA_DEPOSITOS_NO_IDENTIFICADOS`. Fechas del SAT: hora
        // local guardada como UTC, así que el mes sale directo del ISO.
        const mesDe = f => (f ? new Date(f).toISOString().slice(0, 7) : null);
        const mesCobro = mesDe(d.fechaPagoReal);
        const mesComplemento = mesDe(cfdi.fecha);
        const esNoIdentificado = restanteLinea > 0 && mesCobro && mesComplemento && mesCobro < mesComplemento
          && !!cuentaMap[CODIGO_CUENTA_DEPOSITOS_NO_IDENTIFICADOS] && !!cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR];
        // Split del Cargo por forma de pago REAL — ver `_prefetchDoctosPago`.
        // Efectivo real → Caja; cualquier otra → la cuenta genérica de la
        // regla (la consolidación por depósito real/sucursal ocurre después,
        // en poliza.service.js). Sin desglose: una sola línea, sin adivinar.
        const desgloseFactura = Array.isArray(d.desglosePagoReal) ? d.desglosePagoReal : [];
        const puedeSplitReal = desgloseFactura.length > 0 && !!cuentaMap[CODIGO_CUENTA_CAJA] && !!cuentaMap[CODIGO_CUENTA_BANCOS];
        const cargoReal = (fp, montoLinea) => {
          const esEfectivo = fp.claveSat === '01';
          const otraCaja = _cargoCobroOtraCaja(fp, cuentaMap, context.ccBySerieMap);
          movs.push({
            ...baseFactura,
            cuentaId: esEfectivo ? cuentaMap[CODIGO_CUENTA_CAJA] : (cuentaMap[rule.cuentaCargo] ?? null),
            debe: montoLinea, haber: 0, _esCargoPrincipal: true,
            _formaPagoReal: fp.claveSat ?? null,
            _claveCentroCobro: fp.claveCentro ?? null, _grupoPago: fp.grupoPago ?? null,
            ...(otraCaja ?? {}),
          });
        };
        if (esNoIdentificado) {
          // El EFECTIVO cobrado en caja el día del complemento nunca es un
          // depósito no identificado: entró ese día, aunque Kore ponga en
          // FechaPago una "fecha real de pago" del mes anterior (2026-11-11,
          // JOSE MANUEL SANTIAGO OLIVERA: cobro múltiple en efectivo 03-nov de
          // A0-261005361/5399/5362, FechaPago 31-oct → salía Cargo NI y el
          // efectivo del día quedaba corto $6,498.00). Va a Caja (y de ahí al
          // efectivo del día, `_efectivoABanco`); solo lo demás (transferencia,
          // depósito, tarjeta) sigue contra Depósitos No Identificados.
          // Ojo: "DEPÓSITO EN EFECTIVO" / "DEP. EFECTIVO" también viene con
          // claveSat '01', pero es dinero depositado en el banco (puede ser del
          // mes anterior y reportado después) → ese SÍ sigue la regla NI.
          // Regla del usuario (2026-11-12): en efectivo, el NI solo aplica a
          // depósitos/transferencias hechos el mes pasado y cobrados después.
          let restanteNI = restanteLinea;
          if (puedeSplitReal) {
            for (const fp of desgloseFactura) {
              if (fp.claveSat !== '01' || /\bdep(\.|[oó]sito)?\s*(en\s*)?efectivo/i.test(fp.nombre ?? '')) continue;
              const montoEf = Math.min(Math.round((Number(fp.monto) || 0) * 100) / 100, restanteNI);
              if (montoEf <= 0) continue;
              cargoReal(fp, montoEf);
              restanteNI = parseFloat((restanteNI - montoEf).toFixed(2));
            }
          }
          // IVA real de esta factura (proporcional si parte se pagó con SF o en
          // efectivo); sin él, 16% del cobro.
          const ivaDocto = Number(d.ivaDoc) || 0;
          const ivaNI = ivaDocto > 0
            ? Math.min(Math.round(ivaDocto * (restanteNI / montoLineaCargo) * 100) / 100, restanteNI)
            : Math.round((restanteNI - restanteNI / (1 + TASA_IVA_SALDO_FAVOR)) * 100) / 100;
          const subtotalNI = parseFloat((restanteNI - ivaNI).toFixed(2));
          const baseNI = { ...baseFactura, haber: 0, reglaNombre: REGLA_NO_IDENTIFICADO, _preservarRegla: true };
          if (subtotalNI > 0) movs.push({ ...baseNI, cuentaId: cuentaMap[CODIGO_CUENTA_DEPOSITOS_NO_IDENTIFICADOS], debe: subtotalNI, _esSubtotalNI: true });
          if (ivaNI > 0)      movs.push({ ...baseNI, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR],            debe: ivaNI });
        } else if (restanteLinea > 0) {
          if (puedeSplitReal) {
            // Nunca más que lo que paga este complemento: si los cobros de Kore
            // que le tocaron suman de más (no hubo combinación exacta), el
            // cargo se corta en su monto — antes salía el cobro completo y la
            // póliza quedaba descuadrada (AUTOOBRA A0-261204346, 8-dic).
            let porCargar = restanteLinea;
            desgloseFactura.forEach(fp => {
              const montoLinea = Math.min(Math.round((Number(fp.monto) || 0) * 100) / 100, porCargar);
              if (montoLinea <= 0) return;
              cargoReal(fp, montoLinea);
              porCargar = parseFloat((porCargar - montoLinea).toFixed(2));
            });
          } else {
            movs.push({ ...baseFactura, cuentaId: cuentaMap[rule.cuentaCargo] ?? null, debe: restanteLinea, haber: 0, _esCargoPrincipal: true });
          }
        }
      }

      const ivaFactura = Number(d.ivaDoc) || 0;

      // Se calcula SIEMPRE (cruzada o no) para que `acumuladoAbono` — y por
      // tanto el residuo de la última factura — quede correcto sin importar
      // si esta línea en particular termina como Abono local o como
      // pendiente cruzado (ver debajo).
      const montoLineaAbono = esUltimo
        ? parseFloat((montoAbonoFinal - acumuladoAbono).toFixed(2))
        : parseFloat((montoAbonoFinal * share).toFixed(2));
      acumuladoAbono += montoLineaAbono;

      if (esCruzada) {
        // Cierra LOCALMENTE contra el puente (por el monto completo de esta
        // factura: incluye tanto la porción de SF como la de banco/efectivo
        // ya cargadas arriba) en vez del Abono a Clientes normal.
        if (montoLineaCargo > 0) {
          movs.push({ ...baseFactura, cuentaId: cuentaMap[CODIGO_CUENTA_PUENTE_SUCURSALES] ?? null, debe: 0, haber: montoLineaCargo, tipoOrigen: 'Cobro Sucursal', reglaNombre: 'COS-COBRANZA' });
        }
        pendientesCruzados.push({
          centroCostoIdDestino: ccVendedora.id,
          centroCostoIdOrigen:  context.ccActual?.id ?? null,
          serieFolioFactura:    `${d.serie}-${d.folio}`,
          nombreCliente,
          montoSubtotal:        parseFloat((montoLineaCargo - ivaFactura).toFixed(2)),
          montoIva:             ivaFactura,
          fechaCobro:           cfdi.fecha ?? null,
          cfdiUuidPago:         cfdi.uuid,
          folioOrigen:          `${cfdi.uuid}|${d.serie}|${d.folio}`,
        });
      } else {
        // 2. IVA cobrado (swap cuentaIvaPPD → cuentaIva) — IVA real de ESTA factura.
        if (aplicaIvaCobrado && ivaFactura > 0) {
          movs.push({ ...baseFactura, ...centroFactura, cuentaId: cuentaMap[rule.cuentaIvaPPD] ?? null, debe: ivaFactura, haber: 0 });
          movs.push({ ...baseFactura, ...centroFactura, cuentaId: cuentaMap[rule.cuentaIva]    ?? null, debe: 0, haber: ivaFactura });
        }

        // 3. Abono que cierra la CxC de esta factura.
        if (montoLineaAbono > 0) {
          movs.push({ ...baseFactura, ...centroFactura, cuentaId: cuentaMap[rule.cuentaAbono] ?? null, debe: 0, haber: montoLineaAbono });
        }
      }
    });
  } else {
    // Sin doctosPago (CFDI sin detalle de complemento, ej. Descarga Metadata):
    // una sola línea de Cargo + una sola línea de Abono para todo el Pago.
    // Concepto "cliente / serie-folio" (2026-09-21, pedido explícito del
    // usuario, columna H del export) — mismo criterio que el camino con
    // doctosPago (`conceptoFactura` arriba), usando el serie-folio del propio
    // Pago porque aquí no hay detalle de factura individual que mostrar.
    // En el complemento del SAT la forma de pago viene en `pagos[].formaDePagoP`,
    // no en el encabezado (2026-09-29: Pagos con regla "mixto" en efectivo
    // caían a Bancos por identificar en vez de Caja).
    const esEfectivoCfdi = (cfdi.formaPago ?? cfdi.complementoPago?.pagos?.[0]?.formaDePagoP ?? '') === '01';
    const cuentaCargoFallback = (esEfectivoCfdi ? cuentaMap[CODIGO_CUENTA_CAJA] : cuentaMap[CODIGO_CUENTA_BANCOS]) ?? cuentaMap[rule.cuentaCargo] ?? null;
    // Uuid de la FACTURA que liquida el Pago (2026-11-11, caso IRAN MARINO
    // SAGUILAN VASQUEZ, Pago A0-261101641, regla 7B-mixto): el export cruza el
    // depósito real por `facturaUuid` (bank_movements.erpLinks.folioFiscal es
    // el de la factura, no el del Pago) — sin él, un Pago de regla mixta se
    // quedaba en "Bancos por identificar" aunque su depósito (BBVA 057027)
    // estuviera identificado. Solo con UNA factura: con varias no hay un solo
    // depósito al cual atribuir este renglón agregado.
    const facturasDelPago = [...new Set((context.doctosPago ?? []).map(d => d.idDocumento).filter(Boolean))];
    const facturaUuidUnica = facturasDelPago.length === 1 ? facturasDelPago[0] : null;
    movs.push({ cuentaId: cuentaCargoFallback, concepto: conceptoPago, centroCosto, ventaFecha, serie: serieCfdi, debe: montoCargo, haber: 0, cfdiUuid: cfdi.uuid, rfcTercero, _esCargoPrincipal: true, ...(facturaUuidUnica ? { facturaUuid: facturaUuidUnica } : {}) });
    movs.push({ cuentaId: cuentaMap[rule.cuentaAbono] ?? null, concepto: conceptoPago, centroCosto, ventaFecha, serie: serieCfdi, debe: 0, haber: montoAbonoFinal, cfdiUuid: cfdi.uuid, rfcTercero });
  }

  if (!esSplitPagoPorFactura) {
    movs.sort((a, b) => ((a.debe || 0) > 0 ? 0 : 1) - ((b.debe || 0) > 0 ? 0 : 1));
  }

  const _sumDebe  = movs.reduce((s, m) => s + (m.debe  || 0), 0);
  const _sumHaber = movs.reduce((s, m) => s + (m.haber || 0), 0);
  if (Math.abs(_sumDebe - _sumHaber) > 0.01) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn(`[cfdiToMovimientosCobranza] ASIENTO DESBALANCEADO uuid=${cfdi.uuid} regla="${rule?.nombre}" `
      + `debe=${_sumDebe.toFixed(2)} haber=${_sumHaber.toFixed(2)} diff=${(_sumDebe - _sumHaber).toFixed(2)}`);
    movs.forEach(m => { m._desbalanceado = true; });
  }

  const satMeta = {
    tipoComprobante: 'P',
    metodoPago:      cfdi.metodoPago ?? null,
    formaPago:       cfdi.formaPago ?? cfdi.complementoPago?.pagos?.[0]?.formaDePagoP ?? null,
    folio:           cfdi.folio ?? null,
    rfcEmisor:       cfdi.emisor?.rfc ?? null,
    rfcReceptor:     cfdi.receptor?.rfc ?? null,
    reglaId:         rule?.id ?? null,
    reglaNombre:     rule?.nombre ?? null,
    tipoOrigen:      cfdi.tipoOrigen ?? 'Pago',
  };

  return {
    movs: movs.map(m => ({
      ...m,
      ...satMeta,
      ...(m._formaPagoReal != null ? { formaPago: m._formaPagoReal } : {}),
      ...((m.tipoOrigen === TIPO_ORIGEN_CARGO_ESPECIAL || m.tipoOrigen === 'Cobro Sucursal')
        ? { tipoOrigen: m.tipoOrigen, reglaNombre: m.reglaNombre } : {}),
      ...(m._preservarRegla ? { reglaNombre: m.reglaNombre } : {}),
    })),
    pendientesCruzados,
  };
}

/**
 * Concepto del encabezado de la póliza de Cobranza — "Ingresos por Cobranza
 * del Día: DD/MM/YYYY" (o rango/mes completo), independiente del de Ingreso
 * (`_construirConceptoIngresoBase`, que dice "Ventas").
 */
function _construirConceptoCobranza({ fechaInicio, fechaFin, ejercicio, periodo }) {
  let rango;
  if (fechaInicio && fechaFin && fechaInicio !== fechaFin) {
    rango = `Día: ${_fmtDMY(fechaInicio)} al ${_fmtDMY(fechaFin)}`;
  } else if (fechaInicio) {
    rango = `Día: ${_fmtDMY(fechaInicio)}`;
  } else {
    const ultimoDia = new Date(Date.UTC(Number(ejercicio), Number(periodo), 0)).toISOString().slice(0, 10);
    rango = `Día: ${_fmtDMY(`${ejercicio}-${String(periodo).padStart(2, '0')}-01`)} al ${_fmtDMY(ultimoDia)}`;
  }
  return `Ingresos por Cobranza del ${rango}`;
}

/**
 * Núcleo compartido entre `generarPropuestaCobranza` y `generarYGuardarCobranza`
 * — busca los CFDIs tipo P sin póliza, arma sus movimientos y devuelve todo
 * lo necesario para previsualizar o persistir, sin escribir nada en BD.
 */
async function _procesarCobranza({ rfc, ejercicio, periodo, centroCostoId, fechaInicio, fechaFin, formaPagoFiltro }) {
  // 1. UUIDs ya contabilizados.
  const yaContabilizados = await PolizaMovimiento.findAll({
    where: { cfdiUuid: { [Op.ne]: null } },
    attributes: ['cfdiUuid'],
    include: [{ model: Poliza, as: 'poliza', attributes: [], where: { rfc, estado: { [Op.ne]: 'cancelada' } }, required: true }],
    raw: true,
  });
  const uuidsYaUsados = new Set(yaContabilizados.map(m => m.cfdiUuid));

  // 2. CFDIs tipo P vigentes del periodo.
  const uuidsPorFecha = (fechaInicio && fechaFin)
    ? await require('./cfdi-poliza-generator.service')._uuidsPorFechaEfectiva({ rfc, ejercicio, periodo, tipoCfdi: 'P', fechaInicio, fechaFin })
    : null;
  const filtroBase = {
    'emisor.rfc':      rfc,
    ejercicio:         Number(ejercicio),
    periodo:           Number(periodo),
    tipoDeComprobante: 'P',
    source:            'SAT',
    satStatus:         'Vigente',
    ...(uuidsPorFecha ? { uuid: { $in: [...uuidsPorFecha] } } : {}),
    isActive:          true,
  };
  const cfdis = await CFDI.find(filtroBase)
    .select('uuid tipoDeComprobante metodoPago formaPago fecha folio serie emisor receptor subTotal total descuento impuestos complementoPago conceptos cfdiRelacionados tasaIvaInferida')
    .lean();

  // Cobro revertido en Kore: el ERP ya pidió cancelar su complemento
  // ("Cancelacion Pendiente") pero el SAT aún lo da Vigente — contarlo junto
  // con el cobro que lo reemplaza duplicaba las facturas (2026-10-13, caso real
  // JULIO CESAR MORALES LUIS 8-oct: Pago A0-261003800 efectivo $6,852.18
  // revertido y vuelto a cobrar por transferencia en A0-261003895).
  const ERP_STATUS_CANCELANDO = ['Cancelacion Pendiente', 'Cancelado'];
  const enCancelacionErp = cfdis.length
    ? await CFDI.find({ uuid: { $in: cfdis.map(c => c.uuid) }, source: 'ERP', erpStatus: { $in: ERP_STATUS_CANCELANDO } })
      .select('uuid serie folio total erpStatus').lean()
    : [];
  const uuidsEnCancelacion = new Set(enCancelacionErp.map(c => c.uuid.toUpperCase()));

  const cfdisSinPoliza = cfdis.filter(c =>
    !uuidsYaUsados.has(c.uuid) &&
    !uuidsEnCancelacion.has((c.uuid || '').toUpperCase()) &&
    (!formaPagoFiltro || FORMA_PAGO_A_CATEGORIA[_formaPagoResuelta(c)] === formaPagoFiltro),
  );

  if (cfdis.length === 0) {
    const rango = (fechaInicio && fechaFin)
      ? (fechaInicio === fechaFin ? `el día ${fechaInicio}` : `el rango ${fechaInicio} a ${fechaFin}`)
      : `el periodo ${periodo}/${ejercicio}`;
    throw new BadRequestError(`No se encontró ningún CFDI tipo P para ${rango}`);
  }
  if (cfdisSinPoliza.length === 0) {
    throw new BadRequestError('Todos los CFDIs vigentes del periodo ya tienen póliza registrada');
  }

  // 3. Sustitutos (cancelado+reemplazado, tipoRelacion='04') — excluidos por
  // riesgo de doble conteo, mismo criterio genérico que usa Ingreso.
  const sustitutosEnriquecidos = await _enriquecerSustitutosConPeriodoOriginal(_extraerSustitutos(cfdisSinPoliza));
  const { excluidos: sustitutosClasificados } = _particionarSustitutosPorRiesgo(sustitutosEnriquecidos, { uuidsYaUsados, ejercicio, periodo });
  // Sustitutos del MISMO periodo se contabilizan automático (mismo criterio
  // que Ingreso) — solo se excluyen de verdad los que sustituyen un original
  // de OTRO periodo (o ya contabilizado), donde sí hay riesgo real de doble
  // conteo sin revisión manual.
  const sustitutosMismoPeriodo = sustitutosClasificados.filter(s => s.mismoPeriodo);
  const sustitutosExcluidos    = sustitutosClasificados.filter(s => !s.mismoPeriodo);
  const uuidsSustitutosExcluidos = new Set(sustitutosExcluidos.map(s => s.uuid?.toUpperCase()).filter(Boolean));
  const cfdisFinal = uuidsSustitutosExcluidos.size
    ? cfdisSinPoliza.filter(c => !uuidsSustitutosExcluidos.has(c.uuid?.toUpperCase() ?? ''))
    : cfdisSinPoliza;

  // 4. Centro de costo por serie de facturación + filtro por sucursal.
  const ccBySerieMap = await centrosSvc.resolveBySerieMap();
  const cfdisFiltrado = centroCostoId
    ? cfdisFinal.filter(c => String(ccBySerieMap[c.serie]?.id ?? '') === String(centroCostoId))
    : cfdisFinal;
  if (centroCostoId && cfdisFiltrado.length === 0) {
    throw new BadRequestError('No hay CFDIs de Cobranza sin póliza para la sucursal seleccionada en este periodo.');
  }
  const serieDelCentro = centroCostoId
    ? Object.entries(ccBySerieMap).find(([, cc]) => String(cc.id) === String(centroCostoId))?.[0]
    : null;

  // 5. Reglas + cuentas necesarias.
  const rules = await _getRulesActive();
  const cfdiConRegla = cfdisFiltrado.map(cfdi => ({ cfdi, rule: mappingSvc.findRuleInList(cfdi, rules) }));

  const codigosNecesarios = [...new Set(
    cfdiConRegla
      .filter(({ rule }) => rule)
      .flatMap(({ rule: r }) => [r.cuentaCargo, r.cuentaAbono, r.cuentaAbono2, r.cuentaIva, r.cuentaIvaPPD, r.cuentaIvaRetenido, r.cuentaIsrRetenido, r.cuentaIvaAnticipo].filter(Boolean))
      .concat([
        CODIGO_CUENTA_CAJA, CODIGO_CUENTA_BANCOS, CODIGO_CUENTA_SALDO_FAVOR, CODIGO_CUENTA_IVA_SALDO_FAVOR,
        CODIGO_CUENTA_PUENTE_SUCURSALES, CODIGO_CUENTA_IVA_POR_TRASLADAR, CODIGO_CUENTA_IVA_TRASLADADO, CODIGO_CUENTA_CLIENTES,
        CODIGO_CUENTA_DEPOSITOS_NO_IDENTIFICADOS, CODIGO_CUENTA_BANCO_DEPOSITO_CAJA, CODIGO_CUENTA_CAJA_GENERAL,
        CODIGO_CUENTA_ANTICIPOS_CLIENTES,
      ]),
  )];
  const cuentasRows = codigosNecesarios.length
    ? await AccountPlan.findAll({ where: { codigo: { [Op.in]: codigosNecesarios } }, attributes: ['id', 'codigo'], raw: true })
    : [];
  const cuentaMap = Object.fromEntries(cuentasRows.map(c => [c.codigo, c.id]));

  // 6. Desglose real de cobro por factura liquidada.
  const { doctosPorUuid } = await _prefetchDoctosPago(cfdiConRegla, rfc);

  // 7. Generar movimientos.
  const todosLosMovimientos = [];
  let sinRegla = 0;
  const advertencias = [];
  const ruleUsageCount = new Map();
  const muestrasSinRegla = [];
  const pendientesCruzadosParaEncolar = [];

  for (const { cfdi, rule } of cfdiConRegla) {
    if (!rule) {
      sinRegla++;
      if (muestrasSinRegla.length < 5) {
        muestrasSinRegla.push({ uuid: cfdi.uuid?.slice(0, 8), tipo: cfdi.tipoDeComprobante, metodo: cfdi.metodoPago, forma: cfdi.formaPago, emisor: cfdi.emisor?.rfc });
      }
      continue;
    }
    // Sucursal COBRADORA (dueña de la serie del propio Pago) — se resuelve
    // ANTES de armar los movimientos para que `cfdiToMovimientosCobranza`
    // pueda comparar contra la sucursal VENDEDORA de cada factura liquidada
    // y detectar un cobro cruzado (ver `context.ccActual`/`ccBySerieMap`).
    const cc = cfdi.serie ? (ccBySerieMap[cfdi.serie] ?? null) : null;
    const context = { ccActual: cc, ccBySerieMap, porSucursal: !!centroCostoId };
    const doctosPago = doctosPorUuid.get(cfdi.uuid);
    if (doctosPago) context.doctosPago = doctosPago;

    const { movs, pendientesCruzados } = cfdiToMovimientosCobranza(cfdi, rule, cuentaMap, context);
    ruleUsageCount.set(rule.id, (ruleUsageCount.get(rule.id) || 0) + 1);
    pendientesCruzadosParaEncolar.push(...pendientesCruzados.map(p => ({ ...p, rfc })));

    const tieneFaltante = movs.some(m => m.cuentaId == null);
    if (tieneFaltante) {
      advertencias.push(`CFDI ${cfdi.uuid?.slice(0, 8)} — una o más cuentas no encontradas en catálogo (regla: ${rule.nombre})`);
    }
    for (const m of movs) {
      todosLosMovimientos.push({
        ...m,
        cuentaFaltante: m.cuentaId == null,
        // Cobro en la caja de otra sucursal: el centro de esa caja (ver `_cargoCobroOtraCaja`).
        centroCosto:    m._centroCostoFijo?.clave ?? cc?.clave ?? m.centroCosto ?? null,
        centroCostoId:  m._centroCostoFijo?.id    ?? cc?.id    ?? null,
      });
    }
  }

  // 7a. OPA del sobrante de los depósitos de estos complementos — ver `_movimientosOpaDeCobranza`.
  const opaCobranza = await _movimientosOpaDeCobranza({ cfdiConRegla, doctosPorUuid, cuentaMap, ccBySerieMap, rfc });
  todosLosMovimientos.push(...opaCobranza.movs);
  if (opaCobranza.agregadas.length) {
    advertencias.push(`ℹ ${opaCobranza.agregadas.length} anticipo(s) (OPA) del sobrante de un depósito de cobranza registrado(s) aquí, no en Ingreso: ${opaCobranza.agregadas.join(', ')}`);
  }

  // 7a'. Saldo a favor del sobrante de un depósito sin OPA (desde 2026-11-01) — ver `_movimientosSfSobranteDeCobranza`.
  const sfCobranza = await _movimientosSfSobranteDeCobranza({ cfdiConRegla, doctosPorUuid, cuentaMap, ccBySerieMap, rfc });
  todosLosMovimientos.push(...sfCobranza.movs);
  if (sfCobranza.agregadas.length) {
    advertencias.push(`ℹ ${sfCobranza.agregadas.length} saldo(s) a favor del sobrante de un depósito registrado(s) aquí: ${sfCobranza.agregadas.join(', ')}`);
  }

  // 7b. Efectivo cobrado en la caja de CEDIS contra la ficha "dd/mm COBRANZA"
  // (cargo al banco + PXA) — solo por día y cuando la póliza incluye CEDIS.
  if (fechaInicio && fechaInicio === fechaFin && (!centroCostoId || serieDelCentro === fichaEfectivoSvc.CAJA_COBRANZA_CEDIS)) {
    advertencias.push(...await fichaEfectivoSvc.aplicarFichaEfectivoCobranza({
      movs: todosLosMovimientos, rfc, dia: fechaInicio, cuentaMap,
      centroCostoCedis: ccBySerieMap[fichaEfectivoSvc.CAJA_COBRANZA_CEDIS]?.clave ?? null,
    }));
  }

  // 7c. Efectivo que siga en Caja → BBVA (ver `_efectivoABanco`). Va después
  // de 7b porque la ficha toma sus candidatos de la Caja.
  _efectivoABanco(todosLosMovimientos, cuentaMap);

  // 8. Cobros de otra sucursal PENDIENTES DE CONSUMIR — facturas de ESTA
  // sucursal (centroCostoId, si se especificó una) que se cobraron en otra y
  // ya están encoladas en CobroSucursalPendienteCobranza. Solo aplica cuando
  // se genera acotado a una sucursal (sin ella no hay a quién atribuírselas).
  const pendientesConsumidos = [];
  if (centroCostoId) {
    const pendientesRows = await CobroSucursalPendienteCobranza.findAll({
      where: { rfc, centroCostoIdDestino: centroCostoId, consumido: false },
      raw: true,
    });
    const ccDestino = Object.values(ccBySerieMap).find(c => String(c.id) === String(centroCostoId)) ?? null;
    for (const p of pendientesRows) {
      const baseFactura = {
        concepto:      [p.nombreCliente, p.serieFolioFactura].filter(Boolean).join(' / '),
        centroCosto:   ccDestino?.clave ?? null,
        centroCostoId: Number(centroCostoId),
        serie:         p.serieFolioFactura,
        cfdiUuid:       p.cfdiUuidPago,
        ventaFecha:    p.fechaCobro ? new Date(p.fechaCobro).toISOString().slice(0, 10) : null,
        tipoComprobante: 'P', tipoOrigen: 'Cobro Sucursal', reglaNombre: 'COS-COBRANZA',
      };
      const montoSubtotal = Number(p.montoSubtotal) || 0;
      const montoIva      = Number(p.montoIva) || 0;
      const montoTotal    = parseFloat((montoSubtotal + montoIva).toFixed(2));
      const cuentaPuenteId = cuentaMap[CODIGO_CUENTA_PUENTE_SUCURSALES]   ?? null;
      const cuentaIvaPPDId = cuentaMap[CODIGO_CUENTA_IVA_POR_TRASLADAR]   ?? null;
      const cuentaIvaId    = cuentaMap[CODIGO_CUENTA_IVA_TRASLADADO]      ?? null;
      const cuentaAbonoId  = cuentaMap[CODIGO_CUENTA_CLIENTES]            ?? null;
      if (montoTotal > 0) {
        todosLosMovimientos.push({ ...baseFactura, cuentaId: cuentaPuenteId, cuentaFaltante: cuentaPuenteId == null, debe: montoTotal, haber: 0 });
      }
      if (montoIva > 0 && cuentaIvaPPDId && cuentaIvaId) {
        todosLosMovimientos.push({ ...baseFactura, cuentaId: cuentaIvaPPDId, cuentaFaltante: false, debe: montoIva, haber: 0, tipoOrigen: 'Pago', reglaNombre: null });
        todosLosMovimientos.push({ ...baseFactura, cuentaId: cuentaIvaId,    cuentaFaltante: false, debe: 0, haber: montoIva, tipoOrigen: 'Pago', reglaNombre: null });
      }
      if (montoTotal > 0) {
        todosLosMovimientos.push({ ...baseFactura, cuentaId: cuentaAbonoId, cuentaFaltante: cuentaAbonoId == null, debe: 0, haber: montoTotal, tipoOrigen: 'Pago', reglaNombre: null });
      }
      pendientesConsumidos.push(p.id);
    }
    if (pendientesRows.length) {
      advertencias.push(`ℹ ${pendientesRows.length} factura(s) cobrada(s) en otra sucursal, cerradas aquí contra la cuenta puente`);
    }
  }

  if (sinRegla > 0) {
    advertencias.push(`${sinRegla} CFDI(s) omitidos por no tener regla de mapeo`);
    for (const m of muestrasSinRegla) {
      advertencias.push(`  Ej. ${m.uuid}… → tipo=${m.tipo} método=${m.metodo || '—'} forma=${m.forma || '—'} emisor=${m.emisor || '—'}`);
    }
  }
  if (sustitutosExcluidos.length) {
    advertencias.push(`⚠ ${sustitutosExcluidos.length} CFDI(s) sustituto(s) excluido(s) automáticamente de esta póliza por riesgo de doble conteo — revisa la lista "sustitutos" antes de incorporarlos manualmente`);
  }
  if (sustitutosMismoPeriodo.length) {
    advertencias.push(`ℹ ${sustitutosMismoPeriodo.length} cancelación(es) con sustitución del mismo periodo contabilizada(s) automático`);
  }
  if (pendientesCruzadosParaEncolar.length) {
    advertencias.push(`⚠ ${pendientesCruzadosParaEncolar.length} factura(s) de otra(s) sucursal(es) cobrada(s) aquí — se encolarán para que su sucursal cierre su CxC al generar su propia póliza`);
  }
  const enCancelacionDelCentro = centroCostoId
    ? enCancelacionErp.filter(c => String(ccBySerieMap[c.serie]?.id ?? '') === String(centroCostoId))
    : enCancelacionErp;
  if (enCancelacionDelCentro.length) {
    const lista = enCancelacionDelCentro.map(c => `${c.serie}-${c.folio} $${Number(c.total).toFixed(2)} (${c.erpStatus})`).join(', ');
    advertencias.push(`⚠ ${enCancelacionDelCentro.length} complemento(s) de pago excluido(s): cobro revertido en Kore, el ERP pidió cancelarlo pero el SAT aún lo da Vigente — confirmar su cancelación ante el SAT: ${lista}`);
  }

  return {
    cfdisSinPoliza: cfdisFiltrado, todosLosMovimientos, sinRegla, advertencias, ruleUsageCount,
    sustitutos: sustitutosExcluidos, ccBySerieMap, serieDelCentro,
    pendientesCruzadosParaEncolar, pendientesConsumidos,
  };
}

/**
 * Movimientos de la OPA que nació del sobrante de un depósito de cobranza (caso
 * real MINI ABASTOS dep 046486: 3 cuentas PPD $7,410.51 + OPA-01106 $68.91).
 * Va con el primer complemento del lote que liquida una cuenta de ese depósito,
 * para que el depósito salga completo: Cargo por el monto de la OPA (al banco;
 * si el depósito es de un mes anterior al complemento, a Depósitos No
 * Identificados + IVA "NI", igual que el resto de ese depósito) y Abono a
 * Anticipos de Clientes + IVA de anticipos. Una OPA ya registrada en otra
 * póliza de Cobranza vigente no se repite.
 */
async function _movimientosOpaDeCobranza({ cfdiConRegla, doctosPorUuid, cuentaMap, ccBySerieMap, rfc }) {
  const vacio = { movs: [], agregadas: [] };
  if (!cuentaMap[CODIGO_CUENTA_ANTICIPOS_CLIENTES] || !cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR]) return vacio;

  const pagoPorFactura = new Map(); // uuid de factura → primer Pago del lote que la liquida
  for (const { cfdi, rule } of cfdiConRegla) {
    if (!rule) continue;
    for (const d of (doctosPorUuid.get(cfdi.uuid) ?? [])) {
      if (d.idDocumento && !pagoPorFactura.has(d.idDocumento)) pagoPorFactura.set(d.idDocumento, cfdi);
    }
  }
  const depositos = await opaCobranzaSvc.depositosConOpaPorFacturas([...pagoPorFactura.keys()]);
  if (!depositos.length) return vacio;

  const referencias = [...new Set(depositos.flatMap(d => d.opas.map(o => o.referencia)))];
  const yaRegistradas = new Set((await PolizaMovimiento.findAll({
    where: { serie: { [Op.in]: referencias }, reglaNombre: REGLA_OPA_COBRANZA },
    attributes: ['serie'],
    include: [{ model: Poliza, as: 'poliza', attributes: [], where: { rfc, estado: { [Op.ne]: 'cancelada' } }, required: true }],
    raw: true,
  })).map(r => r.serie));

  const movs = [];
  const agregadas = [];
  const vistas = new Set();
  const r2 = n => Math.round(n * 100) / 100;
  for (const dep of depositos) {
    const pago = [...dep.facturasPpd].map(u => pagoPorFactura.get(u)).find(Boolean);
    if (!pago) continue;
    const cc = pago.serie ? (ccBySerieMap[pago.serie] ?? null) : null;
    const mesDeposito = dep.fecha ? new Date(dep.fecha).toISOString().slice(0, 7) : null;
    const mesComplemento = pago.fecha ? new Date(pago.fecha).toISOString().slice(0, 7) : null;
    const esNoIdentificado = !!(mesDeposito && mesComplemento && mesDeposito < mesComplemento && cuentaMap[CODIGO_CUENTA_DEPOSITOS_NO_IDENTIFICADOS]);
    for (const opa of dep.opas) {
      if (yaRegistradas.has(opa.referencia) || vistas.has(opa.referencia)) continue;
      vistas.add(opa.referencia);
      const subtotal = r2(opa.monto / (1 + TASA_IVA_SALDO_FAVOR));
      const iva = r2(opa.monto - subtotal);
      const base = {
        concepto: [pago.receptor?.nombre, opa.referencia].filter(Boolean).join(' / ').slice(0, 500),
        serie: opa.referencia, cfdiUuid: pago.uuid, facturaUuid: null,
        rfcTercero: pago.receptor?.rfc ?? null, ventaFecha: pago.fecha ? new Date(pago.fecha).toISOString().slice(0, 10) : null,
        centroCosto: cc?.clave ?? null, centroCostoId: cc?.id ?? null, cuentaFaltante: false,
        tipoComprobante: 'P', metodoPago: pago.metodoPago ?? null, formaPago: '03', folio: pago.folio ?? null,
        rfcEmisor: pago.emisor?.rfc ?? null, rfcReceptor: pago.receptor?.rfc ?? null, tipoOrigen: 'Pago',
      };
      if (esNoIdentificado) {
        movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_DEPOSITOS_NO_IDENTIFICADOS], debe: subtotal, haber: 0, reglaNombre: REGLA_NO_IDENTIFICADO });
        movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR], debe: iva, haber: 0, reglaNombre: REGLA_NO_IDENTIFICADO });
      } else {
        movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_BANCOS] ?? null, cuentaFaltante: !cuentaMap[CODIGO_CUENTA_BANCOS], debe: opa.monto, haber: 0, reglaNombre: REGLA_OPA_COBRANZA });
      }
      movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_ANTICIPOS_CLIENTES], debe: 0, haber: subtotal, reglaNombre: REGLA_OPA_COBRANZA });
      movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR], debe: 0, haber: iva, reglaNombre: REGLA_OPA_COBRANZA });
      agregadas.push(`${opa.referencia} $${opa.monto.toFixed(2)}`);
    }
  }
  return { movs, agregadas };
}

/**
 * SALDO A FAVOR del sobrante de un depósito de cobranza (2026-11-17, pedido del
 * usuario): cuando la transferencia es MAYOR que lo que se aplicó a las cuentas
 * del cliente (ej. $5,000 que solo abonan $2,100), el sobrante ($2,900) se
 * registra para que el depósito salga completo: Cargo al banco por el sobrante
 * (si el depósito es de un mes anterior al complemento: Depósitos No
 * Identificados + IVA "NI", igual que el resto de ese depósito) y Abono a
 * 2103090001 (saldo a favor) por el subtotal + 2104010002 por el IVA — las
 * mismas cuentas de las líneas 'SF' con que se usa después ese saldo a favor.
 * - Solo complementos desde el 2026-11-01 (los meses anteriores no cambian).
 * - Si el depósito trae una OPA, ese sobrante ya es la OPA (`_movimientosOpaDeCobranza`).
 * - Un sobrante ya registrado en otra póliza de Cobranza vigente no se repite.
 * - Va con el primer complemento del lote que liquida una factura del depósito;
 *   `serie` = folio de Numo del depósito y `facturaUuid` = esa factura, para que
 *   el export lo junte con el renglón de ese mismo depósito.
 * El caso contrario (cobros MAYORES que el depósito) lo maneja el export:
 * lo de más queda en Bancos por identificar (`anotarCargosPorFacturaSinAgrupar`).
 */
async function _movimientosSfSobranteDeCobranza({ cfdiConRegla, doctosPorUuid, cuentaMap, ccBySerieMap, rfc }) {
  const vacio = { movs: [], agregadas: [] };
  if (!cuentaMap[CODIGO_CUENTA_SALDO_FAVOR] || !cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR]) return vacio;

  const diaPago = c => (c?.fecha ? new Date(c.fecha).toISOString().slice(0, 10) : null);
  const pagoPorFactura = new Map(); // uuid de factura (MAYÚSCULAS) → primer Pago del lote que la liquida
  for (const { cfdi, rule } of cfdiConRegla) {
    if (!rule || !(diaPago(cfdi) >= SF_SOBRANTE_DESDE)) continue;
    for (const d of (doctosPorUuid.get(cfdi.uuid) ?? [])) {
      const u = String(d.idDocumento ?? '').toUpperCase();
      if (u && !pagoPorFactura.has(u)) pagoPorFactura.set(u, cfdi);
    }
  }
  if (!pagoPorFactura.size) return vacio;
  const depositos = await opaCobranzaSvc.depositosConSobrantePorFacturas([...pagoPorFactura.keys()]);
  if (!depositos.length) return vacio;

  const folios = [...new Set(depositos.map(d => d.folio).filter(Boolean))];
  const yaRegistradas = new Set(folios.length ? (await PolizaMovimiento.findAll({
    where: { serie: { [Op.in]: folios }, reglaNombre: REGLA_SF_COBRANZA },
    attributes: ['serie'],
    include: [{ model: Poliza, as: 'poliza', attributes: [], where: { rfc, estado: { [Op.ne]: 'cancelada' } }, required: true }],
    raw: true,
  })).map(r => r.serie) : []);

  const movs = [];
  const agregadas = [];
  const vistas = new Set();
  const r2 = n => Math.round(n * 100) / 100;
  for (const dep of depositos) {
    if (!dep.folio || yaRegistradas.has(dep.folio) || vistas.has(dep.folio)) continue;
    const facturaUuid = [...dep.facturas].find(u => pagoPorFactura.has(u));
    const pago = facturaUuid ? pagoPorFactura.get(facturaUuid) : null;
    if (!pago) continue;
    vistas.add(dep.folio);
    const cc = pago.serie ? (ccBySerieMap[pago.serie] ?? null) : null;
    const mesDeposito = dep.fecha ? new Date(dep.fecha).toISOString().slice(0, 7) : null;
    const mesComplemento = pago.fecha ? new Date(pago.fecha).toISOString().slice(0, 7) : null;
    const esNoIdentificado = !!(mesDeposito && mesComplemento && mesDeposito < mesComplemento && cuentaMap[CODIGO_CUENTA_DEPOSITOS_NO_IDENTIFICADOS]);
    const subtotal = r2(dep.sobrante / (1 + TASA_IVA_SALDO_FAVOR));
    const iva = r2(dep.sobrante - subtotal);
    const base = {
      concepto: [pago.receptor?.nombre, `SF DEP ${dep.folio}`].filter(Boolean).join(' / ').slice(0, 500),
      serie: dep.folio, cfdiUuid: pago.uuid, facturaUuid,
      rfcTercero: pago.receptor?.rfc ?? null, ventaFecha: diaPago(pago),
      centroCosto: cc?.clave ?? null, centroCostoId: cc?.id ?? null, cuentaFaltante: false,
      tipoComprobante: 'P', metodoPago: pago.metodoPago ?? null, formaPago: '03', folio: pago.folio ?? null,
      rfcEmisor: pago.emisor?.rfc ?? null, rfcReceptor: pago.receptor?.rfc ?? null, tipoOrigen: 'Pago',
    };
    if (esNoIdentificado) {
      movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_DEPOSITOS_NO_IDENTIFICADOS], debe: subtotal, haber: 0, reglaNombre: REGLA_NO_IDENTIFICADO });
      movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR], debe: iva, haber: 0, reglaNombre: REGLA_NO_IDENTIFICADO });
    } else {
      movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_BANCOS] ?? null, cuentaFaltante: !cuentaMap[CODIGO_CUENTA_BANCOS], debe: dep.sobrante, haber: 0, reglaNombre: REGLA_SF_COBRANZA });
    }
    movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_SALDO_FAVOR], debe: 0, haber: subtotal, reglaNombre: REGLA_SF_COBRANZA });
    movs.push({ ...base, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR], debe: 0, haber: iva, reglaNombre: REGLA_SF_COBRANZA });
    agregadas.push(`dep ${dep.folio} $${dep.sobrante.toFixed(2)} (de $${dep.deposito.toFixed(2)})`);
  }
  return { movs, agregadas };
}

// Mismas categorías/códigos que usa el export CONTPAQ (poliza.service.js) —
// duplicado a propósito. Solo aplica cuando se filtra por forma de pago.
const FORMA_PAGO_A_CATEGORIA = { '01': 'efectivo', '03': 'transferencia', '02': 'transferencia', '04': 'tarjeta', '28': 'tarjeta' };
function _formaPagoResuelta(cfdi) {
  return cfdi.formaPago ?? cfdi.complementoPago?.pagos?.[0]?.formaDePagoP ?? null;
}

/**
 * Preview (sin persistir) de una póliza de Cobranza — mismo contrato de
 * salida que `generarPropuesta` (Ingreso), pero generado por un pipeline
 * totalmente independiente.
 */
async function generarPropuestaCobranza({ rfc, ejercicio, periodo, tipoPropuesta = 'D', centroCostoId, fechaInicio, fechaFin, formaPagoFiltro }) {
  const { todosLosMovimientos, sinRegla, advertencias, sustitutos, cfdisSinPoliza } =
    await _procesarCobranza({ rfc, ejercicio, periodo, centroCostoId, fechaInicio, fechaFin, formaPagoFiltro });

  const fecha = fechaInicio ? new Date(`${fechaInicio}T12:00:00.000Z`) : new Date();

  return {
    tipo:        tipoPropuesta,
    fecha:       fecha.toISOString().slice(0, 10),
    concepto:    _construirConceptoCobranza({ fechaInicio, fechaFin, ejercicio, periodo }),
    ejercicio:   Number(ejercicio),
    periodo:     Number(periodo),
    rfc,
    movimientos: todosLosMovimientos,
    sustitutos,
    pendientesPorFacturar: [],
    _meta: { totalCfdis: cfdisSinPoliza.length, sinRegla, advertencias },
  };
}

/**
 * Genera y persiste (como póliza en estado 'borrador') los CFDIs tipo P
 * (Cobranza) sin póliza del periodo/sucursal indicados.
 */
async function generarYGuardarCobranza({ rfc, ejercicio, periodo, tipoPropuesta = 'D', centroCostoId, fechaInicio, fechaFin, formaPagoFiltro, user }) {
  const {
    todosLosMovimientos, sinRegla, advertencias, sustitutos, ccBySerieMap, cfdisSinPoliza, ruleUsageCount,
    pendientesCruzadosParaEncolar, pendientesConsumidos,
  } = await _procesarCobranza({ rfc, ejercicio, periodo, centroCostoId, fechaInicio, fechaFin, formaPagoFiltro });

  // Numeración de folio: se reutiliza la utilería de cfdi-poliza-generator.
  // service.js (require perezoso — ver docstring del archivo), pero con el
  // rango propio de Cobranza (01–99 por mes, uno solo para todas las
  // sucursales, ver RANGO_FOLIO_COBRANZA) — ya no el rango por sucursal de Ingreso.
  const generatorUtils = require('./cfdi-poliza-generator.service');
  const fecha = fechaInicio ? new Date(`${fechaInicio}T12:00:00.000Z`) : new Date();
  const concepto = _construirConceptoCobranza({ fechaInicio, fechaFin, ejercicio, periodo });

  const poliza = await sequelize.transaction(async (t) => {
    await sequelize.query(
      'SELECT pg_advisory_xact_lock(hashtext(:key))',
      { replacements: { key: `poliza-${tipoPropuesta}-${rfc}-${ejercicio}-${periodo}` }, transaction: t },
    );

    const rangoFolio = generatorUtils.RANGO_FOLIO_COBRANZA;
    const { numero, agotado } = await generatorUtils._folioSiguienteDisponible({
      tipoPropuesta, rfc, ejercicio, periodo, rangoFolio, foliosNecesarios: 1, ccBySerieMap, transaction: t,
      unFolioPorPoliza: true,
    });
    if (agotado) {
      throw new BadRequestError(`Se agotó el rango de folios de Cobranza para este periodo (${rangoFolio.desde}-${rangoFolio.hasta}).`);
    }

    const polizaHeader = await Poliza.create({
      tipo: tipoPropuesta, numero, fecha: fecha.toISOString().slice(0, 10), concepto,
      ejercicio: Number(ejercicio), periodo: Number(periodo), rfc, estado: 'borrador',
      // Antes no se guardaba (Cobranza quedaba con creadoPor NULL) — mismo criterio que userLabel().
      creadoPor: user?.nombre || user?.email || String(user?.dbId ?? 'sistema'),
      sustitutosExcluidos: sustitutos.length ? sustitutos : null,
      pendientesPorFacturar: null,
    }, { transaction: t });

    for (let i = 0; i < todosLosMovimientos.length; i += CHUNK_SIZE) {
      const chunk = todosLosMovimientos.slice(i, i + CHUNK_SIZE);
      const rows  = chunk.map((m, j) => ({ ...m, polizaId: polizaHeader.id, orden: i + j + 1 }));
      await PolizaMovimiento.bulkCreate(rows, { transaction: t });
    }

    // Cobro de otra sucursal: encola lo que la sucursal vendedora necesita
    // (upsert por rfc+centroCostoIdDestino+folioOrigen — regenerar esta
    // póliza no debe duplicar filas en la cola) y marca como consumidas las
    // que esta misma póliza ya cerró contra el puente.
    for (const p of pendientesCruzadosParaEncolar) {
      await CobroSucursalPendienteCobranza.upsert({ ...p, consumido: false }, { transaction: t });
    }
    if (pendientesConsumidos.length) {
      await CobroSucursalPendienteCobranza.update(
        { consumido: true },
        { where: { id: { [Op.in]: pendientesConsumidos } }, transaction: t },
      );
    }

    return polizaHeader;
  });

  if (ruleUsageCount.size > 0) {
    await Promise.all(
      [...ruleUsageCount.entries()].map(([id, count]) => CfdiMappingRule.increment('vecesUsada', { by: count, where: { id } })),
    );
  }

  const advertenciasFinal = [...advertencias];
  return {
    polizaId:    poliza.id,
    totalCfdis:  cfdisSinPoliza.length,
    sinRegla,
    advertencias: advertenciasFinal,
    sustitutos,
    pendientesPorFacturar: [],
  };
}

module.exports = {
  generarPropuestaCobranza, generarYGuardarCobranza,
  cfdiToMovimientosCobranza, _prefetchDoctosPago, _movimientosOpaDeCobranza, _movimientosSfSobranteDeCobranza, _efectivoABanco,
  REGLA_SF_COBRANZA, SF_SOBRANTE_DESDE,
};
