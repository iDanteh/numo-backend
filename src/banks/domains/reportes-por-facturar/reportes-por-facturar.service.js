'use strict';

/**
 * reportes-por-facturar.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Reporte "Por facturar" (Reportes, 2026-10-22, pedido del usuario): lo mismo
 * que la pestaña MOSTRADOR de la póliza de Ingreso, pero sin generar póliza —
 * por día o rango de fechas y por sucursal, con historial de quién lo creó.
 *
 *   • EN FACTURA GLOBAL / PPD POR FACTURAR YA FACTURADO A NOMBRE DEL CLIENTE:
 *     facturas de Ingreso del rango (misma regla de fecha que la póliza,
 *     `_uuidsPorFechaEfectiva`) pagadas con depósitos de Bancos de DÍAS
 *     ANTERIORES a la factura — el equivalente sin póliza de la "Venta Sin
 *     Cobro" que alimenta la hoja (ver mostrador.service.js). Puede variar
 *     un poco respecto a la póliza (allá decide el generador).
 *   • PENDIENTE GENERAR FACTURA: depósitos del rango con remisiones PPD,
 *     saldo 0, "POR FACTURAR" y sin factura (detectarDepositosPendientesFactura).
 *     Incluye los de fecha anterior identificados dentro del rango (columna
 *     IDENTIFICADO EL, 2026-10-23); lo mismo CON PENDIENTES DE PAGO.
 */

const ExcelJS = require('exceljs');
const { Op } = require('sequelize');
const { ReportePorFacturar, User } = require('../../../shared/models/postgres');
const CFDI         = require('../../../visor/models/CFDI');
const BankMovement = require('../banks/BankMovement.model');
const KoreRemision = require('../erp/KoreRemision.model');
const centrosSvc   = require('../centros-costo/centros-costo.service');
const { _uuidsPorFechaEfectiva } = require('../cfdi-mapping/cfdi-poliza-generator.service');
const { detectarMovimientosMostrador, detectarDepositosPendientesFactura, detectarDepositosEfectivoSinAsociar, formasPagoDeCuentas, esEstatusPorFacturar } = require('../cfdi-mapping/mostrador.service');
const { tablasMostrador } = require('../cfdi-mapping/mostrador-hoja');
const { SECCIONES, armarSecciones, agregarHojasSeccion } = require('./reportes-por-facturar.secciones');
const { cobrosCajaDeGlobales } = require('./reportes-por-facturar.cobros-caja');
const { traerFacturasRecientes } = require('./reportes-por-facturar.facturas-kore');
const { cobrosEnOtraCaja } = require('./reportes-por-facturar.otra-caja');
const { agregarHistorialAbonos } = require('./reportes-por-facturar.abonos');
const { obtenerDesglosesCobroAlmacenPorCentro, obtenerDesglosesCobroAlmacen } = require('../erp/erp-sync.service');
const { infoRemisiones } = require('../erp/kore-remisiones.service');
const canceladas = require('./reportes-por-facturar.fichas-canceladas');
const { aplicarCombinadas } = require('./reportes-por-facturar.resumen');
const { BadRequestError, NotFoundError, ConflictError } = require('../../shared/errors/AppError');

const MAX_DIAS_RANGO = 31;
// PENDIENTE GENERAR FACTURA / CON PENDIENTES DE PAGO: acumulados desde aquí.
const PENDIENTES_DESDE = '2026-01-01';
const FECHA_RE = /^\d{4}-\d{2}-\d{2}$/;
const RFC_PUBLICO_GENERAL = 'XAXX010101000';

const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;

function _diasDelRango(fechaInicio, fechaFin) {
  const dias = [];
  for (let d = new Date(`${fechaInicio}T00:00:00Z`); d <= new Date(`${fechaFin}T00:00:00Z`); d = new Date(d.getTime() + 86400000)) {
    dias.push(d.toISOString().slice(0, 10));
  }
  return dias;
}

// Día "ingenuo" (YYYY-MM-DD) de la fecha de un depósito de Bancos — `fecha` es
// el día del estado de cuenta a medianoche UTC (ver cargarFichasCobranza).
const _diaDeposito = f => (f ? new Date(f).toISOString().slice(0, 10) : null);

/**
 * Facturas de Ingreso de la sucursal en el rango, con el día efectivo de cada
 * una — mismo universo por fecha que la póliza (`_uuidsPorFechaEfectiva`).
 */
async function _facturasDelRango({ rfc, series, fechaInicio, fechaFin }) {
  const diaPorUuid = new Map();
  for (const dia of _diasDelRango(fechaInicio, fechaFin)) {
    const [ejercicio, periodo] = dia.split('-').map(Number);
    const uuids = await _uuidsPorFechaEfectiva({ rfc, ejercicio, periodo, tipoCfdi: 'I', fechaInicio: dia, fechaFin: dia });
    for (const u of uuids) if (!diaPorUuid.has(u)) diaPorUuid.set(u, dia);
  }
  if (!diaPorUuid.size) return [];

  const docs = await CFDI.find({ uuid: { $in: [...diaPorUuid.keys()] } })
    .select('uuid serie folio fecha total receptor satStatus source documentosRelacionados').lean();
  const seriesSet = new Set(series);
  const porUuid = new Map();
  for (const c of docs) {
    const u = c.uuid.toUpperCase();
    // Copia ERP sin timbrar (uuid sintético "SINUUID-…"): no es factura todavía.
    // 2026-11-23, global A0-261110712 del 21-nov: el reporte la trajo de Kore a
    // las 19:32 sin timbrar y a las 19:37 llegó la timbrada (otro uuid) → salía
    // el bloque dos veces con los mismos depósitos.
    if (u.startsWith('SINUUID-')) continue;
    if (!seriesSet.has(String(c.serie ?? '').trim().toUpperCase())) continue;
    // Una por UUID; la copia ERP manda (es la que trae la fecha real).
    if (!porUuid.has(u) || c.source === 'ERP') porUuid.set(u, { ...c, uuid: u, dia: diaPorUuid.get(u) });
  }
  return [...porUuid.values()].filter(c => c.satStatus !== 'Cancelado');
}

// Series de `documentosRelacionados` que NO son remisiones (marcadores de NC).
const SERIES_NO_REMISION = new Set(['CANCELACION', 'BCT', 'BON', 'DEV', 'DVE', 'CAC', 'BEP', 'BXC', 'BN', 'ANN', 'CES']);

// 'SERIE|FOLIO' de remisión → uuid de la factura NO global que la ampara
// (DocumentosRelacionados de la copia ERP). Las globales no: sus depósitos sin
// UUID ya los agrega cobros-caja.js ("abonos anteriores").
function _uuidPorRemision(facturas) {
  const mapa = new Map();
  for (const f of facturas) {
    if ((f.receptor?.rfc ?? '').trim().toUpperCase() === RFC_PUBLICO_GENERAL) continue;
    for (const d of f.documentosRelacionados ?? []) {
      const serie = String(d.Serie ?? '').trim().toUpperCase();
      const folio = String(d.Folio ?? '').trim();
      if (!serie || !folio || SERIES_NO_REMISION.has(serie)) continue;
      mapa.set(`${serie}|${folio}`, f.uuid);
    }
  }
  return mapa;
}

/**
 * Facturas pagadas con depósitos de Bancos de días anteriores a la factura
 * (las "de mostrador") → mismas entradas que guarda la póliza en
 * `movimientosMostrador`.
 *
 * 2026-11-20 (pedido del usuario, remisiones
 * A0-261002627/628/629/631 de octubre pagadas por SPEI y facturadas el MISMO
 * día 20-nov, A0-261110105…111 — "sí deben salir porque de todas formas es una
 * venta consignación"): si el vínculo es de una remisión PPD (consignación),
 * entra aunque el depósito sea del mismo día que la factura. Y si el vínculo
 * aún no trae el UUID, se liga por la remisión (`_uuidPorRemision`).
 */
async function _movimientosMostradorSinPoliza({ rfc, facturas }) {
  if (!facturas.length) return [];
  const uuids = facturas.map(f => f.uuid);
  const uuidPorRemision = _uuidPorRemision(facturas);
  const foliosRem = [...new Set([...uuidPorRemision.keys()].map(k => k.split('|')[1]))];
  const porUuid = { 'erpLinks.folioFiscal': { $in: [...uuids, ...uuids.map(u => u.toLowerCase())] } };
  const bancos = await BankMovement.find({
    ...(foliosRem.length ? { $or: [porUuid, { 'erpLinks.folioExterno': { $in: foliosRem } }] } : porUuid),
    isActive: { $ne: false }, deposito: { $gt: 0 },
  }).select('fecha erpLinks').lean();

  const diaPorUuid = new Map(facturas.map(f => [f.uuid, f.dia]));
  const uuidDeLink = l => (l.folioFiscal ?? '').toUpperCase()
    || uuidPorRemision.get(`${String(l.serie ?? '').trim().toUpperCase()}|${String(l.folioExterno ?? '').trim()}`)
    || '';
  const conDepositoAnterior = new Set();
  for (const b of bancos) {
    const diaDep = _diaDeposito(b.fecha);
    for (const l of b.erpLinks ?? []) {
      const u = uuidDeLink(l);
      if (!diaPorUuid.has(u) || !diaDep) continue;
      // PPD del MISMO día (no después: un depósito posterior a la factura es
      // cobranza de crédito, no "por facturar").
      const diaFac = diaPorUuid.get(u);
      if (diaDep < diaFac || (l.tipoPago === 'PPD' && diaDep === diaFac)) conDepositoAnterior.add(u);
    }
  }
  if (!conDepositoAnterior.size) return [];

  // Mismo formato que la póliza: una línea "Venta Sin Cobro" por factura.
  const movimientos = [...conDepositoAnterior].map(u => ({ tipoOrigen: 'Venta Sin Cobro', debe: 1, cfdiUuid: u }));
  return detectarMovimientosMostrador({
    rfc, cfdis: facturas.filter(f => conDepositoAnterior.has(f.uuid)), movimientos,
    ...(uuidPorRemision.size ? { uuidPorRemision } : {}),
  });
}

/**
 * Refacturación (2026-10-30, pedido del usuario): una remisión repartida en
 * varias facturas — caso real A0-260804937 ($59,997.42, TIBURCIO GARCIA CRUZ)
 * facturada el 30-oct en A0-261015291, A0-261015312 y A0-261015397; Kore solo
 * da una (la del desglose) y el bloque solo mostraba esa. Con las remisiones
 * de cada factura del reporte busca en las copias ERP (DocumentosRelacionados
 * de Kore) las OTRAS facturas vigentes que amparan esas mismas remisiones →
 * `otrasFacturas` (['A0-261015291', …]) para el encabezado.
 */
const DIAS_REFACTURACION = 90;

async function _marcarOtrasFacturas(entradas, fechaInicio) {
  const remisionesDe = f => [...new Set((f.depositos ?? []).flatMap(d => d.remisiones ?? []))];
  const remisiones = [...new Set(entradas.flatMap(remisionesDe))];
  if (!remisiones.length) return;
  const facturasDe = new Map(); // 'A0-260804937' → Set('A0-261015291', …)
  for (let i = 0; i < remisiones.length; i += 200) {
    const pares = remisiones.slice(i, i + 200).map(r => { const j = r.indexOf('-'); return { Serie: r.slice(0, j), Folio: r.slice(j + 1) }; });
    const docs = await CFDI.find({
      source: 'ERP', tipoDeComprobante: 'I',
      fecha: { $gte: new Date(new Date(`${fechaInicio}T00:00:00Z`).getTime() - DIAS_REFACTURACION * 86400000) },
      satStatus: { $ne: 'Cancelado' }, erpStatus: { $nin: ['Cancelado', 'Cancelacion Pendiente'] },
      documentosRelacionados: { $elemMatch: { $or: pares } },
    }).select('serie folio documentosRelacionados').lean();
    for (const c of docs) {
      const folio = `${String(c.serie ?? '').trim().toUpperCase()}-${String(c.folio ?? '').trim()}`;
      for (const d of c.documentosRelacionados ?? []) {
        const rem = `${String(d.Serie ?? '').trim().toUpperCase()}-${String(d.Folio ?? '').trim()}`;
        if (!facturasDe.has(rem)) facturasDe.set(rem, new Set());
        facturasDe.get(rem).add(folio);
      }
    }
  }
  for (const f of entradas) {
    const propia = `${String(f.serie ?? '').trim().toUpperCase()}-${String(f.folio ?? '').trim()}`;
    const otras = new Set(remisionesDe(f).flatMap(r => [...(facturasDe.get(r) ?? [])]));
    otras.delete(propia);
    if (otras.size) f.otrasFacturas = [...otras].sort();
  }
}

function _resumen(datos) {
  const t = tablasMostrador(datos);
  const deps = fs => fs.flatMap(f => f.depositos ?? []);
  const suma = ds => _r2(ds.reduce((s, d) => s + (Number(d.importe) || 0), 0));
  return {
    facturasGlobales:    { facturas: t.facturasGlobales.length, depositos: deps(t.facturasGlobales).length, importe: suma(deps(t.facturasGlobales)) },
    ppdFacturadoCliente: { facturas: t.ppdFacturadoCliente.length, depositos: deps(t.ppdFacturadoCliente).length, importe: suma(deps(t.ppdFacturadoCliente)) },
    depositosPendientes: { depositos: t.depositosPendientes.length, importe: suma(t.depositosPendientes) },
    depositosEfectivo:   { depositos: (datos.depositosEfectivoSinAsociar ?? []).length, importe: suma(datos.depositosEfectivoSinAsociar ?? []) },
    pendientesPago:      { depositos: (datos.depositosPendientesPago ?? []).length, importe: suma(datos.depositosPendientesPago ?? []) },
  };
}

// Valida la captura y resuelve las series / sucursal (rápido: los errores se
// responden de inmediato, antes de arrancar el cálculo en segundo plano).
async function _validar({ rfc, centroCostoId, fechaInicio, fechaFin }) {
  fechaFin = fechaFin || fechaInicio;
  if (!rfc) throw new BadRequestError('RFC requerido');
  if (!FECHA_RE.test(fechaInicio ?? '') || !FECHA_RE.test(fechaFin ?? '')) throw new BadRequestError('Fechas inválidas (formato YYYY-MM-DD)');
  if (fechaFin < fechaInicio) throw new BadRequestError('La fecha final no puede ser anterior a la inicial');
  if (_diasDelRango(fechaInicio, fechaFin).length > MAX_DIAS_RANGO) throw new BadRequestError(`El rango no puede pasar de ${MAX_DIAS_RANGO} días`);

  const ccBySerieMap = await centrosSvc.resolveBySerieMap();
  const series = Object.entries(ccBySerieMap)
    .filter(([, c]) => !centroCostoId || String(c.id) === String(centroCostoId))
    .map(([serie]) => serie.trim().toUpperCase());
  if (!series.length) throw new BadRequestError('La sucursal no tiene serie de facturación configurada');
  const sucursal = centroCostoId
    ? Object.values(ccBySerieMap).find(c => String(c.id) === String(centroCostoId))?.sucursal ?? null
    : 'Todas';
  return { fechaFin, series, sucursal };
}

const ESTATUS_POR_FACTURAR_K = 'CONSIGNACION';
const _serieK = v => String(v ?? '').trim().toUpperCase();

// Remisión cuyos cobros reales (monto < 0, sin retiros RET) son TODOS de la caja
// al momento de la venta (serieOrigen CBT) → venta de contado (PUE), nunca PPD
// por facturar. Se descarta antes de preguntar a Kore (2026-11-24: ~80% de las
// consultas; en kore_remisiones 7,227 de 7,228 así eran PUE y la otra no era
// por facturar). Sin cobros reales no se descarta.
// Cobros de cada remisión DESDE EL INICIO (2026-12-15, pedido del usuario: A0-261003399 salía con
// $802.63 —solo el saldo a favor aplicado ese día— y debía ser lo que realmente pagó: $2,589 + $90 en
// efectivo + $802.63 de saldo a favor = $3,481.63). /desgloses-cobro/almacen por serie+folio regresa
// todos sus cobros; por centro solo los del rango. Si Kore falla, se queda con los del rango.
const LOTE_HISTORIAL = 50;
async function _cobrosDesdeInicio(rfc, cuentas) {
  const completo = new Map();
  for (let i = 0; i < cuentas.length; i += LOTE_HISTORIAL) {
    const lote = cuentas.slice(i, i + LOTE_HISTORIAL);
    try {
      const r = await obtenerDesglosesCobroAlmacen({ rfc, series: lote.map(c => _serieK(c.serieVenta)), folios: lote.map(c => String(c.folioVenta ?? '').trim()) });
      for (const c of r ?? []) completo.set(`${_serieK(c.serieVenta)}|${String(c.folioVenta ?? '').trim()}`, c);
    } catch { /* ese lote: cobros del rango (se avisa en el reporte) */ }
  }
  return completo;
}

// Lo pagado y su forma, con signo (2026-12-15): Kore da los pagos en negativo y los CARGOS en positivo
// (APA = el saldo a favor de la nota que se aplica a OTRA nota: A0-261001169 entregó $802.63 a
// A0-261003399). El cargo resta en vez de sumarse como si fuera un pago.
function _pagadoNeto(c) {
  const cobros = c.cobros ?? [];
  const pagos = cobros.filter(x => !(Number(x?.monto) > 0));
  const cargos = cobros.filter(x => Number(x?.monto) > 0);
  const importe = _r2(cobros.reduce((s, x) => s - (Number(x?.monto) || 0), 0));
  const fp = formasPagoDeCuentas([{ ...c, cobros: pagos }]);
  const fpCargo = cargos.length ? formasPagoDeCuentas([{ ...c, cobros: cargos }]) : null;
  if (fp && fpCargo) {
    for (const [k, v] of Object.entries(fpCargo)) if (typeof v === 'number') fp[k] = _r2((fp[k] || 0) - v);
  }
  return { importe, fp };
}

// Remisiones PPD por facturar ya SALDADAS ANTES del rango y sin factura (2026-12-16, pedido del usuario:
// A0-261003399 solo salía el día de su último cobro, "si sigue por facturar debería mostrarlo el 16" →
// "que salgan dentro de lo del día"). Salen de kore_remisiones (liquidadaEl desde PENDIENTES_DESDE); que
// sigan sin factura lo confirma el historial de Kore y la factura que aparezca se guarda en la memoria
// para no volver a preguntarla. Las más recientes primero, hasta MAX_ARRASTRE por reporte.
const MAX_ARRASTRE = 1500;
async function _saldadasAnteriores({ rfc, series, fechaInicio, excluir }) {
  const filtro = {
    rfc, serie: { $in: series.map(_serieK) }, tipoPago: 'PPD',
    nombreTipoMovimiento: { $in: ['POR FACTURAR', 'CONSIGNACION'] },
    liquidadaEl: { $gte: new Date(`${PENDIENTES_DESDE}T00:00:00.000-06:00`), $lt: new Date(`${fechaInicio}T00:00:00.000-06:00`) },
    factura: null,
  };
  const docs = await KoreRemision.find(filtro).select('serie folio nombre tipoPago nombreTipoMovimiento liquidadaEl')
    .sort({ liquidadaEl: -1 }).limit(MAX_ARRASTRE + excluir.size).lean();
  const lista = docs.filter(d => !excluir.has(`${_serieK(d.serie)}|${String(d.folio).trim()}`));
  const total = lista.length > MAX_ARRASTRE ? await KoreRemision.countDocuments(filtro) : lista.length;
  return { lista: lista.slice(0, MAX_ARRASTRE), sinRevisar: Math.max(0, total - MAX_ARRASTRE) };
}

// Saldadas ANTES del rango cuya factura está CANCELADA y no tienen otra vigente (2026-12-28, pedido del usuario:
// A0-261104704, factura A0-261203833 cancelada, no salía en ningún reporte como pendiente de facturar). La
// memoria kore_remisiones ya las tiene con factura, así que se buscan las ligadas a un CFDI cancelado. Si se
// volvieron a facturar lo dice después `resolverCanceladas` (_pendientesKore).
async function _saldadasConCancelada({ rfc, series, fechaInicio, excluir }) {
  const docs = await CFDI.find({ 'emisor.rfc': rfc, tipoDeComprobante: 'I', source: 'ERP', fecha: { $gte: new Date(`${PENDIENTES_DESDE}T00:00:00.000Z`) },
    serie: { $in: series.map(_serieK) }, $or: [{ satStatus: 'Cancelado' }, { erpStatus: 'Cancelado' }] }).select('serie folio satStatus erpStatus').lean();
  const facturas = [...new Set((docs ?? []).filter(canceladas._estaCancelada).map(c => `${_serieK(c.serie)}-${String(c.folio ?? '').trim()}`))];
  if (!facturas.length) return [];
  const memoria = await KoreRemision.find({
    rfc, serie: { $in: series.map(_serieK) }, factura: { $in: facturas }, tipoPago: 'PPD', nombreTipoMovimiento: { $in: ['POR FACTURAR', 'CONSIGNACION'] },
    liquidadaEl: { $gte: new Date(`${PENDIENTES_DESDE}T00:00:00.000-06:00`), $lt: new Date(`${fechaInicio}T00:00:00.000-06:00`) },
  }).select('serie folio nombre tipoPago nombreTipoMovimiento liquidadaEl').lean();
  return (memoria ?? []).filter(d => !excluir.has(`${_serieK(d.serie)}|${String(d.folio).trim()}`));
}

function _soloCobroCaja(c) {
  const reales = (c?.cobros ?? []).filter(x => Number(x?.monto) < 0 && _serieK(x?.serieOrigen) !== 'RET');
  return reales.length > 0 && reales.every(x => _serieK(x.serieOrigen) === 'CBT');
}

/**
 * Remisiones PPD/POR FACTURAR de Kore con cobros en el rango que NO tienen
 * depósito identificado en Bancos → "PENDIENTE GENERAR FACTURA" con idNumo S/R.
 * (2026-11-13, pedido del usuario: "EL 7 ES DECIR HOY DEBE MOSTRARLOS COMO
 *  PENDIENTES DE FACTURAR" / "los que no tenian deposito identificado salian como S/R")
 */
async function _pendientesKore({ rfc, series, fechaInicio, fechaFin, remisionesBancos }) {
  // Kore sigue ligando la venta a su factura aunque esté CANCELADA (2026-12-28): sin otra factura vigente vuelve
  // a estar pendiente de facturar, con su nota. Las facturas de ayer y hoy solo se bajan si hace falta.
  let traidas = null;
  const asegurarRecientes = () => {
    const dia = t => new Date(t - 6 * 3600000).toISOString().slice(0, 10);
    traidas ??= traerFacturasRecientes({ series, fechaInicio: dia(Date.now() - 86400000), fechaFin: dia(Date.now()) }).then(r => !r?.error, () => false);
    return traidas;
  };
  let sinRevisarCanceladas = null;
  const sinCanceladas = async cuentas => {
    try { return await canceladas.resolverCanceladas({ rfc, cuentas, asegurarRecientes }); }
    catch (e) { sinRevisarCanceladas = e.message; return cuentas ?? []; }
  };
  const fechaDesde = new Date(`${fechaInicio}T00:00:00.000-06:00`).toISOString();
  const fechaHasta = new Date(`${fechaFin}T23:59:59.999-06:00`).toISOString();

  const candidatasPorClave = new Map();
  const vistas = new Set([...remisionesBancos].map(r => String(r).trim().toUpperCase().replace('-', '|')));
  for (const serie of series) {
    const cuentas = await sinCanceladas(await obtenerDesglosesCobroAlmacenPorCentro({ rfc, centro: serie, fechaDesde, fechaHasta }).catch(() => []));
    for (const c of cuentas ?? []) {
      const s = _serieK(c.serieVenta);
      const f = String(c.folioVenta ?? '').trim();
      if (!s || !f) continue;
      vistas.add(`${s}|${f}`);
      if (c.serieFactura) continue; // ya facturada
      const rem = `${s}-${f}`;
      if (remisionesBancos.has(rem)) continue; // ya aparece vía Bancos
      if (_soloCobroCaja(c)) continue; // venta de contado: no es PPD por facturar
      const k = `${s}|${f}`;
      if (!candidatasPorClave.has(k)) candidatasPorClave.set(k, c);
    }
  }
  const anteriores = await _saldadasAnteriores({ rfc, series, fechaInicio, excluir: vistas });
  try {
    const yaEstan = new Set([...vistas, ...anteriores.lista.map(d => `${_serieK(d.serie)}|${String(d.folio).trim()}`)]);
    anteriores.lista = [...anteriores.lista, ...await _saldadasConCancelada({ rfc, series, fechaInicio, excluir: yaEstan })];
  } catch (e) { sinRevisarCanceladas = e.message; }
  if (!candidatasPorClave.size && !anteriores.lista.length) return { saldadas: [], conSaldo: [], sinRespuesta: 0, sinSaldo: 0, sinRevisar: anteriores.sinRevisar, sinRevisarCanceladas };

  const candidatas = [...candidatasPorClave.values()];
  const { info, sinRespuesta } = !candidatas.length ? { info: new Map(), sinRespuesta: 0 } : await infoRemisiones({
    rfc,
    remisiones: candidatas.map(c => ({
      serie: _serieK(c.serieVenta),
      folio: String(c.folioVenta ?? '').trim(),
      fechaCreacion: c.fechaCreacion,
    })),
    // Saldo fresco de Kore salvo las que ya quedaron liquidadas en la memoria
    // o las que ya se sabe que no son PPD (el tipo de pago no cambia; solo las
    // PPD se usan abajo) — 2026-11-24, reporte tardaba minutos re-preguntando
    // cada corrida las ventas de contado.
    necesitaSaldo: (k, g) => !g?.liquidadaEl && !(g?.tipoPago && g.tipoPago !== 'PPD'),
  });

  const saldadas = [];
  const conSaldo = [];
  let sinSaldo = 0;
  const _clave = c => `${_serieK(c.serieVenta)}|${String(c.folioVenta ?? '').trim()}`;
  const ppd = candidatas.filter(c => {
    const ki = info.get(_clave(c));
    return ki && ki.tipoPago === 'PPD' && esEstatusPorFacturar(ki.nombreTipoMovimiento);
  });
  // Saldadas antes del rango: sin cobros en el rango; su info sale de la memoria (saldo 0).
  const deAntes = new Set();
  for (const d of anteriores.lista) {
    const k = `${_serieK(d.serie)}|${String(d.folio).trim()}`;
    deAntes.add(k);
    info.set(k, { nombre: d.nombre, tipoPago: d.tipoPago, nombreTipoMovimiento: d.nombreTipoMovimiento, saldoActual: 0, liquidadaEl: d.liquidadaEl });
    ppd.push({ serieVenta: d.serie, folioVenta: d.folio, cobros: [] });
  }
  const desdeInicio = await _cobrosDesdeInicio(rfc, ppd);
  if (deAntes.size) {
    const deEllas = [...desdeInicio].filter(([k]) => deAntes.has(k));
    const revisadas = await sinCanceladas(deEllas.map(([, c]) => c));
    deEllas.forEach(([k], i) => desdeInicio.set(k, revisadas[i]));
  }
  const sinHistorial = [];
  let anterioresSinConfirmar = 0;
  const facturadasMemoria = [];
  for (const cRango of ppd) {
    const k = _clave(cRango);
    const koreInfo = info.get(k);
    const historial = desdeInicio.get(k)?.cobros?.length ? desdeInicio.get(k).cobros : null;
    if (deAntes.has(k)) {
      const h = desdeInicio.get(k);
      if (!h) { anterioresSinConfirmar++; continue; } // Kore no respondió: no se sabe si ya se facturó
      if (h.serieFactura) { facturadasMemoria.push({ k, factura: `${_serieK(h.serieFactura)}-${String(h.folioFactura ?? '').trim()}` }); continue; }
      // Saldada sin ningún cobro (nota de crédito / bonificación; A0-260100817, A0-261002091): no pagó nada.
      if (!historial) continue;
    }
    // Sin historial de Kore: solo los cobros del rango → se avisa (2026-12-15, pedido del usuario).
    if (!historial) sinHistorial.push(`${_serieK(cRango.serieVenta)}-${String(cRango.folioVenta ?? '').trim()}`);
    const c = historial ? { ...cRango, cobros: historial } : cRango;
    const { importe, fp } = _pagadoNeto(c);
    if (importe <= 0.005) continue; // solo entregó saldo a favor (o nada): no pagó

    // Solo las SALDADAS van a PENDIENTE GENERAR FACTURA; las que todavía deben
    // abonos van aparte, a CON PENDIENTES DE PAGO (2026-11-13, usuario: "en las
    // pendientes por facturar solo deben mostrarse las saldadas y aparte las que
    // aún deben abonos"). Mismo criterio que detectarDepositosPendientesFactura.
    // Sin saldo de Kore (no respondió) no se puede confirmar que esté saldada →
    // va con las pendientes de pago y se avisa.
    const saldoRem = koreInfo.saldoActual != null ? _r2(Number(koreInfo.saldoActual) || 0) : null;
    const saldada = saldoRem != null && Math.abs(saldoRem) < 0.005;
    if (saldoRem == null) sinSaldo++;
    const destino = saldada ? saldadas : conSaldo;
    // El saldo de la remisión va solo en su primer renglón (si se parte en
    // banco + efectivo no se suma dos veces en el TOTAL).
    let saldoPendiente = saldada ? 0 : saldoRem;
    const saldoFila = () => { const s = saldoPendiente; if (!saldada) saldoPendiente = null; return s; };
    const serie = _serieK(c.serieVenta);
    const folio = String(c.folioVenta ?? '').trim();
    // Nota FACTURA CANCELADA (2026-12-28): va en la descripción para que salga igual en pantalla y en el Excel.
    const cancelada = (deAntes.has(k) ? desdeInicio.get(k) : cRango)?.facturaCancelada ?? null;
    const nota = cancelada ? ` — FACTURA CANCELADA ${cancelada.folio}` : '';
    const conNota = cancelada ? { facturaCancelada: { folio: cancelada.folio, uuid: cancelada.uuid ?? null } } : {};
    // Monto de formas distintas al efectivo (transferencia, tarjeta, cheque, depósito).
    const noEfectivo = _r2((fp?.transferencia || 0) + (fp?.tarjeta || 0) + (fp?.cheque || 0) + (fp?.depositoEfectivo || 0));
    const soloEfectivo = _r2(importe - noEfectivo);
    // Día del cobro (2026-11-13): el último cobro de Kore dentro del rango, no la
    // creación de la remisión (MARINA LOPEZ A0-261004828, creada el 28-oct y
    // pagada el 12-nov, salía el 28-oct y su pago no contaba como PAGO INICIAL;
    // y el depósito de un pago MIXTO se buscaba ±15 días de la creación).
    // Del rango del reporte; las saldadas antes del rango, su último cobro.
    const fechasCobro = ((deAntes.has(k) ? c.cobros : cRango.cobros) ?? []).map(x => new Date(x.fecha)).filter(x => !isNaN(x));
    const fechaCobro = fechasCobro.length ? new Date(Math.max(...fechasCobro))
      : c.fechaCreacion ? new Date(c.fechaCreacion) : new Date();

    // Si hay un pago no-efectivo, buscar el depósito en Bancos por importe ±$5
    // dentro de ±15 días del cobro. Si hay exactamente uno → separar en dos
    // renglones (banco con ID NUMO + efectivo S/R).
    if (noEfectivo > 0) {
      const bancosMatch = await BankMovement.find({
        isActive: { $ne: false },
        deposito: { $gte: noEfectivo - 5, $lte: noEfectivo + 5 },
        fecha: {
          $gte: new Date(fechaCobro.getTime() - 15 * 86400000),
          $lte: new Date(fechaCobro.getTime() + 15 * 86400000),
        },
        $or: [{ erpLinks: { $exists: false } }, { erpLinks: { $size: 0 } }, { 'erpLinks.folioExterno': folio }],
      }).select('fecha concepto deposito banco folio').lean();

      if (bancosMatch.length === 1) {
        const b = bancosMatch[0];
        const fpBanco = {};
        if (fp?.transferencia)    fpBanco.transferencia    = fp.transferencia;
        if (fp?.tarjeta)          fpBanco.tarjeta          = fp.tarjeta;
        if (fp?.cheque)           fpBanco.cheque           = fp.cheque;
        if (fp?.depositoEfectivo) fpBanco.depositoEfectivo = fp.depositoEfectivo;
        destino.push({
          fecha:       b.fecha ?? null,
          ...conNota,
          descripcion: `${b.concepto ?? `TRANSFERENCIA REM ${serie}-${folio}`}${nota}`,
          importe:     noEfectivo,
          aplicado:    noEfectivo,
          banco:       b.banco ?? 'BANCO',
          formasPago:  fpBanco,
          remisiones:  [`${serie}-${folio}`],
          cliente:     koreInfo.nombre ?? '',
          idNumo:      b.folio ?? 'S/R',
          estatus:     ESTATUS_POR_FACTURAR_K,
          ppdPorFacturar: true,
          saldo:       saldoFila(),
          // Fecha del estado de cuenta (medianoche UTC), no un instante de Kore:
          // con deKore se leía como hora de México y salía un día antes (2026-11-13).
          deKore:      false,
        });
        if (soloEfectivo > 0.005) {
          const fpEfectivo = {};
          if (fp?.efectivo) fpEfectivo.efectivo = fp.efectivo;
          if (fp?.abonos)   fpEfectivo.abonos   = fp.abonos;
          if (fp?.otras)    fpEfectivo.otras     = fp.otras;
          destino.push({
            fecha:       fechaCobro,
            ...conNota,
            descripcion: `REM ${serie}-${folio}${nota}`,
            importe:     soloEfectivo,
            aplicado:    soloEfectivo,
            banco:       'S/R',
            formasPago:  fpEfectivo,
            remisiones:  [`${serie}-${folio}`],
            cliente:     koreInfo.nombre ?? '',
            idNumo:      'S/R',
            estatus:     ESTATUS_POR_FACTURAR_K,
            ppdPorFacturar: true,
            saldo:       saldoFila(),
            deKore:      true,
          });
        }
        continue;
      }
    }

    // Sin depósito identificado → un renglón S/R con la forma de pago real.
    destino.push({
      fecha:       fechaCobro,
      ...conNota,
      descripcion: `REM ${serie}-${folio}${nota}`,
      importe,
      aplicado:    importe,
      banco:       'S/R',
      formasPago:  fp ?? undefined,
      remisiones:  [`${serie}-${folio}`],
      cliente:     koreInfo.nombre ?? '',
      idNumo:      'S/R',
      estatus:     ESTATUS_POR_FACTURAR_K,
      ppdPorFacturar: true,
      saldo:       saldoFila(),
      deKore:      true,
      ...(deAntes.has(k) ? { saldadaAntes: true } : {}),
    });
  }
  if (facturadasMemoria.length) {
    await KoreRemision.bulkWrite(facturadasMemoria.map(({ k, factura }) => {
      const [serie, folio] = k.split('|');
      return { updateOne: { filter: { rfc, serie, folio }, update: { $set: { factura } } } };
    })).catch(() => {});
  }
  return { saldadas, conSaldo, sinRespuesta, sinSaldo, sinHistorial, anterioresSinConfirmar, sinRevisar: anteriores.sinRevisar, sinRevisarCanceladas };
}

// Calcula el contenido del reporte (sin guardarlo) — lo usan generar y actualizar.
// `onAvance(texto)`: en qué paso va (se ve en el historial mientras calcula).
async function _calcular({ rfc, centroCostoId, fechaInicio, fechaFin }, onAvance = async () => {}) {
  const { series, sucursal } = await _validar({ rfc, centroCostoId, fechaInicio, fechaFin });
  fechaFin = fechaFin || fechaInicio;

  const advertencias = [];
  // Hoy / ayer aún no los trae la descarga nocturna → directo de Kore (2026-10-30).
  await onAvance('Trayendo de Kore las facturas de hoy / ayer…');
  const recientes = await traerFacturasRecientes({ series, fechaInicio, fechaFin });
  if (recientes.error) {
    advertencias.push(`No se pudieron traer de Kore las facturas del ${recientes.dias.join(' y ')} (${recientes.error}) — pueden faltar las de ese día hasta la descarga de la noche; vuelve a actualizarlo más tarde.`);
  }
  await onAvance('Buscando facturas del periodo…');
  const facturas = await _facturasDelRango({ rfc, series, fechaInicio, fechaFin });
  await onAvance(`Depósitos de ${facturas.length} factura(s) — consultando Kore…`);
  const movimientosMostrador = await _movimientosMostradorSinPoliza({ rfc, facturas });
  const sinEstatus = movimientosMostrador.flatMap(f => f.depositos ?? []).filter(d => d.ppdPorFacturar === null);
  if (sinEstatus.length) {
    advertencias.push(`Kore no respondió el estatus de las remisiones de ${sinEstatus.length} depósito(s) (ID NUMO ${sinEstatus.map(d => d.idNumo).join(', ')}) — se muestran igual, pero no se pudo confirmar que sean PPD por facturar; vuelve a actualizarlo más tarde.`);
  }
  // También los de fecha anterior identificados dentro del rango (2026-10-23).
  await onAvance('Pendientes de generar factura — consultando Kore…');
  // Acumulados desde el inicio del año (2026-10-30): todo lo que sigue sin factura.
  const pendientes = await detectarDepositosPendientesFactura({ rfc, series, fechaInicio, fechaFin, incluirIdentificados: true, acumuladoDesde: PENDIENTES_DESDE });
  if (pendientes.remisionesSinRespuesta) {
    advertencias.push(`Kore no respondió ${pendientes.remisionesSinRespuesta} remisión(es) — "PENDIENTE GENERAR FACTURA" puede estar incompleta; vuelve a generarlo más tarde.`);
  }
  // S/R: remisiones PPD por facturar del rango que NO tienen depósito en Bancos (2026-11-13).
  const remisionesBancos = new Set([
    ...pendientes.depositos.flatMap(d => d.remisiones ?? []),
    ...(pendientes.depositosConSaldo ?? []).flatMap(d => d.remisiones ?? []),
  ]);
  await onAvance('Remisiones sin depósito en Bancos — consultando Kore…');
  const pendientesKore = await _pendientesKore({ rfc, series, fechaInicio, fechaFin, remisionesBancos }).catch(err => {
    advertencias.push(`No se pudieron consultar cobros de Kore para remisiones sin depósito (${err?.message}) — pueden faltar renglones S/R; vuelve a actualizarlo más tarde.`);
    return { saldadas: [], conSaldo: [], sinRespuesta: 0, sinSaldo: 0 };
  });
  if (pendientesKore.sinHistorial?.length) {
    const n = pendientesKore.sinHistorial.length;
    const ej = pendientesKore.sinHistorial.slice(0, 5).join(', ') + (n > 5 ? '…' : '');
    advertencias.push(`Kore no respondió los cobros desde el inicio de ${n} remisión(es) sin depósito en Bancos (${ej}) — su importe es solo lo cobrado en el rango del reporte, no todo lo pagado; vuelve a actualizarlo más tarde.`);
  }
  if (pendientesKore.anterioresSinConfirmar || pendientesKore.sinRevisar) {
    const n = (pendientesKore.anterioresSinConfirmar || 0) + (pendientesKore.sinRevisar || 0);
    advertencias.push(`No se pudo confirmar con Kore si ${n} remisión(es) saldada(s) en días anteriores ya tienen factura — pueden faltar en "PENDIENTE GENERAR FACTURA"; vuelve a actualizarlo más tarde.`);
  }
  if (pendientesKore.sinRevisarCanceladas) {
    advertencias.push(`No se pudieron revisar las facturas canceladas (${pendientesKore.sinRevisarCanceladas}) — pueden faltar en "PENDIENTE GENERAR FACTURA" las ventas con la factura cancelada; vuelve a actualizarlo más tarde.`);
  }
  if (pendientesKore.sinSaldo) {
    advertencias.push(`Kore no respondió el saldo de ${pendientesKore.sinSaldo} remisión(es) sin depósito en Bancos — van en "CON PENDIENTES DE PAGO" porque no se pudo confirmar que estén saldadas; vuelve a actualizarlo más tarde.`);
  }

  const depositosEfectivoSinAsociar = await detectarDepositosEfectivoSinAsociar({ fechaInicio, fechaFin });

  // A nombre de quién salió cada factura (CTE FACTURADO de REF. / FACT ESPECIALES).
  const receptorDe = new Map(facturas.map(f => [f.uuid, f.receptor?.nombre ?? null]));
  for (const m of movimientosMostrador) m.receptorNombre = receptorDe.get(String(m.uuid ?? '').toUpperCase()) ?? null;

  // Cobros en EFECTIVO / SALDO A FAVOR de Kore de cada global (2026-10-29).
  const globales = facturas.filter(f => (f.receptor?.rfc ?? '').trim().toUpperCase() === RFC_PUBLICO_GENERAL);
  const textoCobrosCaja = `Cobros en efectivo / saldo a favor de ${globales.length} global(es) — consultando Kore…`;
  await onAvance(textoCobrosCaja);
  const cobrosCaja = await _conRondas(() => cobrosCajaDeGlobales({ rfc, facturas: globales }), onAvance, textoCobrosCaja);
  if (cobrosCaja.sinRespuesta) {
    advertencias.push(`Kore no respondió ${cobrosCaja.sinRespuesta} consulta(s) de cobros en efectivo / saldo a favor de las facturas globales — pueden faltar renglones; vuelve a actualizarlo más tarde.`);
  }

  await onAvance('Buscando refacturaciones…');
  await _marcarOtrasFacturas([...movimientosMostrador, ...cobrosCaja.porFactura], fechaInicio);

  const datos = {
    movimientosMostrador,
    cobrosCajaGlobales: cobrosCaja.porFactura,
    // Solo saldadas; las que aún deben abonos van a pendientes de pago (2026-11-13).
    depositosPendientesFactura: [...pendientes.depositos, ...pendientesKore.saldadas],
    depositosPendientesPago:    [...(pendientes.depositosConSaldo ?? []), ...pendientesKore.conSaldo],
    depositosEfectivoSinAsociar,
  };

  // Remisiones cobradas en la caja de otro almacén (2026-10-30, "A0 COBRADAS EN PUERTO").
  const textoOtraCaja = 'Cobros en la caja de otro almacén — consultando Kore…';
  await onAvance(textoOtraCaja);
  const otraCaja = await _conRondas(() => cobrosEnOtraCaja({ rfc, datos }), onAvance, textoOtraCaja);
  datos.cobrosOtraCaja = otraCaja.cobros;
  datos.remisionesSoloOtraCaja = otraCaja.soloOtraCaja ?? [];
  if (otraCaja.sinRespuesta) {
    advertencias.push(`Kore no respondió ${otraCaja.sinRespuesta} remisión(es) al buscar cobros en la caja de otro almacén — esa pestaña puede estar incompleta; vuelve a actualizarlo más tarde.`);
  }

  // Historial de abonos de cada remisión hasta que quedó saldada (2026-11-10).
  await onAvance('Historial de abonos de las remisiones — consultando Kore…');
  const abonos = await agregarHistorialAbonos({ rfc, datos });
  if (abonos.sinRespuesta) {
    advertencias.push(`Kore no respondió el historial de abonos de ${abonos.sinRespuesta} remisión(es) — esas salen sin sus abonos; vuelve a actualizarlo más tarde.`);
  }
  return { sucursal, fechaFin, datos, resumen: _resumen(datos), advertencias: advertencias.length ? advertencias : null };
}

const _userId = user => (user?.dbId ? parseInt(user.dbId, 10) : null);

// ── Reintento por rondas cuando Kore responde 429 (2026-11-24) ───────────────
// Reporte 93 (30-sep): Kore saturado ("Too many requests") rechazó 1 remisión
// en sus 3 intentos y el reporte salió con aviso. Si un paso deja consultas
// sin respuesta, se espera lo que pide Kore (~10 s) y se repite el paso, hasta
// 2 rondas; el aviso solo sale si siguen faltando. Solo en pasos que al
// repetirse vuelven a Kore únicamente por lo que falló (lo demás está en la
// caché de 20 min de erp-sync o en kore_remisiones): cobros de caja de las
// globales y cobros en otra caja. El historial de abonos NO: volvería a
// preguntar todas las remisiones no liquidadas. Sin 429 no agrega tiempo.
const RONDAS_REINTENTO = 2;
let _esperaRondaMs = 11000; // "retry after" típico de Kore (10.8 s el 24-nov) + 1 s
const _dormir = ms => new Promise(r => setTimeout(r, ms));

async function _conRondas(paso, onAvance, texto) {
  let r = await paso();
  for (let ronda = 1; r.sinRespuesta && ronda <= RONDAS_REINTENTO; ronda++) {
    await onAvance(`${texto.replace(/…$/, "")} (Kore no respondió ${r.sinRespuesta}, reintentando ${ronda}/${RONDAS_REINTENTO} en unos segundos…)`);
    await _dormir(_esperaRondaMs);
    r = await paso();
  }
  return r;
}
/** Pruebas: sin esperar 11 s por ronda. */
const _setEsperaRonda = ms => { _esperaRondaMs = ms; };

// ── Cálculo en segundo plano (2026-10-29) ─────────────────────────────────────
// Con cientos de remisiones Kore responde 429 y el cálculo tarda minutos: la
// pantalla cortaba la petición y el reporte nunca se guardaba (caso reporte
// 37). Ahora el reporte se guarda de inmediato con estado "calculando" (con su
// avance) y se completa solo; si el servidor se reinicia a medio cálculo,
// syncModels lo marca como error.
const _enCurso = new Map(); // id → promesa (para esperar en pruebas)

function _enSegundoPlano(id, calcular) {
  const avance = texto => ReportePorFacturar.update({ avance: texto }, { where: { id } }).catch(() => {});
  const p = (async () => {
    try {
      const cambios = await calcular(avance);
      await ReportePorFacturar.update({ ...cambios, estado: 'listo', avance: null, error: null, calculoFin: new Date() }, { where: { id } });
    } catch (err) {
      await ReportePorFacturar.update({ estado: 'error', avance: null, error: err?.message ?? String(err), calculoFin: new Date() }, { where: { id } }).catch(() => {});
    } finally {
      _enCurso.delete(id);
    }
  })();
  _enCurso.set(id, p);
  return p;
}

/** Espera a que termine el cálculo en curso de un reporte (pruebas). */
const _esperar = id => _enCurso.get(Number(id)) ?? Promise.resolve();

// Sin duplicados (2026-11-24): los reportes 87 y 88 (21-oct, Todas) se crearon
// con 0.2 s de diferencia desde el mismo navegador y los dos consultaban Kore
// a la vez (429, más lento). Mientras uno igual (empresa + sucursal + fechas)
// se está creando o calculando, "Generar" devuelve ese mismo en vez de otro.
// Se registra antes del primer await para que dos peticiones simultáneas no
// pasen las dos.
const _generando = new Map(); // clave → promesa con el id del reporte

// Con varios procesos (cluster, como testnumo con 2 workers) la memoria de
// arriba no se comparte: el 24-nov en testnumo 2, 5 y 10 peticiones iguales
// crearon 2 reportes (uno por proceso). Por eso además se revisa en Postgres,
// con un candado por empresa + sucursal + fechas: dentro de la transacción,
// si ya hay uno igual calculando (empezado hace menos de 3 h — uno más viejo
// se da por atorado) se devuelve ese; si no, se crea.
const VENTANA_CALCULANDO_MS = 3 * 60 * 60 * 1000;

async function _buscarOCrear({ rfc, centroCostoId, sucursal, fechaInicio, fechaFin }, user) {
  const centro = centroCostoId ? Number(centroCostoId) : null;
  const seq = ReportePorFacturar.sequelize;
  return seq.transaction(async transaction => {
    await seq.query('SELECT pg_advisory_xact_lock(hashtext(:clave))', {
      replacements: { clave: `reportes_por_facturar|${rfc}|${centro ?? ''}|${fechaInicio}|${fechaFin}` }, transaction,
    });
    const existente = await ReportePorFacturar.findOne({
      where: {
        rfc, centroCostoId: centro, fechaInicio, fechaFin, estado: 'calculando', eliminadoEn: null,
        calculoInicio: { [Op.gte]: new Date(Date.now() - VENTANA_CALCULANDO_MS) },
      },
      order: [['id', 'DESC']],
      transaction,
    });
    if (existente) return { reporte: existente, nuevo: false };
    const reporte = await ReportePorFacturar.create({
      rfc, centroCostoId: centro, sucursal, fechaInicio, fechaFin,
      datos: null, resumen: null, advertencias: null, estado: 'calculando', avance: 'Iniciando…',
      creadoPorId: _userId(user), calculoInicio: new Date(), calculoFin: null,
    }, { transaction });
    return { reporte, nuevo: true };
  });
}

async function generar({ rfc, centroCostoId, fechaInicio, fechaFin }, user) {
  const clave = [rfc, centroCostoId ? Number(centroCostoId) : '', fechaInicio, fechaFin || fechaInicio].join('|');
  const previo = _generando.get(clave);
  if (previo) {
    const idPrevio = await previo.catch(() => null);
    // Si ya lo eliminaron (obtener → NotFound) se crea uno nuevo.
    if (idPrevio != null) {
      const r = await obtener(idPrevio).catch(err => (err instanceof NotFoundError ? null : Promise.reject(err)));
      if (r) return r;
    }
  }
  const creado = (async () => {
    const { sucursal, fechaFin: fin } = await _validar({ rfc, centroCostoId, fechaInicio, fechaFin });
    const { reporte, nuevo } = await _buscarOCrear({ rfc, centroCostoId, sucursal, fechaInicio, fechaFin: fin }, user);
    // Ya lo está calculando otro proceso del cluster: se devuelve ese.
    if (!nuevo) return reporte.id;
    _enSegundoPlano(reporte.id, async avance => {
      const { sucursal: suc, datos, resumen, advertencias } = await _calcular({ rfc, centroCostoId, fechaInicio, fechaFin: fin }, avance);
      return { sucursal: suc, datos, resumen, advertencias };
    }).finally(() => { if (_generando.get(clave) === creado) _generando.delete(clave); });
    return reporte.id;
  })();
  _generando.set(clave, creado);
  // Si falla la validación o el guardado no se queda bloqueada la clave.
  creado.catch(() => { if (_generando.get(clave) === creado) _generando.delete(clave); });
  return obtener(await creado);
}

/**
 * Actualizar (2026-10-23, pedido del usuario): vuelve a consultar Bancos y
 * Kore con la misma sucursal y fechas y reemplaza los datos del MISMO reporte
 * (no crea otro); guarda quién y cuándo lo actualizó. En segundo plano: los
 * datos anteriores se siguen viendo hasta que termina.
 */
async function actualizar(id, user) {
  const r = await ReportePorFacturar.findByPk(id);
  if (!r || r.eliminadoEn) throw new NotFoundError('Reporte');
  if (r.estado === 'calculando') throw new ConflictError('El reporte ya se está calculando');
  await r.update({ estado: 'calculando', avance: 'Iniciando…', error: null, calculoInicio: new Date(), calculoFin: null });
  const params = { rfc: r.rfc, centroCostoId: r.centroCostoId, fechaInicio: r.fechaInicio, fechaFin: r.fechaFin };
  _enSegundoPlano(r.id, async avance => {
    const { sucursal, datos, resumen, advertencias } = await _calcular(params, avance);
    return { sucursal, datos, resumen, advertencias, actualizadoPorId: _userId(user), actualizadoEn: new Date() };
  });
  return obtener(r.id);
}

const _incluirCreador = [
  { model: User, as: 'creadoPor', attributes: ['nombre', 'email'] },
  { model: User, as: 'actualizadoPor', attributes: ['nombre', 'email'] },
];

// Historial paginado, más recientes primero (5 por página en la pantalla).
async function listar({ rfc, page = 1, limit = 5 } = {}) {
  const lim  = Math.min(Math.max(parseInt(limit, 10) || 5, 1), 100);
  const pag  = Math.max(parseInt(page, 10) || 1, 1);
  const { rows, count } = await ReportePorFacturar.findAndCountAll({
    where:      { ...(rfc ? { rfc } : {}), eliminadoEn: null },
    attributes: { exclude: ['datos'] },
    include:    _incluirCreador,
    order:      [['createdAt', 'DESC'], ['id', 'DESC']],
    limit:      lim,
    offset:     (pag - 1) * lim,
  });
  return { data: rows, total: count, page: pag, limit: lim };
}

async function obtener(id) {
  const r = await ReportePorFacturar.findByPk(id, { include: _incluirCreador });
  if (!r || r.eliminadoEn) throw new NotFoundError('Reporte');
  const json = r.toJSON();
  return {
    ...json,
    // Pestañas con el formato del Excel "MOSTRADOR 2026" del usuario (2026-10-29).
    secciones: armarSecciones(json.datos, await _sucursalPorSerie(), { fechaFin: json.fechaFin }),
    tablas: {
      ...tablasMostrador(json.datos),
      pendientesPago:    json.datos?.depositosPendientesPago ?? [],
      depositosEfectivo: json.datos?.depositosEfectivoSinAsociar ?? [],
    },
  };
}

/** Borrado lógico: deja de verse en el historial, guarda quién y cuándo. */
async function eliminar(id, user) {
  const r = await ReportePorFacturar.findByPk(id);
  if (!r || r.eliminadoEn) throw new NotFoundError('Reporte');
  await r.update({ eliminadoEn: new Date(), eliminadoPorId: _userId(user) });
  return { ok: true, id: r.id };
}

// Nombre de la sucursal de cada serie (A0 → CEDIS), para hojas y pestañas.
async function _sucursalPorSerie() {
  const ccBySerie = await centrosSvc.resolveBySerieMap().catch(() => ({}));
  const porSerie = new Map(Object.entries(ccBySerie ?? {}).map(([s, c]) => [String(s).trim().toUpperCase(), c?.sucursal ?? null]));
  return serie => porSerie.get(serie) ?? null;
}

/**
 * Excel de una pestaña (`seccion`: mostrador, ref, especiales, ficha,
 * efectivo — 2026-10-29) o de todas si no viene.
 */
async function excel(id, seccion) {
  if (seccion && !SECCIONES[seccion]) throw new BadRequestError('Sección inválida');
  const r = await obtener(id);
  if (!r.datos) throw new ConflictError('El reporte todavía se está calculando');
  const workbook = new ExcelJS.Workbook();
  if (!agregarHojasSeccion(workbook, r.secciones, seccion, { fechaInicio: r.fechaInicio, fechaFin: r.fechaFin, sucursal: r.sucursal })) {
    workbook.addWorksheet(seccion ? SECCIONES[seccion].hoja : 'POR FACTURAR').addRow(['Sin depósitos en esta sección para el rango.']);
  }
  const rango = r.fechaInicio === r.fechaFin ? r.fechaInicio : `${r.fechaInicio}_${r.fechaFin}`;
  const sucursal = String(r.sucursal ?? 'Todas').replace(/[^\w-]+/g, '_');
  const parte = seccion ? `_${SECCIONES[seccion].hoja.replace(/\s+/g, '_')}` : '';
  // Hoja RESUMEN: celdas de la venta combinadas a lo alto de sus abonos (2026-11-12).
  return { buffer: aplicarCombinadas(await workbook.xlsx.writeBuffer(), workbook), filename: `Por_facturar${parte}_${sucursal}_${rango}.xlsx` };
}

module.exports = { generar, actualizar, listar, obtener, eliminar, excel, _movimientosMostradorSinPoliza, _facturasDelRango, _esperar, _setEsperaRonda };
