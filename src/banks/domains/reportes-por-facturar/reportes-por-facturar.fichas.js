'use strict';

/**
 * reportes-por-facturar.fichas.js
 * ─────────────────────────────────────────────────────────────────────────────
 * "Fichas de efectivo" (Reportes, 2026-11-04, pedido del usuario con la foto
 * de su ficha de entrega de efectivo a traslado de valores). 2026-11-05: ya
 * no se eligen facturas globales — solo SUCURSAL y RANGO de fechas (más banco
 * y denominaciones, que captura la pantalla). La ficha suma el efectivo de la
 * CAJA de la sucursal en cada día del rango (corte de caja de Kore — lo que
 * ampara la global no incluye la cobranza y no cuadraba):
 *
 *   cobros con claveCentro = serie de la sucursal y fecha (día MX) = ese día
 *   (`/desgloses-cobro/almacen?centro=`), solo la parte en EFECTIVO:
 *   2026-11-25 (pedido del usuario) — renglones según el TIPO de venta en Kore
 *   (nombreTipoMovimiento / tipoPago de /cuentas-pendientes, memoria kore_remisiones):
 *     • Efectivo facturado:      venta de contado PUE ya facturada que quedó
 *       cobrada en su totalidad (sin saldo pendiente). Ticket (CBT) y contra
 *       entrega (CCE) facturados entran aquí sin preguntar a Kore.
 *     • Consignación facturada (consignacionFacturada): cobros de una venta de
 *       CONSIGNACIÓN (PPD o PUE) que ya está facturada, liquide o no.
 *     • Cobranza facturado (clave cobranzaEfectivo): venta PPD facturada — el
 *       cobro genera complemento de pago —, liquide o no.
 *     • Abonos en efectivo:      cualquier otro cobro FACTURADO que deja SALDO PENDIENTE
 *       (el saldo después del cobro y de la bonificación que Kore aplica en el
 *       mismo momento, p. ej. BON 4%).
 *     • Efectivo consignación SIN factura (clave efectivoPorFacturar): ya NO
 *       suma al total a entregar; va al final del anexo con su desglose.
 *       Incluye cualquier venta sin factura, liquidada o con saldo pendiente (2026-12-28).
 *     • Venta miscelánea:        cobros MIS ("TIENDITA TYC"), facturados o no.
 *     • Cobros de otras sucursales (2026-11-06, pedido del usuario): cualquier
 *       cobro o abono en efectivo de una remisión de OTRA sucursal hecho en esta
 *       caja (Puerto 31-oct: remisiones y abonos de CEDIS $10,785.42). Va antes
 *       que las demás clasificaciones; la póliza los lleva a la otra sucursal o a Cobranza.
 *     • APA = aplicación de saldo a favor: no es dinero nuevo → fuera.
 *   menos salidas de la caja ese día (`/desgloses-salidas/caja`):
 *     • Devoluciones en efectivo (RETD), retiro de efectivo (RETEF, 2026-11-06:
 *       Reforma 31-oct $2,601.03 — la póliza ya lo resta) y faltante en el cierre (RPF).
 *       "Salida por Transferencia" (ST) y "CIERRE CAJA" (CIC) NO restan.
 *   Informativos (no suman): depósito en efectivo (no pasa por la caja) y
 *   saldo a favor aplicado.
 *
 * Verificado contra la ficha física de CONSTRUCASA (C0): 31-oct $83,405.41 −
 * RETD $215.47 − RPF $0.55 = $83,189.39 (ficha $83,189.00); 1-nov $17,039.26 −
 * RPF $0.01 = $17,039.25 (ficha $17,039).
 */

const CFDI       = require('../../../visor/models/CFDI');
const centrosSvc = require('../centros-costo/centros-costo.service');
const { obtenerDesglosesCobroAlmacenPorCentro, obtenerDesglosesSalidasCajaPorAlmacen, obtenerDesglosesCobroPorFactura, obtenerCuentaTicket, obtenerSaldosFavorPorCentro,
  obtenerSaldosFavor, obtenerDesglosesCobroAlmacen } = require('../erp/erp-sync.service');
const { traerFacturasRecientes } = require('./reportes-por-facturar.facturas-kore');
const { infoRemisiones } = require('../erp/kore-remisiones.service');
const { BadRequestError } = require('../../shared/errors/AppError');

const MAX_DIAS_RANGO = 31;
// Ficha (2026-11-05, decisión del usuario): ~3 s por día en Kore, consultados uno por uno — con
// más días la petición se acerca al tiempo de espera de nginx (60 s).
const MAX_DIAS_FICHA = 10;
const canceladas = require('./reportes-por-facturar.fichas-canceladas');
const { agregarPagoMixto } = require('./reportes-por-facturar.fichas-pago-mixto');
const { formaDeNombre } = require('../cfdi-mapping/mostrador.service');
const FECHA_RE = /^\d{4}-\d{2}-\d{2}$/;
const RFC_PUBLICO_GENERAL = 'XAXX010101000';
/**
 * ¿Factura GLOBAL? (2026-11-26) No basta el RFC genérico: Kore timbra facturas individuales a
 * XAXX010101000 con el nombre del cliente (Atzompa E0-261100257, ABRAHAM PACHECO, contra entrega).
 * Copia de Kore (ERP): manda su campo `Global` (CFDI.global, guardado desde jun-2026). Copia del
 * SAT: RFC genérico + nodo InformacionGlobal del XML (o, sin él, el nombre "PUBLICO EN GENERAL").
 */
const _esGlobal = c => (c?.source === 'ERP'
  ? c.global === true
  : _serie(c?.receptor?.rfc) === RFC_PUBLICO_GENERAL
    && (c.global === true || !!c.informacionGlobal?.periodicidad || /P[UÚ]BLICO\s+EN\s+GENERAL/i.test(String(c.receptor?.nombre ?? ''))));
const CAMPOS_GLOBAL = 'receptor global informacionGlobal';
// Suman al total a entregar (las salidas restan).
// miscelaneaEfectivo (2026-11-05): ventas MISCELÁNEA (MIS, 'TIENDITA TYC') en su propio renglón — antes caían en por facturar.
// Orden (2026-11-25, pedido del usuario): efectivo facturado, consignación facturada, cobranza
// facturado, abonos, venta miscelánea, otras sucursales; luego lo que se resta.
// ventaAgregada (2026-12-17, botón "Ventas"): venta quitada de la ficha de otro día que se agrega a ésta.
const ENTRADAS = ['efectivoFacturado', 'consignacionFacturada', 'cobranzaEfectivo', 'abonosEfectivo', 'miscelaneaEfectivo', 'cobroOtraSucursal', 'ventaAgregada'];
// retiroEfectivo (RETEF) ya NO resta (2026-11-26, decisión del usuario): Kore no dice para qué es y
// los grandes salen del efectivo acumulado de días anteriores (CEDIS 20-nov RET-261113428 $278,200
// a las 09:59). Va como informativo y en el anexo.
// pagoGastos (PG) y pagoViaticos (PV): efectivo que sale de la caja — restan (2026-11-26, decisión del usuario).
// 2026-12-17 (pedido del usuario: "no restes nada y solo pon una leyenda"): las salidas YA NO RESTAN del
// total a entregar; salen como leyenda informativa ("los gastos del día fueron…"). Fichas guardadas antes
// (sin `salidasInformativas`) conservan su total, que sí las restaba.
const SALIDAS = ['devoluciones', 'pagoGastos', 'pagoViaticos', 'faltante'];
// Dotaciones de caja (2026-12-17, pedido del usuario, "solo es informativo"): transferencias entre cajas de
// Kore (/transferencias/reportes/buscar) que tocan una caja de la serie ese día. dotacionFondo = fondo al
// abrir caja ("dotación por traslado"); regresoFondo = el fondo que regresa a gerencia ("RETIRO POR
// DOTACION"); dotacionGastos = reposición / pago de gastos (CAJA GENERAL CP → sucursal); dotacionViaticos =
// transferencias por viáticos. Nunca suman ni restan.
const DOTACIONES = ['dotacionFondo', 'regresoFondo', 'dotacionGastos', 'dotacionViaticos'];
// bonificacionGlobal (2026-11-26): BN de las globales — lo cobrado que no se factura ni se deposita.
// saldoFavorDevolucion (2026-11-27): devolución sobre un pago en efectivo antes de timbrar la global
// que quedó como saldo a favor del cliente — el dinero sigue en la caja pero no está facturado.
// efectivoCobrado (2026-11-27, pedido del usuario: casilla "ver también el total de efectivo cobrado"):
// todo el efectivo cobrado en la caja ese día (facturado o no, incl. otras sucursales y misceláneas),
// tal como lo registra Kore, antes de BN, devoluciones y salidas. No suma al total a entregar.
// recibido* (2026-11-27, pedido del usuario: resumen "Recibí efectivo" como su Excel POR FACTURAR, por
// día de cobro): el efectivo cobrado del día separado en mostrador / cobranza / otras sucursales.
// devolucionSinFactura (2026-12-14, pedido del usuario): retiro por devolución y/o cancelación (RETD) de una
// venta SIN factura (al momento del retiro): ese cobro nunca sumó en la ficha (va al anexo), así que
// el retiro no se resta; sale como "saldo a favor por devolución o cancelación sin factura".
const INFORMATIVOS = ['retiroEfectivo', 'depositoEfectivo', 'saldoFavor', 'bonificacionGlobal', 'saldoFavorDevolucion', 'devolucionSinFactura', 'efectivoCobrado',
  'recibidoMostrador', 'recibidoCobranza', 'recibidoOtrasSucursales',
  // recibidoDiasAnteriores (2026-11-27, pedido del usuario): lo cobrado en días anteriores que suma hoy
  // porque hoy se timbró su global (importe cobrado, antes de BN). Solo referencia.
  'recibidoDiasAnteriores',
  // mostradorKoreEfectivo (2026-11-27, pedido del usuario: "Mostrador Kore - Efectivo" de su Excel, CEDIS
  // 23-nov 584,270.49): lo facturado en efectivo (sin BN) de las globales de la sucursal (y sus juntas)
  // que amparan cobros del día, completas (incluye cobros de días anteriores en esas globales).
  'mostradorKoreEfectivo',
  // contadoFacturadoEfectivo (2026-11-30, pedido del usuario: hoja CONTADO FACTURADO de su Excel, CEDIS
  // 21-nov 14,276.76 = CID PACHECO A0-261103464 + MATEOS SANCHEZ A0-261100733): efectivo cobrado ese día
  // en la caja con FACTURA INDIVIDUAL (no global); "Mostrador Kore - Efectivo" solo cuenta globales.
  'contadoFacturadoEfectivo',
  // pendienteFacturarEfectivo (2026-12-23, pedido del usuario: "¿no en Recibí efectivo sí debería sumar?",
  // FERROCARRIL 23-dic $37,169.83): efectivo de mostrador cobrado ese día que aún no tiene factura. Suma en
  // "Recibí efectivo", nunca en el total a depositar. Ver _pendienteFacturar.
  'pendienteFacturarEfectivo', ...DOTACIONES,
  // ventaQuitada (2026-12-17, botón "Ventas"): venta facturada quitada de la ficha con su motivo; no suma.
  'ventaQuitada'];
// Efectivo de consignación SIN factura (2026-11-25): no suma al total; va al final del anexo.
// cobroOtraSucursalSinFactura (2026-11-26, pedido del usuario; Atzompa E0-261102072 cobrada en
// CEDIS 24-nov sin factura): no suma hasta que se facture; ese día suma en ESTA caja.
// facturaCancelada (2026-12-28, pedido del usuario; ficha 12003, venta A0-261104704): cobro cuya factura está
// cancelada y no tiene otra vigente (ver fichas-canceladas.js). No suma, pero sale en su propio renglón.
const SIN_FACTURA = ['facturaCancelada', 'efectivoPorFacturar', 'cobroOtraSucursalSinFactura'];
// Sucursales que el reporte "Por facturar" del usuario lleva juntas (CEDIS con PROMOTORIA, igual que
// SUCURSALES_JUNTAS del frontend): en "Recibí efectivo" su efectivo va como mostrador, no como otra sucursal.
const SUCURSALES_JUNTAS = { CEDIS: ['I0'] };
const CONCEPTOS = [...ENTRADAS, ...SALIDAS, ...INFORMATIVOS, ...SIN_FACTURA];
// Cobros que no hace falta preguntar a Kore: ticket y contra entrega son de contado.
const ORIGEN_CONTADO = new Set(['CBT', 'CCE']);
// Ajustes sin dinero (bonificación BON/BN) que Kore aplica justo después del cobro.
const MS_AJUSTE_MISMO_COBRO = 2 * 60 * 1000;

const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;
const _serie = v => String(v ?? '').trim().toUpperCase();
const _diaMx = f => new Date(new Date(f).getTime() - 6 * 3600000).toISOString().slice(0, 10);
// Fecha de un CFDI en NUMO: ya es hora LOCAL de México "pintada con Z" (erp-transformer
// parseFechaFacturaERP y el XML del SAT) → el día es la parte de la fecha, sin restar 6 h
// (2026-11-26: I0-261100216 timbrada 25-nov 09:27 se veía 03:27; 00:00–05:59 caía al día anterior).
const _diaCfdi = f => new Date(f).toISOString().slice(0, 10);
/**
 * Día de una factura por su FECHA DE TIMBRADO (2026-11-26, pedido del usuario). Copia de Kore:
 * fechaTimbrado es instante UTC real (erp-transformer parseDate) → hora México; copia del SAT:
 * hora local del XML. Sin timbrado, la fecha del CFDI.
 */
const _diaFactura = c => {
  const ft = c?.timbreFiscalDigital?.fechaTimbrado;
  if (ft && !isNaN(new Date(ft).getTime())) return c.source === 'ERP' ? _diaMx(ft) : _diaCfdi(ft);
  return c?.fecha ? _diaCfdi(c.fecha) : null;
};
const CAMPO_TIMBRADO = 'timbreFiscalDigital.fechaTimbrado';
// Días hacia atrás que se piden a Kore para hallar cobros de otras sucursales hechos en la caja
// y facturados en una global de hoy (CEDIS: 15 días ≈ 3,300 cuentas, ~7 s).
const DIAS_OTRAS_PREVIAS = 15;
const _masDias = (dia, n) => new Date(new Date(`${dia}T00:00:00Z`).getTime() + n * 86400000).toISOString().slice(0, 10);
const _rangoCfdi = (desde, hasta = desde) => ({ $gte: new Date(`${desde}T00:00:00.000Z`), $lte: new Date(`${hasta}T23:59:59.999Z`) });
const _rangoDate = (desde, hasta) => ({ desde: new Date(`${desde}T00:00:00.000Z`), hasta: new Date(`${hasta}T23:59:59.999Z`) });
const _dias = (a, b) => Math.round((new Date(`${b}T00:00:00Z`) - new Date(`${a}T00:00:00Z`)) / 86400000) + 1;

// Misma clasificación de formas que el reporte "Por facturar" (mostrador.service._formaPago).
function _forma(fp) {
  const nombre = fp?.nombre ?? fp?.nombreFormaPago ?? '';
  if (/saldo\s*a\s*favor|anticipo/i.test(nombre)) return 'saldoFavor';
  // Puntos de lealtad: Kore a veces los manda con clave 01, pero no son efectivo
  // (C0 1-nov: $50.78 de PUNTOS hacían que no cuadrara con la ficha).
  if (/puntos/i.test(nombre)) return null;
  if (/dep[oó]sito/i.test(nombre)) return 'depositoEfectivo';
  if (String(fp?.claveSat ?? '').trim() === '01' || /efectivo/i.test(nombre)) return 'efectivo';
  return null; // tarjeta, transferencia, cheque, puntos… no van en la ficha
}

/** Facturas globales vigentes (una por UUID; manda la copia ERP). */
function _vigentesPorUuid(docs) {
  const porUuid = new Map();
  for (const c of docs) {
    const u = String(c.uuid ?? '').toUpperCase();
    if (!u) continue;
    if (!porUuid.has(u) || c.source === 'ERP') porUuid.set(u, c);
  }
  return [...porUuid.entries()]
    .filter(([, c]) => c.satStatus !== 'Cancelado' && !['Cancelado', 'Cancelacion Pendiente'].includes(c.erpStatus));
}

const _orden = (a, b) => a.dia.localeCompare(b.dia) || a.serie.localeCompare(b.serie) || String(a.folio ?? '').localeCompare(String(b.folio ?? ''), undefined, { numeric: true });

/**
 * Facturas globales (receptor público en general) vigentes de la sucursal en
 * el periodo — día en hora de México. Hoy / ayer se traen antes de Kore (la
 * descarga nocturna aún no las tiene), igual que el reporte "Por facturar".
 */
async function listarGlobales({ rfc, centroCostoId, fechaInicio, fechaFin }) {
  fechaFin = fechaFin || fechaInicio;
  if (!rfc) throw new BadRequestError('RFC requerido');
  if (!FECHA_RE.test(fechaInicio ?? '') || !FECHA_RE.test(fechaFin ?? '')) throw new BadRequestError('Fechas inválidas (formato YYYY-MM-DD)');
  if (fechaFin < fechaInicio) throw new BadRequestError('La fecha final no puede ser anterior a la inicial');
  if (_dias(fechaInicio, fechaFin) > MAX_DIAS_RANGO) throw new BadRequestError(`El rango no puede pasar de ${MAX_DIAS_RANGO} días`);

  const ccBySerieMap = await centrosSvc.resolveBySerieMap();
  const entradas = Object.entries(ccBySerieMap).filter(([, c]) => !centroCostoId || String(c.id) === String(centroCostoId));
  if (!entradas.length) throw new BadRequestError('La sucursal no tiene serie de facturación configurada');
  const series = entradas.map(([s]) => _serie(s));
  const sucursalDe = new Map(Object.entries(ccBySerieMap).map(([s, c]) => [_serie(s), c?.sucursal ?? null]));

  const advertencias = [];
  const recientes = await traerFacturasRecientes({ series, fechaInicio, fechaFin });
  if (recientes.error) {
    advertencias.push(`No se pudieron traer de Kore las facturas del ${recientes.dias.join(' y ')} (${recientes.error}) — pueden faltar las de ese día hasta la descarga de la noche.`);
  }

  const docs = await CFDI.find({
    'emisor.rfc': rfc,
    tipoDeComprobante: 'I',
    'receptor.rfc': RFC_PUBLICO_GENERAL,
    serie: { $in: series },
    fecha: _rangoCfdi(fechaInicio, fechaFin),
  }).select(`uuid serie folio fecha total satStatus erpStatus source ${CAMPOS_GLOBAL}`).lean();

  const globales = _vigentesPorUuid(docs)
    .filter(([, c]) => _esGlobal(c))
    .map(([uuid, c]) => ({
      uuid, serie: _serie(c.serie), folio: String(c.folio ?? '').trim(), fecha: c.fecha, dia: _diaCfdi(c.fecha),
      total: _r2(c.total), sucursal: sucursalDe.get(_serie(c.serie)) ?? null,
    }))
    .sort(_orden);

  return { sucursal: centroCostoId ? entradas[0][1]?.sucursal ?? null : 'Todas', fechaInicio, fechaFin, globales, advertencias: advertencias.length ? advertencias : null };
}

/**
 * Efectivo de la caja de una sucursal (serie) en un día, con el DETALLE de
 * cada cobro / salida que lo forma (2026-11-05: el usuario quiere el rastro
 * venta → factura / global → ficha).
 */
async function _corteDeCaja({ rfc, serie, dia, seriesSucursal = [serie], seriesJuntas = [], asegurarRecientes = async () => {}, transferencias = [] }) {
  const juntas = new Set(seriesJuntas.map(_serie));
  // 2026-12-17 (pedido del usuario: "las I0 cuando se haga la ficha de CEDIS no entren como cobro de otra
  // sucursal"): la sucursal JUNTA (PROMOTORIA I0 en CEDIS) es propia — su efectivo va en efectivo facturado,
  // consignación, cobranza… como el de la serie. `deSucursal` (solo las series de la sucursal) se queda para
  // buscar los cobros de días anteriores amparados por una global de hoy (las globales de I0 no son de la caja).
  const deSucursal = new Set(seriesSucursal.map(_serie));
  const propias = new Set([...deSucursal, ...juntas]);
  const montos = Object.fromEntries(CONCEPTOS.map(k => [k, 0]));
  const detalle = [];
  const fechaDesde = new Date(`${dia}T00:00:00.000-06:00`).toISOString();
  const fechaHasta = new Date(`${dia}T23:59:59.999-06:00`).toISOString();
  // Los cobros de los días anteriores (otras sucursales facturadas hoy, ver abajo) se piden a la
  // vez que los del día para no alargar la ficha (2026-11-27, usuario: "¿no tarda más?").
  const [cuentas, salidas, previasKore] = await Promise.all([
    obtenerDesglosesCobroAlmacenPorCentro({ rfc, centro: serie, fechaDesde, fechaHasta }),
    obtenerDesglosesSalidasCajaPorAlmacen({ rfc, almacen: serie, fechaDesde, fechaHasta }),
    obtenerDesglosesCobroAlmacenPorCentro({
      rfc, centro: serie,
      fechaDesde: new Date(`${_masDias(dia, -DIAS_OTRAS_PREVIAS)}T00:00:00.000-06:00`).toISOString(),
      fechaHasta: new Date(`${_masDias(dia, -1)}T23:59:59.999-06:00`).toISOString(),
    }).then(lista => ({ lista }), error => ({ error })),
  ]);

  // 2026-11-26 (pedido del usuario; CONCEPCION ESPINOSA y JUAN ALBERTO AQUINO, cobrados el
  // 23-nov y amparados por la global A0-261112740 del 24): lo que se cobró SIN factura es
  // "sin factura" en la ficha del día del cobro aunque hoy Kore ya lo muestre en una global
  // de un día POSTERIOR, y la ficha del día de esa global lo suma (consignación facturada…).
  // Las facturas de hoy / ayer aún no están en NUMO (descarga nocturna): se traen de Kore
  // solo si la ficha es de esos días o si un cobro tiene una factura que NUMO no conoce.
  const { hoy, ayer } = _hoyAyer();
  if (dia >= ayer) await asegurarRecientes();
  // Contra entrega sin factura ligada en Kore (2026-11-26, Atzompa E0-261102072 → E0-261100257).
  // Factura cancelada (2026-12-28): se busca si la venta está facturada en otra; si no, queda sin factura.
  const cuentasDia = await canceladas.resolverCanceladas({ rfc, cuentas: await _ligarContraEntrega(rfc, cuentas, serie, dia), asegurarRecientes });
  const facturasCobros = cuentasDia.filter(c => c.serieFactura)
    .map(c => `${_serie(c.serieFactura)}-${String(c.folioFactura ?? '').trim()}`);
  let { dias: diaGlobal, faltan } = await _diaDeGlobales(rfc, facturasCobros);
  if (faltan && dia < hoy && await asegurarRecientes()) ({ dias: diaGlobal } = await _diaDeGlobales(rfc, facturasCobros));
  // 2026-12-21 (pedido del usuario, MUNICIPIO VILLA DE TUTUTEPEC: ABO-261220783/784 cobrados el
  // 18-dic 21:47, factura individual A0-261212408 timbrada el 19-dic 06:46): la FACTURA INDIVIDUAL
  // timbrada un día posterior al cobro va igual que la global — ese día el cobro es "sin factura"
  // y suma en la ficha del día del timbrado (con el día en que se cobró).
  const individuales = facturasCobros.filter(f => !diaGlobal.has(f));
  const diaIndividual = individuales.length ? await _diaDeFacturas(rfc, individuales) : new Map();
  const diaFacturaDe = f => diaGlobal.get(f) ?? diaIndividual.get(f);
  const anteriores = [];
  const avisosPrevios = [];
  // Avisos que NO impiden guardar la ficha (2026-12-21).
  const informativos = [];
  const globalesHoy = await _globalesDelDia(rfc, serie, dia);
  for (const g of globalesHoy) {
    const cs = await obtenerDesglosesCobroPorFactura({ rfc, serieFactura: g.serie, folioFactura: g.folio });
    for (const c of cs ?? []) anteriores.push({ ...c, serieFactura: g.serie, folioFactura: g.folio });
  }
  // Remisiones de OTRAS sucursales cobradas en esta caja en días anteriores y amparadas por una
  // global timbrada HOY (2026-11-27, pedido del usuario: I0-261100386 cobrada en CEDIS el 24-nov,
  // global I0-261100222 del 25 → "debería salir en la del 25" aunque la ficha del 24 no se haya
  // guardado). Se piden a Kore los últimos DIAS_OTRAS_PREVIAS días de esta caja; lo más viejo
  // sigue saliendo de las fichas guardadas (_otrasSucursalesFacturadasHoy).
  const globalesOtrasHoy = new Set();
  if (!previasKore.error) {
    try { previasKore.lista = await _ligarPorDocumentosRelacionados(rfc, previasKore.lista, dia); } catch { /* sin liga extra */ }
    // Factura cancelada y vuelta a facturar HOY (2026-12-28): queda ligada a la nueva y suma hoy.
    try { previasKore.lista = await canceladas.resolverCanceladas({ rfc, cuentas: previasKore.lista, rango: _rangoDate(_masDias(dia, -1), _masDias(dia, 1)) }); }
    catch (e) { avisosPrevios.push(`No se pudieron revisar las facturas canceladas de días anteriores en la caja ${serie} (${e.message}).`); }
  }
  try {
    if (previasKore.error) throw previasKore.error;
    const previas = (previasKore.lista ?? [])
      .filter(c => c.serieVenta && !deSucursal.has(_serie(c.serieVenta)) && c.serieFactura);
    const facturas = previas.map(c => `${_serie(c.serieFactura)}-${String(c.folioFactura ?? '').trim()}`);
    let { dias, faltan } = await _diaDeGlobales(rfc, facturas);
    if (faltan && dia >= ayer && await asegurarRecientes()) ({ dias } = await _diaDeGlobales(rfc, facturas));
    const yaEstan = new Set(anteriores.map(c => c.cuentaId).filter(Boolean));
    previas.forEach((c, i) => {
      if (dias.get(facturas[i]) !== dia || (c.cuentaId && yaEstan.has(c.cuentaId))) return;
      globalesOtrasHoy.add(facturas[i]);
      anteriores.push(c);
    });
  } catch (e) {
    avisosPrevios.push(`No se pudieron consultar en Kore los cobros de otras sucursales de días anteriores en la caja ${serie} (${e.response?.status ?? e.message}); solo se toman los de fichas guardadas.`);
  }
  // Remisiones PROPIAS cobradas en esta caja en días anteriores con FACTURA INDIVIDUAL timbrada HOY
  // (2026-12-21, ver diaIndividual arriba): suman hoy con el día del cobro. Sin las que ya sumaron
  // en una ficha guardada vigente (guardadas antes de esta regla: hay que ↻ Actualizar esa ficha).
  const yaSumadosIndividual = new Set();
  if (!previasKore.error) {
    try {
      const propiasPrevias = (previasKore.lista ?? []).filter(c => c.serieVenta && propias.has(_serie(c.serieVenta)) && c.serieFactura);
      const facturas = propiasPrevias.map(c => `${_serie(c.serieFactura)}-${String(c.folioFactura ?? '').trim()}`);
      if (facturas.length) {
        const { dias: deGlobales } = await _diaDeGlobales(rfc, facturas);
        const diasInd = await _diaDeFacturas(rfc, facturas.filter(f => !deGlobales.has(f)));
        const yaEstan = new Set(anteriores.map(c => c.cuentaId).filter(Boolean));
        const nuevas = propiasPrevias.filter((c, i) => !deGlobales.has(facturas[i]) && diasInd.get(facturas[i]) === dia && !(c.cuentaId && yaEstan.has(c.cuentaId)));
        const cobros = nuevas.flatMap(c => (c.cobros ?? []).map(k => `${_serie(k.serieOrigen)}-${String(k.folioOrigen ?? '').trim()}`));
        if (cobros.length) {
          const FichaEfectivo = require('./FichaEfectivo.model');
          const guardadas = await FichaEfectivo.find({ rfc, estado: 'vigente', 'detalle.cobro': { $in: cobros } }).select('folio detalle.cobro detalle.concepto detalle.serie detalle.dia').lean();
          for (const { ficha: g, cobro } of _yaSumadosEnOtroDia(guardadas, cobros, { serie, dia })) {
            if (!yaSumadosIndividual.has(cobro)) {
              yaSumadosIndividual.add(cobro);
              informativos.push(`Caja ${serie} del ${dia}: el cobro ${cobro} (factura individual timbrada hoy) ya sumó en la ficha ${g.folio}; no se vuelve a sumar aquí — ↻ Actualiza esa ficha para que pase a este día.`);
            }
          }
        }
        for (const c of nuevas) anteriores.push(c);
      }
    } catch (e) {
      avisosPrevios.push(`No se pudieron revisar las facturas individuales de cobros de días anteriores en la caja ${serie} (${e.message}).`);
    }
  }

  // Ventas con FACTURA CANCELADA en una ficha guardada (de más de 15 días) que se volvieron a facturar hoy, y
  // cobros que ya sumaron en otra ficha con la factura que se canceló: no se cuentan dos veces (2026-12-28).
  try {
    const _claves = c => (c.cobros ?? []).map(k => `${c.serieVenta}-${c.folioVenta}|${_serie(k.serieOrigen)}-${String(k.folioOrigen ?? '').trim()}`);
    const yaEstan = new Set(anteriores.flatMap(_claves));
    for (const c of await canceladas.canceladasRefacturadasHoy({ rfc, serie, dia })) if (!_claves(c).some(k => yaEstan.has(k))) anteriores.push(c);
    const facturaDe = new Map();
    for (const c of anteriores) for (const k of c.cobros ?? []) {
      if (_serie(k.claveCentro) === serie && k.fecha && _diaMx(k.fecha) < dia) facturaDe.set(`${_serie(k.serieOrigen)}-${String(k.folioOrigen ?? '').trim()}`, `${_serie(c.serieFactura)}-${String(c.folioFactura ?? '').trim()}`);
    }
    for (const r of await _sumadosConOtraFactura({ rfc, facturaDe, serie, dia })) {
      if (yaSumadosIndividual.has(r.cobro)) continue;
      yaSumadosIndividual.add(r.cobro);
      informativos.push(`Caja ${serie} del ${dia}: el cobro ${r.cobro} ya sumó en la ficha ${r.folio} con la factura ${r.factura}, que se canceló; no se vuelve a sumar aquí — ↻ Actualiza esa ficha para que pase a este día.`);
    }
  } catch (e) {
    avisosPrevios.push(`No se pudieron revisar las ventas con factura cancelada vueltas a facturar en la caja ${serie} (${e.message}).`);
  }

  // 1) Cobros en efectivo; los que dependen del tipo de venta se clasifican después.
  const pendientes = [];
  const lotes = [{ lista: cuentasDia, previos: false }, { lista: anteriores, previos: true }];
  for (const { lista, previos } of lotes) for (const c of lista ?? []) {
    const facturaKore = c.serieFactura ? `${_serie(c.serieFactura)}-${String(c.folioFactura ?? '').trim()}` : null;
    const remision = c.serieVenta && c.folioVenta ? `${_serie(c.serieVenta)}-${String(c.folioVenta).trim()}` : null;
    // Remisión de otra sucursal cobrada en esta caja (2026-11-06).
    const deOtraSucursal = !!c.serieVenta && !propias.has(_serie(c.serieVenta));
    for (const k of c.cobros ?? []) {
      if (_serie(k.claveCentro) !== serie || !k.fecha) continue;
      const diaCobro = _diaMx(k.fecha);
      if (previos ? !(diaCobro < dia) : diaCobro !== dia) continue;
      // Global de un día posterior al cobro: ese día el cobro estaba sin factura.
      // También para otras sucursales (2026-11-26, pedido del usuario, fecha estricta: PROMOTORIA
      // I0-261100216 / I0-261100222 timbradas el 25 con cobros del 24 → suman el 25 en esta caja).
      const posterior = !previos && facturaKore && diaFacturaDe(facturaKore) > dia ? facturaKore : null;
      // Los de días anteriores se evalúan como estaban ese día (sin factura); al sumarlos, facturados.
      const facturada = !previos && !!facturaKore && !posterior;
      const factura = facturada ? facturaKore : null;
      const extra = previos ? { cobradoEl: diaCobro }
        : posterior ? { facturaPosterior: posterior, facturaPosteriorDia: diaFacturaDe(posterior) }
          : c.facturaCancelada ? { facturaCanceladaFolio: c.facturaCancelada.folio, facturaCanceladaUuid: c.facturaCancelada.uuid } : {};
      const origen = _serie(k.serieOrigen);
      if (origen === 'APA') continue; // aplicación de saldo a favor: no es dinero nuevo
      const fps = k.formasPago ?? [];
      // Kore repite en cada ticket el total de un pago que cerró varios: con
      // una forma se usa |monto| del cobro; con varias que lo exceden, se
      // escalan (salvo saldo a favor, donde el monto ya es solo esa parte).
      const montoReal = k.monto != null ? Math.abs(Number(k.monto) || 0) : null;
      const suma = fps.reduce((s, f) => s + (Number(f.monto) || 0), 0);
      const conSaldoFavor = fps.some(f => _forma(f) === 'saldoFavor');
      const factor = (!conSaldoFavor && fps.length > 1 && montoReal != null && suma > montoReal + 0.05) ? montoReal / suma : 1;
      const cobro = `${origen}-${String(k.folioOrigen ?? '').trim()}`;
      if (previos && yaSumadosIndividual.has(cobro)) continue;
      for (const fp of fps) {
        const forma = _forma(fp);
        if (!forma) continue;
        const monto = (fps.length === 1 && montoReal != null) ? montoReal : (Number(fp.monto) || 0) * factor;
        if (!previos && forma === 'efectivo') montos.efectivoCobrado += monto;
        // Cobros de días anteriores (global de hoy): solo el efectivo que ese día quedó sin
        // factura; las misceláneas ya sumaron en su día.
        if (previos && (forma !== 'efectivo' || origen === 'MIS')) continue;
        let concepto = null;
        if (forma !== 'efectivo') concepto = forma;
        else if (deOtraSucursal) concepto = (facturada || previos) ? 'cobroOtraSucursal' : 'cobroOtraSucursalSinFactura';
        else if (origen === 'MIS') concepto = 'miscelaneaEfectivo';
        else if (ORIGEN_CONTADO.has(origen)) concepto = (facturada || previos) ? 'efectivoFacturado' : 'efectivoPorFacturar';
        const mov = { dia, serie, concepto, remision, factura: previos ? facturaKore : factura, cobro, fecha: k.fecha, importe: _r2(monto), _monto: monto, ...extra,
          deJunta: deOtraSucursal && juntas.has(_serie(c.serieVenta)),
          ...(fps.length > 1 ? { _formasCobro: fps.map(f => ({ forma: formaDeNombre(f.nombre), importe: _r2((Number(f.monto) || 0) * factor) })) } : {}),
          fechaCreacion: c.fechaCreacion ?? k.fecha };
        if (concepto) _sumar(montos, detalle, mov);
        else pendientes.push({ ...mov, facturada, previo: previos, serieVenta: c.serieVenta, folioVenta: c.folioVenta });
      }
    }
  }

  // 2) Tipo de venta (consignación / PPD / contado) y saldo después del cobro (2026-11-25).
  const avisos = [];
  if (pendientes.length) {
    const remisiones = pendientes.filter(p => p.remision)
      .map(p => ({ serie: _serie(p.serieVenta), folio: String(p.folioVenta).trim(), fechaCreacion: p.fechaCreacion }));
    const { info } = await infoRemisiones({ rfc, remisiones });
    // Saldo fresco: las de contado (abono o no) y la consignación SIN factura (2026-11-26: el
    // anexo la separa en "con saldo pendiente" y "saldo 0"). Consignación facturada y PPD
    // facturada no dependen del saldo.
    const conSaldo = new Set(pendientes.filter(p => {
      const i = info.get(_claveRem(p.remision));
      if (!i?.nombreTipoMovimiento) return false;
      if (_esConsignacion(i)) return !p.facturada;
      return !(p.facturada && (_esPpd(i) || _esContraEntrega(i)));
    }).map(p => _claveRem(p.remision)));
    if (conSaldo.size) {
      // 2026-12-17: no se vuelve a pedir si la memoria ya trae el movimiento de cada cobro,
      // consultado después de él (el saldo que dejó ese cobro ya no cambia).
      const cobrosDe = new Map();
      for (const p of pendientes) if (p.remision && p.cobro) {
        const k = _claveRem(p.remision);
        if (!cobrosDe.has(k)) cobrosDe.set(k, []);
        cobrosDe.get(k).push(p.cobro);
      }
      const { info: frescas } = await infoRemisiones({
        rfc, remisiones: remisiones.filter(r => conSaldo.has(`${r.serie}|${r.folio}`)),
        necesitaSaldo: (k, g) => !_saldoDeCobrosGuardado(g, cobrosDe.get(k)),
      });
      for (const [k, v] of frescas) info.set(k, v);
    }
    // Abonos sin factura que ya sumaron en la ficha de su día (guardada antes del 2026-12-28): no se repiten.
    const yaAbonados = await _abonosYaSumados({ rfc, cobros: pendientes.filter(p => p.previo).map(p => p.cobro), serie, dia });
    let sinTipo = 0;
    for (const p of pendientes) {
      const i = p.remision ? info.get(_claveRem(p.remision)) : null;
      if (!i?.nombreTipoMovimiento) sinTipo++;
      if (p.previo) {
        // Cobro de un día anterior que ampara la factura de hoy: ese día quedó sin factura y no sumó.
        if (yaAbonados.has(p.cobro)) {
          informativos.push(`Caja ${serie} del ${dia}: el abono ${p.cobro} (${p.remision}, facturado hoy) ya sumó en la ficha ${yaAbonados.get(p.cobro)}; no se vuelve a sumar aquí — ↻ Actualiza esa ficha para que pase a este día.`);
          continue;
        }
        _sumar(montos, detalle, { ...p, ..._clasificar({ ...p, facturada: true, info: i }) });
        continue;
      }
      _sumar(montos, detalle, { ...p, ..._clasificar({ ...p, info: i }) });
    }
    if (sinTipo) avisos.push(`Kore no dio el tipo de venta de ${sinTipo} cobro(s) de la caja ${serie} del ${dia}; vuelve a generar la ficha.`);
  }

  // 3) Lo facturado de cada cobro amparado por una global (2026-11-26, pedido del usuario:
  // "solo se debe sumar sin las BON porque eso se deposita").
  const globales = new Set([...diaGlobal.keys(), ...globalesHoy.map(g => `${g.serie}-${g.folio}`), ...globalesOtrasHoy]);
  avisos.push(...avisosPrevios);
  await _aplicarFacturado({ rfc, detalle, montos, globales, avisos, informativos, caja: `${serie} del ${dia}`, cuentas: [...cuentasDia, ...anteriores] });

  // 4) Cobros de otras sucursales hechos en esta caja SIN factura en días anteriores (fichas
  // guardadas) que se facturaron HOY: suman hoy, por lo facturado (2026-11-26). Los que ya
  // trajo Kore arriba (últimos DIAS_OTRAS_PREVIAS días) no se repiten.
  // Cualquier renglón que ya suma (2026-12-17: un cobro I0 de fichas guardadas como "otra sucursal" ahora
  // suma como propio — no se repite).
  const yaSumados = new Set(detalle.filter(d => ENTRADAS.includes(d.concepto)).map(d => `${d.remision}|${d.cobro}`));
  for (const { d, abonos, hasta } of await _otrasSucursalesFacturadasHoy({ rfc, serie, dia, asegurarRecientes })) {
    if (yaSumados.has(`${d.remision}|${d.cobro}`)) continue;
    montos.cobroOtraSucursal += d.importe;
    montos.recibidoDiasAnteriores += d.importe;
    const extras = _ajustarRenglon(d, abonos, { montos, hasta, cuentas: [...cuentasDia, ...anteriores] });
    if (extras == null) d.facturado = d.importe;
    detalle.push(d, ...(extras ?? []));
  }

  const posiblesDe = new Map(cuentasDia.filter(c => c.facturaCancelada).map(c => [`${_serie(c.serieVenta)}-${String(c.folioVenta).trim()}`, c.facturaCancelada.posibles]));
  for (const d of detalle) if (d.concepto === 'facturaCancelada') informativos.push(canceladas.avisoCancelada(d, posiblesDe.get(d.remision)));

  const ventaRetd = await _ventasDeRetd({ rfc, serie, dia, salidas, avisos });
  for (const s of salidas ?? []) {
    if (!s.fecha || _diaMx(s.fecha) !== dia) continue;
    const tipo = _serie(s.tipoMovimiento?.abreviatura);
    const v = tipo === 'RETD' ? ventaRetd.get(s) : null;
    const concepto = tipo === 'RETD' ? (v?.sinFactura ? 'devolucionSinFactura' : 'devoluciones')
      : (tipo === 'RETEF' || /^RETIRO DE EFECTIVO$/i.test(String(s.tipoMovimiento?.nombre ?? '').trim())) ? 'retiroEfectivo'
      : tipo === 'RPF' ? 'faltante'
      : (tipo === 'PG' || /^PAGO DE GASTOS$/i.test(String(s.tipoMovimiento?.nombre ?? '').trim())) ? 'pagoGastos'
      : (tipo === 'PV' || /^PAGO DE VI[AÁ]TICOS$/i.test(String(s.tipoMovimiento?.nombre ?? '').trim())) ? 'pagoViaticos'
      : null;
    if (!concepto) continue;
    const monto = Number(s.montoRetirado) || 0;
    montos[concepto] += monto;
    detalle.push({
      dia, serie, concepto, remision: v?.remision ?? null, factura: v?.factura ?? null,
      ...(v?.origen ? { devolucionDe: v.origen } : {}),
      cobro: s.serieAfectacion ? `${_serie(s.serieAfectacion)}-${String(s.folioAfectacion ?? '').trim()}` : tipo,
      origen: s.serieOrigen ? `${_serie(s.serieOrigen)}-${String(s.folioOrigen ?? '').trim()}` : null,
      fecha: s.fecha, importe: _r2(-monto), usuario: s.nombreUsuario ?? null,
    });
  }
  for (const t of transferencias) {
    const concepto = _conceptoDotacion(t);
    if (!concepto) continue;
    const origen = _serie(t.almacenCajaOrigen); const destino = _serie(t.almacenCajaDestino);
    // Solo entre cajas de la propia sucursal (2026-12-17, pedido del usuario: "la dotación debe ser solo
    // de I0 o A0" en CEDIS): lo que va o viene de otra sucursal no cuenta. Entre cajas solo de la junta
    // (I0 → I0) va en la primera serie de la sucursal para no repetirse.
    if (!propias.has(origen) || !propias.has(destino)) continue;
    if (origen !== serie && destino !== serie && !(serie === seriesSucursal.map(_serie)[0] && !deSucursal.has(origen) && !deSucursal.has(destino))) continue;
    const fecha = t.fechaRecepcion || t.fechaSolicitud;
    if (!fecha || _diaMx(fecha) !== dia) continue;
    const monto = Math.abs(Number(t.monto) || 0);
    montos[concepto] += monto;
    detalle.push({
      dia, serie, concepto, remision: null, factura: null,
      cobro: String(t.nombreTipoTransferencia || 'TRANSFERENCIA').trim().toUpperCase(),
      origen: `${String(t.nombreCajaOrigen ?? '').trim()} → ${String(t.nombreCajaDestino ?? '').trim()}`,
      cliente: String(t.observacion ?? '').trim() || null,
      usuario: t.nombreRecibio ?? null, fecha, importe: _r2(monto),
    });
  }
  for (const k of CONCEPTOS) montos[k] = _r2(montos[k]);
  return { montos, detalle, avisos, informativos };
}

const _sinAcentos = v => String(v ?? '').toUpperCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '');
/**
 * Dotación de caja (ver DOTACIONES) de una transferencia de Kore, o null. Kore solo trae el tipo
 * (INICIO DE SESIÓN / NORMAL / CIERRE DE SESIÓN) y una observación libre, así que se lee el texto.
 */
function _conceptoDotacion(t) {
  const tipo = _sinAcentos(t?.nombreTipoTransferencia).trim();
  if (tipo === 'CIERRE DE SESION') return null;
  const texto = _sinAcentos(t?.observacion);
  if (/VIATIC/.test(texto)) return 'dotacionViaticos';
  if (/GASTO|REPOSICION/.test(texto)) return 'dotacionGastos';
  if (/DOTACI|DOTAR/.test(texto)) return tipo === 'INICIO DE SESION' ? 'dotacionFondo' : 'regresoFondo';
  return null;
}

/**
 * Venta de cada retiro por devolución y/o cancelación (RETD) del día (2026-12-14). La salida no trae
 * la venta: Kore la registra como uso del saldo a favor que generó la devolución / cancelación
 * (DEV / CAC) con el mismo ABO de la sesión de caja, monto y hora (B0 12-dic ABO-261200909 $246.41 →
 * B0-261203622 CAC-082775). `sinFactura`: la venta no tenía factura timbrada al momento del retiro.
 * Si Kore no responde, los RETD se siguen restando (como antes) con aviso.
 * @returns {Promise<Map<object, {remision, factura, origen, sinFactura}>>} por salida
 */
async function _ventasDeRetd({ rfc, serie, dia, salidas, avisos }) {
  const retd = (salidas ?? []).filter(s => s.fecha && _diaMx(s.fecha) === dia && _serie(s.tipoMovimiento?.abreviatura) === 'RETD');
  const res = new Map();
  if (!retd.length) return res;
  let cuentas;
  try {
    cuentas = await obtenerSaldosFavorPorCentro({ rfc, centro: serie,
      fechaDesde: new Date(`${dia}T00:00:00.000-06:00`).toISOString(), fechaHasta: new Date(`${dia}T23:59:59.999-06:00`).toISOString() });
  } catch (e) {
    avisos.push(`Caja ${serie} del ${dia}: Kore no dijo de qué venta son los retiros por devolución / cancelación (${e.message}); se restan todos.`);
    return res;
  }
  const usos = [];
  for (const c of cuentas ?? []) for (const g of c.saldosFavorGenerados ?? []) for (const u of g.usos ?? []) {
    if (_serie(u.serieVenta) !== 'ABO') continue;
    usos.push({ u, usado: false,
      remision: c.serieVenta ? `${_serie(c.serieVenta)}-${String(c.folioVenta ?? '').trim()}` : null,
      factura: c.serieFactura && c.folioFactura ? `${_serie(c.serieFactura)}-${String(c.folioFactura).trim()}` : null,
      origen: g.serieOrigen ? `${_serie(g.serieOrigen)}-${String(g.folioOrigen ?? '').trim()}` : null });
  }
  const timbrado = await _timbradoDeFacturas(rfc, usos.map(x => x.factura).filter(Boolean));
  let sinUbicar = 0;
  for (const s of retd) {
    const t = new Date(s.fecha).getTime();
    const x = usos.find(y => !y.usado && String(y.u.folioVenta ?? '').trim() === String(s.folioOrigen ?? '').trim()
      && Math.abs(Math.abs(Number(y.u.montoUsado) || 0) - (Number(s.montoRetirado) || 0)) < 0.015
      && Math.abs(new Date(y.u.fecha).getTime() - t) < 10 * 60000);
    if (!x) { sinUbicar++; continue; }
    x.usado = true;
    // Con factura que NUMO aún no conoce (sin fecha de timbrado) se queda como antes (se resta).
    const tf = x.factura ? timbrado.get(x.factura) : null;
    const sinFactura = !x.factura || (tf != null && tf.getTime() > t);
    res.set(s, { remision: x.remision, factura: sinFactura ? null : x.factura, origen: x.origen, sinFactura });
  }
  if (sinUbicar) avisos.push(`Caja ${serie} del ${dia}: no se encontró la venta de ${sinUbicar} retiro(s) por devolución / cancelación; se restan.`);
  return res;
}

const _esBn = m => /^BN-/i.test(String(m?.origen ?? '').trim());

/**
 * Parte de un pago que se llevó la BN de la global (2026-11-26). Kore, al timbrar la
 * global, aplica a la remisión una bonificación (origen BN-…, p. ej. BN-088622 $13,000 =
 * 20% de VIRIDIANA A0-261002349) y la factura sale por lo cobrado menos esa BN. Cada BN se
 * reparte entre los pagos (con forma de pago) hechos desde la BN anterior, en proporción.
 * @returns {number|null} BN que corresponde al pago `cobro`; null si Kore no trae el movimiento.
 */
function _bnDelCobro(abonos, cobro) {
  const movs = Array.isArray(abonos) ? abonos : [];
  if (!movs.some(m => _serie(m.movimiento) === _serie(cobro))) return null;
  let pagos = [];
  let bn = 0;
  for (const m of movs) {
    if (_esBn(m)) {
      const base = pagos.reduce((s, p) => s + p.importe, 0);
      const mio = pagos.find(p => _serie(p.movimiento) === _serie(cobro));
      if (mio && base > 0) bn += (Number(m.importe) || 0) * mio.importe / base;
      pagos = [];
    } else if (m.forma && Number(m.importe) > 0) {
      pagos.push({ movimiento: m.movimiento, importe: Number(m.importe) });
    } else if (m.forma && Number(m.importe) < 0 && !(Number(m.saldoAnterior) < 0)) {
      // (Con saldo anterior negativo es uso / reembolso de un saldo a favor, no una cancelación.)
      // Cobro cancelado (RAB, p. ej. GLADIS GOMEZ A0-261101623: CPF de $18,853.88 revertido):
      // ya no cuenta para repartir la BN.
      const i = pagos.findIndex(p => Math.abs(p.importe + Number(m.importe)) < 0.005);
      if (i >= 0) pagos.splice(i, 1);
    }
  }
  const pago = movs.find(m => _serie(m.movimiento) === _serie(cobro));
  return pago && Number(pago.importe) > 0 ? bn / Number(pago.importe) : 0;
}

const _esDevolucion = m => /^DEV-/i.test(String(m?.origen ?? '').trim()) && Number(m?.importe) > 0;
const _esBnODev = m => _esBn(m) || _esDevolucion(m);

/**
 * Devolución sobre el pago `cobro` hecha ANTES de timbrar la global (2026-11-27, pedido del
 * usuario; PROMOTORIA I0-261100351: CPF-261103251 $258.38 en efectivo, RET-261115283
 * (DEV-059736) $166.41 a saldo a favor, APA-261100950 $42.87 de ese saldo pagan I0-261100364 y
 * quedan $123.54 a favor del cliente → la global ampara $91.97). Kore la registra como RET con
 * origen DEV-… (sin forma) y después: APA-… = saldo a favor aplicado a otra remisión; otro
 * movimiento negativo (p. ej. RET-261117297 EFECTIVO) = se le regresó al cliente. Cada
 * devolución se reparte entre los pagos con forma hechos desde la BN / devolución anterior.
 * @returns {{devolucion:number, reembolso:number, aplicados:Array<{movimiento,fecha,importe}>, pendiente:number}|null}
 */
function _devolucionDelCobro(abonos, cobro, hasta = null) {
  const movs = Array.isArray(abonos) ? abonos : [];
  if (!movs.some(m => _serie(m.movimiento) === _serie(cobro))) return null;
  const limite = hasta ? new Date(hasta).getTime() : Infinity;
  const r = { devolucion: 0, reembolso: 0, aplicados: [], pendiente: 0 };
  let pagos = [];
  movs.forEach((m, j) => {
    if (_esBn(m)) { pagos = []; return; }
    if (!_esDevolucion(m)) {
      if (m.forma && Number(m.importe) > 0) pagos.push({ movimiento: m.movimiento, importe: Number(m.importe) });
      return;
    }
    const base = pagos.reduce((s, p) => s + p.importe, 0);
    const mio = pagos.find(p => _serie(p.movimiento) === _serie(cobro));
    pagos = [];
    if (!mio || !(base > 0) || !(new Date(m.fecha).getTime() < limite)) return;
    const parte = mio.importe / base;
    const total = Number(m.importe);
    let resto = total;
    for (const n of movs.slice(j + 1)) {
      if (_esBnODev(n) || resto <= 0.005) break;
      const imp = -Number(n.importe);
      if (!(imp > 0)) continue;
      const usado = Math.min(imp, resto);
      resto -= usado;
      if (/^APA-/i.test(String(n.movimiento ?? '').trim())) r.aplicados.push({ movimiento: n.movimiento, fecha: n.fecha, importe: _r2(usado * parte) });
      else r.reembolso += usado * parte;
    }
    r.devolucion += total * parte;
    r.pendiente += resto * parte;
  });
  r.devolucion = _r2(r.devolucion); r.reembolso = _r2(r.reembolso); r.pendiente = _r2(r.pendiente);
  return r;
}

/** Instante real del timbrado de cada factura vigente: Map 'SERIE-FOLIO' → Date. */
/** La memoria de la remisión ya sirve: trae la BN, o se consultó 1 h o más después del timbrado. */
function _movimientosAlDia(guardada, timbradoEl) {
  if (!guardada || !Array.isArray(guardada.abonos)) return false;
  if (guardada.abonos.some(_esBn)) return true;
  if (!timbradoEl || !guardada.consultadoEn) return false;
  return new Date(guardada.consultadoEn).getTime() >= new Date(timbradoEl).getTime() + 3600000;
}

async function _timbradoDeFacturas(rfc, facturas) {
  const pares = [...new Set(facturas)].map(f => { const i = f.indexOf('-'); return { serie: f.slice(0, i), folio: f.slice(i + 1) }; });
  const mapa = new Map();
  if (!pares.length) return mapa;
  const docs = await CFDI.find({ 'emisor.rfc': rfc, tipoDeComprobante: 'I', $or: pares })
    .select(`uuid serie folio fecha satStatus erpStatus source ${CAMPO_TIMBRADO}`).lean();
  for (const [, c] of _vigentesPorUuid(docs ?? [])) {
    const ft = c?.timbreFiscalDigital?.fechaTimbrado;
    // ERP: UTC real; SAT y CFDI.fecha: hora local pintada con Z (+6 h).
    const t = ft && !isNaN(new Date(ft).getTime())
      ? new Date(ft).getTime() + (c.source === 'ERP' ? 0 : 6 * 3600000)
      : (c?.fecha ? new Date(c.fecha).getTime() + 6 * 3600000 : null);
    if (t) mapa.set(`${_serie(c.serie)}-${String(c.folio ?? '').trim()}`, new Date(t));
  }
  return mapa;
}

/** Remisión / factura que se pagó con el saldo a favor aplicado `a` (mismo importe, ±5 min). */
function _destinoSaldoFavor(cuentas, a) {
  const t = new Date(a.fecha).getTime();
  for (const c of cuentas ?? []) for (const k of c.cobros ?? []) {
    if (!k.fecha || Math.abs(new Date(k.fecha).getTime() - t) > 5 * 60000) continue;
    const sf = (k.formasPago ?? []).filter(f => _forma(f) === 'saldoFavor').reduce((s, f) => s + (Number(f.monto) || 0), 0);
    if (Math.abs(sf - a.importe) > 0.02 || !c.serieVenta) continue;
    return {
      remision: `${_serie(c.serieVenta)}-${String(c.folioVenta ?? '').trim()}`,
      factura: c.serieFactura ? `${_serie(c.serieFactura)}-${String(c.folioFactura ?? '').trim()}` : null,
    };
  }
  return null;
}

/**
 * Ajusta un renglón amparado por una global: facturado = cobrado − BN − devolución (antes del
 * timbrado). Lo devuelto que se aplicó como saldo a favor a otra remisión sale como renglón
 * aparte (lo factura esa remisión; el dinero entró con este cobro); lo que sigue a favor del
 * cliente va a `saldoFavorDevolucion` (informativo). Regresa los renglones extra (null si
 * Kore no trae el movimiento del cobro).
 */
function _ajustarRenglon(d, abonos, ctx) {
  const { montos, hasta, cuentas } = ctx;
  const proporcion = _bnDelCobro(abonos, d.cobro);
  if (proporcion == null) return null;
  const cobrado = d.importe;
  const bn = _r2(cobrado * proporcion);
  let facturado = _r2(cobrado - bn);
  const extras = [];
  const dev = _devolucionDelCobro(abonos, d.cobro, hasta);
  if (dev && dev.devolucion > 0.005) {
    facturado = _r2(Math.max(0, facturado - dev.devolucion));
    d.devolucion = dev.devolucion;
    if (dev.reembolso > 0.005) d.devolucionReembolsada = dev.reembolso;
    if (dev.pendiente > 0.005) { d.saldoFavorPendiente = dev.pendiente; montos.saldoFavorDevolucion += dev.pendiente; }
    for (const a of dev.aplicados) {
      if (!(a.importe > 0.005)) continue;
      const destino = _destinoSaldoFavor(cuentas, a);
      if (!destino?.factura) {
        // No se halló la remisión que se pagó con ese saldo a favor (cobrada en otra caja) o no
        // tiene factura: no se puede decir que esté facturado → informativo, no suma.
        d.saldoFavorPendiente = _r2((d.saldoFavorPendiente ?? 0) + a.importe);
        montos.saldoFavorDevolucion += a.importe;
        if (ctx.sinUbicar) ctx.sinUbicar.push(`${d.remision} (${a.movimiento} ${a.importe})`);
        continue;
      }
      d.importe = _r2(d.importe - a.importe);
      extras.push({
        dia: d.dia, serie: d.serie, concepto: d.concepto,
        remision: destino.remision, factura: destino.factura,
        cobro: a.movimiento, fecha: a.fecha, importe: a.importe, facturado: a.importe,
        saldoFavorDe: d.remision, ...(d.cobradoEl ? { cobradoEl: d.cobradoEl } : {}),
      });
    }
  }
  montos[d.concepto] += facturado + extras.reduce((s, x) => s + x.facturado, 0) - cobrado;
  montos.bonificacionGlobal += bn;
  d.facturado = facturado;
  return extras;
}

/**
 * `facturado` de cada renglón que suma: lo cobrado menos la BN de la global y menos las
 * devoluciones antes del timbrado (solo cobros amparados por una GLOBAL; lo demás se factura por
 * lo cobrado). Ajusta los montos y acumula la BN en `bonificacionGlobal` (informativo).
 */
async function _aplicarFacturado({ rfc, detalle, montos, globales, avisos, informativos = avisos, caja, cuentas = [] }) {
  const filas = detalle.filter(d => ENTRADAS.includes(d.concepto));
  for (const d of filas) d.facturado = d.importe;
  // Incluye los cobros de otras sucursales (2026-11-26, pedido del usuario: "debería sumar por lo facturado").
  const conGlobal = filas.filter(d => d.remision && d.factura && globales.has(d.factura));
  if (!conGlobal.length) return;
  const remisiones = conGlobal.map(d => { const i = d.remision.indexOf('-'); return { serie: d.remision.slice(0, i), folio: d.remision.slice(i + 1), fechaCreacion: d._fechaCreacion }; });
  const timbrado = await _timbradoDeFacturas(rfc, conGlobal.map(d => d.factura));
  // Movimientos frescos salvo que la memoria ya traiga la BN (se aplica una vez, al timbrar) o
  // que ya se hayan consultado a Kore DESPUÉS del timbrado de su global (+1 h): lo que se usa
  // (BN y devoluciones hasta el timbrado) ya no cambia. 2026-12-17 (pedido del usuario): generar
  // la ficha tardaba ~110 s en CEDIS por volver a preguntar ~100 remisiones cada vez (429 de Kore).
  const globalDe = new Map(conGlobal.map(d => [_claveRem(d.remision), d.factura]));
  const { info } = await infoRemisiones({ rfc, remisiones, necesitaSaldo: (k, g) => !_movimientosAlDia(g, timbrado.get(globalDe.get(k))) });
  const sinMovimientos = [];
  const sinCuenta = [];
  const sinUbicar = [];
  for (const d of conGlobal) {
    const cuenta = info.get(_claveRem(d.remision));
    const extras = _ajustarRenglon(d, cuenta?.abonos, { montos, hasta: timbrado.get(d.factura), cuentas, sinUbicar });
    if (extras == null) {
      // Kore SÍ respondió pero no trae esa cuenta (2026-12-21, A0-261203440 / cuenta A0-261204214,
      // pago contra entrega que /cuentas-pendientes omite aunque existe): volver a generar no lo arregla, así que
      // no bloquea guardar la ficha. Si Kore no respondió (sin `cuenta`), sí bloquea.
      (cuenta && cuenta.abonos == null && !cuenta.nombreTipoMovimiento ? sinCuenta : sinMovimientos)
        .push(`${d.remision} ${d.cobro ?? ''} $${_r2(d.importe).toFixed(2)}`.replace(/\s+/g, ' '));
      continue;
    }
    detalle.splice(detalle.indexOf(d) + 1, 0, ...extras);
  }
  if (sinUbicar.length) avisos.push(`Caja ${caja}: saldo a favor de devoluciones aplicado a remisiones que no están en esta caja o sin factura (${sinUbicar.join(', ')}); va como informativo, no suma.`);
  // 2026-12-21: con la remisión y el cobro. Kore a veces no da la cuenta (pago contra entrega
  // A0-261203440 CCE-261200126 $686.61, 19-dic): volver a generar la ficha no lo quita.
  if (sinMovimientos.length) avisos.push(`Kore no respondió los movimientos de ${sinMovimientos.length} cobro(s) de la caja ${caja} (${sinMovimientos.join(', ')}); vuelve a generar la ficha.`);
  if (sinCuenta.length) informativos.push(`Kore no tiene la cuenta de ${sinCuenta.length} cobro(s) de la caja ${caja} (${sinCuenta.join(', ')}): van completos como facturados, sin descontar la BN de la global.`);
}

/**
 * Cobros de la lista que ya suman en una ficha guardada en OTRO día o caja. El renglón de este mismo día y
 * caja no cuenta (2026-12-22): es la propia ficha — al ↻ Actualizar la 12015 (CEDIS 19-dic) se quitaban las
 * 3 de MUNICIPIO VILLA DE TUTUTEPEC, $9,139.82, por estar en ella misma.
 */
function _yaSumadosEnOtroDia(guardadas, cobros, { serie, dia }) {
  const buscados = new Set(cobros);
  return (guardadas ?? []).flatMap(ficha => (ficha.detalle ?? [])
    .filter(d => buscados.has(d.cobro) && ENTRADAS.includes(d.concepto) && !(d.dia === dia && _serie(d.serie) === serie))
    .map(d => ({ ficha, cobro: d.cobro })));
}

/**
 * Abonos en efectivo SIN factura que ya sumaron en una ficha guardada de otro día (2026-12-28): hasta esa
 * fecha un abono con saldo pendiente sumaba el día del cobro aunque no tuviera factura. Map cobro → folio.
 */
async function _abonosYaSumados({ rfc, cobros, serie, dia }) {
  if (!cobros.length) return new Map();
  const FichaEfectivo = require('./FichaEfectivo.model');
  const guardadas = await FichaEfectivo.find({ rfc, estado: 'vigente', 'detalle.cobro': { $in: [...new Set(cobros)] } })
    .select('folio detalle.cobro detalle.concepto detalle.serie detalle.dia').lean();
  return new Map(_yaSumadosEnOtroDia(guardadas, cobros, { serie, dia }).map(({ ficha, cobro }) => [cobro, ficha.folio]));
}

/**
 * Cobros que ya suman en una ficha guardada de otro día con una factura DISTINTA que hoy está cancelada
 * (2026-12-28): al volver a facturarse no deben sumar otra vez. `facturaDe` = Map cobro → factura de ahora.
 */
async function _sumadosConOtraFactura({ rfc, facturaDe, serie, dia }) {
  if (!facturaDe.size) return [];
  const FichaEfectivo = require('./FichaEfectivo.model');
  const guardadas = await FichaEfectivo.find({ rfc, estado: 'vigente', 'detalle.cobro': { $in: [...facturaDe.keys()] } })
    .select('folio detalle.cobro detalle.concepto detalle.serie detalle.dia detalle.factura').lean();
  const filas = (guardadas ?? []).flatMap(g => (g.detalle ?? [])
    .filter(d => facturaDe.has(d.cobro) && ENTRADAS.includes(d.concepto) && d.factura && d.factura !== facturaDe.get(d.cobro)
      && !(d.dia === dia && _serie(d.serie) === serie))
    .map(d => ({ cobro: d.cobro, folio: g.folio, factura: d.factura })));
  if (!filas.length) return [];
  const muertas = await canceladas.facturasCanceladas(rfc, filas.map(f => f.factura));
  return filas.filter(f => muertas.has(f.factura));
}

/** Día (México) de cada factura vigente de la lista (cualquier receptor): Map 'SERIE-FOLIO' → día. */
async function _diaDeFacturas(rfc, facturas) {
  const pares = [...new Set(facturas)].map(f => { const i = f.indexOf('-'); return { serie: f.slice(0, i), folio: f.slice(i + 1) }; });
  const dias = new Map();
  if (!pares.length) return dias;
  const docs = await CFDI.find({ 'emisor.rfc': rfc, tipoDeComprobante: 'I', $or: pares })
    .select(`uuid serie folio fecha receptor satStatus erpStatus source ${CAMPO_TIMBRADO}`).lean();
  for (const [, c] of _vigentesPorUuid(docs ?? [])) {
    const d = _diaFactura(c);
    if (d) dias.set(`${_serie(c.serie)}-${String(c.folio ?? '').trim()}`, d);
  }
  return dias;
}

/**
 * Cobros de remisiones de OTRAS sucursales hechos en la caja `serie` sin factura (renglón
 * cobroOtraSucursalSinFactura de fichas guardadas vigentes, últimos 45 días) cuya factura es
 * de `dia`: suman en la ficha de hoy por lo facturado (cobrado − BN), con el día del cobro.
 * La ficha de la otra sucursal nunca los trae: el dinero entró a esta caja.
 */
async function _otrasSucursalesFacturadasHoy({ rfc, serie, dia, asegurarRecientes }) {
  const FichaEfectivo = require('./FichaEfectivo.model');
  const desde = new Date(new Date(`${dia}T00:00:00Z`).getTime() - 45 * 86400000).toISOString().slice(0, 10);
  const docs = await FichaEfectivo.find({ rfc, estado: 'vigente', 'detalle.concepto': 'cobroOtraSucursalSinFactura' }).select('detalle').lean();
  const pendientes = new Map();
  for (const f of docs ?? []) for (const x of f.detalle ?? []) {
    if (x.concepto === 'cobroOtraSucursalSinFactura' && x.serie === serie && x.dia < dia && x.dia >= desde && x.remision && x.cobro) pendientes.set(`${x.remision}|${x.cobro}`, x);
  }
  const salida = [];
  for (const x of pendientes.values()) {
    const i = x.remision.indexOf('-');
    const c = await obtenerCuentaTicket({ rfc, serie: x.remision.slice(0, i), folio: x.remision.slice(i + 1), fechaCreacion: x.remisionCreada ?? x.fecha }).catch(() => null);
    if (!c?.factura) continue;
    const factura = _serie(c.factura);
    let dias = await _diaDeFacturas(rfc, [factura]);
    if (!dias.has(factura) && dia >= _hoyAyer().ayer && await asegurarRecientes()) dias = await _diaDeFacturas(rfc, [factura]);
    if (dias.get(factura) !== dia) continue;
    // El facturado (BN y devoluciones antes del timbrado) lo calcula _ajustarRenglon.
    const hasta = (await _timbradoDeFacturas(rfc, [factura])).get(factura) ?? null;
    salida.push({
      d: { dia, serie, concepto: 'cobroOtraSucursal', remision: x.remision, factura, cobro: x.cobro, fecha: x.fecha, importe: _r2(x.importe), cobradoEl: x.dia },
      abonos: c.abonos, hasta,
    });
  }
  return salida;
}

/**
 * Pago contra entrega (CCE) sin factura ligada en Kore (2026-11-26, pedido del usuario): Kore
 * timbra la factura en el momento del cobro pero no la liga a la remisión (Atzompa
 * E0-261102072, ABRAHAM PACHECO, CCE-261100130 $2,033.99 → E0-261100257, UUID 4B006F47…).
 * Se toma la factura vigente de la serie de la remisión con el mismo total timbrada junto al
 * cobro — solo si hay exactamente una (Kore guarda la fecha de la factura en hora local con
 * "Z": 6 h antes que la del cobro, por eso la ventana). Regresa copias de las cuentas ligadas.
 */
/**
 * Factura que Kore no liga a la cuenta (2026-12-21, pedido del usuario: BERTIN BOANERGES JERONIMO
 * MARTINEZ, pagos contra entrega CCE-261200110… del 19-dic, facturas individuales A0-261212260…
 * timbradas 20 min después por el importe COMPLETO —el cobro fue con 4% de BON— y la cuenta de
 * Kore sin factura): la copia ERP del CFDI trae la remisión en `documentosRelacionados`
 * ({ Serie, Folio }). Solo si hay exactamente UNA factura vigente para esa remisión. Regresa copias.
 * Solo facturas timbradas alrededor de `dia` (día anterior a día siguiente): lo que se factura
 * después va como "sin factura" ese día de todos modos, y sin acotar la búsqueda es muy lenta.
 */
async function _ligarPorDocumentosRelacionados(rfc, cuentas, dia) {
  const lista = cuentas ?? [];
  const sinFactura = lista.filter(c => !c.serieFactura && c.serieVenta && c.folioVenta);
  if (!sinFactura.length || !dia) return lista;
  const docs = await CFDI.find({
    'emisor.rfc': rfc, fecha: _rangoCfdi(_masDias(dia, -1), _masDias(dia, 1)), tipoDeComprobante: 'I', source: 'ERP',
    // Sin $or (con un $or por remisión Mongo dejaba de usar el índice emisor+fecha: 84 s); la serie se revisa abajo.
    'documentosRelacionados.Folio': { $in: [...new Set(sinFactura.map(c => String(c.folioVenta).trim()))] },
  }).select('uuid serie folio fecha documentosRelacionados satStatus erpStatus source').lean();
  const porRemision = new Map();
  for (const [uuid, f] of _vigentesPorUuid(docs ?? [])) {
    for (const dr of f.documentosRelacionados ?? []) {
      const k = `${_serie(dr.Serie)}-${String(dr.Folio ?? '').trim()}`;
      if (!porRemision.has(k)) porRemision.set(k, new Map());
      porRemision.get(k).set(uuid, f);
    }
  }
  return lista.map(c => {
    if (c.serieFactura || !c.serieVenta || !c.folioVenta) return c;
    const fs = porRemision.get(`${_serie(c.serieVenta)}-${String(c.folioVenta).trim()}`);
    if (!fs || fs.size !== 1) return c;
    const [f] = fs.values();
    return { ...c, serieFactura: _serie(f.serie), folioFactura: String(f.folio ?? '').trim() };
  });
}

async function _ligarContraEntrega(rfc, cuentas, serie, dia) {
  const lista = await _ligarPorDocumentosRelacionados(rfc, cuentas, dia);
  const usadas = new Set();
  const ligadas = new Map();
  for (const c of lista) {
    if (c.serieFactura || !c.serieVenta) continue;
    const k = (c.cobros ?? []).find(x => _serie(x.serieOrigen) === 'CCE' && _serie(x.claveCentro) === serie && x.fecha && _diaMx(x.fecha) === dia);
    if (!k) continue;
    const monto = Math.abs(Number(k.monto) || 0);
    const t = new Date(k.fecha).getTime();
    const docs = await CFDI.find({
      'emisor.rfc': rfc, tipoDeComprobante: 'I', serie: _serie(c.serieVenta),
      total: { $gte: monto - 0.01, $lte: monto + 0.01 },
      fecha: { $gte: new Date(t - 7 * 3600000), $lte: new Date(t + 3600000) },
    }).select('uuid serie folio fecha total receptor satStatus erpStatus source').lean();
    const vigentes = _vigentesPorUuid(docs ?? []).filter(([u]) => !usadas.has(u));
    if (vigentes.length !== 1) continue;
    const [uuid, f] = vigentes[0];
    usadas.add(uuid);
    ligadas.set(c, { ...c, serieFactura: _serie(f.serie), folioFactura: String(f.folio ?? '').trim() });
  }
  return lista.map(c => ligadas.get(c) ?? c);
}

const _hoyAyer = (ahora = new Date()) => {
  const hoy = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Mexico_City' }).format(ahora);
  return { hoy, ayer: new Date(new Date(`${hoy}T00:00:00Z`).getTime() - 86400000).toISOString().slice(0, 10) };
};

/**
 * Día (México) de las facturas GLOBALES de la lista: `dias` Map 'SERIE-FOLIO' → 'YYYY-MM-DD';
 * `faltan` = alguna factura (global o no) que todavía no está en NUMO.
 */
async function _diaDeGlobales(rfc, facturas) {
  const unicas = [...new Set(facturas)];
  const dias = new Map();
  if (!unicas.length) return { dias, faltan: false };
  const pares = unicas.map(f => { const i = f.indexOf('-'); return { serie: f.slice(0, i), folio: f.slice(i + 1) }; });
  const docs = await CFDI.find({ 'emisor.rfc': rfc, tipoDeComprobante: 'I', $or: pares })
    .select(`uuid serie folio fecha satStatus erpStatus source ${CAMPOS_GLOBAL} ${CAMPO_TIMBRADO}`).lean();
  // Conocida = está en NUMO aunque esté cancelada (no hace falta bajarla de Kore).
  const conocidas = new Set((docs ?? []).map(c => `${_serie(c.serie)}-${String(c.folio ?? '').trim()}`));
  for (const [, c] of _vigentesPorUuid(docs ?? [])) {
    const clave = `${_serie(c.serie)}-${String(c.folio ?? '').trim()}`;
    if (_esGlobal(c) && _diaFactura(c)) dias.set(clave, _diaFactura(c));
  }
  return { dias, faltan: unicas.some(f => !conocidas.has(f)) };
}

/** Facturas globales vigentes de una serie timbradas ese día (México). */
async function _globalesDelDia(rfc, serie, dia) {
  const docs = await CFDI.find({
    'emisor.rfc': rfc, tipoDeComprobante: 'I', 'receptor.rfc': RFC_PUBLICO_GENERAL, serie,
    // Ventana amplia por la fecha del CFDI; el día lo decide la fecha de timbrado.
    fecha: _rangoCfdi(_masDias(dia, -1), _masDias(dia, 1)),
  }).select(`uuid serie folio fecha satStatus erpStatus source ${CAMPOS_GLOBAL} ${CAMPO_TIMBRADO}`).lean();
  return _vigentesPorUuid(docs ?? [])
    .filter(([, c]) => _diaFactura(c) === dia && _serie(c.serie) === _serie(serie) && _esGlobal(c))
    .map(([, c]) => ({ serie: _serie(c.serie), folio: String(c.folio ?? '').trim() }));
}

const _claveRem = remision => String(remision ?? '').replace('-', '|');
const _esConsignacion = i => /CONSIGNACI/i.test(String(i?.nombreTipoMovimiento ?? ''));
const _esContraEntrega = i => /CONTRA\s*ENTREGA/i.test(String(i?.nombreTipoMovimiento ?? ''));
const _esPpd = i => String(i?.tipoPago ?? '').toUpperCase().includes('PPD');

function _sumar(montos, detalle, mov) {
  if (mov.facturaCanceladaFolio && mov.concepto === 'efectivoPorFacturar') mov = { ...mov, concepto: 'facturaCancelada' };
  montos[mov.concepto] += mov._monto;
  if (!ENTRADAS.includes(mov.concepto) && !SIN_FACTURA.includes(mov.concepto)) return;
  // Resumen "Recibí efectivo" (2026-11-27): lo cobrado ESTE día por tipo; lo de días anteriores aparte.
  let recibi = null;
  if (mov.cobradoEl) {
    if (ENTRADAS.includes(mov.concepto)) montos.recibidoDiasAnteriores += mov._monto;
  } else {
    const k = mov.concepto === 'cobranzaEfectivo' ? 'recibidoCobranza'
      : !mov.deJunta && (mov.concepto === 'cobroOtraSucursal' || mov.concepto === 'cobroOtraSucursalSinFactura') ? 'recibidoOtrasSucursales' : 'recibidoMostrador';
    montos[k] += mov._monto;
    recibi = k;
  }
  const d = { dia: mov.dia, serie: mov.serie, concepto: mov.concepto, remision: mov.remision, factura: mov.factura, cobro: mov.cobro, fecha: mov.fecha, importe: mov.importe };
  // Renglón de "Recibí efectivo" al que pertenece (2026-12-01, desglose con facturado sí/no).
  if (recibi) d.recibi = recibi;
  if (mov.tipoVenta) d.tipoVenta = mov.tipoVenta;
  if (mov.saldoDespues != null) d.saldoDespues = mov.saldoDespues;
  if (mov.cobradoEl) d.cobradoEl = mov.cobradoEl;
  if (mov.fechaCreacion) Object.defineProperty(d, '_fechaCreacion', { value: mov.fechaCreacion, enumerable: false });
  if (mov._formasCobro) Object.defineProperty(d, '_formasCobro', { value: mov._formasCobro, enumerable: false });
  if (['cobroOtraSucursalSinFactura', 'facturaCancelada'].includes(mov.concepto) && mov.fechaCreacion) d.remisionCreada = mov.fechaCreacion;
  if (mov.facturaCanceladaFolio) { d.facturaCanceladaFolio = mov.facturaCanceladaFolio; d.facturaCanceladaUuid = mov.facturaCanceladaUuid ?? null; }
  if (mov.facturaPosterior) { d.facturaPosterior = mov.facturaPosterior; d.facturaPosteriorDia = mov.facturaPosteriorDia; }
  detalle.push(d);
}

/**
 * Saldo de la cuenta después del cobro (2026-11-25): el del movimiento del
 * cobro y, si Kore aplicó justo después un ajuste sin dinero (bonificación
 * BON/BN), el que dejó ese ajuste. Sin el movimiento, el saldo actual.
 */
/** La memoria ya trae el movimiento de cada cobro y se consultó después de ellos (+ ventana de ajuste). */
function _saldoDeCobrosGuardado(guardada, cobros) {
  if (!guardada || !Array.isArray(guardada.abonos) || !guardada.consultadoEn || !cobros?.length) return false;
  const consultado = new Date(guardada.consultadoEn).getTime();
  return cobros.every(cobro => {
    const m = guardada.abonos.find(x => _serie(x.movimiento) === _serie(cobro));
    return !!m && !isNaN(new Date(m.fecha).getTime()) && consultado >= new Date(m.fecha).getTime() + 10 * 60000;
  });
}

function _saldoDespuesDe(info, cobro) {
  const movs = Array.isArray(info?.abonos) ? info.abonos : [];
  const i = movs.findIndex(m => _serie(m.movimiento) === _serie(cobro));
  if (i < 0) return info?.saldoActual != null ? _r2(info.saldoActual) : null;
  let saldo = movs[i].saldo;
  const t0 = new Date(movs[i].fecha).getTime();
  for (let j = i + 1; j < movs.length; j++) {
    const m = movs[j];
    if (m.forma || !(new Date(m.fecha).getTime() - t0 <= MS_AJUSTE_MISMO_COBRO)) break;
    saldo = m.saldo;
  }
  return _r2(saldo);
}

/**
 * Renglón de un cobro en efectivo según el tipo de venta (2026-11-25, pedido del usuario):
 * consignación → facturada o sin factura (anexo, no suma); PPD facturada → cobranza
 * (complemento); lo demás → abono si deja saldo pendiente, si no efectivo facturado / sin factura.
 * Sin factura NUNCA suma, aunque deje saldo (2026-12-28, pedido del usuario: ficha 12017, ELSA HERNANDEZ
 * ARANGO A0-261203972, abono de 1,795.12 con saldo 369.09, contra entrega sin factura): va a pendiente
 * de facturar y suma el día en que se facture.
 * Sin datos de Kore: abono si es ABO, cobranza si está facturada.
 */
function _clasificar({ facturada, cobro, info }) {
  if (!info?.nombreTipoMovimiento) {
    const origen = String(cobro ?? '').split('-')[0];
    return { concepto: !facturada ? 'efectivoPorFacturar' : origen === 'ABO' ? 'abonosEfectivo' : 'cobranzaEfectivo', tipoVenta: null, saldoDespues: null };
  }
  const tipoVenta = `${String(info.tipoPago ?? '').trim()} ${String(info.nombreTipoMovimiento).trim()}`.trim();
  if (_esConsignacion(info)) {
    if (facturada) return { concepto: 'consignacionFacturada', tipoVenta, saldoDespues: null };
    // Sin factura: el saldo después del cobro separa el anexo en "con saldo" y "saldo 0" (2026-11-26).
    return { concepto: 'efectivoPorFacturar', tipoVenta, saldoDespues: _saldoDespuesDe(info, cobro) };
  }
  if (facturada && _esPpd(info)) return { concepto: 'cobranzaEfectivo', tipoVenta, saldoDespues: null };
  // Pago contra entrega facturado cobrado como abono (ABO) y no como CCE (2026-12-22, pedido del usuario:
  // PEDRO JAIME CRUZ, A0-261203562 / A0-261203554, ficha CEDIS 21-dic): Kore bonificó el 4% 11 min después
  // del cobro y salía en Abonos en efectivo. Igual que un CCE: con global pasa a Consignación facturada
  // (`_contraEntregaGlobalAConsignacion`), con individual se queda en Efectivo facturado.
  if (facturada && _esContraEntrega(info)) return { concepto: 'efectivoFacturado', tipoVenta: 'PAGO CONTRA ENTREGA', saldoDespues: null };
  const saldoDespues = _saldoDespuesDe(info, cobro);
  if (!facturada) return { concepto: 'efectivoPorFacturar', tipoVenta, saldoDespues };
  return { concepto: saldoDespues != null && saldoDespues >= 0.01 ? 'abonosEfectivo' : 'efectivoFacturado', tipoVenta, saldoDespues };
}

/**
 * "Mostrador Kore - Efectivo" por caja (ver INFORMATIVOS; Excel del usuario CEDIS 23-nov 584,270.49 y
 * 20-nov 630,166.35): cada global de la sucursal (y sus juntas) que ampara cobros de esta caja va el
 * día en que tiene MÁS cobros (el de sus ventas, aunque se timbre después; un abono tardío o un cobro
 * de días anteriores no la mueven — HIDALGO B0-261102468 del 21 trae un cobro del 26), por su total
 * menos lo pagado con tarjeta /
 * transferencia / cheque y el saldo a favor (2026-12-14, pedido del usuario: CEDIS 12-dic su Excel da
 * 242,291.05 = K58 "G58 − SUM(B58:B63)", que resta el SF; HUGO EDREL 1,767.11 + LIDXI 6,388.28). El
 * saldo a favor que solo se pasa de una remisión a otra de la MISMA global (APA, devoluciones del
 * 23-nov I0-261100199) se compensa y no se resta. Los puntos (05) también se restan. Depósito en
 * efectivo no se resta.
 * Una consulta a Kore por global (con caché); sin la global en NUMO no se cuenta.
 */
async function _mostradorKoreEfectivo({ rfc, filas, detalle, propias }) {
  // mostradorGlobales (2026-12-01, pedido del usuario: desglose de "Recibí efectivo"): cada global
  // que suma en la caja, con su total, lo no efectivo y lo que queda.
  for (const f of filas) { f.mostradorKoreEfectivo = 0; f.mostradorGlobales = []; }
  const candidatas = new Map(); // factura → cajas (serie + día) con cobros del día amparados por ella
  for (const d of detalle) {
    if (d.cobradoEl || d.saldoFavorDe) continue;
    const g = d.facturaPosterior || d.factura;
    if (!g || !propias.has(_serie(g.split('-')[0]))) continue;
    if (!candidatas.has(g)) candidatas.set(g, []);
    candidatas.get(g).push({ serie: d.serie, dia: d.dia });
  }
  if (!candidatas.size) return [];
  const pares = [...candidatas.keys()].map(f => { const i = f.indexOf('-'); return { serie: f.slice(0, i), folio: f.slice(i + 1) }; });
  const docs = await CFDI.find({ 'emisor.rfc': rfc, tipoDeComprobante: 'I', $or: pares }).select(`uuid serie folio total satStatus erpStatus source ${CAMPOS_GLOBAL}`).lean();
  const totalDe = new Map();
  for (const [, c] of _vigentesPorUuid(docs)) if (_esGlobal(c)) totalDe.set(`${_serie(c.serie)}-${String(c.folio ?? '').trim()}`, Number(c.total) || 0);
  const avisos = [];
  const facturadoDe = await _facturadoPorRemision(rfc, pares);
  for (const [factura, cajas] of candidatas) {
    if (!totalDe.has(factura)) continue;
    const i = factura.indexOf('-');
    let cuentas;
    try { cuentas = await obtenerDesglosesCobroPorFactura({ rfc, serieFactura: factura.slice(0, i), folioFactura: factura.slice(i + 1) }); }
    catch (e) { avisos.push(`No se pudo consultar en Kore la global ${factura} para "Mostrador Kore - Efectivo" (${e.message}).`); continue; }
    const porDia = new Map();
    let noEfectivo = 0;
    let saldoFavor = 0;   // cobros pagados con saldo a favor
    let saldoFavorApa = 0; // saldo a favor que sale de otra remisión de la misma global (APA)
    for (const c of cuentas ?? []) for (const k of c.cobros ?? []) {
      if (!k.fecha) continue;
      const dk = _diaMx(k.fecha);
      porDia.set(dk, (porDia.get(dk) ?? 0) + 1);
      const fps = k.formasPago ?? [];
      const montoReal = k.monto != null ? Math.abs(Number(k.monto) || 0) : null;
      const montoDe = fp => (fps.length === 1 && montoReal != null) ? montoReal : (Number(fp.monto) || 0);
      if (_serie(k.serieOrigen) === 'APA') {
        for (const fp of fps) if (_forma(fp) === 'saldoFavor') saldoFavorApa += montoDe(fp);
        continue;
      }
      for (const fp of fps) {
        const forma = _forma(fp);
        if (forma === 'saldoFavor') { saldoFavor += montoDe(fp); continue; }
        // Puntos de lealtad (05) SÍ se restan (2026-12-14, pedido del usuario: su Excel resta "Puntos (05)"
        // B63 en K58; Kore a veces los manda con clave 01 → _forma los reconoce por nombre y da null).
        if (forma) continue; // efectivo, depósito: no se restan
        noEfectivo += montoDe(fp);
      }
    }
    let sfDevPrevia = { monto: 0, casos: [] };
    if (saldoFavor > 0.005) {
      try { sfDevPrevia = await _saldoFavorDevolucionPrevia({ rfc, factura, cuentas }); }
      catch (e) { avisos.push(`No se pudo revisar en Kore de qué devolución viene el saldo a favor de la global ${factura} (${e.message}); se resta todo.`); }
    }
    noEfectivo += Math.max(0, saldoFavor - sfDevPrevia.monto - saldoFavorApa);
    noEfectivo -= _noEfectivoDeMas(cuentas, facturadoDe.get(factura));
    // Día de la global: el de más cobros (empate → el más reciente); va en la caja de ese día.
    const diaGlobal = [...porDia].sort(([a, n], [b, m]) => m - n || b.localeCompare(a))[0]?.[0];
    const caja = cajas.find(x => x.dia === diaGlobal);
    const f = caja && filas.find(x => x.serie === caja.serie && x.dia === caja.dia);
    if (f) {
      f.mostradorKoreEfectivo = _r2(f.mostradorKoreEfectivo + totalDe.get(factura) - noEfectivo);
      f.mostradorGlobales.push({ factura, total: _r2(totalDe.get(factura)), noEfectivo: _r2(noEfectivo), efectivo: _r2(totalDe.get(factura) - noEfectivo),
        ...(sfDevPrevia.monto > 0.005 ? { saldoFavorNoRestado: _r2(sfDevPrevia.monto), saldoFavorNoRestadoDe: sfDevPrevia.casos } : {}) });
    }
  }
  return avisos;
}

/** Lo facturado de cada remisión en cada global: factura → Map(folio de la remisión → importe con 16%). */
async function _facturadoPorRemision(rfc, pares) {
  const de = new Map();
  try {
    const docs = await CFDI.find({ 'emisor.rfc': rfc, tipoDeComprobante: 'I', source: 'SAT', $or: pares })
      .select('serie folio conceptos.noIdentificacion conceptos.importe conceptos.descuento').lean();
    for (const c of docs ?? []) {
      const m = new Map();
      for (const x of c.conceptos ?? []) {
        const folio = String(x.noIdentificacion ?? '').trim().replace(/^[A-Z]\w-/i, '');
        if (folio) m.set(folio, (m.get(folio) ?? 0) + ((Number(x.importe) || 0) - (Number(x.descuento) || 0)) * 1.16);
      }
      de.set(`${_serie(c.serie)}-${String(c.folio ?? '').trim()}`, m);
    }
  } catch { /* sin el detalle de la factura: se resta todo lo no efectivo, como antes */ }
  return de;
}

/**
 * Lo pagado con tarjeta / transferencia por encima de lo facturado de su venta (2026-12-30, pedido del usuario:
 * I0-261200465 pagó $807.41 con tarjeta, devolvió DEV-060945, $251.06 pasaron a otra venta y se facturaron
 * $550.81: los $5.54 que quedan a favor del cliente se restaban del efectivo de las DEMÁS ventas de la global).
 * Solo ventas pagadas por completo sin efectivo; al 16%, nunca devuelve de más en las de tasa 0.
 */
function _noEfectivoDeMas(cuentas, facturado) {
  if (!facturado?.size) return 0;
  const ventas = new Map();
  for (const c of cuentas ?? []) {
    const folio = String(c.folioVenta ?? '').trim();
    if (!folio) continue;
    if (!ventas.has(folio)) ventas.set(folio, []);
    ventas.get(folio).push(...(c.cobros ?? []).filter(k => k.fecha));
  }
  let deMas = 0;
  for (const [folio, cobros] of ventas) {
    if (!facturado.has(folio)) continue;
    let neto = 0;
    const simple = cobros.every(k => {
      const fps = k.formasPago ?? [];
      const apa = _serie(k.serieOrigen) === 'APA';
      if (fps.length !== 1 || (!apa && Number(k.monto) > 0) || (apa ? _forma(fps[0]) !== 'saldoFavor' : _forma(fps[0]))) return false;
      neto += (apa ? -1 : 1) * Math.abs(Number(k.monto ?? fps[0].monto) || 0);
      return true;
    });
    const sobra = _r2(neto - _r2(facturado.get(folio)));
    if (simple && sobra > 0.05) deMas += sobra;
  }
  return _r2(deMas);
}

/**
 * Saldo a favor de la global `factura` que NO se resta en "Mostrador Kore - Efectivo" (2026-12-15,
 * pedido del usuario; revisión 1–14 dic: 39 casos $17,445.96). Venta cobrada en EFECTIVO → devolución
 * (DEV) ANTES de timbrar su factura (o nunca se facturó) → su factura ampara solo lo neto y el efectivo
 * devuelto no está en ninguna global; si ese saldo a favor paga una venta de OTRA global y ahí se
 * restara, ese efectivo nunca saldría como por entregar (B0 11-dic: B0-261203466 $244.01 efectivo,
 * DEV-060419, paga B0-261203474 de la global B0-261201476; C0 14-dic C0-261202765 $81.27 → C0-261202795).
 * Si la venta original está en la MISMA global, ya se compensa con su APA (como antes).
 * Consultas a Kore (con caché): saldos a favor usados de las ventas destino, y de las ventas origen
 * sus saldos generados (fecha de la DEV, factura) y sus cobros (efectivo).
 * @returns {Promise<{monto:number, casos:Array<{remision, origen, devolucion, monto}>}>}
 */
async function _saldoFavorDevolucionPrevia({ rfc, factura, cuentas }) {
  const res = { monto: 0, casos: [] };
  const rem = (s, f) => `${_serie(s)}-${String(f ?? '').trim()}`;
  const enGlobal = new Set((cuentas ?? []).filter(c => c.serieVenta).map(c => rem(c.serieVenta, c.folioVenta)));
  // Ventas de la global pagadas (no por APA) con saldo a favor.
  const destinos = [];
  for (const c of cuentas ?? []) {
    if (!c.serieVenta) continue;
    const sf = (c.cobros ?? []).filter(k => _serie(k.serieOrigen) !== 'APA')
      .some(k => (k.formasPago ?? []).some(fp => _forma(fp) === 'saldoFavor'));
    if (sf) destinos.push(c);
  }
  if (!destinos.length) return res;
  const lote = async (fn, ventas) => {
    const out = [];
    for (let i = 0; i < ventas.length; i += 40) {
      const parte = ventas.slice(i, i + 40);
      // Kore pide series y folios en pares (misma cantidad de elementos).
      out.push(...(await fn({ rfc, series: parte.map(v => v.serie), folios: parte.map(v => v.folio) }) ?? []));
    }
    return out;
  };
  const unicas = vs => [...new Map(vs.map(v => [`${v.serie}-${v.folio}`, v])).values()];
  const usados = await lote(obtenerSaldosFavor, unicas(destinos.map(c => ({ serie: _serie(c.serieVenta), folio: String(c.folioVenta).trim() }))));
  const usos = [];
  for (const c of usados) {
    const destino = rem(c.serieVenta, c.folioVenta);
    if (!destinos.some(d => rem(d.serieVenta, d.folioVenta) === destino)) continue; // el lote cruza series × folios
    for (const u of c.saldosFavorUsados ?? []) {
      if (_serie(u.serieOrigen) !== 'DEV' || !u.serieVenta) continue;
      const origen = rem(u.serieVenta, u.folioVenta);
      if (enGlobal.has(origen)) continue; // misma global: lo compensa su APA
      usos.push({ destino, origen, devolucion: rem(u.serieOrigen, u.folioOrigen), monto: Math.abs(Number(u.montoUsado) || 0) });
    }
  }
  if (!usos.length) return res;
  const origenes = [...new Set(usos.map(u => u.origen))].map(o => { const i = o.indexOf('-'); return { serie: o.slice(0, i), folio: o.slice(i + 1) }; });
  const [generados, cobrosOrigen] = await Promise.all([lote(obtenerSaldosFavor, origenes), lote(obtenerDesglosesCobroAlmacen, origenes)]);
  const genDe = new Map(generados.filter(c => c.serieVenta).map(c => [rem(c.serieVenta, c.folioVenta), c]));
  const cobDe = new Map(cobrosOrigen.filter(c => c.serieVenta).map(c => [rem(c.serieVenta, c.folioVenta), c]));
  const facturaDe = o => {
    const c = genDe.get(o) ?? cobDe.get(o);
    return c?.serieFactura && c?.folioFactura ? rem(c.serieFactura, c.folioFactura) : null;
  };
  const timbrado = await _timbradoDeFacturas(rfc, origenes.map(o => facturaDe(`${o.serie}-${o.folio}`)).filter(Boolean));
  const efectivoUsado = new Map(); // origen → efectivo que ya se tomó (una venta puede pagar varias)
  for (const u of usos) {
    const g = (genDe.get(u.origen)?.saldosFavorGenerados ?? [])
      .find(x => rem(x.serieOrigen, x.folioOrigen) === u.devolucion);
    if (!g?.fecha) continue;
    const tDev = new Date(g.fecha).getTime();
    const fo = facturaDe(u.origen);
    const tf = fo ? timbrado.get(fo) : null;
    if (fo && (!tf || tf.getTime() <= tDev)) continue; // factura timbrada antes de la DEV (o NUMO no la tiene): se resta
    // Efectivo con que se pagó la venta original antes de la devolución.
    let efectivo = 0;
    for (const k of cobDe.get(u.origen)?.cobros ?? []) {
      if (_serie(k.serieOrigen) === 'APA' || !k.fecha || new Date(k.fecha).getTime() > tDev) continue;
      for (const fp of k.formasPago ?? []) if (_forma(fp) === 'efectivo') efectivo += Number(fp.monto) || 0;
    }
    const monto = _r2(Math.min(u.monto, efectivo - (efectivoUsado.get(u.origen) ?? 0)));
    if (!(monto > 0.005)) continue;
    efectivoUsado.set(u.origen, (efectivoUsado.get(u.origen) ?? 0) + monto);
    res.monto = _r2(res.monto + monto);
    res.casos.push({ remision: u.destino, origen: u.origen, devolucion: u.devolucion, monto });
  }
  return res;
}

/**
 * "Contado facturado" por caja (2026-11-30, ver INFORMATIVOS): lo cobrado en efectivo ESE día con factura
 * individual (no global) — la hoja CONTADO FACTURADO del Excel del usuario. Requiere `esGlobal` del
 * detalle (`_completarDetalle`); una factura que NUMO no conoce (esGlobal null) no se cuenta.
 */
const CONCEPTOS_CONTADO = new Set(['efectivoFacturado', 'consignacionFacturada', 'abonosEfectivo', 'miscelaneaEfectivo']);
// Remisión de una sucursal JUNTA (PROMOTORIA I0 en CEDIS) cobrada en esta caja: en "Recibí efectivo" es
// mostrador (_sumar la marca recibidoMostrador), así que con factura individual es contado facturado
// (2026-12-02, pedido del usuario: I0-261200003 con factura I0-261200000 no salía en ningún renglón).
const _esJuntaMostrador = d => d.concepto === 'cobroOtraSucursal' && d.recibi === 'recibidoMostrador';
// Remisión de una sucursal JUNTA con factura individual PPD (2026-12-10, pedido del usuario: EJUTLA
// I0-261100446, factura PPD I0-261100241, ABO-261210163 $496.59 cobrado en CEDIS el 9-dic salía en
// Contado facturado): el cobro genera complemento de pago → en "Recibí efectivo" va en Cobranza, como
// una venta PPD propia. El total a entregar no cambia (solo el renglón de Recibí efectivo).
function _juntaPpdACobranza({ filas, detalle }) {
  for (const d of detalle) {
    if (!_esJuntaMostrador(d) || d.cobradoEl || d.saldoFavorDe || !d.factura || d.esGlobal !== false || !d._facturaPpd) continue;
    const f = filas.find(x => x.serie === d.serie && x.dia === d.dia);
    if (!f) continue;
    const imp = Number(d.importe) || 0;
    f.recibidoMostrador = _r2((f.recibidoMostrador || 0) - imp);
    f.recibidoCobranza = _r2((f.recibidoCobranza || 0) + imp);
    d.recibi = 'recibidoCobranza';
  }
}
/**
 * Pago contra entrega (CCE) amparado por una GLOBAL → "Consignación facturada" con la leyenda
 * PAGO CONTRA ENTREGA (2026-12-21, pedido del usuario: en su Excel todo lo que va en la global está
 * en POR FACTURAR; FERRETERIA LA RAZA CCE-261200124… del 19-dic salían en Efectivo facturado).
 * Solo cambia el renglón; el total a entregar es el mismo. Con factura individual se queda igual
 * (Contado facturado). Fichas guardadas antes no cambian hasta que se les da ↻ Actualizar.
 */
function _contraEntregaGlobalAConsignacion({ filas, detalle }) {
  for (const d of detalle) {
    if (d.concepto !== 'efectivoFacturado' || d.esGlobal !== true 
      || !(/^CCE-/i.test(String(d.cobro ?? '')) || d.tipoVenta === 'PAGO CONTRA ENTREGA')) continue;
    const f = filas.find(x => x.serie === d.serie && x.dia === d.dia);
    if (!f) continue;
    const imp = Number(d.facturado ?? d.importe) || 0; // lo que sumó (sin BN)
    f.efectivoFacturado = _r2((f.efectivoFacturado || 0) - imp);
    f.consignacionFacturada = _r2((f.consignacionFacturada || 0) + imp);
    d.concepto = 'consignacionFacturada';
    d.tipoVenta = 'PAGO CONTRA ENTREGA';
  }
}

/**
 * Consignación con factura INDIVIDUAL PUE (contado) → "Efectivo facturado" (2026-12-22, pedido del
 * usuario: MUNICIPIO VILLA DE TUTUTEPEC, A0-261212408, ficha CEDIS 19-dic). Kore la da como
 * consignación por la remisión, pero no va en ninguna global: es contado facturado, como las demás
 * facturas individuales. Con global, PPD o factura que NUMO no conoce (esGlobal null) no cambia.
 * Solo cambia el renglón; el total a entregar es el mismo.
 */
function _consignacionIndividualAEfectivo({ filas, detalle }) {
  for (const d of detalle) {
    if (d.concepto !== 'consignacionFacturada' || d.esGlobal !== false || d._facturaPpd) continue;
    const f = filas.find(x => x.serie === d.serie && x.dia === d.dia);
    if (!f) continue;
    const imp = Number(d.facturado ?? d.importe) || 0;
    f.consignacionFacturada = _r2((f.consignacionFacturada || 0) - imp);
    f.efectivoFacturado = _r2((f.efectivoFacturado || 0) + imp);
    d.concepto = 'efectivoFacturado';
  }
}

// 2026-12-22 (pedido del usuario: MUNICIPIO VILLA DE TUTUTEPEC, $9,139.82, CEDIS 19-dic): también lo cobrado
// en días anteriores cuya factura individual se timbró este día — suma en el total de esta ficha y no va en
// ninguna global ni contó el día del cobro (ahí iba sin factura).
function _contadoFacturado({ filas, detalle }) {
  for (const f of filas) f.contadoFacturadoEfectivo = 0;
  for (const d of detalle) {
    if (d.saldoFavorDe || !d.factura || d.esGlobal !== false) continue;
    if (!CONCEPTOS_CONTADO.has(d.concepto) && !_esJuntaMostrador(d)) continue;
    const f = filas.find(x => x.serie === d.serie && x.dia === d.dia);
    if (f) { f.contadoFacturadoEfectivo = _r2(f.contadoFacturadoEfectivo + (Number(d.importe) || 0)); d.recibi = 'contadoFacturadoEfectivo'; }
  }
}

/**
 * "Cobrado, pendiente de facturar" de "Recibí efectivo" (2026-12-23, ver INFORMATIVOS): el mostrador sale de
 * las globales, así que antes de timbrarlas lo cobrado no aparecía. Solo lo que NO tiene ninguna factura:
 * si ya se timbró otro día (`facturaPosterior`), la global ya lo cuenta en el mostrador del día de sus ventas
 * (y la individual en Contado facturado del día en que se timbró) → aquí se contaría dos veces. Lo de otras
 * sucursales sin factura ya va en Sucursales.
 */
function _pendienteFacturar({ filas, detalle }) {
  for (const f of filas) f.pendienteFacturarEfectivo = 0;
  for (const d of detalle) {
    if (!SIN_FACTURA.includes(d.concepto) || d.recibi !== 'recibidoMostrador' || d.factura || d.facturaPosterior || d.cobradoEl) continue;
    const f = filas.find(x => x.serie === d.serie && x.dia === d.dia);
    if (!f) continue;
    f.pendienteFacturarEfectivo = _r2(f.pendienteFacturarEfectivo + (Number(d.importe) || 0));
    d.recibi = 'pendienteFacturarEfectivo';
  }
}

// 2026-12-17: ya no se resta nada (las salidas son leyenda informativa, ver SALIDAS).
const _total = m => _r2(ENTRADAS.reduce((s, k) => s + m[k], 0));

/**
 * Cliente y si la factura es GLOBAL para cada renglón del detalle: de la
 * factura (CFDI en NUMO) y, sin factura, de la memoria kore_remisiones (sin
 * preguntar a Kore: con miles de remisiones daría 429).
 */
async function _completarDetalle({ rfc, detalle }) {
  const facturas = [...new Set(detalle.map(d => d.factura).filter(Boolean))];
  const porFactura = new Map();
  if (facturas.length) {
    const pares = facturas.map(f => { const i = f.indexOf('-'); return { serie: f.slice(0, i), folio: f.slice(i + 1) }; });
    const docs = await CFDI.find({ 'emisor.rfc': rfc, tipoDeComprobante: 'I', $or: pares })
      .select(`uuid serie folio satStatus erpStatus source metodoPago ${CAMPOS_GLOBAL}`).lean();
    for (const [uuid, c] of _vigentesPorUuid(docs)) {
      porFactura.set(`${_serie(c.serie)}-${String(c.folio ?? '').trim()}`, {
        uuid, esGlobal: _esGlobal(c), cliente: c.receptor?.nombre ?? null,
        ppd: String(c.metodoPago ?? '').toUpperCase() === 'PPD',
      });
    }
  }
  const remisiones = [...new Set(detalle.filter(d => d.remision && (!d.factura || porFactura.get(d.factura)?.esGlobal !== false)).map(d => d.remision))];
  const clienteDe = new Map();
  if (remisiones.length) {
    try {
      const KoreRemision = require('../erp/KoreRemision.model');
      const pares = remisiones.map(r => { const i = r.indexOf('-'); return { serie: r.slice(0, i), folio: r.slice(i + 1) }; });
      for (let i = 0; i < pares.length; i += 500) {
        const docs = await KoreRemision.find({ rfc, $or: pares.slice(i, i + 500) }).select('serie folio nombre').lean();
        for (const g of docs) clienteDe.set(`${_serie(g.serie)}-${String(g.folio).trim()}`, g.nombre ?? null);
      }
    } catch { /* sin la memoria el cliente queda vacío */ }
  }
  for (const d of detalle) {
    const f = d.factura ? porFactura.get(d.factura) : null;
    d.facturaUuid = f?.uuid ?? null;
    d.esGlobal = f ? f.esGlobal : null;
    // Solo para clasificar en esta corrida (no se guarda en la ficha).
    Object.defineProperty(d, '_facturaPpd', { value: !!f?.ppd, enumerable: false, configurable: true, writable: true });
    // Dotaciones (sin remisión ni factura): el cliente es la observación de la transferencia.
    if (!d.remision && !d.factura && DOTACIONES.includes(d.concepto)) continue;
    d.cliente = (f && !f.esGlobal ? f.cliente : null) ?? clienteDe.get(d.remision) ?? (f?.esGlobal ? 'PÚBLICO EN GENERAL' : null);
  }
  return detalle;
}

/**
 * Ficha de una sucursal en un rango de fechas (2026-11-05: el usuario ya no
 * quiere elegir globales — solo sucursal, rango, banco y denominaciones): el
 * efectivo de la caja de cada serie de la sucursal en cada día del rango, y la
 * suma, con el detalle de cada venta / cobro / salida (rastro venta → factura
 * o global). Los días sin ningún movimiento de efectivo no salen. Las cajas se
 * consultan una por una para no provocar 429 en Kore. `yaEnFicha`: cajas
 * (serie + día) que ya están en una ficha guardada vigente.
 */
async function calcularFicha({ rfc, centroCostoId, fechaInicio, fechaFin, ajustes = null }) {
  fechaFin = fechaFin || fechaInicio;
  if (!rfc) throw new BadRequestError('RFC requerido');
  if (centroCostoId == null || centroCostoId === '') throw new BadRequestError('Elige la sucursal');
  if (!FECHA_RE.test(fechaInicio ?? '') || !FECHA_RE.test(fechaFin ?? '')) throw new BadRequestError('Fechas inválidas (formato YYYY-MM-DD)');
  if (fechaFin < fechaInicio) throw new BadRequestError('La fecha final no puede ser anterior a la inicial');
  if (_dias(fechaInicio, fechaFin) > MAX_DIAS_FICHA) throw new BadRequestError(`El rango no puede pasar de ${MAX_DIAS_FICHA} días`);

  const ccBySerieMap = await centrosSvc.resolveBySerieMap();
  const entradas = Object.entries(ccBySerieMap).filter(([, c]) => String(c?.id) === String(centroCostoId));
  if (!entradas.length) throw new BadRequestError('La sucursal no tiene serie de facturación configurada');
  const series = [...new Set(entradas.map(([s]) => _serie(s)))].sort();
  const sucursal = entradas[0][1]?.sucursal ?? null;

  const dias = [];
  for (let d = fechaInicio; d <= fechaFin; d = new Date(new Date(`${d}T00:00:00Z`).getTime() + 86400000).toISOString().slice(0, 10)) dias.push(d);

  const advertencias = [];
  // Facturas de hoy / ayer que la descarga nocturna aún no trae (2026-11-26): una sola vez por
  // ficha y solo si hace falta (bajarlas tarda ~20 s). true = se trajeron sin error.
  let traidas = null;
  const asegurarRecientes = async () => {
    if (!traidas) {
      const { hoy, ayer } = _hoyAyer();
      traidas = traerFacturasRecientes({ series, fechaInicio: ayer, fechaFin: hoy }).then(r => {
        if (r?.error) advertencias.push(`No se pudieron traer de Kore las facturas del ${r.dias.join(' y ')} (${r.error}); pueden faltar globales de esos días.`);
        return !r?.error;
      });
    }
    return traidas;
  };
  const fallidas = [];
  const filas = [];
  let detalle = [];
  // Dotaciones de caja (informativas, 2026-12-17): una consulta a Kore por ficha; si falla, solo aviso.
  let transferencias = [];
  try {
    const { buscarTransferenciasCajas } = require('../erp/kore-caja.service');
    ({ raw: transferencias = [] } = await buscarTransferenciasCajas({
      // Kore filtra por fecha de SOLICITUD: el fondo de la mañana se pide la noche anterior (HIDALGO
      // 15-dic 20:25 → recibido 16-dic 08:13). Se pide un día antes y cuenta el día en que se recibe.
      fechaDesde: new Date(`${_masDias(fechaInicio, -1)}T00:00:00.000-06:00`).toISOString(),
      fechaHasta: new Date(`${fechaFin}T23:59:59.999-06:00`).toISOString(),
    }));
  } catch (e) {
    advertencias.push(`Kore no dio las transferencias entre cajas (${e.message}); la leyenda no trae dotaciones de fondo, gastos ni viáticos.`);
  }
  for (const dia of dias) {
    for (const serie of series) {
      try {
        const { montos, detalle: det, avisos = [], informativos = [] } = await _corteDeCaja({ rfc, serie, dia, seriesSucursal: series, seriesJuntas: SUCURSALES_JUNTAS[String(sucursal ?? '').trim().toUpperCase()] ?? [], asegurarRecientes, transferencias });
        if (avisos.length) { fallidas.push(`${serie}|${dia}`); advertencias.push(...avisos); }
        advertencias.push(...informativos);
        if (!CONCEPTOS.some(k => montos[k])) continue; // día sin movimiento de efectivo
        filas.push({ serie, dia, sucursal, ...montos, totalEntregar: _total(montos) });
        detalle = detalle.concat(det);
      } catch (err) {
        fallidas.push(`${serie}|${dia}`);
        advertencias.push(`Kore no respondió la caja ${serie} del ${dia} (${err.message}); no se incluyó en la ficha — vuelve a generarla más tarde.`);
      }
    }
  }
  await _completarDetalle({ rfc, detalle });
  advertencias.push(...await _mostradorKoreEfectivo({
    rfc, filas, detalle, propias: new Set([...series, ...(SUCURSALES_JUNTAS[String(sucursal ?? '').trim().toUpperCase()] ?? [])]),
  }));
  _juntaPpdACobranza({ filas, detalle });
  _contraEntregaGlobalAConsignacion({ filas, detalle });
  _consignacionIndividualAEfectivo({ filas, detalle });
  _contadoFacturado({ filas, detalle });
  _pendienteFacturar({ filas, detalle });
  const ajustesAplicados = await _aplicarAjustes({ rfc, series, fechaFin, filas, detalle, ajustes });
  _ordenarDetalle(detalle);
  // Leyenda de las ventas con pago mixto (2026-12-30): solo informa.
  advertencias.push(...await agregarPagoMixto({ rfc, filas: _cobrosEnEfectivo(detalle) }));

  const totales = _totalesDe(filas);
  const guardadas = require('./reportes-por-facturar.fichas-guardadas');
  const yaEnFicha = await guardadas.cajasYaGuardadas({ rfc, cajas: filas.map(f => `${f.serie}|${f.dia}`) });
  return {
    generadoEn: new Date(),
    centroCostoId: Number(centroCostoId),
    sucursal,
    series,
    fechaInicio,
    fechaFin,
    cortes: filas,
    totales,
    detalle,
    yaEnFicha,
    incompleta: fallidas.length > 0,
    advertencias: advertencias.length ? advertencias : null,
    // Fichas desde 2026-11-26: el retiro de efectivo es informativo (no resta).
    retiroEfectivoInformativo: true,
    // Fichas desde 2026-12-17: devoluciones, gastos, viáticos y faltante son leyenda (no restan).
    salidasInformativas: true,
    // Lo que el guardado tiene que registrar (no se manda a la pantalla).
    ...(ajustesAplicados ? { _ajustes: ajustesAplicados } : {}),
  };
}

const _cobrosEnEfectivo = detalle => detalle.filter(d => ENTRADAS.includes(d.concepto) || SIN_FACTURA.includes(d.concepto));

// Lo sin factura (no suma) va al final del anexo, con su desglose (2026-11-25).
function _ordenarDetalle(detalle) {
  const _alFinal = d => (SIN_FACTURA.includes(d.concepto) ? 1 : 0);
  detalle.sort((a, b) => _alFinal(a) - _alFinal(b) || a.dia.localeCompare(b.dia) || a.serie.localeCompare(b.serie)
    || CONCEPTOS.indexOf(a.concepto) - CONCEPTOS.indexOf(b.concepto) || String(a.fecha).localeCompare(String(b.fecha)));
}

const _totalesDe = filas => Object.fromEntries([...CONCEPTOS, 'totalEntregar'].map(k => [k, _r2(filas.reduce((s, f) => s + (Number(f[k]) || 0), 0))]));

/**
 * Ficha ya calculada (guardada 10 min al generarla, ver fichas-calculo.js) con las ventas quitadas /
 * agregadas de ahora (2026-12-17): mismo resultado que calcularFicha con `ajustes`, sin volver a Kore.
 * Vuelve a leer las ventas quitadas registradas y las fichas guardadas de esos días.
 */
async function aplicarAjustesACalculo({ rfc, ficha, ajustes = null }) {
  const aj = await _aplicarAjustes({ rfc, series: ficha.series, fechaFin: ficha.fechaFin, filas: ficha.cortes, detalle: ficha.detalle, ajustes });
  _ordenarDetalle(ficha.detalle);
  await agregarPagoMixto({ rfc, filas: ficha.detalle.filter(d => d.concepto === 'ventaAgregada' && !d.pagoMixto), soloMemoria: true });
  ficha.totales = _totalesDe(ficha.cortes);
  const guardadas = require('./reportes-por-facturar.fichas-guardadas');
  ficha.yaEnFicha = await guardadas.cajasYaGuardadas({ rfc, cajas: ficha.cortes.map(f => `${f.serie}|${f.dia}`) });
  delete ficha._ajustes;
  if (aj) ficha._ajustes = aj;
  return ficha;
}

// Renglones de "Recibí efectivo" que se ajustan al retirar una venta (el mostrador sale de las globales).
const RECIBI_AJUSTABLE = new Set(['recibidoCobranza', 'recibidoOtrasSucursales', 'contadoFacturadoEfectivo']);
/**
 * ¿La ficha ya cuenta este cobro en "Recibí efectivo"? (2026-12-28, N0-261201447 / CCE-261200149: cobrado el
 * 21-dic en CEDIS sin factura, facturado el 24 y movido a la ficha del 21): agregarla ahí no lo suma otra vez.
 */
const _yaRecibido = (detalle, r) => !!r.cobro && detalle.some(d => d.recibi && d.concepto !== 'ventaAgregada' && d.cobro === r.cobro && (d.remision ?? '') === (r.remision ?? ''));
/**
 * Lo cobrado en días anteriores y facturado hoy, por caja, concepto y día de cobro (2026-12-30, pedido del usuario:
 * va en su propio renglón de la ficha; sigue sumando al total). Mismo criterio que `_separados` de la pantalla.
 */
function diasAnteriores(detalle) {
  const por = new Map();
  for (const d of detalle ?? []) {
    if (!d.cobradoEl || d.saldoFavorDe || d.concepto === 'ventaAgregada' || !ENTRADAS.includes(d.concepto)) continue;
    const k = [d.serie, d.dia, d.concepto, d.cobradoEl].join('|');
    const x = por.get(k) ?? { serie: d.serie, dia: d.dia, concepto: d.concepto, cobradoEl: d.cobradoEl, importe: 0 };
    x.importe = _r2(x.importe + (Number(d.importe) || 0));
    por.set(k, x);
  }
  return [...por.values()];
}

/** Cobrado un día anterior y facturado hoy: está en "Cobrado en días anteriores, facturado hoy" (recibidoDiasAnteriores). */
const _deDiasAnteriores = d => !!d.cobradoEl && !d.saldoFavorDe && d.concepto !== 'ventaAgregada';
// Categorías entre las que se puede mover una venta (2026-12-22): los renglones que suman, menos las agregadas.
const CATEGORIAS_MOVIBLES = ENTRADAS.filter(k => k !== 'ventaAgregada');
const _claveMovida = d => [d.serie, d.dia, d.remision ?? '', d.cobro ?? ''].join('|');
/**
 * Mover ventas de categoría (2026-12-22, pedido del usuario; permiso reportes:fichas-efectivo:mover).
 * Solo cambia el renglón donde suman: el total a depositar y "Recibí efectivo" quedan igual.
 * `ajustes.mover` = las que se piden ahora (con `motivoMover`); `ajustes.movidas` = las que ya tenía la
 * ficha (al Actualizar): se buscan sin el concepto, porque una regla nueva pudo cambiarlo.
 * @returns {{ movidas: object[], perdidas: object[] }} lo que la ficha debe guardar y lo que ya no se encontró
 */
function _moverVentas({ filas, detalle, ajustes }) {
  const movidas = [];
  const perdidas = [];
  const mover = (d, a, info) => {
    const fila = filas.find(f => f.serie === d.serie && f.dia === d.dia);
    if (!fila) return false;
    const importe = _r2(d.facturado ?? d.importe);
    const de = d.concepto;
    fila[de] = _r2((fila[de] || 0) - importe);
    fila[a] = _r2((fila[a] || 0) + importe);
    Object.assign(d, { concepto: a, conceptoMovidoDe: de, motivoMover: info.motivo, movidaPor: info.por?.nombre ?? null, movidaEn: info.en });
    movidas.push({
      serie: d.serie, dia: d.dia, remision: d.remision ?? null, cobro: d.cobro ?? null, factura: d.factura ?? null,
      cliente: d.cliente ?? null, importe, de, a, motivo: info.motivo, por: info.por ?? null, en: info.en,
    });
    return true;
  };
  for (const r of ajustes?.movidas ?? []) {
    const renglones = detalle.filter(d => !d.conceptoMovidoDe && CATEGORIAS_MOVIBLES.includes(d.concepto) && _claveMovida(d) === _claveMovida(r));
    if (!renglones.length) { perdidas.push(r); continue; }
    // Si ya está en su destino (una regla la clasifica ahí), no hay nada que mover.
    for (const d of renglones) if (d.concepto !== r.a) mover(d, r.a, r);
  }
  const pedidas = new Map((ajustes?.mover ?? []).map(q => [_claveVenta(q), q.a]));
  const info = { motivo: ajustes?.motivoMover ?? null, por: ajustes?.movidoPor ?? null, en: new Date() };
  const hechas = new Set();
  for (const d of detalle) {
    const k = _claveVenta(d);
    if (d.conceptoMovidoDe || !pedidas.has(k) || !CATEGORIAS_MOVIBLES.includes(d.concepto)) continue;
    if (mover(d, pedidas.get(k), info)) hechas.add(k);
  }
  if (hechas.size !== pedidas.size) throw new BadRequestError('Alguna venta a mover ya no está en la ficha o también se está retirando; vuelve a generarla.');
  return { movidas, perdidas };
}
const _claveVenta = d => [d.serie, d.dia, d.concepto, d.remision ?? '', d.cobro ?? ''].join('|');
/**
 * Botón "Ventas" de la ficha (2026-12-17, pedido del usuario). Quita de la ficha los renglones que suman
 * registrados como quitados (VentaQuitadaFicha, de cualquier ficha guardada) y los que se piden ahora
 * (`ajustes.quitar` con `ajustes.motivo`): pasan a `ventaQuitada` (informativo) y restan de su concepto
 * y del total. Agrega a esta ficha (último día, primera serie) las ventas quitadas pendientes que se
 * piden (`ajustes.agregar`, ids) y las que ya agregó la ficha `ajustes.fichaId` (al Actualizar).
 * @returns {{ quitados: object[], agregados: string[] } | null} lo nuevo que el guardado debe registrar
 */
async function _aplicarAjustes({ rfc, series, fechaFin, filas, detalle, ajustes }) {
  const VentaQuitada = require('./VentaQuitadaFicha.model');
  const dias = new Set(filas.map(f => f.dia));
  const registradas = dias.size
    ? await VentaQuitada.find({ rfc, serie: { $in: series }, dia: { $in: [...dias] } }).lean()
    : [];
  const motivoDe = new Map(registradas.map(r => [_claveVenta(r), r.motivo]));
  const nuevas = new Set((ajustes?.quitar ?? []).map(q => _claveVenta(q)).filter(k => !motivoDe.has(k)));
  const motivoNuevo = String(ajustes?.motivo ?? '').trim();
  const quitados = [];
  for (const d of detalle) {
    if (!ENTRADAS.includes(d.concepto) || d.concepto === 'ventaAgregada') continue;
    const k = _claveVenta(d);
    const nueva = nuevas.has(k);
    if (!nueva && !motivoDe.has(k)) continue;
    const fila = filas.find(f => f.serie === d.serie && f.dia === d.dia);
    if (!fila) continue;
    const importe = _r2(d.facturado ?? d.importe);
    fila[d.concepto] = _r2(fila[d.concepto] - importe);
    fila.ventaQuitada = _r2((fila.ventaQuitada || 0) + importe);
    fila.totalEntregar = _r2(fila.totalEntregar - importe);
    // "Recibí efectivo" (2026-12-21, pedido del usuario: ficha 12014 CEDIS 18-dic mostraba Cobranza - Efectivo
    // $100,418.04 con los 8 abonos retirados; debía ser $89,847.06): lo retirado no se recibió.
    if (RECIBI_AJUSTABLE.has(d.recibi)) {
      fila[d.recibi] = _r2((fila[d.recibi] || 0) - (Number(d.importe) || 0));
      d.recibiOriginal = d.recibi;
      delete d.recibi;
    }
    if (_deDiasAnteriores(d) && fila.recibidoDiasAnteriores != null) fila.recibidoDiasAnteriores = _r2(fila.recibidoDiasAnteriores - (Number(d.importe) || 0));
    d.conceptoOriginal = d.concepto;
    d.concepto = 'ventaQuitada';
    d.motivo = nueva ? motivoNuevo : motivoDe.get(k);
    if (nueva) { quitados.push({ ...d, concepto: d.conceptoOriginal, importe }); nuevas.delete(k); }
  }
  if (nuevas.size) throw new BadRequestError('Alguna venta a retirar ya no está en la ficha; vuelve a generarla.');
  const { movidas, perdidas } = _moverVentas({ filas, detalle, ajustes });

  const ids = (ajustes?.agregar ?? []).map(String);
  const filtros = [];
  if (ids.length) filtros.push({ _id: { $in: ids }, estado: 'quitada' });
  if (ajustes?.fichaId) filtros.push({ fichaAgregaId: ajustes.fichaId, estado: 'agregada' });
  const porAgregar = filtros.length ? await VentaQuitada.find({ rfc, $or: filtros }).lean() : [];
  if (ids.length && porAgregar.filter(r => r.estado === 'quitada').length !== ids.length) {
    throw new BadRequestError('Alguna venta por agregar ya se agregó a otra ficha; vuelve a abrir Ventas.');
  }
  for (const r of porAgregar) {
    const serie = r.agregadaSerie || series[0];
    let fila = filas.find(f => f.serie === serie && f.dia === fechaFin) ?? filas[filas.length - 1];
    if (!fila) {
      fila = { serie, dia: fechaFin, sucursal: null, ...Object.fromEntries(CONCEPTOS.map(k => [k, 0])), totalEntregar: 0 };
      filas.push(fila);
    }
    fila.ventaAgregada = _r2((fila.ventaAgregada || 0) + r.importe);
    fila.totalEntregar = _r2(fila.totalEntregar + r.importe);
    // Lo agregado sí se recibió con esta ficha (2026-12-21): en "Recibí efectivo" va en Cobranza
    // (cobro de otra sucursal → Sucursales).
    const recibi = _yaRecibido(detalle, r) ? null : r.concepto === 'cobroOtraSucursal' ? 'recibidoOtrasSucursales' : 'recibidoCobranza';
    if (recibi) fila[recibi] = _r2((fila[recibi] || 0) + r.importe);
    detalle.push({
      ...(recibi ? { recibi } : {}),
      dia: fila.dia, serie: fila.serie, concepto: 'ventaAgregada', remision: r.remision, factura: r.factura, cobro: r.cobro,
      cliente: r.cliente, fecha: r.fecha, importe: r.importe, facturado: r.importe, cobradoEl: r.cobradoEl ?? r.dia, motivo: r.motivo,
      motivoAgregar: ajustes?.motivoAgregar || r.agregadaMotivo || null,
      ventaQuitadaId: String(r._id),
    });
  }
  if (!ajustes) return null;
  return { quitados, agregados: ids, serieAgregada: series[0], motivoAgregar: ajustes.motivoAgregar || null, movidas, movidasPerdidas: perdidas };
}

/**
 * Anexo › Actualizar (2026-11-06, pedido del usuario): ¿las ventas que estaban
 * sin factura (consignación, miscelánea…) ya se facturaron? Vuelve a pedir a
 * Kore, SIN caché, el corte de las cajas (serie + día) que tienen renglones
 * sin factura y les pone la factura que tengan ahora (`facturadaDespues`).
 * Los importes y conceptos NO cambian: la ficha ya se entregó así. Muta y
 * regresa `detalle`. Las cajas se consultan una por una (429 de Kore).
 */
async function actualizarFacturasDetalle({ rfc, detalle }) {
  if (!rfc) throw new BadRequestError('RFC requerido');
  const lista = Array.isArray(detalle) ? detalle : [];
  const sinFactura = lista.filter(d => d?.remision && !d.factura && (ENTRADAS.includes(d.concepto) || SIN_FACTURA.includes(d.concepto)));
  const cajas = [...new Set(sinFactura.map(d => `${_serie(d.serie)}|${d.dia}`))]
    .filter(c => FECHA_RE.test(c.split('|')[1] ?? ''));
  const facturaDe = new Map(); // remisión → factura actual
  const advertencias = [];
  for (const caja of cajas) {
    const [serie, dia] = caja.split('|');
    try {
      const cuentas = await obtenerDesglosesCobroAlmacenPorCentro({
        rfc, centro: serie, sinCache: true,
        fechaDesde: new Date(`${dia}T00:00:00.000-06:00`).toISOString(),
        fechaHasta: new Date(`${dia}T23:59:59.999-06:00`).toISOString(),
      });
      // Kore sigue mostrando la factura cancelada: no cuenta como facturada (2026-12-28).
      const deEsta = new Set(sinFactura.filter(d => `${_serie(d.serie)}|${d.dia}` === caja).map(d => d.remision));
      const suyas = (cuentas ?? []).filter(c => deEsta.has(`${_serie(c.serieVenta)}-${String(c.folioVenta ?? '').trim()}`));
      for (const c of await canceladas.resolverCanceladas({ rfc, cuentas: suyas })) {
        if (!c.serieFactura || !c.serieVenta || !c.folioVenta) continue;
        facturaDe.set(`${_serie(c.serieVenta)}-${String(c.folioVenta).trim()}`, `${_serie(c.serieFactura)}-${String(c.folioFactura ?? '').trim()}`);
      }
    } catch (err) {
      advertencias.push(`Kore no respondió la caja ${serie} del ${dia} (${err.message}); vuelve a intentarlo.`);
    }
  }
  let nuevas = 0;
  for (const d of sinFactura) {
    const f = facturaDe.get(d.remision);
    if (f) { d.factura = f; d.facturadaDespues = true; nuevas++; }
  }
  if (nuevas) await _completarDetalle({ rfc, detalle: lista });
  return {
    detalle: lista,
    nuevas,
    siguenSinFactura: sinFactura.filter(d => !d.factura).length,
    actualizadoEn: new Date(),
    advertencias: advertencias.length ? advertencias : null,
  };
}

/**
 * Bancos dados de alta en Bancos (los que tienen movimientos o configuración),
 * con su número de cuenta para la ficha.
 */
async function listarBancos() {
  const BankMovement = require('../banks/BankMovement.model');
  const bankConfigRepo = require('../banks/repositories/bank-config.repository');
  const [nombres, configs] = await Promise.all([
    BankMovement.distinct('banco'),
    bankConfigRepo.findAllAsMap().catch(() => new Map()),
  ]);
  const todos = [...new Set([...nombres, ...configs.keys()].filter(Boolean))].sort((a, b) => a.localeCompare(b));
  return todos.map(banco => ({ banco, numeroCuenta: configs.get(banco)?.numeroCuenta ?? null }));
}

module.exports = { diasAnteriores, _vigentesPorUuid, _diaFactura, _pendienteFacturar, _yaSumadosEnOtroDia, listarGlobales, calcularFicha, aplicarAjustesACalculo, _aplicarAjustes, _moverVentas, _ordenarDetalle, _yaRecibido, _deDiasAnteriores, RECIBI_AJUSTABLE, CATEGORIAS_MOVIBLES, _movimientosAlDia, _saldoDeCobrosGuardado, listarBancos, actualizarFacturasDetalle, _corteDeCaja, _clasificar, _mostradorKoreEfectivo, _contadoFacturado, _juntaPpdACobranza, _contraEntregaGlobalAConsignacion, _consignacionIndividualAEfectivo, _conceptoDotacion, ENTRADAS, SALIDAS, DOTACIONES, SIN_FACTURA, CONCEPTOS };
