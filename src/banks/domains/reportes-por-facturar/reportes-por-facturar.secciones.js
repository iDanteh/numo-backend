'use strict';

/**
 * reportes-por-facturar.secciones.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Pestañas y hojas del reporte "Por facturar" con el formato del Excel del
 * usuario "MOSTRADOR 2026" (2026-10-29, pedido del usuario: "así lo quiero"),
 * con los depósitos agrupados por cliente:
 *
 *   mostrador   MOSTRADOR <serie> — una hoja por almacén (2026-10-30), un
 *               bloque por factura global (orden de fecha): FECHA, DESCRIPCIÓN, IMPORTE,
 *               BANCO, REM, CLIENTE, ID NUMO, con los cobros en EFECTIVO /
 *               SALDO A FAVOR de Kore; al final, un bloque sin folio con los
 *               pendientes de generar factura.
 *   ref         REF. <serie> — PPD ya facturado a nombre del cliente, una hoja
 *               por almacén (como "REF. HIDG1" / "REF. CONTRU."), un bloque
 *               por día: FACTURA, ORIGEN (remisiones), CTE, CTE FACTURADO.
 *               Las "especiales" (factura a nombre de OTRO: CRISLA, PROEDISA…)
 *               van en la misma REF., renglón en color (2026-11-20; antes
 *               pestaña FACT ESPECIALES aparte).
 *   ficha       X FAC CON FICHA DE DEP — depósitos identificados que solo
 *               abonan (las remisiones todavía deben saldo).
 *   efectivo    DEPÓSITOS EN EFECTIVO — sin asociar a ninguna venta.
 *   otraCaja    "<serie> COBRADAS EN <sucursal>" (2026-10-30) — cobros de Kore en
 *               la caja de otro almacén (A0 cobradas en Puerto), una hoja por par.
 *
 * Antes (2026-10-28): una hoja por sección y almacén con columnas de formas
 * de pago — el usuario pidió quitarlo y dejar su formato de 7 columnas.
 */

const { tablasMostrador, agregarHojaDepositosEfectivo } = require('../cfdi-mapping/mostrador-hoja');
const { agregarHojaResumen, estatusDe } = require('./reportes-por-facturar.resumen');
const { separarFormas } = require('./reportes-por-facturar.formas-deposito');

const SECCIONES = {
  mostrador:  { titulo: 'MOSTRADOR',              hoja: 'MOSTRADOR' },
  ref:        { titulo: 'REF. — PPD YA FACTURADO A NOMBRE DEL CLIENTE', hoja: 'REF.' },
  ficha:      { titulo: 'X FAC CON FICHA DE DEP', hoja: 'X FAC CON FICHA DE DEP' },
  efectivo:   { titulo: 'DEPÓSITOS EN EFECTIVO — SIN ASOCIAR A NINGUNA VENTA', hoja: 'DEPÓSITOS EN EFECTIVO' },
  otraCaja:   { titulo: 'COBRADAS EN OTRA CAJA',  hoja: 'COBRADAS EN' },
  // Formato "RESUMEN POR FACTURAR.xls" del usuario, hoja aparte (2026-11-12).
  resumen:    { titulo: 'RESUMEN POR FACTURAR',   hoja: 'RESUMEN POR FACTURAR' },
};

const NO_IDENTIFICADO = 'CLIENTE NO IDENTIFICADO';

const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;
const _serie = v => String(v ?? '').trim().toUpperCase();
const _folio = f => `${f.serie ?? ''}-${f.folio ?? ''}`;
const _diaMx = f => (f ? new Date(new Date(f).getTime() - 6 * 3600000).toISOString().slice(0, 10) : null);
const _suma = ds => _r2(ds.reduce((s, d) => s + (Number(d.importe) || 0), 0));
// Almacén (serie A0, I0…) de un depósito: el de su remisión; sin remisión, el de la factura.
const _serieDeposito = (d, serieFactura = '') => _serie(String(d.remisiones?.[0] ?? '').split('-')[0]) || _serie(serieFactura);

/** Depósitos agrupados por cliente: alfabético, "CLIENTE NO IDENTIFICADO" al final. */
function agruparPorCliente(depositos) {
  const porCliente = new Map();
  for (const d of depositos) {
    const c = d.cliente || NO_IDENTIFICADO;
    if (!porCliente.has(c)) porCliente.set(c, []);
    porCliente.get(c).push(d);
  }
  return [...porCliente.keys()]
    .sort((a, b) => (a === NO_IDENTIFICADO) - (b === NO_IDENTIFICADO) || a.localeCompare(b, 'es'))
    .map(cliente => ({ cliente, depositos: porCliente.get(cliente), total: _suma(porCliente.get(cliente)) }));
}

// ── Forma de pago (2026-10-30, pedido del usuario: "que venga la forma de pago
// — efectivo, transferencia, depósito… por si hubo un pago mixto — y al final
// el total de EFECTIVO; ojo, solo efectivo, el DEPÓSITO EN EFECTIVO va aparte").
// Sale de `formasPago` de cada depósito (cobros de Kore de sus remisiones,
// mostrador.service.formasPagoDeCuentas); los renglones de Kore (cobro en
// caja / saldo a favor) son de su propia forma. Para los totales, el importe
// del renglón se reparte en proporción a sus formas (un mixto no cuenta dos
// veces ni más que su importe).
const FORMAS = [
  ['efectivo', 'EFECTIVO'], ['depositoEfectivo', 'DEPÓSITO EN EFECTIVO'], ['transferencia', 'TRANSFERENCIA'],
  ['tarjeta', 'TARJETA'], ['cheque', 'CHEQUE'], ['abonos', 'ABONO EN EFECTIVO'], ['otras', 'SALDO A FAVOR / OTRAS'],
];
const ETIQUETA_FORMA = Object.fromEntries(FORMAS);
const _dinero = n => `$${(Number(n) || 0).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;

function formaPagoDe(d) {
  const importe = Number(d.importe) || 0;
  let montos = d.formasPago;
  if (!montos && d.deKore) {
    montos = /efectivo/i.test(d.banco ?? '') ? { efectivo: importe } : { otras: importe };
  }
  const presentes = FORMAS.map(([f]) => f).filter(f => (Number(montos?.[f]) || 0) > 0.005);
  if (!presentes.length) return { texto: '—', partes: {} };
  const suma = presentes.reduce((s, f) => s + Number(montos[f]), 0);
  const partes = Object.fromEntries(presentes.map(f => [f, _r2(importe * Number(montos[f]) / suma)]));
  // Un pago mixto separado en renglones sigue diciendo MIXTO, con lo que es de ese renglón (2026-12-30).
  const texto = presentes.length === 1 && !d.pagoMixto
    ? ETIQUETA_FORMA[presentes[0]]
    : `MIXTO: ${presentes.map(f => `${ETIQUETA_FORMA[f]} ${_dinero(montos[f])}`).join(' + ')}`;
  return { texto, partes };
}

/** Totales por forma de pago de una lista de bloques ({ efectivo, depositoEfectivo, … }). */
function totalesPorForma(bloques) {
  const t = Object.fromEntries(FORMAS.map(([f]) => [f, 0]));
  for (const b of bloques ?? []) for (const f of Object.keys(t)) t[f] = _r2(t[f] + (Number(b.formas?.[f]) || 0));
  return t;
}

const _bloque = (extra, depositos) => {
  // El cobro en efectivo cuyo detalle ya va completo en el depósito de su venta, en este mismo bloque, no lo
  // repite debajo (2026-12-30, pedido del usuario).
  const detallados = new Set(depositos.filter(d => !d.efectivoDeVenta && d.pagoMixto)
    .flatMap(d => (d.historialAbonos ?? []).flatMap(h => h.abonos.map(a => `${h.remision}|${a.movimiento}`))));
  const repetido = d => !!d.efectivoDeVenta && d.efectivoDeVenta.every(m => detallados.has(`${d.remisiones[0]}|${m}`));
  const filas = depositos.map(d => { const fp = formaPagoDe(d); return { ...d, formaPago: fp.texto, _partes: fp.partes, ...(repetido(d) ? { detalleEnDeposito: true } : {}) }; });
  const formas = Object.fromEntries(FORMAS.map(([f]) => [f, 0]));
  for (const d of filas) for (const [f, m] of Object.entries(d._partes)) formas[f] = _r2(formas[f] + m);
  for (const d of filas) delete d._partes;
  return { ...extra, grupos: agruparPorCliente(filas), total: _suma(filas), formas };
};

// Nombre comparable: sin acentos, signos ni "SA DE CV" y similares.
const _norm = s => String(s ?? '').toUpperCase().normalize('NFD').replace(/[̀-ͯ]/g, '')
  .replace(/[^A-Z0-9 ]/g, ' ').replace(/\b(S|SA|DE|CV|C|V|RL|SAPI|SC|SAS|DEL|LA|EL|Y)\b/g, ' ').replace(/\s+/g, ' ').trim();
/**
 * Factura a nombre de OTRO (FACT ESPECIALES): el receptor del CFDI no es
 * ninguno de los clientes de las remisiones. Sin receptor o sin cliente no
 * se puede saber → no es especial.
 */
function esEspecial(cliente, receptor) {
  const r = _norm(receptor);
  const cs = String(cliente ?? '').split(' / ').map(_norm).filter(Boolean);
  if (!r || !cs.length) return false;
  return !cs.some(c => c === r || c.includes(r) || r.includes(c));
}

/**
 * Las secciones listas para la pantalla y el Excel.
 * @param {object} datos  `datos` guardados del reporte
 * @param {(serie) => string|null} sucursalDe
 */
// Cobradas solo en la caja de otro almacén (2026-10-30): sus renglones salen
// únicamente en "COBRADAS EN …", no en MOSTRADOR / REF. / pendientes / ficha.
function _sinCobradasEnOtraCaja(datos) {
  const solo = new Set(datos?.remisionesSoloOtraCaja ?? []);
  if (!solo.size) return datos;
  const queda = d => !(d.remisiones?.length && d.remisiones.every(r => solo.has(r)));
  const porFactura = fs => (fs ?? []).map(f => ({ ...f, depositos: (f.depositos ?? []).filter(queda) }));
  return {
    ...datos,
    movimientosMostrador:       porFactura(datos.movimientosMostrador),
    cobrosCajaGlobales:         porFactura(datos.cobrosCajaGlobales).filter(f => f.depositos.length),
    depositosPendientesFactura: (datos.depositosPendientesFactura ?? []).filter(queda),
    depositosPendientesPago:    (datos.depositosPendientesPago ?? []).filter(queda),
  };
}

// Cada depósito con SU forma de pago (no la de toda la venta) y el efectivo de
// caja de las ventas sin factura en su propio renglón (2026-12-29).
function _conFormasPropias(datos, sucursalDe) {
  if (!datos) return datos;
  // Caja que cobró: la de otro almacén si el cobro está en "COBRADAS EN …"; si no, la de su remisión.
  const otraCaja = new Map((datos.cobrosOtraCaja ?? []).map(c => [`${c.remisiones?.[0]}|${/COBRO (\S+) EN CAJA/.exec(c.descripcion ?? '')?.[1]}`, c.caja]));
  const cajaDe = (movimiento, remision) => {
    const serie = _serie(otraCaja.get(`${remision}|${movimiento}`) ?? remision.split('-')[0]);
    return `CAJA ${sucursalDe(serie) ?? serie}`.toUpperCase();
  };
  const porFactura = fs => (fs ?? []).map(f => ({ ...f, depositos: separarFormas([f.depositos])[0] }));
  const [pendientesFactura, pendientesPago] = separarFormas([datos.depositosPendientesFactura, datos.depositosPendientesPago], { conEfectivo: true, cajaDe });
  return {
    ...datos,
    movimientosMostrador:       porFactura(datos.movimientosMostrador),
    cobrosCajaGlobales:         porFactura(datos.cobrosCajaGlobales),
    depositosPendientesFactura: pendientesFactura,
    depositosPendientesPago:    pendientesPago,
  };
}

function armarSecciones(datosCompletos, sucursalDe = () => null, { fechaFin = null } = {}) {
  const datos = _conFormasPropias(_sinCobradasEnOtraCaja(datosCompletos), sucursalDe);
  const t = tablasMostrador(datos);

  // ── MOSTRADOR: globales (depósitos + cobros de caja de Kore) + pendientes ──
  const globales = new Map();
  for (const f of t.facturasGlobales) globales.set(String(f.uuid ?? _folio(f)).toUpperCase(), { ...f, depositos: [...f.depositos] });
  for (const f of datos?.cobrosCajaGlobales ?? []) {
    const k = String(f.uuid ?? _folio(f)).toUpperCase();
    if (globales.has(k)) {
      // Un depósito de Bancos (ID NUMO) no se repite en el bloque.
      const g = globales.get(k);
      const ya = new Set(g.depositos.map(d => String(d.idNumo ?? '')).filter(id => id && id !== 'S/R'));
      g.depositos.push(...f.depositos.filter(d => !ya.has(String(d.idNumo ?? ''))));
      if (f.otrasFacturas?.length) g.otrasFacturas = [...new Set([...(g.otrasFacturas ?? []), ...f.otrasFacturas])].sort();
    }
    else globales.set(k, { ...f, depositos: [...f.depositos] });
  }
  // Una hoja por almacén (2026-10-30, pedido del usuario: "mostrador A0,
  // mostrador I0…"): la global va en el de su serie; un pendiente, en el de
  // su remisión.
  const mostradorPorSerie = new Map();
  const almacenMostrador = serie => {
    if (!mostradorPorSerie.has(serie)) mostradorPorSerie.set(serie, { globales: [], pendientes: [] });
    return mostradorPorSerie.get(serie);
  };
  for (const f of globales.values()) almacenMostrador(_serie(f.serie)).globales.push(f);
  for (const d of t.depositosPendientes) almacenMostrador(_serieDeposito(d)).pendientes.push(d);
  const mostrador = [...mostradorPorSerie.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([serie, { globales: gs, pendientes }]) => {
    const bloques = gs
      .sort((a, b) => String(_diaMx(a.fechaFactura) ?? '').localeCompare(String(_diaMx(b.fechaFactura) ?? '')) || _folio(a).localeCompare(_folio(b)))
      .map(f => _bloque({
        tipo: 'global', serie, sucursal: sucursalDe(serie), factura: _folio(f),
        fechaFactura: f.fechaFactura ?? null, totalFactura: f.totalFactura ?? null,
        // Refacturada (2026-10-30): las otras facturas de sus mismas remisiones.
        otrasFacturas: f.otrasFacturas ?? [],
      }, f.depositos.map(d => ({ ...d, factura: _folio(f) }))));
    if (pendientes.length) bloques.push(_bloque({ tipo: 'pendiente', fecha: fechaFin, serie, sucursal: sucursalDe(serie) }, pendientes));
    return { serie, sucursal: sucursalDe(serie), bloques };
  });

  // ── REF. (por almacén) ────────────────────────────────────────────────────
  // 2026-11-20 (usuario: "las facturas especiales y las REF … juntas sin
  // separación", "en todo" y "con color de renglón"): las especiales (factura
  // a nombre de otro) van en el mismo bloque del día de su REF. con
  // `especial: true` → renglón en color en pantalla y Excel.
  const refPorSerie = new Map();
  for (const f of t.ppdFacturadoCliente) {
    const dia = _diaMx(f.fechaFactura);
    for (const d of f.depositos) {
      const fila = { ...d, factura: _folio(f), clienteFacturado: f.receptorNombre ?? '' };
      if (esEspecial(d.cliente, f.receptorNombre)) fila.especial = true;
      const serie = _serieDeposito(d, f.serie);
      if (!refPorSerie.has(serie)) refPorSerie.set(serie, new Map());
      const porDia = refPorSerie.get(serie);
      if (!porDia.has(dia)) porDia.set(dia, []);
      porDia.get(dia).push(fila);
    }
  }
  const ref = [...refPorSerie.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([serie, porDia]) => ({
    serie,
    sucursal: sucursalDe(serie),
    bloques: [...porDia.entries()].sort(([a], [b]) => String(a).localeCompare(String(b)))
      .map(([fecha, ds]) => _bloque({ fecha, serie, sucursal: sucursalDe(serie) }, ds)),
  }));

  return {
    mostrador,
    ref,
    // Ya no hay pestaña FACT ESPECIALES (van en REF.); vacío para pantallas viejas.
    especiales: [],
    ficha: _bloque({}, datos?.depositosPendientesPago ?? []),
    efectivo: datos?.depositosEfectivoSinAsociar ?? [],
    otraCaja: _otraCaja(datos?.cobrosOtraCaja ?? [], sucursalDe),
  };
}

// "A0 COBRADAS EN PUERTO": una entrada por almacén de la remisión + caja que cobró.
function _otraCaja(cobros, sucursalDe) {
  const porPar = new Map();
  for (const c of cobros) {
    const k = `${c.serie}|${c.caja}`;
    if (!porPar.has(k)) porPar.set(k, []);
    porPar.get(k).push(c);
  }
  return [...porPar.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([k, cs]) => {
    const [serie, caja] = k.split('|');
    const titulo = `${serie} COBRADAS EN ${sucursalDe(caja) ?? caja}`.toUpperCase();
    return { serie: k, sucursal: titulo, titulo, bloques: [_bloque({ serie, caja, titulo }, cs)] };
  });
}

// ── Excel ─────────────────────────────────────────────────────────────────────
// Nombre de hoja de Excel: máx. 31 caracteres y sin : \ / ? * [ ].
const nombreHoja = (...partes) => partes.filter(Boolean).join(' - ').replace(/[:\\/?*[\]]/g, ' ').slice(0, 31);

const MORADO = 'FF8E7CC3';
const GRIS = 'FFF3F3F3';
const DINERO = '$#,##0.00';
const _relleno = argb => ({ type: 'pattern', pattern: 'solid', fgColor: { argb } });
// Fecha de celda (solo día, al mediodía UTC para que Excel no la recorra):
// `YYYY-MM-DD` tal cual; instantes reales (factura, cobro de Kore) → día de
// México; `fecha` de Bancos es el día del estado de cuenta a medianoche UTC.
const _fecha = (v, instante = false) => {
  if (!v) return null;
  const dia = String(v).length === 10 ? v : instante ? _diaMx(v) : new Date(v).toISOString().slice(0, 10);
  return new Date(`${dia}T12:00:00Z`);
};

function _encabezado(row, n) {
  for (let i = 1; i <= n; i++) {
    const cell = row.getCell(i);
    cell.font = { bold: true, color: { argb: 'FFFFFFFF' } };
    cell.fill = _relleno(MORADO);
    cell.alignment = { horizontal: 'center', vertical: 'middle', wrapText: true };
    if (cell.value instanceof Date) cell.numFmt = 'd/m/yy';
  }
}

/**
 * Escribe un bloque: encabezado(s), filas agrupadas por cliente (depósitos +
 * subtotal) y TOTAL. `fila(d)` → arreglo de celdas.
 * 2026-11-10 (pedido del usuario): sin el renglón con el nombre del cliente
 * arriba de cada grupo — la agrupación y el "Total <cliente>" se quedan.
 */
// 2026-11-10 (usuario: "el cliente debe estar a un lado de la fecha y se
// recorre lo demás"): en todas las hojas la 2ª columna es el CLIENTE, la
// DESCRIPCIÓN pasa a la 3ª y el IMPORTE a la 4ª.
const COL_IMPORTE = 4;
const COL_DESCRIPCION = 3;

function _escribirBloque(ws, { encabezados, columnas, grupos, total, fila, colImporte = COL_IMPORTE, abonos = true, alEscribir = null }) {
  const n = columnas.length;
  for (const e of encabezados) _encabezado(ws.addRow(e), n);
  _encabezado(ws.addRow(columnas), n);
  for (const g of grupos) {
    for (const d of g.depositos) {
      const row = ws.addRow(fila(d));
      row.alignment = { vertical: 'middle', wrapText: true };
      if (row.getCell(1).value instanceof Date) row.getCell(1).numFmt = 'd/m/yy';
      row.getCell(COL_DESCRIPCION).fill = _relleno(GRIS);
      // Venta con la factura cancelada y sin otra vigente (2026-12-28).
      if (d.facturaCancelada) row.getCell(COL_DESCRIPCION).font = { bold: true, color: { argb: 'FFB91C1C' } };
      row.getCell(colImporte).numFmt = DINERO;
      alEscribir?.(row, d);
      if (typeof abonos === 'function' ? abonos(d) : abonos) _escribirAbonos(ws, d, n);
    }
    const sub = ws.addRow([]);
    sub.getCell(2).value = `Total ${g.cliente}`; // 2026-11-25 (usuario): "Total <cliente>" en vez de "Subtotal"
    sub.getCell(colImporte).value = g.total;
    sub.getCell(colImporte).numFmt = DINERO;
    sub.font = { bold: true, italic: true };
  }
  const tot = ws.addRow([]);
  tot.getCell(2).value = 'TOTAL';
  tot.getCell(colImporte).value = total;
  tot.getCell(colImporte).numFmt = DINERO;
  tot.font = { bold: true };
  ws.addRow([]);
}

const _rem = d => (d.remisiones ?? []).join('\n');

// Historial de abonos debajo del renglón (2026-11-10, pedido del usuario): un
// renglón por abono — fecha, "↳ movimiento · forma · REM", importe y saldo en
// el texto (la columna IMPORTE se deja vacía para no alterar sumas) — y al
// final "✔ SALDADA el …" o el saldo que todavía debe.
const _diaTexto = v => { const f = _fecha(v, true); return f ? `${f.getUTCDate()}/${f.getUTCMonth() + 1}/${String(f.getUTCFullYear()).slice(2)}` : ''; };
const GRIS_ABONO = 'FF6B7280';

// 2026-11-10 (usuario): "saldo pendiente a esa fecha" — lo que quedó debiendo
// la remisión después de ese movimiento.
function textoAbono(a, remision, varias) {
  const partes = [`↳ ${a.movimiento}`, a.forma, varias ? `REM ${remision}` : null, a.idNumo ? `ID NUMO ${a.idNumo}` : null].filter(Boolean);
  return `${partes.join(' · ')} — ${a.importe < 0 ? 'CARGO ' : ''}${_dinero(Math.abs(a.importe))} · saldo pendiente a esa fecha ${_dinero(a.saldo)}`;
}

function textoCierre(h, varias) {
  const rem = varias ? ` (REM ${h.remision})` : '';
  return h.saldadaEl ? `✔ SALDADA EL ${_diaTexto(h.saldadaEl)}${rem}` : `PENDIENTE: DEBE ${_dinero(h.saldo)}${rem}`;
}

// Renglón de abono: FECHA | CLIENTE | movimiento… (2026-11-10, usuario: "después
// de la fecha, el nombre del cliente"; letra 9 — se probó 11 y pidió regresar a 9).
function _escribirAbonos(ws, d, n) {
  if (d.detalleEnDeposito) return;
  // El efectivo de caja solo trae su cobro: el historial completo va una vez, en el depósito de su venta.
  const suyo = d.efectivoDeVenta;
  const historial = d.historialAbonos ?? [];
  const varias = historial.length > 1 || !!suyo;
  const cliente = d.cliente || NO_IDENTIFICADO;
  for (const h of historial) {
    for (const a of suyo ? h.abonos.filter(x => x.importe > 0 && suyo.includes(x.movimiento)) : h.abonos) {
      const row = ws.addRow([_fecha(a.fecha, true), cliente, textoAbono(a, h.remision, varias)]);
      row.getCell(1).numFmt = 'd/m/yy';
      row.font = { italic: true, size: 9, color: { argb: GRIS_ABONO } };
      row.alignment = { vertical: 'middle', wrapText: true };
      ws.mergeCells(row.number, 3, row.number, n);
    }
    if (suyo) continue;
    const cierre = ws.addRow([null, cliente, textoCierre(h, varias)]);
    cierre.font = { bold: true, size: 9, color: { argb: h.saldadaEl ? 'FF15803D' : 'FFB45309' } };
    ws.mergeCells(cierre.number, 3, cierre.number, n);
  }
}

// Al final de cada hoja: TOTAL EFECTIVO y, aparte, TOTAL DEPÓSITO EN EFECTIVO
// (y las demás formas que haya).
function _totalesFormaPago(ws, bloques, colImporte = COL_IMPORTE) {
  const t = totalesPorForma(bloques);
  const filas = [['TOTAL EFECTIVO', t.efectivo], ['TOTAL DEPÓSITO EN EFECTIVO (APARTE)', t.depositoEfectivo],
    ...FORMAS.filter(([f]) => !['efectivo', 'depositoEfectivo'].includes(f) && t[f] > 0.005).map(([f, e]) => [`TOTAL ${e}`, t[f]])];
  for (const [i, [etiqueta, monto]] of filas.entries()) {
    const row = ws.addRow([]);
    row.getCell(2).value = etiqueta;
    row.getCell(colImporte).value = monto;
    row.getCell(colImporte).numFmt = DINERO;
    row.font = { bold: true };
    if (i === 0) { row.getCell(2).fill = _relleno('FFFDE68A'); row.getCell(colImporte).fill = _relleno('FFFDE68A'); }
  }
}

// MOSTRADOR sin el historial de abonos debajo; en su lugar ESTATUS (SALDADA /
// ABONADA) y SALDO PENDIENTE (2026-11-12, usuario: "a la de mostrador CEDIS A0
// quítale los abonos y agrega una columna de estatus saldada o abonada"). El
// desglose de abonos queda en la hoja RESUMEN POR FACTURAR.
// 2026-12-30 (usuario: "cuando diga mixto te dé el detalle"): solo los que dicen MIXTO lo llevan debajo.
const _esMixto = d => /^MIXTO/.test(d.formaPago ?? '');
const ESTATUS_MOSTRADOR = { SALDADA: 'SALDADA', ABONADA: 'ABONADA' };
function _estatusMostrador(d, tipoBloque) {
  const e = estatusDe({ ...d, _seccion: tipoBloque === 'pendiente' ? 'pendiente' : null });
  return { estatus: ESTATUS_MOSTRADOR[e.estatus] ?? null, saldo: e.estatus === 'ABONADA' ? e.saldo : null, el: e.pagadaEl };
}

function agregarHojaMostrador(workbook, bloques, nombre = SECCIONES.mostrador.hoja) {
  if (!bloques.length) return false;
  const ws = workbook.addWorksheet(nombre);
  ws.columns = [{ width: 11 }, { width: 32 }, { width: 40 }, { width: 14 }, { width: 13 }, { width: 24 }, { width: 18 }, { width: 10 }, { width: 12 }, { width: 14 }, { width: 11 }];
  for (const b of bloques) {
    _escribirBloque(ws, {
      encabezados: [b.tipo === 'global'
        ? [_fecha(b.fechaFactura, true), b.otrasFacturas?.length ? `TAMBIÉN FACTURADA EN: ${b.otrasFacturas.join(', ')}` : null, null, null, null, b.serie, b.factura, 'ID NUMO', null, null, null]
        : [_fecha(b.fecha), 'PENDIENTE GENERAR FACTURA', null, null, null, null, null, 'ID NUMO', null, null, null]],
      columnas: ['FECHA', 'CLIENTE', 'DESCRIPCIÓN', 'IMPORTE', 'BANCO', 'FORMA DE PAGO', 'REM', null, 'ESTATUS', 'SALDO PENDIENTE', 'SALDADA EL'],
      grupos: b.grupos,
      total: b.total,
      abonos: _esMixto,
      fila: d => {
        const e = _estatusMostrador(d, b.tipo);
        return [_fecha(d.fecha, d.deKore), d.cliente || NO_IDENTIFICADO, d.descripcion, d.importe, d.banco, d.formaPago, _rem(d), d.idNumo, e.estatus, e.saldo, _fecha(e.el)];
      },
      alEscribir: (row, d) => {
        const e = row.getCell(9).value;
        if (e) row.getCell(9).font = { bold: true, color: { argb: e === 'SALDADA' ? 'FF15803D' : 'FFB45309' } };
        row.getCell(10).numFmt = DINERO;
        row.getCell(11).numFmt = 'd/m/yy';
      },
    });
  }
  _totalesFormaPago(ws, bloques);
  return true;
}

// Renglón de factura especial en REF. (mismo tono que la pantalla).
const COLOR_ESPECIAL = 'FFFCE4D6';

// REF. y FACT ESPECIALES: mismo formato que las hojas "REF. HIDG1" / "FACT ESPECIALES" del usuario.
function agregarHojaRef(workbook, bloques, nombre, etiquetaSerie) {
  if (!bloques.length) return false;
  const ws = workbook.addWorksheet(nombre);
  ws.columns = [{ width: 11 }, { width: 30 }, { width: 40 }, { width: 14 }, { width: 13 }, { width: 24 }, { width: 16 }, { width: 22 }, { width: 30 }, { width: 11 }];
  for (const b of bloques) {
    const serie = etiquetaSerie ?? b.serie;
    _escribirBloque(ws, {
      encabezados: [[b.sucursal || b.serie || '', _fecha(b.fecha), null, null, null, null, 'INFORMACIÓN ADICIONAL', null, null, null]],
      columnas: ['FECHA', 'CTE', 'DESCRIPCIÓN', 'IMPORTE', 'BANCO', 'FORMA DE PAGO', serie || 'FACTURA', etiquetaSerie ? 'ORIGEN' : `${serie || ''} ORIGEN`.trim(), 'CTE FACTURADO', 'ID DE PAGO'],
      grupos: b.grupos,
      total: b.total,
      fila: d => [_fecha(d.fecha), d.cliente || NO_IDENTIFICADO, d.descripcion, d.importe, d.banco, d.formaPago, d.factura ?? '', _rem(d), d.clienteFacturado ?? '', d.idNumo],
      // Factura especial (a nombre de otro): renglón completo en color.
      alEscribir: (row, d) => { if (d.especial) for (let i = 1; i <= 10; i++) row.getCell(i).fill = _relleno(COLOR_ESPECIAL); },
    });
  }
  _totalesFormaPago(ws, bloques);
  return true;
}

// "A0 COBRADAS EN PUERTO": como REF., con la caja que cobró.
function agregarHojaOtraCaja(workbook, entrada) {
  const [b] = entrada.bloques;
  if (!b?.grupos.length) return false;
  const ws = workbook.addWorksheet(nombreHoja(entrada.titulo));
  ws.columns = [{ width: 11 }, { width: 30 }, { width: 40 }, { width: 14 }, { width: 16 }, { width: 16 }, { width: 18 }, { width: 10 }, { width: 10 }];
  _escribirBloque(ws, {
    encabezados: [[entrada.titulo, null, null, null, null, null, null, null, null]],
    columnas: ['FECHA', 'CLIENTE', 'DESCRIPCIÓN', 'IMPORTE', 'FORMA DE PAGO', 'FACTURA', 'REM', 'CAJA', 'ID NUMO'],
    grupos: b.grupos,
    total: b.total,
    fila: d => [_fecha(d.fecha, true), d.cliente || NO_IDENTIFICADO, d.descripcion, d.importe, d.formaPago, d.factura ?? '', _rem(d), d.caja, d.idNumo],
  });
  ws.mergeCells(1, 1, 1, 9);
  _totalesFormaPago(ws, entrada.bloques);
  return true;
}

function agregarHojaFicha(workbook, bloque, nombre = SECCIONES.ficha.hoja) {
  if (!bloque.grupos.length) return false;
  const ws = workbook.addWorksheet(nombre);
  ws.columns = [{ width: 11 }, { width: 30 }, { width: 40 }, { width: 14 }, { width: 13 }, { width: 24 }, { width: 18 }, { width: 15 }, { width: 12 }, { width: 10 }];
  _escribirBloque(ws, {
    encabezados: [['X FAC CON FICHA DE DEP — POR FACTURAR, TODAVÍA DEBEN SALDO', null, null, null, null, null, null, null, null, null]],
    columnas: ['FECHA', 'CLIENTE', 'DESCRIPCIÓN', 'IMPORTE', 'BANCO', 'FORMA DE PAGO', 'REM', 'SALDO PENDIENTE', 'ESTATUS', 'ID NUMO'],
    grupos: bloque.grupos,
    total: bloque.total,
    fila: d => [_fecha(d.fecha, !!d.efectivoDeVenta), d.cliente || NO_IDENTIFICADO, d.descripcion, d.importe, d.banco, d.formaPago, _rem(d), d.saldo ?? null, 'ABONADO', d.idNumo],
  });
  ws.mergeCells(1, 1, 1, 10);
  ws.eachRow(row => { if (typeof row.getCell(8).value === 'number') row.getCell(8).numFmt = DINERO; });
  _totalesFormaPago(ws, [bloque]);
  return true;
}

/**
 * Excel de una sección (o de todas si `seccion` no viene).
 * @returns {boolean} false si no hubo nada (el llamador pone una hoja vacía).
 */
// `meta` ({ fechaInicio, fechaFin, sucursal }): encabezado de la hoja RESUMEN.
function agregarHojasSeccion(workbook, secciones, seccion, meta = {}) {
  const lista = seccion ? [seccion] : Object.keys(SECCIONES);
  let hojas = 0;
  for (const s of lista) {
    if (s === 'mostrador') {
      for (const a of secciones.mostrador ?? []) {
        if (agregarHojaMostrador(workbook, a.bloques, nombreHoja(`MOSTRADOR ${a.serie || 'SIN SERIE'}`, a.sucursal))) hojas++;
      }
    }
    if (s === 'ref') {
      for (const a of secciones.ref ?? []) {
        if (agregarHojaRef(workbook, a.bloques, nombreHoja(`REF. ${a.serie}`, a.sucursal))) hojas++;
      }
    }
    if (s === 'ficha' && agregarHojaFicha(workbook, secciones.ficha)) hojas++;
    if (s === 'efectivo' && agregarHojaDepositosEfectivo(workbook, secciones.efectivo, SECCIONES.efectivo.hoja)) hojas++;
    if (s === 'otraCaja') {
      for (const e of secciones.otraCaja ?? []) if (agregarHojaOtraCaja(workbook, e)) hojas++;
    }
    if (s === 'resumen' && agregarHojaResumen(workbook, secciones, formaPagoDe, meta)) hojas++;
  }
  return hojas > 0;
}

module.exports = { SECCIONES, armarSecciones, agregarHojasSeccion, agruparPorCliente, esEspecial, formaPagoDe, totalesPorForma };
