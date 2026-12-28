'use strict';

/**
 * reportes-por-facturar.fichas-guardadas.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Fichas de efectivo GUARDADAS (2026-11-05): al imprimir, la ficha se vuelve a
 * calcular en el servidor (no se confía en lo que manda la pantalla), se
 * guarda con folio
 * propio y el detalle de cada venta. Historial con buscador por folio de
 * ficha, remisión o factura / global; cancelar (solo administrador) libera
 * las cajas para volver a generarlas.
 */

const FichaEfectivo = require('./FichaEfectivo.model');
const Counter = require('../../shared/models/Counter');
const { esAdmin } = require('../users/permisos-solo-admin');
const { BadRequestError, NotFoundError, ConflictError, ForbiddenError } = require('../../shared/errors/AppError');

/**
 * Folio de 5 dígitos = MES (2) + CONSECUTIVO DEL MES (3) — 2026-11-05, decisión
 * del usuario: noviembre 11001, 11002…; diciembre 12001…; enero 01001…
 * Hasta 999 fichas por mes. Con 5 dígitos no cabe el año: el folio es único
 * dentro de cada año (índice único año + folio) y nunca se reusa — una ficha
 * cancelada conserva el suyo. El mes es el de México al guardar.
 */
const POR_MES_MAX = 999;
const folioTexto = n => String(n ?? '').padStart(5, '0');
const _r2c = n => Math.round((Number(n) || 0) * 100) / 100;

/**
 * Ventas que suman a lo que se deposita (2026-12-17): renglones del detalle con concepto de ENTRADAS
 * (importe facturado = cobrado − BN). Es lo que Bancos usa para asociar la ficha con el depósito.
 */
function ventasDeposito(detalle, totalEntregar) {
  const { ENTRADAS } = require('./reportes-por-facturar.fichas');
  const ventas = (detalle ?? []).filter(d => ENTRADAS.includes(d.concepto)).map(d => ({
    // Movida de categoría (2026-12-22): Bancos y pólizas siguen con la original (el export reparte los
    // depósitos por los subtotales de cada apartado).
    dia: d.dia ?? null, serie: d.serie ?? null, concepto: d.conceptoMovidoDe ?? d.concepto, remision: d.remision ?? null, factura: d.factura ?? null,
    facturaUuid: d.facturaUuid ?? null, esGlobal: !!d.esGlobal, cliente: d.cliente ?? null, cobro: d.cobro ?? null,
    cobradoEl: d.cobradoEl ?? null, importe: _r2c(d.facturado ?? d.importe),
  }));
  const total = _r2c(ventas.reduce((s, v) => s + v.importe, 0));
  return { ventas, total, cuadra: totalEntregar == null ? null : Math.abs(total - Number(totalEntregar)) < 0.01 };
}
const _anioMesMx = (d = new Date()) => {
  const [anio, mes] = d.toLocaleDateString('en-CA', { timeZone: 'America/Mexico_City' }).split('-').map(Number);
  return { anio, mes };
};

// Índices de versiones previas que impedirían repetir el folio en otro año.
let _indicesViejosQuitados = false;
async function _quitarIndicesViejos() {
  if (_indicesViejosQuitados) return;
  _indicesViejosQuitados = true;
  for (const nombre of ['rfc_1_folio_1', 'folio_1']) {
    await FichaEfectivo.collection.dropIndex(nombre).catch(() => {});
  }
}

/** Siguiente folio del mes: MM001, MM002… */
async function _siguienteFolio(ahora = new Date()) {
  await _quitarIndicesViejos();
  const { anio, mes } = _anioMesMx(ahora);
  const { seq } = await Counter.nextSeq(`fichaEfectivo_${anio}${String(mes).padStart(2, '0')}`);
  if (seq > POR_MES_MAX) throw new ConflictError(`Se acabaron los folios de este mes (máximo ${POR_MES_MAX} fichas por mes)`);
  return { anio, folio: mes * 1000 + seq };
}

const _usuario = u => ({ id: u?.dbId ?? u?._id ?? null, nombre: u?.nombre ?? u?.email ?? null });

/** Fichas vigentes que ya tienen alguna de estas cajas (`SERIE|DIA`). */
async function cajasYaGuardadas({ rfc, cajas }) {
  if (!cajas?.length) return [];
  const docs = await FichaEfectivo.find({ rfc, estado: 'vigente', cajas: { $in: cajas } }).select('folio cajas').lean();
  const quiero = new Set(cajas);
  return docs.flatMap(d => d.cajas.filter(c => quiero.has(c)).map(caja => ({ caja, folio: d.folio, id: String(d._id) })));
}

/**
 * Recalcula la ficha y la guarda con folio. 409 si alguna caja ya está en otra
 * ficha vigente o si Kore no respondió alguna caja.
 * 2026-11-17 (pedido del usuario): ya no se elige banco ni se captura la
 * denominación — la ficha lleva TODOS los bancos de Bancos (con su cuenta, sin
 * importe; se llena a mano).
 */
async function guardar({ rfc, centroCostoId, fechaInicio, fechaFin, quitar = [], motivo = '', agregar = [], motivoAgregar = '', mover = [], motivoMover = '', calculoId = null }, user) {
  const { calcularFicha, aplicarAjustesACalculo, listarBancos, CATEGORIAS_MOVIBLES } = require('./reportes-por-facturar.fichas');
  const calculos = require('./reportes-por-facturar.fichas-calculo');
  const bancos = (await listarBancos()).map(b => ({ banco: b.banco, numeroCuenta: b.numeroCuenta ?? null, importe: null }));

  // Botón "Ventas" (2026-12-17): quitar ventas con su motivo y agregar ventas quitadas pendientes.
  if (!Array.isArray(quitar) || !Array.isArray(agregar) || quitar.length > 5000 || agregar.length > 5000) throw new BadRequestError('Ventas inválidas');
  const m = String(motivo ?? '').trim();
  if (quitar.length && m.length < 5) throw new BadRequestError('Escribe por qué no entran las ventas que retiras');
  // Mover ventas de categoría (2026-12-22): el renglón destino debe ser uno de los que suman.
  if (!Array.isArray(mover) || mover.length > 5000) throw new BadRequestError('Ventas inválidas');
  const mM = String(motivoMover ?? '').trim();
  if (mover.length && mM.length < 5) throw new BadRequestError('Escribe por qué se mueven las ventas de categoría');
  if (mover.some(q => !CATEGORIAS_MOVIBLES.includes(q?.a) || !CATEGORIAS_MOVIBLES.includes(q?.concepto) || q.a === q.concepto)) throw new BadRequestError('Elige a qué categoría se mueve cada venta');
  let mA = String(motivoAgregar ?? '').trim();
  // Fuera de plazo (2026-12-17): sucursal bloqueada → no se guarda; las autorizadas van obligatorias.
  const fueraPlazo = require('./reportes-por-facturar.fichas-fuera-plazo');
  await fueraPlazo.exigirSinBloqueo({ rfc, centroCostoId });
  const obligatorias = await fueraPlazo.autorizadasPendientes({ rfc, centroCostoId });
  const idsObligatorias = new Set(obligatorias.map(v => v.id));
  const faltan = obligatorias.filter(v => !agregar.map(String).includes(v.id));
  if (faltan.length) {
    throw new BadRequestError(`Esta ficha debe llevar las ventas fuera de plazo autorizadas (${faltan.map(v => v.remision ?? v.id).join(', ')}). Vuelve a generarla.`);
  }
  if (agregar.length && mA.length < 5 && !agregar.every(id => idsObligatorias.has(String(id)))) throw new BadRequestError('Escribe por qué se agregan las ventas');
  if (agregar.length && mA.length < 5) {
    mA = `Fuera de plazo autorizado por ${obligatorias[0].autorizada?.por ?? '—'}: ${obligatorias[0].autorizada?.motivo ?? ''}`;
  }
  const conAjustes = quitar.length || agregar.length || mover.length;
  // Alertas de efectivo (2026-12-17): solo se agregan ventas dentro del periodo que configuró el administrador
  // (salvo las fuera de plazo autorizadas).
  if (agregar.length) {
    const alertas = require('./reportes-por-facturar.fichas-alertas');
    const desde = alertas.diaMinimoAgregar((await alertas.obtenerConfig()).diasAgregar);
    const normales = agregar.map(String).filter(id => /^[0-9a-f]{24}$/i.test(id) && !idsObligatorias.has(id));
    if (desde && normales.length) {
      const VentaQuitada = require('./VentaQuitadaFicha.model');
      const viejas = await VentaQuitada.countDocuments({ rfc, _id: { $in: normales }, dia: { $lt: desde } });
      if (viejas) throw new BadRequestError(`Solo se pueden agregar ventas del ${desde} en adelante (periodo de Alertas de efectivo)`);
    }
  }
  const ajustes = conAjustes ? {
    quitar: quitar.map(q => ({ serie: String(q?.serie ?? ''), dia: String(q?.dia ?? ''), concepto: String(q?.concepto ?? ''), remision: q?.remision ?? null, cobro: q?.cobro ?? null })),
    motivo: m.slice(0, 500), agregar: agregar.map(String), motivoAgregar: mA.slice(0, 500),
    mover: mover.map(q => ({ serie: String(q?.serie ?? ''), dia: String(q?.dia ?? ''), concepto: q.concepto, remision: q?.remision ?? null, cobro: q?.cobro ?? null, a: q.a })),
    motivoMover: mM.slice(0, 500), movidoPor: _usuario(user),
  } : null;
  // 2026-12-17: con el cálculo de la ficha generada hace menos de 10 min (mismo usuario, sucursal y
  // fechas) no se vuelve a pedir todo a Kore; si no hay, se recalcula como antes.
  const previo = await calculos.leerCalculo({ id: calculoId, rfc, centroCostoId, fechaInicio, fechaFin, user });
  const ficha = previo
    ? await aplicarAjustesACalculo({ rfc, ficha: previo, ajustes })
    : await calcularFicha({ rfc, centroCostoId, fechaInicio, fechaFin, ajustes });
  if (ficha.incompleta) throw new ConflictError('Kore no respondió alguna caja; vuelve a generar la ficha antes de guardarla.');
  if (!ficha.cortes.length) throw new BadRequestError('No hay efectivo en la caja en esas fechas');
  if (ficha.yaEnFicha.length) {
    const folios = [...new Set(ficha.yaEnFicha.map(x => folioTexto(x.folio)))].join(', ');
    throw new ConflictError(`Ya hay días de esta sucursal en la ficha ${folios}. Cancélala o cambia las fechas.`);
  }

  // Índice único en folio: si dos se guardan al mismo tiempo y chocan, se toma el siguiente.
  let doc;
  for (let intento = 1; !doc; intento++) {
    const { anio, folio } = await _siguienteFolio();
    try {
      doc = await FichaEfectivo.create({
    folio, anio, rfc, centroCostoId: ficha.centroCostoId, sucursal: ficha.sucursal, series: ficha.series,
    fechaInicio: ficha.fechaInicio, fechaFin: ficha.fechaFin,
    cajas: ficha.cortes.map(c => `${c.serie}|${c.dia}`),
    bancos, sucursalBanco: null,
    denominaciones: [], totalContado: null, diferencia: null,
    totales: ficha.totales, cortes: ficha.cortes, detalle: ficha.detalle,
    deposito: ventasDeposito(ficha.detalle, ficha.totales?.totalEntregar),
    retiroEfectivoInformativo: !!ficha.retiroEfectivoInformativo, salidasInformativas: !!ficha.salidasInformativas,
    movidas: ficha._ajustes?.movidas ?? [],
    creadoPor: _usuario(user),
      });
    } catch (err) {
      if (err?.code !== 11000 || intento >= 3) throw err;
    }
  }
  if (ficha._ajustes && (quitar.length || agregar.length)) {
    await _registrarAjustes({ rfc, doc, ficha, user });
    // Aviso por correo (Alertas de efectivo, 2026-12-17); no detiene ni retrasa el guardado.
    require('./reportes-por-facturar.fichas-alertas').notificarAjustes({
      rfc, ficha: doc, usuario: _usuario(user).nombre,
      quitados: ficha._ajustes.quitados ?? [], agregadosIds: ficha._ajustes.agregados ?? [], motivoAgregar: ficha._ajustes.motivoAgregar ?? null,
    }).catch(() => {});
  }
  if (previo) await calculos.borrarCalculo(calculoId);
  return doc.toObject();
}

/**
 * Historial. `q`: folio de ficha, remisión (C0-261100086) o factura / global
 * (A0-261100676); sin q, las últimas.
 */
/**
 * Lista de Fichas guardadas. Con `pagina` (2026-12-17, pedido del usuario: paginación) devuelve
 * { items, total, pagina, porPagina, conteo: { vigente, cancelada } }; sin ella, el arreglo de siempre.
 */
async function listar({ rfc, centroCostoId, centroCostoIds = null, q, estado = null, limite = 100, pagina = null, porPagina = 20 }) {
  if (!rfc) throw new BadRequestError('RFC requerido');
  const filtro = { rfc };
  if (centroCostoId != null && centroCostoId !== '') filtro.centroCostoId = Number(centroCostoId);
  // Usuario con sucursales asignadas (2026-11-05): solo las suyas.
  else if (Array.isArray(centroCostoIds)) filtro.centroCostoId = { $in: centroCostoIds.map(Number) };
  // Filtro Vigentes / Canceladas (2026-12-17, pedido del usuario).
  if (estado === 'vigente' || estado === 'cancelada') filtro.estado = estado;
  const texto = String(q ?? '').trim().toUpperCase().replace(/\s+/g, '');
  if (texto) {
    const or = [{ 'detalle.remision': texto }, { 'detalle.factura': texto }, { 'detalle.facturaCanceladaFolio': texto }];
    if (/^\d+$/.test(texto)) or.push({ folio: Number(texto) });
    filtro.$or = or;
  }
  const paginar = pagina != null && pagina !== '';
  const pp = Math.min(Math.max(Number(porPagina) || 20, 1), 200);
  const pag = Math.max(Number(pagina) || 1, 1);
  let consulta = FichaEfectivo.find(filtro).sort({ createdAt: -1 });
  consulta = paginar ? consulta.skip((pag - 1) * pp).limit(pp) : consulta.limit(Math.min(Number(limite) || 100, 500));
  const docs = await consulta
    .select('folio sucursal series fechaInicio fechaFin bancos totales.totalEntregar totales.ventaQuitada totales.ventaAgregada totales.facturaCancelada totalContado estado creadoPor createdAt canceladaEn motivoCancelacion actualizadaEn actualizadaPor' + (texto ? ' detalle' : ''))
    .lean();
  const items = docs.map(d => {
    const { detalle, ...resto } = d;
    const coincidencias = texto ? (detalle ?? []).filter(x => x.remision === texto || x.factura === texto || x.facturaCanceladaFolio === texto) : undefined;
    return { ...resto, id: String(d._id), ...(coincidencias ? { coincidencias } : {}) };
  });
  if (!paginar) return items;
  // Conteo de vigentes / canceladas con los mismos filtros, sin el de estado (para el resumen).
  const { estado: _e, ...sinEstado } = filtro;
  const [vigente, cancelada] = await Promise.all([
    FichaEfectivo.countDocuments({ ...sinEstado, estado: 'vigente' }),
    FichaEfectivo.countDocuments({ ...sinEstado, estado: 'cancelada' }),
  ]);
  const total = estado === 'vigente' ? vigente : estado === 'cancelada' ? cancelada : vigente + cancelada;
  return { items, total, pagina: pag, porPagina: pp, conteo: { vigente, cancelada } };
}

async function obtener({ rfc, id }) {
  const doc = await FichaEfectivo.findOne({ _id: id, rfc }).lean().catch(() => null);
  if (!doc) throw new NotFoundError('Ficha no encontrada');
  return { ...doc, id: String(doc._id) };
}

/**
 * Anexo › Actualizar de una ficha guardada (2026-11-06): pone la factura a las
 * ventas que ya se facturaron después y lo guarda (el buscador del historial
 * las encuentra por esa factura). Los importes no cambian.
 */
async function actualizarAnexo({ rfc, id }) {
  const { actualizarFacturasDetalle } = require('./reportes-por-facturar.fichas');
  const doc = await FichaEfectivo.findOne({ _id: id, rfc }).catch(() => null);
  if (!doc) throw new NotFoundError('Ficha no encontrada');
  const detalle = (doc.detalle ?? []).map(d => (d.toObject ? d.toObject() : { ...d }));
  const r = await actualizarFacturasDetalle({ rfc, detalle });
  doc.detalle = r.detalle;
  doc.anexoActualizadoEn = r.actualizadoEn;
  await doc.save();
  const obj = doc.toObject();
  return { ...obj, id: String(obj._id), resultadoActualizar: { nuevas: r.nuevas, siguenSinFactura: r.siguenSinFactura, advertencias: r.advertencias } };
}

/**
 * Actualizar (2026-12-10, pedido del usuario: "un botón de actualizar a un lado de cancelar y que guarde
 * el usuario que actualizó"): vuelve a calcular una ficha VIGENTE con los datos actuales (reglas nuevas,
 * facturas o cobros que llegaron después) y la guarda con el MISMO folio. Conserva bancos y lo capturado a
 * mano; guarda quién y cuándo, con el total antes y después. Solo administrador, como cancelar.
 */
async function actualizar({ rfc, id }, user) {
  if (!(await esAdmin(user))) throw new ForbiddenError('Solo un administrador puede actualizar una ficha');
  const actual = await FichaEfectivo.findOne({ _id: id, rfc }).lean().catch(() => null);
  if (!actual) throw new NotFoundError('Ficha no encontrada');
  if (actual.estado !== 'vigente') throw new ConflictError('La ficha está cancelada; no se puede actualizar');

  const { calcularFicha } = require('./reportes-por-facturar.fichas');
  const ficha = await calcularFicha({ rfc, centroCostoId: actual.centroCostoId, fechaInicio: actual.fechaInicio, fechaFin: actual.fechaFin, ajustes: { fichaId: actual._id, movidas: actual.movidas ?? [] } });
  if (ficha.incompleta) throw new ConflictError('Kore no respondió alguna caja; vuelve a intentarlo. La ficha no se cambió.');
  if (!ficha.cortes.length) throw new ConflictError('Ya no hay efectivo en la caja en esas fechas; la ficha no se cambió.');
  const otras = (ficha.yaEnFicha ?? []).filter(x => String(x.id) !== String(actual._id));
  if (otras.length) {
    const folios = [...new Set(otras.map(x => folioTexto(x.folio)))].join(', ');
    throw new ConflictError(`Algunos días ya están en la ficha ${folios}; la ficha no se cambió.`);
  }

  const ahora = new Date();
  const por = _usuario(user);
  const doc = await FichaEfectivo.findOneAndUpdate(
    { _id: id, rfc, estado: 'vigente' },
    {
      $set: {
        sucursal: ficha.sucursal ?? actual.sucursal, series: ficha.series,
        cajas: ficha.cortes.map(c => `${c.serie}|${c.dia}`),
        totales: ficha.totales, cortes: ficha.cortes, detalle: ficha.detalle,
        deposito: ventasDeposito(ficha.detalle, ficha.totales?.totalEntregar),
        retiroEfectivoInformativo: !!ficha.retiroEfectivoInformativo, salidasInformativas: !!ficha.salidasInformativas,
        movidas: ficha._ajustes?.movidas ?? [],
        actualizadaEn: ahora, actualizadaPor: por,
      },
      $push: { actualizaciones: { en: ahora, por, totalAntes: actual.totales?.totalEntregar ?? null, totalDespues: ficha.totales?.totalEntregar ?? null } },
    },
    { new: true },
  ).lean().catch(() => null);
  if (!doc) throw new NotFoundError('Ficha no encontrada o ya cancelada');
  const perdidas = ficha._ajustes?.movidasPerdidas ?? [];
  const advertencias = [...(ficha.advertencias ?? []), ...(perdidas.length
    ? [`${perdidas.length} venta(s) movida(s) de categoría ya no están en la ficha (${perdidas.map(v => v.remision ?? v.cobro ?? '—').join(', ')}).`] : [])];
  return { ...doc, id: String(doc._id), advertencias: advertencias.length ? advertencias : null };
}

/** Solo administrador; libera las cajas para volver a generarlas. */
async function cancelar({ rfc, id, motivo }, user) {
  if (!(await esAdmin(user))) throw new ForbiddenError('Solo un administrador puede cancelar una ficha');
  const m = String(motivo ?? '').trim();
  if (m.length < 5) throw new BadRequestError('Escribe el motivo de la cancelación');
  const doc = await FichaEfectivo.findOneAndUpdate(
    { _id: id, rfc, estado: 'vigente' },
    { $set: { estado: 'cancelada', canceladaEn: new Date(), canceladaPor: _usuario(user), motivoCancelacion: m.slice(0, 300) } },
    { new: true },
  ).lean().catch(() => null);
  if (!doc) throw new NotFoundError('Ficha no encontrada o ya cancelada');
  // Botón "Ventas" (2026-12-17): lo que quitó esta ficha vuelve a sumar (si no se agregó a otra) y lo que
  // agregó regresa a pendiente.
  const VentaQuitada = require('./VentaQuitadaFicha.model');
  // Para el aviso por correo (Alertas de efectivo, 2026-12-17): qué ventas se regresan.
  const [vuelvenASumar, regresanAPendientes, yaEnOtra] = await Promise.all([
    VentaQuitada.find({ rfc, fichaQuitaId: doc._id, estado: 'quitada' }).lean(),
    VentaQuitada.find({ rfc, fichaAgregaId: doc._id, estado: 'agregada' }).lean(),
    VentaQuitada.find({ rfc, fichaQuitaId: doc._id, estado: 'agregada' }).lean(),
  ]).catch(() => [[], [], []]);
  // Historial (2026-12-23): se guarda ANTES de borrar / limpiar las retiradas.
  await require('./reportes-por-facturar.fichas-historial').registrarCancelacion({
    ficha: doc, usuario: _usuario(user).nombre, motivo: doc.motivoCancelacion,
    vuelvenASumar: vuelvenASumar ?? [], regresanAPendientes: regresanAPendientes ?? [],
  });
  await VentaQuitada.deleteMany({ rfc, fichaQuitaId: doc._id, estado: 'quitada' });
  await VentaQuitada.updateMany({ rfc, fichaAgregaId: doc._id, estado: 'agregada' }, {
    $set: { estado: 'quitada', agregadaDia: null, agregadaSerie: null, agregadaEn: null, fichaAgregaId: null, fichaAgregaFolio: null, agregadaMotivo: null },
    $unset: { agregadaPor: 1 },
  });
  require('./reportes-por-facturar.fichas-alertas').notificarCancelacion({
    ficha: doc, usuario: _usuario(user).nombre, motivo: doc.motivoCancelacion,
    vuelvenASumar: vuelvenASumar ?? [], regresanAPendientes: regresanAPendientes ?? [], yaEnOtra: yaEnOtra ?? [],
  }).catch(() => {});
  return { ...doc, id: String(doc._id) };
}

/** Registra las ventas quitadas / agregadas de una ficha recién guardada (botón "Ventas", 2026-12-17). */
async function _registrarAjustes({ rfc, doc, ficha, user }) {
  const VentaQuitada = require('./VentaQuitadaFicha.model');
  const { quitados, agregados, serieAgregada } = ficha._ajustes;
  const por = _usuario(user);
  if (quitados.length) {
    await VentaQuitada.insertMany(quitados.map(d => ({
      rfc, centroCostoId: doc.centroCostoId, sucursal: doc.sucursal, serie: d.serie, dia: d.dia, concepto: d.concepto,
      remision: d.remision ?? null, factura: d.factura ?? null, cobro: d.cobro ?? null, cliente: d.cliente ?? null,
      fecha: d.fecha ?? null, cobradoEl: d.cobradoEl ?? null, importe: d.importe, motivo: d.motivo, quitadaPor: por, quitadaEn: new Date(),
      fichaQuitaId: doc._id, fichaQuitaFolio: doc.folio,
    })), { ordered: false });
  }
  if (agregados.length) {
    await VentaQuitada.updateMany({ rfc, _id: { $in: agregados }, estado: 'quitada' }, { $set: {
      estado: 'agregada', agregadaDia: doc.fechaFin, agregadaSerie: serieAgregada, agregadaPor: por, agregadaEn: new Date(),
      agregadaMotivo: ficha._ajustes.motivoAgregar ?? null,
      fichaAgregaId: doc._id, fichaAgregaFolio: doc.folio,
    } });
  }
  // Historial (2026-12-23): retiradas y agregadas de esta ficha.
  if (quitados.length || agregados.length) {
    const movidas = await VentaQuitada.find({ rfc, $or: [{ fichaQuitaId: doc._id }, { fichaAgregaId: doc._id }] }).lean().catch(() => []);
    await require('./reportes-por-facturar.fichas-historial').registrar(movidas);
  }
}

/** Ventas quitadas pendientes de agregar de una sucursal (lado "Agregar" del botón "Ventas"). */
async function ventasQuitadas({ rfc, centroCostoId }) {
  if (!rfc) throw new BadRequestError('RFC requerido');
  const VentaQuitada = require('./VentaQuitadaFicha.model');
  // Periodo de Alertas de efectivo (2026-12-17): solo las de los últimos N días (0 = todas).
  const alertas = require('./reportes-por-facturar.fichas-alertas');
  const { diasAgregar } = await alertas.obtenerConfig();
  const desde = alertas.diaMinimoAgregar(diasAgregar);
  // Fuera de plazo autorizadas (2026-12-17): salen aunque sean viejas y van obligatorias.
  const docs = await VentaQuitada.find({ rfc, centroCostoId: Number(centroCostoId), estado: 'quitada',
    ...(desde ? { $or: [{ dia: { $gte: desde } }, { 'fueraPlazo.autorizadaEn': { $ne: null } }] } : {}) }).sort({ dia: 1, fecha: 1 }).lean();
  return { diasAgregar, desde, ventas: docs.map(d => ({
    id: String(d._id), serie: d.serie, dia: d.dia, concepto: d.concepto, remision: d.remision, factura: d.factura, cobro: d.cobro,
    cliente: d.cliente, fecha: d.fecha, importe: d.importe, motivo: d.motivo, quitadaPor: d.quitadaPor?.nombre ?? null,
    quitadaEn: d.quitadaEn, fichaQuitaFolio: d.fichaQuitaFolio != null ? folioTexto(d.fichaQuitaFolio) : null,
    obligatoria: !!d.fueraPlazo?.autorizadaEn,
    fueraPlazo: d.fueraPlazo?.autorizadaEn ? { por: d.fueraPlazo.autorizadaPor?.nombre ?? null, en: d.fueraPlazo.autorizadaEn, motivo: d.fueraPlazo.motivo } : null,
  })) };
}

/** Ventas que suman al depósito de una ficha guardada (las calcula si es una ficha anterior a 2026-12-17). */
async function obtenerVentasDeposito({ rfc, id }) {
  const doc = await FichaEfectivo.findOne({ _id: id, rfc }).select('folio anio sucursal centroCostoId estado totales.totalEntregar deposito detalle').lean().catch(() => null);
  if (!doc) throw new NotFoundError('Ficha no encontrada');
  const dep = doc.deposito?.ventas?.length || doc.deposito?.total != null ? doc.deposito : ventasDeposito(doc.detalle, doc.totales?.totalEntregar);
  return {
    id: String(doc._id), folio: doc.folio, anio: doc.anio, sucursal: doc.sucursal, centroCostoId: doc.centroCostoId, estado: doc.estado,
    totalEntregar: doc.totales?.totalEntregar ?? null, ventas: dep.ventas ?? [], total: dep.total ?? 0, cuadra: dep.cuadra ?? null,
  };
}

module.exports = { folioTexto, cajasYaGuardadas, guardar, listar, obtener, cancelar, actualizar, actualizarAnexo, ventasQuitadas, ventasDeposito, obtenerVentasDeposito };
