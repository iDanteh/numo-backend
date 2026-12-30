'use strict';

/**
 * reportes-por-facturar.fichas-mover.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Mover ventas de una ficha GUARDADA a otra ficha guardada de la misma sucursal (2026-12-28, pedido del
 * usuario; permiso reportes:fichas-efectivo:mover-ficha, que solo asigna el administrador).
 *
 * Se apoya en las ventas retiradas (VentaQuitadaFicha): la venta queda retirada de la ficha de origen y
 * agregada en la de destino en un solo paso. Así ↻ Actualizar, Cancelar y el Historial ya la respetan:
 *   - Venta propia de la ficha → se registra retirada + agregada.
 *   - Venta que la ficha tenía agregada → cambia de ficha; si el destino es la ficha de su día, se borra el
 *     registro y vuelve a sumar en su renglón de siempre.
 * Los importes salen de lo guardado en las fichas: no se pregunta nada a Kore.
 */
const mongoose = require('mongoose');
const FichaEfectivo = require('./FichaEfectivo.model');
const VentaQuitada = require('./VentaQuitadaFicha.model');
const { BadRequestError, NotFoundError, ConflictError } = require('../../shared/errors/AppError');

const MAX_VENTAS = 1000;
const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;
const _folio = n => String(n ?? '').padStart(5, '0');
const _id = v => (/^[0-9a-f]{24}$/i.test(String(v ?? '')) ? String(v) : null);
const _copia = v => JSON.parse(JSON.stringify(v));
const _usuario = u => ({ id: u?.dbId ?? u?._id ?? null, nombre: u?.nombre ?? u?.email ?? null });
const _importe = d => _r2(d.facturado ?? d.importe);

/** Concepto de la ficha de su día, antes de moverla de categoría: con él la reconoce ↻ Actualizar. */
const _conceptoBase = d => d.conceptoMovidoDe ?? d.concepto;
const _claveBase = d => [d.serie, d.dia, _conceptoBase(d), d.remision ?? '', d.cobro ?? ''].join('|');
/** Identifica la venta en la pantalla: la agregada por su registro, la propia por su renglón. */
const claveDe = d => (d.concepto === 'ventaAgregada' ? `A|${d.ventaQuitadaId}` : `P|${_claveBase(d)}`);

/** Ventas de una ficha que se pueden mover: los renglones que suman al total (juntos si comparten clave). */
function ventasMovibles(ficha) {
  const { ENTRADAS } = require('./reportes-por-facturar.fichas');
  const m = new Map();
  for (const d of ficha.detalle ?? []) {
    if (!ENTRADAS.includes(d.concepto) || (d.concepto === 'ventaAgregada' && !d.ventaQuitadaId)) continue;
    const clave = claveDe(d);
    const v = m.get(clave);
    if (v) { v.importe = _r2(v.importe + _importe(d)); v.renglones.push(d); continue; }
    m.set(clave, {
      clave, serie: d.serie, dia: d.dia, concepto: d.concepto, remision: d.remision ?? null, factura: d.factura ?? null,
      cobro: d.cobro ?? null, cliente: d.cliente ?? null, cobradoEl: d.cobradoEl ?? d.dia, importe: _importe(d), renglones: [d],
    });
  }
  return [...m.values()];
}

const _sumarA = (obj, k, n) => { obj[k] = _r2((Number(obj[k]) || 0) + n); };
/** Cambia un renglón de la ficha en el día que le toca y en los totales. */
function _ajustar(ficha, fila, k, n) {
  _sumarA(fila, k, n);
  _sumarA(ficha.totales, k, n);
}
const _fila = (ficha, serie, dia) => (ficha.cortes ?? []).find(c => c.serie === serie && c.dia === dia) ?? null;

/** Quita la venta de la ficha de origen (queda como retirada; la que ya era agregada, desaparece). */
function _sacar(ficha, venta, motivo) {
  const { RECIBI_AJUSTABLE, _deDiasAnteriores } = require('./reportes-por-facturar.fichas');
  for (const d of venta.renglones) {
    const fila = _fila(ficha, d.serie, d.dia);
    if (!fila) throw new ConflictError(`La ficha ${_folio(ficha.folio)} no tiene el día ${d.dia} de la venta ${d.remision ?? d.cobro ?? ''}; actualízala (↻) y vuelve a intentarlo.`);
    const importe = _importe(d);
    _ajustar(ficha, fila, d.concepto, -importe);
    _ajustar(ficha, fila, 'totalEntregar', -importe);
    if (RECIBI_AJUSTABLE.has(d.recibi)) _ajustar(ficha, fila, d.recibi, -(Number(d.importe) || 0));
    if (_deDiasAnteriores(d) && ficha.totales.recibidoDiasAnteriores != null) _ajustar(ficha, fila, 'recibidoDiasAnteriores', -(Number(d.importe) || 0));
    if (d.concepto === 'ventaAgregada') { ficha.detalle.splice(ficha.detalle.indexOf(d), 1); continue; }
    _ajustar(ficha, fila, 'ventaQuitada', importe);
    if (RECIBI_AJUSTABLE.has(d.recibi)) { d.recibiOriginal = d.recibi; delete d.recibi; }
    // Si se había movido de categoría, esa nota ya no aplica: la venta salió de la ficha.
    if (d.conceptoMovidoDe) {
      ficha.movidas = (ficha.movidas ?? []).filter(m => !(m.serie === d.serie && m.dia === d.dia && (m.remision ?? '') === (d.remision ?? '') && (m.cobro ?? '') === (d.cobro ?? '')));
    }
    d.conceptoOriginal = _conceptoBase(d);
    for (const k of ['conceptoMovidoDe', 'motivoMover', 'movidaPor', 'movidaEn']) delete d[k];
    d.concepto = 'ventaQuitada';
    d.motivo = motivo;
  }
}

/** Agrega la venta en la ficha de destino, igual que el botón "Ventas" (último día, primera serie). */
function _meter(ficha, reg) {
  const fila = _fila(ficha, ficha.series?.[0], ficha.fechaFin) ?? ficha.cortes?.[ficha.cortes.length - 1];
  if (!fila) throw new ConflictError(`La ficha ${_folio(ficha.folio)} no tiene días guardados`);
  const { _yaRecibido } = require('./reportes-por-facturar.fichas');
  const recibi = _yaRecibido(ficha.detalle, reg) ? null : reg.concepto === 'cobroOtraSucursal' ? 'recibidoOtrasSucursales' : 'recibidoCobranza';
  for (const k of ['ventaAgregada', 'totalEntregar', recibi].filter(Boolean)) _ajustar(ficha, fila, k, reg.importe);
  ficha.detalle.push({
    ...(recibi ? { recibi } : {}), dia: fila.dia, serie: fila.serie, concepto: 'ventaAgregada', remision: reg.remision, factura: reg.factura, cobro: reg.cobro,
    cliente: reg.cliente, fecha: reg.fecha, importe: reg.importe, facturado: reg.importe, cobradoEl: reg.cobradoEl ?? reg.dia,
    motivo: reg.motivo, motivoAgregar: reg.agregadaMotivo, ventaQuitadaId: String(reg._id),
  });
}

/** La venta regresa a la ficha de su día: vuelve a sumar en su renglón de siempre. */
function _regresar(ficha, reg) {
  const { _deDiasAnteriores } = require('./reportes-por-facturar.fichas');
  const fila = _fila(ficha, reg.serie, reg.dia);
  if (!fila) throw new ConflictError(`La ficha ${_folio(ficha.folio)} no tiene el día ${reg.dia} de la venta ${reg.remision ?? reg.cobro ?? ''}; actualízala (↻) y vuelve a intentarlo.`);
  const suyo = d => d.concepto === 'ventaQuitada' && d.serie === reg.serie && d.dia === reg.dia && d.conceptoOriginal === reg.concepto
    && (d.remision ?? '') === (reg.remision ?? '') && (d.cobro ?? '') === (reg.cobro ?? '');
  const renglones = ficha.detalle.filter(suyo);
  _ajustar(ficha, fila, reg.concepto, reg.importe);
  _ajustar(ficha, fila, 'totalEntregar', reg.importe);
  if (!renglones.length) {
    ficha.detalle.push({ dia: reg.dia, serie: reg.serie, concepto: reg.concepto, remision: reg.remision, factura: reg.factura, cobro: reg.cobro,
      cliente: reg.cliente, fecha: reg.fecha, importe: reg.importe, facturado: reg.importe, ...(reg.cobradoEl ? { cobradoEl: reg.cobradoEl } : {}) });
    return;
  }
  _ajustar(ficha, fila, 'ventaQuitada', -reg.importe);
  for (const d of renglones) {
    d.concepto = d.conceptoOriginal;
    delete d.conceptoOriginal;
    delete d.motivo;
    if (_deDiasAnteriores(d) && ficha.totales.recibidoDiasAnteriores != null) _ajustar(ficha, fila, 'recibidoDiasAnteriores', Number(d.importe) || 0);
    if (d.recibiOriginal) { d.recibi = d.recibiOriginal; delete d.recibiOriginal; _ajustar(ficha, fila, d.recibi, Number(d.importe) || 0); }
  }
}

/** Trae las dos fichas y revisa que se pueda mover entre ellas. */
async function _cargar({ rfc, id, destinoId }) {
  const [a, b] = [_id(id), _id(destinoId)];
  if (!rfc) throw new BadRequestError('RFC requerido');
  if (!a || !b) throw new BadRequestError('Elige la ficha a la que se mueven las ventas');
  if (a === b) throw new BadRequestError('La ficha de destino debe ser otra');
  const docs = await FichaEfectivo.find({ rfc, _id: { $in: [a, b] } }).lean();
  const origen = docs.find(d => String(d._id) === a);
  const destino = docs.find(d => String(d._id) === b);
  if (!origen || !destino) throw new NotFoundError('Ficha no encontrada');
  for (const f of [origen, destino]) {
    if (f.estado !== 'vigente') throw new ConflictError(`La ficha ${_folio(f.folio)} está cancelada`);
    if (f.totales?.consignacionFacturada == null) throw new ConflictError(`La ficha ${_folio(f.folio)} es de un formato anterior; no se pueden mover ventas en ella`);
  }
  if (Number(origen.centroCostoId) !== Number(destino.centroCostoId)) throw new BadRequestError('Solo se pueden mover ventas entre fichas de la misma sucursal');
  return { origen, destino };
}

/**
 * Calcula el movimiento sin guardar nada.
 * @returns origen / destino ya cambiados (copias) y qué hacer con cada registro de venta retirada
 */
async function _calcular({ rfc, origen, destino, ventas, motivo, por, ahora }) {
  const { _ordenarDetalle } = require('./reportes-por-facturar.fichas');
  if (!Array.isArray(ventas) || !ventas.length) throw new BadRequestError('Elige al menos una venta');
  if (ventas.length > MAX_VENTAS) throw new BadRequestError(`Máximo ${MAX_VENTAS} ventas a la vez`);
  const o = _copia(origen);
  const d = _copia(destino);
  const disponibles = new Map(ventasMovibles(o).map(v => [v.clave, v]));
  const elegidas = [...new Set(ventas.map(String))].map(k => disponibles.get(k));
  if (elegidas.some(v => !v)) throw new ConflictError('Alguna venta ya no está en la ficha; vuelve a abrir la ventana.');

  const idsAgregadas = elegidas.filter(v => v.concepto === 'ventaAgregada').map(v => v.renglones[0].ventaQuitadaId);
  const registros = idsAgregadas.length
    ? await VentaQuitada.find({ rfc, _id: { $in: idsAgregadas }, estado: 'agregada', fichaAgregaId: origen._id }).lean() : [];
  const alta = { estado: 'agregada', agregadaDia: destino.fechaFin, agregadaSerie: destino.series?.[0] ?? null, agregadaPor: por,
    // Un instante después de retirarla: en el Historial salen en orden.
    agregadaEn: new Date(ahora.getTime() + 1), agregadaMotivo: motivo, fichaAgregaId: destino._id, fichaAgregaFolio: destino.folio };
  const plan = { nuevas: [], cambian: [], regresan: [], antes: registros };
  for (const v of elegidas) {
    if (v.concepto === 'ventaAgregada') {
      const reg = registros.find(r => String(r._id) === String(v.renglones[0].ventaQuitadaId));
      if (!reg) throw new ConflictError(`La venta ${v.remision ?? v.cobro ?? ''} ya no está agregada en la ficha ${_folio(origen.folio)}; actualízala (↻).`);
      _sacar(o, v, motivo);
      if ((destino.cajas ?? []).includes(`${reg.serie}|${reg.dia}`)) { _regresar(d, reg); plan.regresan.push(reg); }
      else { const r = { ...reg, ...alta }; _meter(d, r); plan.cambian.push(r); }
      continue;
    }
    const x = v.renglones[0];
    const reg = {
      _id: new mongoose.Types.ObjectId(), rfc, centroCostoId: origen.centroCostoId, sucursal: origen.sucursal, serie: x.serie, dia: x.dia,
      concepto: _conceptoBase(x), remision: x.remision ?? null, factura: x.factura ?? null, cobro: x.cobro ?? null, cliente: x.cliente ?? null,
      fecha: x.fecha ?? null, cobradoEl: x.cobradoEl ?? null, importe: v.importe, motivo, quitadaPor: por, quitadaEn: ahora, fichaQuitaId: origen._id, fichaQuitaFolio: origen.folio, ...alta,
    };
    _sacar(o, v, motivo);
    _meter(d, reg);
    plan.nuevas.push(reg);
  }
  _ordenarDetalle(o.detalle);
  _ordenarDetalle(d.detalle);
  return { o, d, plan, elegidas, importe: _r2(elegidas.reduce((s, v) => s + v.importe, 0)) };
}

/** Cómo quedan los depósitos de Bancos de cada ficha antes y después de mover. */
async function _depositos(origen, destino, o, d) {
  const dep = require('./reportes-por-facturar.fichas-depositos');
  const movs = await dep.movimientosDe([origen, destino]);
  const lado = (antes, despues) => {
    const suyos = movs.get(String(antes._id)) ?? [];
    const a = dep.resumir(antes, [...suyos]);
    const b = dep.resumir(despues, [...suyos]);
    return {
      id: String(antes._id), folio: _folio(antes.folio), fechaInicio: antes.fechaInicio, fechaFin: antes.fechaFin,
      totalAntes: a.total, totalDespues: b.total, numDepositos: suyos.length, depositado: a.cubierto,
      diferenciaAntes: a.diferencia, diferenciaDespues: b.diferencia, cuadreAntes: a.cuadre, cuadreDespues: b.cuadre,
      ligados: suyos.filter(m => m.como !== 'campo').length,
    };
  };
  return { origen: lado(origen, o), destino: lado(destino, d) };
}

function _avisos({ lados, elegidas, destino }) {
  const avisos = [];
  for (const l of [lados.origen, lados.destino]) {
    if (l.cuadreAntes === 'cuadra' && l.cuadreDespues !== 'cuadra') avisos.push(`La ficha ${l.folio} hoy cuadra con sus depósitos y dejará de cuadrar.`);
    if (l.cuadreAntes === 'manual' && l.cuadreDespues !== 'manual') avisos.push(`La ficha ${l.folio} está conciliada manualmente y esa conciliación dejará de valer.`);
    if (l.ligados) avisos.push(`La ficha ${l.folio} está ligada a ${l.ligados} depósito(s) en Bancos con el importe anterior; revisa la liga.`);
  }
  if (lados.origen.totalDespues <= 0) avisos.push(`La ficha ${lados.origen.folio} quedaría en $${lados.origen.totalDespues.toFixed(2)}.`);
  const futuras = elegidas.filter(v => v.cobradoEl > destino.fechaFin).length;
  if (futuras) avisos.push(`${futuras} venta(s) se cobraron después del último día de la ficha ${lados.destino.folio}.`);
  return avisos;
}

/** Ventas que se pueden mover de una ficha y las fichas vigentes de su sucursal a las que pueden ir. */
async function opciones({ rfc, id }) {
  if (!rfc) throw new BadRequestError('RFC requerido');
  const ficha = _id(id) ? await FichaEfectivo.findOne({ _id: _id(id), rfc }).lean() : null;
  if (!ficha) throw new NotFoundError('Ficha no encontrada');
  if (ficha.estado !== 'vigente') throw new ConflictError('La ficha está cancelada');
  const destinos = await FichaEfectivo.find({ rfc, estado: 'vigente', centroCostoId: ficha.centroCostoId, _id: { $ne: ficha._id }, 'totales.consignacionFacturada': { $ne: null } })
    .sort({ fechaFin: -1, folio: -1 }).limit(300).select('folio fechaInicio fechaFin totales.totalEntregar').lean();
  return {
    id: String(ficha._id), folio: _folio(ficha.folio), sucursal: ficha.sucursal, centroCostoId: ficha.centroCostoId, total: ficha.totales?.totalEntregar ?? 0,
    ventas: ventasMovibles(ficha).map(({ renglones, ...v }) => v),
    destinos: destinos.map(x => ({ id: String(x._id), folio: _folio(x.folio), fechaInicio: x.fechaInicio, fechaFin: x.fechaFin, total: x.totales?.totalEntregar ?? 0 })),
  };
}

const _resultado = ({ lados, elegidas, importe, destino, origen }) => ({
  sucursal: origen.sucursal, ventas: elegidas.length, importe, ...lados, avisos: _avisos({ lados, elegidas, destino }),
});

/** Vista previa: totales y depósitos de las dos fichas antes y después. No guarda nada. */
async function vistaPrevia({ rfc, id, destinoId, ventas }) {
  const { origen, destino } = await _cargar({ rfc, id, destinoId });
  const c = await _calcular({ rfc, origen, destino, ventas, motivo: null, por: null, ahora: new Date() });
  return _resultado({ lados: await _depositos(origen, destino, c.o, c.d), elegidas: c.elegidas, importe: c.importe, destino, origen });
}

/** Guarda una ficha solo si nadie la cambió desde que se leyó. */
async function _guardarFicha({ antes, despues, por, ahora, session }) {
  const { ventasDeposito } = require('./reportes-por-facturar.fichas-guardadas');
  const r = await FichaEfectivo.updateOne(
    { _id: antes._id, rfc: antes.rfc, estado: 'vigente', updatedAt: antes.updatedAt },
    {
      $set: {
        totales: despues.totales, cortes: despues.cortes, detalle: despues.detalle, movidas: despues.movidas ?? [],
        deposito: ventasDeposito(despues.detalle, despues.totales?.totalEntregar), actualizadaEn: ahora, actualizadaPor: por,
      },
      $push: { actualizaciones: { en: ahora, por, totalAntes: antes.totales?.totalEntregar ?? null, totalDespues: despues.totales?.totalEntregar ?? null } },
    },
    { session },
  );
  if (!r.matchedCount) throw new ConflictError(`La ficha ${_folio(antes.folio)} cambió mientras movías las ventas; vuelve a intentarlo. No se movió nada.`);
}

async function _escribir({ origen, destino, c, por, ahora, session, hecho = () => {} }) {
  const { nuevas, cambian, regresan } = c.plan;
  const datos = { por, ahora, session };
  await _guardarFicha({ antes: origen, despues: c.o, ...datos });
  hecho(() => _restaurarFicha(origen));
  await _guardarFicha({ antes: destino, despues: c.d, ...datos });
  hecho(() => _restaurarFicha(destino));
  if (nuevas.length) {
    hecho(() => VentaQuitada.deleteMany({ _id: { $in: nuevas.map(r => r._id) } }));
    await VentaQuitada.insertMany(nuevas, { session });
  }
  if (cambian.length || regresan.length) {
    hecho(() => VentaQuitada.bulkWrite(c.plan.antes.map(r => ({ replaceOne: { filter: { _id: r._id }, replacement: r, upsert: true } }))));
    await VentaQuitada.bulkWrite([
      ...cambian.map(({ _id: x, agregadaDia, agregadaSerie, agregadaPor, agregadaEn, agregadaMotivo, fichaAgregaId, fichaAgregaFolio }) => ({
        updateOne: { filter: { _id: x }, update: { $set: { agregadaDia, agregadaSerie, agregadaPor, agregadaEn, agregadaMotivo, fichaAgregaId, fichaAgregaFolio } } },
      })),
      ...regresan.map(r => ({ deleteOne: { filter: { _id: r._id } } })),
    ], { session });
  }
}

const _restaurarFicha = f => FichaEfectivo.collection.replaceOne({ _id: f._id }, f);

/** Todo o nada: con transacción si Mongo la permite; si no, al fallar un paso se deshacen los anteriores. */
async function _todoONada(datos) {
  const tipo = mongoose.connection.client?.topology?.description?.type;
  if (['ReplicaSetWithPrimary', 'Sharded'].includes(tipo)) {
    await mongoose.connection.transaction(session => _escribir({ ...datos, session }));
    return;
  }
  const deshacer = [];
  try {
    await _escribir({ ...datos, hecho: f => deshacer.unshift(f) });
  } catch (err) {
    for (const f of deshacer) {
      await f().catch(e => require('../../../shared/utils/logger').logger.error(`[FichasMover] No se pudo deshacer (fichas ${datos.origen.folio} → ${datos.destino.folio}): ${e.message}`));
    }
    throw err;
  }
}

/** Mueve las ventas y guarda las dos fichas con su mismo folio. */
async function mover({ rfc, id, destinoId, ventas, motivo }, user) {
  const m = String(motivo ?? '').trim().slice(0, 500);
  if (m.length < 5) throw new BadRequestError('Escribe por qué se mueven las ventas');
  const { origen, destino } = await _cargar({ rfc, id, destinoId });
  const por = _usuario(user);
  const ahora = new Date();
  const c = await _calcular({ rfc, origen, destino, ventas, motivo: m, por, ahora });
  const historial = require('./reportes-por-facturar.fichas-historial');
  try {
    await _todoONada({ origen, destino, c, por, ahora });
  } catch (err) {
    if (err?.code === 11000) throw new ConflictError('Alguna de esas ventas ya está retirada de su ficha; actualízala (↻) y vuelve a intentarlo. No se movió nada.');
    throw err;
  }
  // El historial de las que cambian de ficha se guarda con lo de antes y lo de ahora.
  await historial.registrar([...c.plan.antes, ...c.plan.nuevas, ...c.plan.cambian]);
  if (c.plan.regresan.length) await historial.registrarRegreso({ ventas: c.plan.regresan, usuario: por.nombre, motivo: m, fichaFolio: destino.folio, en: ahora });

  const alertas = require('./reportes-por-facturar.fichas-alertas');
  const nota = `Las ventas se movieron de la ficha ${_folio(origen.folio)} a la ficha ${_folio(destino.folio)}.`;
  if (c.plan.nuevas.length) alertas.notificarAjustes({ rfc, ficha: c.o, usuario: por.nombre, quitados: c.plan.nuevas, nota }).catch(() => {});
  const agregadas = [...c.plan.nuevas, ...c.plan.cambian].map(r => String(r._id));
  if (agregadas.length) alertas.notificarAjustes({ rfc, ficha: c.d, usuario: por.nombre, agregadosIds: agregadas, motivoAgregar: m, nota }).catch(() => {});
  return _resultado({ lados: await _depositos(origen, destino, c.o, c.d), elegidas: c.elegidas, importe: c.importe, destino, origen });
}

module.exports = { opciones, vistaPrevia, mover, ventasMovibles, claveDe };
