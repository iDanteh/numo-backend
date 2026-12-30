'use strict';

/**
 * reportes-por-facturar.fichas-depositos.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Fichas de efectivo con sus depósitos (2026-12-18, pedido del usuario): pestaña "Depósitos" de
 * Fichas de efectivo, solo con el permiso reportes:fichas-efectivo:depositos.
 *
 * Un movimiento de Bancos se relaciona con una ficha de dos formas (decisión del usuario: ambas):
 *   - campo  → el folio de la ficha está escrito en el campo Ficha del movimiento (así lo captura
 *              hoy Bancos, p. ej. jorgecruz pone "12004" a cada depósito de la ficha 12004).
 *   - ligado → se ligó con "Ficha de efectivo +" en la ventana de Kore (fichaEfectivoLinks).
 * El folio de la ficha solo es único dentro del año (MM + consecutivo), así que un folio escrito en
 * el campo se toma solo si el movimiento cae cerca del periodo de la ficha (VENTANA_ANTES/DESPUES).
 *
 * Cubierto = depósitos + cargos relacionados: un cargo (p. ej. un cheque pagado) con el folio de la
 * ficha significa que esa parte del efectivo se usó para pagarlo en lugar de depositarse (ficha
 * 12012 CEDIS: 6 depósitos $477,242.12 + 4 cheques pagados $85,832.68 = ficha $563,074.53 ± 0.27).
 * No cambia los movimientos ni los importes de la ficha.
 *
 * Conciliación manual (2026-12-30, pedido del usuario): a una ficha que le falta o le sobra depósito se le puede
 * aceptar la diferencia con un motivo; queda como 'manual' mientras la diferencia siga siendo la aceptada.
 */

const FichaEfectivo = require('./FichaEfectivo.model');
const BankMovement = require('../banks/BankMovement.model');
const { BadRequestError, ConflictError } = require('../../shared/errors/AppError');

const DIA = 86400000;
const VENTANA_ANTES = 3;     // días antes del inicio del periodo de la ficha
const VENTANA_DESPUES = 45;  // días después del fin del periodo
const TOLERANCIA = 1;        // diferencia que todavía se considera "cuadra" (redondeos)
// Folio de ficha = MM (01-12) + consecutivo de 3 dígitos.
const RX_FOLIO = /(?:^|\D)((?:0[1-9]|1[0-2])\d{3})(?=\D|$)/g;

const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;
const _dia = s => (s ? new Date(`${String(s).slice(0, 10)}T00:00:00Z`).getTime() : null);

/** Folios de ficha escritos en el campo Ficha de un movimiento ("12004", "12004 / 12007"). */
function foliosDelCampo(texto) {
  const out = new Set();
  for (const m of String(texto ?? '').matchAll(RX_FOLIO)) out.add(Number(m[1]));
  return [...out];
}

/** ¿El movimiento cae en la ventana de la ficha? */
function enVentana(ficha, fechaMov) {
  const ini = _dia(ficha.fechaInicio) ?? new Date(ficha.createdAt).getTime();
  const fin = _dia(ficha.fechaFin) ?? ini;
  const f = new Date(fechaMov).getTime();
  return f >= ini - VENTANA_ANTES * DIA && f <= fin + VENTANA_DESPUES * DIA;
}

function _mov(m, como) {
  return {
    id: String(m._id), banco: m.banco, fecha: m.fecha, folio: m.folio || null, concepto: m.concepto || '',
    deposito: m.deposito ?? null, retiro: m.retiro ?? null, status: m.status, como,
    campoFicha: m.ficha || null, capturadoPor: m.fichaNombre || null, capturadoEn: m.fichaAt || null,
  };
}

/** Resume una ficha con sus movimientos: totales, diferencia y si cuadra. */
function resumir(ficha, movs) {
  const depositos = movs.sort((a, b) => new Date(a.fecha) - new Date(b.fecha) || String(a.folio).localeCompare(String(b.folio)));
  const sumaDepositos = _r2(depositos.reduce((s, m) => s + (Number(m.deposito) || 0), 0));
  const sumaCargos = _r2(depositos.reduce((s, m) => s + (Number(m.retiro) || 0), 0));
  const total = _r2(ficha.totales?.totalEntregar);
  const cubierto = _r2(sumaDepositos + sumaCargos);
  const diferencia = _r2(total - cubierto);
  const porDepositos = !depositos.length ? 'sin' : Math.abs(diferencia) <= TOLERANCIA ? 'cuadra' : diferencia > 0 ? 'falta' : 'sobra';
  // Aceptada a mano: si después cambió la ficha o sus depósitos, deja de valer y hay que volver a revisarla.
  const cm = ficha.conciliacionManual ?? null;
  const vale = !!cm && Math.abs(_r2(diferencia - cm.diferencia)) <= TOLERANCIA;
  const cuadre = vale && (porDepositos === 'falta' || porDepositos === 'sobra') ? 'manual' : porDepositos;
  return {
    id: String(ficha._id), folio: ficha.folio, anio: ficha.anio, sucursal: ficha.sucursal, centroCostoId: ficha.centroCostoId,
    fechaInicio: ficha.fechaInicio, fechaFin: ficha.fechaFin, estado: ficha.estado,
    creadoPor: ficha.creadoPor ?? null, createdAt: ficha.createdAt,
    // Efectivo cobrado con la factura cancelada: no está en `total`, pero falta aclararlo (2026-12-28).
    facturaCancelada: _r2(ficha.totales?.facturaCancelada),
    total, sumaDepositos, sumaCargos, cubierto, diferencia, cuadre,
    conciliacionManual: cm, conciliacionVencida: !!cm && !vale && porDepositos !== 'cuadra',
    conciliacionHistorial: ficha.conciliacionHistorial ?? [],
    numDepositos: depositos.filter(m => m.deposito).length, numCargos: depositos.filter(m => m.retiro).length,
    depositos,
  };
}

/**
 * Movimientos relacionados con cada ficha. `fichas` = docs lean (con _id, folio, fechas, createdAt).
 * @returns {Map<string, object[]>} id de ficha → movimientos
 */
async function movimientosDe(fichas) {
  const porId = new Map(fichas.map(f => [String(f._id), []]));
  if (!fichas.length) return porId;
  const porFolio = new Map();
  for (const f of fichas) {
    if (!porFolio.has(f.folio)) porFolio.set(f.folio, []);
    porFolio.get(f.folio).push(f);
  }
  const campos = 'banco fecha folio concepto deposito retiro status ficha fichaNombre fichaAt fichaEfectivoLinks';
  const ids = fichas.map(f => f._id);
  const folios = [...porFolio.keys()];
  const ini = Math.min(...fichas.map(f => _dia(f.fechaInicio) ?? new Date(f.createdAt).getTime())) - VENTANA_ANTES * DIA;
  const fin = Math.max(...fichas.map(f => _dia(f.fechaFin) ?? new Date(f.createdAt).getTime())) + VENTANA_DESPUES * DIA;
  // El folio se guarda como número: el de enero (1015) se escribe "01015" en Bancos, de ahí el 0 opcional.
  const rxFolios = new RegExp(`(^|\\D)0?(${folios.join('|')})(\\D|$)`);
  const [porCampo, ligados] = await Promise.all([
    BankMovement.find({ isActive: { $ne: false }, ficha: rxFolios, fecha: { $gte: new Date(ini), $lte: new Date(fin) } }).select(campos).lean(),
    BankMovement.find({ isActive: { $ne: false }, 'fichaEfectivoLinks.fichaEfectivoId': { $in: ids } }).select(campos).lean(),
  ]);
  const vistos = new Map(); // `${fichaId}|${movId}` → movimiento armado
  const poner = (fichaId, m, como) => {
    const k = `${fichaId}|${m._id}`;
    const ya = vistos.get(k);
    if (ya) { if (ya.como !== como) ya.como = 'ambos'; return; }
    const x = _mov(m, como);
    vistos.set(k, x);
    porId.get(fichaId)?.push(x);
  };
  for (const m of ligados) {
    for (const l of m.fichaEfectivoLinks ?? []) {
      const fid = String(l.fichaEfectivoId);
      if (porId.has(fid)) poner(fid, m, 'ligado');
    }
  }
  for (const m of porCampo) {
    for (const folio of foliosDelCampo(m.ficha)) {
      // Mismo folio en otro año: la que tenga al movimiento dentro de su ventana (la más reciente).
      const cands = (porFolio.get(folio) ?? []).filter(f => enVentana(f, m.fecha))
        .sort((a, b) => new Date(b.createdAt) - new Date(a.createdAt));
      if (cands[0]) poner(String(cands[0]._id), m, 'campo');
    }
  }
  return porId;
}

/**
 * Pestaña Depósitos: fichas guardadas con los movimientos de Bancos relacionados.
 * @param {object} p
 * @param {'con'|'sin'|'todas'} [p.relacion='con'] con depósitos / sin depósitos / todas
 * @param {'cuadra'|'falta'|'sobra'|'manual'|null} [p.cuadre] filtra por resultado (solo con depósitos)
 */
async function listar({ rfc, centroCostoId = null, centroCostoIds = null, q = '', estado = 'vigente', relacion = 'con', cuadre = null, pagina = 1, porPagina = 20 }) {
  if (!rfc) throw new BadRequestError('RFC requerido');
  const filtro = { rfc };
  if (centroCostoId != null && centroCostoId !== '') filtro.centroCostoId = Number(centroCostoId);
  else if (Array.isArray(centroCostoIds)) filtro.centroCostoId = { $in: centroCostoIds.map(Number) };
  if (estado === 'vigente' || estado === 'cancelada') filtro.estado = estado;
  const texto = String(q ?? '').trim();
  if (/^\d{1,5}$/.test(texto)) filtro.folio = Number(texto);

  const fichas = await FichaEfectivo.find(filtro).sort({ createdAt: -1 }).limit(3000)
    .select('folio anio sucursal centroCostoId fechaInicio fechaFin estado totales.totalEntregar totales.facturaCancelada creadoPor createdAt conciliacionManual conciliacionHistorial').lean();
  const movs = await movimientosDe(fichas);
  let items = fichas.map(f => resumir(f, movs.get(String(f._id)) ?? []));

  // Buscar por folio del depósito / autorización (p. ej. 065639): las fichas que lo tienen.
  if (texto && !filtro.folio) {
    const t = texto.toUpperCase();
    items = items.filter(i => i.depositos.some(d => String(d.folio ?? '').toUpperCase().includes(t)));
  }
  const conteo = {
    con: items.filter(i => i.depositos.length).length,
    sin: items.filter(i => !i.depositos.length).length,
    cuadra: items.filter(i => i.cuadre === 'cuadra').length,
    falta: items.filter(i => i.cuadre === 'falta').length,
    sobra: items.filter(i => i.cuadre === 'sobra').length,
    manual: items.filter(i => i.cuadre === 'manual').length,
  };
  if (relacion === 'con') items = items.filter(i => i.depositos.length);
  else if (relacion === 'sin') items = items.filter(i => !i.depositos.length);
  if (['cuadra', 'falta', 'sobra', 'manual'].includes(cuadre)) items = items.filter(i => i.cuadre === cuadre);

  const pp = Math.min(Math.max(Number(porPagina) || 20, 1), 200);
  const total = items.length;
  const pag = Math.min(Math.max(Number(pagina) || 1, 1), Math.max(1, Math.ceil(total / pp)));
  return { items: items.slice((pag - 1) * pp, pag * pp), total, pagina: pag, porPagina: pp, conteo, tolerancia: TOLERANCIA };
}

/** Depósitos de UNA ficha guardada, para la tabla de bancos al darle Ver (2026-12-29). `ficha` = doc lean. */
async function deFicha(ficha) {
  const movs = await movimientosDe([ficha]);
  return resumir(ficha, movs.get(String(ficha._id)) ?? []);
}

const _motivo = m => {
  const t = String(m ?? '').trim();
  if (t.length < 5) throw new BadRequestError('Escribe el motivo (mínimo 5 caracteres)');
  return t.slice(0, 500);
};
const _usuario = u => ({ id: u?.dbId ?? u?._id ?? null, nombre: u?.nombre ?? u?.email ?? null });

/** Guarda solo si nadie concilió / deshizo ni recalculó la ficha mientras tanto. `ficha` = doc lean. */
async function _guardarConciliacion(ficha, manual, renglon) {
  const doc = await FichaEfectivo.findOneAndUpdate(
    {
      _id: ficha._id, estado: 'vigente', 'totales.totalEntregar': ficha.totales?.totalEntregar,
      'conciliacionManual.en': ficha.conciliacionManual?.en ?? null,
    },
    { $set: { conciliacionManual: manual }, $push: { conciliacionHistorial: renglon } },
    { new: true },
  ).lean();
  if (!doc) throw new ConflictError('La ficha cambió mientras la revisabas; vuelve a abrirla.');
  return deFicha(doc);
}

/** Acepta a mano la diferencia. `diferencia` = la que vio el usuario: si ya es otra, no se guarda. */
async function conciliar({ ficha, motivo, diferencia }, user) {
  const m = _motivo(motivo);
  if (ficha.estado !== 'vigente') throw new ConflictError('La ficha está cancelada; no se puede conciliar');
  const r = await deFicha(ficha);
  if (r.cuadre === 'cuadra') throw new ConflictError('La ficha ya cuadra con sus depósitos; no hace falta conciliarla a mano');
  if (r.cuadre === 'manual') throw new ConflictError('La ficha ya está conciliada manualmente');
  if (r.cuadre === 'sin') throw new ConflictError('La ficha no tiene depósitos relacionados en Bancos; primero relaciona sus depósitos');
  if (typeof diferencia !== 'number' || !Number.isFinite(diferencia)) throw new BadRequestError('Falta la diferencia que se acepta');
  if (Math.abs(_r2(r.diferencia - diferencia)) >= 0.01) throw new ConflictError('Los depósitos de la ficha cambiaron mientras la revisabas; vuelve a abrirla.');
  const datos = { diferencia: r.diferencia, total: r.total, cubierto: r.cubierto, motivo: m, por: _usuario(user), en: new Date() };
  return _guardarConciliacion(ficha, datos, { accion: 'conciliar', ...datos });
}

/** Quita la conciliación manual: la ficha vuelve a decir lo que le falta o le sobra. */
async function deshacerConciliacion({ ficha, motivo }, user) {
  const m = _motivo(motivo);
  if (ficha.estado !== 'vigente') throw new ConflictError('La ficha está cancelada');
  const cm = ficha.conciliacionManual;
  if (!cm) throw new ConflictError('La ficha no está conciliada manualmente');
  return _guardarConciliacion(ficha, null, {
    accion: 'deshacer', diferencia: cm.diferencia, total: cm.total, cubierto: cm.cubierto, motivo: m, por: _usuario(user), en: new Date(),
  });
}

module.exports = { listar, deFicha, conciliar, deshacerConciliacion, movimientosDe, resumir, foliosDelCampo, enVentana, TOLERANCIA };
