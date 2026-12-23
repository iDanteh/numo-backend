'use strict';

// Pólizas DNI — Depósitos No Identificados (2026-12-21, pedido del usuario: "todo depósito no
// identificado a fin de mes o según periodo seleccionado se haga una póliza", con el formato
// CONTPAQ de las pólizas de Ingreso).
//
// Decisiones del usuario (21-dic):
//  - Entran los depósitos que en Bancos siguen en estatus "No identificado" y, desde el 23-dic
//    (pedido del usuario), también los "Por conciliar" ('reclasificado'); 'otros' no. Mismo criterio que la columna "No identificados" de Bancos:
//    activo, no oculto, depósito > 0, fecha dentro del periodo. El importe es lo
//    no cubierto por CxC (depósito − saldoErp ligado), igual que "saldo pendiente" de Bancos.
//  - Una póliza por banco, todas en el mismo Excel (una pestaña por banco).
//  - Un cargo (cuenta del banco) y un abono (2103030001) por depósito.
//  - Solo se registra la póliza: Bancos no cambia. Un depósito que ya está en una póliza DNI
//    vigente no vuelve a entrar; si después se identifica, la lista lo avisa.
//  - Reversión (2026-12-21): por periodo, los depósitos de pólizas DNI vigentes que se
//    identificaron (o pasaron a otros, se ocultaron o eliminaron; pasar a "Por conciliar" no cuenta) dentro del
//    periodo → cargo 2103030001 / abono banco, una pestaña por banco, fecha = fin del periodo,
//    póliza de Diario. Su póliza de Ingreso/Cobranza vuelve a cargar el banco normalmente.

const ExcelJS     = require('exceljs');
const BankMovement = require('../banks/BankMovement.model');
const PolizaDni   = require('./PolizaDni.model');
const { BANCO_A_CODIGO_CUENTA } = require('../banks/compensaciones-intereses.service');
const { NotFoundError, BadRequestError: ValidationError } = require('../../shared/errors/AppError');

const CUENTA_DNI = '2103030001';           // "Depositos No Identificados" (pasivo)
const SUBCODIGO_BANCO = 21;                // columna F de las líneas de banco (igual que Ingreso)
const SEGMENTO = 1;                        // columna I (sin sucursal: igual que Compensaciones)
const TIPO_CONTPAQ = { dni: 1, reversion: 3 }; // 1 = Ingreso (como las pólizas de Ingreso), 3 = Diario
const MESES = ['ENERO', 'FEBRERO', 'MARZO', 'ABRIL', 'MAYO', 'JUNIO', 'JULIO', 'AGOSTO',
  'SEPTIEMBRE', 'OCTUBRE', 'NOVIEMBRE', 'DICIEMBRE'];
// Estatus de Bancos que entran a la póliza DNI (null = sin estatus, igual que no identificado).
const ESTADOS_DNI = ['no_identificado', 'reclasificado', null];
const FECHA_RE = /^\d{4}-\d{2}-\d{2}$/;

const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;
// Los movimientos de banco solo traen el día del estado de cuenta, guardado a las 00:00 (Santander)
// o 12:00 UTC (los demás): el día es la fecha UTC. Con el día de México, los de Santander caían
// en el día anterior (y los del día 1 en el mes anterior).
const _inicioDia = f => new Date(`${f}T00:00:00.000Z`);
const _finDia = f => new Date(`${f}T23:59:59.999Z`);
const _dia = d => new Date(d).toISOString().slice(0, 10);
const _ddmmyyyy = f => `${f.slice(8, 10)}/${f.slice(5, 7)}/${f.slice(0, 4)}`;

/** Lo no identificado de un depósito: depósito − lo cubierto por CxC (nunca negativo). */
function _montoDni(m) {
  const dep = Number(m.deposito) || 0;
  return _r2(m.saldoErp != null ? Math.max(0, dep - Number(m.saldoErp)) : dep);
}

function _validarPeriodo(fechaInicio, fechaFin) {
  if (!FECHA_RE.test(String(fechaInicio ?? '')) || !FECHA_RE.test(String(fechaFin ?? ''))) {
    throw new ValidationError('Se requiere fechaInicio y fechaFin (YYYY-MM-DD).');
  }
  if (fechaInicio > fechaFin) throw new ValidationError('La fecha inicial es posterior a la final.');
}

/** "DEPOSITOS NO IDENTIFICADOS BBVA DICIEMBRE 2026" (mes completo) o "… DEL dd/mm/aaaa AL dd/mm/aaaa". */
function _conceptoPoliza(banco, fechaInicio, fechaFin) {
  const [a, m] = fechaInicio.split('-').map(Number);
  const ultimo = new Date(Date.UTC(a, m, 0)).toISOString().slice(0, 10);
  const mesCompleto = fechaInicio.endsWith('-01') && fechaFin === ultimo;
  const periodo = mesCompleto ? `${MESES[m - 1]} ${a}` : `DEL ${_ddmmyyyy(fechaInicio)} AL ${_ddmmyyyy(fechaFin)}`;
  return `DEPOSITOS NO IDENTIFICADOS ${banco.toUpperCase()} ${periodo}`;
}

/** movimientoId → folio de la póliza DNI vigente en la que ya está. */
async function _yaEnPolizaVigente(ids, excluirId = null) {
  if (!ids.length) return new Map();
  const q = { estado: 'vigente', tipo: { $ne: 'reversion' }, 'bancos.movimientos.movimientoId': { $in: ids } };
  if (excluirId) q._id = { $ne: excluirId };
  const polizas = await PolizaDni.find(q)
    .select('bancos.banco bancos.folio bancos.movimientos.movimientoId fechaInicio fechaFin').lean();
  const set = new Set(ids);
  const res = new Map();
  for (const p of polizas) {
    for (const b of p.bancos ?? []) {
      for (const mv of b.movimientos ?? []) {
        if (set.has(mv.movimientoId)) res.set(mv.movimientoId, { polizaId: String(p._id), folio: b.folio, periodo: `${p.fechaInicio} a ${p.fechaFin}` });
      }
    }
  }
  return res;
}

/**
 * Depósitos no identificados del periodo, por banco. Los que ya están en una póliza DNI
 * vigente se regresan aparte (`yaEnPoliza`) y no cuentan en los totales.
 */
async function candidatos({ fechaInicio, fechaFin, excluirId = null }) {
  _validarPeriodo(fechaInicio, fechaFin);
  const movs = await BankMovement.find({
    isActive: true,
    oculto:   { $ne: true },
    status:   { $in: ESTADOS_DNI },
    deposito: { $gt: 0 },
    fecha:    { $gte: _inicioDia(fechaInicio), $lte: _finDia(fechaFin) },
  }).select('_id banco fecha folio concepto deposito saldoErp status referenciaNumerica numeroAutorizacion').sort({ banco: 1, fecha: 1, folio: 1 }).lean();

  const ya = await _yaEnPolizaVigente(movs.map(m => String(m._id)), excluirId);
  const porBanco = new Map();
  const yaEnPoliza = [];
  const sinCuenta = new Map();
  const porConciliar = { movimientos: 0, total: 0 };
  for (const m of movs) {
    const monto = _montoDni(m);
    if (monto < 0.01) continue;
    const fila = {
      movimientoId: String(m._id), fecha: m.fecha, dia: _dia(m.fecha), folio: m.folio ?? null,
      referencia: m.referenciaNumerica || m.numeroAutorizacion || null,
      concepto: String(m.concepto ?? '').trim(), deposito: _r2(m.deposito), monto,
      estado: m.status ?? 'no_identificado',
    };
    const previa = ya.get(fila.movimientoId);
    if (previa) { yaEnPoliza.push({ ...fila, banco: m.banco, ...previa }); continue; }
    const cuenta = BANCO_A_CODIGO_CUENTA[m.banco];
    if (!cuenta) {
      const s = sinCuenta.get(m.banco) ?? { banco: m.banco, movimientos: 0, total: 0 };
      s.movimientos += 1; s.total = _r2(s.total + monto); sinCuenta.set(m.banco, s);
      continue;
    }
    if (!porBanco.has(m.banco)) porBanco.set(m.banco, { banco: m.banco, cuenta, total: 0, movimientos: [] });
    const b = porBanco.get(m.banco);
    b.movimientos.push(fila);
    b.total = _r2(b.total + monto);
    if (fila.estado === 'reclasificado') { porConciliar.movimientos += 1; porConciliar.total = _r2(porConciliar.total + monto); }
  }
  const bancos = [...porBanco.values()];
  return {
    fechaInicio, fechaFin,
    bancos,
    total: _r2(bancos.reduce((s, b) => s + b.total, 0)),
    movimientos: bancos.reduce((s, b) => s + b.movimientos.length, 0),
    porConciliar,
    yaEnPoliza,
    sinCuenta: [...sinCuenta.values()],
  };
}

/** Folio siguiente del mismo tipo (DNI / reversión): el más alto registrado + 1 (1 si no hay). */
async function _siguienteFolio(tipo = 'dni') {
  const match = tipo === 'reversion' ? { tipo: 'reversion' } : { tipo: { $ne: 'reversion' } };
  const [r] = await PolizaDni.aggregate([{ $match: match }, { $unwind: '$bancos' }, { $group: { _id: null, max: { $max: '$bancos.folio' } } }]);
  return (Number(r?.max) || 0) + 1;
}

const _usuario = user => ({ userId: String(user?._id ?? user?.id ?? ''), nombre: user?.nombre ?? user?.email ?? null });

function _folioInicial(folioInicial, siguiente) {
  const folio = folioInicial != null && folioInicial !== '' ? Number(folioInicial) : siguiente;
  if (!Number.isInteger(folio) || folio < 1) throw new ValidationError('El folio inicial debe ser un número entero mayor a 0.');
  return folio;
}

/** movimientoId → { polizaId, folio } de la reversión vigente en la que ya está. */
async function _yaRevertidos(ids, excluirId = null) {
  if (!ids.length) return new Map();
  const q = { estado: 'vigente', tipo: 'reversion', 'bancos.movimientos.movimientoId': { $in: ids } };
  if (excluirId) q._id = { $ne: excluirId };
  const revs = await PolizaDni.find(q)
    .select('bancos.folio bancos.movimientos.movimientoId').lean();
  const set = new Set(ids);
  const res = new Map();
  for (const p of revs) for (const b of p.bancos ?? []) for (const mv of b.movimientos ?? []) {
    if (set.has(mv.movimientoId)) res.set(mv.movimientoId, { polizaId: String(p._id), folio: b.folio });
  }
  return res;
}

/** Estado actual en Bancos de un depósito de póliza DNI: null si sigue no identificado o por conciliar. */
function _estadoSalida(a) {
  if (!a || a.isActive === false) return 'eliminado';
  if (a.oculto === true) return 'oculto';
  if (ESTADOS_DNI.includes(a.status ?? null)) return null;
  return a.status;
}

/** Cuándo dejó de estar no identificado: última identificación humana/motor, si no la última modificación. */
function _fechaSalida(a) {
  const fechas = (a?.identificadoPor ?? []).map(e => e?.fechaId).filter(Boolean).map(d => new Date(d).getTime());
  if (fechas.length) return new Date(Math.max(...fechas));
  return a?.primeraIdentificacionAt ?? a?.updatedAt ?? null;
}

/**
 * Registra la póliza del periodo (una por banco, folios consecutivos desde `folioInicial`,
 * o el siguiente libre). Toma los candidatos en el momento de generar.
 */
async function generar({ fechaInicio, fechaFin, folioInicial }, user) {
  const c = await candidatos({ fechaInicio, fechaFin });
  if (!c.bancos.length) throw new ValidationError('No hay depósitos no identificados pendientes de póliza en ese periodo.');
  let folio = _folioInicial(folioInicial, await _siguienteFolio('dni'));
  const bancos = c.bancos.map(b => ({
    banco: b.banco, cuenta: b.cuenta, folio: folio++, total: b.total,
    movimientos: b.movimientos.map(({ dia, ...m }) => m),
  }));
  const doc = await PolizaDni.create({
    tipo: 'dni', fechaInicio, fechaFin, fecha: fechaFin, estado: 'vigente', bancos,
    total: c.total, movimientos: c.movimientos, generadoPor: _usuario(user),
  });
  return { poliza: _resumen(doc.toObject()), yaEnPoliza: c.yaEnPoliza.length, sinCuenta: c.sinCuenta };
}

/**
 * Reversión: depósitos de pólizas DNI vigentes que salieron de "No identificado" (identificado,
 * otros, oculto o eliminado; "Por conciliar" sigue siendo DNI) con fecha de salida dentro del periodo y que no están
 * en otra reversión vigente. Por banco; el importe es el mismo con el que entraron a la DNI.
 */
async function candidatosReversion({ fechaInicio, fechaFin, excluirId = null }) {
  _validarPeriodo(fechaInicio, fechaFin);
  const desde = _inicioDia(fechaInicio).getTime() + 6 * 3600000; // días de México para la identificación
  const hasta = _finDia(fechaFin).getTime() + 6 * 3600000;
  const dnis = await PolizaDni.find({ estado: 'vigente', tipo: { $ne: 'reversion' } }).lean();
  const filas = [];
  for (const p of dnis) for (const b of p.bancos ?? []) for (const mv of b.movimientos ?? []) {
    filas.push({ ...mv, banco: b.banco, cuenta: b.cuenta, polizaDniId: String(p._id), folioPolizaDni: b.folio, periodoDni: `${p.fechaInicio} a ${p.fechaFin}` });
  }
  const ids = [...new Set(filas.map(f => f.movimientoId))];
  const [actuales, revertidos] = await Promise.all([
    ids.length ? BankMovement.find({ _id: { $in: ids } }).select('_id status isActive oculto identificadoPor.fechaId primeraIdentificacionAt updatedAt').lean() : [],
    _yaRevertidos(ids, excluirId),
  ]);
  const actualDe = new Map(actuales.map(a => [String(a._id), a]));
  const porBanco = new Map();
  const pendientesOtroPeriodo = { movimientos: 0, total: 0 };
  for (const f of filas) {
    if (revertidos.has(f.movimientoId)) continue;
    const a = actualDe.get(f.movimientoId);
    const estado = _estadoSalida(a);
    if (!estado) continue;
    const salida = _fechaSalida(a);
    const t = salida ? new Date(salida).getTime() : null;
    if (t == null || t < desde || t > hasta) {
      pendientesOtroPeriodo.movimientos += 1;
      pendientesOtroPeriodo.total = _r2(pendientesOtroPeriodo.total + f.monto);
      continue;
    }
    if (!porBanco.has(f.banco)) porBanco.set(f.banco, { banco: f.banco, cuenta: f.cuenta, total: 0, movimientos: [] });
    const g = porBanco.get(f.banco);
    g.movimientos.push({
      movimientoId: f.movimientoId, fecha: f.fecha, dia: _dia(f.fecha), folio: f.folio ?? null, referencia: f.referencia ?? null,
      concepto: f.concepto, deposito: f.deposito, monto: f.monto, polizaDniId: f.polizaDniId, folioPolizaDni: f.folioPolizaDni,
      periodoDni: f.periodoDni, identificadoEn: salida, estadoAlRevertir: estado,
    });
    g.total = _r2(g.total + f.monto);
  }
  const bancos = [...porBanco.values()];
  return {
    fechaInicio, fechaFin, bancos,
    total: _r2(bancos.reduce((s, b) => s + b.total, 0)),
    movimientos: bancos.reduce((s, b) => s + b.movimientos.length, 0),
    pendientesOtroPeriodo,
  };
}

async function generarReversion({ fechaInicio, fechaFin, folioInicial }, user) {
  const c = await candidatosReversion({ fechaInicio, fechaFin });
  if (!c.bancos.length) throw new ValidationError('No hay depósitos de pólizas DNI identificados en ese periodo pendientes de revertir.');
  let folio = _folioInicial(folioInicial, await _siguienteFolio('reversion'));
  const bancos = c.bancos.map(b => ({
    banco: b.banco, cuenta: b.cuenta, folio: folio++, total: b.total,
    movimientos: b.movimientos.map(({ dia, periodoDni, ...m }) => m),
  }));
  const doc = await PolizaDni.create({
    tipo: 'reversion', fechaInicio, fechaFin, fecha: fechaFin, estado: 'vigente', bancos,
    total: c.total, movimientos: c.movimientos, generadoPor: _usuario(user),
  });
  return { poliza: _resumen(doc.toObject()) };
}

/**
 * ↻ Actualizar (2026-12-21): rehace la póliza con lo que hoy hay en Bancos para su periodo
 * (estados de cuenta cargados después, depósitos que ya se identificaron antes de importarla en
 * CONTPAQ). Conserva el folio de cada banco que sigue; un banco nuevo toma el siguiente folio.
 * Una DNI con reversiones vigentes no se actualiza (cancelar la reversión primero).
 */
async function actualizar(id, user) {
  const p = await PolizaDni.findById(id);
  if (!p) throw new NotFoundError('Póliza DNI');
  if (p.estado !== 'vigente') throw new ValidationError('Solo se actualizan pólizas vigentes.');
  const rev = p.tipo === 'reversion';
  if (!rev) {
    const revs = await PolizaDni.countDocuments({ estado: 'vigente', tipo: 'reversion', 'bancos.movimientos.polizaDniId': String(p._id) });
    if (revs) throw new ValidationError('Esta póliza DNI ya tiene reversiones vigentes: cancélalas primero para actualizarla.');
  }
  const args = { fechaInicio: p.fechaInicio, fechaFin: p.fechaFin, excluirId: p._id };
  const c = rev ? await candidatosReversion(args) : await candidatos(args);
  if (!c.bancos.length) {
    throw new ValidationError(rev
      ? 'Ya no hay depósitos identificados por revertir en ese periodo: si no la quieres, cancela la reversión.'
      : 'Ya no hay depósitos no identificados en ese periodo: si no la quieres, cancela la póliza.');
  }
  const folioDe = new Map((p.bancos ?? []).map(b => [b.banco, b.folio]));
  let siguiente = await _siguienteFolio(rev ? 'reversion' : 'dni');
  const antes = { total: p.total, movimientos: p.movimientos };
  p.bancos = c.bancos.map(b => ({
    banco: b.banco, cuenta: b.cuenta, folio: folioDe.get(b.banco) ?? siguiente++, total: b.total,
    movimientos: b.movimientos.map(({ dia, periodoDni, ...m }) => m),
  }));
  p.total = c.total;
  p.movimientos = c.movimientos;
  p.actualizadaPor = _usuario(user);
  p.actualizadaEn = new Date();
  await p.save();
  return { poliza: _resumen(p.toObject()), antes, quitados: [...folioDe.keys()].filter(b => !c.bancos.some(x => x.banco === b)) };
}

function _resumen(p) {
  return {
    _id: String(p._id), tipo: p.tipo ?? 'dni', fechaInicio: p.fechaInicio, fechaFin: p.fechaFin, fecha: p.fecha, estado: p.estado,
    total: p.total, movimientos: p.movimientos, createdAt: p.createdAt, generadoPor: p.generadoPor,
    actualizadaPor: p.actualizadaPor ?? null, actualizadaEn: p.actualizadaEn ?? null,
    canceladaPor: p.canceladaPor ?? null, canceladaEn: p.canceladaEn ?? null, motivoCancelacion: p.motivoCancelacion ?? null,
    bancos: (p.bancos ?? []).map(b => ({ banco: b.banco, cuenta: b.cuenta, folio: b.folio, total: b.total, movimientos: (b.movimientos ?? []).length })),
  };
}

/**
 * Pólizas registradas (más recientes primero) con el aviso de los depósitos que, después de
 * generarlas, ya se identificaron en Bancos (o se ocultaron / desactivaron).
 */
async function listar({ limit = 50 } = {}) {
  const polizas = await PolizaDni.find().sort({ createdAt: -1 }).limit(Math.min(Number(limit) || 50, 200)).lean();
  const dniVigentes = polizas.filter(p => p.estado === 'vigente' && p.tipo !== 'reversion');
  const ids = dniVigentes.flatMap(p => (p.bancos ?? []).flatMap(b => (b.movimientos ?? []).map(m => m.movimientoId)));
  const [actuales, revertidos] = await Promise.all([
    ids.length ? BankMovement.find({ _id: { $in: ids } }).select('_id status isActive oculto identificadoPor.fechaId primeraIdentificacionAt updatedAt').lean() : [],
    _yaRevertidos(ids),
  ]);
  const estadoDe = new Map(actuales.map(m => [String(m._id), m]));
  return polizas.map(p => {
    const r = _resumen(p);
    if (p.estado !== 'vigente' || p.tipo === 'reversion') return { ...r, identificadosDespues: null };
    const cambiados = [];
    for (const b of p.bancos ?? []) {
      for (const m of b.movimientos ?? []) {
        const a = estadoDe.get(m.movimientoId);
        const estado = _estadoSalida(a);
        if (!estado) continue;
        const rev = revertidos.get(m.movimientoId);
        cambiados.push({ banco: b.banco, folioPoliza: b.folio, folio: m.folio, fecha: m.fecha, monto: m.monto, concepto: m.concepto,
          estadoActual: estado, identificadoEn: _fechaSalida(a), revertidoEn: rev?.folio ?? null });
      }
    }
    const sinRevertir = cambiados.filter(x => x.revertidoEn == null);
    return { ...r, identificadosDespues: {
      movimientos: cambiados.length, total: _r2(cambiados.reduce((s, x) => s + x.monto, 0)),
      sinRevertir: sinRevertir.length, totalSinRevertir: _r2(sinRevertir.reduce((s, x) => s + x.monto, 0)),
      detalle: cambiados,
    } };
  });
}

async function detalle(id) {
  const p = await PolizaDni.findById(id).lean();
  if (!p) throw new NotFoundError('Póliza DNI');
  return { ..._resumen(p), bancos: p.bancos };
}

async function cancelar(id, user, motivo) {
  const p = await PolizaDni.findById(id);
  if (!p) throw new NotFoundError('Póliza DNI');
  if (p.estado === 'cancelada') throw new ValidationError('La póliza ya está cancelada.');
  if (p.tipo !== 'reversion') {
    const revs = await PolizaDni.countDocuments({ estado: 'vigente', tipo: 'reversion', 'bancos.movimientos.polizaDniId': String(p._id) });
    if (revs) throw new ValidationError('Esta póliza DNI tiene reversiones vigentes: cancélalas primero.');
  }
  p.estado = 'cancelada';
  p.canceladaPor = _usuario(user);
  p.canceladaEn = new Date();
  p.motivoCancelacion = String(motivo ?? '').trim() || null;
  await p.save();
  return _resumen(p.toObject());
}

/**
 * Excel CONTPAQ (formato P/M1 de las pólizas de Ingreso): una pestaña por banco. Encabezado
 * P (tipo 1 = Ingreso, fecha = fin del periodo, folio del banco); por depósito un cargo a la
 * cuenta del banco (subcódigo 21) y un abono a 2103030001, con el folio NUMO del movimiento
 * como referencia.
 */
async function generarExcel(p) {
  const wb = new ExcelJS.Workbook();
  wb.creator = 'Numo — Pólizas DNI';
  wb.created = new Date();
  for (const b of p.bancos ?? []) {
    const sheet = wb.addWorksheet(String(b.banco).slice(0, 31));
    sheet.columns = [
      { width: 6 }, { width: 14 }, { width: 12 }, { width: 8 }, { width: 14 },
      { width: 8 }, { width: 6 }, { width: 70 }, { width: 8 }, { width: 6 },
    ];
    const [a, m, d] = p.fecha.split('-').map(Number);
    const rev = p.tipo === 'reversion';
    const conceptoP = (rev ? 'REVERSION ' : '') + _conceptoPoliza(b.banco, p.fechaInicio, p.fechaFin);
    // Mismo formato que el export de Ingreso (poliza.service): valores de texto, fecha dd/mm/aaaa
    // y renglón P negro con letra blanca en negrita.
    const head = sheet.addRow(['P', new Date(Date.UTC(a, m - 1, d)), String(TIPO_CONTPAQ[rev ? 'reversion' : 'dni']), b.folio, '1', '0', conceptoP, '11', '0', '0']);
    head.getCell(2).numFmt = 'dd/mm/yyyy';
    head.eachCell({ includeEmpty: true }, (cell) => {
      cell.font = { color: { argb: 'FFFFFFFF' }, bold: true };
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF000000' } };
    });
    const linea = (vals) => { const r = sheet.addRow(vals); r.getCell(5).numFmt = '#,##0.00'; };
    for (const mv of b.movimientos ?? []) {
      const ref = String(mv.folio ?? mv.referencia ?? 'DNI');
      if (rev) {
        // Cargo a 2103030001 y abono al banco: deshace el DNI (folio de la DNI en el concepto).
        const concepto = `REV DNI ${mv.folioPolizaDni ?? ''} ${_ddmmyyyy(_dia(mv.fecha))} ${mv.concepto ?? ''}`.replace(/\s+/g, ' ').trim().slice(0, 200);
        linea(['M1', Number(CUENTA_DNI), ref, 0, mv.monto, 0, 0, concepto, SEGMENTO, '']);
        linea(['M1', Number(b.cuenta), ref, 1, mv.monto, SUBCODIGO_BANCO, 0, concepto, SEGMENTO, '']);
      } else {
        const concepto = `DNI ${_ddmmyyyy(_dia(mv.fecha))} ${mv.concepto ?? ''}`.trim().slice(0, 200);
        linea(['M1', Number(b.cuenta), ref, 0, mv.monto, SUBCODIGO_BANCO, 0, concepto, SEGMENTO, '']);
        linea(['M1', Number(CUENTA_DNI), ref, 1, mv.monto, 0, 0, concepto, SEGMENTO, '']);
      }
    }
  }
  return wb.xlsx.writeBuffer();
}

async function excel(id) {
  const p = await PolizaDni.findById(id).lean();
  if (!p) throw new NotFoundError('Póliza DNI');
  const buffer = await generarExcel(p);
  const periodo = p.fechaInicio.slice(0, 7).replace('-', '');
  const folios = (p.bancos ?? []).map(b => b.folio);
  const nombre = `Poliza_DNI_${p.tipo === 'reversion' ? 'REV_' : ''}${folios.length > 1 ? `${Math.min(...folios)}-${Math.max(...folios)}` : folios[0]}_${periodo}_CONTPAQ.xlsx`;
  return { buffer, nombre, poliza: p };
}

module.exports = {
  CUENTA_DNI, candidatos, generar, actualizar, candidatosReversion, generarReversion, listar, detalle, cancelar, excel, generarExcel,
  _montoDni, _conceptoPoliza,
};
