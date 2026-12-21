'use strict';

// Pólizas DNI — Depósitos No Identificados (2026-12-21, pedido del usuario: "todo depósito no
// identificado a fin de mes o según periodo seleccionado se haga una póliza", con el formato
// CONTPAQ de las pólizas de Ingreso).
//
// Decisiones del usuario (21-dic):
//  - Entran solo los depósitos que en Bancos siguen en estatus "No identificado" (no 'otros',
//    no 'reclasificado'), con el mismo criterio que la columna "No identificados" de Bancos:
//    activo, no oculto, depósito > 0, fecha dentro del periodo. El importe es lo
//    no cubierto por CxC (depósito − saldoErp ligado), igual que "saldo pendiente" de Bancos.
//  - Una póliza por banco, todas en el mismo Excel (una pestaña por banco).
//  - Un cargo (cuenta del banco) y un abono (2103030001) por depósito.
//  - Solo se registra la póliza: Bancos no cambia. Un depósito que ya está en una póliza DNI
//    vigente no vuelve a entrar; si después se identifica, la lista lo avisa.

const ExcelJS     = require('exceljs');
const BankMovement = require('../banks/BankMovement.model');
const PolizaDni   = require('./PolizaDni.model');
const { BANCO_A_CODIGO_CUENTA } = require('../banks/compensaciones-intereses.service');
const { NotFoundError, BadRequestError: ValidationError } = require('../../shared/errors/AppError');

const CUENTA_DNI = '2103030001';           // "Depositos No Identificados" (pasivo)
const SUBCODIGO_BANCO = 21;                // columna F de las líneas de banco (igual que Ingreso)
const SEGMENTO = 1;                        // columna I (sin sucursal: igual que Compensaciones)
const MESES = ['ENERO', 'FEBRERO', 'MARZO', 'ABRIL', 'MAYO', 'JUNIO', 'JULIO', 'AGOSTO',
  'SEPTIEMBRE', 'OCTUBRE', 'NOVIEMBRE', 'DICIEMBRE'];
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
async function _yaEnPolizaVigente(ids) {
  if (!ids.length) return new Map();
  const polizas = await PolizaDni.find({ estado: 'vigente', 'bancos.movimientos.movimientoId': { $in: ids } })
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
async function candidatos({ fechaInicio, fechaFin }) {
  _validarPeriodo(fechaInicio, fechaFin);
  const movs = await BankMovement.find({
    isActive: true,
    oculto:   { $ne: true },
    status:   { $in: ['no_identificado', null] },
    deposito: { $gt: 0 },
    fecha:    { $gte: _inicioDia(fechaInicio), $lte: _finDia(fechaFin) },
  }).select('_id banco fecha folio concepto deposito saldoErp referenciaNumerica numeroAutorizacion').sort({ banco: 1, fecha: 1, folio: 1 }).lean();

  const ya = await _yaEnPolizaVigente(movs.map(m => String(m._id)));
  const porBanco = new Map();
  const yaEnPoliza = [];
  const sinCuenta = new Map();
  for (const m of movs) {
    const monto = _montoDni(m);
    if (monto < 0.01) continue;
    const fila = {
      movimientoId: String(m._id), fecha: m.fecha, dia: _dia(m.fecha), folio: m.folio ?? null,
      referencia: m.referenciaNumerica || m.numeroAutorizacion || null,
      concepto: String(m.concepto ?? '').trim(), deposito: _r2(m.deposito), monto,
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
  }
  const bancos = [...porBanco.values()];
  return {
    fechaInicio, fechaFin,
    bancos,
    total: _r2(bancos.reduce((s, b) => s + b.total, 0)),
    movimientos: bancos.reduce((s, b) => s + b.movimientos.length, 0),
    yaEnPoliza,
    sinCuenta: [...sinCuenta.values()],
  };
}

/** Folio siguiente: el más alto de las pólizas DNI registradas + 1 (1 si no hay). */
async function _siguienteFolio() {
  const [r] = await PolizaDni.aggregate([{ $unwind: '$bancos' }, { $group: { _id: null, max: { $max: '$bancos.folio' } } }]);
  return (Number(r?.max) || 0) + 1;
}

/**
 * Registra la póliza del periodo (una por banco, folios consecutivos desde `folioInicial`,
 * o el siguiente libre). Toma los candidatos en el momento de generar.
 */
async function generar({ fechaInicio, fechaFin, folioInicial }, user) {
  const c = await candidatos({ fechaInicio, fechaFin });
  if (!c.bancos.length) throw new ValidationError('No hay depósitos no identificados pendientes de póliza en ese periodo.');
  let folio = folioInicial != null && folioInicial !== '' ? Number(folioInicial) : await _siguienteFolio();
  if (!Number.isInteger(folio) || folio < 1) throw new ValidationError('El folio inicial debe ser un número entero mayor a 0.');
  const bancos = c.bancos.map(b => ({
    banco: b.banco, cuenta: b.cuenta, folio: folio++, total: b.total,
    movimientos: b.movimientos.map(({ dia, ...m }) => m),
  }));
  const doc = await PolizaDni.create({
    fechaInicio, fechaFin, fecha: fechaFin, estado: 'vigente', bancos,
    total: c.total, movimientos: c.movimientos,
    generadoPor: { userId: String(user?._id ?? user?.id ?? ''), nombre: user?.nombre ?? user?.email ?? null },
  });
  return { poliza: _resumen(doc.toObject()), yaEnPoliza: c.yaEnPoliza.length, sinCuenta: c.sinCuenta };
}

function _resumen(p) {
  return {
    _id: String(p._id), fechaInicio: p.fechaInicio, fechaFin: p.fechaFin, fecha: p.fecha, estado: p.estado,
    total: p.total, movimientos: p.movimientos, createdAt: p.createdAt, generadoPor: p.generadoPor,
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
  const ids = polizas.filter(p => p.estado === 'vigente').flatMap(p => (p.bancos ?? []).flatMap(b => (b.movimientos ?? []).map(m => m.movimientoId)));
  const actuales = ids.length
    ? await BankMovement.find({ _id: { $in: ids } }).select('_id status isActive oculto deposito saldoErp').lean()
    : [];
  const estadoDe = new Map(actuales.map(m => [String(m._id), m]));
  return polizas.map(p => {
    const r = _resumen(p);
    if (p.estado !== 'vigente') return { ...r, identificadosDespues: null };
    const cambiados = [];
    for (const b of p.bancos ?? []) {
      for (const m of b.movimientos ?? []) {
        const a = estadoDe.get(m.movimientoId);
        const sigue = a && a.isActive !== false && a.oculto !== true && (a.status == null || a.status === 'no_identificado');
        if (!sigue) cambiados.push({ banco: b.banco, folioPoliza: b.folio, folio: m.folio, fecha: m.fecha, monto: m.monto, concepto: m.concepto, estadoActual: a ? (a.isActive === false ? 'eliminado' : a.oculto ? 'oculto' : a.status) : 'eliminado' });
      }
    }
    return { ...r, identificadosDespues: { movimientos: cambiados.length, total: _r2(cambiados.reduce((s, x) => s + x.monto, 0)), detalle: cambiados } };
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
  p.estado = 'cancelada';
  p.canceladaPor = { userId: String(user?._id ?? user?.id ?? ''), nombre: user?.nombre ?? user?.email ?? null };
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
    const head = sheet.addRow(['P', new Date(Date.UTC(a, m - 1, d)), 1, b.folio, 1, 0, _conceptoPoliza(b.banco, p.fechaInicio, p.fechaFin), 11, 0, 0]);
    head.getCell(2).numFmt = 'yyyy-mm-dd';
    for (const mv of b.movimientos ?? []) {
      const ref = String(mv.folio ?? mv.referencia ?? 'DNI');
      const concepto = `DNI ${_ddmmyyyy(_dia(mv.fecha))} ${mv.concepto ?? ''}`.trim().slice(0, 200);
      sheet.addRow(['M1', b.cuenta, ref, 0, mv.monto, SUBCODIGO_BANCO, 0, concepto, SEGMENTO, '']);
      sheet.addRow(['M1', CUENTA_DNI, ref, 1, mv.monto, 0, 0, concepto, SEGMENTO, '']);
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
  const nombre = `Poliza_DNI_${folios.length > 1 ? `${Math.min(...folios)}-${Math.max(...folios)}` : folios[0]}_${periodo}_CONTPAQ.xlsx`;
  return { buffer, nombre, poliza: p };
}

module.exports = {
  CUENTA_DNI, candidatos, generar, listar, detalle, cancelar, excel, generarExcel,
  _montoDni, _conceptoPoliza,
};
