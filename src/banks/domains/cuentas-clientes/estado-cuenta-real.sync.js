'use strict';

/**
 * Reportes › Cuentas y clientes ← Conciliación real (2026-12-18, pedido del usuario: "de esa colección
 * también tomaremos datos para alimentar cuentas y clientes ya que ahí subirán los estados de cuenta").
 *
 * Bancos › Conciliación real (módulo de iDantehDev) guarda cada estado de cuenta subido en
 * `conciliacion_real_runs`, línea por línea, con el texto completo del concepto. De ahí se toma:
 *
 *  1. QUIÉN PAGÓ cada depósito (nombre y CLABE / cuenta del ordenante) → se copia a
 *     BankMovement.ordenantePdf del depósito que la corrida encontró en Bancos (lo mismo que se cargó a
 *     mano del PDF de octubre el 16-dic). Con eso el rastro cuenta → cliente aprende la CLABE y los
 *     depósitos sin identificar salen con cliente probable por nombre.
 *  2. Los depósitos que están en el estado de cuenta pero NO en Bancos (resultado 'falta') → colección
 *     estado_cuenta_faltantes, para la pestaña "Faltan en Bancos".
 *
 * Solo cuenta la corrida 'aplicada' de cada banco+mes. Si la reemplazan o la revierten, se quita lo que
 * se copió de ella (ordenantePdf con su runId y sus faltantes) y se toma lo de la nueva. Lo cargado a
 * mano (ordenantePdf sin runId) no se toca. Solo lee la colección de la conciliación real: no cambia
 * nada de ese módulo.
 */

const mongoose = require('mongoose');
const EstadoCuentaFaltante = require('./EstadoCuentaFaltante.model');
const EstadoCuentaSync = require('./EstadoCuentaSync.model');
const { huellaDePdf } = require('./huella-ordenante');

const COLECCION_CORRIDAS = 'conciliacion_real_runs';
// Resultados donde la línea quedó ligada a UN depósito de Bancos (ambiguo: no se sabe a cuál).
const CON_DEPOSITO = new Set(['conciliado', 'registrado', 'diferencia']);

const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;

// Renglones del encabezado de página que el lector a veces pega en medio del concepto (BBVA:
// "Estado de Cuenta | CENTRALIZADORA DEBITO EMPR C I | PAGINA 3 / 244 | No. Cuenta … | No. Cliente …").
const RUIDO = [/^ESTADO DE CUENTA$/i, /^PAGINA\s+\d+\s*\/\s*\d+$/i, /^NO\.\s*(CUENTA|CLIENTE)\b/i, /^CENTRALIZADORA\b/i];

function _segmentos(concepto) {
  return String(concepto ?? '').split('|').map(s => s.replace(/\s+/g, ' ').trim())
    .filter(s => s && !RUIDO.some(re => re.test(s)));
}

/**
 * Quién pagó, según el concepto del estado de cuenta real: { nombre, cuenta } o null.
 * - BBVA "SPEI RECIBIDO<BANCO> | … Ref. … | <CLABE de 20> | <rastreo> | <NOMBRE>": la CLABE es el
 *   renglón de puros dígitos (18 o 20 con "00" adelante) y el nombre el último renglón sin dígitos.
 * - Banamex "PAGO RECIBIDO DE <BANCO> POR | ORDEN DE <NOMBRE> | CTA.ORDENANTE | <CLABE> REF.…" (el
 *   nombre puede venir partido en dos renglones).
 */
function ordenanteDeConcepto(banco, concepto) {
  const segs = _segmentos(concepto);
  if (!segs.length) return null;
  const b = String(banco ?? '').toUpperCase();
  if (b.includes('BANAMEX')) {
    const t = segs.join(' ');
    const n = t.match(/POR ORDEN DE (.+?) CTA\.?\s*ORDENANTE/i);
    if (!n) return null;
    const cuenta = _cuentaValida((t.match(/CTA\.?\s*ORDENANTE\s*(\d{10,20})/i) ?? [])[1] ?? null);
    return { nombre: n[1].replace(/\s+/g, ' ').trim() || null, cuenta };
  }
  if (b.includes('BBVA')) {
    if (!/^SPEI RECIBIDO/i.test(segs[0])) return null;
    const cuenta = _cuentaValida(segs.find(s => /^\d{18}$|^00\d{18}$/.test(s.replace(/\s/g, ''))) ?? null);
    const nombre = [...segs.slice(1)].reverse().find(s => !/\d/.test(s) && (s.match(/[A-ZÑÁÉÍÓÚ]/gi) ?? []).length >= 3) ?? null;
    if (!nombre && !cuenta) return null;
    return { nombre, cuenta: cuenta ? cuenta.replace(/\s/g, '') : null };
  }
  return null;
}

/** CLABE / cuenta que sirve (no "000000000000000000", que Banamex pone cuando el banco no la manda). */
const _cuentaValida = c => (c && /[1-9]/.test(c) ? c : null);

const _mes = (r) => `${String(r.month).padStart(2, '0')}/${r.year}`;

function _ordenantePdf(run, linea, o) {
  const h = huellaDePdf({ cuenta: o.cuenta });
  return {
    nombre: o.nombre ?? null, cuenta: o.cuenta ?? null, rfc: null,
    concepto: String(linea.concepto ?? '').slice(0, 500),
    fuente: `Conciliación real ${run.banco} ${_mes(run)}`,
    clave: h?.clave ?? null, runId: run.runId,
  };
}

/** Quita lo copiado de una corrida que ya no está 'aplicada'. */
async function _quitar(runId) {
  const BankMovement = require('../banks/BankMovement.model');
  const r = await BankMovement.updateMany({ 'ordenantePdf.runId': runId }, { $unset: { ordenantePdf: 1 } });
  const f = await EstadoCuentaFaltante.deleteMany({ runId });
  await EstadoCuentaSync.deleteOne({ runId });
  return { ordenantes: r.modifiedCount ?? 0, faltantes: f.deletedCount ?? 0 };
}

/** Copia el ordenante de cada depósito y guarda los faltantes de una corrida 'aplicada'. */
async function _aplicar(run) {
  const BankMovement = require('../banks/BankMovement.model');
  const ops = [];
  const faltantes = [];
  for (const l of run.lineas ?? []) {
    if (!(Number(l.deposito) > 0)) continue;
    const o = ordenanteDeConcepto(run.banco, l.concepto);
    if (l.resultado === 'falta') {
      faltantes.push({
        runId: run.runId, banco: run.banco, year: run.year, month: run.month, idx: l.idx,
        fecha: l.fecha ?? null, concepto: l.concepto ?? null, deposito: _r2(l.deposito),
        numeroAutorizacion: l.numeroAutorizacion ?? null, referenciaNumerica: l.referenciaNumerica ?? null,
        ordenante: o ? { nombre: o.nombre ?? null, cuenta: o.cuenta ?? null } : null,
        clave: o ? (huellaDePdf({ cuenta: o.cuenta })?.clave ?? null) : null,
      });
      continue;
    }
    if (!o || !CON_DEPOSITO.has(l.resultado) || (l.movementIds ?? []).length !== 1) continue;
    // Lo cargado a mano (ordenantePdf sin runId, p. ej. el PDF de octubre) no se pisa.
    ops.push({ updateOne: {
      filter: { _id: l.movementIds[0], $or: [{ ordenantePdf: null }, { 'ordenantePdf.runId': { $exists: true } }] },
      update: { $set: { ordenantePdf: _ordenantePdf(run, l, o) } },
    } });
  }
  // Lo que la corrida anterior de este mismo runId dejó en depósitos que ya no le tocan.
  await BankMovement.updateMany({ 'ordenantePdf.runId': run.runId }, { $unset: { ordenantePdf: 1 } });
  let ordenantes = 0;
  for (let i = 0; i < ops.length; i += 1000) {
    const r = await BankMovement.bulkWrite(ops.slice(i, i + 1000), { ordered: false });
    ordenantes += r.modifiedCount ?? 0;
  }
  await EstadoCuentaFaltante.deleteMany({ runId: run.runId });
  if (faltantes.length) await EstadoCuentaFaltante.insertMany(faltantes, { ordered: false });
  await EstadoCuentaSync.updateOne({ runId: run.runId }, { $set: {
    runId: run.runId, banco: run.banco, year: run.year, month: run.month,
    corridaActualizadaEn: run.updatedAt ?? null, sincronizadoEn: new Date(), ordenantes, faltantes: faltantes.length,
  } }, { upsert: true });
  return { ordenantes, faltantes: faltantes.length };
}

let _sincronizando = null;

/**
 * Pone al día lo copiado con las corridas de la conciliación real. Barato si no hay cambios: solo lee
 * el estado de las corridas (sin sus líneas). Devuelve { cambios, aplicadas, quitadas, ordenantes, faltantes }.
 */
function sincronizar() {
  if (!_sincronizando) _sincronizando = _sincronizar().finally(() => { _sincronizando = null; });
  return _sincronizando;
}

async function _sincronizar() {
  const db = mongoose.connection.db;
  const col = db.collection(COLECCION_CORRIDAS);
  const corridas = await col.find({}, { projection: { runId: 1, estado: 1, updatedAt: 1 } }).toArray();
  const aplicadas = new Map(corridas.filter(r => r.estado === 'aplicada').map(r => [r.runId, r]));
  const hechas = await EstadoCuentaSync.find({}).lean();
  const res = { cambios: false, aplicadas: 0, quitadas: 0, ordenantes: 0, faltantes: 0 };
  for (const s of hechas) {
    if (aplicadas.has(s.runId)) continue;
    await _quitar(s.runId);
    res.quitadas++; res.cambios = true;
  }
  const porRun = new Map(hechas.map(s => [s.runId, s]));
  for (const [runId, r] of aplicadas) {
    const s = porRun.get(runId);
    const t = r.updatedAt ? new Date(r.updatedAt).getTime() : 0;
    if (s && s.corridaActualizadaEn && new Date(s.corridaActualizadaEn).getTime() >= t) continue;
    const run = await col.findOne({ runId });
    if (!run || run.estado !== 'aplicada') continue;
    const x = await _aplicar(run);
    res.aplicadas++; res.cambios = true; res.ordenantes += x.ordenantes; res.faltantes += x.faltantes;
  }
  return res;
}

/**
 * Pestaña "Faltan en Bancos": depósitos del estado de cuenta que no están en Bancos, con quién pagó y
 * el cliente probable (rastro por su CLABE o catálogo por su nombre). Se marca `yaEnBancos` si después
 * de la corrida ya entró a Bancos un depósito del mismo banco, día e importe.
 */
async function faltantes({ banco = null, todos = false } = {}) {
  const BankMovement = require('../banks/BankMovement.model');
  const OrdenanteCliente = require('./OrdenanteCliente.model');
  const catalogo = require('./catalogo-clientes.service');
  const filtro = banco ? { banco } : {};
  const docs = await EstadoCuentaFaltante.find(filtro).sort({ fecha: -1, idx: 1 }).lean();
  const out = [];
  for (const f of docs) {
    let yaEnBancos = false;
    if (f.fecha) {
      const d = new Date(f.fecha);
      const desde = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()));
      const hasta = new Date(desde.getTime() + 86400000);
      yaEnBancos = !!(await BankMovement.exists({ banco: f.banco, fecha: { $gte: desde, $lt: hasta },
        deposito: { $gte: f.deposito - 0.005, $lte: f.deposito + 0.005 }, isActive: { $ne: false } }));
    }
    if (yaEnBancos && !todos) continue;
    let clientes = [];
    if (f.clave) {
      clientes = (await OrdenanteCliente.find({ clave: f.clave }).sort({ depositos: -1 }).limit(3).lean())
        .map(c => ({ rfc: c.rfc, nombre: c.nombre, por: 'cuenta', depositos: c.depositos }));
    }
    if (!clientes.length && f.ordenante?.nombre) {
      clientes = (await catalogo.clientesPorEmisor(f.ordenante.nombre).catch(() => []))
        .slice(0, 3).map(c => ({ rfc: c.rfc ?? null, nombre: c.nombre, por: 'nombre' }));
    }
    out.push({ ...f, _id: String(f._id), yaEnBancos, clientes });
  }
  const sync = await EstadoCuentaSync.find({}).sort({ year: -1, month: -1, banco: 1 }).lean();
  return {
    faltantes: out, total: _r2(out.reduce((s, f) => s + f.deposito, 0)),
    corridas: sync.map(s => ({ banco: s.banco, year: s.year, month: s.month, ordenantes: s.ordenantes, faltantes: s.faltantes, sincronizadoEn: s.sincronizadoEn })),
  };
}

module.exports = { sincronizar, faltantes, ordenanteDeConcepto, _segmentos };
