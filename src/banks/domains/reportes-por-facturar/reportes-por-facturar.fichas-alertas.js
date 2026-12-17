'use strict';

/**
 * Alertas de efectivo (2026-12-17, pedido del usuario): configuración que solo el administrador
 * edita desde la Central de configuración:
 *  - cuántos días atrás pueden estar las ventas quitadas que salen en "Agregar" del botón Ventas;
 *  - a qué correos avisar (Brevo, mismo email.service que las demás alertas);
 *  - si se avisa cuando se QUITAN ventas y/o cuando se AGREGAN, con la ficha y el usuario.
 * Un solo documento global, clave 'fichas-efectivo' (colección fichas_alertas_config).
 */
const mongoose = require('mongoose');
const { BadRequestError, ForbiddenError } = require('../../shared/errors/AppError');
const { esAdmin } = require('../users/permisos-solo-admin');

const DIAS_AGREGAR_DEFAULT = 30;
const EMAIL_RE = /^[^\s@,;<>]+@[^\s@,;<>]+\.[^\s@,;<>]+$/;

const schema = new mongoose.Schema({
  clave:            { type: String, required: true, unique: true },
  diasAgregar:      { type: Number, default: DIAS_AGREGAR_DEFAULT }, // 0 = sin límite
  correos:          { type: [String], default: [] },
  notificarQuitar:  { type: Boolean, default: true },
  notificarAgregar: { type: Boolean, default: true },
  actualizadoPor:   { type: Object, default: null },
  actualizadoEn:    { type: Date, default: null },
}, { collection: 'fichas_alertas_config' });

const FichaAlertasConfig = mongoose.models.FichaAlertasConfig || mongoose.model('FichaAlertasConfig', schema);

const CLAVE = 'fichas-efectivo';
const _defaults = () => ({ diasAgregar: DIAS_AGREGAR_DEFAULT, correos: [], notificarQuitar: true, notificarAgregar: true, actualizadoPor: null, actualizadoEn: null });

async function obtenerConfig() {
  const doc = await FichaAlertasConfig.findOne({ clave: CLAVE }).lean();
  const c = { ..._defaults(), ...(doc ?? {}) };
  return {
    diasAgregar: Number(c.diasAgregar) || 0, correos: c.correos ?? [],
    notificarQuitar: !!c.notificarQuitar, notificarAgregar: !!c.notificarAgregar,
    actualizadoPor: c.actualizadoPor?.nombre ?? null, actualizadoEn: c.actualizadoEn,
  };
}

async function _soloAdmin(user) {
  if (!(await esAdmin(user))) throw new ForbiddenError('Solo un administrador puede configurar las alertas de efectivo');
}

function _limpiarCorreos(correos) {
  const lista = (Array.isArray(correos) ? correos : String(correos ?? '').split(/[\s,;]+/))
    .map(c => String(c ?? '').trim().toLowerCase()).filter(Boolean);
  const malos = lista.filter(c => !EMAIL_RE.test(c));
  if (malos.length) throw new BadRequestError(`Correo inválido: ${malos.join(', ')}`);
  const unicos = [...new Set(lista)];
  if (unicos.length > 30) throw new BadRequestError('Máximo 30 correos');
  return unicos;
}

async function guardarConfig({ diasAgregar, correos, notificarQuitar, notificarAgregar }, user) {
  await _soloAdmin(user);
  const dias = Number(diasAgregar);
  if (!Number.isInteger(dias) || dias < 0 || dias > 3650) throw new BadRequestError('Los días deben ser un número entero entre 0 (sin límite) y 3650');
  const lista = _limpiarCorreos(correos);
  await FichaAlertasConfig.updateOne({ clave: CLAVE }, { $set: {
    diasAgregar: dias, correos: lista, notificarQuitar: !!notificarQuitar, notificarAgregar: !!notificarAgregar,
    actualizadoPor: { id: user?.dbId ?? user?._id ?? null, nombre: user?.nombre ?? user?.email ?? null }, actualizadoEn: new Date(),
  } }, { upsert: true });
  return obtenerConfig();
}

/** Día (YYYY-MM-DD, hora de México) desde el que salen las ventas en "Agregar"; null = sin límite. */
function diaMinimoAgregar(diasAgregar, ahora = new Date()) {
  const n = Number(diasAgregar) || 0;
  if (n <= 0) return null;
  const hoy = new Date(ahora.getTime() - 6 * 3600000).toISOString().slice(0, 10);
  return new Date(new Date(`${hoy}T00:00:00Z`).getTime() - n * 86400000).toISOString().slice(0, 10);
}

// ── Correo ────────────────────────────────────────────────────────────────────
const _esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const _dinero = n => `$${(Number(n) || 0).toLocaleString('es-MX', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
const _fecha = d => { const [y, m, dd] = String(d ?? '').slice(0, 10).split('-'); return y && m && dd ? `${dd}/${m}/${y.slice(2)}` : String(d ?? ''); };
const TH = 'style="text-align:left;padding:4px 8px;border-bottom:1px solid #ccc;background:#f3f4f6"';
const TD = 'style="padding:4px 8px;border-bottom:1px solid #eee"';
const TDR = 'style="padding:4px 8px;border-bottom:1px solid #eee;text-align:right"';

function _tabla(titulo, filas, columnas) {
  const total = filas.reduce((s, f) => s + (Number(f.importe) || 0), 0);
  return `<h3 style="margin:16px 0 6px">${_esc(titulo)} (${filas.length}) — ${_dinero(total)}</h3>
<table style="border-collapse:collapse;font-size:13px"><tr>${columnas.map(([t]) => `<th ${TH}>${_esc(t)}</th>`).join('')}</tr>
${filas.map(f => `<tr>${columnas.map(([, k, der]) => `<td ${der ? TDR : TD}>${_esc(k(f))}</td>`).join('')}</tr>`).join('\n')}</table>`;
}

/** Arma el correo; null si no hay nada que avisar con esa configuración. */
function armarCorreo({ config, ficha, usuario, quitados = [], agregados = [] }) {
  const q = config.notificarQuitar ? quitados : [];
  const a = config.notificarAgregar ? agregados : [];
  if (!config.correos?.length || (!q.length && !a.length)) return null;
  const folio = String(ficha.folio ?? '').padStart(5, '0');
  const fechas = ficha.fechaInicio === ficha.fechaFin ? _fecha(ficha.fechaInicio) : `${_fecha(ficha.fechaInicio)} al ${_fecha(ficha.fechaFin)}`;
  const partes = [q.length ? `se quitaron ${q.length} venta${q.length === 1 ? '' : 's'}` : null, a.length ? `se agregaron ${a.length} venta${a.length === 1 ? '' : 's'}` : null].filter(Boolean);
  const subject = `Ficha de efectivo ${folio} ${ficha.sucursal ?? ''} ${fechas}: ${partes.join(' y ')}`;
  const html = `<div style="font-family:Arial,sans-serif;color:#111">
<p>En la ficha de efectivo <b>${_esc(folio)}</b> de <b>${_esc(ficha.sucursal ?? '')}</b> (${_esc(fechas)}) ${_esc(partes.join(' y '))}.</p>
<p>Usuario: <b>${_esc(usuario ?? 'desconocido')}</b><br>Total a depositar de la ficha: <b>${_dinero(ficha.totales?.totalEntregar)}</b></p>
${q.length ? _tabla('Ventas quitadas', q, [
    ['Día', f => _fecha(f.dia)], ['Remisión', f => f.remision ?? ''], ['Factura', f => f.factura ?? ''], ['Cobro', f => f.cobro ?? ''],
    ['Cliente', f => f.cliente ?? ''], ['Importe', f => _dinero(f.importe), true]])
    + `<p><b>Motivo:</b> ${_esc(q[0]?.motivo ?? '')}</p>` : ''}
${a.length ? _tabla('Ventas agregadas', a, [
    ['Día de la venta', f => _fecha(f.dia)], ['Remisión', f => f.remision ?? ''], ['Factura', f => f.factura ?? ''], ['Cliente', f => f.cliente ?? ''],
    ['Quitada en ficha', f => (f.fichaQuitaFolio != null ? String(f.fichaQuitaFolio).padStart(5, '0') : '')], ['Motivo con que se quitó', f => f.motivo ?? ''],
    ['Importe', f => _dinero(f.importe), true]]) : ''}
<p style="color:#666;font-size:12px">Aviso automático de NUMO (Alertas de efectivo). Para cambiar los correos o los avisos: Central de configuración › Alertas de efectivo.</p>
</div>`;
  return { to: config.correos, subject, html };
}

/** Avisa por correo lo quitado / agregado en una ficha. Nunca truena el guardado. */
async function notificarAjustes({ rfc, ficha, usuario, quitados = [], agregadosIds = [] }) {
  try {
    const config = await obtenerConfig();
    if (!config.correos.length) return false;
    let agregados = [];
    if (agregadosIds.length && config.notificarAgregar) {
      const VentaQuitada = require('./VentaQuitadaFicha.model');
      agregados = await VentaQuitada.find({ rfc, _id: { $in: agregadosIds } }).lean();
    }
    const correo = armarCorreo({ config, ficha, usuario, quitados, agregados });
    if (!correo) return false;
    return await require('../../../shared/services/email.service').enviarCorreo(correo);
  } catch (err) {
    require('../../../shared/utils/logger').logger.warn(`[FichasAlertas] No se pudo avisar por correo: ${err.message}`);
    return false;
  }
}

/** Correo de prueba a los correos guardados (o a los que se manden). */
async function enviarPrueba({ correos } = {}, user) {
  await _soloAdmin(user);
  const lista = correos != null ? _limpiarCorreos(correos) : (await obtenerConfig()).correos;
  if (!lista.length) throw new BadRequestError('No hay correos a los cuales enviar');
  const ok = await require('../../../shared/services/email.service').enviarCorreo({
    to: lista, subject: 'NUMO — prueba de Alertas de efectivo',
    html: `<p>Correo de prueba de <b>Alertas de efectivo</b> enviado por ${_esc(user?.nombre ?? user?.email ?? '')}.</p><p>Si lo recibiste, los avisos de ventas quitadas y agregadas de las fichas de efectivo llegarán a este correo.</p>`,
  });
  if (!ok) throw new BadRequestError('No se pudo enviar el correo (revisa la configuración de correo del servidor)');
  return { enviado: true, correos: lista };
}

module.exports = { obtenerConfig, guardarConfig, diaMinimoAgregar, armarCorreo, notificarAjustes, enviarPrueba, FichaAlertasConfig, DIAS_AGREGAR_DEFAULT };
