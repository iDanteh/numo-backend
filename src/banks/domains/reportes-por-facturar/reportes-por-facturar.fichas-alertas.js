'use strict';

/**
 * Alertas de efectivo (2026-12-17, pedido del usuario): configuración que solo el administrador
 * edita desde la Central de configuración:
 *  - cuántos días atrás pueden estar las ventas quitadas que salen en "Agregar" del botón Ventas;
 *  - a qué correos avisar (Brevo, mismo email.service que las demás alertas);
 *  - si se avisa cuando se QUITAN ventas, cuando se AGREGAN y cuando se CANCELA una ficha (con las
 *    ventas que se regresan y el motivo), siempre con la ficha y el usuario.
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
  notificarCancelar: { type: Boolean, default: true },
  // Fuera de plazo (2026-12-17): aviso cuando una sucursal se bloquea y cuando se desbloquea.
  notificarBloqueo:    { type: Boolean, default: true },
  notificarDesbloqueo: { type: Boolean, default: true },
  // Formato del correo editable (2026-12-17, pedido del usuario): encabezado, asuntos, títulos y pie.
  formato:          { type: Object, default: null },
  actualizadoPor:   { type: Object, default: null },
  actualizadoEn:    { type: Date, default: null },
}, { collection: 'fichas_alertas_config' });

const FichaAlertasConfig = mongoose.models.FichaAlertasConfig || mongoose.model('FichaAlertasConfig', schema);

const CLAVE = 'fichas-efectivo';

// Formato del correo (2026-12-17, pedido del usuario: "dame la opción de modificar el formato del correo").
// Variables: {folio} {sucursal} {fecha} {usuario} {acciones} {borrador} {guardada}.
const FORMATO_DEFAULT = Object.freeze({
  encabezado:       'NUMO · Fichas generadas, canceladas o modificadas',
  asuntoModificada: 'Ficha modificada {folio} · {sucursal} · {acciones}',
  tituloModificada: 'Se modificó la ficha {folio}',
  asuntoCancelada:  'Ficha cancelada {folio} · {sucursal} · {acciones}',
  tituloCancelada:  'Se canceló la ficha {folio}',
  asuntoBloqueo:    'Fichas bloqueadas · {sucursal} · {acciones}',
  tituloBloqueo:    'Se bloquearon las fichas de {sucursal}',
  asuntoDesbloqueo: 'Fichas desbloqueadas · {sucursal} · {acciones}',
  tituloDesbloqueo: 'Se desbloquearon las fichas de {sucursal}',
  asuntoPrueba:     'NUMO · Prueba de fichas generadas, canceladas o modificadas',
  pie:              'Aviso automático de NUMO. Los destinatarios y los avisos se cambian en Central de configuración › Alertas de efectivo.',
});
const VARIABLES = ['folio', 'sucursal', 'fecha', 'usuario', 'acciones', 'borrador', 'guardada'];
const _formato = f => Object.fromEntries(Object.keys(FORMATO_DEFAULT).map(k => [k, String(f?.[k] ?? '').trim() || FORMATO_DEFAULT[k]]));
function _limpiarFormato(f) {
  const out = {};
  for (const k of Object.keys(FORMATO_DEFAULT)) {
    const v = String(f?.[k] ?? '').replace(/[\r\n]+/g, k === 'pie' ? '\n' : ' ').trim();
    if (v.length > (k === 'pie' ? 500 : 200)) throw new BadRequestError(`El texto "${k}" es muy largo`);
    out[k] = v && v !== FORMATO_DEFAULT[k] ? v : null;
  }
  return out;
}
const _llenar = (texto, vars) => String(texto).replace(/\{(\w+)\}/g, (m, k) => (vars[k] != null ? String(vars[k]) : m));
const _defaults = () => ({ diasAgregar: DIAS_AGREGAR_DEFAULT, correos: [], notificarQuitar: true, notificarAgregar: true, notificarCancelar: true, notificarBloqueo: true, notificarDesbloqueo: true, actualizadoPor: null, actualizadoEn: null });

async function obtenerConfig() {
  const doc = await FichaAlertasConfig.findOne({ clave: CLAVE }).lean();
  const c = { ..._defaults(), ...(doc ?? {}) };
  return {
    diasAgregar: Number(c.diasAgregar) || 0, correos: c.correos ?? [],
    notificarQuitar: !!c.notificarQuitar, notificarAgregar: !!c.notificarAgregar, notificarCancelar: c.notificarCancelar !== false,
    notificarBloqueo: c.notificarBloqueo !== false, notificarDesbloqueo: c.notificarDesbloqueo !== false,
    formato: _formato(c.formato), formatoDefault: { ...FORMATO_DEFAULT }, variables: VARIABLES,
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

async function guardarConfig({ diasAgregar, correos, notificarQuitar, notificarAgregar, notificarCancelar = true, notificarBloqueo = true, notificarDesbloqueo = true, formato = null }, user) {
  await _soloAdmin(user);
  const dias = Number(diasAgregar);
  if (!Number.isInteger(dias) || dias < 0 || dias > 3650) throw new BadRequestError('Los días deben ser un número entero entre 0 (sin límite) y 3650');
  const lista = _limpiarCorreos(correos);
  const fmt = _limpiarFormato(formato);
  await FichaAlertasConfig.updateOne({ clave: CLAVE }, { $set: {
    diasAgregar: dias, correos: lista, notificarQuitar: !!notificarQuitar, notificarAgregar: !!notificarAgregar, notificarCancelar: !!notificarCancelar, formato: fmt,
    notificarBloqueo: notificarBloqueo !== false, notificarDesbloqueo: notificarDesbloqueo !== false,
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
// Diseño (2026-12-17, pedido del usuario: "más elegancia"): tarjeta centrada de 680 px con encabezado
// de color según el aviso, resumen en recuadros y tablas con renglones alternados. Solo estilos en
// línea y tablas: así se ve igual en Outlook, Gmail y el celular.
const _esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const _dinero = n => `$${(Number(n) || 0).toLocaleString('es-MX', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
const _fecha = d => { const [y, m, dd] = String(d ?? '').slice(0, 10).split('-'); return y && m && dd ? `${dd}/${m}/${y.slice(2)}` : String(d ?? ''); };
const _folio = n => (n != null && n !== '' ? String(n).padStart(5, '0') : '');
const _suma = filas => filas.reduce((s, f) => s + (Number(f.importe) || 0), 0);
const _plural = (n, uno, varios) => `${n} ${n === 1 ? uno : varios}`;
// Total del borrador = lo que daba la ficha generada, antes de quitar / agregar ventas (2026-12-17).
const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;
const _totalBorrador = ficha => _r2((Number(ficha.totales?.totalEntregar) || 0) + (Number(ficha.totales?.ventaQuitada) || 0) - (Number(ficha.totales?.ventaAgregada) || 0));
const _fechas = ficha => (ficha.fechaInicio === ficha.fechaFin ? _fecha(ficha.fechaInicio) : `${_fecha(ficha.fechaInicio)} al ${_fecha(ficha.fechaFin)}`);
const _vars = (ficha, usuario, acciones) => ({
  folio: _folio(ficha.folio), sucursal: ficha.sucursal ?? '', fecha: _fechas(ficha), usuario: usuario || '', acciones,
  borrador: _dinero(_totalBorrador(ficha)), guardada: _dinero(ficha.totales?.totalEntregar),
});
const _totales = ficha => [['Total del borrador', _dinero(_totalBorrador(ficha))], ['Total de la ficha guardada', _dinero(ficha.totales?.totalEntregar)]];
const FUENTE = "font-family:'Segoe UI',Roboto,Helvetica,Arial,sans-serif";
const TEMAS = {
  quitar:   { color: '#b45309', fondo: '#fffbeb', etiqueta: 'Ventas retiradas' },
  agregar:  { color: '#047857', fondo: '#ecfdf5', etiqueta: 'Ventas agregadas' },
  ajustes:  { color: '#1e40af', fondo: '#eff6ff', etiqueta: 'Ventas ajustadas' },
  cancelar: { color: '#b91c1c', fondo: '#fef2f2', etiqueta: 'Ficha cancelada' },
  bloqueo:    { color: '#7f1d1d', fondo: '#fef2f2', etiqueta: 'Fichas bloqueadas' },
  desbloqueo: { color: '#0f766e', fondo: '#f0fdfa', etiqueta: 'Fichas desbloqueadas' },
};

function _dato(etiqueta, valor) {
  return `<td width="33%" style="width:33%;padding:10px 14px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:6px;vertical-align:top">
    <div style="font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:#64748b">${_esc(etiqueta)}</div>
    <div style="font-size:15px;font-weight:600;color:#0f172a;margin-top:2px">${_esc(valor)}</div></td>`;
}

function _resumen(ficha, usuario, extra = []) {
  const fechas = ficha.fechaInicio === ficha.fechaFin ? _fecha(ficha.fechaInicio) : `${_fecha(ficha.fechaInicio)} al ${_fecha(ficha.fechaFin)}`;
  const datos = [['Ficha', _folio(ficha.folio)], ['Sucursal', ficha.sucursal ?? '—'], ['Fecha', fechas], ['Usuario', usuario || 'Sin nombre'], ...extra];
  const filas = [];
  for (let i = 0; i < datos.length; i += 3) filas.push(datos.slice(i, i + 3));
  return `<table role="presentation" width="100%" cellspacing="6" cellpadding="0" style="border-collapse:separate;margin:4px -6px 8px">
    ${filas.map(f => `<tr>${f.map(([e, v]) => _dato(e, v)).join('')}${'<td width="33%"></td>'.repeat(3 - f.length)}</tr>`).join('')}</table>`;
}

function _motivo(titulo, texto, color) {
  if (!texto) return '';
  return `<div style="margin:12px 0 4px;padding:12px 16px;background:#f8fafc;border-left:4px solid ${color};border-radius:4px">
    <div style="font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:#64748b">${_esc(titulo)}</div>
    <div style="font-size:14px;color:#0f172a;margin-top:4px;white-space:pre-wrap">${_esc(texto)}</div></div>`;
}

function _tabla(titulo, nota, filas, columnas, color) {
  if (!filas.length) return '';
  const th = c => `<th align="${c.der ? 'right' : 'left'}" style="padding:8px 10px;font-size:11px;letter-spacing:.05em;text-transform:uppercase;color:#475569;background:#f1f5f9;border-bottom:2px solid #e2e8f0">${_esc(c.t)}</th>`;
  const td = (c, f, i) => `<td align="${c.der ? 'right' : 'left'}" style="padding:8px 10px;font-size:13px;color:#0f172a;border-bottom:1px solid #eef2f7;background:${i % 2 ? '#fbfdff' : '#ffffff'};${c.der ? 'white-space:nowrap;font-variant-numeric:tabular-nums;' : ''}${c.nw ? 'white-space:nowrap;' : ''}">${_esc(c.v(f))}</td>`;
  return `<div style="margin:22px 0 8px">
    <div style="font-size:15px;font-weight:700;color:${color}">${_esc(titulo)} · ${_plural(filas.length, 'venta', 'ventas')} · ${_dinero(_suma(filas))}</div>
    ${nota ? `<div style="font-size:12px;color:#64748b;margin-top:2px">${_esc(nota)}</div>` : ''}</div>
  <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;border:1px solid #e2e8f0">
    <tr>${columnas.map(th).join('')}</tr>
    ${filas.map((f, i) => `<tr>${columnas.map(c => td(c, f, i)).join('')}</tr>`).join('')}
    <tr><td colspan="${columnas.length - 1}" align="right" style="padding:8px 10px;font-size:12px;font-weight:700;color:#475569;background:#f8fafc">Total</td>
      <td align="right" style="padding:8px 10px;font-size:13px;font-weight:700;color:#0f172a;background:#f8fafc;white-space:nowrap">${_dinero(_suma(filas))}</td></tr>
  </table>`;
}

function _plantilla({ tema, titulo, intro, cuerpo, formato = FORMATO_DEFAULT }) {
  const t = TEMAS[tema];
  return `<!DOCTYPE html><html lang="es"><body style="margin:0;padding:0;background:#f1f5f9">
<table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background:#f1f5f9;${FUENTE}"><tr><td align="center" style="padding:28px 12px">
  <table role="presentation" width="680" cellspacing="0" cellpadding="0" style="max-width:680px;width:100%;background:#ffffff;border-radius:10px;overflow:hidden;box-shadow:0 1px 3px rgba(15,23,42,.08);${FUENTE}">
    <tr><td style="background:${t.color};padding:20px 28px">
      <div style="font-size:12px;letter-spacing:.12em;text-transform:uppercase;color:rgba(255,255,255,.85)">${_esc(formato.encabezado)}</div>
      <div style="font-size:21px;font-weight:700;color:#ffffff;margin-top:4px">${_esc(titulo)}</div>
    </td></tr>
    <tr><td style="padding:22px 28px 8px">
      <div style="padding:12px 16px;background:${t.fondo};border-radius:6px;font-size:14px;line-height:1.5;color:#0f172a">${intro}</div>
      ${cuerpo}
    </td></tr>
    <tr><td style="padding:18px 28px 24px;font-size:11px;line-height:1.5;color:#94a3b8;border-top:1px solid #f1f5f9">
      ${_esc(formato.pie).replace(/\n/g, '<br>')}
    </td></tr>
  </table>
</td></tr></table></body></html>`;
}

const COL_QUITADA = [
  { t: 'Día', v: f => _fecha(f.dia), nw: true }, { t: 'Remisión', v: f => f.remision ?? '', nw: true }, { t: 'Factura', v: f => f.factura ?? '', nw: true },
  { t: 'Cobro', v: f => f.cobro ?? '', nw: true }, { t: 'Cliente', v: f => f.cliente ?? '' }, { t: 'Importe', v: f => _dinero(f.importe), der: true },
];
const COL_AGREGADA = [
  { t: 'Día de la venta', v: f => _fecha(f.dia), nw: true }, { t: 'Remisión', v: f => f.remision ?? '', nw: true }, { t: 'Cliente', v: f => f.cliente ?? '' },
  { t: 'Se retiró en', v: f => (f.fichaQuitaFolio != null ? `Ficha ${_folio(f.fichaQuitaFolio)}` : ''), nw: true },
  { t: 'Motivo al retirarla', v: f => f.motivo ?? '' }, { t: 'Importe', v: f => _dinero(f.importe), der: true },
];

/** Correo de ventas quitadas / agregadas al guardar una ficha; null si no hay nada que avisar. */
function armarCorreo({ config, ficha, usuario, quitados = [], agregados = [], motivoAgregar = null, nota = null }) {
  const q = config.notificarQuitar ? quitados : [];
  const a = config.notificarAgregar ? agregados : [];
  if (!config.correos?.length || (!q.length && !a.length)) return null;
  const folio = _folio(ficha.folio);
  const tema = q.length && a.length ? 'ajustes' : q.length ? 'quitar' : 'agregar';
  const acciones = [q.length ? `retiró ${_plural(q.length, 'venta', 'ventas')} (${_dinero(_suma(q))})` : null,
    a.length ? `agregó ${_plural(a.length, 'venta', 'ventas')} (${_dinero(_suma(a))})` : null].filter(Boolean);
  const formato = _formato(config.formato);
  const vars = _vars(ficha, usuario, acciones.join(' y '));
  const titulo = _llenar(formato.tituloModificada, vars);
  const intro = `<b>${_esc(usuario || 'Un usuario')}</b> ${_esc(acciones.join(' y '))} ${nota ? 'en' : 'al guardar'} la ficha de efectivo <b>${_esc(folio)}</b> de <b>${_esc(ficha.sucursal ?? '')}</b>.
    ${nota ? _esc(nota) : q.length ? 'Las ventas retiradas no suman en esta ficha y quedan disponibles para agregarse en otra.' : ''}`;
  const cuerpo = _resumen(ficha, usuario, _totales(ficha))
    + (q.length ? _tabla('Ventas retiradas', 'No se recibió su efectivo en la caja de esta ficha.', q, COL_QUITADA, TEMAS.quitar.color)
      + _motivo('Por qué se retiraron', q[0]?.motivo, TEMAS.quitar.color) : '')
    + (a.length ? _tabla('Ventas agregadas', 'Ventas retiradas de otras fichas que ahora suman en esta.', a, COL_AGREGADA, TEMAS.agregar.color)
      + _motivo('Por qué se agregaron', motivoAgregar || a[0]?.agregadaMotivo, TEMAS.agregar.color) : '');
  const subject = _llenar(formato.asuntoModificada, vars);
  return { to: config.correos, subject, html: _plantilla({ tema, titulo, intro, cuerpo, formato }) };
}

/** Avisa por correo lo quitado / agregado en una ficha. Nunca truena el guardado. */
async function notificarAjustes({ rfc, ficha, usuario, quitados = [], agregadosIds = [], motivoAgregar = null, nota = null }) {
  try {
    const config = await obtenerConfig();
    if (!config.correos.length) return false;
    let agregados = [];
    if (agregadosIds.length && config.notificarAgregar) {
      const VentaQuitada = require('./VentaQuitadaFicha.model');
      agregados = await VentaQuitada.find({ rfc, _id: { $in: agregadosIds } }).lean();
    }
    const correo = armarCorreo({ config, ficha, usuario, quitados, agregados, motivoAgregar, nota });
    if (!correo) return false;
    return await require('../../../shared/services/email.service').enviarCorreo(correo);
  } catch (err) {
    require('../../../shared/utils/logger').logger.warn(`[FichasAlertas] No se pudo avisar por correo: ${err.message}`);
    return false;
  }
}

/** Correo de ficha cancelada: el motivo y qué ventas se regresan; null si está apagado o sin correos. */
function armarCorreoCancelacion({ config, ficha, usuario, motivo, vuelvenASumar = [], regresanAPendientes = [], yaEnOtra = [] }) {
  if (!config.notificarCancelar || !config.correos?.length) return null;
  const folio = _folio(ficha.folio);
  const regresan = vuelvenASumar.length + regresanAPendientes.length;
  const intro = `<b>${_esc(usuario || 'Un usuario')}</b> canceló la ficha de efectivo <b>${_esc(folio)}</b> de <b>${_esc(ficha.sucursal ?? '')}</b>.
    ${regresan ? `Se ${regresan === 1 ? 'regresa 1 venta' : `regresan ${regresan} ventas`} a como estaban antes de esta ficha.` : 'La ficha no tenía ventas retiradas ni agregadas: no se regresa ninguna.'}`;
  const cuerpo = _resumen(ficha, usuario, _totales(ficha))
    + _motivo('Motivo de la cancelación', motivo, TEMAS.cancelar.color)
    + _tabla('Vuelven a sumar en su día', 'Se habían retirado en esta ficha; al cancelarla ya no están retiradas y entran otra vez en la ficha de su día.', vuelvenASumar, COL_QUITADA, TEMAS.quitar.color)
    + _tabla('Regresan a "Agregar"', 'Se habían agregado en esta ficha; vuelven a quedar pendientes para agregarse en otra.', regresanAPendientes, COL_AGREGADA, TEMAS.agregar.color)
    + _tabla('Siguen en otra ficha', 'Se retiraron en esta ficha pero ya se habían agregado en otra; ahí se quedan.',
      yaEnOtra.map(v => ({ ...v, fichaQuitaFolio: v.fichaAgregaFolio })), COL_AGREGADA.map(c => (c.t === 'Se retiró en' ? { ...c, t: 'Agregada en' } : c)), '#475569');
  const formato = _formato(config.formato);
  const vars = _vars(ficha, usuario, regresan ? `se ${regresan === 1 ? 'regresa 1 venta' : `regresan ${regresan} ventas`}` : 'sin ventas por regresar');
  const subject = _llenar(formato.asuntoCancelada, vars);
  return { to: config.correos, subject, html: _plantilla({ tema: 'cancelar', titulo: _llenar(formato.tituloCancelada, vars), intro, cuerpo, formato }) };
}

/** Avisa por correo la cancelación de una ficha. Nunca truena la cancelación. */
async function notificarCancelacion(datos) {
  try {
    const correo = armarCorreoCancelacion({ config: await obtenerConfig(), ...datos });
    if (!correo) return false;
    return await require('../../../shared/services/email.service').enviarCorreo(correo);
  } catch (err) {
    require('../../../shared/utils/logger').logger.warn(`[FichasAlertas] No se pudo avisar la cancelación por correo: ${err.message}`);
    return false;
  }
}

// ── Fuera de plazo (2026-12-17): bloqueo y desbloqueo de las fichas de una sucursal ──
const COL_FUERA_PLAZO = [
  { t: 'Día de la venta', v: f => _fecha(f.dia), nw: true }, { t: 'Remisión', v: f => f.remision ?? '', nw: true }, { t: 'Cliente', v: f => f.cliente ?? '' },
  { t: 'Se retiró en', v: f => (f.fichaQuitaFolio != null ? `Ficha ${_folio(f.fichaQuitaFolio)}` : ''), nw: true },
  { t: 'Días vencida', v: f => String(f.diasVencida ?? ''), nw: true },
  { t: 'Motivo al retirarla', v: f => f.motivo ?? '' }, { t: 'Importe', v: f => _dinero(f.importe), der: true },
];
const _hoy = () => _fecha(new Date(Date.now() - 6 * 3600000).toISOString().slice(0, 10));
const _resumenSucursal = (sucursal, usuario, ventas, extra = []) => {
  const datos = [['Sucursal', sucursal ?? '—'], ['Fecha', _hoy()], ['Usuario', usuario], ['Ventas', String(ventas.length)], ['Importe', _dinero(_suma(ventas))], ...extra];
  const filas = [];
  for (let i = 0; i < datos.length; i += 3) filas.push(datos.slice(i, i + 3));
  return `<table role="presentation" width="100%" cellspacing="6" cellpadding="0" style="border-collapse:separate;margin:4px -6px 8px">
    ${filas.map(f => `<tr>${f.map(([e, v]) => _dato(e, v)).join('')}${'<td width="33%"></td>'.repeat(3 - f.length)}</tr>`).join('')}</table>`;
};
const _accionesFP = ventas => `${_plural(ventas.length, 'venta fuera de plazo', 'ventas fuera de plazo')} (${_dinero(_suma(ventas))})`;

function armarCorreoBloqueo({ config, sucursal, ventas = [], desde = null }) {
  if (!config.notificarBloqueo || !config.correos?.length || !ventas.length) return null;
  const formato = _formato(config.formato);
  const vars = { folio: '', sucursal: sucursal ?? '', fecha: _hoy(), usuario: 'NUMO', acciones: _accionesFP(ventas), borrador: '', guardada: '' };
  const intro = `<b>${_esc(sucursal ?? 'La sucursal')}</b> ya no puede generar fichas de efectivo: tiene ${_esc(_plural(ventas.length, 'venta retirada', 'ventas retiradas'))}
    que no se ${ventas.length === 1 ? 'agregó' : 'agregaron'} a ninguna ficha dentro del plazo${desde ? ` (solo se pueden agregar las del ${_esc(_fecha(desde))} en adelante)` : ''}.
    Para desbloquearla, alguien con el permiso <b>Fuera de plazo</b> debe autorizarlas en Fichas de efectivo › Fuera de plazo, con el motivo por el que venció el plazo.`;
  const cuerpo = _resumenSucursal(sucursal, 'NUMO (automático)', ventas)
    + _tabla('Ventas fuera de plazo', 'Retiradas de una ficha y sin agregar a otra.', ventas, COL_FUERA_PLAZO, TEMAS.bloqueo.color);
  return { to: config.correos, subject: _llenar(formato.asuntoBloqueo, vars), html: _plantilla({ tema: 'bloqueo', titulo: _llenar(formato.tituloBloqueo, vars), intro, cuerpo, formato }) };
}

function armarCorreoDesbloqueo({ config, sucursal, ventas = [], motivo, usuario, siguenBloqueadas = 0, liberacion = null }) {
  if (!config.notificarDesbloqueo || !config.correos?.length || !ventas.length) return null;
  const formato = _formato(config.formato);
  const vars = { folio: '', sucursal: sucursal ?? '', fecha: _hoy(), usuario: usuario || '', acciones: `autorizó ${_accionesFP(ventas)}`, borrador: '', guardada: '' };
  const intro = `<b>${_esc(usuario || 'Un usuario')}</b> autorizó ${_esc(_plural(ventas.length, 'venta fuera de plazo', 'ventas fuera de plazo'))} de <b>${_esc(sucursal ?? '')}</b>.
    ${siguenBloqueadas ? `<b>La sucursal sigue bloqueada</b>: faltan ${_esc(_plural(siguenBloqueadas, 'venta', 'ventas'))} por autorizar.` : 'La sucursal ya puede generar fichas.'}
    ${liberacion
      ? `Se decidió <b>no agregarlas a ninguna ficha</b>: quedan liberadas con la autorización <b>${_esc(liberacion.numero)}</b>.`
      : 'Estas ventas se agregan obligatoriamente a la siguiente ficha que se guarde de la sucursal.'}`;
  const datosLib = liberacion ? _motivo(`Autorización ${liberacion.numero} · ${liberacion.destinoTexto ?? ''}`,
    `Responsable: ${liberacion.responsable ?? '—'}${liberacion.referencia ? ` · Referencia: ${liberacion.referencia}` : ''}\n${liberacion.explicacion ?? ''}`, TEMAS.desbloqueo.color) : '';
  const cuerpo = _resumenSucursal(sucursal, usuario || '—', ventas)
    + _motivo('Por qué venció el plazo', motivo, TEMAS.desbloqueo.color)
    + datosLib
    + (liberacion
      ? _tabla('Ventas liberadas', 'No se agregan a ninguna ficha.', ventas, COL_FUERA_PLAZO, TEMAS.desbloqueo.color)
      : _tabla('Ventas autorizadas', 'Van en la siguiente ficha de la sucursal.', ventas, COL_FUERA_PLAZO, TEMAS.desbloqueo.color));
  return { to: config.correos, subject: _llenar(formato.asuntoDesbloqueo, vars), html: _plantilla({ tema: 'desbloqueo', titulo: _llenar(formato.tituloDesbloqueo, vars), intro, cuerpo, formato }) };
}

async function _enviar(armar, datos, etiqueta) {
  try {
    const correo = armar({ config: await obtenerConfig(), ...datos });
    if (!correo) return false;
    return await require('../../../shared/services/email.service').enviarCorreo(correo);
  } catch (err) {
    require('../../../shared/utils/logger').logger.warn(`[FichasAlertas] No se pudo avisar ${etiqueta}: ${err.message}`);
    return false;
  }
}
const notificarBloqueo = datos => _enviar(armarCorreoBloqueo, datos, 'el bloqueo');
const notificarDesbloqueo = datos => _enviar(armarCorreoDesbloqueo, datos, 'el desbloqueo');

/** Correo de prueba a los correos guardados (o a los que se manden). */
async function enviarPrueba({ correos, formato: formatoPrueba = null } = {}, user) {
  await _soloAdmin(user);
  const config = await obtenerConfig();
  const lista = correos != null ? _limpiarCorreos(correos) : config.correos;
  if (!lista.length) throw new BadRequestError('No hay correos a los cuales enviar');
  const formato = _formato(formatoPrueba ?? config.formato);
  const ok = await require('../../../shared/services/email.service').enviarCorreo({
    to: lista, subject: formato.asuntoPrueba,
    html: _plantilla({ tema: 'ajustes', titulo: 'Correo de prueba', formato, intro: `Este correo confirma que <b>Alertas de efectivo</b> puede escribirte. Lo envió <b>${_esc(user?.nombre ?? user?.email ?? 'un administrador')}</b> desde la Central de configuración.`,
      cuerpo: '<p style="font-size:14px;line-height:1.6;color:#334155;margin:16px 0">A partir de ahora recibirás aquí los avisos que estén activos: ventas retiradas de una ficha, ventas agregadas, fichas canceladas y sucursales bloqueadas o desbloqueadas por ventas fuera de plazo. Cada aviso indica la ficha, la sucursal, el usuario, el motivo y el detalle de cada venta.</p>' }),
  });
  if (!ok) throw new BadRequestError('No se pudo enviar el correo (revisa la configuración de correo del servidor)');
  return { enviado: true, correos: lista };
}

/**
 * Vista previa (2026-12-17): cómo se verá el correo con el formato que se está editando, con datos de
 * ejemplo. tipo: 'modificada' | 'cancelada'. No envía nada.
 */
async function vistaPrevia({ tipo = 'modificada', formato = null } = {}, user) {
  await _soloAdmin(user);
  _limpiarFormato(formato);
  const config = { correos: ['ejemplo@tubosyconexiones.mx'], notificarQuitar: true, notificarAgregar: true, notificarCancelar: true, formato };
  const ficha = { folio: 12006, sucursal: 'CEDIS', fechaInicio: '2026-12-16', fechaFin: '2026-12-16', totales: { totalEntregar: 431901.02, ventaQuitada: 1626.97, ventaAgregada: 4096.33 } };
  const retiradas = [
    { dia: '2026-12-16', remision: 'A0-261202993', factura: 'A0-261210398', cobro: 'CPF-261203311', cliente: 'CLIENTE DE EJEMPLO SA DE CV', importe: 687.38, motivo: 'VENTAS SIN RECEPCIÓN DE EFECTIVO EN CAJA' },
    { dia: '2026-12-16', remision: 'A0-261202992', factura: 'A0-261210398', cobro: 'CPF-261203308', cliente: 'PUBLICO EN GENERAL', importe: 939.59, motivo: 'VENTAS SIN RECEPCIÓN DE EFECTIVO EN CAJA' },
  ];
  const agregadas = [{ dia: '2026-12-15', remision: 'A0-261202488', cliente: 'CONSTRUCTORA DE EJEMPLO', fichaQuitaFolio: 11998, motivo: 'EL CAJERO NO ENTREGÓ', importe: 4096.33 }];
  const usuario = user?.nombre ?? 'Usuario de ejemplo';
  const fp = retiradas.map((v, i) => ({ ...v, fichaQuitaFolio: 11890 + i, diasVencida: 3 + i }));
  if (tipo === 'bloqueo' || tipo === 'desbloqueo') {
    config.notificarBloqueo = true; config.notificarDesbloqueo = true;
    const c = tipo === 'bloqueo'
      ? armarCorreoBloqueo({ config, sucursal: 'CEDIS', ventas: fp, desde: '2026-11-17' })
      : armarCorreoDesbloqueo({ config, sucursal: 'CEDIS', ventas: fp, motivo: 'EL CAJERO ESTUVO DE INCAPACIDAD Y NO SE REVISÓ A TIEMPO', usuario });
    return { subject: c.subject, html: c.html };
  }
  const c = tipo === 'cancelada'
    ? armarCorreoCancelacion({ config, ficha, usuario, motivo: 'SE CAPTURÓ CON LA SUCURSAL EQUIVOCADA', vuelvenASumar: retiradas, regresanAPendientes: agregadas })
    : armarCorreo({ config, ficha, usuario, quitados: retiradas, agregados: agregadas, motivoAgregar: 'EL CAJERO ENTREGÓ EL EFECTIVO' });
  return { subject: c.subject, html: c.html };
}

module.exports = { armarCorreoBloqueo, armarCorreoDesbloqueo, notificarBloqueo, notificarDesbloqueo, vistaPrevia, FORMATO_DEFAULT, obtenerConfig, guardarConfig, diaMinimoAgregar, armarCorreo, armarCorreoCancelacion, notificarAjustes, notificarCancelacion, enviarPrueba, FichaAlertasConfig, DIAS_AGREGAR_DEFAULT };
