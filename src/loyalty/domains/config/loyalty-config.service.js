'use strict';

/**
 * domains/config/loyalty-config.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — dominio de configuración (PR3): % por nivel
 * (Bronce/Plata/Oro), catálogo de motivos de ajuste y flags de sucursal
 * (`participaLealtad`/`permiteCanjeLealtad`, columnas agregadas en PR1).
 *
 * Los % viven en `GlobalConfig` sección `lealtad` (D10): esta capa NO escribe
 * la tabla directo, delega en `global-config.service.setValue()`, que ya
 * resuelve auditoría (`ConfigAuditLog`), invalidación de caché y el emit
 * `config:updated` (consumido por el frontend vía `SocketService.configUpdated$`
 * filtrado a `sectionClave === 'lealtad'`, igual que `bank-corte-panel`).
 * Así Lealtad gana el refresh en vivo gratis, sin reimplementarlo acá.
 *
 * El gating por permiso (`loyalty:config` en vez del `config:manage` genérico)
 * es responsabilidad de la ruta (PR4) — este servicio no conoce permisos.
 */

const { Op } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');
const {
  LoyaltyAdjustmentReason, LoyaltyPromotion, CentroCosto,
  LoyaltyKoreConcepto, LoyaltyKoreFormaPago, LoyaltyKoreNivel,
  ConfigSection, GlobalConfig,
} = require('../../../shared/models/postgres');
const { BadRequestError, NotFoundError } = require('../../../shared/errors/AppError');
const globalConfigService = require('../../../shared/services/global-config.service');
const koreCatalogosClient = require('./loyalty-kore-catalogos.client');

const SECTION = 'lealtad';
const NIVELES = ['BRONCE', 'PLATA', 'ORO'];

// Máximo 2 decimales, mayor a 0 — validado sobre el STRING crudo (nunca sobre
// el Number ya parseado) para no heredar el mismo riesgo de IEEE-754 que
// `puntos.util.js#toCents` documenta para el resto del dominio.
const PORCENTAJE_RE = /^\d+(\.\d{1,2})?$/;

function _userLabel(user) {
  return {
    usuarioId:     user?.dbId != null ? String(user.dbId) : (user?._id != null ? String(user._id) : null),
    usuarioNombre: user?.nombre ?? null,
  };
}

function _capitalizar(nivel) {
  return nivel.charAt(0) + nivel.slice(1).toLowerCase();
}

/**
 * Validador genérico de % (0 < n <= 100, máx 2 decimales), reusado por el %
 * de nivel, el % de motivos de ajuste y el % de bono de promociones — misma
 * regla, distinta etiqueta en el mensaje de error.
 */
function _validarPorcentajeGenerico(valor, etiqueta) {
  const str = String(valor ?? '').trim();
  if (!PORCENTAJE_RE.test(str)) {
    throw new BadRequestError(`${etiqueta} debe ser un número mayor a 0, con máximo 2 decimales.`);
  }
  const n = Number(str);
  if (n <= 0 || n > 100) {
    throw new BadRequestError(`${etiqueta} debe ser mayor a 0 y menor o igual a 100.`);
  }
  return str;
}

function _validarPorcentaje(nivel, valor) {
  return _validarPorcentajeGenerico(valor, `El % de ${_capitalizar(nivel)}`);
}

/**
 * % vigente de cada nivel. `null` cuando el nivel aún no está configurado
 * (D11: nunca se asume 0 — la UI debe mostrarlo como "sin configurar").
 */
async function obtenerPorcentajes() {
  const resultado = {};
  for (const nivel of NIVELES) {
    // eslint-disable-next-line no-await-in-loop
    const valor = await globalConfigService.getValue(SECTION, `PORCENTAJE_${nivel}`).catch(() => null);
    resultado[_capitalizar(nivel)] = valor === null ? null : Number(valor);
  }
  return resultado;
}

/**
 * Guarda uno o más % de nivel. Payload parcial: solo escribe las llaves
 * presentes (`undefined` se omite, permitiendo editar un solo nivel a la vez
 * desde la UI). Valida ANTES de llamar a `setValue` — ninguna escritura
 * parcial queda a mitad si un valor es inválido.
 */
async function guardarPorcentajes({ Bronce, Plata, Oro } = {}, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const entradas = { BRONCE: Bronce, PLATA: Plata, ORO: Oro };

  const aEscribir = Object.entries(entradas).filter(([, valor]) => valor !== undefined);
  const validadas = aEscribir.map(([nivel, valor]) => [nivel, _validarPorcentaje(nivel, valor)]);

  const resultado = {};
  for (const [nivel, valorValidado] of validadas) {
    // eslint-disable-next-line no-await-in-loop
    await globalConfigService.setValue(SECTION, `PORCENTAJE_${nivel}`, valorValidado, {
      tipo: 'numero', usuarioId, usuarioNombre,
    });
    resultado[_capitalizar(nivel)] = Number(valorValidado);
  }
  return resultado;
}

/**
 * CONSULTA_CODIGO_MAX_MES (2026-11-09, pedido explícito del usuario) — blindaje adicional sobre
 * la consulta pública de puntos: tope de cuántos ciclos de código ("solicitar código" +
 * "confirmar código" exitoso) puede completar UNA tarjeta por mes calendario (zona
 * America/Mexico_City). Las vistas de sesión (extra sin código, cantidad configurable — ver
 * SESION_CONSULTA_USOS_MAX más abajo, loyalty-recovery.service.js)
 * NO cuentan aparte — son parte del mismo ciclo ya contado. Mismo mecanismo que
 * CONGELAMIENTO_MESES (`GlobalConfig` sección `lealtad`, `tipo:'numero'`), idéntico criterio
 * deshabilitado = sin configurar o en 0 (D11: nunca default inventado).
 */
function _validarConsultaCodigoMaxMes(valor) {
  if (valor === null || valor === undefined || valor === '') return 0;
  const n = Number(valor);
  if (!Number.isInteger(n) || n < 0) {
    throw new BadRequestError('El máximo de consultas con código por mes debe ser un número entero positivo (o 0/vacío para deshabilitar).');
  }
  return n;
}

/** `null` cuando no está configurado o está en 0 (sin límite) — nunca se asume un valor. */
async function obtenerConsultaCodigoMaxMes() {
  const valor = await globalConfigService.getValue(SECTION, 'CONSULTA_CODIGO_MAX_MES').catch(() => null);
  if (valor === null) return null;
  const n = Number(valor);
  return (Number.isInteger(n) && n > 0) ? n : null;
}

/** Guarda el máximo de consultas con código por mes. `max` null/undefined/0 deshabilita el límite
 *  (se persiste '0', nunca se borra la fila — mismo criterio que guardarCongelamientoMeses). */
async function guardarConsultaCodigoMaxMes(max, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const n = _validarConsultaCodigoMaxMes(max);
  await globalConfigService.setValue(SECTION, 'CONSULTA_CODIGO_MAX_MES', String(n), {
    tipo: 'numero', usuarioId, usuarioNombre,
  });
  return n > 0 ? n : null;
}

/**
 * SESION_CONSULTA_USOS_MAX (2026-11-20, pedido explícito del usuario) — cuántas vistas EXTRA
 * (sin pedir un código nuevo) puede hacer una tarjeta dentro de la sesión corta que abre
 * `confirmarCodigoConsulta` (ver loyalty-recovery.service.js, `verConsultaSesion`). Mismo
 * mecanismo que el resto (`GlobalConfig` sección `lealtad`, `tipo:'numero'`), pero con semántica
 * DELIBERADAMENTE DISTINTA a CONGELAMIENTO_MESES/CONSULTA_CODIGO_MAX_MES: acá vacío/sin
 * configurar usa el default histórico **3** (el valor que antes vivía hardcodeado como
 * `SESION_USOS_INICIALES`, para que una instalación sin tocar esta config no cambie de
 * comportamiento), y **0 significa DESHABILITADO de verdad** (cada consulta exige un código
 * nuevo) — nunca "ilimitado", a diferencia de la convención 0/vacío=sin-límite del resto de esta
 * pantalla: "ilimitado" rompería el propósito de blindaje OTP de la sesión corta.
 */
const SESION_CONSULTA_USOS_MAX_DEFAULT = 3;

function _validarSesionConsultaUsosMax(valor) {
  if (valor === null || valor === undefined || valor === '') {
    throw new BadRequestError('El límite de consultas sin código es requerido: un número entero mayor o igual a 0 (0 deshabilita las vistas extra).');
  }
  const n = Number(valor);
  if (!Number.isInteger(n) || n < 0) {
    throw new BadRequestError('El límite de consultas sin código debe ser un número entero mayor o igual a 0 (0 deshabilita las vistas extra).');
  }
  return n;
}

/** Entero configurado, o el default (3) si nunca se guardó nada o el valor guardado es inválido
 *  (defensivo, mismo criterio que obtenerCanjeCodigoVigenciaMin). Nunca null: a diferencia de
 *  CONGELAMIENTO_MESES/CONSULTA_CODIGO_MAX_MES, acá 0 es un valor real (deshabilitado), no la
 *  señal de "sin configurar". */
async function obtenerSesionConsultaUsosMax() {
  const valor = await globalConfigService.getValue(SECTION, 'SESION_CONSULTA_USOS_MAX').catch(() => null);
  if (valor === null) return SESION_CONSULTA_USOS_MAX_DEFAULT;
  const n = Number(valor);
  return (Number.isInteger(n) && n >= 0) ? n : SESION_CONSULTA_USOS_MAX_DEFAULT;
}

/** Guarda el límite de consultas sin código. A diferencia de guardarCongelamientoMeses/
 *  guardarConsultaCodigoMaxMes, acá NO admite null/undefined/vacío (no hay "deshabilitar
 *  guardando vacío" — 0 ya es un valor explícito real con ese significado). */
async function guardarSesionConsultaUsosMax(max, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const n = _validarSesionConsultaUsosMax(max);
  await globalConfigService.setValue(SECTION, 'SESION_CONSULTA_USOS_MAX', String(n), {
    tipo: 'numero', usuarioId, usuarioNombre,
  });
  return n;
}

/**
 * CANJE_CODIGO_VIGENCIA_MIN (2026-11-13, pedido explícito del usuario) — cuántos minutos dura
 * vigente el código de un solo uso que Numo genera y manda al cliente para autorizar un canje de
 * puntos en una venta de Kore (ver `loyalty-kore-canje.service.js`). Mismo mecanismo que
 * CONGELAMIENTO_MESES/CONSULTA_CODIGO_MAX_MES (`GlobalConfig` sección `lealtad`, `tipo:'numero'`),
 * pero a diferencia de esos dos, acá NO hay un significado especial en 0 — la vigencia siempre
 * tiene que ser un número positivo real (nunca "deshabilitado"), con **default 5** si todavía no
 * se configuró nada (pedido explícito del usuario, no D11: acá sí hace falta un default usable
 * desde el primer canje, no se puede dejar sin vigencia).
 */
function _validarCanjeCodigoVigenciaMin(valor) {
  const n = Number(valor);
  if (!Number.isInteger(n) || n <= 0) {
    throw new BadRequestError('La vigencia del código de canje debe ser un número entero mayor a 0 (minutos).');
  }
  return n;
}

const CANJE_CODIGO_VIGENCIA_MIN_DEFAULT = 5;

/** Minutos de vigencia vigentes — default 5 si nunca se configuró explícitamente. */
async function obtenerCanjeCodigoVigenciaMin() {
  const valor = await globalConfigService.getValue(SECTION, 'CANJE_CODIGO_VIGENCIA_MIN').catch(() => null);
  if (valor === null) return CANJE_CODIGO_VIGENCIA_MIN_DEFAULT;
  const n = Number(valor);
  return (Number.isInteger(n) && n > 0) ? n : CANJE_CODIGO_VIGENCIA_MIN_DEFAULT;
}

/** Guarda la vigencia (minutos). No admite 0/vacío — mismo criterio de _validarCanjeCodigoVigenciaMin. */
async function guardarCanjeCodigoVigenciaMin(minutos, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const n = _validarCanjeCodigoVigenciaMin(minutos);
  await globalConfigService.setValue(SECTION, 'CANJE_CODIGO_VIGENCIA_MIN', String(n), {
    tipo: 'numero', usuarioId, usuarioNombre,
  });
  return n;
}

/**
 * PERMITIR_SALDO_NEGATIVO_CANJE (2026-11-20, pedido explícito del usuario, PROVISIONAL) — decisión
 * de negocio consumida por `loyalty-kore-venta.service.js#_procesarUnAbonoNuevo`: si un abono de
 * Kore pide descontar más puntos de los que tiene la tarjeta, por default (`false`, sin tocar
 * esta config) se sigue bloqueando exactamente como hoy (`BadRequestError`). Si se activa
 * (`true`), el abono se aplica igual (el saldo queda negativo) con una advertencia en la
 * respuesta — reemplaza el CHECK `loyalty_cards_saldo_no_negativo` de Postgres (D4, eliminado a
 * propósito, ver migración en shared/models/postgres/index.js): el control pasa a ser 100% de la
 * app. Mismo mecanismo que el resto (`GlobalConfig` sección `lealtad`), pero `tipo:'booleano'`
 * (ya contemplado en el STRING(20) de `GlobalConfig.tipo`, aunque ninguna otra config de este
 * proyecto lo usaba todavía) en vez de `'numero'`. Fuera de alcance: `loyalty-ledger.service.js`
 * (canje/ajuste manual de staff) sigue bloqueando saldo negativo siempre, esta config no lo toca.
 */
function _validarPermitirSaldoNegativoCanje(valor) {
  if (typeof valor === 'boolean') return valor;
  if (valor === 'true') return true;
  if (valor === 'false') return false;
  throw new BadRequestError('permitirSaldoNegativoCanje debe ser true o false.');
}

/** `false` (bloquea saldo negativo, comportamiento de siempre) si nunca se configuró nada. */
async function obtenerPermitirSaldoNegativoCanje() {
  const valor = await globalConfigService.getValue(SECTION, 'PERMITIR_SALDO_NEGATIVO_CANJE').catch(() => null);
  return valor === 'true';
}

async function guardarPermitirSaldoNegativoCanje(valor, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const habilitado = _validarPermitirSaldoNegativoCanje(valor);
  await globalConfigService.setValue(SECTION, 'PERMITIR_SALDO_NEGATIVO_CANJE', String(habilitado), {
    tipo: 'booleano', usuarioId, usuarioNombre,
  });
  return habilitado;
}

/**
 * ENVÍO DE CÓDIGO OTP (2026-11-23, pedido explícito del usuario) — config-driven del canal de
 * envío que consume `loyalty/shared/otp-envio.adapter.js` (reemplaza la simulación inline que
 * antes vivía hardcodeada en `loyalty-recovery.service.js#solicitarCodigo`). Mismo mecanismo que
 * el resto (`GlobalConfig` sección `lealtad`, `tipo:'texto'`); las credenciales de WhatsApp
 * (Phone Number ID, token, App Secret) son `esSecreto:true` (mismo criterio que `bancos.TOKEN`).
 *
 * `OTP_ENVIO_MODO` ('simulado' | 'real', default 'simulado') y `OTP_ENVIO_PROVEEDOR` (hoy solo
 * 'whatsapp' es una implementación real) son el único acoplamiento entre el adapter y esta config
 * — el usuario de Meta (developers.facebook.com) todavía está tramitando el alta (Phone Number ID/
 * token pendientes), así que el default 'simulado' preserva el comportamiento actual (código
 * logueado/`codigoDev`) sin requerir cargar nada.
 */
const OTP_ENVIO_MODOS = ['simulado', 'real'];
const OTP_ENVIO_MODO_DEFAULT = 'simulado';
const OTP_ENVIO_PROVEEDOR_DEFAULT = 'whatsapp';
const OTP_WHATSAPP_TEMPLATE_NOMBRE_DEFAULT = 'verificacion_codigo';
const OTP_WHATSAPP_TEMPLATE_IDIOMA_DEFAULT = 'es_MX';

function _validarOtpEnvioModo(valor) {
  const str = String(valor ?? '').trim().toLowerCase();
  if (!OTP_ENVIO_MODOS.includes(str)) {
    throw new BadRequestError(`El modo de envío de código debe ser uno de: ${OTP_ENVIO_MODOS.join(', ')}.`);
  }
  return str;
}

/** 'simulado' si nunca se configuró (D11-like: el único modo real soportado hoy requiere
 *  credenciales que todavía no existen) — nunca lanza. */
async function obtenerOtpEnvioModo() {
  const valor = await globalConfigService.getValue(SECTION, 'OTP_ENVIO_MODO').catch(() => null);
  return valor && OTP_ENVIO_MODOS.includes(valor) ? valor : OTP_ENVIO_MODO_DEFAULT;
}

async function guardarOtpEnvioModo(modo, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const valido = _validarOtpEnvioModo(modo);
  await globalConfigService.setValue(SECTION, 'OTP_ENVIO_MODO', valido, {
    tipo: 'texto', usuarioId, usuarioNombre,
  });
  return valido;
}

/** 'whatsapp' si nunca se configuró — hoy es el único proveedor real soportado por el adapter
 *  (ver `PROVEEDORES` en otp-envio.adapter.js), pero esta config existe desde ya para que un
 *  cambio de canal futuro no requiera tocar código, solo esta clave. */
async function obtenerOtpEnvioProveedor() {
  const valor = await globalConfigService.getValue(SECTION, 'OTP_ENVIO_PROVEEDOR').catch(() => null);
  return valor ? String(valor).trim() : OTP_ENVIO_PROVEEDOR_DEFAULT;
}

async function guardarOtpEnvioProveedor(proveedor, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const str = String(proveedor ?? '').trim();
  if (!str) {
    throw new BadRequestError('proveedor es requerido.');
  }
  await globalConfigService.setValue(SECTION, 'OTP_ENVIO_PROVEEDOR', str, {
    tipo: 'texto', usuarioId, usuarioNombre,
  });
  return str;
}

/**
 * Credenciales/ajustes del proveedor WhatsApp Business Cloud API — todas opcionales hoy (el
 * usuario todavía está tramitando el alta en Meta): cualquier campo no configurado vuelve `null`
 * (o su default, para los dos campos de plantilla), nunca lanza. `token`/`appSecret` son
 * `esSecreto:true` — nunca quedan en texto plano en `global_configs.valor` ni en el valor
 * anterior/nuevo del audit log (`ConfigAuditLog`, ver `global-config.service.js#setValue`).
 * `wabaId` se guarda por completitud (uno de los 4 datos que el usuario está esperando de Meta)
 * aunque el adapter hoy no lo necesita para enviar mensajes (solo Phone Number ID + token).
 */
async function obtenerOtpWhatsappConfig() {
  const claves = [
    'OTP_WHATSAPP_PHONE_NUMBER_ID', 'OTP_WHATSAPP_WABA_ID', 'OTP_WHATSAPP_TOKEN',
    'OTP_WHATSAPP_APP_SECRET', 'OTP_WHATSAPP_TEMPLATE_NOMBRE', 'OTP_WHATSAPP_TEMPLATE_IDIOMA',
    'OTP_WHATSAPP_WEBHOOK_VERIFY_TOKEN',
  ];
  const [phoneNumberId, wabaId, token, appSecret, templateNombre, templateIdioma, webhookVerifyToken] = await Promise.all(
    claves.map((clave) => globalConfigService.getValue(SECTION, clave).catch(() => null)),
  );
  return {
    phoneNumberId: phoneNumberId || null,
    wabaId: wabaId || null,
    token: token || null,
    appSecret: appSecret || null,
    templateNombre: templateNombre || OTP_WHATSAPP_TEMPLATE_NOMBRE_DEFAULT,
    templateIdioma: templateIdioma || OTP_WHATSAPP_TEMPLATE_IDIOMA_DEFAULT,
    // Webhook de estado de entrega de Meta (2026-11-30, ver loyalty-whatsapp-webhook.routes.js) —
    // valor elegido por Numo (no por Meta) para el handshake GET `hub.verify_token`. `esSecreto:true`
    // mismo criterio que token/appSecret: no tiene valor filtrarlo en un GET/audit log.
    webhookVerifyToken: webhookVerifyToken || null,
  };
}

/** Patch parcial — mismo criterio que `editarReason`/`editarPromocion`: solo escribe las llaves
 *  presentes (`undefined` se omite), para poder cargar un dato a la vez a medida que Meta los
 *  vaya liberando (ej. hoy solo Phone Number ID, después el token, etc.). */
async function guardarOtpWhatsappConfig({
  phoneNumberId, wabaId, token, appSecret, templateNombre, templateIdioma, webhookVerifyToken,
} = {}, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const base = { usuarioId, usuarioNombre };

  if (phoneNumberId !== undefined) {
    await globalConfigService.setValue(SECTION, 'OTP_WHATSAPP_PHONE_NUMBER_ID', String(phoneNumberId ?? '').trim(), { tipo: 'texto', ...base });
  }
  if (wabaId !== undefined) {
    await globalConfigService.setValue(SECTION, 'OTP_WHATSAPP_WABA_ID', String(wabaId ?? '').trim(), { tipo: 'texto', ...base });
  }
  if (token !== undefined) {
    await globalConfigService.setValue(SECTION, 'OTP_WHATSAPP_TOKEN', String(token ?? '').trim(), { tipo: 'texto', esSecreto: true, ...base });
  }
  if (appSecret !== undefined) {
    await globalConfigService.setValue(SECTION, 'OTP_WHATSAPP_APP_SECRET', String(appSecret ?? '').trim(), { tipo: 'texto', esSecreto: true, ...base });
  }
  if (templateNombre !== undefined) {
    await globalConfigService.setValue(SECTION, 'OTP_WHATSAPP_TEMPLATE_NOMBRE', String(templateNombre ?? '').trim(), { tipo: 'texto', ...base });
  }
  if (templateIdioma !== undefined) {
    await globalConfigService.setValue(SECTION, 'OTP_WHATSAPP_TEMPLATE_IDIOMA', String(templateIdioma ?? '').trim(), { tipo: 'texto', ...base });
  }
  if (webhookVerifyToken !== undefined) {
    await globalConfigService.setValue(SECTION, 'OTP_WHATSAPP_WEBHOOK_VERIFY_TOKEN', String(webhookVerifyToken ?? '').trim(), { tipo: 'texto', esSecreto: true, ...base });
  }

  return obtenerOtpWhatsappConfig();
}

/**
 * BACKOFF de regeneración del código OTP de la consulta pública (2026-12-02, pedido explícito del
 * usuario — "lo podemos hacer incrementable? para poder controlar los tiempos a mi gusto").
 * Consumido por `loyalty-recovery.service.js#solicitarCodigo`: cada vez que una tarjeta pide un
 * código NUEVO (regenera), debe esperar un tiempo creciente — paso2/3/4 son la 2da/3ra/4ta
 * solicitud consecutiva, paso5 es el tope para la 5ta en adelante. `resetHoras` es la ventana tras
 * la cual, sin ninguna solicitud nueva, la racha se cuenta de nuevo desde 0.
 *
 * 5 config keys separadas (`GlobalConfig` sección `lealtad`, `tipo:'numero'` cada una) en vez de
 * una sola `tipo:'lista'` (como ESPECIALIDADES) — un campo numérico simple por paso encaja con la
 * grilla de esta pantalla sin tener que armar un editor de progresión a medida, y cada paso puede
 * ajustarse independiente del resto. Defaults = los valores que vivían hardcodeados antes de
 * hacerse configurable (30s/2min/10min/30min, reset 24h) — una instalación que nunca toque esta
 * config no cambia de comportamiento.
 */
const BACKOFF_REGENERACION_DEFAULTS = Object.freeze({
  paso2Seg: 30, paso3Seg: 2 * 60, paso4Seg: 10 * 60, paso5Seg: 30 * 60, resetHoras: 24,
});

function _validarBackoffEntero(valor, etiqueta) {
  const n = Number(valor);
  if (!Number.isInteger(n) || n < 0) {
    throw new BadRequestError(`${etiqueta} debe ser un número entero mayor o igual a 0.`);
  }
  return n;
}

async function obtenerBackoffRegeneracionConfig() {
  const claves = [
    'BACKOFF_REGENERACION_PASO2_SEG', 'BACKOFF_REGENERACION_PASO3_SEG',
    'BACKOFF_REGENERACION_PASO4_SEG', 'BACKOFF_REGENERACION_PASO5_SEG',
    'BACKOFF_REGENERACION_RESET_HORAS',
  ];
  const [paso2, paso3, paso4, paso5, reset] = await Promise.all(
    claves.map((clave) => globalConfigService.getValue(SECTION, clave).catch(() => null)),
  );
  // Defensivo (mismo criterio que obtenerSesionConsultaUsosMax): valor guardado inválido cae al
  // default en vez de propagar NaN — nunca debería pasar (guardarBackoffRegeneracionConfig valida
  // antes de persistir), pero un dato corrupto no debe tumbar solicitarCodigo.
  const num = (valor, def) => {
    const n = Number(valor);
    return (valor !== null && Number.isInteger(n) && n >= 0) ? n : def;
  };
  return {
    paso2Seg:   num(paso2, BACKOFF_REGENERACION_DEFAULTS.paso2Seg),
    paso3Seg:   num(paso3, BACKOFF_REGENERACION_DEFAULTS.paso3Seg),
    paso4Seg:   num(paso4, BACKOFF_REGENERACION_DEFAULTS.paso4Seg),
    paso5Seg:   num(paso5, BACKOFF_REGENERACION_DEFAULTS.paso5Seg),
    resetHoras: num(reset, BACKOFF_REGENERACION_DEFAULTS.resetHoras),
  };
}

/** Los 5 campos SIEMPRE viajan juntos (a diferencia de guardarOtpWhatsappConfig, acá no hay
 *  secretos ni patch parcial) — el frontend precarga los 5 desde el GET antes de permitir
 *  guardar. Sin validación cruzada entre pasos (ej. que paso3 >= paso2): mismo criterio que el
 *  resto de esta pantalla, se confía en que el admin configure números con sentido. */
async function guardarBackoffRegeneracionConfig(valores, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const paso2Seg   = _validarBackoffEntero(valores?.paso2Seg,   'La espera del 2do intento');
  const paso3Seg   = _validarBackoffEntero(valores?.paso3Seg,   'La espera del 3er intento');
  const paso4Seg   = _validarBackoffEntero(valores?.paso4Seg,   'La espera del 4to intento');
  const paso5Seg   = _validarBackoffEntero(valores?.paso5Seg,   'La espera tope (5to intento en adelante)');
  const resetHoras = _validarBackoffEntero(valores?.resetHoras, 'La ventana de reinicio');

  const base = { usuarioId, usuarioNombre, tipo: 'numero' };
  await Promise.all([
    globalConfigService.setValue(SECTION, 'BACKOFF_REGENERACION_PASO2_SEG', String(paso2Seg), base),
    globalConfigService.setValue(SECTION, 'BACKOFF_REGENERACION_PASO3_SEG', String(paso3Seg), base),
    globalConfigService.setValue(SECTION, 'BACKOFF_REGENERACION_PASO4_SEG', String(paso4Seg), base),
    globalConfigService.setValue(SECTION, 'BACKOFF_REGENERACION_PASO5_SEG', String(paso5Seg), base),
    globalConfigService.setValue(SECTION, 'BACKOFF_REGENERACION_RESET_HORAS', String(resetHoras), base),
  ]);
  return { paso2Seg, paso3Seg, paso4Seg, paso5Seg, resetHoras };
}

/**
 * ESPECIALIDADES (2026-10-23) — catálogo de referencia para altas futuras de clientes, vive en
 * `GlobalConfig` sección `lealtad` (mismo mecanismo que los %), `tipo:'lista'` (JSON array de
 * strings). Se gestiona DESDE acá (loyalty:config/loyalty:read), nunca desde el `config:manage`
 * genérico — fusión de UI pedida explícitamente por el usuario para no tener dos pantallas
 * "Lealtad" distintas (ver config-admin.component.ts, que filtra la sección 'lealtad' del riel
 * genérico). El valor del CSV de import NO se valida contra este catálogo (es informativo).
 */
async function obtenerEspecialidades() {
  const valor = await globalConfigService.getValue(SECTION, 'ESPECIALIDADES').catch(() => '[]');
  try {
    const parsed = JSON.parse(valor || '[]');
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

/** Reemplaza el catálogo completo (mismo criterio que el editor de chips de Configuraciones
 *  Globales: cada add/quitar manda la lista entera, no un delta). Limpia vacíos/duplicados. */
async function guardarEspecialidades(lista, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const limpia = Array.isArray(lista)
    ? [...new Set(lista.map((v) => String(v ?? '').trim()).filter(Boolean))]
    : [];
  await globalConfigService.setValue(SECTION, 'ESPECIALIDADES', JSON.stringify(limpia), {
    tipo: 'lista', usuarioId, usuarioNombre,
  });
  return limpia;
}

/**
 * FOTO_CLIENTE_FOLDER_ID (2026-10-29) — Folder ID de Drive consumido por
 * `drive-loyalty-foto.service.js#folderId()`. Mismo mecanismo que los % y
 * ESPECIALIDADES (`GlobalConfig` sección `lealtad`), `tipo: 'texto'` (igual
 * que FICHAS_IMAGEN_FOLDER_ID en `seed-global-config-banks.js`) porque es un
 * string simple, no una lista. Gestionado DESDE acá (loyalty:config/
 * loyalty:read) en vez del `config:manage` genérico, mismo criterio que
 * ESPECIALIDADES arriba — la sección 'lealtad' está oculta del riel genérico
 * de Configuraciones Globales a propósito (ver config-admin.component.ts).
 */
async function obtenerFotoFolderId() {
  const valor = await globalConfigService.getValue(SECTION, 'FOTO_CLIENTE_FOLDER_ID').catch(() => null);
  return valor === null ? '' : String(valor).trim();
}

/** Puede quedar vacío ("no configurado") — `drive-loyalty-foto.service.js#folderId()` ya rechaza
 *  explícito si al momento de subir una foto el valor sigue vacío. Acá no se valida formato de
 *  Drive ID: el admin puede pegar la URL completa y recortarla después, no hay forma confiable de
 *  distinguir un ID válido de uno inventado sin llamar a la API de Drive. */
async function guardarFotoFolderId(valor, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const limpio = String(valor ?? '').trim();
  await globalConfigService.setValue(SECTION, 'FOTO_CLIENTE_FOLDER_ID', limpio, {
    tipo: 'texto', usuarioId, usuarioNombre,
  });
  return limpio;
}

/**
 * COMPROBANTE DE PAGO DE COMISIONES (2026-12-03, pedido explícito del usuario) — datos
 * configurables del comprobante PDF que arma `pago-comisiones-comprobante.pdf.js`: RFC/teléfono/
 * fax/correo de la empresa (antes hardcodeados en el renderer) y los nombres de "Elaboró"/
 * "Autoriza" (2026-12-03, pedido explícito del usuario: "debe vivir en Configuración de Tuberos"
 * — NO son overridables por operación, son la única fuente de verdad). Mismo mecanismo que el
 * resto de esta pantalla (`GlobalConfig` sección 'lealtad', D11: nunca se inventa un valor —
 * vacío si nunca se configuró, el renderer ya tolera '—'/blanco).
 *
 * NO hay un "Recibe (default)" acá (2026-12-04, pedido explícito del usuario: lo sacamos) — ese
 * campo no tiene sentido como default de empresa, "quien recibe" es siempre el cliente de la
 * operación puntual. El modal (`pago-comisiones-modal.component.ts`) lo bloquea al nombre real de
 * la tarjeta elegida, sin pasar por config.
 *
 * Caché de GlobalConfig (ver global-config.service.js): es un Map en memoria POR PROCESO. Este
 * proyecto corre clusterizado en producción (ver src/cluster.js, CLUSTER_WORKERS) — un cambio
 * guardado en un worker no se refleja en los demás hasta que reinicien. Deuda ya conocida y
 * aceptada en otros consumidores de GlobalConfig (ver memoria del proyecto); no se resuelve acá.
 */
const COMPROBANTE_COMISIONES_CLAVES = {
  rfc:      'COMPROBANTE_COMISION_RFC',
  telefono: 'COMPROBANTE_COMISION_TELEFONO',
  fax:      'COMPROBANTE_COMISION_FAX',
  correo:   'COMPROBANTE_COMISION_CORREO',
  elabora:  'COMPROBANTE_COMISION_ELABORA',
  autoriza: 'COMPROBANTE_COMISION_AUTORIZA',
};

/** Todos los valores, '' si nunca se configuró uno (nunca null — el renderer/modal esperan string). */
async function obtenerComprobanteComisionesConfig() {
  const entradas = await Promise.all(
    Object.entries(COMPROBANTE_COMISIONES_CLAVES).map(async ([campo, clave]) => {
      const valor = await globalConfigService.getValue(SECTION, clave).catch(() => null);
      return [campo, valor ?? ''];
    }),
  );
  return Object.fromEntries(entradas);
}

/** Patch parcial — mismo criterio que guardarOtpWhatsappConfig: solo escribe las llaves presentes. */
async function guardarComprobanteComisionesConfig(valores = {}, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const base = { usuarioId, usuarioNombre, tipo: 'texto' };

  for (const [campo, clave] of Object.entries(COMPROBANTE_COMISIONES_CLAVES)) {
    if (valores[campo] === undefined) continue;
    // eslint-disable-next-line no-await-in-loop -- 7 claves como mucho, secuencial sin problema.
    await globalConfigService.setValue(SECTION, clave, String(valores[campo] ?? '').trim(), base);
  }
  return obtenerComprobanteComisionesConfig();
}

/**
 * Bonificación de "Pago de comisiones" (2026-12-24, pedido explícito del usuario): el cajero
 * elige, al momento de pagar, entre dos combinaciones fijas de % efectivo/puntos sobre el
 * subtotal de la venta -- nunca un valor intermedio. Mismo mecanismo que el resto de esta
 * pantalla (`GlobalConfig` sección `lealtad`, `tipo:'numero'`), con default histórico (Opción A
 * 8%/2%, Opción B 4%/1% -- los valores que antes vivían hardcodeados en
 * `loyalty-ledger.service.js`) si nunca se configuró nada, mismo criterio que
 * SESION_CONSULTA_USOS_MAX: una instalación que no toca esta config no cambia de comportamiento.
 */
const COMISION_BONIFICACION_CLAVES = {
  opcionAEfectivo: 'COMISION_BONIFICACION_A_EFECTIVO',
  opcionAPuntos:   'COMISION_BONIFICACION_A_PUNTOS',
  opcionBEfectivo: 'COMISION_BONIFICACION_B_EFECTIVO',
  opcionBPuntos:   'COMISION_BONIFICACION_B_PUNTOS',
};
const COMISION_BONIFICACION_DEFAULTS = {
  opcionAEfectivo: 8, opcionAPuntos: 2, opcionBEfectivo: 4, opcionBPuntos: 1,
};

/** Los 4 %, con el default histórico si nunca se configuró uno (nunca null). */
async function obtenerComisionBonificacionConfig() {
  const entradas = await Promise.all(
    Object.entries(COMISION_BONIFICACION_CLAVES).map(async ([campo, clave]) => {
      const valor = await globalConfigService.getValue(SECTION, clave).catch(() => null);
      return [campo, valor === null ? COMISION_BONIFICACION_DEFAULTS[campo] : Number(valor)];
    }),
  );
  return Object.fromEntries(entradas);
}

/** Patch parcial (mismo criterio que guardarComprobanteComisionesConfig) -- valida ANTES de
 *  escribir ninguna clave, misma regla de % que el resto de Configuración de Tuberos
 *  (`_validarPorcentajeGenerico`: 0 < n <= 100, máx 2 decimales). */
async function guardarComisionBonificacionConfig(valores = {}, user) {
  const { usuarioId, usuarioNombre } = _userLabel(user);
  const aEscribir = Object.entries(COMISION_BONIFICACION_CLAVES).filter(([campo]) => valores[campo] !== undefined);
  const validadas = aEscribir.map(([campo, clave]) => [
    clave, _validarPorcentajeGenerico(valores[campo], 'El % de bonificación de comisiones'),
  ]);

  for (const [clave, valorValidado] of validadas) {
    // eslint-disable-next-line no-await-in-loop -- 4 claves como mucho, secuencial sin problema.
    await globalConfigService.setValue(SECTION, clave, valorValidado, { tipo: 'numero', usuarioId, usuarioNombre });
  }
  return obtenerComisionBonificacionConfig();
}

/**
 * Historial de cambios de UN valor de configuración de Lealtad (% por nivel,
 * ESPECIALIDADES, FOTO_CLIENTE_FOLDER_ID — cualquier `clave` de la sección
 * `lealtad`). El audit log YA existe para cada guardado (`ConfigAuditLog`, ver
 * `global-config.service.js#setValue`) — acá solo se resuelve `sectionClave +
 * clave` a la fila `GlobalConfig` (mismo criterio que `setValue` usa
 * internamente para encontrar/crear esa fila) y se delega el armado del
 * historial a `listAuditLog(configId)` TAL CUAL, sin duplicar su lógica.
 *
 * Gateada por `loyalty:config` en la ruta (PR4/8) — nunca por el `config:manage`
 * genérico, mismo criterio que el resto de esta pantalla (D10).
 *
 * Si la clave nunca se guardó (no existe fila todavía en `GlobalConfig`), no
 * hay nada que auditar: se devuelve `[]` en vez de tirar error (ej. un admin
 * nuevo abre "Ver historial" de FOTO_CLIENTE_FOLDER_ID antes de haberlo
 * configurado nunca).
 */
async function obtenerHistorial(clave) {
  const section = await ConfigSection.findOne({ where: { clave: SECTION } });
  if (!section) return [];

  const config = await GlobalConfig.findOne({ where: { sectionId: section.id, clave } });
  if (!config) return [];

  return globalConfigService.listAuditLog(config.id);
}

const CATEGORIAS_REASON = ['ajuste', 'bonificacion'];

function _validarCategoria(categoria) {
  if (!CATEGORIAS_REASON.includes(categoria)) {
    throw new BadRequestError(`categoria debe ser una de: ${CATEGORIAS_REASON.join(', ')}.`);
  }
  return categoria;
}

/**
 * Catálogo de motivos de ajuste. `soloActivos` es lo que debe consumir el
 * selector de un AJUSTE nuevo (un motivo desactivado no es seleccionable);
 * sin el flag trae todo, para la pantalla de administración del catálogo
 * (donde también se ven/reactivan los inactivos).
 *
 * `categoria` (split 2026-11-03, pedido explícito del usuario): filtra entre
 * "Motivos de ajuste" y "Catálogo de bonificaciones" — mismo catálogo físico
 * (ver LoyaltyAdjustmentReason.js), la UI pide cada sección por separado.
 * Sin el filtro trae ambas categorías juntas (ej. el selector de un AJUSTE
 * nuevo en movimiento-modal, que puede usar un motivo de cualquiera de las dos).
 */
async function listarReasons({ soloActivos = false, categoria } = {}) {
  const where = soloActivos ? { activo: true } : {};
  if (categoria !== undefined) where.categoria = _validarCategoria(categoria);
  return LoyaltyAdjustmentReason.findAll({ where, order: [['nombre', 'ASC']] });
}

// Entero, cualquier signo, distinto de 0 — null/undefined es válido aparte (modo manual).
function _validarPuntosFijos(valor) {
  const n = Number(valor);
  if (!Number.isInteger(n) || n === 0) {
    throw new BadRequestError('Puntos fijos debe ser un número entero distinto de 0 (o dejarse vacío para modo manual).');
  }
  return n;
}

/**
 * `puntosFijos` (rediseño 2026-10-23, reemplaza `signoPermitido`/`porcentaje`): si viene
 * definido (puede ser negativo), un AJUSTE con este motivo aplica EXACTAMENTE ese valor — ver
 * loyalty-ledger.service.js#registrarAjuste. Si no, el motivo queda en modo manual (quien aplica
 * el ajuste escribe los puntos a mano, cualquier signo).
 *
 * `categoria` (split 2026-11-03) es REQUERIDA — columna NOT NULL en `loyalty_adjustment_reasons`
 * (ver migración en shared/models/postgres/index.js). La UI nunca deja elegirla en el formulario:
 * cada sección de lealtad-config.component.ts la manda fija según en cuál está parado el usuario.
 */
async function crearReason({ clave, nombre, puntosFijos, categoria } = {}) {
  const nombreTrim = String(nombre ?? '').trim();
  if (!nombreTrim) {
    throw new BadRequestError('nombre es requerido.');
  }
  const categoriaValidada = _validarCategoria(categoria);

  const puntosFijosValidado = (puntosFijos === undefined || puntosFijos === null)
    ? null
    : _validarPuntosFijos(puntosFijos);

  return LoyaltyAdjustmentReason.create({
    clave, nombre: nombreTrim, activo: true, puntosFijos: puntosFijosValidado, categoria: categoriaValidada,
  });
}

/**
 * Edita un motivo existente. Desactivar (`activo:false`) SOLO cambia el flag
 * — nunca se borra la fila, porque `loyalty_points_ledger.reasonId` sigue
 * referenciándola en entradas históricas (requisito del spec: "Historical
 * entries keep their original reason").
 */
async function editarReason(id, { nombre, activo, puntosFijos, categoria } = {}) {
  const reason = await LoyaltyAdjustmentReason.findByPk(id);
  if (!reason) throw new NotFoundError('Motivo de ajuste');

  // `puntosFijos: null` explícito es válido (vuelve el motivo manual) — se distingue de
  // `undefined` (campo no tocado).
  let puntosFijosValidado;
  if (puntosFijos !== undefined) {
    puntosFijosValidado = puntosFijos === null ? null : _validarPuntosFijos(puntosFijos);
  }

  // `categoria` (split 2026-11-03): opcional en edición (undefined = no tocar) — la UI nunca la
  // manda (una sección no mueve un motivo a la otra), pero el servicio la soporta por completitud
  // del contrato CRUD, validada igual que en crearReason si viene presente.
  const categoriaValidada = categoria !== undefined ? _validarCategoria(categoria) : undefined;

  const cambios = {};
  if (nombre !== undefined) cambios.nombre = nombre;
  if (activo !== undefined) cambios.activo = activo;
  if (puntosFijos !== undefined) cambios.puntosFijos = puntosFijosValidado;
  if (categoria !== undefined) cambios.categoria = categoriaValidada;

  await reason.update(cambios);
  return reason;
}

/**
 * Sucursales con sus dos flags de lealtad, para la pantalla de configuración.
 *
 * `serieFacturacion` (2026-10-19, pedido explícito del usuario): se expone para mostrar
 * "Sucursal → CEDIS (A0)" en la UI — no se usa todavía para ninguna regla de Lealtad, pero el
 * dato ya existe en `centros_costo` (serie de facturación real de esa sucursal en Kore) y es
 * valioso tenerlo visible de cara a una regla futura (ver centros-costo.service.js#mapaPorSerie).
 */
async function listarSucursales() {
  return CentroCosto.findAll({
    attributes: ['id', 'clave', 'sucursal', 'isActive', 'participaLealtad', 'permiteCanjeLealtad', 'serieFacturacion'],
    order: [['sucursal', 'ASC']],
  });
}

/**
 * Actualiza los flags de lealtad de UNA sucursal, independientemente
 * (`participaLealtad` controla acumulación, `permiteCanjeLealtad` controla
 * canje — cualquier combinación es válida). Deliberadamente NO pasa por
 * `centros-costo.service.js#update`: esa ruta está gateada por
 * `account-plan:write` y su whitelist de campos no incluye estos dos flags
 * (D12) — acá se escriben solo si vienen explícitos en el payload.
 */
async function actualizarSucursal(id, { participaLealtad, permiteCanjeLealtad } = {}) {
  const centro = await CentroCosto.findByPk(id);
  if (!centro) throw new NotFoundError('Centro de costo');

  const cambios = {};
  if (participaLealtad !== undefined) cambios.participaLealtad = !!participaLealtad;
  if (permiteCanjeLealtad !== undefined) cambios.permiteCanjeLealtad = !!permiteCanjeLealtad;

  await centro.update(cambios);
  return centro;
}

/**
 * Catálogo de promociones (bono extra sobre la acumulación normal, por
 * periodo — ej. "Buen Fin"). `soloActivas` sigue el mismo criterio que
 * `listarReasons`: la pantalla de administración trae todo (incluye
 * inactivas, para histórico); un selector operativo solo las activas.
 */
async function listarPromociones({ soloActivas = false } = {}) {
  const where = soloActivas ? { activa: true } : {};
  return LoyaltyPromotion.findAll({ where, order: [['fechaInicio', 'DESC']] });
}

function _validarRangoFechas(fechaInicio, fechaFin) {
  const inicio = new Date(fechaInicio);
  const fin = new Date(fechaFin);
  if (Number.isNaN(inicio.getTime()) || Number.isNaN(fin.getTime())) {
    throw new BadRequestError('fechaInicio/fechaFin deben ser fechas válidas.');
  }
  if (fin < inicio) {
    throw new BadRequestError('fechaFin debe ser mayor o igual a fechaInicio.');
  }
}

async function crearPromocion({ nombre, fechaInicio, fechaFin, porcentajeBono } = {}) {
  const nombreTrim = String(nombre ?? '').trim();
  if (!nombreTrim) {
    throw new BadRequestError('nombre es requerido.');
  }
  _validarRangoFechas(fechaInicio, fechaFin);
  const porcentajeValidado = _validarPorcentajeGenerico(porcentajeBono, 'El % de bono de la promoción');

  return LoyaltyPromotion.create({
    nombre: nombreTrim, fechaInicio, fechaFin, porcentajeBono: porcentajeValidado, activa: true,
  });
}

/**
 * Edita una promoción existente. Patch parcial igual que `editarReason`: solo
 * pisa los campos presentes. Si solo cambia fechaInicio O fechaFin (no
 * ambas), el rango resultante se valida contra el valor YA GUARDADO del otro
 * campo (nunca asumir que ambos vienen juntos en el payload).
 */
async function editarPromocion(id, { nombre, fechaInicio, fechaFin, porcentajeBono, activa } = {}) {
  const promocion = await LoyaltyPromotion.findByPk(id);
  if (!promocion) throw new NotFoundError('Promoción');

  const cambios = {};

  if (nombre !== undefined) {
    const nombreTrim = String(nombre ?? '').trim();
    if (!nombreTrim) throw new BadRequestError('nombre es requerido.');
    cambios.nombre = nombreTrim;
  }

  if (porcentajeBono !== undefined) {
    cambios.porcentajeBono = _validarPorcentajeGenerico(porcentajeBono, 'El % de bono de la promoción');
  }

  if (fechaInicio !== undefined || fechaFin !== undefined) {
    const inicioResultante = fechaInicio !== undefined ? fechaInicio : promocion.fechaInicio;
    const finResultante = fechaFin !== undefined ? fechaFin : promocion.fechaFin;
    _validarRangoFechas(inicioResultante, finResultante);
    if (fechaInicio !== undefined) cambios.fechaInicio = fechaInicio;
    if (fechaFin !== undefined) cambios.fechaFin = fechaFin;
  }

  if (activa !== undefined) cambios.activa = !!activa;

  await promocion.update(cambios);
  return promocion;
}

/**
 * Promoción vigente en `fecha` (default: ahora), la de mayor
 * `porcentajeBono` si hay dos solapadas (confirmado con el usuario: gana la
 * mayor). `null` si ninguna aplica. Comparación por DÍA (fechaInicio/fechaFin
 * son DATEONLY) — se normaliza `fecha` a 'YYYY-MM-DD' en hora de México, NO
 * `toISOString()` (UTC): un server en UTC desfasaría hasta 6h el día real en
 * México, prendiendo o cortando la promo antes/después de lo esperado — mismo
 * bug de huso horario ya visto y corregido en erp-modal/Kore.
 */
function _hoyMexico(fecha) {
  return new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/Mexico_City', day: '2-digit', month: '2-digit', year: 'numeric',
  }).format(fecha instanceof Date ? fecha : new Date(fecha));
}

async function obtenerPromocionVigente(fecha = new Date()) {
  const fechaStr = _hoyMexico(fecha);
  return LoyaltyPromotion.findOne({
    where: {
      activa:      true,
      fechaInicio: { [Op.lte]: fechaStr },
      fechaFin:    { [Op.gte]: fechaStr },
    },
    order: [['porcentajeBono', 'DESC']],
  });
}

/**
 * CATÁLOGOS DE KORE (2026-10-26) — conceptos (tipos de venta) y formas de
 * pago, espejados para configurar manualmente qué ventas acumulan puntos (el
 * webhook Kore→Numo que los va a consumir todavía NO existe, es un tema
 * aparte). Decisión confirmada con el usuario: `acumulaPuntos`/`esPuntos` son
 * SIEMPRE manuales — un sync nunca los pisa, solo trae nombre/abreviatura/tipo
 * (conceptos) o los hints informativos de Kore (formas de pago).
 */

/** Upsert por `koreId`: solo toca nombre/abreviatura/tipo en los existentes,
 *  nunca `acumulaPuntos`. Marca `activo:false` en lo que ya no vino de Kore. */
async function sincronizarConceptosKore() {
  const conceptosKore = await koreCatalogosClient.obtenerConceptosKore();
  const idsVistos = new Set();
  let nuevos = 0;
  let actualizados = 0;

  for (const c of conceptosKore) {
    const koreId = String(c.Id ?? '').trim();
    if (!koreId) continue;
    idsVistos.add(koreId);

    const datos = {
      nombre:       String(c.Nombre ?? '').trim(),
      abreviatura:  c.Abreviatura ?? null,
      tipo:         c.Tipo ?? null,
      activo:       true,
    };

    // eslint-disable-next-line no-await-in-loop -- universo chico (catálogo de conceptos de Kore,
    // decenas de filas), secuencial sin problema, mismo criterio que correrMatchKore.
    const [fila, creada] = await LoyaltyKoreConcepto.findOrCreate({
      where:    { koreId },
      defaults: { koreId, ...datos, acumulaPuntos: false },
    });
    if (creada) {
      nuevos += 1;
    } else {
      // eslint-disable-next-line no-await-in-loop
      await fila.update(datos);
      actualizados += 1;
    }
  }

  const existentes = await LoyaltyKoreConcepto.findAll({ where: { activo: true } });
  const aDesactivar = existentes.filter(f => !idsVistos.has(f.koreId));
  for (const f of aDesactivar) {
    // eslint-disable-next-line no-await-in-loop
    await f.update({ activo: false });
  }

  return { nuevos, actualizados, desactivados: aDesactivar.length };
}

/** Mismo criterio que sincronizarConceptosKore, pero además refresca los
 *  hints informativos de Kore (koreAcumulaPuntosHint/koreEsPuntosHint) en
 *  cada sync — esos sí se pisan siempre, nunca son la config real. */
async function sincronizarFormasPagoKore() {
  const formasPagoKore = await koreCatalogosClient.obtenerFormasPagoKore();
  const idsVistos = new Set();
  let nuevos = 0;
  let actualizados = 0;

  for (const f of formasPagoKore) {
    const koreId = String(f.ID ?? '').trim();
    if (!koreId) continue;
    idsVistos.add(koreId);

    const datos = {
      nombre:                 String(f.Nombre ?? '').trim(),
      koreAcumulaPuntosHint:  !!f.AcumulaPuntosTuberos,
      koreEsPuntosHint:       !!f.EsPuntos,
      activo:                 true,
    };

    // eslint-disable-next-line no-await-in-loop -- universo chico, mismo criterio de arriba.
    const [fila, creada] = await LoyaltyKoreFormaPago.findOrCreate({
      where:    { koreId },
      defaults: { koreId, ...datos, acumulaPuntos: false, esPuntos: false },
    });
    if (creada) {
      nuevos += 1;
    } else {
      // eslint-disable-next-line no-await-in-loop
      await fila.update(datos);
      actualizados += 1;
    }
  }

  const existentes = await LoyaltyKoreFormaPago.findAll({ where: { activo: true } });
  const aDesactivar = existentes.filter(f => !idsVistos.has(f.koreId));
  for (const f of aDesactivar) {
    // eslint-disable-next-line no-await-in-loop
    await f.update({ activo: false });
  }

  return { nuevos, actualizados, desactivados: aDesactivar.length };
}

async function listarConceptosKore({ soloActivos = false } = {}) {
  const where = soloActivos ? { activo: true } : {};
  return LoyaltyKoreConcepto.findAll({ where, order: [['nombre', 'ASC']] });
}

async function listarFormasPagoKore({ soloActivos = false } = {}) {
  const where = soloActivos ? { activo: true } : {};
  return LoyaltyKoreFormaPago.findAll({ where, order: [['nombre', 'ASC']] });
}

async function actualizarConceptoKore(id, { acumulaPuntos } = {}) {
  const fila = await LoyaltyKoreConcepto.findByPk(id);
  if (!fila) throw new NotFoundError('Concepto de Kore');
  if (acumulaPuntos !== undefined) await fila.update({ acumulaPuntos: !!acumulaPuntos });
  return fila;
}

/** Si `esPuntos:true`, primero limpia cualquier OTRA fila que ya lo tuviera —
 *  invariante "como mucho una forma de pago Puntos a la vez", manejada acá de
 *  forma explícita (en vez de dejar que el índice único parcial tire un error
 *  de constraint poco legible). */
async function actualizarFormaPagoKore(id, { acumulaPuntos, esPuntos } = {}) {
  const fila = await LoyaltyKoreFormaPago.findByPk(id);
  if (!fila) throw new NotFoundError('Forma de pago de Kore');

  await sequelize.transaction(async (t) => {
    if (esPuntos === true) {
      await LoyaltyKoreFormaPago.update(
        { esPuntos: false },
        { where: { esPuntos: true, id: { [Op.ne]: fila.id } }, transaction: t },
      );
    }
    const cambios = {};
    if (acumulaPuntos !== undefined) cambios.acumulaPuntos = !!acumulaPuntos;
    if (esPuntos !== undefined) cambios.esPuntos = !!esPuntos;
    await fila.update(cambios, { transaction: t });
  });

  return fila;
}

/**
 * CATÁLOGO DE NIVELES DE KORE (2026-11-06, pedido explícito del usuario) — a diferencia de
 * conceptos/formas de pago, acá `porcentaje` SÍ es autoritativo de Kore: Numo ya no configura
 * ningún % propio (reemplaza PORCENTAJE_BRONCE/PLATA/ORO de GlobalConfig como fuente viva — esas
 * claves quedan sin UI de edición desde esta pantalla, pero el mecanismo de GlobalConfig en sí no
 * se tocó, por si algo más lo sigue leyendo). `esInicial` es la ÚNICA columna manual de Numo.
 *
 * Bootstrap transicional (ver seed-lealtad.js): existen filas con `koreId:null` para Bronce/Plata/
 * Oro hasta que el primer sync/webhook real de Kore llegue. `_buscarOAdoptarNivelKore` busca
 * primero por `koreId` real; si no aparece, busca por `nombre` entre las filas transicionales
 * (`koreId IS NULL`) y la ADOPTA (le asigna el koreId real) en vez de crear una duplicada.
 */
async function _buscarOAdoptarNivelKore({ koreId, nombre }) {
  let fila = await LoyaltyKoreNivel.findOne({ where: { koreId } });
  if (!fila && nombre) {
    fila = await LoyaltyKoreNivel.findOne({ where: { koreId: null, nombre } });
  }
  return fila;
}

/** Upsert por `koreId` (con adopción de fila transicional por nombre, ver arriba). `porcentaje` SÍ
 *  se pisa en cada sync (a diferencia de `acumulaPuntos` en conceptos/formas de pago) porque acá
 *  es la fuente real, no un hint. `esInicial` nunca se toca por un sync. Marca `activo:false` en
 *  lo que ya no vino de Kore — las filas transicionales (`koreId` todavía null) se excluyen de esa
 *  desactivación, nunca se apagan solas por no aparecer en una corrida puntual.
 *
 *  Claves tolerantes a 2 casings (2026-11-17, bug real encontrado contra el endpoint real de Kore
 *  `/configuracion/puntos_numo/categorias`): el contrato original asumía PascalCase (`Id`/`Nombre`/
 *  `Porcentaje`, igual que conceptos/formas de pago), pero este endpoint entrega camelCase
 *  (`id`/`nombre`/`porcentajePuntos`) — sin el fallback, `koreId` quedaba '' para toda fila real y
 *  el `continue` de abajo las descartaba todas en silencio. */
async function sincronizarNivelesKore() {
  const nivelesKore = await koreCatalogosClient.obtenerNivelesKore();
  const idsVistos = new Set();
  let nuevos = 0;
  let actualizados = 0;

  for (const n of nivelesKore) {
    const koreId = String(n.Id ?? n.ID ?? n.id ?? '').trim();
    if (!koreId) continue;
    idsVistos.add(koreId);

    const porcentaje = n.Porcentaje ?? n.porcentajePuntos ?? n.porcentaje;
    const datos = {
      koreId,
      nombre:     String(n.Nombre ?? n.nombre ?? '').trim(),
      porcentaje: porcentaje != null && porcentaje !== '' ? Number(porcentaje) : null,
      color:      n.Color ?? n.color ?? null,
      activo:     true,
    };

    // eslint-disable-next-line no-await-in-loop -- universo chico (catálogo de niveles de Kore,
    // un puñado de filas), mismo criterio secuencial que los otros 2 sync de este archivo.
    const fila = await _buscarOAdoptarNivelKore({ koreId, nombre: datos.nombre });
    if (!fila) {
      // eslint-disable-next-line no-await-in-loop
      await LoyaltyKoreNivel.create({ ...datos, esInicial: false });
      nuevos += 1;
    } else {
      // eslint-disable-next-line no-await-in-loop
      await fila.update(datos); // adopta el koreId real si la fila era transicional
      actualizados += 1;
    }
  }

  const existentes = await LoyaltyKoreNivel.findAll({ where: { activo: true } });
  const aDesactivar = existentes.filter(f => f.koreId && !idsVistos.has(f.koreId));
  for (const f of aDesactivar) {
    // eslint-disable-next-line no-await-in-loop
    await f.update({ activo: false });
  }

  return { nuevos, actualizados, desactivados: aDesactivar.length };
}

async function listarNivelesKore({ soloActivos = false } = {}) {
  const where = soloActivos ? { activo: true } : {};
  return LoyaltyKoreNivel.findAll({ where, order: [['porcentaje', 'ASC']] });
}

/** % de acumulación real de un nivel — fuente única `LoyaltyKoreNivel.porcentaje` (autoritativo de
 *  Kore, ya no `GlobalConfig.lealtad.PORCENTAJE_<NIVEL>`). Devuelve `null` si el nivel no existe,
 *  está inactivo, o no tiene `porcentaje` configurado — nunca lanza, el caller decide qué hacer
 *  (bloquear con un mensaje, registrar un proceso fallido, etc.). Reusada por
 *  `loyalty-ledger.service.js#registrarAcumulacion` (flujo manual, bloqueante) y
 *  `loyalty-kore-venta.service.js` (webhook: metadata informativa siempre, y cálculo de respaldo
 *  cuando Kore no manda `puntosAbonados`) para no duplicar la fuente de verdad. */
async function obtenerPorcentajeNivel(nombre) {
  if (!nombre) return null;
  const fila = await LoyaltyKoreNivel.findOne({ where: { nombre, activo: true } });
  if (!fila || fila.porcentaje == null) return null;
  return Number(fila.porcentaje);
}

/** Posición de un nivel dentro del catálogo activo, ordenado por `porcentaje` ascendente
 *  (2026-12-02, pedido explícito del usuario) — reemplaza comparar `nombre` a texto plano (ej.
 *  `=== 'Oro'`/`'Plata'`) en la consulta pública, que se rompía en silencio apenas Kore renombraba
 *  o agregaba un nivel (Kore es dueño del catálogo, ver docstring de LoyaltyKoreNivel.js).
 *  `rango` es 1-based (1 = el de menor `porcentaje`); `total` es la cantidad de niveles activos.
 *  Devuelve `null` si el nombre no existe entre los activos (tarjeta con un nivel desactivado/
 *  huérfano) — el caller decide el fallback. Reusa `listarNivelesKore` (misma fuente que ya usa el
 *  grid de "Niveles de Kore" en Configuración de Tuberos) en vez de duplicar el ORDER BY. */
async function obtenerRangoNivel(nombre) {
  if (!nombre) return null;
  const niveles = await listarNivelesKore({ soloActivos: true });
  const indice = niveles.findIndex(n => n.nombre === nombre);
  if (indice === -1) return null;
  return { rango: indice + 1, total: niveles.length };
}

/** Único campo editable por Numo. `esInicial:true` limpia cualquier otra fila que ya lo tuviera —
 *  mismo criterio explícito que `esPuntos` en actualizarFormaPagoKore (en vez de dejar que el
 *  índice único parcial tire un error de constraint poco legible). */
async function actualizarNivelKore(id, { esInicial } = {}) {
  const fila = await LoyaltyKoreNivel.findByPk(id);
  if (!fila) throw new NotFoundError('Nivel de Kore');
  if (esInicial === undefined) return fila;

  await sequelize.transaction(async (t) => {
    if (esInicial === true) {
      await LoyaltyKoreNivel.update(
        { esInicial: false },
        { where: { esInicial: true, id: { [Op.ne]: fila.id } }, transaction: t },
      );
    }
    await fila.update({ esInicial: !!esInicial }, { transaction: t });
  });

  return fila;
}

module.exports = {
  obtenerPorcentajes,
  guardarPorcentajes,
  obtenerConsultaCodigoMaxMes,
  guardarConsultaCodigoMaxMes,
  obtenerSesionConsultaUsosMax,
  guardarSesionConsultaUsosMax,
  obtenerBackoffRegeneracionConfig,
  guardarBackoffRegeneracionConfig,
  obtenerCanjeCodigoVigenciaMin,
  guardarCanjeCodigoVigenciaMin,
  obtenerPermitirSaldoNegativoCanje,
  guardarPermitirSaldoNegativoCanje,
  obtenerOtpEnvioModo,
  guardarOtpEnvioModo,
  obtenerOtpEnvioProveedor,
  guardarOtpEnvioProveedor,
  obtenerOtpWhatsappConfig,
  guardarOtpWhatsappConfig,
  obtenerEspecialidades,
  guardarEspecialidades,
  obtenerFotoFolderId,
  guardarFotoFolderId,
  obtenerComprobanteComisionesConfig,
  guardarComisionBonificacionConfig,
  obtenerComisionBonificacionConfig,
  guardarComprobanteComisionesConfig,
  obtenerHistorial,
  listarReasons,
  crearReason,
  editarReason,
  listarSucursales,
  actualizarSucursal,
  listarPromociones,
  crearPromocion,
  editarPromocion,
  obtenerPromocionVigente,
  sincronizarConceptosKore,
  sincronizarFormasPagoKore,
  listarConceptosKore,
  listarFormasPagoKore,
  actualizarConceptoKore,
  actualizarFormaPagoKore,
  sincronizarNivelesKore,
  listarNivelesKore,
  actualizarNivelKore,
  obtenerPorcentajeNivel,
  obtenerRangoNivel,
  // Reexportada (prefijo `_`, mismo criterio que loyalty-ledger.service.js#_resolverCentroCostoPorSerieFolio)
  // para que loyalty-kore-nivel.service.js (webhook) reuse la MISMA lógica de adopción de fila
  // transicional que el sync, sin duplicarla.
  _buscarOAdoptarNivelKore,
};
