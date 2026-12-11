'use strict';

/**
 * domains/public/loyalty-recovery.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — código de verificación en 2 pasos para la consulta
 * pública de puntos (cliente final, sin sesión). Mismo threat model que
 * loyalty-public.service.js (D6-D8, Threat Matrix): toda falla debe ser
 * indistinguible desde afuera, con igualación de tiempo e intentos limitados.
 *
 * Paso 1 (`solicitarCodigo`): dado un teléfono, genera y persiste (hasheado) un
 * código de 6 dígitos con vencimiento de 10 min. Nunca revela si el teléfono
 * existe o no — misma respuesta genérica en ambos casos (anti-enumeración,
 * igual que consultaPublica nunca distingue "teléfono desconocido" de "NIP
 * incorrecto"). El envío del código (2026-11-23, ver
 * `loyalty/shared/otp-envio.adapter.js`) es 100% config-driven (Configuraciones
 * Globales, sección `lealtad` — `obtenerOtpEnvioModo`/`obtenerOtpEnvioProveedor`
 * en loyalty-config.service.js): modo 'simulado' (default hoy, mientras el
 * usuario termina de dar de alta WhatsApp Business Cloud API en Meta) o 'real'
 * (WhatsApp, plantilla Authentication). El adapter nunca lanza — una falla del
 * proveedor nunca debe romper este flujo. Fuera de producción, el código sigue
 * viajando en la respuesta bajo `codigoDev` para poder probar el flujo
 * completo sin depender de que el envío real haya funcionado.
 *
 * Paso 2 (`confirmarCodigoConsulta`, 2026-10-26 — reemplazo del NIP estático en
 * la ruta pública de consulta de puntos, ver memoria
 * project_lealtad_consulta_publica_otp): valida el código (factorizado en
 * `_validarCodigo`) y, si es correcto, devuelve el mismo payload mínimo que
 * `loyalty-public.service.js#consultaPublica` (nombre, nivel, saldoPuntos). El
 * código es de un solo uso: se consume solo si el intento tiene éxito
 * completo. El NIP estático de la tarjeta no se toca acá — sigue existiendo
 * para uso interno de staff (revelar/cambiar NIP en tarjeta-detail).
 *
 * El flujo "recuperar NIP olvidado" que originalmente vivía en este archivo
 * (`confirmarCodigo`, ruta pública `/recuperacion/confirmar`) se eliminó
 * 2026-10-26: quedó huérfano una vez que el NIP dejó de ser necesario para
 * cualquier acción de cara al cliente final.
 *
 * Auditoría (2026-10-26, ver LoyaltySecurityEvent.js): cada intento (éxito o
 * fallo) de los dos pasos se registra en una tabla append-only vía
 * `_registrarEvento`, llamada desde `_logFallo` y desde los dos caminos de
 * éxito. Complementa — no reemplaza — el log de Winston existente: permite
 * investigar patrones de abuso por teléfono o IP a través del tiempo, algo
 * que el log rotativo y los contadores de `LoyaltyCard` (que se pisan) no
 * permiten. Fire-and-forget: un fallo al escribir el evento nunca rompe el
 * flujo de negocio real.
 *
 * Sesión corta post-código (2026-11-09, pedido explícito del usuario): al
 * confirmar el código OTP se emite un token de sesión (`consultaSesionTokenHash`
 * en LoyaltyCard, alta entropía — ver generarSesionToken/nip.util.js, NO es el
 * código OTP ni se compara con bcrypt) que permite "ver de nuevo" el saldo
 * (`verConsultaSesion`) hasta un número configurable de veces más SIN pedir un
 * código nuevo (`SESION_CONSULTA_USOS_MAX`, 2026-11-20, ver
 * loyalty-config.service.js — default 3 si nunca se configuró, 0 deshabilita
 * las vistas extra de verdad) — la vista que ya se muestra al confirmar el
 * código no cuenta contra ese número (1 vista por código + N por sesión,
 * confirmado con el usuario). Al agotarse los usos, SOLO se bloquean más
 * vistas (`consultaSesionUsosRestantes` queda en 0) — el token y su
 * vencimiento NO se tocan (fix 2026-12-08, bug real en producción: limpiar la
 * sesión entera también tumbaba `guardarEmailConsulta`/
 * `guardarFechaNacimientoConsulta`/`guardarFotoConsulta`, que NUNCA debieron
 * depender de los usos de vista — ver `_validarSesion`/`requiereUso` más
 * abajo). La misma sesión habilita `guardarEmailConsulta` (dejar un correo de
 * contacto futuro) — eso NO consume un uso ni toca
 * `ultimaConsultaAt`/`totalConsultas`, no es "ver el saldo", y sigue
 * funcionando con los usos en 0 mientras no haya pasado la ventana de tiempo.
 *
 * Reingreso transparente (2026-11-09, pedido explícito del usuario): el frontend NO expone
 * ningún botón "ver de nuevo" — en su lugar, persiste el token en el dispositivo (localStorage) y,
 * si el cliente sale y vuelve a tipear el MISMO teléfono, reintenta `verConsultaSesion` antes de
 * pedir un código nuevo. Transparente a este archivo: desde acá es indistinguible de cualquier
 * otra llamada a `verConsultaSesion`.
 *
 * Historial de email (2026-11-09, solo interno/staff en tarjeta-detail — la consulta pública
 * NUNCA lo muestra): cada cambio de `emailContacto` vía `guardarEmailConsulta` se audita con
 * `registrarCambioTarjeta` (mismo mecanismo que teléfono/nombre/activa, ver
 * loyalty-card-audit.service.js), con `origen: 'cliente'` nuevo (antes solo 'numo'/'kore').
 *
 * Límite mensual de consultas CON CÓDIGO (2026-11-09, pedido explícito del usuario, blindaje
 * adicional): tope configurable (`CONSULTA_CODIGO_MAX_MES`, ver loyalty-config.service.js) de
 * cuántos ciclos de código completos (`solicitarCodigo` + `confirmarCodigoConsulta` exitoso) puede
 * hacer UNA tarjeta por mes calendario (zona America/Mexico_City) — las vistas de sesión (número
 * configurable, ver `SESION_CONSULTA_USOS_MAX` arriba) NO cuentan aparte, son parte del mismo
 * ciclo. Preserva el threat model al 100%: si el límite ya se
 * alcanzó, `solicitarCodigo` simplemente NO genera un código real (deja `recuperacionCodigoHash`
 * intacto) pero devuelve el MISMO mensaje genérico de siempre — ningún campo, status ni timing
 * distinto hacia afuera. `confirmarCodigoConsulta` no necesita ningún chequeo nuevo: sin código
 * real generado, cualquier intento de confirmación falla solo en `_validarCodigo` por "sin código
 * vigente", el mismo error de siempre.
 *
 * Tarjeta inactiva (2026-12-02, pedido explícito del usuario — rompe el threat model A PROPÓSITO,
 * decisión confirmada): a diferencia de TODO lo demás en este archivo, `confirmarCodigoConsulta` y
 * `_validarSesion` SÍ distinguen una tarjeta inactiva (`TarjetaInactivaError`, mensaje "acude a tu
 * sucursal más cercana") del resto de las fallas. Solo ocurre DESPUÉS de que el cliente ya probó
 * que controla el teléfono (código OTP correcto o token de sesión válido) — a esa altura revelar
 * "está inactiva" ya no sirve para enumerar teléfonos que no se controlan.
 *
 * Backoff incremental al REGENERAR el código (2026-12-02, pedido explícito del usuario — mismo
 * criterio de romper el threat model a propósito, con una diferencia importante: esto SÍ es
 * sondeable sin haber recibido nunca un código real, ver `solicitarCodigo`): pedir un código nuevo
 * repetidas veces exige esperar cada vez más (0 → 30s → 2min → 10min → 30min, tope), contador que
 * se reinicia solo tras 24h sin solicitudes (`recuperacionSolicitudesContador`/
 * `recuperacionUltimaSolicitudEn` en LoyaltyCard.js). Cierra de paso un bug real preexistente:
 * regenerar un código borraba `recuperacionBloqueadaHasta` (el lockout por ADIVINAR mal el código),
 * un bypass trivial del lockout que ahora queda mucho más caro de explotar.
 */

const { LoyaltyCard, LoyaltySecurityEvent, LoyaltyWhatsappDeliveryStatus } = require('../../../shared/models/postgres');
const { UnprocessableError } = require('../../../shared/errors/AppError');
const {
  generarCodigoRecuperacion, hashCodigo, compararCodigo, DUMMY_CODIGO_HASH,
  MAX_INTENTOS_FALLIDOS, LOCKOUT_MS,
  generarSesionToken, hashSesionToken, compararSesionToken, DUMMY_SESION_TOKEN_HASH,
} = require('../../shared/nip.util');
const { logger } = require('../../../shared/utils/logger');
// Envío del código OTP (2026-11-23) — ver docstring del archivo y otp-envio.adapter.js.
const otpEnvioAdapter = require('../../shared/otp-envio.adapter');
// Historial de movimientos (2026-11-03) — mismo criterio que loyalty-public.service.js#consultaPublica.
const ledgerService = require('../ledger/loyalty-ledger.service');
// Historial de cambios de catálogo (2026-11-09) — reusa la MISMA infraestructura que ya usa
// loyalty-card.service.js/loyalty-kore-cliente.service.js para teléfono/nombre/activa/etc., en vez
// de construir un historial propio para emailContacto. `origen: 'cliente'` es nuevo (antes solo
// 'numo'/'kore') — sin isIn en el modelo, no hace falta tocar LoyaltyCardAuditLog.js.
const { registrarCambioTarjeta } = require('../cards/loyalty-card-audit.service');
// Límite mensual de consultas con código (2026-11-09) — ver docstring de arriba.
const configService = require('../config/loyalty-config.service');
// Foto propia del cliente (2026-11-23) — mismo cliente de Drive que ya usa el staff
// (loyalty-card.service.js#subirFoto), reusado tal cual: no se duplica lógica de Drive.
const { subirFotoCliente } = require('../cards/drive-loyalty-foto.service');

const CODIGO_VIGENCIA_MS = 10 * 60 * 1000;

// Backoff incremental al regenerar el código (2026-12-02, pedido explícito del usuario — hecho
// configurable el mismo día a pedido explícito también: "¿lo podemos hacer incrementable? para
// poder controlar los tiempos a mi gusto") — ver columnas recuperacionSolicitudesContador/
// recuperacionUltimaSolicitudEn en LoyaltyCard.js, y obtenerBackoffRegeneracionConfig()/
// guardarBackoffRegeneracionConfig() en loyalty-config.service.js para los valores reales
// (Configuración de Tuberos). Índice del array = número de solicitud (1ra, 2da, 3ra...) MENOS 1;
// a partir de la 5ta se mantiene en el último valor (tope). La 1ra solicitud (o la 1ra tras el
// reset configurable) nunca espera.
function _esperasMsDesdeConfig({ paso2Seg, paso3Seg, paso4Seg, paso5Seg }) {
  return [0, paso2Seg * 1000, paso3Seg * 1000, paso4Seg * 1000, paso5Seg * 1000];
}

// Sesión de consulta post-código (2026-11-09) — ver docstring de arriba. El número de usos ya NO
// es fijo (2026-11-20): se resuelve en vivo vía configService.obtenerSesionConsultaUsosMax()
// dentro de confirmarCodigoConsulta (default 3, 0 deshabilita las vistas extra).
const SESION_VIGENCIA_MS = 15 * 60 * 1000;

/**
 * Período "YYYY-MM" en zona America/Mexico_City — mismo patrón timezone-safe que `_hoyMexico()`
 * en loyalty-config.service.js (y rateLimiter.js del dominio `visor`), a nivel MES en vez de día:
 * un server en UTC desfasaría el mes real en México hasta 6h antes/después de medianoche. Formato
 * verificado: `Intl.DateTimeFormat('en-CA', {month:'2-digit', year:'numeric', timeZone:...})` da
 * exactamente "2026-11" (no requiere parseo/recorte adicional).
 */
function _periodoActualMexico() {
  return new Intl.DateTimeFormat('en-CA', {
    timeZone: 'America/Mexico_City', month: '2-digit', year: 'numeric',
  }).format(new Date());
}

/** Contador efectivo de ciclos de código de ESTE mes — reset perezoso de solo lectura: si el
 *  período guardado no es el actual (o nunca se usó este mecanismo), el contador real es 0, sin
 *  persistir nada todavía (eso lo decide cada llamador). */
function _consultaCodigoMesContadorActual(card) {
  return card.consultaCodigoMesPeriodo === _periodoActualMexico() ? card.consultaCodigoMesContador : 0;
}

/** Contador efectivo de solicitudes consecutivas para el backoff de regeneración — mismo criterio
 *  de reset perezoso que _consultaCodigoMesContadorActual: si pasaron más de `resetHoras` desde la
 *  última solicitud real (o nunca hubo una), el contador real es 0. `resetHoras` configurable, ver
 *  obtenerBackoffRegeneracionConfig(). */
function _regeneracionContadorActivo(card, resetHoras) {
  if (!card.recuperacionUltimaSolicitudEn) return 0;
  const transcurrido = Date.now() - new Date(card.recuperacionUltimaSolicitudEn).getTime();
  return transcurrido > resetHoras * 60 * 60 * 1000 ? 0 : card.recuperacionSolicitudesContador;
}

const TELEFONO_RE = /^\d{10}$/;
const CODIGO_RE = /^\d{6}$/;
// Validación de formato simple, sin pretensión de RFC 5322 completo — alcanza para rechazar
// entradas obviamente mal tipeadas, no hay flujo de verificación por correo (ver docstring).
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
// Fecha de nacimiento certificada por el cliente (2026-11-23) — formato "YYYY-MM-DD" (DATEONLY,
// mismo formato que manda un <input type="date"> y que Sequelize persiste/compara sin ambigüedad
// de zona horaria, a diferencia de un Date completo). Rango razonable: no futura, no > ~120 años
// (365.25*120 días, aproximado a propósito — un chequeo de calendario exacto es sobreingeniería
// para un límite que solo busca atajar errores de tipeo obvios, ej. un año con dígito de más).
const FECHA_NACIMIENTO_RE = /^\d{4}-\d{2}-\d{2}$/;
const FECHA_NACIMIENTO_MAX_ANIOS_MS = 120 * 365.25 * 24 * 60 * 60 * 1000;
// Mismo filtro de tipo que el upload de staff (loyalty.routes.js#uploadFotoCliente) — se repite
// acá a propósito de defensa en profundidad (la ruta pública ya filtra con su propio multer antes
// de llegar a este service, ver loyalty-public.routes.js), nunca confiar en un solo punto de
// validación para un endpoint anónimo sin autenticación.
const FOTO_MIME_RE = /^image\/(jpeg|png|webp)$/;

const MENSAJE_SOLICITUD_GENERICO =
  'Si el teléfono está registrado, te enviaremos un código de verificación.';

class RecoveryFailedError extends UnprocessableError {
  constructor() {
    super('El código no es válido o expiró.');
    this.code = 'LOYALTY_RECOVERY_FAILED';
  }
}

/** Distinto de RecoveryFailedError a propósito (2026-12-02, pedido explícito del usuario): una
 *  tarjeta inactiva solo se revela DESPUÉS de que el cliente ya probó que controla el teléfono
 *  (código OTP correcto o token de sesión válido) — a esa altura ya no es una señal de
 *  enumeración útil para quien no tiene el código real. Se usa en confirmarCodigoConsulta y
 *  _validarSesion, nunca en solicitarCodigo (ese paso sigue 100% genérico). */
class TarjetaInactivaError extends UnprocessableError {
  constructor() {
    super('Tu tarjeta está inactiva, por eso no podemos mostrarte tu saldo de puntos en este momento. Acude a tu sucursal más cercana para reactivarla y seguir acumulando.');
    this.code = 'LOYALTY_TARJETA_INACTIVA';
  }
}

/** Distinto de RecoveryFailedError a propósito: un formato de correo inválido no es parte del
 *  threat model de enumeración/fuerza bruta (no revela nada sobre teléfono/sesión/código), es
 *  validación de formulario común — mezclarlo con "el código no es válido o expiró" confundiría
 *  a un cliente que ya pasó la verificación y solo tipeó mal su email. */
class EmailInvalidoError extends UnprocessableError {
  constructor() {
    super('Ingresá un correo electrónico válido.');
    this.code = 'LOYALTY_EMAIL_INVALIDO';
  }
}

/** Mismo criterio que EmailInvalidoError: validación de formulario común, fuera del threat model
 *  de enumeración/fuerza bruta. */
class FechaNacimientoInvalidaError extends UnprocessableError {
  constructor() {
    super('Ingresá una fecha de nacimiento válida.');
    this.code = 'LOYALTY_FECHA_NACIMIENTO_INVALIDA';
  }
}

/** Mismo criterio que EmailInvalidoError/FechaNacimientoInvalidaError — un archivo de tipo o
 *  tamaño inválido no revela nada sobre teléfono/sesión, es validación de formulario común. */
class FotoInvalidaError extends UnprocessableError {
  constructor(mensaje = 'La foto debe ser JPG, PNG o WEBP.') {
    super(mensaje);
    this.code = 'LOYALTY_FOTO_INVALIDA';
  }
}

/** Nunca el teléfono completo en un log — solo los últimos 4 dígitos. */
function _maskTelefono(telefono) {
  const str = String(telefono ?? '');
  return str.length >= 4 ? `***${str.slice(-4)}` : '***';
}

/**
 * Auditoría append-only (ver LoyaltySecurityEvent.js) — fire-and-forget: un
 * fallo al escribir el evento nunca debe romper el flujo de negocio real, por
 * eso se atrapa acá adentro y nunca se relanza ni se espera en el llamador.
 */
async function _registrarEvento(tipo, resultado, motivo, telefono, ip, wamid) {
  try {
    const datos = { tipo, resultado, motivo: motivo ?? null, telefono: telefono || null, ip: ip ?? null };
    // `wamid` (2026-11-30, webhook de estado de entrega de Meta): solo se setea cuando el llamador
    // lo pasa explícitamente (envío real con éxito) — se omite la clave entera en el resto de los
    // casos en vez de forzar `null` siempre, para no tocar la forma de los eventos que no son de
    // envío de WhatsApp.
    if (wamid !== undefined) datos.wamid = wamid;
    await LoyaltySecurityEvent.create(datos);
  } catch (err) {
    logger.error(`[loyalty-recovery] No se pudo registrar evento de auditoría (tipo=${tipo}, resultado=${resultado}): ${err.message}`);
  }
}

/** Fire-and-forget (mismo criterio que _registrarEvento): un fallo al registrar el estado inicial
 *  de entrega nunca debe romper solicitarCodigo. Solo se llama cuando el envío real tuvo éxito Y
 *  Meta devolvió un wamid — ver otp-envio.adapter.js. */
async function _registrarEstadoEntregaInicial(wamid, telefono) {
  try {
    await LoyaltyWhatsappDeliveryStatus.create({ wamid, estado: 'enviado', telefono: telefono || null });
  } catch (err) {
    logger.error(`[loyalty-recovery] No se pudo registrar estado de entrega inicial (wamid=${wamid}): ${err.message}`);
  }
}

function _logFallo(tipo, motivo, telefono, ip) {
  logger.warn(`[loyalty-recovery] Intento fallido (${motivo}) tel=${_maskTelefono(telefono)} ip=${ip ?? 'desconocida'}`);
  _registrarEvento(tipo, 'fallo', motivo, telefono, ip);
}

/**
 * Paso 1: solicita un código de verificación para la consulta pública.
 * SIEMPRE responde el mismo mensaje genérico, exista o no la tarjeta — nunca
 * lanza por "teléfono no encontrado" (ese es el punto anti-enumeración).
 *
 * @param {string} telefono
 * @param {{ip?: string}} [ctx]
 * @returns {Promise<{mensaje: string, codigoDev?: string}>}
 */
async function solicitarCodigo(telefono, { ip } = {}) {
  const telefonoStr = String(telefono ?? '').trim();

  if (!TELEFONO_RE.test(telefonoStr)) {
    // Igualación de tiempo: un formato inválido no debería responder más
    // rápido que un teléfono válido pero inexistente.
    await compararCodigo('formato-invalido', DUMMY_CODIGO_HASH);
    _logFallo('solicitud_codigo', 'formato invalido', telefonoStr, ip);
    return { mensaje: MENSAJE_SOLICITUD_GENERICO };
  }

  const card = await LoyaltyCard.findOne({ where: { telefono: telefonoStr } });

  if (!card) {
    // Igualación de tiempo (mismo criterio que consultaPublica con
    // DUMMY_HASH): sin esto, "teléfono no existe" respondería notablemente
    // más rápido que generar+hashear un código real, una fuga de timing que
    // permitiría enumerar teléfonos registrados.
    await compararCodigo('formato-invalido', DUMMY_CODIGO_HASH);
    _logFallo('solicitud_codigo', 'telefono desconocido', telefonoStr, ip);
    return { mensaje: MENSAJE_SOLICITUD_GENERICO };
  }

  // Límite mensual de consultas con código (2026-11-09) — ver docstring del archivo. Chequeo de
  // SOLA LECTURA (el reset perezoso del contador, si corresponde, se persiste recién al confirmar
  // un código exitoso, no acá). Si ya se alcanzó, NO se genera ningún código real: misma respuesta
  // genérica de siempre, cero señales distintas hacia afuera (anti-enumeración intacto).
  const maxMes = await configService.obtenerConsultaCodigoMaxMes();
  if (maxMes !== null && _consultaCodigoMesContadorActual(card) >= maxMes) {
    // Igualación de tiempo (mismo criterio que los 2 caminos de arriba): sin este dummy compare,
    // este camino sería medible más RÁPIDO que "código generado" (que sí hashea) — una fuga de
    // timing que permitiría distinguir "límite alcanzado" de "bajo el límite" desde afuera.
    await compararCodigo('formato-invalido', DUMMY_CODIGO_HASH);
    _logFallo('solicitud_codigo', 'limite mensual alcanzado', telefonoStr, ip);
    return { mensaje: MENSAJE_SOLICITUD_GENERICO };
  }

  // Backoff incremental al regenerar el código (2026-12-02, pedido explícito del usuario) — a
  // diferencia de los 2 chequeos de arriba (formato/teléfono desconocido) y del límite mensual,
  // ACÁ SÍ se revela el tiempo de espera real: decisión explícita del usuario, aceptando que esto
  // delata que el teléfono existe (sondeable sin haber recibido nunca un código real) a cambio de
  // poder mostrarle al cliente cuánto falta. Antes de este fix, pedir un código nuevo no tenía
  // ningún freno — y de paso borraba cualquier lockout existente por código incorrecto
  // (recuperacionBloqueadaHasta, ver más abajo), un bypass real que este backoff también cierra.
  const backoffConfig = await configService.obtenerBackoffRegeneracionConfig();
  const esperasMs = _esperasMsDesdeConfig(backoffConfig);
  const solicitudesPrevias = _regeneracionContadorActivo(card, backoffConfig.resetHoras);
  const proximaSolicitud = solicitudesPrevias + 1;
  const esperaRequeridaMs = esperasMs[Math.min(proximaSolicitud - 1, esperasMs.length - 1)];
  if (esperaRequeridaMs > 0 && card.recuperacionUltimaSolicitudEn) {
    const transcurridoMs = Date.now() - new Date(card.recuperacionUltimaSolicitudEn).getTime();
    if (transcurridoMs < esperaRequeridaMs) {
      const esperaSegundos = Math.ceil((esperaRequeridaMs - transcurridoMs) / 1000);
      _logFallo('solicitud_codigo', 'backoff regeneracion', telefonoStr, ip);
      return {
        mensaje: 'Ya te enviamos un código a este teléfono. Espera un momento antes de pedir uno nuevo.',
        esperaSegundos,
      };
    }
  }

  const codigo = generarCodigoRecuperacion();
  const recuperacionCodigoHash = await hashCodigo(codigo);
  await card.update({
    recuperacionCodigoHash,
    recuperacionExpiraEn: new Date(Date.now() + CODIGO_VIGENCIA_MS),
    recuperacionIntentosFallidos: 0,
    recuperacionBloqueadaHasta: null,
    recuperacionSolicitudesContador: proximaSolicitud,
    recuperacionUltimaSolicitudEn: new Date(),
  });

  // El código NUNCA en el log, igual que el NIP — solo confirmamos que se
  // generó uno nuevo para ese teléfono (enmascarado).
  logger.info(`[loyalty-recovery] Código generado tel=${_maskTelefono(telefonoStr)}`);

  // Envío del código (ver docstring del archivo y otp-envio.adapter.js) — nunca lanza, una falla
  // del proveedor real (o del simulado, que no debería fallar nunca) no debe romper este flujo.
  // Se espera ANTES de registrar el evento de auditoría (2026-11-30) para poder adjuntarle el
  // `wamid` real de Meta — ver _registrarEvento/_registrarEstadoEntregaInicial arriba.
  const envioResultado = await otpEnvioAdapter.enviarCodigo({ telefono: telefonoStr, codigo });
  _registrarEvento('solicitud_codigo', 'exito', null, telefonoStr, ip, envioResultado.wamid);
  if (envioResultado.enviado && envioResultado.wamid) {
    _registrarEstadoEntregaInicial(envioResultado.wamid, telefonoStr);
  }

  const respuesta = { mensaje: MENSAJE_SOLICITUD_GENERICO };
  // Fuera de producción, el código viaja en la respuesta para poder probar el flujo completo sin
  // depender de que el envío (simulado o real) haya efectivamente funcionado.
  if (process.env.NODE_ENV !== 'production') {
    respuesta.codigoDev = codigo;
  }
  return respuesta;
}

/** Campos que limpian el código de un solo uso — se aplican en el `update()`
 *  de éxito de `confirmarCodigoConsulta` (nunca en la propia validación: un
 *  código solo se consume si el intento efectivamente tuvo éxito). */
const CODIGO_CONSUMIDO = {
  recuperacionCodigoHash: null,
  recuperacionExpiraEn: null,
  recuperacionIntentosFallidos: 0,
  recuperacionBloqueadaHasta: null,
};

/**
 * Valida el código contra el hash guardado y devuelve la tarjeta si es
 * correcto. Lanza `RecoveryFailedError` en cualquier camino de falla —
 * teléfono no encontrado, formato inválido, sin código vigente, tarjeta
 * bloqueada o código incorrecto — nunca distingue la causa. Factorizada
 * aparte de `confirmarCodigoConsulta` para mantener la validación separada de
 * qué hacer con el resultado. No persiste nada por sí misma: el llamador
 * decide cómo consumir el código (ver `CODIGO_CONSUMIDO`) dentro de su propio
 * `update()`.
 *
 * @param {string} telefono
 * @param {string} codigo
 * @param {{ip?: string}} [ctx]
 * @returns {Promise<import('../../../shared/models/postgres').LoyaltyCard>}
 */
async function _validarCodigo(telefono, codigo, { ip } = {}) {
  const telefonoStr = String(telefono ?? '').trim();
  const codigoStr = String(codigo ?? '').trim();

  if (!TELEFONO_RE.test(telefonoStr) || !CODIGO_RE.test(codigoStr)) {
    await compararCodigo(codigoStr || 'formato-invalido', DUMMY_CODIGO_HASH);
    _logFallo('confirmacion_codigo', 'formato invalido', telefonoStr, ip);
    throw new RecoveryFailedError();
  }

  const card = await LoyaltyCard.scope('withRecuperacionCodigoHash').findOne({ where: { telefono: telefonoStr } });

  if (!card) {
    await compararCodigo(codigoStr, DUMMY_CODIGO_HASH);
    _logFallo('confirmacion_codigo', 'telefono desconocido', telefonoStr, ip);
    throw new RecoveryFailedError();
  }

  const bloqueada = card.recuperacionBloqueadaHasta != null && new Date(card.recuperacionBloqueadaHasta) > new Date();
  if (bloqueada) {
    // Igual se compara (contra el hash real si existe, si no contra el dummy)
    // para no introducir una fuga de timing entre "bloqueada" y "código
    // incorrecto" — el resultado se descarta a propósito.
    await compararCodigo(codigoStr, card.recuperacionCodigoHash || DUMMY_CODIGO_HASH);
    _logFallo('confirmacion_codigo', 'recuperacion bloqueada', telefonoStr, ip);
    throw new RecoveryFailedError();
  }

  const sinCodigoVigente =
    !card.recuperacionCodigoHash ||
    card.recuperacionExpiraEn == null ||
    new Date(card.recuperacionExpiraEn) <= new Date();
  if (sinCodigoVigente) {
    await compararCodigo(codigoStr, DUMMY_CODIGO_HASH);
    _logFallo('confirmacion_codigo', 'sin codigo vigente', telefonoStr, ip);
    throw new RecoveryFailedError();
  }

  const codigoOk = await compararCodigo(codigoStr, card.recuperacionCodigoHash);
  if (!codigoOk) {
    const intentos = card.recuperacionIntentosFallidos + 1;
    const cambios = { recuperacionIntentosFallidos: intentos };
    if (intentos >= MAX_INTENTOS_FALLIDOS) {
      cambios.recuperacionBloqueadaHasta = new Date(Date.now() + LOCKOUT_MS);
    }
    await card.update(cambios);
    _logFallo('confirmacion_codigo', 'codigo incorrecto', telefonoStr, ip);
    throw new RecoveryFailedError();
  }

  return card;
}

/** Posición del nivel de la tarjeta dentro del catálogo activo de Kore (2026-12-02, pedido
 *  explícito del usuario) — reemplaza comparar `nivel` a texto plano (`=== 'Oro'`/`'Plata'`) en
 *  el frontend, que se rompía en silencio apenas Kore renombraba o agregaba un nivel (Kore es
 *  dueño del catálogo, ver loyalty-config.service.js#obtenerRangoNivel). Devuelve `{}` (nunca
 *  `nivelRango`/`nivelTotal`) cuando el nivel no existe entre los activos — el frontend cae a su
 *  propio fallback en vez de recibir un dato a medias. Reusado por confirmarCodigoConsulta() y
 *  verConsultaSesion(), los 2 puntos que arman la respuesta pública con `nivel`. */
async function _rangoNivelParaRespuesta(nombreNivel) {
  const rango = await configService.obtenerRangoNivel(nombreNivel);
  return rango ? { nivelRango: rango.rango, nivelTotal: rango.total } : {};
}

/**
 * Paso 2 (flujo "consulta de puntos", reemplaza al NIP estático): confirma
 * el código y devuelve el mismo payload mínimo que
 * `loyalty-public.service.js#consultaPublica` — nunca genera ni toca el NIP.
 *
 * @param {string} telefono
 * @param {string} codigo
 * @param {{ip?: string}} [ctx]
 * @returns {Promise<{nombre: string, nivel: string, saldoPuntos: string, movimientos: object[], nivelRango?: number, nivelTotal?: number}>}
 */
async function confirmarCodigoConsulta(telefono, codigo, ctx = {}) {
  const card = await _validarCodigo(telefono, codigo, ctx);

  // 2026-12-02 (pedido explícito del usuario): a diferencia del resto de este archivo, acá SÍ se
  // distingue — ver docstring de TarjetaInactivaError. No consume el código acá — un código solo
  // se da por usado si el intento efectivamente tuvo éxito.
  if (!card.activa) {
    _logFallo('confirmacion_codigo', 'tarjeta inactiva', telefono, ctx.ip);
    throw new TarjetaInactivaError();
  }

  // Sesión corta post-código (2026-11-09) — ver docstring del archivo. El token viaja en texto
  // plano SOLO en esta respuesta (igual que `codigoDev` arriba): nunca se vuelve a poder leer una
  // vez emitido, solo se guarda su hash.
  const sesionToken = generarSesionToken();
  // Límite de consultas SIN código (2026-11-20) — resuelto UNA sola vez acá y reusado en los dos
  // puntos de este método que antes usaban el fijo SESION_USOS_INICIALES (ver
  // loyalty-config.service.js#obtenerSesionConsultaUsosMax: default 3, 0 deshabilita las vistas
  // extra de verdad, nunca "ilimitado").
  const usosMax = await configService.obtenerSesionConsultaUsosMax();
  // Límite mensual de consultas con código (2026-11-09) — el reset perezoso se PERSISTE acá (único
  // lugar que escribe estos 2 campos): si el período guardado ya no es el actual, arranca de 1 en
  // el período nuevo; si coincide, suma 1 al contador existente. Mismo update() que el resto de la
  // sesión — una sola escritura atómica.
  const periodoActual = _periodoActualMexico();
  const consultaCodigoMesContador = card.consultaCodigoMesPeriodo === periodoActual
    ? card.consultaCodigoMesContador + 1
    : 1;
  await card.update({
    ...CODIGO_CONSUMIDO,
    consultaSesionTokenHash:     hashSesionToken(sesionToken),
    consultaSesionUsosRestantes: usosMax,
    consultaSesionExpiraEn:      new Date(Date.now() + SESION_VIGENCIA_MS),
    ultimaConsultaAt:            new Date(),
    totalConsultas:              (card.totalConsultas || 0) + 1,
    consultaCodigoMesPeriodo:    periodoActual,
    consultaCodigoMesContador,
  });
  _registrarEvento('confirmacion_codigo', 'exito', null, card.telefono, ctx.ip);

  // Nombre completo (2026-10-29, pedido explícito del usuario) — antes solo el primer nombre
  // (`primerNombre`); `card.nombre` ya es el combinado "Nombre Apellidos", no hace falta concatenar.
  // Historial de movimientos (2026-11-03) — últimos 20, payload recortado (ver ledgerService.listarMovimientosPublicos).
  const movimientos = await ledgerService.listarMovimientosPublicos(card.id);
  return {
    nombre: card.nombre, nivel: card.nivel, saldoPuntos: card.saldoPuntos, movimientos,
    token: sesionToken, usosRestantes: usosMax,
    ...(await _rangoNivelParaRespuesta(card.nivel)),
    // Correo ya registrado en una sesión anterior (2026-11-09, si existe) — el frontend lo usa
    // para mostrar el campo ya bloqueado/opaco desde el primer vistazo, sin depender de que haya
    // pasado por guardarEmailConsulta() en ESTA misma sesión de navegador.
    emailContacto: card.emailContacto,
    // Fecha de nacimiento certificada por el cliente (2026-11-23) — mismo criterio que
    // emailContacto: el frontend la usa para arrancar el campo ya bloqueado/opaco.
    fechaNacimientoCliente: card.fechaNacimientoCliente,
    // Mismo criterio, pero solo un booleano — nunca el link de Drive (fotoUrl) en un endpoint
    // anónimo, el frontend solo necesita saber si ya hay una foto guardada para bloquear el campo.
    tieneFoto: !!card.fotoDriveFileId,
  };
}

/**
 * Valida teléfono+token de sesión contra lo guardado — mismo criterio que `_validarCodigo`:
 * SIEMPRE el mismo error (`RecoveryFailedError`), nunca distingue formato inválido, teléfono
 * desconocido, sesión inexistente/expirada/agotada, token incorrecto o tarjeta inactiva. No
 * consume nada por sí misma (eso lo decide cada llamador: `verConsultaSesion` resta un uso,
 * `guardarEmailConsulta` no toca la sesión).
 *
 * `requiereUso` (fix 2026-12-08, bug real en producción): solo `verConsultaSesion` necesita
 * `consultaSesionUsosRestantes > 0` — "ver de nuevo" es la única acción limitada por
 * `SESION_CONSULTA_USOS_MAX`. `guardarEmailConsulta`/`guardarFechaNacimientoConsulta`/
 * `guardarFotoConsulta` nunca debieron exigir usos disponibles (no los consumen, ver sus
 * docstrings) — antes de este fix el chequeo de usos era incondicional acá, así que agotar las
 * vistas de "ver de nuevo" tumbaba también estas 3 acciones sin relación.
 *
 * @param {string} telefono
 * @param {string} token
 * @param {string} tipoEvento  'ver_consulta' | 'guardar_email' — para _logFallo/auditoría.
 * @param {{ip?: string, requiereUso?: boolean}} [ctx]  `requiereUso: true` solo desde
 *   `verConsultaSesion` — exige `consultaSesionUsosRestantes > 0` además de token+vigencia.
 * @returns {Promise<import('../../../shared/models/postgres').LoyaltyCard>}
 */
async function _validarSesion(telefono, token, tipoEvento, { ip, requiereUso = false } = {}) {
  const telefonoStr = String(telefono ?? '').trim();
  const tokenStr = String(token ?? '').trim();

  if (!TELEFONO_RE.test(telefonoStr) || !tokenStr) {
    // compararSesionToken es síncrona (SHA-256 + timingSafeEqual, no bcrypt) — igual se corre
    // contra el dummy para no introducir una fuga de timing entre "formato inválido" y "token
    // incorrecto contra una sesión real".
    compararSesionToken(tokenStr || 'formato-invalido', DUMMY_SESION_TOKEN_HASH);
    _logFallo(tipoEvento, 'formato invalido', telefonoStr, ip);
    throw new RecoveryFailedError();
  }

  const card = await LoyaltyCard.scope('withConsultaSesionTokenHash').findOne({ where: { telefono: telefonoStr } });

  if (!card) {
    compararSesionToken(tokenStr, DUMMY_SESION_TOKEN_HASH);
    _logFallo(tipoEvento, 'telefono desconocido', telefonoStr, ip);
    throw new RecoveryFailedError();
  }

  const sinSesionVigente =
    !card.consultaSesionTokenHash ||
    card.consultaSesionExpiraEn == null ||
    new Date(card.consultaSesionExpiraEn) <= new Date() ||
    (requiereUso && !(card.consultaSesionUsosRestantes > 0));
  if (sinSesionVigente) {
    compararSesionToken(tokenStr, card.consultaSesionTokenHash || DUMMY_SESION_TOKEN_HASH);
    _logFallo(tipoEvento, 'sin sesion vigente', telefonoStr, ip);
    throw new RecoveryFailedError();
  }

  const tokenOk = compararSesionToken(tokenStr, card.consultaSesionTokenHash);
  if (!tokenOk) {
    _logFallo(tipoEvento, 'token incorrecto', telefonoStr, ip);
    throw new RecoveryFailedError();
  }

  // Mismo criterio que confirmarCodigoConsulta (2026-12-02) — ver docstring de TarjetaInactivaError.
  if (!card.activa) {
    _logFallo(tipoEvento, 'tarjeta inactiva', telefonoStr, ip);
    throw new TarjetaInactivaError();
  }

  return card;
}

/**
 * "Ver de nuevo" el saldo sin pedir un código nuevo (2026-11-09) — consume uno de los
 * `consultaSesionUsosRestantes` de la sesión abierta por `confirmarCodigoConsulta`. Al llegar a
 * 0, deja de permitir más vistas (`_validarSesion` con `requiereUso: true` las bloquea) — a la
 * 4ta vista hay que pedir un código nuevo, sin excepciones. El token y su vencimiento NO se
 * tocan (fix 2026-12-08): la sesión sigue vigente para `guardarEmailConsulta`/
 * `guardarFechaNacimientoConsulta`/`guardarFotoConsulta`, que no dependen de los usos de vista.
 *
 * @param {string} telefono
 * @param {string} token
 * @param {{ip?: string}} [ctx]
 * @returns {Promise<{nombre: string, nivel: string, saldoPuntos: string, movimientos: object[], usosRestantes: number, nivelRango?: number, nivelTotal?: number}>}
 */
async function verConsultaSesion(telefono, token, ctx = {}) {
  const card = await _validarSesion(telefono, token, 'ver_consulta', { ...ctx, requiereUso: true });

  const usosRestantes = Math.max(card.consultaSesionUsosRestantes - 1, 0);
  const cambios = {
    consultaSesionUsosRestantes: usosRestantes,
    ultimaConsultaAt: new Date(),
    totalConsultas:   (card.totalConsultas || 0) + 1,
  };
  await card.update(cambios);
  _registrarEvento('ver_consulta', 'exito', null, card.telefono, ctx.ip);

  const movimientos = await ledgerService.listarMovimientosPublicos(card.id);
  return {
    nombre: card.nombre, nivel: card.nivel, saldoPuntos: card.saldoPuntos, movimientos,
    usosRestantes,
    ...(await _rangoNivelParaRespuesta(card.nivel)),
    emailContacto: card.emailContacto,
    // Mismo criterio que confirmarCodigoConsulta — ver comentarios ahí.
    fechaNacimientoCliente: card.fechaNacimientoCliente,
    tieneFoto: !!card.fotoDriveFileId,
  };
}

/**
 * Deja un correo de contacto futuro (2026-11-09) — requiere una sesión de consulta vigente (mismo
 * chequeo que `verConsultaSesion`), pero NO consume un uso ni toca `ultimaConsultaAt`/
 * `totalConsultas`: dejar un email no es "ver el saldo". Sin flujo de verificación de correo, solo
 * validación de formato — lanza `EmailInvalidoError` (distinto de `RecoveryFailedError`, ver su
 * docstring) si el formato no es válido.
 *
 * Historial (2026-11-09, visible solo para staff en tarjeta-detail, NUNCA en esta misma pantalla
 * pública): reusa `registrarCambioTarjeta` (mismo mecanismo que teléfono/nombre/activa en
 * loyalty-card.service.js) — `antes` se captura ANTES del `.update()` a propósito (Sequelize muta
 * la instancia en memoria apenas resuelve, ver docstring de registrarCambioTarjeta). Awaited
 * directo, sin try/catch — mismo criterio que el resto de call-sites existentes: un fallo acá es
 * de infraestructura real, no debe enmascararse con el error genérico de sesión.
 *
 * @param {string} telefono
 * @param {string} token
 * @param {string} email
 * @param {{ip?: string}} [ctx]
 * @returns {Promise<{mensaje: string, emailContacto: string}>}
 */
async function guardarEmailConsulta(telefono, token, email, ctx = {}) {
  const card = await _validarSesion(telefono, token, 'guardar_email', ctx);

  const emailStr = String(email ?? '').trim();
  if (!EMAIL_RE.test(emailStr)) {
    _logFallo('guardar_email', 'formato invalido', telefono, ctx.ip);
    throw new EmailInvalidoError();
  }

  const antes = { emailContacto: card.emailContacto ?? null };
  await card.update({ emailContacto: emailStr });
  await registrarCambioTarjeta({
    cardId: card.id,
    antes,
    despues: { emailContacto: emailStr },
    accion: 'actualizacion_email_publico',
    origen: 'cliente',
  });
  _registrarEvento('guardar_email', 'exito', null, card.telefono, ctx.ip);

  return { mensaje: 'Listo, guardamos tu correo.', emailContacto: emailStr };
}

/**
 * Deja o actualiza la fecha de nacimiento que el cliente certifica él mismo (2026-11-23) —
 * requiere una sesión de consulta vigente (mismo chequeo que guardarEmailConsulta), NO consume un
 * uso ni toca `ultimaConsultaAt`/`totalConsultas`. Columna NUEVA y separada de la legada
 * `fechaNacimiento` (texto libre del import de clientes.csv, nunca tocada acá — ver LoyaltyCard.js).
 * Valida formato "YYYY-MM-DD", fecha real (no "2026-02-30"), no futura, no > ~120 años —
 * lanza `FechaNacimientoInvalidaError` (distinto de `RecoveryFailedError`, mismo criterio que
 * `EmailInvalidoError`) si algo no calza.
 *
 * @param {string} telefono
 * @param {string} token
 * @param {string} fechaNacimiento  "YYYY-MM-DD"
 * @param {{ip?: string}} [ctx]
 * @returns {Promise<{mensaje: string, fechaNacimientoCliente: string}>}
 */
async function guardarFechaNacimientoConsulta(telefono, token, fechaNacimiento, ctx = {}) {
  const card = await _validarSesion(telefono, token, 'guardar_fecha_nacimiento', ctx);

  const fechaStr = String(fechaNacimiento ?? '').trim();
  const valida = _fechaNacimientoValida(fechaStr);
  if (!valida) {
    _logFallo('guardar_fecha_nacimiento', 'formato invalido', telefono, ctx.ip);
    throw new FechaNacimientoInvalidaError();
  }

  // antes se captura ANTES del .update() — mismo criterio que guardarEmailConsulta (Sequelize muta
  // la instancia en memoria apenas resuelve el update).
  const antes = { fechaNacimientoCliente: card.fechaNacimientoCliente ?? null };
  await card.update({ fechaNacimientoCliente: fechaStr });
  await registrarCambioTarjeta({
    cardId: card.id,
    antes,
    despues: { fechaNacimientoCliente: fechaStr },
    // 'actualizacion_nac_publico', NUNCA el nombre completo ('actualizacion_fecha_nacimiento_
    // publico', 38 caracteres) — accion es VARCHAR(30) en LoyaltyCardAuditLog.js, encontrado con
    // un 500 real en producción (2026-12-02): "value too long for type character varying(30)".
    accion: 'actualizacion_nac_publico',
    origen: 'cliente',
  });
  _registrarEvento('guardar_fecha_nacimiento', 'exito', null, card.telefono, ctx.ip);

  return { mensaje: 'Listo, guardamos tu fecha de nacimiento.', fechaNacimientoCliente: fechaStr };
}

/** true si `fechaStr` es una fecha real "YYYY-MM-DD", no futura y no mayor a ~120 años — ver
 *  constantes FECHA_NACIMIENTO_RE/FECHA_NACIMIENTO_MAX_ANIOS_MS arriba. */
function _fechaNacimientoValida(fechaStr) {
  if (!FECHA_NACIMIENTO_RE.test(fechaStr)) return false;
  const fecha = new Date(`${fechaStr}T00:00:00.000Z`);
  if (Number.isNaN(fecha.getTime())) return false;
  // Rechaza fechas "desbordadas" que Date normaliza en silencio (ej. "2026-02-30" → 2 de marzo):
  // comparar el ISO reconstruido contra el string original detecta ese desborde.
  if (fecha.toISOString().slice(0, 10) !== fechaStr) return false;
  const ahora = Date.now();
  if (fecha.getTime() > ahora) return false;
  if (ahora - fecha.getTime() > FECHA_NACIMIENTO_MAX_ANIOS_MS) return false;
  return true;
}

/**
 * Sube/reemplaza la foto propia del cliente desde la consulta pública (2026-11-23) — requiere una
 * sesión de consulta vigente (mismo chequeo que guardarEmailConsulta), NO consume un uso. Reusa
 * las MISMAS 3 columnas que ya alimenta el staff (`fotoUrl`/`fotoDriveFileId`/`fotoMimeType`, ver
 * LoyaltyCard.js) y el MISMO cliente de Drive (`subirFotoCliente`, drive-loyalty-foto.service.js)
 * — sin duplicar lógica de Drive ni crear columnas nuevas. A diferencia del upload de staff
 * (`POST /cards/:id/foto`, límite 15MB pensado para cámara de empleado supervisado), acá el
 * límite de tamaño es más estricto (ver uploadFotoClientePublico en loyalty-public.routes.js,
 * 5MB) por ser tráfico anónimo de un cliente subiendo desde su propio celular. El mimetype se
 * revalida acá (FOTO_MIME_RE) además del fileFilter del multer de la ruta — defensa en
 * profundidad en un endpoint sin autenticación.
 *
 * Auditoría (2026-11-23, ampliando el alcance documentado en loyalty-card-audit.service.js): a
 * diferencia del upload de staff (que NO se audita, ya tiene sus propias columnas de quién/cuándo
 * — acá no aplica, no hay "quién" en un endpoint anónimo), este cambio SÍ se audita con
 * `origen: 'cliente'`, mismo mecanismo que emailContacto/fechaNacimientoCliente.
 *
 * @param {string} telefono
 * @param {string} token
 * @param {Buffer} buffer
 * @param {string} mimetype
 * @param {{ip?: string}} [ctx]
 * @returns {Promise<{mensaje: string}>}
 */
async function guardarFotoConsulta(telefono, token, buffer, mimetype, ctx = {}) {
  const card = await _validarSesion(telefono, token, 'guardar_foto', ctx);

  if (!buffer || !buffer.length || !FOTO_MIME_RE.test(mimetype || '')) {
    _logFallo('guardar_foto', 'archivo invalido', telefono, ctx.ip);
    throw new FotoInvalidaError();
  }

  // Formato pedido explícito del usuario (2026-11-23): "Teléfono - Nombre - Registro público".
  const nombreArchivo = `${card.telefono} - ${card.nombre} - Registro público`;
  const { driveFileId, driveWebViewLink } = await subirFotoCliente(buffer, mimetype, nombreArchivo);

  const antes = {
    fotoUrl: card.fotoUrl ?? null,
    fotoDriveFileId: card.fotoDriveFileId ?? null,
    fotoMimeType: card.fotoMimeType ?? null,
  };
  const despues = { fotoUrl: driveWebViewLink, fotoDriveFileId: driveFileId, fotoMimeType: mimetype };
  await card.update(despues);
  await registrarCambioTarjeta({
    cardId: card.id,
    antes,
    despues,
    accion: 'actualizacion_foto_publico',
    origen: 'cliente',
  });
  _registrarEvento('guardar_foto', 'exito', null, card.telefono, ctx.ip);

  // Payload mínimo (D6-D8, mismo criterio que el resto de este endpoint anónimo): nunca el
  // fotoUrl/webViewLink de Drive en la respuesta — el frontend ya tiene su propio preview local
  // del archivo recién elegido, no necesita el link de Drive para confirmar el éxito.
  return { mensaje: 'Listo, guardamos tu foto.' };
}

module.exports = {
  solicitarCodigo, confirmarCodigoConsulta, verConsultaSesion, guardarEmailConsulta,
  guardarFechaNacimientoConsulta, guardarFotoConsulta,
  RecoveryFailedError, TarjetaInactivaError, EmailInvalidoError, FechaNacimientoInvalidaError, FotoInvalidaError,
};
