'use strict';

/**
 * domains/public/loyalty-whatsapp-webhook.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — webhook de estado de entrega de Meta (WhatsApp Cloud API):
 * `sent`/`delivered`/`read`/`failed`, viaja en `entry[].changes[].value.statuses[]`
 * del MISMO webhook que Meta usa para mensajes entrantes (acá solo se procesan
 * `statuses`, nunca mensajes de un cliente respondiendo — este número es
 * exclusivo del sistema, ver memoria del pendiente). Correlaciona por `wamid`
 * (`statuses[].id`) contra `LoyaltyWhatsappDeliveryStatus` — ver
 * `otp-envio.adapter.js`/`loyalty-recovery.service.js`/`loyalty-kore-canje.
 * service.js` para dónde se crea la fila inicial (`estado: 'enviado'`, antes de
 * que cualquier webhook llegue).
 *
 * Dos piezas de seguridad, SEPARADAS a propósito (confirmado con el usuario):
 * 1. Handshake `GET` (una sola vez, al configurar el webhook en el dashboard de
 *    Meta): compara `hub.verify_token` contra un valor elegido por Numo
 *    (`OTP_WHATSAPP_WEBHOOK_VERIFY_TOKEN`), nunca generado por Meta.
 * 2. Firma `POST` (en CADA request real): HMAC-SHA256 del body crudo con
 *    `OTP_WHATSAPP_APP_SECRET` como clave — verifica que el request realmente
 *    vino de Meta, no el handshake de arriba.
 *
 * Fire-and-forget de nivel ROUTES (no acá): la ruta responde 200 sin esperar a
 * que `procesarEventoEstados` termine — Meta reintenta si no hay 200 en ~20s,
 * y los upsert pueden tardar más que eso con varios `statuses[]` en un mismo
 * payload. Acá SÍ se awaitea cada upsert individual (son operaciones de DB
 * normales); lo fire-and-forget es la respuesta HTTP, no estas funciones.
 */

const crypto = require('crypto');
const { LoyaltyWhatsappDeliveryStatus } = require('../../../shared/models/postgres');
const { logger } = require('../../../shared/utils/logger');

/** Comparación en tiempo constante — mismo criterio que kore-api-key-auth.js. `timingSafeEqual`
 *  lanza si los buffers difieren de tamaño, por eso el chequeo de longitud primero. */
function _compararConstante(recibido, esperado) {
  const a = Buffer.from(String(recibido ?? ''));
  const b = Buffer.from(String(esperado ?? ''));
  return a.length > 0 && b.length > 0 && a.length === b.length && crypto.timingSafeEqual(a, b);
}

/** Handshake GET de Meta (`hub.verify_token`) — true solo si coincide EXACTO contra el valor
 *  configurado por Numo (`OTP_WHATSAPP_WEBHOOK_VERIFY_TOKEN`). `expected` vacío/null nunca
 *  valida (webhook sin configurar todavía) — nunca aceptar un token vacío contra otro vacío. */
function verificarVerifyToken(recibido, esperado) {
  return _compararConstante(recibido, esperado);
}

/** Firma `X-Hub-Signature-256: sha256=<hex>` del body CRUDO (Buffer, ver `req.rawBody` en
 *  app.js#express.json `verify`) — true solo si el HMAC-SHA256 calculado con `appSecret` coincide
 *  en tiempo constante. `appSecret`/`rawBody`/`signatureHeader` ausentes nunca validan. */
function verificarFirma(rawBody, signatureHeader, appSecret) {
  if (!rawBody || !signatureHeader || !appSecret) return false;
  const prefijo = 'sha256=';
  if (!signatureHeader.startsWith(prefijo)) return false;
  const firmaRecibida = signatureHeader.slice(prefijo.length);
  const firmaEsperada = crypto.createHmac('sha256', appSecret).update(rawBody).digest('hex');
  return _compararConstante(firmaRecibida, firmaEsperada);
}

/** Upsert por `wamid`, con orden por `timestamp` de Meta (`statuses[].timestamp`, epoch segundos)
 *  para no "retroceder" un estado ya más avanzado si un webhook llega fuera de orden (reintento
 *  tardío de Meta, reordenamiento de red) — la UI de Auditoría Lealtad ya muestra `estado` al
 *  usuario, así que un retroceso silencioso sería visible y engañoso. Si no hay `timestamp` (o es
 *  la primera vez para este `wamid`) se aplica igual, sin bloquear por falta de dato.
 *
 *  `telefono` SOLO se persiste al CREAR la fila por primera vez — nunca se sobreescribe en el
 *  `update()`. El teléfono correcto (10 dígitos, mismo formato que el resto del sistema) ya se
 *  guardó al enviar (ver `_registrarEstadoEntregaInicial` en loyalty-recovery.service.js/
 *  loyalty-kore-canje.service.js); `status.recipient_id` que manda Meta viene en su propio formato
 *  internacional (`wa_id`, con prefijo de país) y pisarlo con eso corrompería la columna para
 *  cualquier cruce futuro por teléfono contra LoyaltyCard/LoyaltySecurityEvent. El único caso
 *  donde `telefono` nace desde el webhook (vía `defaults`, no `update`) es el caso borde de
 *  carrera: el webhook llega ANTES de que el flujo de envío alcance a crear la fila inicial — ahí
 *  `recipient_id` es el único dato disponible, mejor que nada. */
async function _aplicarEstado({ wamid, estado, codigoError, telefono, timestamp }) {
  if (!wamid || !estado) return;
  try {
    const [fila, creada] = await LoyaltyWhatsappDeliveryStatus.findOrCreate({
      where:    { wamid },
      defaults: {
        wamid, estado, codigoError: codigoError ?? null, telefono: telefono ?? null,
        ultimoTimestampMeta: timestamp ?? null,
      },
    });
    if (creada) return; // defaults de arriba ya aplicaron el estado inicial, nada más que hacer

    const timestampNuevo = timestamp != null ? Number(timestamp) : null;
    const timestampPrevio = fila.ultimoTimestampMeta != null ? Number(fila.ultimoTimestampMeta) : null;
    if (timestampNuevo != null && timestampPrevio != null && timestampNuevo < timestampPrevio) {
      logger.info(`[loyalty-whatsapp-webhook] Evento fuera de orden descartado (wamid=${wamid}, estado=${estado}, timestamp=${timestampNuevo} < ${timestampPrevio})`);
      return;
    }

    await fila.update({
      estado,
      codigoError: codigoError ?? null,
      ...(timestampNuevo != null ? { ultimoTimestampMeta: timestampNuevo } : {}),
    });
  } catch (err) {
    logger.error(`[loyalty-whatsapp-webhook] No se pudo aplicar estado de entrega (wamid=${wamid}, estado=${estado}): ${err.message}`);
  }
}

/** Procesa el payload completo del webhook de Meta — recorre `entry[].changes[].value.statuses[]`
 *  (ignora cualquier otro campo del payload, ej. `messages[]` entrantes: este número no recibe
 *  conversación real, ver docstring del archivo) y aplica cada estado. Nunca lanza — un payload
 *  con forma inesperada de Meta no debe tirar un 500 (ya respondimos 200 de todos modos, ver
 *  ruta), solo se loguea. */
async function procesarEventoEstados(payload) {
  try {
    const entries = payload?.entry ?? [];
    for (const entry of entries) {
      const changes = entry?.changes ?? [];
      for (const change of changes) {
        const statuses = change?.value?.statuses ?? [];
        // eslint-disable-next-line no-await-in-loop -- universo chico por request (Meta agrupa
        // pocos statuses por payload), secuencial sin problema, mismo criterio que los sync de
        // catálogos de Kore en loyalty-config.service.js.
        for (const status of statuses) {
          // eslint-disable-next-line no-await-in-loop
          await _aplicarEstado({
            wamid:       status?.id,
            estado:      status?.status,
            codigoError: status?.errors?.[0]?.code != null ? String(status.errors[0].code) : null,
            telefono:    status?.recipient_id ?? null,
            timestamp:   status?.timestamp ?? null,
          });
        }
      }
    }
  } catch (err) {
    logger.error(`[loyalty-whatsapp-webhook] Payload con forma inesperada, nada aplicado: ${err.message}`);
  }
}

module.exports = { verificarVerifyToken, verificarFirma, procesarEventoEstados };
