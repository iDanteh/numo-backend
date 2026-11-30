'use strict';

/**
 * domains/public/loyalty-whatsapp-webhook.routes.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — webhook de estado de entrega de WhatsApp Cloud API
 * (Meta), montado en `/api/loyalty/public/whatsapp-webhook` (ver app.js). Router
 * SEPARADO de `loyalty-public.routes.js` montado en el MISMO prefijo (mismo
 * patrón que los webhooks de Kore en `/api/loyalty/kore`, varios routers por
 * dominio compartiendo prefijo) — a propósito NO pasa por el rate limiter
 * dedicado de `loyalty-public.routes.js` (pensado para tráfico anónimo de
 * clientes, no para Meta re-entregando eventos de estado).
 *
 * Auth propia de Meta, NUNCA `authenticate`/`verifyKoreApiKey`: handshake
 * `GET` (`hub.verify_token`) + firma `X-Hub-Signature-256` en `POST` — ver
 * loyalty-whatsapp-webhook.service.js para el detalle.
 */

const express = require('express');
const configService = require('../config/loyalty-config.service');
const { verificarVerifyToken, verificarFirma, procesarEventoEstados } = require('./loyalty-whatsapp-webhook.service');
const { logger } = require('../../../shared/utils/logger');

const router = express.Router();

/** Handshake de suscripción del webhook — se dispara UNA vez al configurar la URL en el
 *  dashboard de Meta (y cada vez que se re-verifica manualmente). Nunca revela nada en el 403:
 *  ni por qué falló, ni el valor esperado. */
router.get('/whatsapp-webhook', (req, res) => {
  (async () => {
    const modo = req.query['hub.mode'];
    const tokenRecibido = req.query['hub.verify_token'];
    const challenge = req.query['hub.challenge'];

    let esperado;
    try {
      ({ webhookVerifyToken: esperado } = await configService.obtenerOtpWhatsappConfig());
    } catch (err) {
      logger.error(`[loyalty-whatsapp-webhook] No se pudo leer OTP_WHATSAPP_WEBHOOK_VERIFY_TOKEN: ${err.message}`);
      return res.status(403).end();
    }

    if (modo !== 'subscribe' || !verificarVerifyToken(tokenRecibido, esperado)) {
      // Nunca loguear el token recibido completo (podría ser un secreto mal pegado por error) —
      // solo que el handshake falló, para poder detectar en producción que el verify token se
      // desincronizó con el dashboard de Meta (de lo contrario, queda 403 silencioso para siempre).
      logger.warn('[loyalty-whatsapp-webhook] Handshake GET rechazado: modo o verify_token inválido');
      return res.status(403).end();
    }

    // Texto plano, tal cual Meta lo mandó — NUNCA JSON acá, Meta espera el challenge crudo.
    res.status(200).type('text/plain').send(String(challenge ?? ''));
  })().catch((err) => {
    logger.error(`[loyalty-whatsapp-webhook] Error inesperado en handshake GET: ${err.message}`);
    res.status(403).end();
  });
});

/** Eventos de estado reales — firma HMAC validada contra el body crudo (ver `req.rawBody`,
 *  seteado por `express.json({verify})` en app.js). Responde 200 SIEMPRE y de inmediato tras
 *  validar la firma (Meta reintenta si no hay 200 en ~20s) — el procesamiento de `statuses[]`
 *  corre fire-and-forget, nunca bloquea la respuesta. */
router.post('/whatsapp-webhook', (req, res) => {
  (async () => {
    let appSecret;
    try {
      ({ appSecret } = await configService.obtenerOtpWhatsappConfig());
    } catch (err) {
      logger.error(`[loyalty-whatsapp-webhook] No se pudo leer OTP_WHATSAPP_APP_SECRET: ${err.message}`);
      return res.status(403).end();
    }

    const firmaValida = verificarFirma(req.rawBody, req.get('X-Hub-Signature-256'), appSecret);
    if (!firmaValida) {
      // Mismo criterio que el handshake GET: nunca loguear la firma/secreto, solo que no coincidió
      // — un App Secret desincronizado con Meta rompería esta feature para siempre sin este rastro.
      logger.warn('[loyalty-whatsapp-webhook] POST rechazado: firma X-Hub-Signature-256 inválida');
      return res.status(403).end();
    }

    res.status(200).end();
    // Fire-and-forget DESPUÉS de responder — un error acá ya no puede cambiar la respuesta HTTP,
    // y Meta no necesita esperar a que termine (ver docstring de procesarEventoEstados).
    procesarEventoEstados(req.body).catch((err) => {
      logger.error(`[loyalty-whatsapp-webhook] Error inesperado procesando statuses: ${err.message}`);
    });
  })().catch((err) => {
    logger.error(`[loyalty-whatsapp-webhook] Error inesperado en POST: ${err.message}`);
    if (!res.headersSent) res.status(403).end();
  });
});

module.exports = router;
