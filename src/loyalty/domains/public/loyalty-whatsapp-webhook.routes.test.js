'use strict';

// loyalty-whatsapp-webhook.routes.test.js — handshake GET (hub.verify_token) y validación de
// firma POST (X-Hub-Signature-256) contra el body crudo. `express.json({verify})` se replica acá
// igual que en app.js para que `req.rawBody` exista, mismo requisito que en producción.

jest.mock('../config/loyalty-config.service', () => ({
  obtenerOtpWhatsappConfig: jest.fn(),
}));
jest.mock('./loyalty-whatsapp-webhook.service', () => ({
  verificarVerifyToken: jest.fn(),
  verificarFirma: jest.fn(),
  procesarEventoEstados: jest.fn(),
}));
jest.mock('../../../shared/utils/logger', () => ({
  logger: { error: jest.fn(), warn: jest.fn() },
}));

const express = require('express');
const request = require('supertest');
const configService = require('./../config/loyalty-config.service');
const webhookService = require('./loyalty-whatsapp-webhook.service');
const { logger } = require('../../../shared/utils/logger');
const router = require('./loyalty-whatsapp-webhook.routes');

function buildApp() {
  const app = express();
  app.use(express.json({ verify: (req, res, buf) => { req.rawBody = buf; } }));
  app.use('/', router);
  return app;
}

const app = buildApp();

beforeEach(() => {
  jest.clearAllMocks();
  webhookService.procesarEventoEstados.mockResolvedValue(undefined);
});

describe('GET /whatsapp-webhook — handshake de suscripción', () => {
  test('hub.mode=subscribe + verify_token correcto: responde el challenge en texto plano, 200', async () => {
    configService.obtenerOtpWhatsappConfig.mockResolvedValue({ webhookVerifyToken: 'tok-esperado', appSecret: 'x' });
    webhookService.verificarVerifyToken.mockReturnValue(true);

    const res = await request(app).get('/whatsapp-webhook').query({
      'hub.mode': 'subscribe', 'hub.verify_token': 'tok-esperado', 'hub.challenge': 'challenge-123',
    });

    expect(res.status).toBe(200);
    expect(res.text).toBe('challenge-123');
    expect(webhookService.verificarVerifyToken).toHaveBeenCalledWith('tok-esperado', 'tok-esperado');
  });

  test('verify_token incorrecto: 403, nunca revela el challenge', async () => {
    configService.obtenerOtpWhatsappConfig.mockResolvedValue({ webhookVerifyToken: 'tok-esperado' });
    webhookService.verificarVerifyToken.mockReturnValue(false);

    const res = await request(app).get('/whatsapp-webhook').query({
      'hub.mode': 'subscribe', 'hub.verify_token': 'tok-incorrecto', 'hub.challenge': 'challenge-123',
    });

    expect(res.status).toBe(403);
    expect(res.text).not.toContain('challenge-123');
    // Fix CRITICAL (review resilience 2026-11-30): antes quedaba 403 silencioso, sin ningún
    // rastro — si el verify_token se desincroniza con Meta, esto es lo único que avisa en prod.
    expect(logger.warn).toHaveBeenCalled();
  });

  test('hub.mode distinto de "subscribe": 403 aunque el token sea correcto', async () => {
    configService.obtenerOtpWhatsappConfig.mockResolvedValue({ webhookVerifyToken: 'tok-esperado' });
    webhookService.verificarVerifyToken.mockReturnValue(true);

    const res = await request(app).get('/whatsapp-webhook').query({
      'hub.mode': 'unsubscribe', 'hub.verify_token': 'tok-esperado', 'hub.challenge': 'challenge-123',
    });

    expect(res.status).toBe(403);
  });

  test('falla al leer la config (ej. Postgres caído): 403, nunca 500', async () => {
    configService.obtenerOtpWhatsappConfig.mockRejectedValue(new Error('Postgres caído'));

    const res = await request(app).get('/whatsapp-webhook').query({
      'hub.mode': 'subscribe', 'hub.verify_token': 'cualquiera', 'hub.challenge': 'challenge-123',
    });

    expect(res.status).toBe(403);
  });
});

describe('POST /whatsapp-webhook — eventos de estado', () => {
  test('firma válida: 200 de inmediato, procesa los statuses', async () => {
    configService.obtenerOtpWhatsappConfig.mockResolvedValue({ appSecret: 'secreto' });
    webhookService.verificarFirma.mockReturnValue(true);

    const res = await request(app)
      .post('/whatsapp-webhook')
      .set('X-Hub-Signature-256', 'sha256=lo-que-sea-el-mock-no-lo-recalcula')
      .send({ entry: [{ changes: [{ value: { statuses: [{ id: 'wamid.1', status: 'delivered' }] } }] }] });

    expect(res.status).toBe(200);
    expect(webhookService.verificarFirma).toHaveBeenCalledWith(
      expect.any(Buffer), 'sha256=lo-que-sea-el-mock-no-lo-recalcula', 'secreto',
    );
    // procesarEventoEstados es fire-and-forget respecto a la respuesta — alcanza con confirmar
    // que se llamó, no hace falta esperar su resolución para que el test pase.
    expect(webhookService.procesarEventoEstados).toHaveBeenCalledWith(
      expect.objectContaining({ entry: expect.any(Array) }),
    );
  });

  test('firma inválida: 403, NUNCA procesa los statuses', async () => {
    configService.obtenerOtpWhatsappConfig.mockResolvedValue({ appSecret: 'secreto' });
    webhookService.verificarFirma.mockReturnValue(false);

    const res = await request(app)
      .post('/whatsapp-webhook')
      .set('X-Hub-Signature-256', 'sha256=firma-incorrecta')
      .send({ entry: [] });

    expect(res.status).toBe(403);
    expect(webhookService.procesarEventoEstados).not.toHaveBeenCalled();
    // Fix CRITICAL (review resilience 2026-11-30): mismo criterio que el handshake GET — un App
    // Secret desincronizado con Meta no debe fallar en silencio total.
    expect(logger.warn).toHaveBeenCalled();
  });

  test('sin header de firma: 403', async () => {
    configService.obtenerOtpWhatsappConfig.mockResolvedValue({ appSecret: 'secreto' });
    webhookService.verificarFirma.mockReturnValue(false);

    const res = await request(app).post('/whatsapp-webhook').send({ entry: [] });

    expect(res.status).toBe(403);
  });

  test('falla al leer la config: 403, nunca 500', async () => {
    configService.obtenerOtpWhatsappConfig.mockRejectedValue(new Error('Postgres caído'));

    const res = await request(app)
      .post('/whatsapp-webhook')
      .set('X-Hub-Signature-256', 'sha256=cualquiera')
      .send({ entry: [] });

    expect(res.status).toBe(403);
  });
});
