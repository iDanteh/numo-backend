'use strict';

// loyalty-whatsapp-webhook.service.test.js — verificación de firma/verify-token y el upsert de
// estados de entrega (sent/delivered/read/failed) correlacionados por wamid.

jest.mock('../../../shared/models/postgres', () => ({
  LoyaltyWhatsappDeliveryStatus: { findOrCreate: jest.fn() },
}));
jest.mock('../../../shared/utils/logger', () => ({
  logger: { error: jest.fn(), warn: jest.fn(), info: jest.fn() },
}));

const crypto = require('crypto');
const { LoyaltyWhatsappDeliveryStatus } = require('../../../shared/models/postgres');
const { logger } = require('../../../shared/utils/logger');
const { verificarVerifyToken, verificarFirma, procesarEventoEstados } = require('./loyalty-whatsapp-webhook.service');

beforeEach(() => jest.clearAllMocks());

describe('verificarVerifyToken', () => {
  test('coincide exacto → true', () => {
    expect(verificarVerifyToken('tok-123', 'tok-123')).toBe(true);
  });

  test('no coincide → false', () => {
    expect(verificarVerifyToken('tok-123', 'otro-tok')).toBe(false);
  });

  test('esperado vacío/null (webhook sin configurar todavía) → false, nunca valida contra nada', () => {
    expect(verificarVerifyToken('cualquier-cosa', null)).toBe(false);
    expect(verificarVerifyToken('cualquier-cosa', '')).toBe(false);
  });

  test('recibido ausente → false', () => {
    expect(verificarVerifyToken(undefined, 'tok-123')).toBe(false);
  });
});

describe('verificarFirma', () => {
  const APP_SECRET = 'app-secret-de-prueba';
  const BODY = Buffer.from(JSON.stringify({ entry: [] }));

  function firmar(body, secret) {
    return `sha256=${crypto.createHmac('sha256', secret).update(body).digest('hex')}`;
  }

  test('firma correcta (recalculada con el mismo appSecret) → true', () => {
    expect(verificarFirma(BODY, firmar(BODY, APP_SECRET), APP_SECRET)).toBe(true);
  });

  test('firma de otro appSecret → false', () => {
    expect(verificarFirma(BODY, firmar(BODY, 'otro-secreto'), APP_SECRET)).toBe(false);
  });

  test('body alterado respecto al firmado → false', () => {
    const firmaOriginal = firmar(BODY, APP_SECRET);
    expect(verificarFirma(Buffer.from(JSON.stringify({ entry: ['alterado'] })), firmaOriginal, APP_SECRET)).toBe(false);
  });

  test('header sin el prefijo "sha256=" → false', () => {
    const hashCrudo = crypto.createHmac('sha256', APP_SECRET).update(BODY).digest('hex');
    expect(verificarFirma(BODY, hashCrudo, APP_SECRET)).toBe(false);
  });

  test('rawBody/header/appSecret ausentes → false, nunca lanza', () => {
    expect(verificarFirma(null, firmar(BODY, APP_SECRET), APP_SECRET)).toBe(false);
    expect(verificarFirma(BODY, null, APP_SECRET)).toBe(false);
    expect(verificarFirma(BODY, firmar(BODY, APP_SECRET), null)).toBe(false);
  });
});

describe('procesarEventoEstados', () => {
  function payload(statuses) {
    return { entry: [{ changes: [{ value: { statuses } }] }] };
  }

  test('wamid nuevo: crea la fila con el estado recibido vía defaults, no llama a update (ya quedó aplicado)', async () => {
    const fila = { update: jest.fn() };
    LoyaltyWhatsappDeliveryStatus.findOrCreate.mockResolvedValue([fila, true]);

    await procesarEventoEstados(payload([
      { id: 'wamid.1', status: 'delivered', recipient_id: '5215512345678', timestamp: '1700000000' },
    ]));

    expect(LoyaltyWhatsappDeliveryStatus.findOrCreate).toHaveBeenCalledWith({
      where:    { wamid: 'wamid.1' },
      defaults: {
        wamid: 'wamid.1', estado: 'delivered', codigoError: null, telefono: '5215512345678',
        ultimoTimestampMeta: '1700000000',
      },
    });
    expect(fila.update).not.toHaveBeenCalled();
  });

  test('wamid ya existente: el estado más reciente pisa al anterior (sent → delivered), sin tocar telefono', async () => {
    const fila = { update: jest.fn(), ultimoTimestampMeta: null };
    LoyaltyWhatsappDeliveryStatus.findOrCreate.mockResolvedValue([fila, false]);

    await procesarEventoEstados(payload([{ id: 'wamid.2', status: 'delivered', recipient_id: '5215512345678' }]));

    expect(fila.update).toHaveBeenCalledWith({ estado: 'delivered', codigoError: null });
  });

  test('telefono NUNCA se sobreescribe en update() aunque el webhook mande recipient_id (evita corromper el formato de 10 dígitos)', async () => {
    const fila = { update: jest.fn(), ultimoTimestampMeta: null, telefono: '5512345678' };
    LoyaltyWhatsappDeliveryStatus.findOrCreate.mockResolvedValue([fila, false]);

    await procesarEventoEstados(payload([{ id: 'wamid.tel', status: 'sent', recipient_id: '5215512345678' }]));

    const argumentoUpdate = fila.update.mock.calls[0][0];
    expect(argumentoUpdate).not.toHaveProperty('telefono');
  });

  test('evento fuera de orden (timestamp más viejo que el ya guardado): se descarta, no actualiza estado', async () => {
    const fila = { update: jest.fn(), ultimoTimestampMeta: '1700000100' };
    LoyaltyWhatsappDeliveryStatus.findOrCreate.mockResolvedValue([fila, false]);

    await procesarEventoEstados(payload([{ id: 'wamid.viejo', status: 'sent', timestamp: '1700000050' }]));

    expect(fila.update).not.toHaveBeenCalled();
    expect(logger.info).toHaveBeenCalled();
  });

  test('evento con timestamp más nuevo que el guardado: actualiza y guarda el nuevo timestamp', async () => {
    const fila = { update: jest.fn(), ultimoTimestampMeta: '1700000050' };
    LoyaltyWhatsappDeliveryStatus.findOrCreate.mockResolvedValue([fila, false]);

    await procesarEventoEstados(payload([{ id: 'wamid.nuevo', status: 'read', timestamp: '1700000100' }]));

    expect(fila.update).toHaveBeenCalledWith({ estado: 'read', codigoError: null, ultimoTimestampMeta: 1700000100 });
  });

  test('sin timestamp previo guardado (null): aplica el update igual, sin bloquear por falta de dato', async () => {
    const fila = { update: jest.fn(), ultimoTimestampMeta: null };
    LoyaltyWhatsappDeliveryStatus.findOrCreate.mockResolvedValue([fila, false]);

    await procesarEventoEstados(payload([{ id: 'wamid.sin-previo', status: 'delivered', timestamp: '1700000100' }]));

    expect(fila.update).toHaveBeenCalledWith({ estado: 'delivered', codigoError: null, ultimoTimestampMeta: 1700000100 });
  });

  test('estado failed con errors[]: codigoError se extrae del primer error', async () => {
    const fila = { update: jest.fn(), ultimoTimestampMeta: null };
    LoyaltyWhatsappDeliveryStatus.findOrCreate.mockResolvedValue([fila, false]);

    await procesarEventoEstados(payload([
      { id: 'wamid.3', status: 'failed', errors: [{ code: 131026, title: 'Message undeliverable' }] },
    ]));

    expect(fila.update).toHaveBeenCalledWith(expect.objectContaining({ estado: 'failed', codigoError: '131026' }));
  });

  test('varios statuses en un mismo payload: aplica cada uno', async () => {
    const fila = { update: jest.fn() };
    LoyaltyWhatsappDeliveryStatus.findOrCreate.mockResolvedValue([fila, true]);

    await procesarEventoEstados(payload([
      { id: 'wamid.a', status: 'sent' },
      { id: 'wamid.b', status: 'read' },
    ]));

    expect(LoyaltyWhatsappDeliveryStatus.findOrCreate).toHaveBeenCalledTimes(2);
  });

  test('payload con forma inesperada (sin entry/changes/statuses): no lanza, no toca la base', async () => {
    await expect(procesarEventoEstados({})).resolves.toBeUndefined();
    await expect(procesarEventoEstados(null)).resolves.toBeUndefined();
    expect(LoyaltyWhatsappDeliveryStatus.findOrCreate).not.toHaveBeenCalled();
  });

  test('un status sin wamid o sin status: se ignora, no llama a la base para esa entrada', async () => {
    await procesarEventoEstados(payload([{ status: 'sent' }, { id: 'wamid.sin-estado' }]));

    expect(LoyaltyWhatsappDeliveryStatus.findOrCreate).not.toHaveBeenCalled();
  });

  test('un fallo de DB en un status no detiene el procesamiento de los demás (fire-and-forget por ítem)', async () => {
    const filaOk = { update: jest.fn(), ultimoTimestampMeta: null };
    LoyaltyWhatsappDeliveryStatus.findOrCreate
      .mockRejectedValueOnce(new Error('DB caída'))
      .mockResolvedValueOnce([filaOk, false]);

    await procesarEventoEstados(payload([
      { id: 'wamid.falla', status: 'sent' },
      { id: 'wamid.ok', status: 'sent' },
    ]));

    expect(logger.error).toHaveBeenCalled();
    expect(filaOk.update).toHaveBeenCalled();
  });
});
