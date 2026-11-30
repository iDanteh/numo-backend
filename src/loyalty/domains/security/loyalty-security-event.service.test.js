'use strict';

// loyalty-security-event.service.test.js (2026-11-13, pedido explícito del usuario) — lectura de
// LoyaltySecurityEvent para auditoría de los flujos OTP (consulta pública y canje con Kore). Nunca
// expone el código en sí (no existe en el modelo) — eso es a propósito, ver docstring del service.

jest.mock('../../../shared/models/postgres', () => ({
  LoyaltySecurityEvent: { findAndCountAll: jest.fn() },
  LoyaltyWhatsappDeliveryStatus: { findAll: jest.fn() },
}));

const { Op } = require('sequelize');
const { LoyaltySecurityEvent, LoyaltyWhatsappDeliveryStatus } = require('../../../shared/models/postgres');
const { listarEventosSeguridad } = require('./loyalty-security-event.service');

beforeEach(() => {
  jest.clearAllMocks();
  // Default: ningún evento trae wamid — la mayoría de los tests no ejercitan el estado de
  // entrega (ver describe dedicado más abajo), así que no deberían disparar la segunda query.
  LoyaltyWhatsappDeliveryStatus.findAll.mockResolvedValue([]);
});

describe('listarEventosSeguridad', () => {
  test('sin filtros, devuelve los últimos eventos con el límite default (100), sin wamid → estadoEntrega null y sin consultar LoyaltyWhatsappDeliveryStatus', async () => {
    LoyaltySecurityEvent.findAndCountAll.mockResolvedValue({ count: 3, rows: [{ id: 1 }, { id: 2 }, { id: 3 }] });

    const resultado = await listarEventosSeguridad();

    expect(resultado).toEqual({
      total: 3,
      eventos: [
        { id: 1, estadoEntrega: null, codigoErrorEntrega: null },
        { id: 2, estadoEntrega: null, codigoErrorEntrega: null },
        { id: 3, estadoEntrega: null, codigoErrorEntrega: null },
      ],
    });
    expect(LoyaltyWhatsappDeliveryStatus.findAll).not.toHaveBeenCalled();
    expect(LoyaltySecurityEvent.findAndCountAll).toHaveBeenCalledWith(expect.objectContaining({
      where: {},
      order: [['createdAt', 'DESC']],
      limit: 100,
      offset: 0,
    }));
  });

  test('instancia real de Sequelize (columnas como getters del prototipo, no propiedades propias de la fila): se leen igual con .get({ plain: true }) — regresión del bug real 2026-11-30 donde {...evento} perdía todos los campos', async () => {
    class FilaFalsaSequelize {
      constructor(datos) { this._valores = datos; }
      get(opts) { return opts && opts.plain ? { ...this._valores } : this; }
    }
    for (const campo of ['id', 'telefono', 'tipo', 'resultado', 'motivo', 'createdAt', 'wamid']) {
      Object.defineProperty(FilaFalsaSequelize.prototype, campo, {
        enumerable: true,
        get() { return this._valores[campo]; },
      });
    }
    const fecha = new Date('2026-11-30T14:49:00Z');
    const fila = new FilaFalsaSequelize({
      id: 1, telefono: '9511314958', tipo: 'solicitud_codigo_canje',
      resultado: 'exito', motivo: null, createdAt: fecha, wamid: null,
    });
    // Control: igual que con una instancia real de Sequelize, el spread NO trae las columnas
    // (viven como getters en el prototipo, no como propiedades propias de la fila).
    expect(Object.keys({ ...fila })).not.toContain('telefono');

    LoyaltySecurityEvent.findAndCountAll.mockResolvedValue({ count: 1, rows: [fila] });

    const resultado = await listarEventosSeguridad();

    expect(resultado.eventos[0]).toEqual({
      id: 1, telefono: '9511314958', tipo: 'solicitud_codigo_canje',
      resultado: 'exito', motivo: null, createdAt: fecha, wamid: null,
      estadoEntrega: null, codigoErrorEntrega: null,
    });
  });

  test('evento con wamid y estado de entrega registrado: lo adjunta por fila', async () => {
    LoyaltySecurityEvent.findAndCountAll.mockResolvedValue({
      count: 2,
      rows: [{ id: 1, wamid: 'wamid.a' }, { id: 2, wamid: null }],
    });
    LoyaltyWhatsappDeliveryStatus.findAll.mockResolvedValue([
      { wamid: 'wamid.a', estado: 'delivered', codigoError: null },
    ]);

    const resultado = await listarEventosSeguridad();

    expect(resultado.eventos).toEqual([
      { id: 1, wamid: 'wamid.a', estadoEntrega: 'delivered', codigoErrorEntrega: null },
      { id: 2, wamid: null, estadoEntrega: null, codigoErrorEntrega: null },
    ]);
    expect(LoyaltyWhatsappDeliveryStatus.findAll).toHaveBeenCalledWith({ where: { wamid: ['wamid.a'] } });
  });

  test('wamid sin ningún estado de entrega recibido todavía: estadoEntrega null', async () => {
    LoyaltySecurityEvent.findAndCountAll.mockResolvedValue({ count: 1, rows: [{ id: 1, wamid: 'wamid.sin-webhook' }] });
    LoyaltyWhatsappDeliveryStatus.findAll.mockResolvedValue([]);

    const resultado = await listarEventosSeguridad();

    expect(resultado.eventos[0]).toEqual({ id: 1, wamid: 'wamid.sin-webhook', estadoEntrega: null, codigoErrorEntrega: null });
  });

  test('filtra por teléfono, tipo y resultado', async () => {
    LoyaltySecurityEvent.findAndCountAll.mockResolvedValue({ count: 0, rows: [] });

    await listarEventosSeguridad({ telefono: '5512345678', tipo: 'solicitud_codigo_canje', resultado: 'fallo' });

    expect(LoyaltySecurityEvent.findAndCountAll).toHaveBeenCalledWith(expect.objectContaining({
      where: { telefono: '5512345678', tipo: 'solicitud_codigo_canje', resultado: 'fallo' },
    }));
  });

  test('resultado inválido (ni exito ni fallo) → BadRequestError, nunca llega a la base', async () => {
    await expect(listarEventosSeguridad({ resultado: 'otracosa' })).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltySecurityEvent.findAndCountAll).not.toHaveBeenCalled();
  });

  test('desde/hasta arman un rango en createdAt con Op.gte/Op.lte', async () => {
    LoyaltySecurityEvent.findAndCountAll.mockResolvedValue({ count: 0, rows: [] });

    await listarEventosSeguridad({ desde: '2026-11-01', hasta: '2026-11-13' });

    const [{ where }] = LoyaltySecurityEvent.findAndCountAll.mock.calls[0];
    expect(where.createdAt[Op.gte]).toEqual(new Date('2026-11-01'));
    expect(where.createdAt[Op.lte]).toEqual(new Date('2026-11-13'));
  });

  test('fecha inválida en "desde" → BadRequestError, nunca llega a la base', async () => {
    await expect(listarEventosSeguridad({ desde: 'no-es-una-fecha' })).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltySecurityEvent.findAndCountAll).not.toHaveBeenCalled();
  });

  test('limit por encima del máximo (500) se recorta', async () => {
    LoyaltySecurityEvent.findAndCountAll.mockResolvedValue({ count: 0, rows: [] });

    await listarEventosSeguridad({ limit: 9999 });

    expect(LoyaltySecurityEvent.findAndCountAll).toHaveBeenCalledWith(expect.objectContaining({ limit: 500 }));
  });

  test('offset se respeta para paginar', async () => {
    LoyaltySecurityEvent.findAndCountAll.mockResolvedValue({ count: 0, rows: [] });

    await listarEventosSeguridad({ offset: 50 });

    expect(LoyaltySecurityEvent.findAndCountAll).toHaveBeenCalledWith(expect.objectContaining({ offset: 50 }));
  });

  test('nunca pide ni devuelve el código en texto plano (no existe esa columna en el modelo)', async () => {
    LoyaltySecurityEvent.findAndCountAll.mockResolvedValue({
      count: 1,
      rows: [{ id: 1, telefono: '5512345678', tipo: 'confirmacion_codigo_canje', resultado: 'exito', motivo: null, createdAt: new Date() }],
    });

    const resultado = await listarEventosSeguridad();

    expect(JSON.stringify(resultado)).not.toMatch(/codigo.{0,3}:.{0,3}"\d{6}"/i);
  });
});
