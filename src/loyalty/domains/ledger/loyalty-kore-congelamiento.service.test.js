'use strict';

/**
 * loyalty-kore-congelamiento.service.test.js — webhook Kore→Numo de congelamiento por
 * inactividad (cancelación de puntos + desactivación de tarjeta). Mismo patrón de mocking que
 * loyalty-kore-venta-retiro.service.test.js (modelos planos + sequelize.transaction invocando el
 * callback con una tx falsa) — `./loyalty-ledger.service` NO se mockea: corre real sobre los
 * mismos modelos mockeados, para no reimplementar `_aplicarMovimiento` en un doble.
 * `../cards/loyalty-card-audit.service` SÍ se mockea (es un colaborador externo, mismo criterio
 * que `registrarVentaFallida` en el test de venta-retiro).
 */

const { Transaction } = require('sequelize');

jest.mock('../../../shared/models/postgres', () => ({
  LoyaltyCard: { findOne: jest.fn(), findByPk: jest.fn() },
  LoyaltyPointsLedger: { findOne: jest.fn(), create: jest.fn() },
  LoyaltyAdjustmentReason: { findOne: jest.fn() },
}));
jest.mock('../../../config/database.postgres', () => ({
  sequelize: { transaction: jest.fn() },
}));
jest.mock('../cards/loyalty-card-audit.service', () => ({
  registrarCambioTarjeta: jest.fn(),
}));
jest.mock('../../../banks/shared/socket', () => ({
  emitToLoyaltyCard: jest.fn(),
  emitToAll: jest.fn(),
}));

const {
  LoyaltyCard, LoyaltyPointsLedger, LoyaltyAdjustmentReason,
} = require('../../../shared/models/postgres');
const { sequelize } = require('../../../config/database.postgres');
const { registrarCambioTarjeta } = require('../cards/loyalty-card-audit.service');
const { emitToLoyaltyCard, emitToAll } = require('../../../banks/shared/socket');
const congelamientoService = require('./loyalty-kore-congelamiento.service');

function makeCard(overrides = {}) {
  const card = {
    id: 'card-1', koreClienteId: 'KORE-CLI-001', telefono: '9511771923', saldoPuntos: '350.00', activa: true, ...overrides,
  };
  card.update = jest.fn(async (changes) => { Object.assign(card, changes); return card; });
  return card;
}

const KORE_CLIENTE_ID = 'KORE-CLI-001';
const TELEFONO = '9511771923';
const KORE_EVENTO_ID = 'KORE-EVT-001';

beforeEach(() => {
  jest.clearAllMocks();
  sequelize.transaction.mockImplementation(async (cb) => cb({}));
  LoyaltyPointsLedger.create.mockImplementation(async (data) => ({ ...data, saldoResultante: data.saldoResultante ?? '0.00' }));
  LoyaltyAdjustmentReason.findOne.mockResolvedValue({ id: 1, clave: 'congelamiento_inactividad', activo: true });
});

describe('procesarCongelamientoKore — validación', () => {
  it('400 si evento no es cancelacion_puntos ni desactivacion_tarjeta', async () => {
    await expect(congelamientoService.procesarCongelamientoKore({
      evento: 'otracosa', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO,
    })).rejects.toMatchObject({ statusCode: 400 });
  });

  it('400 si falta koreClienteId', async () => {
    await expect(congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO,
    })).rejects.toMatchObject({ statusCode: 400 });
  });

  it('400 si falta koreEventoId', async () => {
    await expect(congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreClienteId: KORE_CLIENTE_ID, telefono: TELEFONO,
    })).rejects.toMatchObject({ statusCode: 400 });
  });

  it('400 si falta telefono', async () => {
    await expect(congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID,
    })).rejects.toMatchObject({ statusCode: 400 });
  });

  it('400 si telefono tiene formato inválido', async () => {
    await expect(congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: '123',
    })).rejects.toMatchObject({ statusCode: 400 });
  });
});

describe('procesarCongelamientoKore — identidad (telefono obligatorio, no fallback)', () => {
  it('404 si no existe ninguna tarjeta con ese koreClienteId', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValue(null);
    LoyaltyCard.findOne.mockResolvedValue(null);
    await expect(congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO,
    })).rejects.toMatchObject({ statusCode: 404 });
  });

  it('409 si el telefono recibido no coincide con el de la tarjeta', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValue(null);
    LoyaltyCard.findOne.mockResolvedValue(makeCard({ telefono: '5559876543' }));
    await expect(congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO,
    })).rejects.toMatchObject({ statusCode: 409 });
  });
});

describe('procesarCongelamientoKore — cancelacion_puntos', () => {
  it('idempotente: responde yaCancelado:true sin resolver la tarjeta si el koreEventoId ya fue aplicado', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValue({ cardId: 'card-1', origen: 'kore', referenciaExterna: `congelamiento:${KORE_EVENTO_ID}` });

    const res = await congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO,
    });

    expect(res).toEqual({
      ok: true, evento: 'cancelacion_puntos', cardId: 'card-1', yaCancelado: true,
    });
    expect(LoyaltyCard.findOne).not.toHaveBeenCalled();
    expect(sequelize.transaction).not.toHaveBeenCalled();
  });

  it('resetea el saldo a 0 con un AJUSTE real cuando saldoPuntos > 0', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValue(null);
    const card = makeCard({ saldoPuntos: '350.00' });
    LoyaltyCard.findOne.mockResolvedValue(card);
    LoyaltyCard.findByPk.mockResolvedValue(card);

    const res = await congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO, motivo: 'Sin ventas en 6 meses',
    });

    expect(res).toEqual({
      ok: true, evento: 'cancelacion_puntos', cardId: 'card-1', puntosCancelados: '350.00', saldoResultante: 0,
    });
    expect(LoyaltyPointsLedger.create).toHaveBeenCalledWith(expect.objectContaining({
      tipo: 'AJUSTE',
      puntos: '-350.00',
      origen: 'kore',
      referenciaExterna: `congelamiento:${KORE_EVENTO_ID}`,
      reasonId: 1,
      justificacion: expect.stringContaining('Sin ventas en 6 meses'),
    }), { transaction: {} });
    expect(card.saldoPuntos).toBe('0.00');
    expect(emitToLoyaltyCard).toHaveBeenCalledWith('card-1', 'lealtad-tarjeta:actualizada', { cardId: 'card-1', motivo: 'congelamiento-kore' });
  });

  it('no escribe nada si la tarjeta ya está en saldo 0 (yaEnCero)', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValue(null);
    const card = makeCard({ saldoPuntos: '0.00' });
    LoyaltyCard.findOne.mockResolvedValue(card);
    LoyaltyCard.findByPk.mockResolvedValue(card);

    const res = await congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO,
    });

    expect(res).toEqual({
      ok: true, evento: 'cancelacion_puntos', cardId: 'card-1', puntosCancelados: 0, saldoResultante: 0, yaEnCero: true,
    });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
    expect(emitToLoyaltyCard).not.toHaveBeenCalled();
  });

  it('carrera benigna: SequelizeUniqueConstraintError al insertar responde yaCancelado:true', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValue(null);
    const card = makeCard({ saldoPuntos: '100.00' });
    LoyaltyCard.findOne.mockResolvedValue(card);
    LoyaltyCard.findByPk.mockResolvedValue(card);
    const err = new Error('duplicate key'); err.name = 'SequelizeUniqueConstraintError';
    LoyaltyPointsLedger.create.mockRejectedValue(err);

    const res = await congelamientoService.procesarCongelamientoKore({
      evento: 'cancelacion_puntos', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO,
    });

    expect(res).toEqual({
      ok: true, evento: 'cancelacion_puntos', cardId: 'card-1', yaCancelado: true,
    });
  });
});

describe('procesarCongelamientoKore — desactivacion_tarjeta', () => {
  it('pone activa:false y deja rastro en LoyaltyCardAuditLog', async () => {
    const card = makeCard({ activa: true });
    LoyaltyCard.findOne.mockResolvedValue(card);

    const res = await congelamientoService.procesarCongelamientoKore({
      evento: 'desactivacion_tarjeta', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO,
    });

    expect(res).toEqual({ ok: true, evento: 'desactivacion_tarjeta', cardId: 'card-1' });
    expect(card.activa).toBe(false);
    expect(registrarCambioTarjeta).toHaveBeenCalledWith(expect.objectContaining({
      cardId: 'card-1', accion: 'webhook_kore_desactivacion', origen: 'kore',
    }));
    expect(emitToAll).toHaveBeenCalledWith('lealtad-cliente-kore:actualizado', { cardId: 'card-1' });
  });

  it('idempotente: responde yaDesactivada:true sin tocar nada si ya estaba inactiva', async () => {
    const card = makeCard({ activa: false });
    LoyaltyCard.findOne.mockResolvedValue(card);

    const res = await congelamientoService.procesarCongelamientoKore({
      evento: 'desactivacion_tarjeta', koreClienteId: KORE_CLIENTE_ID, koreEventoId: KORE_EVENTO_ID, telefono: TELEFONO,
    });

    expect(res).toEqual({
      ok: true, evento: 'desactivacion_tarjeta', cardId: 'card-1', yaDesactivada: true,
    });
    expect(card.update).not.toHaveBeenCalled();
    expect(registrarCambioTarjeta).not.toHaveBeenCalled();
  });
});

describe('procesarLoteCongelamientoKore', () => {
  it('400 si no es un arreglo', async () => {
    await expect(congelamientoService.procesarLoteCongelamientoKore({})).rejects.toThrow('arreglo no vacío');
  });

  it('400 si el arreglo viene vacío', async () => {
    await expect(congelamientoService.procesarLoteCongelamientoKore([])).rejects.toThrow('arreglo no vacío');
  });

  it('400 si supera el máximo de 100 por lote', async () => {
    const lote = Array.from({ length: 101 }, (_, i) => ({ evento: 'desactivacion_tarjeta', koreClienteId: `KORE-CLI-${i}`, telefono: TELEFONO }));
    await expect(congelamientoService.procesarLoteCongelamientoKore(lote)).rejects.toThrow('No se pueden procesar más de 100');
  });

  it('procesa cada tarjeta en serie, un error en una NO aborta el resto del lote (desactivacion_tarjeta)', async () => {
    const cardOk = makeCard({ id: 'card-ok', koreClienteId: 'KORE-CLI-OK', telefono: TELEFONO, activa: true });
    const cardConflicto = makeCard({ id: 'card-conflicto', koreClienteId: 'KORE-CLI-CONFLICTO', telefono: '9510000000', activa: true });
    LoyaltyCard.findOne
      .mockResolvedValueOnce(cardOk)
      .mockResolvedValueOnce(cardConflicto);

    const res = await congelamientoService.procesarLoteCongelamientoKore([
      { evento: 'desactivacion_tarjeta', koreClienteId: 'KORE-CLI-OK', telefono: TELEFONO },
      { evento: 'desactivacion_tarjeta', koreClienteId: 'KORE-CLI-CONFLICTO', telefono: TELEFONO }, // no coincide con cardConflicto.telefono
    ]);

    expect(res.resultados).toHaveLength(2);
    expect(res.resultados[0]).toEqual({
      koreClienteId: 'KORE-CLI-OK', success: true, ok: true, evento: 'desactivacion_tarjeta', cardId: 'card-ok',
    });
    expect(res.resultados[1]).toMatchObject({ koreClienteId: 'KORE-CLI-CONFLICTO', success: false, statusCode: 409 });
    expect(res.resultados[1].error).toMatch(/no coincide/);
    expect(cardOk.activa).toBe(false);
  });

  it('cada ítem inválido del lote queda como success:false sin tumbar el resto', async () => {
    const cardOk = makeCard({ id: 'card-ok', koreClienteId: 'KORE-CLI-OK', telefono: TELEFONO, activa: true });
    LoyaltyCard.findOne.mockResolvedValueOnce(cardOk);

    const res = await congelamientoService.procesarLoteCongelamientoKore([
      { evento: 'desactivacion_tarjeta', koreClienteId: '', telefono: TELEFONO },
      { evento: 'desactivacion_tarjeta', koreClienteId: 'KORE-CLI-OK', telefono: TELEFONO },
    ]);

    expect(res.resultados[0]).toMatchObject({ success: false, statusCode: 400 });
    expect(res.resultados[1]).toMatchObject({ success: true, cardId: 'card-ok' });
  });

  it('lote mixto: un ítem cancelacion_puntos exitoso y un ítem desactivacion_tarjeta exitoso, cada uno por su propio camino', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValue(null);
    const cardPuntos = makeCard({ id: 'card-puntos', koreClienteId: 'KORE-CLI-PUNTOS', telefono: TELEFONO, saldoPuntos: '200.00' });
    const cardTarjeta = makeCard({ id: 'card-tarjeta', koreClienteId: 'KORE-CLI-TARJETA', telefono: TELEFONO, activa: true });
    LoyaltyCard.findOne
      .mockResolvedValueOnce(cardPuntos)
      .mockResolvedValueOnce(cardTarjeta);
    LoyaltyCard.findByPk.mockResolvedValueOnce(cardPuntos);

    const res = await congelamientoService.procesarLoteCongelamientoKore([
      {
        evento: 'cancelacion_puntos', koreClienteId: 'KORE-CLI-PUNTOS', telefono: TELEFONO, koreEventoId: 'KORE-EVT-LOTE-1',
      },
      { evento: 'desactivacion_tarjeta', koreClienteId: 'KORE-CLI-TARJETA', telefono: TELEFONO },
    ]);

    expect(res.resultados).toHaveLength(2);
    expect(res.resultados[0]).toMatchObject({
      koreClienteId: 'KORE-CLI-PUNTOS', success: true, evento: 'cancelacion_puntos', cardId: 'card-puntos', puntosCancelados: '200.00',
    });
    expect(res.resultados[1]).toMatchObject({
      koreClienteId: 'KORE-CLI-TARJETA', success: true, evento: 'desactivacion_tarjeta', cardId: 'card-tarjeta',
    });
    expect(cardPuntos.saldoPuntos).toBe('0.00');
    expect(cardTarjeta.activa).toBe(false);
  });

  it('400 si un ítem cancelacion_puntos no trae koreEventoId, sin abortar el resto del lote', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValue(null);
    const cardOk = makeCard({ id: 'card-ok', koreClienteId: 'KORE-CLI-OK', telefono: TELEFONO, activa: true });
    LoyaltyCard.findOne.mockResolvedValueOnce(cardOk);

    const res = await congelamientoService.procesarLoteCongelamientoKore([
      { evento: 'cancelacion_puntos', koreClienteId: 'KORE-CLI-SIN-EVENTO', telefono: TELEFONO },
      { evento: 'desactivacion_tarjeta', koreClienteId: 'KORE-CLI-OK', telefono: TELEFONO },
    ]);

    expect(res.resultados[0]).toMatchObject({ koreClienteId: 'KORE-CLI-SIN-EVENTO', success: false, statusCode: 400 });
    expect(res.resultados[0].error).toMatch(/koreEventoId/);
    expect(res.resultados[1]).toMatchObject({ success: true, cardId: 'card-ok' });
  });

  it('400 si evento es inválido/desconocido en un ítem del lote, sin abortar el resto', async () => {
    const cardOk = makeCard({ id: 'card-ok', koreClienteId: 'KORE-CLI-OK', telefono: TELEFONO, activa: true });
    LoyaltyCard.findOne.mockResolvedValueOnce(cardOk);

    const res = await congelamientoService.procesarLoteCongelamientoKore([
      { evento: 'otracosa', koreClienteId: 'KORE-CLI-RARO', telefono: TELEFONO },
      { evento: 'desactivacion_tarjeta', koreClienteId: 'KORE-CLI-OK', telefono: TELEFONO },
    ]);

    expect(res.resultados[0]).toMatchObject({ koreClienteId: 'KORE-CLI-RARO', success: false, statusCode: 400 });
    expect(res.resultados[0].error).toMatch(/evento inválido/);
    expect(res.resultados[1]).toMatchObject({ success: true, cardId: 'card-ok' });
  });
});
