'use strict';

// conciliacionBorradorCron.test.js — conciliacion-bancaria-persistencia-sin-estado-
// cuenta (sesión 2026-12-29, batch 2). Mismo patrón de mocking que
// numoShopifyMatchCron.test.js (node-cron mockeado, modelos Mongo automockeados) —
// conciliacion-borrador.service se mockea completo: este archivo prueba la LÓGICA
// DEL CRON (qué banco+mes procesa, aislamiento de errores), no el servicio en sí
// (ya cubierto por conciliacion-borrador.service.test.js).
jest.mock('node-cron', () => ({ schedule: jest.fn(() => ({ stop: jest.fn() })) }));
jest.mock('../domains/banks/BankMovement.model');
jest.mock('../domains/banks/ConciliacionRealRun.model');
jest.mock('../domains/banks/conciliacion-borrador.service', () => ({ tomarSnapshotBorrador: jest.fn() }));

const cron = require('node-cron');
const BankMovement = require('../domains/banks/BankMovement.model');
const ConciliacionRealRun = require('../domains/banks/ConciliacionRealRun.model');
const { tomarSnapshotBorrador } = require('../domains/banks/conciliacion-borrador.service');
const { tomarSnapshotsBorradorDelDia } = require('./conciliacionBorradorCron');

describe('conciliacionBorradorCron — registro del cron', () => {
  test('se registra a las 8PM hora México (cierre de jornada)', () => {
    expect(cron.schedule).toHaveBeenCalledWith('0 20 * * *', expect.any(Function), { timezone: 'America/Mexico_City' });
  });
});

describe('tomarSnapshotsBorradorDelDia', () => {
  beforeEach(() => jest.clearAllMocks());

  test('excluye banco+mes con ConciliacionRealRun "aplicada" -- ya no está "sin estado de cuenta"', async () => {
    BankMovement.aggregate.mockResolvedValue([
      { _id: { banco: 'BBVA', year: 2026, month: 12 } },
      { _id: { banco: 'Banamex', year: 2026, month: 11 } },
    ]);
    ConciliacionRealRun.find.mockReturnValue({
      lean: jest.fn().mockResolvedValue([{ banco: 'BBVA', year: 2026, month: 12 }]),
    });
    tomarSnapshotBorrador.mockResolvedValue({ _id: 'borrador-1' });

    const resultado = await tomarSnapshotsBorradorDelDia();

    expect(tomarSnapshotBorrador).toHaveBeenCalledTimes(1);
    expect(tomarSnapshotBorrador).toHaveBeenCalledWith(
      'Banamex', 2026, 11, expect.objectContaining({ nombre: expect.any(String) }), 'cron', null,
    );
    expect(resultado).toEqual({ procesados: 1, fallidos: 0 });
  });

  test('sin ninguna combinación banco+mes (sin movimientos activos) -> no llama tomarSnapshotBorrador, no lanza', async () => {
    BankMovement.aggregate.mockResolvedValue([]);
    ConciliacionRealRun.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([]) });

    const resultado = await tomarSnapshotsBorradorDelDia();

    expect(tomarSnapshotBorrador).not.toHaveBeenCalled();
    expect(resultado).toEqual({ procesados: 0, fallidos: 0 });
  });

  test('un banco+mes que falla NO aborta los demás (aislamiento de errores, nunca lanza)', async () => {
    BankMovement.aggregate.mockResolvedValue([
      { _id: { banco: 'BBVA', year: 2026, month: 12 } },
      { _id: { banco: 'Banamex', year: 2026, month: 11 } },
    ]);
    ConciliacionRealRun.find.mockReturnValue({ lean: jest.fn().mockResolvedValue([]) });
    tomarSnapshotBorrador
      .mockRejectedValueOnce(new Error('Mongo caído'))
      .mockResolvedValueOnce({ _id: 'borrador-2' });

    const resultado = await expect(tomarSnapshotsBorradorDelDia()).resolves.toEqual({ procesados: 1, fallidos: 1 });
    expect(tomarSnapshotBorrador).toHaveBeenCalledTimes(2);
    return resultado;
  });

  test('error en la agregación de BankMovement -> no lanza, 0 procesados', async () => {
    BankMovement.aggregate.mockRejectedValue(new Error('Mongo caído'));

    const resultado = await tomarSnapshotsBorradorDelDia();

    expect(resultado).toEqual({ procesados: 0, fallidos: 0 });
    expect(tomarSnapshotBorrador).not.toHaveBeenCalled();
  });

  test('error consultando ConciliacionRealRun -> no lanza, 0 procesados, no llama tomarSnapshotBorrador', async () => {
    BankMovement.aggregate.mockResolvedValue([{ _id: { banco: 'BBVA', year: 2026, month: 12 } }]);
    ConciliacionRealRun.find.mockReturnValue({ lean: jest.fn().mockRejectedValue(new Error('Mongo caído')) });

    const resultado = await tomarSnapshotsBorradorDelDia();

    expect(resultado).toEqual({ procesados: 0, fallidos: 0 });
    expect(tomarSnapshotBorrador).not.toHaveBeenCalled();
  });
});
