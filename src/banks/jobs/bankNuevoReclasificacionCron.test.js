'use strict';

// bankNuevoReclasificacionCron.js#reclasificarNuevos() — exportada aparte del
// cron.schedule() de arriba justo para poder testearla sin esperar al cron real
// (mismo criterio que cualquier job de banks/jobs que exporta su función interna).
// Mismo patrón que satSyncJob.clusterGate.test.js: node-cron real deja un timer vivo que
// nunca cierra Jest — se reemplaza por un fake sin side-effects de scheduling real.
jest.mock('node-cron', () => ({ schedule: jest.fn(() => ({ stop: jest.fn() })) }));
jest.mock('../domains/banks/BankMovement.model');
jest.mock('../domains/banks/bank-rules.service');
jest.mock('../../shared/services/global-config.service');

const BankMovement  = require('../domains/banks/BankMovement.model');
const rulesService   = require('../domains/banks/bank-rules.service');
const { getValue }   = require('../../shared/services/global-config.service');
const { reclasificarNuevos } = require('./bankNuevoReclasificacionCron');

beforeEach(() => {
  jest.clearAllMocks();
  jest.spyOn(console, 'log').mockImplementation(() => {});
  jest.spyOn(console, 'error').mockImplementation(() => {});
});

afterEach(() => {
  console.log.mockRestore();
  console.error.mockRestore();
});

describe('reclasificarNuevos()', () => {
  test('sin bancos con "nuevo" vencido: no llama a applyRules', async () => {
    getValue.mockResolvedValue('1');
    BankMovement.distinct.mockResolvedValue([]);

    await reclasificarNuevos();

    expect(rulesService.applyRules).not.toHaveBeenCalled();
  });

  test('DIAS_GRACIA_NUEVO inválido (no numérico): aborta sin llamar a distinct/applyRules', async () => {
    getValue.mockResolvedValue('no-es-numero');

    await reclasificarNuevos();

    expect(BankMovement.distinct).not.toHaveBeenCalled();
    expect(rulesService.applyRules).not.toHaveBeenCalled();
  });

  test('con bancos pendientes: llama applyRules por cada banco con matchExtra status:nuevo + corte de fecha', async () => {
    getValue.mockResolvedValue('1');
    BankMovement.distinct.mockResolvedValue(['BBVA', 'Banamex']);
    rulesService.applyRules.mockResolvedValue({ actualizados: 3, sinCambio: 0 });

    await reclasificarNuevos();

    expect(rulesService.applyRules).toHaveBeenCalledTimes(2);
    for (const banco of ['BBVA', 'Banamex']) {
      expect(rulesService.applyRules).toHaveBeenCalledWith(banco, {
        matchExtra: { status: 'nuevo', createdAt: { $lt: expect.any(Date) } },
      });
    }
  });

  test('corte de fecha: SOLO la fecha de hoy menos DIAS_GRACIA_NUEVO, sin horas/minutos (pedido explícito del usuario)', async () => {
    getValue.mockResolvedValue('3');
    BankMovement.distinct.mockResolvedValue(['BBVA']);
    rulesService.applyRules.mockResolvedValue({ actualizados: 0, sinCambio: 0 });

    const antesDeCorrer = new Date();
    await reclasificarNuevos();

    const corteUsado = rulesService.applyRules.mock.calls[0][1].matchExtra.createdAt.$lt;
    expect(corteUsado.getHours()).toBe(0);
    expect(corteUsado.getMinutes()).toBe(0);
    expect(corteUsado.getSeconds()).toBe(0);
    // Debe ser exactamente "inicio de hoy - 3 días", no "ahora - 3*24h" (que arrastraría la hora actual).
    const inicioHoy = new Date(antesDeCorrer.getFullYear(), antesDeCorrer.getMonth(), antesDeCorrer.getDate());
    const esperado   = new Date(inicioHoy.getTime() - 3 * 24 * 60 * 60 * 1000);
    expect(corteUsado.getTime()).toBe(esperado.getTime());
  });

  test('un banco falla: se loguea el error y se sigue con los demás (no se detiene el batch)', async () => {
    getValue.mockResolvedValue('1');
    BankMovement.distinct.mockResolvedValue(['BBVA', 'Banamex']);
    rulesService.applyRules
      .mockRejectedValueOnce(new Error('boom'))
      .mockResolvedValueOnce({ actualizados: 5, sinCambio: 0 });

    await reclasificarNuevos();

    expect(rulesService.applyRules).toHaveBeenCalledTimes(2);
    expect(console.error).toHaveBeenCalledWith(expect.stringContaining('boom'));
  });
});
