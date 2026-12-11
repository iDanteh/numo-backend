'use strict';

// shopify-date-window.util.test.js — design.md "Window": +/-3 business days (Mon-Fri, UTC
// days, no holidays) around Payout Date, GlobalConfig `bancos.SHOPIFY_DATE_WINDOW_BUSINESS_DAYS`
// (fallback 3, misma forma que _ventanaDiasNetpay en netpay-match.service.js).
jest.mock('../../../shared/services/global-config.service');

const globalConfigService = require('../../../shared/services/global-config.service');
const {
  _diasHabilesVentanaShopify, _sumarDiasHabiles, ventanaFechasShopify, VENTANA_DEFAULT_DIAS_HABILES,
} = require('./shopify-date-window.util');

beforeEach(() => {
  jest.clearAllMocks();
});

describe('_diasHabilesVentanaShopify', () => {
  test('config sin sembrar: usa el default interno (3)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('No existe la configuración bancos.X'));
    expect(await _diasHabilesVentanaShopify()).toBe(VENTANA_DEFAULT_DIAS_HABILES);
    expect(VENTANA_DEFAULT_DIAS_HABILES).toBe(3);
  });

  test('config con un valor numérico válido: lo usa', async () => {
    globalConfigService.getValue.mockResolvedValue('5');
    expect(await _diasHabilesVentanaShopify()).toBe(5);
  });

  test('config con basura: usa el default interno', async () => {
    globalConfigService.getValue.mockResolvedValue('no-es-numero');
    expect(await _diasHabilesVentanaShopify()).toBe(VENTANA_DEFAULT_DIAS_HABILES);
  });
});

describe('_sumarDiasHabiles', () => {
  // Viernes 2026-09-11 (UTC) + 3 días hábiles salta el fin de semana: Lun 14, Mar 15, Mié 16.
  test('hacia adelante, cruzando un fin de semana', () => {
    const viernes = new Date(Date.UTC(2026, 8, 11));
    const resultado = _sumarDiasHabiles(viernes, 3);
    expect(resultado).toEqual(new Date(Date.UTC(2026, 8, 16)));
  });

  // Lunes 2026-09-14 (UTC) - 3 días hábiles salta el fin de semana hacia atrás: Vie 11, Jue 10,
  // Mié 9.
  test('hacia atrás, cruzando un fin de semana', () => {
    const lunes = new Date(Date.UTC(2026, 8, 14));
    const resultado = _sumarDiasHabiles(lunes, -3);
    expect(resultado).toEqual(new Date(Date.UTC(2026, 8, 9)));
  });

  test('0 días hábiles: devuelve la misma fecha', () => {
    const fecha = new Date(Date.UTC(2026, 8, 10));
    expect(_sumarDiasHabiles(fecha, 0)).toEqual(fecha);
  });
});

describe('ventanaFechasShopify', () => {
  test('usa el default (3 días hábiles) cuando la config no está sembrada', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('No existe la configuración bancos.X'));
    const payoutDate = new Date(Date.UTC(2026, 8, 11)); // viernes

    const { desde, hasta } = await ventanaFechasShopify(payoutDate);

    expect(desde).toEqual(new Date(Date.UTC(2026, 8, 8))); // -3 hábiles -> martes 8
    expect(hasta).toEqual(new Date(Date.UTC(2026, 8, 16))); // +3 hábiles -> miércoles 16
  });

  test('respeta el override de GlobalConfig', async () => {
    globalConfigService.getValue.mockResolvedValue('1');
    const payoutDate = new Date(Date.UTC(2026, 8, 10)); // jueves

    const { desde, hasta } = await ventanaFechasShopify(payoutDate);

    expect(desde).toEqual(new Date(Date.UTC(2026, 8, 9))); // -1 hábil -> miércoles
    expect(hasta).toEqual(new Date(Date.UTC(2026, 8, 11))); // +1 hábil -> viernes
  });
});
