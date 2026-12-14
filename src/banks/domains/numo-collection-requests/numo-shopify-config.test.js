'use strict';

// numo-shopify-config.test.js — solicitud-cobro-numo-shopify (ronda "fee por forma de pago").
// Cubre numo-shopify-config.js#ventanaDiasConfig()/tarifasConfig(): default cuando la clave no
// está sembrada todavía (GlobalConfig lanza "No existe la configuración..."), valor real
// cuando SÍ está sembrada, y que cualquier OTRO error (no el de "no existe") se relanza en vez
// de silenciarse con el default.

jest.mock('../../../shared/services/global-config.service', () => ({ getValue: jest.fn() }));

const globalConfigService = require('../../../shared/services/global-config.service');
const { ventanaDiasConfig, tarifasConfig, VENTANA_DIAS_DEFAULT, TARIFAS_DEFAULT } = require('./numo-shopify-config');

beforeEach(() => {
  jest.resetAllMocks();
});

describe('ventanaDiasConfig', () => {
  test('clave no sembrada ("No existe la configuración..."): usa el default (12)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('No existe la configuración bancos.NUMO_SHOPIFY_VENTANA_DIAS'));
    expect(await ventanaDiasConfig()).toBe(VENTANA_DIAS_DEFAULT);
  });

  test('clave sembrada con un valor real: usa ese valor', async () => {
    globalConfigService.getValue.mockResolvedValue('20');
    expect(await ventanaDiasConfig()).toBe(20);
  });

  test('valor sembrado no numérico/<=0: usa el default', async () => {
    globalConfigService.getValue.mockResolvedValue('no-es-un-numero');
    expect(await ventanaDiasConfig()).toBe(VENTANA_DIAS_DEFAULT);
  });

  test('error que NO es "no existe la configuración": se relanza, nunca usa el default en silencio', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('Postgres caído'));
    await expect(ventanaDiasConfig()).rejects.toThrow('Postgres caído');
  });
});

describe('tarifasConfig', () => {
  test('ninguna clave sembrada: devuelve los 5 defaults del catálogo', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('No existe la configuración bancos.X'));
    expect(await tarifasConfig()).toEqual(TARIFAS_DEFAULT);
  });

  test('una sola clave sembrada (NUMO_SHOPIFY_FEE_OXXO_PCT): usa ese valor para oxxo.pct, defaults para el resto', async () => {
    globalConfigService.getValue.mockImplementation((seccion, clave) => {
      if (clave === 'NUMO_SHOPIFY_FEE_OXXO_PCT') return Promise.resolve('0.05');
      return Promise.reject(new Error(`No existe la configuración bancos.${clave}`));
    });

    const tarifas = await tarifasConfig();

    expect(tarifas.oxxo.pct).toBe(0.05);
    expect(tarifas.oxxo.fijo).toBe(TARIFAS_DEFAULT.oxxo.fijo);
    expect(tarifas.tarjeta_nacional).toEqual(TARIFAS_DEFAULT.tarjeta_nacional);
    expect(tarifas.amex).toEqual(TARIFAS_DEFAULT.amex);
  });

  // Valores dentro del rango de sanidad (Fix 3, RISK-F02: _PCT en (0, 0.15], _FIJO en [0,20])
  // — distintos del default de catálogo (para probar que SÍ se usa el valor sembrado), pero
  // realistas (nunca 20%-50%, que el guard de sanidad ahora rechazaría).
  test('todas las claves sembradas: devuelve los 10 valores reales (5 formas x pct/fijo)', async () => {
    const valores = {
      NUMO_SHOPIFY_FEE_TARJETA_NACIONAL_PCT: '0.1', NUMO_SHOPIFY_FEE_TARJETA_NACIONAL_FIJO: '1',
      NUMO_SHOPIFY_FEE_TARJETA_INTERNACIONAL_PCT: '0.11', NUMO_SHOPIFY_FEE_TARJETA_INTERNACIONAL_FIJO: '2',
      NUMO_SHOPIFY_FEE_AMEX_PCT: '0.12', NUMO_SHOPIFY_FEE_AMEX_FIJO: '3',
      NUMO_SHOPIFY_FEE_USDC_PCT: '0.13', NUMO_SHOPIFY_FEE_USDC_FIJO: '4',
      NUMO_SHOPIFY_FEE_OXXO_PCT: '0.14', NUMO_SHOPIFY_FEE_OXXO_FIJO: '5',
    };
    globalConfigService.getValue.mockImplementation((seccion, clave) => (
      clave in valores ? Promise.resolve(valores[clave]) : Promise.reject(new Error(`No existe la configuración bancos.${clave}`))
    ));

    const tarifas = await tarifasConfig();

    expect(tarifas).toEqual({
      tarjeta_nacional: { pct: 0.1, fijo: 1 },
      tarjeta_internacional: { pct: 0.11, fijo: 2 },
      amex: { pct: 0.12, fijo: 3 },
      usdc: { pct: 0.13, fijo: 4 },
      oxxo: { pct: 0.14, fijo: 5 },
    });
  });

  test('error que NO es "no existe la configuración" en UNA clave: se relanza, no se silencia con el default', async () => {
    globalConfigService.getValue.mockImplementation((seccion, clave) => (
      clave === 'NUMO_SHOPIFY_FEE_AMEX_FIJO'
        ? Promise.reject(new Error('Postgres caído'))
        : Promise.reject(new Error(`No existe la configuración bancos.${clave}`))
    ));

    await expect(tarifasConfig()).rejects.toThrow('Postgres caído');
  });

  // Regresión RES-001 (4R review, CRITICAL): Number('') y Number(null) son 0 (finito), así que
  // sin un guard explícito una clave sembrada vacía/solo-espacios/null caía en fee=0 en vez de
  // al default del catálogo — monto esperado = monto bruto, sin ninguna señal de error.
  test('clave sembrada con string vacío/solo-espacios/null: usa el default, NO cae a 0', async () => {
    globalConfigService.getValue.mockImplementation((seccion, clave) => {
      if (clave === 'NUMO_SHOPIFY_FEE_OXXO_PCT') return Promise.resolve('');
      if (clave === 'NUMO_SHOPIFY_FEE_OXXO_FIJO') return Promise.resolve('   ');
      if (clave === 'NUMO_SHOPIFY_FEE_AMEX_PCT') return Promise.resolve(null);
      return Promise.reject(new Error(`No existe la configuración bancos.${clave}`));
    });

    const tarifas = await tarifasConfig();

    expect(tarifas.oxxo.pct).toBe(TARIFAS_DEFAULT.oxxo.pct);
    expect(tarifas.oxxo.fijo).toBe(TARIFAS_DEFAULT.oxxo.fijo);
    expect(tarifas.amex.pct).toBe(TARIFAS_DEFAULT.amex.pct);
  });

  // [Fix 3 — RISK-F02, WARNING] sin un rango de sanidad, una clave sembrada como "3.4" en vez
  // de "0.034" pasaba sin aviso, multiplicando la comisión calculada x100 para TODO el libro
  // de solicitudes abiertas de una sola vez.
  describe('[Fix 3] rango de sanidad (RISK-F02)', () => {
    let consoleErrorSpy;

    beforeEach(() => {
      consoleErrorSpy = jest.spyOn(console, 'error').mockImplementation(() => {});
    });

    afterEach(() => {
      consoleErrorSpy.mockRestore();
    });

    test('_PCT sembrado fuera de (0, 0.15] (ej. "3.4" en vez de "0.034"): usa el default y loguea console.error con clave/valor/rango', async () => {
      globalConfigService.getValue.mockImplementation((seccion, clave) => (
        clave === 'NUMO_SHOPIFY_FEE_OXXO_PCT'
          ? Promise.resolve('3.4')
          : Promise.reject(new Error(`No existe la configuración bancos.${clave}`))
      ));

      const tarifas = await tarifasConfig();

      expect(tarifas.oxxo.pct).toBe(TARIFAS_DEFAULT.oxxo.pct);
      expect(consoleErrorSpy).toHaveBeenCalledWith(expect.stringContaining('NUMO_SHOPIFY_FEE_OXXO_PCT'));
      expect(consoleErrorSpy).toHaveBeenCalledWith(expect.stringContaining('3.4'));
    });

    test('_FIJO sembrado fuera de [0, 20] (ej. 250): usa el default y loguea console.error, sin tumbar las otras 9 claves', async () => {
      globalConfigService.getValue.mockImplementation((seccion, clave) => {
        if (clave === 'NUMO_SHOPIFY_FEE_AMEX_FIJO') return Promise.resolve('250');
        if (clave === 'NUMO_SHOPIFY_FEE_OXXO_PCT') return Promise.resolve('0.05');
        return Promise.reject(new Error(`No existe la configuración bancos.${clave}`));
      });

      const tarifas = await tarifasConfig();

      expect(tarifas.amex.fijo).toBe(TARIFAS_DEFAULT.amex.fijo);
      expect(tarifas.oxxo.pct).toBe(0.05);
      expect(consoleErrorSpy).toHaveBeenCalledWith(expect.stringContaining('NUMO_SHOPIFY_FEE_AMEX_FIJO'));
    });

    test('_PCT negativo (fuera del rango abierto en 0): usa el default y loguea', async () => {
      globalConfigService.getValue.mockImplementation((seccion, clave) => (
        clave === 'NUMO_SHOPIFY_FEE_AMEX_PCT'
          ? Promise.resolve('-0.01')
          : Promise.reject(new Error(`No existe la configuración bancos.${clave}`))
      ));

      const tarifas = await tarifasConfig();

      expect(tarifas.amex.pct).toBe(TARIFAS_DEFAULT.amex.pct);
      expect(consoleErrorSpy).toHaveBeenCalled();
    });

    test('valores DENTRO de rango: se usan tal cual, nunca loguean', async () => {
      globalConfigService.getValue.mockImplementation((seccion, clave) => {
        if (clave === 'NUMO_SHOPIFY_FEE_OXXO_PCT') return Promise.resolve('0.15');
        if (clave === 'NUMO_SHOPIFY_FEE_OXXO_FIJO') return Promise.resolve('20');
        return Promise.reject(new Error(`No existe la configuración bancos.${clave}`));
      });

      const tarifas = await tarifasConfig();

      expect(tarifas.oxxo.pct).toBe(0.15);
      expect(tarifas.oxxo.fijo).toBe(20);
      expect(consoleErrorSpy).not.toHaveBeenCalled();
    });
  });
});
