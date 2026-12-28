'use strict';

/**
 * domains/config/loyalty-config.service.test.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad (PR3) — dominio de configuración: % por nivel (envoltorio
 * sobre `global-config.service.setValue/getValue`, D10/D11), catálogo de
 * motivos de ajuste y flags de sucursal (`participaLealtad`/`permiteCanjeLealtad`,
 * ya agregados a `CentroCosto` en PR1).
 *
 * `global-config.service` se mockea completo (mismo patrón que
 * `loyalty-ledger.service.test.js`) — este archivo NO repite la cobertura de
 * `global-config.service.test.js` (cifrado, caché, auditoría, emit de
 * `config:updated`, ya probados ahí contra Postgres real). Acá solo se
 * verifica el envoltorio: que esta capa llama a `setValue`/`getValue` con la
 * sección/clave/tipo correctos y que la validación de rango/formato del %
 * ocurre ANTES de llamar a `setValue`.
 */

jest.mock('../../../shared/models/postgres', () => ({
  LoyaltyAdjustmentReason: { findAll: jest.fn(), findByPk: jest.fn(), create: jest.fn() },
  LoyaltyPromotion:        { findAll: jest.fn(), findByPk: jest.fn(), create: jest.fn(), findOne: jest.fn() },
  CentroCosto:             { findAll: jest.fn(), findByPk: jest.fn() },
  LoyaltyKoreConcepto:     { findAll: jest.fn(), findByPk: jest.fn(), findOrCreate: jest.fn() },
  LoyaltyKoreFormaPago:    { findAll: jest.fn(), findByPk: jest.fn(), findOrCreate: jest.fn(), update: jest.fn() },
  LoyaltyKoreNivel:        { findAll: jest.fn(), findByPk: jest.fn(), findOne: jest.fn(), create: jest.fn(), update: jest.fn() },
  ConfigSection:           { findOne: jest.fn() },
  GlobalConfig:            { findOne: jest.fn() },
}));
jest.mock('../../../shared/services/global-config.service', () => ({
  getValue: jest.fn(),
  setValue: jest.fn(),
  listAuditLog: jest.fn(),
}));
jest.mock('../../../config/database.postgres', () => ({
  sequelize: { transaction: jest.fn() },
}));
jest.mock('./loyalty-kore-catalogos.client', () => ({
  obtenerConceptosKore: jest.fn(),
  obtenerFormasPagoKore: jest.fn(),
  obtenerNivelesKore: jest.fn(),
}));

const {
  LoyaltyAdjustmentReason, LoyaltyPromotion, CentroCosto,
  LoyaltyKoreConcepto, LoyaltyKoreFormaPago, LoyaltyKoreNivel,
  ConfigSection, GlobalConfig,
} = require('../../../shared/models/postgres');
const globalConfigService = require('../../../shared/services/global-config.service');
const { sequelize } = require('../../../config/database.postgres');
const koreCatalogosClient = require('./loyalty-kore-catalogos.client');
const configService = require('./loyalty-config.service');

const USER = { dbId: 1, nombre: 'Admin' };

beforeEach(() => {
  jest.clearAllMocks();
});

describe('guardarPorcentajes', () => {
  test('llama a setValue(\'lealtad\', PORCENTAJE_<NIVEL>, valor, {tipo:"numero"}) por cada nivel enviado', async () => {
    await configService.guardarPorcentajes({ Bronce: '1.5', Plata: '3', Oro: '5.25' }, USER);

    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'PORCENTAJE_BRONCE', '1.5',
      expect.objectContaining({ tipo: 'numero', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'PORCENTAJE_PLATA', '3',
      expect.objectContaining({ tipo: 'numero' }),
    );
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'PORCENTAJE_ORO', '5.25',
      expect.objectContaining({ tipo: 'numero' }),
    );
    expect(globalConfigService.setValue).toHaveBeenCalledTimes(3);
  });

  test('solo escribe los niveles presentes en el payload (parcial)', async () => {
    await configService.guardarPorcentajes({ Plata: '4' }, USER);

    expect(globalConfigService.setValue).toHaveBeenCalledTimes(1);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'PORCENTAJE_PLATA', '4', expect.anything(),
    );
  });

  test.each([
    ['0', 'cero'],
    ['-1', 'negativo'],
    ['100.01', 'mayor a 100'],
    ['101', 'mayor a 100'],
    ['3.456', 'más de 2 decimales'],
    ['abc', 'no numérico'],
  ])('% fuera de rango/formato inválido (%s, %s) → 400, no llama a setValue', async (valor) => {
    await expect(
      configService.guardarPorcentajes({ Bronce: valor }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });

    expect(globalConfigService.setValue).not.toHaveBeenCalled();
  });

  test('100 y 0.01 son válidos (límites inclusivos/positivos)', async () => {
    await configService.guardarPorcentajes({ Bronce: '100', Plata: '0.01' }, USER);
    expect(globalConfigService.setValue).toHaveBeenCalledTimes(2);
  });
});

describe('obtenerPorcentajes', () => {
  test('devuelve null para el nivel cuando getValue tira (D11: no hay default en 0)', async () => {
    globalConfigService.getValue.mockImplementation(async (section, clave) => {
      if (clave === 'PORCENTAJE_BRONCE') return '2.5';
      throw new Error('no existe');
    });

    const resultado = await configService.obtenerPorcentajes();

    expect(resultado).toEqual({ Bronce: 2.5, Plata: null, Oro: null });
  });
});

describe('obtenerConsultaCodigoMaxMes / guardarConsultaCodigoMaxMes (límite mensual de consultas con código, 2026-11-09)', () => {
  test('obtenerConsultaCodigoMaxMes devuelve null cuando getValue tira (no configurado, D11)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));
    await expect(configService.obtenerConsultaCodigoMaxMes()).resolves.toBeNull();
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'CONSULTA_CODIGO_MAX_MES');
  });

  test('obtenerConsultaCodigoMaxMes devuelve null cuando el valor guardado es "0" (deshabilitado explícito)', async () => {
    globalConfigService.getValue.mockResolvedValue('0');
    await expect(configService.obtenerConsultaCodigoMaxMes()).resolves.toBeNull();
  });

  test('obtenerConsultaCodigoMaxMes devuelve el entero configurado', async () => {
    globalConfigService.getValue.mockResolvedValue('3');
    await expect(configService.obtenerConsultaCodigoMaxMes()).resolves.toBe(3);
  });

  test('guardarConsultaCodigoMaxMes(3) llama a setValue con tipo:"numero" y devuelve 3', async () => {
    const resultado = await configService.guardarConsultaCodigoMaxMes(3, USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'CONSULTA_CODIGO_MAX_MES', '3',
      expect.objectContaining({ tipo: 'numero', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
    expect(resultado).toBe(3);
  });

  test.each([null, undefined, 0])('guardarConsultaCodigoMaxMes(%p) deshabilita: persiste "0" y devuelve null', async (valor) => {
    const resultado = await configService.guardarConsultaCodigoMaxMes(valor, USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'CONSULTA_CODIGO_MAX_MES', '0', expect.objectContaining({ tipo: 'numero' }),
    );
    expect(resultado).toBeNull();
  });

  test.each([[-1, 'negativo'], [1.5, 'decimal'], ['abc', 'no numérico']])(
    'guardarConsultaCodigoMaxMes(%p) inválido (%s) → 400, no llama a setValue',
    async (valor) => {
      await expect(
        configService.guardarConsultaCodigoMaxMes(valor, USER),
      ).rejects.toMatchObject({ statusCode: 400 });
      expect(globalConfigService.setValue).not.toHaveBeenCalled();
    },
  );
});

describe('obtenerSesionConsultaUsosMax / guardarSesionConsultaUsosMax (límite de consultas SIN código, 2026-11-20)', () => {
  test('obtenerSesionConsultaUsosMax devuelve el default (3) cuando getValue tira (nunca configurado)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));
    await expect(configService.obtenerSesionConsultaUsosMax()).resolves.toBe(3);
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'SESION_CONSULTA_USOS_MAX');
  });

  test('obtenerSesionConsultaUsosMax devuelve 0 cuando el valor guardado es "0" (deshabilitado de verdad, NO default)', async () => {
    globalConfigService.getValue.mockResolvedValue('0');
    await expect(configService.obtenerSesionConsultaUsosMax()).resolves.toBe(0);
  });

  test('obtenerSesionConsultaUsosMax devuelve el entero configurado', async () => {
    globalConfigService.getValue.mockResolvedValue('5');
    await expect(configService.obtenerSesionConsultaUsosMax()).resolves.toBe(5);
  });

  test('obtenerSesionConsultaUsosMax devuelve el default si el valor guardado es inválido (defensivo)', async () => {
    globalConfigService.getValue.mockResolvedValue('abc');
    await expect(configService.obtenerSesionConsultaUsosMax()).resolves.toBe(3);
  });

  test('guardarSesionConsultaUsosMax(5) llama a setValue con tipo:"numero" y devuelve 5', async () => {
    const resultado = await configService.guardarSesionConsultaUsosMax(5, USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'SESION_CONSULTA_USOS_MAX', '5',
      expect.objectContaining({ tipo: 'numero', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
    expect(resultado).toBe(5);
  });

  test('guardarSesionConsultaUsosMax(0) persiste "0" y devuelve 0 (deshabilitado de verdad, no se normaliza a null)', async () => {
    const resultado = await configService.guardarSesionConsultaUsosMax(0, USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'SESION_CONSULTA_USOS_MAX', '0', expect.objectContaining({ tipo: 'numero' }),
    );
    expect(resultado).toBe(0);
  });

  test.each([null, undefined, ''])(
    'guardarSesionConsultaUsosMax(%p) inválido (a diferencia de CONGELAMIENTO_MESES, acá vacío no deshabilita) → 400, no llama a setValue',
    async (valor) => {
      await expect(
        configService.guardarSesionConsultaUsosMax(valor, USER),
      ).rejects.toMatchObject({ statusCode: 400 });
      expect(globalConfigService.setValue).not.toHaveBeenCalled();
    },
  );

  test.each([[-1, 'negativo'], [1.5, 'decimal'], ['abc', 'no numérico']])(
    'guardarSesionConsultaUsosMax(%p) inválido (%s) → 400, no llama a setValue',
    async (valor) => {
      await expect(
        configService.guardarSesionConsultaUsosMax(valor, USER),
      ).rejects.toMatchObject({ statusCode: 400 });
      expect(globalConfigService.setValue).not.toHaveBeenCalled();
    },
  );
});

describe('obtenerCanjeCodigoVigenciaMin / guardarCanjeCodigoVigenciaMin (código de autorización de canje, 2026-11-13)', () => {
  test('obtenerCanjeCodigoVigenciaMin devuelve el default (5) cuando getValue tira (a diferencia de D11, acá sí hace falta un default usable)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));
    await expect(configService.obtenerCanjeCodigoVigenciaMin()).resolves.toBe(5);
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'CANJE_CODIGO_VIGENCIA_MIN');
  });

  test('obtenerCanjeCodigoVigenciaMin devuelve el entero configurado', async () => {
    globalConfigService.getValue.mockResolvedValue('10');
    await expect(configService.obtenerCanjeCodigoVigenciaMin()).resolves.toBe(10);
  });

  test('obtenerCanjeCodigoVigenciaMin devuelve el default si el valor guardado es inválido (defensivo)', async () => {
    globalConfigService.getValue.mockResolvedValue('0');
    await expect(configService.obtenerCanjeCodigoVigenciaMin()).resolves.toBe(5);
  });

  test('guardarCanjeCodigoVigenciaMin(10) llama a setValue con tipo:"numero" y devuelve 10', async () => {
    const resultado = await configService.guardarCanjeCodigoVigenciaMin(10, USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'CANJE_CODIGO_VIGENCIA_MIN', '10',
      expect.objectContaining({ tipo: 'numero', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
    expect(resultado).toBe(10);
  });

  test.each([[0, 'cero'], [-1, 'negativo'], [1.5, 'decimal'], ['abc', 'no numérico'], [null, 'null'], [undefined, 'undefined']])(
    'guardarCanjeCodigoVigenciaMin(%p) inválido (%s) → 400, no llama a setValue (no admite deshabilitar, a diferencia de CONGELAMIENTO_MESES)',
    async (valor) => {
      await expect(
        configService.guardarCanjeCodigoVigenciaMin(valor, USER),
      ).rejects.toMatchObject({ statusCode: 400 });
      expect(globalConfigService.setValue).not.toHaveBeenCalled();
    },
  );
});

describe('obtenerPermitirSaldoNegativoCanje / guardarPermitirSaldoNegativoCanje (saldo negativo en canje, 2026-11-20, PROVISIONAL)', () => {
  test('obtenerPermitirSaldoNegativoCanje devuelve false cuando getValue tira (nunca configurado, default bloquea)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));
    await expect(configService.obtenerPermitirSaldoNegativoCanje()).resolves.toBe(false);
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'PERMITIR_SALDO_NEGATIVO_CANJE');
  });

  test('obtenerPermitirSaldoNegativoCanje devuelve true cuando el valor guardado es "true"', async () => {
    globalConfigService.getValue.mockResolvedValue('true');
    await expect(configService.obtenerPermitirSaldoNegativoCanje()).resolves.toBe(true);
  });

  test('obtenerPermitirSaldoNegativoCanje devuelve false cuando el valor guardado es "false"', async () => {
    globalConfigService.getValue.mockResolvedValue('false');
    await expect(configService.obtenerPermitirSaldoNegativoCanje()).resolves.toBe(false);
  });

  test('guardarPermitirSaldoNegativoCanje(true) llama a setValue con tipo:"booleano" y devuelve true', async () => {
    const resultado = await configService.guardarPermitirSaldoNegativoCanje(true, USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'PERMITIR_SALDO_NEGATIVO_CANJE', 'true',
      expect.objectContaining({ tipo: 'booleano', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
    expect(resultado).toBe(true);
  });

  test('guardarPermitirSaldoNegativoCanje(false) persiste "false" y devuelve false', async () => {
    const resultado = await configService.guardarPermitirSaldoNegativoCanje(false, USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'PERMITIR_SALDO_NEGATIVO_CANJE', 'false', expect.objectContaining({ tipo: 'booleano' }),
    );
    expect(resultado).toBe(false);
  });

  test('guardarPermitirSaldoNegativoCanje acepta los strings "true"/"false" (ej. payload HTTP crudo)', async () => {
    const resultado = await configService.guardarPermitirSaldoNegativoCanje('true', USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'PERMITIR_SALDO_NEGATIVO_CANJE', 'true', expect.anything(),
    );
    expect(resultado).toBe(true);
  });

  test.each([[1, 'número'], ['si', 'string no boolean'], [null, 'null'], [undefined, 'undefined']])(
    'guardarPermitirSaldoNegativoCanje(%p) inválido (%s) → 400, no llama a setValue',
    async (valor) => {
      await expect(
        configService.guardarPermitirSaldoNegativoCanje(valor, USER),
      ).rejects.toMatchObject({ statusCode: 400 });
      expect(globalConfigService.setValue).not.toHaveBeenCalled();
    },
  );
});

describe('obtenerOtpEnvioModo / guardarOtpEnvioModo (envío de código OTP, 2026-11-23)', () => {
  test('obtenerOtpEnvioModo devuelve "simulado" cuando getValue tira (nunca configurado, default preserva el comportamiento actual)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));
    await expect(configService.obtenerOtpEnvioModo()).resolves.toBe('simulado');
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'OTP_ENVIO_MODO');
  });

  test('obtenerOtpEnvioModo devuelve "real" cuando está configurado explícitamente', async () => {
    globalConfigService.getValue.mockResolvedValue('real');
    await expect(configService.obtenerOtpEnvioModo()).resolves.toBe('real');
  });

  test('obtenerOtpEnvioModo devuelve el default "simulado" si el valor guardado es inválido (defensivo)', async () => {
    globalConfigService.getValue.mockResolvedValue('algo-invalido');
    await expect(configService.obtenerOtpEnvioModo()).resolves.toBe('simulado');
  });

  test('guardarOtpEnvioModo("real") llama a setValue con tipo:"texto" y devuelve "real"', async () => {
    const resultado = await configService.guardarOtpEnvioModo('real', USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'OTP_ENVIO_MODO', 'real',
      expect.objectContaining({ tipo: 'texto', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
    expect(resultado).toBe('real');
  });

  test('guardarOtpEnvioModo acepta mayúsculas/espacios ("  REAL  ") normalizando a "real"', async () => {
    const resultado = await configService.guardarOtpEnvioModo('  REAL  ', USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith('lealtad', 'OTP_ENVIO_MODO', 'real', expect.anything());
    expect(resultado).toBe('real');
  });

  test.each([['sms'], [''], [null], [undefined]])(
    'guardarOtpEnvioModo(%p) inválido → 400, no llama a setValue',
    async (valor) => {
      await expect(configService.guardarOtpEnvioModo(valor, USER)).rejects.toMatchObject({ statusCode: 400 });
      expect(globalConfigService.setValue).not.toHaveBeenCalled();
    },
  );
});

describe('obtenerOtpEnvioProveedor / guardarOtpEnvioProveedor', () => {
  test('obtenerOtpEnvioProveedor devuelve "whatsapp" cuando getValue tira (default, único proveedor real hoy)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));
    await expect(configService.obtenerOtpEnvioProveedor()).resolves.toBe('whatsapp');
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'OTP_ENVIO_PROVEEDOR');
  });

  test('obtenerOtpEnvioProveedor devuelve el valor configurado', async () => {
    globalConfigService.getValue.mockResolvedValue('otro-canal');
    await expect(configService.obtenerOtpEnvioProveedor()).resolves.toBe('otro-canal');
  });

  test('guardarOtpEnvioProveedor("whatsapp") llama a setValue con tipo:"texto"', async () => {
    const resultado = await configService.guardarOtpEnvioProveedor('whatsapp', USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'OTP_ENVIO_PROVEEDOR', 'whatsapp',
      expect.objectContaining({ tipo: 'texto', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
    expect(resultado).toBe('whatsapp');
  });

  test.each([[''], [null], [undefined]])('guardarOtpEnvioProveedor(%p) vacío → 400, no llama a setValue', async (valor) => {
    await expect(configService.guardarOtpEnvioProveedor(valor, USER)).rejects.toMatchObject({ statusCode: 400 });
    expect(globalConfigService.setValue).not.toHaveBeenCalled();
  });
});

describe('obtenerOtpWhatsappConfig / guardarOtpWhatsappConfig (credenciales WhatsApp Cloud API, 2026-11-23)', () => {
  test('obtenerOtpWhatsappConfig devuelve todo null/default cuando ninguna clave está configurada (alta en Meta todavía pendiente)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));

    await expect(configService.obtenerOtpWhatsappConfig()).resolves.toEqual({
      phoneNumberId: null,
      wabaId: null,
      token: null,
      appSecret: null,
      templateNombre: 'verificacion_codigo',
      templateIdioma: 'es_MX',
      webhookVerifyToken: null,
    });
  });

  test('obtenerOtpWhatsappConfig lee cada clave de la sección lealtad', async () => {
    globalConfigService.getValue.mockImplementation(async (section, clave) => {
      const valores = {
        OTP_WHATSAPP_PHONE_NUMBER_ID: '1234567890',
        OTP_WHATSAPP_WABA_ID: 'waba-1',
        OTP_WHATSAPP_TOKEN: 'tok-real',
        OTP_WHATSAPP_APP_SECRET: 'secreto-real',
        OTP_WHATSAPP_TEMPLATE_NOMBRE: 'otra_plantilla',
        OTP_WHATSAPP_TEMPLATE_IDIOMA: 'es',
        OTP_WHATSAPP_WEBHOOK_VERIFY_TOKEN: 'verify-tok-real',
      };
      if (section !== 'lealtad' || !(clave in valores)) throw new Error(`no mockeada: ${section}.${clave}`);
      return valores[clave];
    });

    await expect(configService.obtenerOtpWhatsappConfig()).resolves.toEqual({
      phoneNumberId: '1234567890',
      wabaId: 'waba-1',
      token: 'tok-real',
      appSecret: 'secreto-real',
      templateNombre: 'otra_plantilla',
      templateIdioma: 'es',
      webhookVerifyToken: 'verify-tok-real',
    });
  });

  test('guardarOtpWhatsappConfig marca webhookVerifyToken con esSecreto:true (mismo criterio que token/appSecret)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));

    await configService.guardarOtpWhatsappConfig({ webhookVerifyToken: 'verify-tok-nuevo' }, USER);

    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'OTP_WHATSAPP_WEBHOOK_VERIFY_TOKEN', 'verify-tok-nuevo',
      expect.objectContaining({ tipo: 'texto', esSecreto: true }),
    );
  });

  test('guardarOtpWhatsappConfig solo escribe las llaves presentes (patch parcial, ej. solo phoneNumberId)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));

    await configService.guardarOtpWhatsappConfig({ phoneNumberId: '1234567890' }, USER);

    expect(globalConfigService.setValue).toHaveBeenCalledTimes(1);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'OTP_WHATSAPP_PHONE_NUMBER_ID', '1234567890',
      expect.objectContaining({ tipo: 'texto', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
  });

  test('guardarOtpWhatsappConfig marca token/appSecret con esSecreto:true (nunca en texto plano en el audit log)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));

    await configService.guardarOtpWhatsappConfig({ token: 'tok-nuevo', appSecret: 'secreto-nuevo' }, USER);

    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'OTP_WHATSAPP_TOKEN', 'tok-nuevo',
      expect.objectContaining({ tipo: 'texto', esSecreto: true }),
    );
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'OTP_WHATSAPP_APP_SECRET', 'secreto-nuevo',
      expect.objectContaining({ tipo: 'texto', esSecreto: true }),
    );
  });

  test('guardarOtpWhatsappConfig({}) no escribe nada (ninguna llave presente)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));

    await configService.guardarOtpWhatsappConfig({}, USER);

    expect(globalConfigService.setValue).not.toHaveBeenCalled();
  });
});

describe('obtenerFotoFolderId / guardarFotoFolderId', () => {
  test('obtenerFotoFolderId lee lealtad.FOTO_CLIENTE_FOLDER_ID y recorta espacios', async () => {
    globalConfigService.getValue.mockResolvedValue('  abc123  ');
    const valor = await configService.obtenerFotoFolderId();
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'FOTO_CLIENTE_FOLDER_ID');
    expect(valor).toBe('abc123');
  });

  test('obtenerFotoFolderId devuelve string vacío si la clave no existe (sin fallback inventado)', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('no existe'));
    await expect(configService.obtenerFotoFolderId()).resolves.toBe('');
  });

  test('guardarFotoFolderId llama a setValue con tipo:"texto" y recorta espacios', async () => {
    const resultado = await configService.guardarFotoFolderId('  nuevo-id  ', USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'FOTO_CLIENTE_FOLDER_ID', 'nuevo-id',
      expect.objectContaining({ tipo: 'texto', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
    expect(resultado).toBe('nuevo-id');
  });

  test('guardarFotoFolderId acepta vacío ("no configurado")', async () => {
    const resultado = await configService.guardarFotoFolderId('   ', USER);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'FOTO_CLIENTE_FOLDER_ID', '', expect.anything(),
    );
    expect(resultado).toBe('');
  });
});

describe('obtenerComprobanteComisionesConfig / guardarComprobanteComisionesConfig', () => {
  test('obtenerComprobanteComisionesConfig lee las 6 claves de la sección lealtad y nunca devuelve null (\'\' si no se configuró)', async () => {
    globalConfigService.getValue.mockImplementation(async (section, clave) => {
      if (clave === 'COMPROBANTE_COMISION_RFC') return 'XAXX010101000';
      if (clave === 'COMPROBANTE_COMISION_ELABORA') return 'Ana Admin';
      return null; // resto "nunca configurado" — no debe inventarse (D11)
    });

    const cfg = await configService.obtenerComprobanteComisionesConfig();

    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'COMPROBANTE_COMISION_RFC');
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'COMPROBANTE_COMISION_ELABORA');
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'COMPROBANTE_COMISION_AUTORIZA');
    expect(cfg).toEqual({
      rfc: 'XAXX010101000', telefono: '', fax: '', correo: '',
      elabora: 'Ana Admin', autoriza: '',
    });
  });

  test('guardarComprobanteComisionesConfig es un patch parcial: solo escribe las llaves presentes', async () => {
    globalConfigService.getValue.mockResolvedValue('');

    await configService.guardarComprobanteComisionesConfig({ elabora: '  Ana Admin  ', autoriza: '  Carlos Jefe  ' }, USER);

    expect(globalConfigService.setValue).toHaveBeenCalledTimes(2);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'COMPROBANTE_COMISION_ELABORA', 'Ana Admin',
      expect.objectContaining({ tipo: 'texto', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'COMPROBANTE_COMISION_AUTORIZA', 'Carlos Jefe',
      expect.objectContaining({ tipo: 'texto' }),
    );
    // No se tocó ninguna otra llave (rfc/telefono/fax/correo) — patch parcial real.
    expect(globalConfigService.setValue).not.toHaveBeenCalledWith(
      'lealtad', 'COMPROBANTE_COMISION_RFC', expect.anything(), expect.anything(),
    );
  });
});

describe('obtenerComisionBonificacionConfig / guardarComisionBonificacionConfig (2026-12-24)', () => {
  test('obtenerComisionBonificacionConfig devuelve el default histórico (8/2/4/1) si nunca se configuró nada', async () => {
    globalConfigService.getValue.mockResolvedValue(null);

    const cfg = await configService.obtenerComisionBonificacionConfig();

    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'COMISION_BONIFICACION_A_EFECTIVO');
    expect(globalConfigService.getValue).toHaveBeenCalledWith('lealtad', 'COMISION_BONIFICACION_B_PUNTOS');
    expect(cfg).toEqual({ opcionAEfectivo: 8, opcionAPuntos: 2, opcionBEfectivo: 4, opcionBPuntos: 1 });
  });

  test('obtenerComisionBonificacionConfig usa el valor configurado cuando existe, sin tocar el resto', async () => {
    globalConfigService.getValue.mockImplementation(async (section, clave) => {
      if (clave === 'COMISION_BONIFICACION_A_EFECTIVO') return '10';
      return null;
    });

    const cfg = await configService.obtenerComisionBonificacionConfig();

    expect(cfg).toEqual({ opcionAEfectivo: 10, opcionAPuntos: 2, opcionBEfectivo: 4, opcionBPuntos: 1 });
  });

  test('guardarComisionBonificacionConfig es un patch parcial: solo escribe las llaves presentes', async () => {
    globalConfigService.getValue.mockResolvedValue(null);

    await configService.guardarComisionBonificacionConfig({ opcionAEfectivo: 10 }, USER);

    expect(globalConfigService.setValue).toHaveBeenCalledTimes(1);
    expect(globalConfigService.setValue).toHaveBeenCalledWith(
      'lealtad', 'COMISION_BONIFICACION_A_EFECTIVO', '10',
      expect.objectContaining({ tipo: 'numero', usuarioId: '1', usuarioNombre: 'Admin' }),
    );
  });

  test('guardarComisionBonificacionConfig rechaza un % fuera de rango (> 100) antes de escribir nada', async () => {
    await expect(
      configService.guardarComisionBonificacionConfig({ opcionAEfectivo: 150 }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(globalConfigService.setValue).not.toHaveBeenCalled();
  });

  test('guardarComisionBonificacionConfig rechaza un % con más de 2 decimales antes de escribir nada', async () => {
    await expect(
      configService.guardarComisionBonificacionConfig({ opcionBPuntos: 1.234 }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(globalConfigService.setValue).not.toHaveBeenCalled();
  });
});

describe('obtenerHistorial', () => {
  test('resuelve sección lealtad + clave a la fila de GlobalConfig y delega en listAuditLog(configId)', async () => {
    ConfigSection.findOne.mockResolvedValue({ id: 7, clave: 'lealtad' });
    GlobalConfig.findOne.mockResolvedValue({ id: 42, clave: 'PORCENTAJE_BRONCE' });
    const logs = [{ id: 1, accion: 'editado' }];
    globalConfigService.listAuditLog.mockResolvedValue(logs);

    const resultado = await configService.obtenerHistorial('PORCENTAJE_BRONCE');

    expect(ConfigSection.findOne).toHaveBeenCalledWith({ where: { clave: 'lealtad' } });
    expect(GlobalConfig.findOne).toHaveBeenCalledWith({ where: { sectionId: 7, clave: 'PORCENTAJE_BRONCE' } });
    expect(globalConfigService.listAuditLog).toHaveBeenCalledWith(42);
    expect(resultado).toBe(logs);
  });

  test('clave nunca guardada (sin fila en GlobalConfig todavía) → array vacío, no tira error', async () => {
    ConfigSection.findOne.mockResolvedValue({ id: 7, clave: 'lealtad' });
    GlobalConfig.findOne.mockResolvedValue(null);

    const resultado = await configService.obtenerHistorial('FOTO_CLIENTE_FOLDER_ID');

    expect(resultado).toEqual([]);
    expect(globalConfigService.listAuditLog).not.toHaveBeenCalled();
  });

  test('sección lealtad inexistente en el catálogo (caso defensivo) → array vacío', async () => {
    ConfigSection.findOne.mockResolvedValue(null);

    const resultado = await configService.obtenerHistorial('ESPECIALIDADES');

    expect(resultado).toEqual([]);
    expect(GlobalConfig.findOne).not.toHaveBeenCalled();
    expect(globalConfigService.listAuditLog).not.toHaveBeenCalled();
  });
});

describe('listarReasons', () => {
  test('soloActivos filtra por activo=true (para el selector de un nuevo AJUSTE)', async () => {
    LoyaltyAdjustmentReason.findAll.mockResolvedValue([]);

    await configService.listarReasons({ soloActivos: true });

    expect(LoyaltyAdjustmentReason.findAll).toHaveBeenCalledWith(
      expect.objectContaining({ where: { activo: true } }),
    );
  });

  test('sin soloActivos trae todos (para la pantalla de catálogo, incluye inactivos)', async () => {
    LoyaltyAdjustmentReason.findAll.mockResolvedValue([]);

    await configService.listarReasons();

    expect(LoyaltyAdjustmentReason.findAll).toHaveBeenCalledWith(
      expect.objectContaining({ where: {} }),
    );
  });

  // Split de catálogo (2026-11-03): filtro por categoria para las dos secciones de
  // lealtad-config.component.ts ("Motivos de ajuste" / "Catálogo de bonificaciones").
  test('categoria="ajuste" filtra el where por categoria', async () => {
    LoyaltyAdjustmentReason.findAll.mockResolvedValue([]);

    await configService.listarReasons({ categoria: 'ajuste' });

    expect(LoyaltyAdjustmentReason.findAll).toHaveBeenCalledWith(
      expect.objectContaining({ where: { categoria: 'ajuste' } }),
    );
  });

  test('categoria inválida → 400', async () => {
    await expect(configService.listarReasons({ categoria: 'otra' })).rejects.toMatchObject({ statusCode: 400 });
  });
});

describe('crearReason', () => {
  test('nombre vacío → 400, no inserta', async () => {
    await expect(
      configService.crearReason({ clave: 'x', nombre: '   ', categoria: 'ajuste' }),
    ).rejects.toMatchObject({ statusCode: 400 });

    expect(LoyaltyAdjustmentReason.create).not.toHaveBeenCalled();
  });

  // Split de catálogo (2026-11-03): categoria es NOT NULL en el modelo — requerida siempre,
  // la UI la manda fija según la sección (nunca la elige el usuario en el formulario).
  test('sin categoria → 400, no inserta', async () => {
    await expect(
      configService.crearReason({ clave: 'x', nombre: 'X' }),
    ).rejects.toMatchObject({ statusCode: 400 });

    expect(LoyaltyAdjustmentReason.create).not.toHaveBeenCalled();
  });

  test('categoria inválida → 400, no inserta', async () => {
    await expect(
      configService.crearReason({ clave: 'x', nombre: 'X', categoria: 'otra' }),
    ).rejects.toMatchObject({ statusCode: 400 });

    expect(LoyaltyAdjustmentReason.create).not.toHaveBeenCalled();
  });

  test('sin puntosFijos → crea en modo manual (puntosFijos: null)', async () => {
    LoyaltyAdjustmentReason.create.mockResolvedValue({ id: 1 });

    await configService.crearReason({ clave: 'correccion', nombre: 'Corrección', categoria: 'ajuste' });

    expect(LoyaltyAdjustmentReason.create).toHaveBeenCalledWith({
      clave: 'correccion', nombre: 'Corrección', activo: true, puntosFijos: null, categoria: 'ajuste',
    });
  });

  test.each([
    [0], ['abc'], [5.5],
  ])('puntosFijos inválido (%s) → 400, no inserta', async (valor) => {
    await expect(
      configService.crearReason({ clave: 'bono', nombre: 'Bono', puntosFijos: valor, categoria: 'bonificacion' }),
    ).rejects.toMatchObject({ statusCode: 400 });

    expect(LoyaltyAdjustmentReason.create).not.toHaveBeenCalled();
  });

  test('puntosFijos positivo → crea el motivo con ese valor (ej. "Bono" = 100)', async () => {
    LoyaltyAdjustmentReason.create.mockResolvedValue({ id: 5 });

    await configService.crearReason({ clave: 'bono', nombre: 'Bono', puntosFijos: 100, categoria: 'bonificacion' });

    expect(LoyaltyAdjustmentReason.create).toHaveBeenCalledWith({
      clave: 'bono', nombre: 'Bono', activo: true, puntosFijos: 100, categoria: 'bonificacion',
    });
  });

  test('puntosFijos negativo → crea el motivo con ese valor (ej. "Comisión por mora" = -200)', async () => {
    LoyaltyAdjustmentReason.create.mockResolvedValue({ id: 6 });

    await configService.crearReason({
      clave: 'comision_mora', nombre: 'Comisión por mora', puntosFijos: -200, categoria: 'ajuste',
    });

    expect(LoyaltyAdjustmentReason.create).toHaveBeenCalledWith({
      clave: 'comision_mora', nombre: 'Comisión por mora', activo: true, puntosFijos: -200, categoria: 'ajuste',
    });
  });
});

describe('editarReason', () => {
  function makeReason(overrides = {}) {
    const reason = { id: 1, clave: 'bono', nombre: 'Bono', activo: true, puntosFijos: null, ...overrides };
    reason.update = jest.fn(async (changes) => { Object.assign(reason, changes); return reason; });
    return reason;
  }

  test('404 si el motivo no existe', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue(null);

    await expect(configService.editarReason(999, { activo: false })).rejects.toMatchObject({ statusCode: 404 });
  });

  test('desactivar (activo:false) solo actualiza el flag — nunca borra la fila (historial intacto)', async () => {
    const reason = makeReason();
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue(reason);

    const resultado = await configService.editarReason(1, { activo: false });

    expect(reason.update).toHaveBeenCalledWith({ activo: false });
    expect(resultado.activo).toBe(false);
    expect(LoyaltyAdjustmentReason.create).not.toHaveBeenCalled();
  });

  test('puntosFijos inválido en edición → 400, no actualiza', async () => {
    const reason = makeReason();
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue(reason);

    await expect(
      configService.editarReason(1, { puntosFijos: 0 }),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(reason.update).not.toHaveBeenCalled();
  });

  test('puntosFijos válido → actualiza el valor fijo', async () => {
    const reason = makeReason();
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue(reason);

    const resultado = await configService.editarReason(1, { puntosFijos: 100 });

    expect(reason.update).toHaveBeenCalledWith({ puntosFijos: 100 });
    expect(resultado.puntosFijos).toBe(100);
  });

  test('puntosFijos: null explícito vuelve el motivo manual', async () => {
    const reason = makeReason({ puntosFijos: 100 });
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue(reason);

    await configService.editarReason(1, { puntosFijos: null });

    expect(reason.update).toHaveBeenCalledWith({ puntosFijos: null });
  });

  // Split de catálogo (2026-11-03): categoria es opcional en edición (undefined = no tocar) —
  // la UI nunca la manda, pero el servicio la soporta por completitud del contrato CRUD.
  test('sin categoria en el payload → no se toca ese campo', async () => {
    const reason = makeReason();
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue(reason);

    await configService.editarReason(1, { nombre: 'Bono renombrado' });

    expect(reason.update).toHaveBeenCalledWith({ nombre: 'Bono renombrado' });
  });

  test('categoria inválida en edición → 400, no actualiza', async () => {
    const reason = makeReason();
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue(reason);

    await expect(
      configService.editarReason(1, { categoria: 'otra' }),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(reason.update).not.toHaveBeenCalled();
  });
});

describe('listarPromociones / crearPromocion / editarPromocion / obtenerPromocionVigente', () => {
  function makePromo(overrides = {}) {
    const promo = {
      id: 1, nombre: 'Buen Fin', fechaInicio: '2026-11-01', fechaFin: '2026-11-17',
      porcentajeBono: '5.00', activa: true, ...overrides,
    };
    promo.update = jest.fn(async (changes) => { Object.assign(promo, changes); return promo; });
    return promo;
  }

  test('listarPromociones soloActivas filtra por activa:true', async () => {
    LoyaltyPromotion.findAll.mockResolvedValue([]);

    await configService.listarPromociones({ soloActivas: true });

    expect(LoyaltyPromotion.findAll).toHaveBeenCalledWith(expect.objectContaining({ where: { activa: true } }));
  });

  test('listarPromociones sin soloActivas trae todas (incluye inactivas, para histórico)', async () => {
    LoyaltyPromotion.findAll.mockResolvedValue([]);

    await configService.listarPromociones();

    expect(LoyaltyPromotion.findAll).toHaveBeenCalledWith(expect.objectContaining({ where: {} }));
  });

  test('crearPromocion: nombre vacío → 400, no inserta', async () => {
    await expect(
      configService.crearPromocion({ nombre: '   ', fechaInicio: '2026-11-01', fechaFin: '2026-11-17', porcentajeBono: '5' }),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltyPromotion.create).not.toHaveBeenCalled();
  });

  test('crearPromocion: fechaFin < fechaInicio → 400, no inserta', async () => {
    await expect(
      configService.crearPromocion({ nombre: 'Buen Fin', fechaInicio: '2026-11-17', fechaFin: '2026-11-01', porcentajeBono: '5' }),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltyPromotion.create).not.toHaveBeenCalled();
  });

  test.each([
    ['0'], ['-1'], ['100.01'], ['abc'],
  ])('crearPromocion: porcentajeBono inválido (%s) → 400, no inserta', async (valor) => {
    await expect(
      configService.crearPromocion({ nombre: 'Buen Fin', fechaInicio: '2026-11-01', fechaFin: '2026-11-17', porcentajeBono: valor }),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltyPromotion.create).not.toHaveBeenCalled();
  });

  test('crearPromocion válida → crea con activa:true', async () => {
    LoyaltyPromotion.create.mockResolvedValue({ id: 1 });

    await configService.crearPromocion({ nombre: 'Buen Fin', fechaInicio: '2026-11-01', fechaFin: '2026-11-17', porcentajeBono: '5' });

    expect(LoyaltyPromotion.create).toHaveBeenCalledWith({
      nombre: 'Buen Fin', fechaInicio: '2026-11-01', fechaFin: '2026-11-17', porcentajeBono: '5', activa: true,
    });
  });

  test('editarPromocion: 404 si no existe', async () => {
    LoyaltyPromotion.findByPk.mockResolvedValue(null);

    await expect(configService.editarPromocion(999, { activa: false })).rejects.toMatchObject({ statusCode: 404 });
  });

  test('editarPromocion: cambiar solo fechaFin valida contra la fechaInicio ya guardada', async () => {
    const promo = makePromo({ fechaInicio: '2026-11-01', fechaFin: '2026-11-17' });
    LoyaltyPromotion.findByPk.mockResolvedValue(promo);

    await expect(
      configService.editarPromocion(1, { fechaFin: '2026-10-01' }),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(promo.update).not.toHaveBeenCalled();
  });

  test('editarPromocion: cambiar solo fechaInicio valida contra la fechaFin ya guardada', async () => {
    const promo = makePromo({ fechaInicio: '2026-11-01', fechaFin: '2026-11-17' });
    LoyaltyPromotion.findByPk.mockResolvedValue(promo);

    await expect(
      configService.editarPromocion(1, { fechaInicio: '2026-12-01' }),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(promo.update).not.toHaveBeenCalled();
  });

  test('editarPromocion: activa:false solo cambia el flag (nunca borra la fila)', async () => {
    const promo = makePromo();
    LoyaltyPromotion.findByPk.mockResolvedValue(promo);

    const resultado = await configService.editarPromocion(1, { activa: false });

    expect(promo.update).toHaveBeenCalledWith({ activa: false });
    expect(resultado.activa).toBe(false);
  });

  test('obtenerPromocionVigente: sin promos → null', async () => {
    LoyaltyPromotion.findOne.mockResolvedValue(null);

    const resultado = await configService.obtenerPromocionVigente(new Date('2026-11-05'));

    expect(resultado).toBeNull();
  });

  test('obtenerPromocionVigente: filtra por rango activa y ordena por % descendente (gana la mayor si hay solape)', async () => {
    LoyaltyPromotion.findOne.mockResolvedValue(makePromo());

    const resultado = await configService.obtenerPromocionVigente(new Date('2026-11-05'));

    expect(resultado.nombre).toBe('Buen Fin');
    expect(LoyaltyPromotion.findOne).toHaveBeenCalledWith(expect.objectContaining({
      where: expect.objectContaining({ activa: true }),
      order: [['porcentajeBono', 'DESC']],
    }));
  });
});

describe('listarSucursales', () => {
  test('incluye ambos flags de lealtad en la proyección', async () => {
    CentroCosto.findAll.mockResolvedValue([]);

    await configService.listarSucursales();

    expect(CentroCosto.findAll).toHaveBeenCalledWith(
      expect.objectContaining({
        attributes: expect.arrayContaining(['participaLealtad', 'permiteCanjeLealtad']),
      }),
    );
  });

  test('incluye serieFacturacion (2026-10-19, pedido explícito del usuario — "Sucursal → CEDIS (A0)")', async () => {
    CentroCosto.findAll.mockResolvedValue([]);

    await configService.listarSucursales();

    expect(CentroCosto.findAll).toHaveBeenCalledWith(
      expect.objectContaining({
        attributes: expect.arrayContaining(['serieFacturacion']),
      }),
    );
  });
});

describe('actualizarSucursal', () => {
  function makeCentro(overrides = {}) {
    const centro = { id: 10, clave: 'D0', participaLealtad: true, permiteCanjeLealtad: true, ...overrides };
    centro.update = jest.fn(async (changes) => { Object.assign(centro, changes); return centro; });
    return centro;
  }

  test('404 si el centro de costo no existe', async () => {
    CentroCosto.findByPk.mockResolvedValue(null);

    await expect(configService.actualizarSucursal(999, { participaLealtad: false })).rejects.toMatchObject({ statusCode: 404 });
  });

  test('actualiza participaLealtad=false dejando permiteCanjeLealtad intacto (independientes)', async () => {
    const centro = makeCentro();
    CentroCosto.findByPk.mockResolvedValue(centro);

    const resultado = await configService.actualizarSucursal(10, { participaLealtad: false });

    expect(centro.update).toHaveBeenCalledWith({ participaLealtad: false });
    expect(resultado.participaLealtad).toBe(false);
    expect(resultado.permiteCanjeLealtad).toBe(true);
  });

  test('actualiza permiteCanjeLealtad=false dejando participaLealtad intacto (independientes, sentido inverso)', async () => {
    const centro = makeCentro();
    CentroCosto.findByPk.mockResolvedValue(centro);

    const resultado = await configService.actualizarSucursal(10, { permiteCanjeLealtad: false });

    expect(centro.update).toHaveBeenCalledWith({ permiteCanjeLealtad: false });
    expect(resultado.permiteCanjeLealtad).toBe(false);
    expect(resultado.participaLealtad).toBe(true);
  });

  test('ambos flags a la vez', async () => {
    const centro = makeCentro();
    CentroCosto.findByPk.mockResolvedValue(centro);

    await configService.actualizarSucursal(10, { participaLealtad: false, permiteCanjeLealtad: false });

    expect(centro.update).toHaveBeenCalledWith({ participaLealtad: false, permiteCanjeLealtad: false });
  });
});

// ── Catálogos de Kore (conceptos/formas de pago, 2026-10-26) ──────────────────
// `acumulaPuntos`/`esPuntos` son SIEMPRE manuales — un sync nunca los pisa, solo
// nombre/abreviatura/tipo (conceptos) o los hints informativos de Kore (formas
// de pago). Ver loyalty-config.service.js para el detalle de la decisión.

function makeConcepto(overrides = {}) {
  return { id: 1, koreId: 'c1', nombre: 'COBRO CONTRA ENTREGA', acumulaPuntos: false, activo: true, update: jest.fn(), ...overrides };
}

function makeFormaPago(overrides = {}) {
  return {
    id: 1, koreId: 'f1', nombre: 'EFECTIVO', acumulaPuntos: false, esPuntos: false,
    koreAcumulaPuntosHint: null, koreEsPuntosHint: null, activo: true, update: jest.fn(), ...overrides,
  };
}

describe('sincronizarConceptosKore', () => {
  test('concepto nuevo: se crea con acumulaPuntos:false, nunca pisa un valor manual existente', async () => {
    koreCatalogosClient.obtenerConceptosKore.mockResolvedValue([
      { Id: 'c1', Nombre: 'COBRO CONTRA ENTREGA', Abreviatura: 'CCE', Tipo: 'ENTRADA' },
    ]);
    LoyaltyKoreConcepto.findOrCreate.mockResolvedValue([makeConcepto(), true]);
    LoyaltyKoreConcepto.findAll.mockResolvedValue([]);

    const resultado = await configService.sincronizarConceptosKore();

    expect(LoyaltyKoreConcepto.findOrCreate).toHaveBeenCalledWith({
      where:    { koreId: 'c1' },
      defaults: expect.objectContaining({ koreId: 'c1', nombre: 'COBRO CONTRA ENTREGA', acumulaPuntos: false }),
    });
    expect(resultado).toEqual({ nuevos: 1, actualizados: 0, desactivados: 0 });
  });

  test('concepto existente: actualiza nombre/abreviatura/tipo, nunca toca acumulaPuntos', async () => {
    const existente = makeConcepto({ acumulaPuntos: true });
    koreCatalogosClient.obtenerConceptosKore.mockResolvedValue([
      { Id: 'c1', Nombre: 'NUEVO NOMBRE', Abreviatura: 'NN', Tipo: 'SALIDA' },
    ]);
    LoyaltyKoreConcepto.findOrCreate.mockResolvedValue([existente, false]);
    LoyaltyKoreConcepto.findAll.mockResolvedValue([existente]);

    const resultado = await configService.sincronizarConceptosKore();

    expect(existente.update).toHaveBeenCalledWith({ nombre: 'NUEVO NOMBRE', abreviatura: 'NN', tipo: 'SALIDA', activo: true });
    expect(existente.update).not.toHaveBeenCalledWith(expect.objectContaining({ acumulaPuntos: expect.anything() }));
    expect(resultado.actualizados).toBe(1);
  });

  test('concepto que ya no viene de Kore: se marca activo:false, nunca se borra', async () => {
    const yaNoViene = makeConcepto({ koreId: 'viejo' });
    koreCatalogosClient.obtenerConceptosKore.mockResolvedValue([]);
    LoyaltyKoreConcepto.findAll.mockResolvedValue([yaNoViene]);

    const resultado = await configService.sincronizarConceptosKore();

    expect(yaNoViene.update).toHaveBeenCalledWith({ activo: false });
    expect(resultado.desactivados).toBe(1);
  });
});

describe('sincronizarFormasPagoKore', () => {
  test('forma de pago nueva: se crea con acumulaPuntos/esPuntos en false, guarda los hints de Kore', async () => {
    koreCatalogosClient.obtenerFormasPagoKore.mockResolvedValue([
      { ID: 'f1', Nombre: 'EFECTIVO', AcumulaPuntosTuberos: true, EsPuntos: false },
    ]);
    LoyaltyKoreFormaPago.findOrCreate.mockResolvedValue([makeFormaPago(), true]);
    LoyaltyKoreFormaPago.findAll.mockResolvedValue([]);

    const resultado = await configService.sincronizarFormasPagoKore();

    expect(LoyaltyKoreFormaPago.findOrCreate).toHaveBeenCalledWith({
      where:    { koreId: 'f1' },
      defaults: expect.objectContaining({
        koreId: 'f1', nombre: 'EFECTIVO', acumulaPuntos: false, esPuntos: false,
        koreAcumulaPuntosHint: true, koreEsPuntosHint: false,
      }),
    });
    expect(resultado).toEqual({ nuevos: 1, actualizados: 0, desactivados: 0 });
  });

  test('forma de pago existente: refresca los hints de Kore, nunca toca acumulaPuntos/esPuntos reales', async () => {
    const existente = makeFormaPago({ acumulaPuntos: true, esPuntos: true, koreAcumulaPuntosHint: false });
    koreCatalogosClient.obtenerFormasPagoKore.mockResolvedValue([
      { ID: 'f1', Nombre: 'EFECTIVO', AcumulaPuntosTuberos: true, EsPuntos: false },
    ]);
    LoyaltyKoreFormaPago.findOrCreate.mockResolvedValue([existente, false]);
    LoyaltyKoreFormaPago.findAll.mockResolvedValue([existente]);

    await configService.sincronizarFormasPagoKore();

    expect(existente.update).toHaveBeenCalledWith({
      nombre: 'EFECTIVO', koreAcumulaPuntosHint: true, koreEsPuntosHint: false, activo: true,
    });
    expect(existente.update).not.toHaveBeenCalledWith(expect.objectContaining({ acumulaPuntos: expect.anything() }));
    expect(existente.update).not.toHaveBeenCalledWith(expect.objectContaining({ esPuntos: expect.anything() }));
  });
});

describe('actualizarConceptoKore', () => {
  test('actualiza acumulaPuntos', async () => {
    const concepto = makeConcepto();
    LoyaltyKoreConcepto.findByPk.mockResolvedValue(concepto);

    await configService.actualizarConceptoKore(1, { acumulaPuntos: true });

    expect(concepto.update).toHaveBeenCalledWith({ acumulaPuntos: true });
  });

  test('id inexistente: 404', async () => {
    LoyaltyKoreConcepto.findByPk.mockResolvedValue(null);
    await expect(configService.actualizarConceptoKore(999, { acumulaPuntos: true })).rejects.toMatchObject({ statusCode: 404 });
  });
});

describe('actualizarFormaPagoKore', () => {
  beforeEach(() => {
    sequelize.transaction.mockImplementation(async (cb) => cb({ fake: true }));
  });

  test('actualiza acumulaPuntos sin tocar esPuntos', async () => {
    const forma = makeFormaPago();
    LoyaltyKoreFormaPago.findByPk.mockResolvedValue(forma);

    await configService.actualizarFormaPagoKore(1, { acumulaPuntos: true });

    expect(forma.update).toHaveBeenCalledWith({ acumulaPuntos: true }, { transaction: { fake: true } });
    expect(LoyaltyKoreFormaPago.update).not.toHaveBeenCalled();
  });

  test('esPuntos:true limpia cualquier otra fila que ya lo tuviera, ANTES de guardar la propia', async () => {
    const forma = makeFormaPago({ id: 2 });
    LoyaltyKoreFormaPago.findByPk.mockResolvedValue(forma);

    await configService.actualizarFormaPagoKore(2, { esPuntos: true });

    const { Op } = require('sequelize');
    expect(LoyaltyKoreFormaPago.update).toHaveBeenCalledWith(
      { esPuntos: false },
      { where: { esPuntos: true, id: { [Op.ne]: 2 } }, transaction: { fake: true } },
    );
    expect(forma.update).toHaveBeenCalledWith({ esPuntos: true }, { transaction: { fake: true } });
  });

  test('id inexistente: 404', async () => {
    LoyaltyKoreFormaPago.findByPk.mockResolvedValue(null);
    await expect(configService.actualizarFormaPagoKore(999, { esPuntos: true })).rejects.toMatchObject({ statusCode: 404 });
  });
});

// ── Catálogo de niveles de Kore (2026-11-06) ──────────────────────────────────
// A diferencia de conceptos/formas de pago, `porcentaje` SÍ es autoritativo de Kore (se pisa en
// cada sync) — `esInicial` es el único campo manual de Numo. Bootstrap transicional: filas con
// `koreId:null` (sembradas por seed-lealtad.js) deben ADOPTARSE por nombre en el primer sync real,
// nunca duplicarse.

function makeNivel(overrides = {}) {
  return {
    id: 1, koreId: 'n1', nombre: 'Bronce', porcentaje: 1.5, color: null, esInicial: false, activo: true, update: jest.fn(), ...overrides,
  };
}

describe('sincronizarNivelesKore', () => {
  test('nivel nuevo (sin fila transicional previa): se crea con esInicial:false', async () => {
    koreCatalogosClient.obtenerNivelesKore.mockResolvedValue([{ Id: 'n1', Nombre: 'Bronce', Porcentaje: 1.5 }]);
    LoyaltyKoreNivel.findOne.mockResolvedValueOnce(null); // por koreId
    LoyaltyKoreNivel.create.mockResolvedValue(makeNivel());
    LoyaltyKoreNivel.findAll.mockResolvedValue([]);

    const resultado = await configService.sincronizarNivelesKore();

    expect(LoyaltyKoreNivel.findOne).toHaveBeenCalledWith({ where: { koreId: 'n1' } });
    expect(LoyaltyKoreNivel.create).toHaveBeenCalledWith({
      koreId: 'n1', nombre: 'Bronce', porcentaje: 1.5, color: null, activo: true, esInicial: false,
    });
    expect(resultado).toEqual({ nuevos: 1, actualizados: 0, desactivados: 0 });
  });

  test('acepta el shape real de Kore (camelCase: id/nombre/porcentajePuntos), no solo PascalCase', async () => {
    koreCatalogosClient.obtenerNivelesKore.mockResolvedValue([{ id: 6, nombre: 'Esmeralda', porcentajePuntos: 3 }]);
    LoyaltyKoreNivel.findOne.mockResolvedValueOnce(null); // por koreId
    LoyaltyKoreNivel.create.mockResolvedValue(makeNivel());
    LoyaltyKoreNivel.findAll.mockResolvedValue([]);

    const resultado = await configService.sincronizarNivelesKore();

    expect(LoyaltyKoreNivel.findOne).toHaveBeenCalledWith({ where: { koreId: '6' } });
    expect(LoyaltyKoreNivel.create).toHaveBeenCalledWith({
      koreId: '6', nombre: 'Esmeralda', porcentaje: 3, color: null, activo: true, esInicial: false,
    });
    expect(resultado).toEqual({ nuevos: 1, actualizados: 0, desactivados: 0 });
  });

  test('guarda el color hex real de Kore (camelCase) en cada sync — "último valor gana", igual que nombre/porcentaje', async () => {
    koreCatalogosClient.obtenerNivelesKore.mockResolvedValue([{ id: 1, nombre: 'Oro', porcentajePuntos: 2.5, color: '#E6DF0A' }]);
    const existente = makeNivel({ color: '#OLDCOLOR' });
    LoyaltyKoreNivel.findOne.mockResolvedValueOnce(existente);
    LoyaltyKoreNivel.findAll.mockResolvedValue([existente]);

    await configService.sincronizarNivelesKore();

    expect(existente.update).toHaveBeenCalledWith({
      koreId: '1', nombre: 'Oro', porcentaje: 2.5, color: '#E6DF0A', activo: true,
    });
  });

  test('sin color en el payload de Kore (PascalCase legado): persiste color:null, no lo omite', async () => {
    koreCatalogosClient.obtenerNivelesKore.mockResolvedValue([{ Id: 'n1', Nombre: 'Bronce', Porcentaje: 1.5 }]);
    const existente = makeNivel({ color: '#AAAAAA' });
    LoyaltyKoreNivel.findOne.mockResolvedValueOnce(existente);
    LoyaltyKoreNivel.findAll.mockResolvedValue([existente]);

    await configService.sincronizarNivelesKore();

    expect(existente.update).toHaveBeenCalledWith({
      koreId: 'n1', nombre: 'Bronce', porcentaje: 1.5, color: null, activo: true,
    });
  });

  test('adopta una fila transicional (koreId:null) por nombre en vez de duplicarla, preserva esInicial', async () => {
    const transicional = makeNivel({ id: 5, koreId: null, nombre: 'Bronce', porcentaje: null, esInicial: true });
    koreCatalogosClient.obtenerNivelesKore.mockResolvedValue([{ Id: 'n1', Nombre: 'Bronce', Porcentaje: 2 }]);
    LoyaltyKoreNivel.findOne
      .mockResolvedValueOnce(null) // por koreId: todavía no existe con ese id real
      .mockResolvedValueOnce(transicional); // por nombre, koreId:null: la fila de bootstrap
    LoyaltyKoreNivel.findAll.mockResolvedValue([transicional]);

    const resultado = await configService.sincronizarNivelesKore();

    expect(LoyaltyKoreNivel.findOne).toHaveBeenNthCalledWith(2, { where: { koreId: null, nombre: 'Bronce' } });
    expect(transicional.update).toHaveBeenCalledWith({
      koreId: 'n1', nombre: 'Bronce', porcentaje: 2, color: null, activo: true,
    });
    expect(LoyaltyKoreNivel.create).not.toHaveBeenCalled();
    expect(resultado.actualizados).toBe(1);
  });

  test('nivel existente (ya con koreId real): refresca porcentaje/nombre, nunca toca esInicial', async () => {
    const existente = makeNivel({ esInicial: true, porcentaje: 1 });
    koreCatalogosClient.obtenerNivelesKore.mockResolvedValue([{ Id: 'n1', Nombre: 'Bronce Plus', Porcentaje: 1.75 }]);
    LoyaltyKoreNivel.findOne.mockResolvedValueOnce(existente);
    LoyaltyKoreNivel.findAll.mockResolvedValue([existente]);

    await configService.sincronizarNivelesKore();

    expect(existente.update).toHaveBeenCalledWith({
      koreId: 'n1', nombre: 'Bronce Plus', porcentaje: 1.75, color: null, activo: true,
    });
    expect(existente.update).not.toHaveBeenCalledWith(expect.objectContaining({ esInicial: expect.anything() }));
  });

  test('nivel que ya no viene de Kore se marca activo:false; una fila transicional (koreId:null) NUNCA se desactiva sola', async () => {
    const yaNoViene = makeNivel({ id: 2, koreId: 'viejo' });
    const transicionalSinAdoptar = makeNivel({ id: 3, koreId: null, nombre: 'Platino' });
    koreCatalogosClient.obtenerNivelesKore.mockResolvedValue([]);
    LoyaltyKoreNivel.findAll.mockResolvedValue([yaNoViene, transicionalSinAdoptar]);

    const resultado = await configService.sincronizarNivelesKore();

    expect(yaNoViene.update).toHaveBeenCalledWith({ activo: false });
    expect(transicionalSinAdoptar.update).not.toHaveBeenCalled();
    expect(resultado.desactivados).toBe(1);
  });
});

describe('listarNivelesKore', () => {
  test('ordena por porcentaje ascendente', async () => {
    LoyaltyKoreNivel.findAll.mockResolvedValue([]);
    await configService.listarNivelesKore({ soloActivos: true });
    expect(LoyaltyKoreNivel.findAll).toHaveBeenCalledWith({ where: { activo: true }, order: [['porcentaje', 'ASC']] });
  });
});

// Rango de nivel (2026-12-02, pedido explícito del usuario) — reemplaza comparar `nivel` a texto
// plano (ej. `=== 'Oro'`) en el frontend, ver tierRank en lealtad-consulta.component.ts.
describe('obtenerRangoNivel', () => {
  test('nombre vacío/null: null sin consultar la base', async () => {
    expect(await configService.obtenerRangoNivel(null)).toBeNull();
    expect(await configService.obtenerRangoNivel('')).toBeNull();
    expect(LoyaltyKoreNivel.findAll).not.toHaveBeenCalled();
  });

  test('nivel en el medio del catálogo activo (3 niveles, ordenados por porcentaje ASC)', async () => {
    LoyaltyKoreNivel.findAll.mockResolvedValue([
      makeNivel({ nombre: 'Bronce', porcentaje: 1 }),
      makeNivel({ nombre: 'Plata', porcentaje: 2 }),
      makeNivel({ nombre: 'Oro', porcentaje: 3 }),
    ]);

    const resultado = await configService.obtenerRangoNivel('Plata');

    expect(LoyaltyKoreNivel.findAll).toHaveBeenCalledWith({ where: { activo: true }, order: [['porcentaje', 'ASC']] });
    expect(resultado).toEqual({ rango: 2, total: 3 });
  });

  test('primer y último nivel del catálogo: rango 1 y rango = total', async () => {
    LoyaltyKoreNivel.findAll.mockResolvedValue([
      makeNivel({ nombre: 'Bronce', porcentaje: 1 }),
      makeNivel({ nombre: 'Plata', porcentaje: 2 }),
      makeNivel({ nombre: 'Oro', porcentaje: 3 }),
    ]);

    expect(await configService.obtenerRangoNivel('Bronce')).toEqual({ rango: 1, total: 3 });
    expect(await configService.obtenerRangoNivel('Oro')).toEqual({ rango: 3, total: 3 });
  });

  test('nombre que no existe entre los activos (nivel desactivado/huérfano): null', async () => {
    LoyaltyKoreNivel.findAll.mockResolvedValue([makeNivel({ nombre: 'Plata', porcentaje: 2 })]);

    expect(await configService.obtenerRangoNivel('Nivel Viejo Desactivado')).toBeNull();
  });
});

describe('actualizarNivelKore', () => {
  beforeEach(() => {
    sequelize.transaction.mockImplementation(async (cb) => cb({ fake: true }));
  });

  test('esInicial:true limpia cualquier otra fila que ya lo tuviera, ANTES de guardar la propia', async () => {
    const nivel = makeNivel({ id: 2, esInicial: false });
    LoyaltyKoreNivel.findByPk.mockResolvedValue(nivel);

    await configService.actualizarNivelKore(2, { esInicial: true });

    const { Op } = require('sequelize');
    expect(LoyaltyKoreNivel.update).toHaveBeenCalledWith(
      { esInicial: false },
      { where: { esInicial: true, id: { [Op.ne]: 2 } }, transaction: { fake: true } },
    );
    expect(nivel.update).toHaveBeenCalledWith({ esInicial: true }, { transaction: { fake: true } });
  });

  test('esInicial:false no toca las demás filas', async () => {
    const nivel = makeNivel({ esInicial: true });
    LoyaltyKoreNivel.findByPk.mockResolvedValue(nivel);

    await configService.actualizarNivelKore(1, { esInicial: false });

    expect(LoyaltyKoreNivel.update).not.toHaveBeenCalled();
    expect(nivel.update).toHaveBeenCalledWith({ esInicial: false }, { transaction: { fake: true } });
  });

  test('sin esInicial en el payload: no toca nada, no abre transacción de más', async () => {
    const nivel = makeNivel();
    LoyaltyKoreNivel.findByPk.mockResolvedValue(nivel);

    await configService.actualizarNivelKore(1, {});

    expect(nivel.update).not.toHaveBeenCalled();
  });

  test('id inexistente: 404', async () => {
    LoyaltyKoreNivel.findByPk.mockResolvedValue(null);
    await expect(configService.actualizarNivelKore(999, { esInicial: true })).rejects.toMatchObject({ statusCode: 404 });
  });
});
