'use strict';

// bank.service.graciaNuevo.test.js — cubre _resolverStatusGraciaNuevo(), el fix al bug real
// reportado por el usuario 2026-12-08: aplicarLogicaErp() se escribió antes de que existiera
// el status 'nuevo' (Conciliación Bancaria Fase 1) y siempre resolvía 'no_identificado' al
// desvincular una CxC o quitar la ficha de un movimiento que estaba en 'nuevo' antes de
// identificarse — sin importar si seguía dentro de DIAS_GRACIA_NUEVO (saltándose la gracia
// que bankNuevoReclasificacionCron.js sí respeta).
//
// Cubre los 3 puntos afectados: updateErpIds() (botón "✕", quitar UNA CxC puntual),
// setErpIds() (PUT que reemplaza todo el arreglo) y deleteFicha() (quitar la ficha).
//
// Mockea bank-rule.repository y global-config.service (nuevos requires de
// _resolverStatusGraciaNuevo) además de los mocks ya estándar de este módulo — ningún otro
// archivo bank.service.*.test.js los mockeaba todavía porque ninguno llegaba a este código.
jest.mock('./BankMovement.model');
jest.mock('../../../shared/services/rbac-store');
jest.mock('../../shared/socket');
jest.mock('./repositories/bank-rule.repository');
jest.mock('../../../shared/services/global-config.service', () => ({ getValue: jest.fn() }));

const BankMovement        = require('./BankMovement.model');
const rbacStore           = require('../../../shared/services/rbac-store');
const bankRuleRepo        = require('./repositories/bank-rule.repository');
const globalConfigService = require('../../../shared/services/global-config.service');
const bankService         = require('./bank.service');

// Mongoose Query real es thenable Y chainable (.session() devuelve el mismo query) — mismo
// helper que bank.service.setErpIds.test.js, reusado acá para setErpIds.
function fakeQuery(mov) {
  const q = { session: jest.fn(() => q), then: (resolve) => resolve(mov) };
  return q;
}

const HOY         = new Date();
const AYER        = new Date(HOY.getTime() - 1 * 24 * 60 * 60 * 1000);
const HACE_5_DIAS  = new Date(HOY.getTime() - 5 * 24 * 60 * 60 * 1000);

function fakeMov(overrides = {}) {
  return {
    _id: 'mov-1', banco: 'BBVA', deposito: 1000, concepto: 'x',
    erpIds: ['CXC-1'],
    erpLinks: [{ erpId: 'CXC-1', saldoActual: 0, saldoPagadoTotal: 1000 }],
    identificadoPor: [{ userId: 'user-1', erpId: 'CXC-1', fechaId: new Date() }],
    historialVinculacion: [], status: 'identificado',
    createdAt: AYER,
    ficha: null, fichaBy: null, fichaNombre: null, fichaAt: null,
    primeraIdentificacionAt: new Date('2026-01-01'), primeraIdentificacionPor: { userId: 'user-1', nombre: 'Ana' },
    save: jest.fn(function () { return Promise.resolve(this); }),
    ...overrides,
  };
}

const ADMIN = { _id: 'user-1', role: 'admin' };

beforeEach(() => {
  jest.clearAllMocks();
  rbacStore.hasPermission = jest.fn().mockResolvedValue(true);
  globalConfigService.getValue.mockResolvedValue('2'); // DIAS_GRACIA_NUEVO=2 días, por default
  bankRuleRepo.listByBanco = jest.fn().mockResolvedValue([]);
});

describe('_resolverStatusGraciaNuevo vía updateErpIds (botón "✕" del modal ERP)', () => {
  test('dentro de la ventana de gracia: vuelve a "nuevo" en vez de "no_identificado"', async () => {
    const mov = fakeMov({ createdAt: AYER }); // 1 día de antigüedad, gracia=2 días -> sigue vigente
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await bankService.updateErpIds('mov-1', 'remove', 'CXC-1', ADMIN);

    expect(mov.status).toBe('nuevo');
    expect(globalConfigService.getValue).toHaveBeenCalledWith('bancos', 'DIAS_GRACIA_NUEVO');
  });

  test('fuera de la ventana de gracia, sin ninguna regla que matchee: "no_identificado"', async () => {
    const mov = fakeMov({ createdAt: HACE_5_DIAS });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await bankService.updateErpIds('mov-1', 'remove', 'CXC-1', ADMIN);

    expect(mov.status).toBe('no_identificado');
  });

  test('fuera de la ventana de gracia, con una regla "cambiar_estado" vigente que matchea: usa el estadoDestino de la regla, no "no_identificado"', async () => {
    const mov = fakeMov({ createdAt: HACE_5_DIAS, concepto: 'SPEI COMPENSACION BANXICO' });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);
    bankRuleRepo.listByBanco = jest.fn((_banco, { accion }) => Promise.resolve(
      accion === 'cambiar_estado'
        ? [{ nombre: 'r1', condiciones: [{ campo: 'concepto', operador: 'contiene', valor: 'compensacion' }], logica: 'Y', estadoDestino: 'reclasificado' }]
        : [],
    ));

    await bankService.updateErpIds('mov-1', 'remove', 'CXC-1', ADMIN);

    expect(mov.status).toBe('reclasificado');
  });

  test('fuera de la ventana de gracia, con una regla "categorizar" con estadoDestino que matchea: prioridad sobre cambiar_estado, igual que applyRules()', async () => {
    const mov = fakeMov({ createdAt: HACE_5_DIAS, concepto: 'EMBARGO JUDICIAL' });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);
    bankRuleRepo.listByBanco = jest.fn((_banco, { accion }) => Promise.resolve(
      accion === 'categorizar'
        ? [{ nombre: 'EMBARGO', condiciones: [{ campo: 'concepto', operador: 'contiene', valor: 'embargo' }], logica: 'Y', estadoDestino: 'otros' }]
        : [{ nombre: 'otra', condiciones: [{ campo: 'concepto', operador: 'contiene', valor: 'embargo' }], logica: 'Y', estadoDestino: 'reclasificado' }],
    ));

    await bankService.updateErpIds('mov-1', 'remove', 'CXC-1', ADMIN);

    expect(mov.status).toBe('otros');
  });

  test('status natural YA es "identificado" (otro erpLink sigue cubriendo el depósito): no se activa el helper, ni se consulta config/reglas', async () => {
    const mov = fakeMov({
      createdAt: AYER,
      erpIds: ['CXC-1', 'CXC-2'],
      erpLinks: [
        { erpId: 'CXC-1', saldoPagadoTotal: 1 },
        { erpId: 'CXC-2', saldoPagadoTotal: 1000 },
      ],
      identificadoPor: [
        { userId: 'user-1', erpId: 'CXC-1', fechaId: new Date() },
        { userId: 'user-1', erpId: 'CXC-2', fechaId: new Date() },
      ],
    });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await bankService.updateErpIds('mov-1', 'remove', 'CXC-1', ADMIN);

    expect(mov.status).toBe('identificado');
    expect(globalConfigService.getValue).not.toHaveBeenCalled();
    expect(bankRuleRepo.listByBanco).not.toHaveBeenCalled();
  });

  test('DIAS_GRACIA_NUEVO inválido/no configurado: se conserva "no_identificado" (no se arriesga una restauración sin poder confirmar la ventana)', async () => {
    globalConfigService.getValue.mockResolvedValue(null);
    const mov = fakeMov({ createdAt: AYER });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await bankService.updateErpIds('mov-1', 'remove', 'CXC-1', ADMIN);

    expect(mov.status).toBe('no_identificado');
  });
});

describe('_resolverStatusGraciaNuevo vía setErpIds (PUT que reemplaza todo erpLinks)', () => {
  test('dentro de la ventana de gracia: desvincular con erpLinks:[] vuelve a "nuevo"', async () => {
    const mov = fakeMov({ createdAt: AYER });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds('mov-1', [], ADMIN);

    expect(updated.status).toBe('nuevo');
  });

  test('fuera de la ventana de gracia: desvincular con erpLinks:[] cae a "no_identificado"', async () => {
    const mov = fakeMov({ createdAt: HACE_5_DIAS });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds('mov-1', [], ADMIN);

    expect(updated.status).toBe('no_identificado');
  });
});

describe('_resolverStatusGraciaNuevo vía deleteFicha', () => {
  test('dentro de la ventana de gracia: quitar la ficha de un movimiento sin erpLinks vuelve a "nuevo"', async () => {
    const mov = fakeMov({
      createdAt: AYER, erpIds: [], erpLinks: [], identificadoPor: [],
      ficha: 'F-001', fichaBy: 'user-1', fichaNombre: 'Ana', fichaAt: new Date(),
      status: 'identificado',
    });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await bankService.deleteFicha('mov-1', ADMIN);

    expect(mov.status).toBe('nuevo');
  });

  test('fuera de la ventana de gracia: quitar la ficha cae a "no_identificado"', async () => {
    const mov = fakeMov({
      createdAt: HACE_5_DIAS, erpIds: [], erpLinks: [], identificadoPor: [],
      ficha: 'F-001', fichaBy: 'user-1', fichaNombre: 'Ana', fichaAt: new Date(),
      status: 'identificado',
    });
    BankMovement.findById = jest.fn().mockResolvedValue(mov);

    await bankService.deleteFicha('mov-1', ADMIN);

    expect(mov.status).toBe('no_identificado');
  });
});
