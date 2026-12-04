'use strict';

// bank-rules.service.js#applyRules() — sin test dedicado hasta ahora. Cubre el cambio
// 2026-12-01 (Conciliación Bancaria fase 1): signature nueva `applyRules(banco, { soloSinCategoria,
// matchExtra })` en vez de `applyRules(banco, soloSinCategoria)` — matchExtra lo usa
// bankNuevoReclasificacionCron.js para acotar a los 'nuevo' vencidos sin reescribir la lógica de
// matching. Mock de BankMovement.model (find/bulkWrite) y del repo de reglas — matchRegla() corre
// real (lógica interna pura, mismo criterio que setErpIds.test.js con aplicarLogicaErp).
jest.mock('./BankMovement.model');
jest.mock('./repositories/bank-rule.repository');

const BankMovement = require('./BankMovement.model');
const bankRuleRepo  = require('./repositories/bank-rule.repository');
const { applyRules } = require('./bank-rules.service');

// Replica la query real: BankMovement.find(filter).skip(n).limit(m).lean() — un solo lote
// (menos de BATCH=500 docs) alcanza para que el while(true) corte en la primera vuelta.
function mockFindOnce(docs) {
  BankMovement.find.mockReturnValue({
    skip:  jest.fn().mockReturnThis(),
    limit: jest.fn().mockReturnThis(),
    lean:  jest.fn().mockResolvedValueOnce(docs).mockResolvedValue([]),
  });
}

beforeEach(() => {
  jest.clearAllMocks();
  BankMovement.bulkWrite = jest.fn().mockResolvedValue({});
});

describe('applyRules() — matchExtra (2026-12-01)', () => {
  test('sin opts (llamada vieja, sin 2do argumento): sigue funcionando igual que antes', async () => {
    bankRuleRepo.listByBanco.mockResolvedValue([]);
    mockFindOnce([{ _id: 'm1', status: 'no_identificado', categoria: null }]);

    const result = await applyRules('BBVA');

    expect(BankMovement.find).toHaveBeenCalledWith({ banco: 'BBVA', isActive: true });
    expect(result).toEqual({ actualizados: 0, sinCambio: 1 });
  });

  test('soloSinCategoria=true (llamada vieja con options object): arma el $or esperado', async () => {
    bankRuleRepo.listByBanco.mockResolvedValue([]);
    mockFindOnce([]);

    await applyRules('BBVA', { soloSinCategoria: true });

    // Con cualquier condición extra (soloSinCategoria o matchExtra) el filtro se envuelve en
    // $and — mismo resultado de matching que el shape plano de antes, MongoDB lo evalúa igual.
    expect(BankMovement.find).toHaveBeenCalledWith({
      $and: [
        { banco: 'BBVA', isActive: true },
        { $or: [{ categoria: null }, { categoria: { $exists: false } }] },
      ],
    });
  });

  test('matchExtra solo: se agrega al filtro vía $and, sin pisar banco/isActive', async () => {
    bankRuleRepo.listByBanco.mockResolvedValue([]);
    mockFindOnce([]);

    await applyRules('BBVA', { matchExtra: { status: 'nuevo', createdAt: { $lt: new Date('2026-12-01') } } });

    expect(BankMovement.find).toHaveBeenCalledWith({
      $and: [
        { banco: 'BBVA', isActive: true },
        { status: 'nuevo', createdAt: { $lt: new Date('2026-12-01') } },
      ],
    });
  });

  test('soloSinCategoria + matchExtra juntos: ambos conviven en el mismo $and, ninguno se pisa', async () => {
    bankRuleRepo.listByBanco.mockResolvedValue([]);
    mockFindOnce([]);

    await applyRules('BBVA', { soloSinCategoria: true, matchExtra: { status: 'nuevo' } });

    expect(BankMovement.find).toHaveBeenCalledWith({
      $and: [
        { banco: 'BBVA', isActive: true },
        { $or: [{ categoria: null }, { categoria: { $exists: false } }] },
        { status: 'nuevo' },
      ],
    });
  });

  // BUG REAL encontrado 2026-12-04 (reportado por el usuario: "sigo viendo el mismo valor de
  // 'nuevo'") a partir de este mismo test: el título original decía "reclasifica a
  // no_identificado por defecto", pero la aserción de abajo siempre probó lo contrario — nadie
  // notó que el nombre no coincidía con el cuerpo. Comportamiento de ESTA función confirmado
  // correcto e intencional (es el motor que usa también el botón manual "Aplicar reglas", que
  // nunca debe "adivinar" un status sin una regla real); el fix del default vive en el CRON
  // (bankNuevoReclasificacionCron.js), no acá — ver su test dedicado.
  test('matchExtra con status:"nuevo": SIN regla que matchee, NO toca el status (no "adivina" un default)', async () => {
    bankRuleRepo.listByBanco.mockResolvedValue([]);
    mockFindOnce([{ _id: 'm1', status: 'nuevo', categoria: null, concepto: 'ALGO SIN REGLA' }]);

    const result = await applyRules('BBVA', { matchExtra: { status: 'nuevo' } });

    // Sin reglas, estadoDestino nunca se resuelve -> matchedEstado queda null -> statusChanged=false.
    // El movimiento sigue en 'nuevo' hasta que SÍ exista una regla cambiar_estado, o hasta que el
    // cron (no esta función) le fuerce un default tras vencer la gracia.
    expect(result).toEqual({ actualizados: 0, sinCambio: 1 });
  });

  test('matchExtra con status:"nuevo": una regla cambiar_estado resuelve a reclasificado', async () => {
    bankRuleRepo.listByBanco
      .mockResolvedValueOnce([]) // categorizar
      .mockResolvedValueOnce([{ // cambiar_estado
        nombre: 'SPEI COMPENSACION', estadoDestino: 'reclasificado',
        condiciones: [{ campo: 'concepto', operador: 'contiene', valor: 'COMPENSACION' }],
        logica: 'Y',
      }]);
    mockFindOnce([{ _id: 'm1', status: 'nuevo', categoria: null, concepto: 'SPEI COMPENSACION REF 123' }]);

    const result = await applyRules('BBVA', { matchExtra: { status: 'nuevo' } });

    expect(result).toEqual({ actualizados: 1, sinCambio: 0 });
    expect(BankMovement.bulkWrite).toHaveBeenCalledWith(
      [{ updateOne: { filter: { _id: 'm1' }, update: { $set: { status: 'reclasificado' } } } }],
      { ordered: false },
    );
  });
});
