'use strict';

// bank.service.listMovements.search.test.js — buscador general de Bancos (2026-12-29, pedido
// explícito del usuario: "cuando trato de buscar un importe, no lo detecta"). No era un bug del
// matching por monto (ya funcionaba) — el término se interpretaba SOLO como monto O SOLO como
// texto, nunca ambos combinados: escribir "10000 santander" no filtraba por banco, porque el
// texto completo no matcheaba ningún campo y el banco escrito se ignoraba. Ahora, si el término
// trae un token numérico MÁS texto, se exige monto Y texto ($and); con un solo token, el
// comportamiento es idéntico al de siempre ($or).
//
// Mismo patrón que bank.service.getCards.rangoExplicito.test.js: mockear BankMovement por
// completo e inspeccionar el pipeline armado, sin tocar Mongo real.
jest.mock('./BankMovement.model');
jest.mock('../collection-requests/CollectionRequest.model');
jest.mock('./repositories/bank-config.repository');

const BankMovement      = require('./BankMovement.model');
const CollectionRequest = require('../collection-requests/CollectionRequest.model');
const { listMovements } = require('./bank.service');

describe('listMovements() — buscador general: monto + texto combinados', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    BankMovement.aggregate.mockResolvedValue([]);
    BankMovement.countDocuments.mockResolvedValue(0);
    BankMovement.find.mockReturnValue({
      sort: () => ({ skip: () => ({ limit: () => ({ lean: () => Promise.resolve([]) }) }) }),
    });
    CollectionRequest.find.mockReturnValue({ lean: () => Promise.resolve([]) });
  });

  function pipelineDeLaUltimaLlamada() {
    return BankMovement.aggregate.mock.calls[0][0];
  }

  test('solo monto (sin texto): $or de siempre, incluye deposito/retiro en rango', async () => {
    await listMovements({ search: '10000' });
    const match = pipelineDeLaUltimaLlamada()[0].$match;
    // Sin decimales tipeados → tolerancia de 1 peso completo (lo=num, hi=num+1).
    expect(match.$or).toEqual(expect.arrayContaining([
      { deposito: { $gte: 10000, $lte: 10001 } },
      { retiro:   { $gte: 10000, $lte: 10001 } },
    ]));
    expect(match.$and).toBeUndefined();
  });

  test('solo texto (sin número): $or de siempre, ahora también contra "banco"', async () => {
    await listMovements({ search: 'santander' });
    const match = pipelineDeLaUltimaLlamada()[0].$match;
    expect(match.$or).toEqual(expect.arrayContaining([{ banco: expect.any(RegExp) }]));
    expect(match.$and).toBeUndefined();
  });

  test('monto + texto ("10000 santander"): exige AMBOS ($and), no uno u otro', async () => {
    await listMovements({ search: '10000 santander' });
    const match = pipelineDeLaUltimaLlamada()[0].$match;
    expect(match.$or).toBeUndefined();
    expect(match.$and).toHaveLength(2);
    const [grupoMonto, grupoTexto] = match.$and;
    expect(grupoMonto.$or).toEqual(expect.arrayContaining([
      { deposito: { $gte: 10000, $lte: 10001 } },
      { retiro:   { $gte: 10000, $lte: 10001 } },
    ]));
    expect(grupoTexto.$or).toEqual(expect.arrayContaining([{ banco: expect.any(RegExp) }]));
    // El texto que matchea es SOLO "santander" (el monto ya se extrajo aparte) — una fila con
    // concepto "SPEI SANTANDER" pero deposito=50000 NO debería calificar solo por el texto.
    expect(grupoTexto.$or[0].concepto.source).toBe('santander');
  });

  test('texto antes del monto ("santander 10000"): mismo resultado, orden del token no importa', async () => {
    await listMovements({ search: 'santander 10000' });
    const match = pipelineDeLaUltimaLlamada()[0].$match;
    expect(match.$and).toHaveLength(2);
    expect(match.$and[1].$or[0].concepto.source).toBe('santander');
  });

  test('monto con decimales + texto ("1234.50 bbva"): la tolerancia sigue siendo por decimales ingresados', async () => {
    await listMovements({ search: '1234.50 bbva' });
    const match = pipelineDeLaUltimaLlamada()[0].$match;
    const grupoMonto = match.$and[0];
    // 2 decimales tipeados → tolerancia ±0.005 (mismo criterio ya existente).
    expect(grupoMonto.$or).toEqual(expect.arrayContaining([
      { deposito: { $gte: 1234.495, $lte: 1234.505 } },
      { retiro:   { $gte: 1234.495, $lte: 1234.505 } },
    ]));
  });

  test('sin search: no arma ni $or ni $and de búsqueda', async () => {
    await listMovements({});
    // Sin search, useAggregation es false salvo sortBy=diferencia — acá cae a find(), no aggregate.
    expect(BankMovement.aggregate).not.toHaveBeenCalled();
    expect(BankMovement.find).toHaveBeenCalled();
    const filter = BankMovement.find.mock.calls[0][0];
    expect(filter.$or).toBeUndefined();
    expect(filter.$and).toBeUndefined();
  });
});
