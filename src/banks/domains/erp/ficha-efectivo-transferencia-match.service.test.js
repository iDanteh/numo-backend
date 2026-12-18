'use strict';

// ficha-efectivo-transferencia-match.service.test.js — reemplazo de
// caja-transferencia-match.service.test.js: buscarCandidatos()/buscarCandidatosBatch()
// anclan en fechaFin del match (snapshot de FichaEfectivo) en vez de fechaRecepcion de
// CajaTransferencia, con ventana SOLO hacia adelante (ver AJUSTE #1 en el service) y
// combinaciones de 2-3 movimientos que suman el importe (ver AJUSTE #2 en el service).
jest.mock('../banks/BankMovement.model');
jest.mock('../../../shared/services/global-config.service');
jest.mock('../reportes-por-facturar/FichaEfectivo.model');

const BankMovement = require('../banks/BankMovement.model');
const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const globalConfigService = require('../../../shared/services/global-config.service');
const {
  buscarCandidatos, buscarCandidatosBatch, _ventanaDias, _normalizarCategoria, VENTANA_DEFAULT_DIAS, MAX_COMBINACION,
} = require('./ficha-efectivo-transferencia-match.service');

const CATEGORIA = 'Depósito en efectivo';

function fakeFind(result) {
  return { lean: jest.fn().mockResolvedValue(result) };
}

// FichaEfectivo.find(...).select('_id').lean() — cadena distinta de BankMovement.find(...).lean().
function fakeFindConSelect(result) {
  return { select: jest.fn().mockReturnValue({ lean: jest.fn().mockResolvedValue(result) }) };
}

beforeEach(() => {
  jest.clearAllMocks();
});

describe('_ventanaDias', () => {
  test('config sin sembrar: usa el default interno', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('No existe la configuración bancos.X'));
    expect(await _ventanaDias()).toBe(VENTANA_DEFAULT_DIAS);
  });

  test('config con un valor numérico válido: lo usa', async () => {
    globalConfigService.getValue.mockResolvedValue('7');
    expect(await _ventanaDias()).toBe(7);
  });

  test('config con basura (no numérica): usa el default interno', async () => {
    globalConfigService.getValue.mockResolvedValue('no-es-numero');
    expect(await _ventanaDias()).toBe(VENTANA_DEFAULT_DIAS);
  });
});

describe('_normalizarCategoria', () => {
  test('ignora mayúsculas/minúsculas y acentos', () => {
    expect(_normalizarCategoria('DEPOSITO EN EFECTIVO')).toBe(_normalizarCategoria('Depósito en efectivo'));
  });
});

describe('MAX_COMBINACION', () => {
  test('tope exportado es 3 (dos o más depósitos partidos, con límite explícito)', () => {
    expect(MAX_COMBINACION).toBe(3);
  });
});

describe('buscarCandidatos', () => {
  beforeEach(() => {
    globalConfigService.getValue.mockResolvedValue('5');
  });

  test('sin fechaFin: no consulta Mongo, devuelve []', async () => {
    const candidatos = await buscarCandidatos({ importe: 100, fechaFin: null });
    expect(candidatos).toEqual([]);
    expect(BankMovement.find).not.toHaveBeenCalled();
  });

  test('consulta por erpLinks+status+fecha (categoria NO se filtra en Mongo — se normaliza en JS)', async () => {
    BankMovement.find = jest.fn(() => fakeFind([]));
    await buscarCandidatos({ importe: 100, fechaFin: '2026-09-01' });

    expect(BankMovement.find).toHaveBeenCalledTimes(1);
    const filtro = BankMovement.find.mock.calls[0][0];
    expect(filtro.categoria).toBeUndefined();
    expect(filtro.erpLinks).toEqual({ $size: 0 });
    expect(filtro.status).toEqual({ $ne: 'identificado' });
    expect(filtro.fecha.$gte).toBeInstanceOf(Date);
    expect(filtro.fecha.$lte).toBeInstanceOf(Date);
  });

  // AJUSTE #1 (pedido explícito del usuario): fechaFin es siempre ANTERIOR al depósito real
  // — la ventana es SOLO hacia adelante, nunca hacia atrás.
  test('ventana SOLO hacia adelante: desde=fechaFin (sin restar días), hasta=fechaFin+ventana', async () => {
    BankMovement.find = jest.fn(() => fakeFind([]));
    await buscarCandidatos({ importe: 100, fechaFin: '2026-12-08' });

    const filtro = BankMovement.find.mock.calls[0][0];
    expect(filtro.fecha.$gte.toISOString().slice(0, 10)).toBe('2026-12-08');
    expect(filtro.fecha.$lte.toISOString().slice(0, 10)).toBe('2026-12-13'); // +5 días default
  });

  test('match 1:1 exacto: devuelve un solo grupo con ese movimiento', async () => {
    const mov = { _id: 'mov-1', categoria: CATEGORIA, deposito: 1500 };
    BankMovement.find = jest.fn(() => fakeFind([mov, { _id: 'mov-2', categoria: CATEGORIA, deposito: 300 }]));

    const candidatos = await buscarCandidatos({ importe: 1500, fechaFin: '2026-09-01' });

    expect(candidatos).toEqual([[mov]]);
  });

  test('2+ movimientos empatan en monto exacto: TODOS se devuelven, cada uno su propio grupo', async () => {
    const mov1 = { _id: 'mov-1', categoria: CATEGORIA, deposito: 1200 };
    const mov2 = { _id: 'mov-2', categoria: CATEGORIA, deposito: 1200 };
    BankMovement.find = jest.fn(() => fakeFind([mov1, mov2]));

    const candidatos = await buscarCandidatos({ importe: 1200, fechaFin: '2026-09-01' });

    expect(candidatos).toEqual([[mov1], [mov2]]);
  });

  test('categoria con mayúsculas/sin acento (texto libre de Reglas): sigue matcheando', async () => {
    const mov = { _id: 'mov-1', categoria: 'DEPOSITO EN EFECTIVO', deposito: 500 };
    BankMovement.find = jest.fn(() => fakeFind([mov]));

    const candidatos = await buscarCandidatos({ importe: 500, fechaFin: '2026-09-01' });

    expect(candidatos).toEqual([[mov]]);
  });

  test('monto fuera de tolerancia: no matchea', async () => {
    const mov = { _id: 'mov-1', categoria: CATEGORIA, deposito: 500 };
    BankMovement.find = jest.fn(() => fakeFind([mov]));

    const candidatos = await buscarCandidatos({ importe: 600, fechaFin: '2026-09-01' });

    expect(candidatos).toEqual([]);
  });

  // AJUSTE #2 (pedido explícito del usuario, caso real: ficha de $395,475.00 depositada en
  // 2 exhibiciones de $350,475.00 + $45,000.00 porque no entraba en una sola boleta).
  describe('combinaciones de 2-3 movimientos que suman el importe', () => {
    test('2 depósitos que suman el importe: se devuelven como 1 grupo de 2', async () => {
      const movA = { _id: 'mov-a', categoria: CATEGORIA, deposito: 350475 };
      const movB = { _id: 'mov-b', categoria: CATEGORIA, deposito: 45000 };
      BankMovement.find = jest.fn(() => fakeFind([movA, movB]));

      const candidatos = await buscarCandidatos({ importe: 395475, fechaFin: '2026-12-08' });

      expect(candidatos).toEqual([[movA, movB]]);
    });

    test('3 depósitos que suman el importe: se devuelven como 1 grupo de 3', async () => {
      const movA = { _id: 'mov-a', categoria: CATEGORIA, deposito: 100000 };
      const movB = { _id: 'mov-b', categoria: CATEGORIA, deposito: 50000 };
      const movC = { _id: 'mov-c', categoria: CATEGORIA, deposito: 25000 };
      BankMovement.find = jest.fn(() => fakeFind([movA, movB, movC]));

      const candidatos = await buscarCandidatos({ importe: 175000, fechaFin: '2026-12-08' });

      expect(candidatos).toEqual([[movA, movB, movC]]);
    });

    test('exacto + combinación coexisten: se devuelven ambos como grupos separados', async () => {
      const exacto = { _id: 'mov-exacto', categoria: CATEGORIA, deposito: 1000 };
      const movA = { _id: 'mov-a', categoria: CATEGORIA, deposito: 600 };
      const movB = { _id: 'mov-b', categoria: CATEGORIA, deposito: 400 };
      BankMovement.find = jest.fn(() => fakeFind([exacto, movA, movB]));

      const candidatos = await buscarCandidatos({ importe: 1000, fechaFin: '2026-12-08' });

      expect(candidatos).toEqual([[exacto], [movA, movB]]);
    });

    test('4 depósitos NO suman en conjunto (solo entre sí en subgrupos de 4): ninguna combinación de hasta 3', async () => {
      const movs = [
        { _id: 'mov-1', categoria: CATEGORIA, deposito: 100 },
        { _id: 'mov-2', categoria: CATEGORIA, deposito: 100 },
        { _id: 'mov-3', categoria: CATEGORIA, deposito: 100 },
        { _id: 'mov-4', categoria: CATEGORIA, deposito: 100 },
      ];
      BankMovement.find = jest.fn(() => fakeFind(movs));

      // Solo la suma de los 4 ($400) calza — ninguna combinación de 1, 2 o 3 de ellos suma 400.
      const candidatos = await buscarCandidatos({ importe: 400, fechaFin: '2026-12-08' });

      expect(candidatos).toEqual([]);
    });

    test('categoría distinta a Depósito en efectivo: se excluye del pool de combinaciones', async () => {
      const movA = { _id: 'mov-a', categoria: CATEGORIA, deposito: 350475 };
      const movB = { _id: 'mov-b', categoria: 'Otra categoria', deposito: 45000 };
      BankMovement.find = jest.fn(() => fakeFind([movA, movB]));

      const candidatos = await buscarCandidatos({ importe: 395475, fechaFin: '2026-12-08' });

      expect(candidatos).toEqual([]);
    });
  });
});

describe('buscarCandidatosBatch', () => {
  beforeEach(() => {
    globalConfigService.getValue.mockResolvedValue('5');
  });

  test('sin matches con fechaFin: no consulta nada, devuelve mapa vacío por id', async () => {
    const resultado = await buscarCandidatosBatch([{ _id: 'm-1', fechaFin: null }]);
    expect(resultado.get('m-1')).toEqual([]);
    expect(FichaEfectivo.find).not.toHaveBeenCalled();
    expect(BankMovement.find).not.toHaveBeenCalled();
  });

  test('ficha ya no vigente (se canceló después de sincronizada): se excluye del resultado accionable', async () => {
    FichaEfectivo.find = jest.fn(() => fakeFindConSelect([])); // ninguna sigue vigente
    BankMovement.find = jest.fn(() => fakeFind([{ _id: 'mov-1', categoria: CATEGORIA, deposito: 1000 }]));

    const resultado = await buscarCandidatosBatch([
      { _id: 'm-1', fichaEfectivoId: 'f-1', importe: 1000, fechaFin: '2026-09-01' },
    ]);

    expect(resultado.get('m-1')).toEqual([]);
    expect(BankMovement.find).not.toHaveBeenCalled();
  });

  test('ventana SOLO hacia adelante: unión de rangos usa min(fechaFin) sin restar días', async () => {
    FichaEfectivo.find = jest.fn(() => fakeFindConSelect([{ _id: 'f-1' }]));
    BankMovement.find = jest.fn(() => fakeFind([]));

    await buscarCandidatosBatch([{ _id: 'm-1', fichaEfectivoId: 'f-1', importe: 1000, fechaFin: '2026-12-08' }]);

    const filtro = BankMovement.find.mock.calls[0][0];
    expect(filtro.fecha.$gte.toISOString().slice(0, 10)).toBe('2026-12-08');
    expect(filtro.fecha.$lte.toISOString().slice(0, 10)).toBe('2026-12-13');
  });

  test('mismo resultado exacto que llamar buscarCandidatos() por separado', async () => {
    FichaEfectivo.find = jest.fn(() => fakeFindConSelect([{ _id: 'f-1' }, { _id: 'f-2' }]));
    const movA = { _id: 'mov-a', categoria: CATEGORIA, deposito: 1000, fecha: '2026-09-01T00:00:00Z' };
    const movB = { _id: 'mov-b', categoria: CATEGORIA, deposito: 2000, fecha: '2026-09-10T00:00:00Z' };
    BankMovement.find = jest.fn(() => fakeFind([movA, movB]));

    const matches = [
      { _id: 'm-1', fichaEfectivoId: 'f-1', importe: 1000, fechaFin: '2026-09-01' },
      { _id: 'm-2', fichaEfectivoId: 'f-2', importe: 2000, fechaFin: '2026-09-10' },
    ];
    const resultado = await buscarCandidatosBatch(matches);

    expect(resultado.get('m-1')).toEqual([[movA]]);
    expect(resultado.get('m-2')).toEqual([[movB]]);
  });

  test('combinación de 2 depósitos: también funciona en la versión batch', async () => {
    FichaEfectivo.find = jest.fn(() => fakeFindConSelect([{ _id: 'f-1' }]));
    const movA = { _id: 'mov-a', categoria: CATEGORIA, deposito: 350475, fecha: '2026-12-09T00:00:00Z' };
    const movB = { _id: 'mov-b', categoria: CATEGORIA, deposito: 45000, fecha: '2026-12-10T00:00:00Z' };
    BankMovement.find = jest.fn(() => fakeFind([movA, movB]));

    const resultado = await buscarCandidatosBatch([
      { _id: 'm-1', fichaEfectivoId: 'f-1', importe: 395475, fechaFin: '2026-12-08' },
    ]);

    expect(resultado.get('m-1')).toEqual([[movA, movB]]);
  });
});
