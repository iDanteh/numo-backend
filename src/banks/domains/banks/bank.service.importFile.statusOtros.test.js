'use strict';

// bank.service.importFile.statusOtros.test.js — regresión del bug real 2026-12-07
// (reportado por el usuario): el `$setOnInsert` del bulkWrite de inserción ponía un
// literal fijo `status: 'nuevo'` DESPUÉS de `...m` en el mismo objeto — en JS la clave
// que aparece después siempre gana, así que pisaba el `status: 'otros'` que
// bank.parser.js ya había resuelto por patrones de concepto (BBVA_OTROS, ej. `/\bSQ\b/i`),
// totalmente independiente de bank_rules. Un movimiento BBVA con "SQ" en el concepto
// (ruido de compensación entre bancos) quedaba en 'nuevo' en vez de 'otros'.
//
// Este test no ejerce el parser real: controla directamente el `status` que
// parseBankFile() devuelve por movimiento, para aislar únicamente el bug del
// bulkWrite (la responsabilidad del parser ya está cubierta por bank.parser.test.js).
jest.mock('./BankMovement.model');
jest.mock('./repositories/bank-config.repository');
jest.mock('../../shared/models/Counter');
jest.mock('./bank.parser');
jest.mock('../../shared/socket', () => ({
  emitToUser: jest.fn(), emitToBanco: jest.fn(), emitToAll: jest.fn(),
}));
jest.mock('./repositories/bank-rule.repository');

const BankMovement = require('./BankMovement.model');
const Counter      = require('../../shared/models/Counter');
const { parseBankFile } = require('./bank.parser');
const bankRuleRepo = require('./repositories/bank-rule.repository');
const { importFile } = require('./bank.service');

// `BankMovement.find(...)` se encadena de formas distintas según la capa de dedup
// (`.lean()`, `.limit(n).lean()`, etc.) — un thenable que reaplica el mismo chain en
// cada método cubre cualquier combinación sin tener que replicar cada capa una por una.
function chainableEmpty() {
  const p = Promise.resolve([]);
  p.lean  = () => chainableEmpty();
  p.limit = () => chainableEmpty();
  p.skip  = () => chainableEmpty();
  return p;
}

describe('importFile — status al insertar (no debe pisar el \'otros\' del parser)', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    BankMovement.find.mockReturnValue(chainableEmpty());
    BankMovement.bulkWrite.mockResolvedValue({ upsertedCount: 2 });
    Counter.nextBatchSeq.mockResolvedValue(1);
    bankRuleRepo.listByBanco.mockResolvedValue([]); // sin reglas -> sinReglasAviso, paso 4 se salta

    parseBankFile.mockResolvedValue({
      movements: [
        {
          banco: 'BBVA', hash: 'H1', status: 'otros',
          concepto: 'SPEI RECIBIDOBANORTE 01773854558 072 3389108BN NTS115240 SQ 71',
          deposito: 100, retiro: null, saldo: 100, fecha: new Date('2026-10-01'),
          numeroAutorizacion: null, referenciaNumerica: null, categoria: 'Transferencia',
        },
        {
          banco: 'BBVA', hash: 'H2', status: 'no_identificado',
          concepto: 'DEPOSITO EN EFECTIVO', deposito: 200, retiro: null, saldo: 300,
          fecha: new Date('2026-10-01'), numeroAutorizacion: null, referenciaNumerica: null,
          categoria: 'Depósitos',
        },
      ],
      sinFecha: [], sinImporte: [], summary: {}, errors: [],
    });
  });

  test('un movimiento que el parser marcó \'otros\' se inserta como \'otros\', no \'nuevo\'', async () => {
    await importFile(Buffer.from(''), 'BBVA', 'user1', { auth0Sub: 'auth0|user1' });

    const insertOps = BankMovement.bulkWrite.mock.calls[0][0];
    const opH1 = insertOps.find(op => op.updateOne.filter.hash === 'H1');
    expect(opH1.updateOne.update.$setOnInsert.status).toBe('otros');
  });

  test('un movimiento sin patrón de \'otros\' se inserta como \'nuevo\' (default de la Fase 1)', async () => {
    await importFile(Buffer.from(''), 'BBVA', 'user1', { auth0Sub: 'auth0|user1' });

    const insertOps = BankMovement.bulkWrite.mock.calls[0][0];
    const opH2 = insertOps.find(op => op.updateOne.filter.hash === 'H2');
    expect(opH2.updateOne.update.$setOnInsert.status).toBe('nuevo');
  });
});
