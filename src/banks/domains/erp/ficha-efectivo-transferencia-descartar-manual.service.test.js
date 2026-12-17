'use strict';

// ficha-efectivo-transferencia-descartar-manual.service.test.js — reemplazo de
// caja-transferencia-descartar-manual.service.test.js: re-valida 'pendiente' + sin
// candidatos server-side, marca 'descartada-manual' con trazabilidad, NUNCA toca BankMovement.
jest.mock('./FichaEfectivoBancoMatch.model');
jest.mock('./ficha-efectivo-transferencia-match.service', () => ({ buscarCandidatos: jest.fn() }));

const FichaEfectivoBancoMatch = require('./FichaEfectivoBancoMatch.model');
const { buscarCandidatos } = require('./ficha-efectivo-transferencia-match.service');
const { descartarManual } = require('./ficha-efectivo-transferencia-descartar-manual.service');

const USER = { _id: 'user-1', nombre: 'Ana' };

function fakeMatch(overrides = {}) {
  return {
    _id: 'm-1', fichaEfectivoId: 'f-1', bancoIndex: 0, importe: 1500, estatusMatch: 'pendiente',
    toObject: function () { return { ...this }; },
    ...overrides,
  };
}

beforeEach(() => {
  jest.clearAllMocks();
});

test('match inexistente: NotFoundError', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(null);
  await expect(descartarManual('m-1', USER)).rejects.toThrow('Match de Ficha de efectivo');
});

test('match ya no está pendiente: ConflictError', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(fakeMatch({ estatusMatch: 'matcheada' }));
  await expect(descartarManual('m-1', USER)).rejects.toThrow(/ya no está pendiente/);
  expect(buscarCandidatos).not.toHaveBeenCalled();
});

test('el match ya tiene candidato(s) reaparecidos: ConflictError, no se descarta', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  buscarCandidatos.mockResolvedValue([[{ _id: 'mov-1' }]]);

  await expect(descartarManual('m-1', USER)).rejects.toThrow(/ya tiene candidato\(s\)/);
  expect(FichaEfectivoBancoMatch.updateOne).not.toHaveBeenCalled();
});

test('descarte válido: marca descartada-manual con trazabilidad, no toca BankMovement', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  FichaEfectivoBancoMatch.updateOne = jest.fn().mockResolvedValue({});
  buscarCandidatos.mockResolvedValue([]);

  const res = await descartarManual('m-1', USER);

  expect(FichaEfectivoBancoMatch.updateOne).toHaveBeenCalledWith(
    { _id: 'm-1' },
    { $set: expect.objectContaining({
      estatusMatch: 'descartada-manual',
      descartadoManualmentePor: { userId: 'user-1', nombre: 'Ana' },
      descartadoManualmenteEn: expect.any(Date),
    }) },
  );
  expect(res.match.estatusMatch).toBe('descartada-manual');
});

test('descarte válido: usa el email como nombre si el usuario no trae nombre', async () => {
  FichaEfectivoBancoMatch.findById = jest.fn().mockResolvedValue(fakeMatch());
  FichaEfectivoBancoMatch.updateOne = jest.fn().mockResolvedValue({});
  buscarCandidatos.mockResolvedValue([]);

  await descartarManual('m-1', { _id: 'user-2', email: 'ana@numo.mx' });

  expect(FichaEfectivoBancoMatch.updateOne).toHaveBeenCalledWith(
    { _id: 'm-1' },
    { $set: expect.objectContaining({
      descartadoManualmentePor: { userId: 'user-2', nombre: 'ana@numo.mx' },
    }) },
  );
});
