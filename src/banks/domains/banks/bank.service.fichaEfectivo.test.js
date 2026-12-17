'use strict';

// bank.service.fichaEfectivo.test.js — setFichaEfectivoIds()/updateFichaEfectivoIds():
// mismo rol que setErpIds/updateErpIds pero para Fichas de efectivo (arquitectura-erp-
// modal-fichas-efectivo, 2026-12-17). Mismo criterio de mocking que
// bank.service.setErpIds.test.js: se mockean BankMovement.model, FichaEfectivo.model
// (solo se LEE, nunca se escribe desde acá), rbac-store y shared/socket. aplicarLogicaErp
// corre real (lógica interna pura del propio archivo).
jest.mock('./BankMovement.model');
jest.mock('../reportes-por-facturar/FichaEfectivo.model');
jest.mock('../../../shared/services/rbac-store');
jest.mock('../../shared/socket');

const BankMovement = require('./BankMovement.model');
const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const rbacStore = require('../../../shared/services/rbac-store');
const { emitToBanco } = require('../../shared/socket');
const bankService = require('./bank.service');

function fakeQuery(mov) {
  const q = { session: jest.fn(() => q), then: (resolve) => resolve(mov) };
  return q;
}

function fakeFichaFindQuery(docs) {
  return { select: jest.fn(function () { return this; }), lean: jest.fn().mockResolvedValue(docs) };
}

function fakeMov(overrides = {}) {
  return {
    _id: 'mov-1', banco: 'BBVA', deposito: 500, retiro: null,
    erpIds: [], erpLinks: [], fichaEfectivoIds: [], fichaEfectivoLinks: [],
    identificadoPor: [], historialVinculacion: [], status: 'no_identificado',
    primeraIdentificacionAt: null, primeraIdentificacionPor: null,
    save: jest.fn().mockResolvedValue(undefined),
    ...overrides,
  };
}

beforeEach(() => {
  jest.clearAllMocks();
  rbacStore.hasPermission = jest.fn().mockResolvedValue(true);
});

describe('setFichaEfectivoIds', () => {
  test('vincula una ficha vigente: saldoErp = importe, identificado si cubre el depósito', async () => {
    const mov = fakeMov({ deposito: 500 });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));
    FichaEfectivo.find.mockReturnValue(fakeFichaFindQuery([
      { _id: 'ficha-1', folio: 11001, anio: 2026, sucursal: 'A0', centroCostoId: 1, totales: { totalEntregar: 500 } },
    ]));

    const updated = await bankService.setFichaEfectivoIds('mov-1', ['ficha-1'], { _id: 'user-1', role: 'admin' });

    expect(updated.fichaEfectivoLinks).toEqual([
      { fichaEfectivoId: 'ficha-1', folio: 11001, anio: 2026, sucursal: 'A0', centroCostoId: 1, importe: 500 },
    ]);
    expect(updated.saldoErp).toBe(500);
    expect(updated.status).toBe('identificado');
  });

  test('ficha cancelada o inexistente: rechaza con BadRequestError, no vincula nada', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));
    // FichaEfectivo.find() filtra estado:'vigente' en el servicio real — acá simplemente no
    // devuelve nada, como pasaría con una cancelada o un id que no existe.
    FichaEfectivo.find.mockReturnValue(fakeFichaFindQuery([]));

    await expect(
      bankService.setFichaEfectivoIds('mov-1', ['ficha-cancelada'], { _id: 'user-1', role: 'admin' }),
    ).rejects.toThrow(/no encontrada|no vigente/i);
    expect(mov.save).not.toHaveBeenCalled();
  });

  test('coexiste con CxC ya vinculada: saldoErp suma ambos (CxC + ficha)', async () => {
    const mov = fakeMov({
      deposito: 800,
      erpLinks: [{ erpId: 'CXC-1', saldoPagadoTotal: 300 }],
    });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));
    FichaEfectivo.find.mockReturnValue(fakeFichaFindQuery([
      { _id: 'ficha-1', folio: 11001, anio: 2026, sucursal: 'A0', centroCostoId: 1, totales: { totalEntregar: 500 } },
    ]));

    const updated = await bankService.setFichaEfectivoIds('mov-1', ['ficha-1'], { _id: 'user-1', role: 'admin' });

    expect(updated.saldoErp).toBe(800);
    expect(updated.status).toBe('identificado');
  });

  test('bloqueado por otro usuario: ConflictError al intentar agregar sin permiso de desvincular', async () => {
    const mov = fakeMov({
      status: 'identificado',
      identificadoPor: [{ userId: 'otro-user', erpId: 'CXC-1' }],
    });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));
    rbacStore.hasPermission.mockResolvedValue(false);

    await expect(
      bankService.setFichaEfectivoIds('mov-1', ['ficha-1'], { _id: 'user-2', role: 'cobranza' }),
    ).rejects.toThrow(/bloqueado/i);
    expect(mov.save).not.toHaveBeenCalled();
  });

  test('desvincular: historialVinculacion registra origen ficha-efectivo-manual', async () => {
    const mov = fakeMov({
      fichaEfectivoIds: ['ficha-1'],
      fichaEfectivoLinks: [{ fichaEfectivoId: 'ficha-1', folio: 11001, anio: 2026, sucursal: 'A0', centroCostoId: 1, importe: 500 }],
    });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));
    FichaEfectivo.find.mockReturnValue(fakeFichaFindQuery([]));

    const updated = await bankService.setFichaEfectivoIds('mov-1', [], { _id: 'user-1', role: 'admin' });

    expect(updated.fichaEfectivoLinks).toEqual([]);
    expect(updated.historialVinculacion).toHaveLength(1);
    expect(updated.historialVinculacion[0]).toMatchObject({
      accion: 'desvinculado', fichaEfectivoId: 'ficha-1', origen: 'ficha-efectivo-manual',
    });
  });
});

describe('updateFichaEfectivoIds', () => {
  test('remove: quita el link, recalcula saldoErp/status y deja rastro en historialVinculacion', async () => {
    const mov = fakeMov({
      deposito: 500,
      fichaEfectivoIds: ['ficha-1'],
      fichaEfectivoLinks: [{ fichaEfectivoId: 'ficha-1', folio: 11001, anio: 2026, sucursal: 'A0', centroCostoId: 1, importe: 500 }],
      status: 'identificado',
    });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.updateFichaEfectivoIds('mov-1', 'remove', 'ficha-1', { _id: 'user-1', role: 'admin' });

    expect(updated.fichaEfectivoIds).toEqual([]);
    expect(updated.status).toBe('no_identificado');
    expect(updated.historialVinculacion[0]).toMatchObject({
      accion: 'desvinculado', fichaEfectivoId: 'ficha-1', origen: 'ficha-efectivo-manual',
    });
    expect(emitToBanco).toHaveBeenCalledTimes(1);
  });

  test('action distinto de "remove": BadRequestError, sin tocar la DB', async () => {
    await expect(
      bankService.updateFichaEfectivoIds('mov-1', 'add', 'ficha-1', { _id: 'user-1', role: 'admin' }),
    ).rejects.toThrow(/Solo se acepta/);
    expect(BankMovement.findById).not.toHaveBeenCalled();
  });
});

// Eje SEPARADO de `status` (mismo criterio que conciliacionReal) — decisión explícita del
// usuario de NO tocar STATUS_VALIDOS (72 archivos dependientes). Cubre los 3 casos pedidos:
// se activa cuando cuadra, no se pisa vinculadoEn en una segunda llamada, se limpia a null
// si se desvincula o deja de cuadrar.
describe('fichaEfectivoEstado (eje separado de status)', () => {
  test('se activa cuando las fichas vinculadas cubren el depósito', async () => {
    const mov = fakeMov({ deposito: 500 });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));
    FichaEfectivo.find.mockReturnValue(fakeFichaFindQuery([
      { _id: 'ficha-1', folio: 11001, anio: 2026, sucursal: 'A0', centroCostoId: 1, totales: { totalEntregar: 500 } },
    ]));

    const updated = await bankService.setFichaEfectivoIds('mov-1', ['ficha-1'], { _id: 'user-1', role: 'admin' });

    expect(updated.fichaEfectivoEstado).toMatchObject({ estado: 'vinculado' });
    expect(updated.fichaEfectivoEstado.vinculadoEn).toBeInstanceOf(Date);
  });

  test('no se pisa vinculadoEn en una segunda llamada que sigue cuadrando', async () => {
    const vinculadoEnOriginal = new Date('2026-12-01T00:00:00Z');
    const mov = fakeMov({
      deposito: 800,
      fichaEfectivoIds: ['ficha-1'],
      fichaEfectivoLinks: [{ fichaEfectivoId: 'ficha-1', folio: 11001, anio: 2026, sucursal: 'A0', centroCostoId: 1, importe: 800 }],
      fichaEfectivoEstado: { estado: 'vinculado', vinculadoEn: vinculadoEnOriginal },
    });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));
    // Agrega una segunda ficha que sigue cuadrando (ya cuadraba con la primera sola).
    FichaEfectivo.find.mockReturnValue(fakeFichaFindQuery([
      { _id: 'ficha-2', folio: 11002, anio: 2026, sucursal: 'A0', centroCostoId: 1, totales: { totalEntregar: 200 } },
    ]));

    const updated = await bankService.setFichaEfectivoIds('mov-1', ['ficha-1', 'ficha-2'], { _id: 'user-1', role: 'admin' });

    expect(updated.fichaEfectivoEstado.estado).toBe('vinculado');
    expect(updated.fichaEfectivoEstado.vinculadoEn).toBe(vinculadoEnOriginal);
  });

  test('se limpia a null si se desvincula la ficha que hacía cuadrar', async () => {
    const mov = fakeMov({
      deposito: 500,
      fichaEfectivoIds: ['ficha-1'],
      fichaEfectivoLinks: [{ fichaEfectivoId: 'ficha-1', folio: 11001, anio: 2026, sucursal: 'A0', centroCostoId: 1, importe: 500 }],
      fichaEfectivoEstado: { estado: 'vinculado', vinculadoEn: new Date('2026-12-01T00:00:00Z') },
    });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.updateFichaEfectivoIds('mov-1', 'remove', 'ficha-1', { _id: 'user-1', role: 'admin' });

    expect(updated.fichaEfectivoEstado).toBeNull();
  });

  test('se limpia a null si deja de cuadrar (fichas insuficientes para el depósito)', async () => {
    const mov = fakeMov({
      deposito: 1000,
      fichaEfectivoIds: ['ficha-1'],
      fichaEfectivoLinks: [{ fichaEfectivoId: 'ficha-1', folio: 11001, anio: 2026, sucursal: 'A0', centroCostoId: 1, importe: 1000 }],
      fichaEfectivoEstado: { estado: 'vinculado', vinculadoEn: new Date('2026-12-01T00:00:00Z') },
    });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));
    // Reemplaza la ficha de 1000 por una de 100 (nueva, resuelta desde la DB) — deja de
    // cubrir el depósito.
    FichaEfectivo.find.mockReturnValue(fakeFichaFindQuery([
      { _id: 'ficha-2', folio: 11002, anio: 2026, sucursal: 'A0', centroCostoId: 1, totales: { totalEntregar: 100 } },
    ]));

    const updated = await bankService.setFichaEfectivoIds('mov-1', ['ficha-2'], { _id: 'user-1', role: 'admin' });

    expect(updated.fichaEfectivoEstado).toBeNull();
  });
});
