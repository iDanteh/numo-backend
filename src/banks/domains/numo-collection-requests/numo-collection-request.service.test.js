'use strict';

// numo-collection-request.service.test.js — solicitud-cobro-numo-shopify (PR1, Phase 5.2).
// Cubre spec.md: creación (válida/foto faltante/CxC duplicada), confirm (todo-o-nada, nunca
// auto-vincula, ConflictError del guard), cancel (nunca conciliada, propio vs. cualquiera),
// setRevisionManual (prender libre, apagar requiere permiso) y el hook de desvinculación
// (revierte conciliada -> buscando).

jest.mock('./NumoCollectionRequest.model');
jest.mock('../banks/BankMovement.model');
jest.mock('../banks/bank.service', () => ({ setErpIds: jest.fn(), registerErpUnlinkHook: jest.fn() }));
jest.mock('../../shared/utils/mongo-tx', () => ({ conTransaccion: jest.fn((fn) => fn(null)) }));
jest.mock('../collection-requests/drive-comprobantes.service', () => ({ subirComprobante: jest.fn() }));
jest.mock('./numo-shopify-config', () => ({ ventanaDiasConfig: jest.fn(), tarifasConfig: jest.fn() }));
jest.mock('../../shared/socket', () => ({ emitToBanco: jest.fn() }));

const NumoCollectionRequest = require('./NumoCollectionRequest.model');
const BankMovement = require('../banks/BankMovement.model');
const bankService = require('../banks/bank.service');
const { conTransaccion } = require('../../shared/utils/mongo-tx');
const driveComprobantes = require('../collection-requests/drive-comprobantes.service');
const { ventanaDiasConfig, tarifasConfig } = require('./numo-shopify-config');
const { emitToBanco } = require('../../shared/socket');

// Mismas 5 tarifas de catálogo que numo-shopify-config.js#TARIFAS_DEFAULT — fixture local
// (este módulo está mockeado en este archivo, así que no se puede importar su TARIFAS_DEFAULT
// real sin desmockearlo).
const TARIFAS_TEST = {
  tarjeta_nacional: { pct: 0.034, fijo: 3.00 },
  tarjeta_internacional: { pct: 0.039, fijo: 3.00 },
  amex: { pct: 0.039, fijo: 3.00 },
  usdc: { pct: 0.034, fijo: 3.00 },
  oxxo: { pct: 0.038, fijo: 4.00 },
};
const {
  create, list, listMine, stats, confirm, cancel, setRevisionManual, agregarCxcs,
  assertPuedeAccederSolicitud,
  _revertirConciliacionPorDesvinculacion, _construirErpLinksConfirm,
  _filtroReclamoAtomico, CONFIRMANDO_STALE_MINUTOS,
} = require('./numo-collection-request.service');

const ACTOR = { _id: 'user-1', nombre: 'Ana' };

beforeEach(() => {
  // resetAllMocks (no solo clearAllMocks): también limpia mockResolvedValue/mockImplementation
  // de un test anterior — sin esto, un test que no mockea explícitamente findById() hereda el
  // resolved value que dejó el ÚLTIMO test que sí lo mockeó (bug real de este archivo,
  // encontrado al escribir los regression tests de la ronda 4R: 2 tests fallaban con "ya fue
  // conciliada" en vez de su error esperado, porque heredaban el mock del test anterior).
  jest.resetAllMocks();
  conTransaccion.mockImplementation((fn) => fn(null));
  ventanaDiasConfig.mockResolvedValue(12);
  tarifasConfig.mockResolvedValue(TARIFAS_TEST);
  driveComprobantes.subirComprobante.mockResolvedValue({ driveFileId: 'drive-1', driveWebViewLink: 'https://drive/1' });
  // Default para el catch de confirm() (revertir el lock) — tests que no les importa este
  // detalle no necesitan mockearlo explícitamente.
  NumoCollectionRequest.updateOne.mockResolvedValue({});
});

function cxcInput(overrides = {}) {
  return {
    erpId: 'CXC-1', serie: 'A', folioExterno: '001', cliente: 'Cliente', total: 500, saldo: 500, ...overrides,
  };
}

describe('create', () => {
  test('creación válida: 2 CxC + 1 foto -> status buscando, revisionManual.activo:false', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    // create() ahora usa la forma array (Model.create([doc], opts)) para poder pasar
    // `session` — devuelve un array de documentos creados.
    NumoCollectionRequest.create.mockImplementation((docs) => Promise.resolve([{ _id: 'ncr-1', ...docs[0] }]));

    const resultado = await create({
      cxcs: [cxcInput({ erpId: 'A', montoVenta: 500 }), cxcInput({ erpId: 'B', montoVenta: 300, saldo: 300 })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img'), mimetype: 'image/png', originalName: 'foto.png' },
    }, ACTOR);

    expect(resultado.status).toBe('buscando');
    expect(resultado.solicitante).toEqual({ userId: 'user-1', nombre: 'Ana' });
    // net(500) tarjeta_nacional (default): 500-round2(3+0.034*500)=480.00
    // net(300) tarjeta_nacional (default): 300-round2(3+0.034*300)=286.80 -> 766.80
    expect(resultado.montoEsperado).toBe(766.80);
    expect(resultado.tolerancia).toBe(15.34); // max(2%*766.80=15.336, 5) -> round2 = 15.34
    expect(driveComprobantes.subirComprobante).toHaveBeenCalledTimes(1);
  });

  test('sin comprobante: rechaza con error de validación', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    await expect(create({
      cxcs: [cxcInput()],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: null,
    }, ACTOR)).rejects.toThrow(/comprobante/i);
    expect(NumoCollectionRequest.create).not.toHaveBeenCalled();
  });

  test('CxC ya en una solicitud abierta: rechaza (el check corre dentro de la transacción, DESPUÉS de subir el comprobante — ver comentario de create())', async () => {
    NumoCollectionRequest.find.mockReturnValue({
      session: jest.fn().mockReturnThis(),
      lean: jest.fn().mockResolvedValue([{ cxcs: [{ erpId: 'CXC-1' }] }]),
    });

    await expect(create({
      cxcs: [cxcInput({ erpId: 'CXC-1', montoVenta: 500 })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).rejects.toThrow(/CXC-1/);
    expect(NumoCollectionRequest.create).not.toHaveBeenCalled();
  });

  test('montoVenta > saldo: rechaza (Q5 — no puede exceder el saldo snapshot)', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    await expect(create({
      cxcs: [cxcInput({ erpId: 'A', saldo: 300, montoVenta: 500 })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).rejects.toThrow(/saldo/i);
  });

  // [Fix 3 — ronda de corrección post-4R, finding real] _normalizarCxcs no rechazaba el MISMO
  // erpId repetido 2+ veces dentro del MISMO array de entrada — eso duplica su montoVenta en
  // estimarMontoEsperado() (lo cuenta una vez por cada repetición), inflando el monto esperado
  // sin que exista una segunda CxC real.
  test('[Fix 3] erpId repetido DENTRO del mismo array de cxcs[]: rechaza (evita doble conteo de montoVenta en estimarMontoEsperado)', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    await expect(create({
      cxcs: [cxcInput({ erpId: 'A', montoVenta: 500, saldo: 500 }), cxcInput({ erpId: 'A', montoVenta: 500, saldo: 500 })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).rejects.toThrow(/A/);
    expect(NumoCollectionRequest.create).not.toHaveBeenCalled();
  });

  // Ronda "fee por forma de pago": formaPago/feeManualPct por CxC.
  test('formaPago fuera del catálogo: rechaza con BadRequestError', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    await expect(create({
      cxcs: [cxcInput({ erpId: 'A', montoVenta: 500, formaPago: 'bitcoin' })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).rejects.toMatchObject({ statusCode: 400 });
    expect(NumoCollectionRequest.create).not.toHaveBeenCalled();
  });

  test('formaPago msi SIN feeManualPct: rechaza', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    await expect(create({
      cxcs: [cxcInput({ erpId: 'A', montoVenta: 500, formaPago: 'msi' })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).rejects.toMatchObject({ statusCode: 400 });
  });

  test.each([0, 1, -0.1, 1.5])('formaPago msi con feeManualPct inválido (%p): rechaza', async (feeManualPct) => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    await expect(create({
      cxcs: [cxcInput({
        erpId: 'A', montoVenta: 500, formaPago: 'msi', feeManualPct,
      })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).rejects.toMatchObject({ statusCode: 400 });
  });

  // [Fix 1 — RISK-F01, CRITICAL] rango REAL de msi (5%-12.5%, ambos extremos válidos) — antes
  // solo se validaba 0 < x < 1, lo que permitía declarar una comisión absurda (ej. 95%).
  test.each([0.049, 0.126])('formaPago msi con feeManualPct fuera del rango REAL (%p): rechaza', async (feeManualPct) => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    await expect(create({
      cxcs: [cxcInput({
        erpId: 'A', montoVenta: 500, formaPago: 'msi', feeManualPct,
      })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).rejects.toMatchObject({ statusCode: 400 });
  });

  // [Fix 1] rango REAL debe validarse en _normalizarCxcs (ANTES de subir el comprobante a
  // Drive) — no solo al final, en el recálculo del matcher. Sin esto, un feeManualPct fuera
  // de rango igual rechaza (el matcher lo detecta tarde), pero ya subió un archivo huérfano.
  test('formaPago msi con feeManualPct fuera del rango REAL: rechaza ANTES de subir el comprobante a Drive', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    await expect(create({
      cxcs: [cxcInput({
        erpId: 'A', montoVenta: 500, formaPago: 'msi', feeManualPct: 0.95,
      })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).rejects.toMatchObject({ statusCode: 400 });
    expect(driveComprobantes.subirComprobante).not.toHaveBeenCalled();
  });

  test.each([0.05, 0.125])('formaPago msi con feeManualPct en el límite REAL (%p): PASA', async (feeManualPct) => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    NumoCollectionRequest.create.mockImplementation((docs) => Promise.resolve([{ _id: 'ncr-1', ...docs[0] }]));
    await expect(create({
      cxcs: [cxcInput({
        erpId: 'A', montoVenta: 1000, saldo: 1000, formaPago: 'msi', feeManualPct,
      })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).resolves.toBeDefined();
  });

  test('formaPago msi con feeManualPct válido: crea normalmente, sin cargo fijo', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    NumoCollectionRequest.create.mockImplementation((docs) => Promise.resolve([{ _id: 'ncr-1', ...docs[0] }]));

    const resultado = await create({
      cxcs: [cxcInput({
        erpId: 'A', montoVenta: 1000, saldo: 1000, formaPago: 'msi', feeManualPct: 0.08,
      })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR);

    // net(1000) = 1000 - round2(1000*0.08) = 920 (nunca con cargo fijo)
    expect(resultado.montoEsperado).toBe(920);
  });

  // 2 CxC del MISMO pedidoShopify con formaPago DISTINTA: el Error plano del matcher
  // (agruparPorPedidoShopify) debe propagarse como BadRequestError (400), nunca un 500 crudo.
  test('2 CxC con el mismo pedidoShopify y formaPago distinta: rechaza con BadRequestError (el matcher detecta la inconsistencia)', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    await expect(create({
      cxcs: [
        cxcInput({
          erpId: 'A', montoVenta: 500, pedidoShopify: '#900', formaPago: 'tarjeta_nacional',
        }),
        cxcInput({
          erpId: 'B', montoVenta: 300, saldo: 300, pedidoShopify: '#900', formaPago: 'amex',
        }),
      ],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR)).rejects.toMatchObject({ statusCode: 400 });
    expect(NumoCollectionRequest.create).not.toHaveBeenCalled();
  });
});

describe('list / listMine / stats', () => {
  test('listMine filtra por solicitante.userId y ordena por createdAt desc', async () => {
    const sort = jest.fn().mockResolvedValue([{ _id: 'ncr-1' }]);
    NumoCollectionRequest.find.mockReturnValue({ sort });

    const resultado = await listMine('user-1');

    expect(NumoCollectionRequest.find).toHaveBeenCalledWith({ 'solicitante.userId': 'user-1' });
    expect(sort).toHaveBeenCalledWith({ createdAt: -1 });
    expect(resultado).toEqual([{ _id: 'ncr-1' }]);
  });

  test('list acepta un filtro arbitrario (ej. {status})', async () => {
    const sort = jest.fn().mockResolvedValue([]);
    NumoCollectionRequest.find.mockReturnValue({ sort });

    await list({ status: 'candidatos' });

    expect(NumoCollectionRequest.find).toHaveBeenCalledWith({ status: 'candidatos' });
  });

  test('stats agrupa por status, con 0 para los status sin documentos', async () => {
    NumoCollectionRequest.aggregate.mockResolvedValue([{ _id: 'buscando', total: 3 }, { _id: 'conciliada', total: 1 }]);

    const resultado = await stats();

    expect(resultado).toEqual({ buscando: 3, candidatos: 0, conciliada: 1, cancelada: 0 });
  });
});

function fakeCr(overrides = {}) {
  return {
    _id: 'ncr-1',
    status: 'candidatos',
    cxcs: [cxcInput({ erpId: 'A', montoVenta: 500 }), cxcInput({ erpId: 'B', montoVenta: 300, saldo: 300 })],
    candidatos: [{ movementId: 'mov-1' }],
    // Default generoso (la mayoría de los tests de confirm() no están probando la tolerancia
    // en sí) — [Fix 2c] más abajo pisa esto con valores apretados a propósito.
    montoEsperado: 800,
    tolerancia: 50,
    historial: [],
    solicitante: { userId: 'user-1', nombre: 'Ana' },
    save: jest.fn().mockResolvedValue(undefined),
    ...overrides,
  };
}

describe('_construirErpLinksConfirm', () => {
  test('reparte el depósito REAL proporcional a montoVenta — la suma da EXACTO el depósito (nunca la suma bruta de montoVenta)', () => {
    const cxcs = [cxcInput({ erpId: 'A', montoVenta: 500, saldo: 500, total: 500 }), cxcInput({ erpId: 'B', montoVenta: 300, saldo: 300, total: 300 })];
    // Depósito real neto de Shopify tras fees: 769.78 (ver numo-shopify-matcher.test.js, grupo $800)
    const links = _construirErpLinksConfirm(cxcs, 769.78);

    const suma = links.reduce((s, l) => s + l.saldoPagadoTotal, 0);
    expect(Math.round(suma * 100) / 100).toBe(769.78); // nunca 800 (la suma bruta)
    expect(links[0].saldoPagadoTotal).toBe(481.11); // round2(769.78 * 500/800)
    expect(links[1].saldoPagadoTotal).toBe(288.67); // remanente: 769.78 - 481.11
    expect(links.every((l) => l.origen === 'numo-shopify')).toBe(true);
  });
});

describe('confirm', () => {
  test('confirma el candidato: reclama el lock atómico, vincula vía setErpIds(guardSinVinculos), marca conciliada y emite bank:movement:updated', async () => {
    const cr = fakeCr({ montoEsperado: 769.78, tolerancia: 20 });
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(cr);
    BankMovement.findById.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA', deposito: 769.78 });
    bankService.setErpIds.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA' });

    const resultado = await confirm('ncr-1', 'mov-1', ACTOR);

    expect(bankService.setErpIds).toHaveBeenCalledWith(
      'mov-1', expect.any(Array), ACTOR, expect.objectContaining({ guardSinVinculos: true }),
    );
    expect(cr.status).toBe('conciliada');
    expect(cr.conciliacion.movementId).toBe('mov-1');
    expect(cr.save).toHaveBeenCalled();
    expect(emitToBanco).toHaveBeenCalledWith('BBVA', 'bank:movement:updated', expect.objectContaining({ _id: 'mov-1' }));
    expect(resultado).toBe(cr);
  });

  test('movimiento NO es uno de los candidatos listados: rechaza antes de tocar BankMovement (y revierte el lock)', async () => {
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(fakeCr({ candidatos: [{ movementId: 'mov-OTRO' }] }));

    await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toThrow(/candidato/i);
    expect(bankService.setErpIds).not.toHaveBeenCalled();
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: 'ncr-1', status: 'confirmando' }, { $set: { status: 'candidatos' } },
    );
  });

  test('ya conciliada: el lock atómico no matchea -> rechaza con ConflictError, sin tocar nada', async () => {
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(null);
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ status: 'conciliada' }));
    await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toMatchObject({ statusCode: 409 });
    expect(bankService.setErpIds).not.toHaveBeenCalled();
  });

  // spec.md "Manual confirmation only": el guard de setErpIds (ConflictError) significa que
  // OTRA solicitud ya reclamó el movimiento — confirm() propaga el error, nunca degrada a un
  // auto-match silencioso, y revierte su propio lock.
  test('el movimiento ya fue reclamado por otra solicitud (ConflictError del guard): propaga el error, la solicitud NO queda conciliada, revierte el lock', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(cr);
    BankMovement.findById.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA', deposito: 769.78 });
    const { ConflictError } = require('../../shared/errors/AppError');
    bankService.setErpIds.mockRejectedValue(new ConflictError('ya vinculado'));

    await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toThrow('ya vinculado');
    expect(cr.status).not.toBe('conciliada');
    expect(cr.save).not.toHaveBeenCalled();
    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: 'ncr-1', status: 'confirmando' }, { $set: { status: 'candidatos' } },
    );
  });
});

describe('cancel', () => {
  test('el propio solicitante cancela su solicitud pendiente: descarta candidatos, nunca toca BankMovement', async () => {
    const cr = fakeCr({ status: 'buscando', candidatos: [{ movementId: 'mov-1' }] });
    NumoCollectionRequest.findById.mockResolvedValue(cr);
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue({ ...cr, status: 'cancelada', candidatos: [] });

    const resultado = await cancel('ncr-1', ACTOR);

    expect(resultado.status).toBe('cancelada');
    expect(resultado.candidatos).toEqual([]);
    expect(bankService.setErpIds).not.toHaveBeenCalled();
  });

  test('no se puede cancelar una conciliada', async () => {
    NumoCollectionRequest.findById
      .mockResolvedValueOnce(fakeCr({ status: 'conciliada' })) // chequeo de ownership
      .mockResolvedValueOnce(fakeCr({ status: 'conciliada' })); // re-chequeo tras perder el filtro atómico
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(null); // 'conciliada' no matchea el filtro
    await expect(cancel('ncr-1', ACTOR)).rejects.toMatchObject({ statusCode: 409 });
  });

  test('otro usuario sin permiso de confirmar NO puede cancelar la solicitud ajena', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ solicitante: { userId: 'otro-user' } }));
    await expect(cancel('ncr-1', ACTOR)).rejects.toMatchObject({ statusCode: 403 });
    expect(NumoCollectionRequest.findOneAndUpdate).not.toHaveBeenCalled();
  });

  test('con puedeCancelarCualquiera:true (permiso collections:shopify:confirm), cancela la solicitud ajena', async () => {
    const cr = fakeCr({ status: 'buscando', solicitante: { userId: 'otro-user' } });
    NumoCollectionRequest.findById.mockResolvedValue(cr);
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue({ ...cr, status: 'cancelada', candidatos: [] });

    const resultado = await cancel('ncr-1', ACTOR, { puedeCancelarCualquiera: true });
    expect(resultado.status).toBe('cancelada');
  });
});

describe('setRevisionManual', () => {
  test('cualquiera puede PRENDER el flag sin permiso extra', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.findById.mockResolvedValue(cr);

    const resultado = await setRevisionManual('ncr-1', { activo: true, motivo: 'revisar monto' }, ACTOR);

    expect(resultado.revisionManual.activo).toBe(true);
    expect(resultado.revisionManual.motivo).toBe('revisar monto');
  });

  test('APAGAR el flag sin puedeConfirmar: rechaza con ForbiddenError', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr());
    await expect(
      setRevisionManual('ncr-1', { activo: false }, ACTOR),
    ).rejects.toMatchObject({ statusCode: 403 });
  });

  test('APAGAR el flag CON puedeConfirmar: sí lo permite', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.findById.mockResolvedValue(cr);

    const resultado = await setRevisionManual('ncr-1', { activo: false }, ACTOR, { puedeConfirmar: true });
    expect(resultado.revisionManual.activo).toBe(false);
  });

  // RISK-001 (ronda de corrección post-review, hallazgo determinístico): mismo criterio de
  // ownership que cancel() — un actor con SOLO collections:shopify:write solo puede
  // prender/apagar el flag de SU PROPIA solicitud.
  test('RISK-001: usuario con SOLO write intentando modificar revisionManual de una solicitud AJENA -> ForbiddenError, nunca llega a cr.save()', async () => {
    const cr = fakeCr({ solicitante: { userId: 'otro-user' } });
    NumoCollectionRequest.findById.mockResolvedValue(cr);

    await expect(
      setRevisionManual('ncr-1', { activo: true }, ACTOR, { puedeConfirmar: false }),
    ).rejects.toMatchObject({ statusCode: 403 });
    expect(cr.save).not.toHaveBeenCalled();
  });

  test('RISK-001: usuario CON collections:shopify:confirm SÍ puede modificar revisionManual de una solicitud ajena', async () => {
    const cr = fakeCr({ solicitante: { userId: 'otro-user' } });
    NumoCollectionRequest.findById.mockResolvedValue(cr);

    const resultado = await setRevisionManual('ncr-1', { activo: true }, ACTOR, { puedeConfirmar: true });
    expect(resultado.revisionManual.activo).toBe(true);
  });
});

// RISK-001 (ronda de corrección post-review, hallazgo determinístico): assertPuedeAccederSolicitud
// es el guard reusado por POST /:id/buscar (numo-collection-request.routes.js) — antes esa
// ruta no chequeaba ownership en absoluto, cualquier usuario con SOLO collections:shopify:write
// podía leer/accionar sobre CUALQUIER solicitud ajena. Mismo criterio EXACTO que cancel().
describe('assertPuedeAccederSolicitud (RISK-001)', () => {
  test('sin puedeConfirmar, actor ES el dueño: no lanza', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ solicitante: { userId: 'user-1' } }));
    await expect(assertPuedeAccederSolicitud('ncr-1', ACTOR, false)).resolves.toBeUndefined();
  });

  test('sin puedeConfirmar, actor NO es el dueño: ForbiddenError (403)', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ solicitante: { userId: 'otro-user' } }));
    await expect(assertPuedeAccederSolicitud('ncr-1', ACTOR, false)).rejects.toMatchObject({ statusCode: 403 });
  });

  test('CON puedeConfirmar, actor NO es el dueño: igual permite (puede actuar sobre cualquiera, intencional)', async () => {
    const resultado = assertPuedeAccederSolicitud('ncr-1', ACTOR, true);
    await expect(resultado).resolves.toBeUndefined();
    // Ni siquiera necesita consultar la solicitud — con confirm, el acceso es incondicional.
    expect(NumoCollectionRequest.findById).not.toHaveBeenCalled();
  });

  test('solicitud inexistente: NotFoundError', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(null);
    await expect(assertPuedeAccederSolicitud('no-existe', ACTOR, false)).rejects.toMatchObject({ statusCode: 404 });
  });
});

// ── Ronda de corrección post-4R (risk/reliability/resilience/readability) ─────────────────
// Regression tests escritos ANTES del fix — reproducen cada hallazgo real contra la
// implementación actual (deben fallar en RED, pasar después del fix).
describe('4R fixes — regresión', () => {
  test('[Fix 1] confirm() reclama la transición de estado ATÓMICAMENTE (findOneAndUpdate con filtro de status) — nunca findById()->mutar->save() plano, para que un confirm() perdedor (2 movementId distintos en la MISMA solicitud) jamás llegue a tocar BankMovement', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(cr);
    BankMovement.findById.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA', deposito: 769.78 });
    bankService.setErpIds.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA' });

    await confirm('ncr-1', 'mov-1', ACTOR);

    // No comparamos el filtro por igualdad exacta: el umbral de staleness (`$lt`) es un
    // `new Date()` calculado en el momento de la llamada — dos invocaciones (acá y dentro de
    // confirm()) nunca producen EXACTAMENTE el mismo milisegundo. `expect.any(Date)` evita un
    // test flaky por 1ms de diferencia.
    expect(NumoCollectionRequest.findOneAndUpdate).toHaveBeenCalledWith(
      {
        _id: 'ncr-1',
        $or: [
          { status: { $in: ['buscando', 'candidatos'] } },
          { status: 'confirmando', updatedAt: { $lt: expect.any(Date) } },
        ],
      },
      { $set: { status: 'confirmando' } },
      expect.objectContaining({ new: true }),
    );
  });

  test('[Fix 1] el reclamo atómico NO matchea (otra solicitud concurrente ya la movió de buscando/candidatos): ConflictError inmediato, NUNCA toca BankMovement/setErpIds', async () => {
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(null);
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ status: 'conciliada' }));

    await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toMatchObject({ statusCode: 409 });
    expect(BankMovement.findById).not.toHaveBeenCalled();
    expect(bankService.setErpIds).not.toHaveBeenCalled();
  });

  test('[Fix 2a] candidatos vacío: rechaza explícitamente ("todavía no hay candidatos"), nunca llega a setErpIds', async () => {
    const cr = fakeCr({ candidatos: [] });
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(cr);
    BankMovement.findById.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA', deposito: 769.78 });

    await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toThrow(/candidatos/i);
    expect(bankService.setErpIds).not.toHaveBeenCalled();
  });

  test('[Fix 2b] el BankMovement tiene deposito null (ej. es un retiro): rechaza, nunca concilia con $0 vinculado', async () => {
    const cr = fakeCr();
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(cr);
    BankMovement.findById.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA', deposito: null });

    await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toThrow(/dep[oó]sito/i);
    expect(bankService.setErpIds).not.toHaveBeenCalled();
  });

  test('[Fix 2c] el deposito real quedó fuera de tolerancia del montoEsperado (candidato desactualizado): rechaza, no confía ciegamente en que ya estaba en candidatos[]', async () => {
    // montoEsperado=800, tolerancia=16 (según fakeCr); un depósito de 900 excede por mucho.
    const cr = fakeCr({ montoEsperado: 800, tolerancia: 16 });
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(cr);
    BankMovement.findById.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA', deposito: 900 });

    await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toMatchObject({ statusCode: 409 });
    expect(bankService.setErpIds).not.toHaveBeenCalled();
  });

  test('[Fix 1] si falla la validación DESPUÉS del reclamo atómico, revierte el lock (status vuelve a buscando/candidatos, nunca queda trabada en "confirmando")', async () => {
    const cr = fakeCr({ candidatos: [] });
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(cr);
    NumoCollectionRequest.updateOne.mockResolvedValue({});

    await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toThrow();

    expect(NumoCollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: 'ncr-1', status: 'confirmando' },
      { $set: { status: 'buscando' } },
    );
  });

  test('[Fix 1] cancel() reclama la cancelación ATÓMICAMENTE (findOneAndUpdate con filtro de status) — nunca findById()->mutar->save() plano', async () => {
    const cr = fakeCr({ status: 'buscando' });
    NumoCollectionRequest.findById.mockResolvedValue(cr); // chequeo de ownership
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue({ ...cr, status: 'cancelada', candidatos: [] });

    await cancel('ncr-1', ACTOR);

    expect(NumoCollectionRequest.findOneAndUpdate).toHaveBeenCalledWith(
      {
        _id: 'ncr-1',
        $or: [
          { status: { $in: ['buscando', 'candidatos'] } },
          { status: 'confirmando', updatedAt: { $lt: expect.any(Date) } },
        ],
      },
      expect.any(Object),
      expect.objectContaining({ new: true }),
    );
  });

  test('[Fix 1] cancel() pierde la carrera (el update atómico no matchea porque ya quedó conciliada entre el chequeo de ownership y el update): ConflictError, nunca "cancelada" en false', async () => {
    NumoCollectionRequest.findById.mockResolvedValueOnce(fakeCr({ status: 'buscando' })) // ownership check
      .mockResolvedValueOnce(fakeCr({ status: 'conciliada' })); // re-chequeo tras perder la carrera
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(null);

    await expect(cancel('ncr-1', ACTOR)).rejects.toMatchObject({ statusCode: 409 });
  });

  // ── Fix 5 (validador independiente, post-F1): un 'confirmando' que nunca se resuelve (el
  // proceso murió entre reclamar el lock y terminar — crash/OOM REAL en este proyecto, no
  // hipotético) quedaba atascado PARA SIEMPRE, porque ni confirm() ni cancel() matcheaban ese
  // status en su filtro atómico. Mock de findOneAndUpdate que evalúa el filtro $or real contra
  // un documento simulado — no solo verifica la FORMA del filtro, prueba que la recuperación
  // realmente funciona (y que un lock reciente sigue bloqueando).
  function mockReclamoAtomicoContra(doc, nuevoStatusSiMatchea) {
    NumoCollectionRequest.findOneAndUpdate.mockImplementation((filtro) => {
      const [porAbierto, porStale] = filtro.$or;
      const matcheaAbierto = porAbierto.status.$in.includes(doc.status);
      const matcheaStale = doc.status === porStale.status && doc.updatedAt < porStale.updatedAt.$lt;
      if (!matcheaAbierto && !matcheaStale) return Promise.resolve(null);
      return Promise.resolve({ ...doc, status: nuevoStatusSiMatchea });
    });
  }

  describe('[Fix 5] recuperación de un lock "confirmando" atascado (crash/OOM entre reclamar y terminar)', () => {
    test('_filtroReclamoAtomico(id): $or de [status abierto] O [confirmando+stale], umbral = CONFIRMANDO_STALE_MINUTOS', () => {
      expect(CONFIRMANDO_STALE_MINUTOS).toBeGreaterThan(0);
      const antes = Date.now();
      const filtro = _filtroReclamoAtomico('ncr-1');
      const despues = Date.now();

      expect(filtro._id).toBe('ncr-1');
      expect(filtro.$or[0]).toEqual({ status: { $in: ['buscando', 'candidatos'] } });
      expect(filtro.$or[1].status).toBe('confirmando');
      const umbralMs = filtro.$or[1].updatedAt.$lt.getTime();
      // El umbral debe caer en [antes, despues] menos CONFIRMANDO_STALE_MINUTOS, con margen de
      // milisegundos para la ejecución real del test (no un valor exacto hardcodeado).
      expect(umbralMs).toBeGreaterThanOrEqual(antes - CONFIRMANDO_STALE_MINUTOS * 60 * 1000 - 50);
      expect(umbralMs).toBeLessThanOrEqual(despues - CONFIRMANDO_STALE_MINUTOS * 60 * 1000 + 50);
    });

    test('confirm() RECUPERA un lock "confirmando" atascado hace más de CONFIRMANDO_STALE_MINUTOS (intento anterior que nunca terminó)', async () => {
      const haceRato = new Date(Date.now() - (CONFIRMANDO_STALE_MINUTOS + 1) * 60 * 1000);
      const atascada = fakeCr({ status: 'confirmando', updatedAt: haceRato });
      mockReclamoAtomicoContra(atascada, 'confirmando');
      BankMovement.findById.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA', deposito: 769.78 });
      bankService.setErpIds.mockResolvedValue({ _id: 'mov-1', banco: 'BBVA' });

      const resultado = await confirm('ncr-1', 'mov-1', ACTOR);

      expect(resultado.status).toBe('conciliada');
      expect(bankService.setErpIds).toHaveBeenCalled();
    });

    test('confirm() NO recupera un lock "confirmando" reclamado hace menos de CONFIRMANDO_STALE_MINUTOS — sigue bloqueando (no rompe el fix de F1)', async () => {
      const haceUnRato = new Date(Date.now() - (CONFIRMANDO_STALE_MINUTOS - 1) * 60 * 1000);
      const enCurso = fakeCr({ status: 'confirmando', updatedAt: haceUnRato });
      mockReclamoAtomicoContra(enCurso, 'confirmando');
      NumoCollectionRequest.findById.mockResolvedValue(enCurso); // para el mensaje de error post-miss

      await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toMatchObject({ statusCode: 409 });
      expect(bankService.setErpIds).not.toHaveBeenCalled();
    });

    test('cancel() RECUPERA un lock "confirmando" atascado hace más de CONFIRMANDO_STALE_MINUTOS', async () => {
      const haceRato = new Date(Date.now() - (CONFIRMANDO_STALE_MINUTOS + 1) * 60 * 1000);
      const atascada = fakeCr({ status: 'confirmando', updatedAt: haceRato, solicitante: { userId: 'user-1' } });
      NumoCollectionRequest.findById.mockResolvedValue(atascada); // chequeo de ownership
      mockReclamoAtomicoContra(atascada, 'cancelada');

      const resultado = await cancel('ncr-1', ACTOR);

      expect(resultado.status).toBe('cancelada');
    });

    test('cancel() NO recupera un lock "confirmando" reclamado hace menos de CONFIRMANDO_STALE_MINUTOS — sigue bloqueando', async () => {
      const haceUnRato = new Date(Date.now() - (CONFIRMANDO_STALE_MINUTOS - 1) * 60 * 1000);
      const enCurso = fakeCr({ status: 'confirmando', updatedAt: haceUnRato, solicitante: { userId: 'user-1' } });
      NumoCollectionRequest.findById.mockResolvedValue(enCurso);
      mockReclamoAtomicoContra(enCurso, 'cancelada');

      await expect(cancel('ncr-1', ACTOR)).rejects.toMatchObject({ statusCode: 409 });
    });
  });

  test('[Fix 3] create() angosta la race de CxC duplicada envolviendo el check+create() en conTransaccion', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    NumoCollectionRequest.create.mockImplementation((docs) => Promise.resolve([{ _id: 'ncr-1', ...docs[0] }]));

    await create({
      cxcs: [cxcInput({ erpId: 'A', montoVenta: 500 })],
      fechaVenta: '2026-11-10T14:30:00.000Z',
      comprobante: { buffer: Buffer.from('img') },
    }, ACTOR);

    expect(conTransaccion).toHaveBeenCalled();
  });

  test('[Fix 4] setRevisionManual en una solicitud conciliada: rechaza — el modelo dice "cualquier estado NO terminal", el código debe respetarlo', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ status: 'conciliada' }));
    await expect(
      setRevisionManual('ncr-1', { activo: true }, ACTOR),
    ).rejects.toMatchObject({ statusCode: 409 });
  });

  test('[Fix 4] setRevisionManual en una solicitud cancelada: rechaza', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ status: 'cancelada' }));
    await expect(
      setRevisionManual('ncr-1', { activo: true }, ACTOR),
    ).rejects.toMatchObject({ statusCode: 409 });
  });

  // RESIL-001 (ronda de corrección post-review, hallazgo determinístico): si el revert del
  // lock DENTRO del catch de confirm() también falla, el error de negocio original (`err`)
  // se perdía en silencio — el caller veía el error de Mongo del revert, no la razón real.
  test('[RESIL-001] si el revert del lock TAMBIÉN falla, loguea AMBOS errores y propaga el error de NEGOCIO original (nunca el del revert)', async () => {
    const cr = fakeCr({ candidatos: [] }); // dispara BadRequestError de negocio dentro del try
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(cr);
    NumoCollectionRequest.updateOne.mockRejectedValue(new Error('Mongo caído en el revert'));
    const consoleErrorSpy = jest.spyOn(console, 'error').mockImplementation(() => {});

    await expect(confirm('ncr-1', 'mov-1', ACTOR)).rejects.toThrow(/candidatos/i);

    expect(consoleErrorSpy).toHaveBeenCalled();
    const logueado = consoleErrorSpy.mock.calls.map((args) => args.join(' ')).join(' | ');
    expect(logueado).toMatch(/candidatos/i); // error original de negocio
    expect(logueado).toMatch(/Mongo caído en el revert/); // error del revert

    consoleErrorSpy.mockRestore();
  });
});

describe('agregarCxcs', () => {
  test('caso feliz: agrega CxC nuevas, recalcula montoEsperado/tolerancia/ventana sobre [existentes+nuevas], vacía candidatos y fuerza status a buscando', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    const cr = fakeCr({
      status: 'candidatos',
      cxcs: [cxcInput({ erpId: 'A', montoVenta: 500, saldo: 500 })],
      candidatos: [{ movementId: 'mov-1' }],
      fechaVenta: new Date('2026-11-10T14:30:00.000Z'),
    });
    NumoCollectionRequest.findById.mockResolvedValue(cr);
    // [Fix 1] el commit final ahora es un findOneAndUpdate atómico (ya no cr.save()) — el mock
    // devuelve el documento "ya actualizado" que ese findOneAndUpdate({new:true}) produciría.
    NumoCollectionRequest.findOneAndUpdate.mockImplementation((_filtro, update) => Promise.resolve({
      ...cr,
      cxcs: update.$set.cxcs,
      montoEsperado: update.$set.montoEsperado,
      tolerancia: update.$set.tolerancia,
      ventana: update.$set.ventana,
      candidatos: update.$set.candidatos,
      status: update.$set.status,
      historial: [...cr.historial, update.$push.historial],
    }));

    const resultado = await agregarCxcs('ncr-1', [cxcInput({ erpId: 'C', montoVenta: 300, saldo: 300 })], ACTOR);

    expect(resultado.cxcs.map((c) => c.erpId)).toEqual(['A', 'C']);
    // net(500)=480.00 + net(300)=286.80 = 766.80 (mismo cálculo que create(), tarjeta_nacional default)
    expect(resultado.montoEsperado).toBe(766.80);
    expect(resultado.tolerancia).toBe(15.34);
    expect(resultado.candidatos).toEqual([]);
    expect(resultado.status).toBe('buscando');
    expect(resultado.ventana.desde).toBeInstanceOf(Date);
    expect(resultado.historial.some((h) => h.tipo === 'cxc-agregada' && h.detalle.includes('C'))).toBe(true);
    expect(NumoCollectionRequest.findOneAndUpdate).toHaveBeenCalledWith(
      { _id: 'ncr-1', status: { $in: ['buscando', 'candidatos'] } },
      expect.any(Object),
      expect.objectContaining({ new: true }),
    );
  });

  // Ronda "fee por forma de pago": mismas validaciones de formaPago/feeManualPct que create().
  test('formaPago fuera del catálogo: rechaza con BadRequestError', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ status: 'buscando' }));
    await expect(
      agregarCxcs('ncr-1', [cxcInput({ erpId: 'C', montoVenta: 300, saldo: 300, formaPago: 'bitcoin' })], ACTOR),
    ).rejects.toMatchObject({ statusCode: 400 });
  });

  test('formaPago msi SIN feeManualPct válido: rechaza', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ status: 'buscando' }));
    await expect(
      agregarCxcs('ncr-1', [cxcInput({ erpId: 'C', montoVenta: 300, saldo: 300, formaPago: 'msi' })], ACTOR),
    ).rejects.toMatchObject({ statusCode: 400 });
  });

  test('CxC nueva comparte pedidoShopify con una EXISTENTE pero con formaPago distinta: rechaza con BadRequestError (el matcher detecta la inconsistencia al recalcular)', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    const cr = fakeCr({
      status: 'buscando',
      cxcs: [cxcInput({
        erpId: 'A', montoVenta: 500, pedidoShopify: '#900', formaPago: 'tarjeta_nacional',
      })],
      fechaVenta: new Date('2026-11-10T14:30:00.000Z'),
    });
    NumoCollectionRequest.findById.mockResolvedValue(cr);

    await expect(
      agregarCxcs('ncr-1', [cxcInput({
        erpId: 'C', montoVenta: 300, saldo: 300, pedidoShopify: '#900', formaPago: 'amex',
      })], ACTOR),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(cr.save).not.toHaveBeenCalled();
  });

  test.each(['conciliada', 'cancelada', 'confirmando'])('rechaza con ConflictError si la solicitud está en estado %s', async (status) => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ status }));

    await expect(
      agregarCxcs('ncr-1', [cxcInput({ erpId: 'C', montoVenta: 300, saldo: 300 })], ACTOR),
    ).rejects.toMatchObject({ statusCode: 409 });
    expect(NumoCollectionRequest.find).not.toHaveBeenCalled();
  });

  test('la CxC nueva ya pertenece a otra solicitud abierta/conciliada: rechaza (mismo comportamiento/mensaje de _rechazarCxcsDuplicadas), excluyendo la propia solicitud de la búsqueda', async () => {
    const cr = fakeCr({ status: 'buscando', cxcs: [cxcInput({ erpId: 'A', montoVenta: 500 })] });
    NumoCollectionRequest.findById.mockResolvedValue(cr);
    const leanMock = jest.fn().mockResolvedValue([{ _id: 'otra-solicitud', cxcs: [{ erpId: 'C' }] }]);
    NumoCollectionRequest.find.mockReturnValue({
      session: jest.fn().mockReturnThis(),
      lean: leanMock,
    });

    await expect(
      agregarCxcs('ncr-1', [cxcInput({ erpId: 'C', montoVenta: 300, saldo: 300 })], ACTOR),
    ).rejects.toThrow(/C/);
    expect(cr.save).not.toHaveBeenCalled();
    // [Fix 2] agregarCxcs() debe excluir SU PROPIA solicitud (id) de la búsqueda de duplicados
    // contra otras solicitudes — si no, nunca podría agregar una CxC repetida consigo misma sin
    // antes chocar (a propósito) con el mensaje específico de "ya está en esta misma solicitud".
    expect(NumoCollectionRequest.find).toHaveBeenCalledWith(
      expect.objectContaining({ _id: { $ne: 'ncr-1' } }),
    );
  });

  // [Fix 2 — ronda de corrección post-4R] _rechazarCxcsDuplicadas no excluía el propio
  // documento de su búsqueda — repetir un erpId YA presente en cr.cxcs de ESTA MISMA solicitud
  // disparaba el mensaje genérico "ya pertenece a OTRA solicitud abierta o conciliada", que es
  // engañoso (es la MISMA solicitud). Ahora agregarCxcs() chequea esto ANTES, con un mensaje
  // explícito y distinto.
  test('[Fix 2] la CxC nueva ya está en cxcs[] de ESTA MISMA solicitud: rechaza con mensaje explícito y distinto, nunca llega a _rechazarCxcsDuplicadas', async () => {
    const cr = fakeCr({ status: 'buscando', cxcs: [cxcInput({ erpId: 'A', montoVenta: 500 })] });
    NumoCollectionRequest.findById.mockResolvedValue(cr);

    await expect(
      agregarCxcs('ncr-1', [cxcInput({ erpId: 'A', montoVenta: 500, saldo: 500 })], ACTOR),
    ).rejects.toThrow(/esta misma solicitud/i);
    expect(cr.save).not.toHaveBeenCalled();
    expect(NumoCollectionRequest.find).not.toHaveBeenCalled();
  });

  test('solicitud inexistente: NotFoundError', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(null);
    await expect(
      agregarCxcs('no-existe', [cxcInput({ erpId: 'C', montoVenta: 300 })], ACTOR),
    ).rejects.toMatchObject({ statusCode: 404 });
  });

  // [Fix 3] mismo guard que create(), vía _normalizarCxcs — erpId repetido dentro del array
  // de CxC nuevas que se le pasa a agregarCxcs().
  test('[Fix 3] erpId repetido DENTRO del array de CxC nuevas pasado a agregarCxcs(): rechaza', async () => {
    NumoCollectionRequest.findById.mockResolvedValue(fakeCr({ status: 'buscando' }));
    await expect(
      agregarCxcs('ncr-1', [cxcInput({ erpId: 'C', montoVenta: 300, saldo: 300 }), cxcInput({ erpId: 'C', montoVenta: 300, saldo: 300 })], ACTOR),
    ).rejects.toThrow(/C/);
    expect(NumoCollectionRequest.find).not.toHaveBeenCalled();
  });

  // [Fix 1 — ronda de corrección post-4R] El cr.save() final de agregarCxcs() NO estaba
  // guardado por status al momento de escribir (confirm()/cancel() usan findOneAndUpdate con
  // filtro de status y nunca llaman .save(), así que el optimistic-concurrency check de
  // Mongoose jamás disparaba). Un confirm()/cancel() que corre ENTRE el findById() inicial y el
  // guardado final de agregarCxcs() podía pisar esa transición en silencio. Ahora el guardado
  // final es un findOneAndUpdate atómico condicionado al MISMO filtro de estado abierto — si no
  // matchea (la solicitud ya no está abierta en ese instante), se rechaza con ConflictError.
  test('[Fix 1] race: el status cambió ENTRE el findById inicial y el findOneAndUpdate final -> ConflictError, nunca pisa la transición', async () => {
    NumoCollectionRequest.find.mockReturnValue({ session: jest.fn().mockReturnThis(), lean: jest.fn().mockResolvedValue([]) });
    const cr = fakeCr({
      status: 'buscando',
      cxcs: [cxcInput({ erpId: 'A', montoVenta: 500, saldo: 500 })],
      candidatos: [{ movementId: 'mov-1' }],
      fechaVenta: new Date('2026-11-10T14:30:00.000Z'),
    });
    NumoCollectionRequest.findById.mockResolvedValue(cr);
    // Simula que confirm()/cancel() ya movió la solicitud fuera de ESTATUS_CONFIRMABLES justo
    // antes del commit final -> el filtro de status del findOneAndUpdate no matchea.
    NumoCollectionRequest.findOneAndUpdate.mockResolvedValue(null);

    await expect(
      agregarCxcs('ncr-1', [cxcInput({ erpId: 'C', montoVenta: 300, saldo: 300 })], ACTOR),
    ).rejects.toMatchObject({ statusCode: 409 });
    expect(cr.save).not.toHaveBeenCalled();
  });
});

describe('_revertirConciliacionPorDesvinculacion (hook de desvinculación)', () => {
  test('erpId desvinculado pertenecía a una solicitud conciliada de ESE movimiento: la revierte a buscando', async () => {
    const cr = fakeCr({ status: 'conciliada', conciliacion: { movementId: 'mov-1' } });
    NumoCollectionRequest.findOne.mockResolvedValue(cr);

    await _revertirConciliacionPorDesvinculacion({ erpId: 'A', movementId: 'mov-1', session: null, user: ACTOR });

    expect(cr.status).toBe('buscando');
    expect(cr.conciliacion).toBeNull();
    expect(cr.save).toHaveBeenCalled();
  });

  test('ninguna solicitud conciliada coincide (erpId huérfano o ya revertida): no hace nada', async () => {
    NumoCollectionRequest.findOne.mockResolvedValue(null);

    await _revertirConciliacionPorDesvinculacion({ erpId: 'X', movementId: 'mov-1', session: null, user: ACTOR });

    expect(NumoCollectionRequest.findOne).toHaveBeenCalledWith(expect.objectContaining({ status: 'conciliada' }));
  });
});
