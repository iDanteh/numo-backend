'use strict';

// bank.service.setErpIds.test.js — setErpIds(): función EXISTENTE, modificada
// para multi-bank-movement (D5: opts.session + emit diferido). Approval tests
// primero (comportamiento actual, SIN session, capturado ANTES de leer que ya
// estaba modificado) + triangulación del comportamiento nuevo (CON session).
//
// bank.service.js es un módulo grande con muchas dependencias transitivas —
// se mockean solo las 3 que setErpIds toca: BankMovement.model, rbac-store,
// shared/socket. aplicarLogicaErp es lógica interna PURA del propio archivo,
// no se mockea (corre real, sobre erpLinks vacíos -> resultado determinista).
jest.mock('./BankMovement.model');
jest.mock('../../../shared/services/rbac-store');
jest.mock('../../shared/socket');

const BankMovement = require('./BankMovement.model');
const rbacStore     = require('../../../shared/services/rbac-store');
const { emitToBanco } = require('../../shared/socket');
const bankService    = require('./bank.service');

// Mongoose Query real es thenable Y chainable (.session() devuelve el mismo
// query) — se replica ambas propiedades para que
// `session ? movQuery.session(session) : movQuery` funcione en cualquiera de
// los 2 casos, igual que el código de producción espera.
function fakeQuery(mov) {
  const q = { session: jest.fn(() => q), then: (resolve) => resolve(mov) };
  return q;
}

function fakeMov(overrides = {}) {
  return {
    _id: 'mov-1', banco: 'BBVA', erpIds: [], erpLinks: [], identificadoPor: [], status: 'no_identificado',
    save: jest.fn().mockResolvedValue(undefined),
    ...overrides,
  };
}

beforeEach(() => {
  jest.clearAllMocks();
  rbacStore.hasPermission = jest.fn().mockResolvedValue(true);
});

describe('setErpIds — approval (SIN session, comportamiento actual, sin cambios)', () => {
  test('sin opts: mov.save() sin argumentos de sesión, emitToBanco se llama de inmediato', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds('mov-1', [{ erpId: 'CXC-1', saldoActual: 0 }], { _id: 'user-1', role: 'admin' });

    expect(mov.save).toHaveBeenCalledWith(undefined);
    expect(emitToBanco).toHaveBeenCalledTimes(1);
    expect(emitToBanco).toHaveBeenCalledWith('BBVA', 'bank:movement:updated', updated);
    expect(updated.erpIds).toEqual(['CXC-1']);
  });

  // Pedido 2026-08-10: origen ('cfdi_liquidado') debe sobrevivir a setErpIds igual que
  // tipoPago/serie — antes se descartaba en silencio (whitelist explícito de cleanLinks).
  test('erpLinks con origen: se persiste tal cual en el link guardado', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0, origen: 'cfdi_liquidado' }],
      { _id: 'user-1', role: 'admin' },
    );

    expect(updated.erpLinks[0].origen).toBe('cfdi_liquidado');
  });

  test('erpLinks sin origen: se guarda como null (no undefined)', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0 }],
      { _id: 'user-1', role: 'admin' },
    );

    expect(updated.erpLinks[0].origen).toBeNull();
  });
});

describe('setErpIds — primeraIdentificacionAt/primeraIdentificacionPor (indicador de tiempo de identificación)', () => {
  test('primera vez que el movimiento queda identificado: setea primeraIdentificacionAt/primeraIdentificacionPor', async () => {
    const mov = fakeMov({ primeraIdentificacionAt: null, primeraIdentificacionPor: null });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0 }],
      { _id: 'user-1', role: 'admin', nombre: 'Usuario Uno' },
    );

    expect(mov.status).toBe('identificado');
    expect(mov.primeraIdentificacionAt).toBeInstanceOf(Date);
    expect(mov.primeraIdentificacionPor).toEqual({ userId: 'user-1', nombre: 'Usuario Uno' });
  });

  test('ya tenía primeraIdentificacionAt: no se sobreescribe (inmutable)', async () => {
    const fechaOriginal = new Date('2026-01-01T00:00:00.000Z');
    const porOriginal   = { userId: 'user-999', nombre: 'Otro Usuario' };
    const mov = fakeMov({ primeraIdentificacionAt: fechaOriginal, primeraIdentificacionPor: porOriginal });
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0 }],
      { _id: 'user-1', role: 'admin', nombre: 'Usuario Uno' },
    );

    expect(mov.status).toBe('identificado');
    expect(mov.primeraIdentificacionAt).toBe(fechaOriginal);
    expect(mov.primeraIdentificacionPor).toBe(porOriginal);
  });
});

// setErpIds — opts.guardSinVinculos (netpay-matching-v2, design.md "Concurrent link
// guard"): opt-in EXCLUSIVO de netpay-evaluacion.service.js. Reemplaza el find-then-save
// por UN solo findOneAndUpdate atómico (condición erpLinks:{$size:0} + escritura del
// arreglo final en el mismo paso) — cierra la ventana de carrera de dos evaluaciones
// automáticas concurrentes reclamando el MISMO BankMovement. Ningún otro caller pasa este
// flag, así que el resto de los tests de este archivo (arriba) prueban que el
// comportamiento SIN el flag no cambió un bit.
describe('setErpIds — opts.guardSinVinculos (concurrencia, netpay-evaluacion.service.js)', () => {
  test('movimiento libre (erpLinks vacío): usa findOneAndUpdate atómico, NO findById', async () => {
    const movActualizado = fakeMov({ erpLinks: [{ erpId: 'NETPAY-T1-2026-09-10', origen: 'netpay-matching' }], erpIds: ['NETPAY-T1-2026-09-10'] });
    BankMovement.findOneAndUpdate = jest.fn(() => fakeQuery(movActualizado));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'NETPAY-T1-2026-09-10', origen: 'netpay-matching', saldoActual: 0 }],
      { _id: 'motor-netpay-evaluacion', role: 'admin' },
      { guardSinVinculos: true },
    );

    expect(BankMovement.findById).not.toHaveBeenCalled();
    expect(BankMovement.findOneAndUpdate).toHaveBeenCalledWith(
      { _id: 'mov-1', erpLinks: { $size: 0 } },
      { $set: { erpLinks: [expect.objectContaining({ erpId: 'NETPAY-T1-2026-09-10' })], erpIds: ['NETPAY-T1-2026-09-10'] } },
      { new: true },
    );
    expect(updated.erpIds).toEqual(['NETPAY-T1-2026-09-10']);
    expect(movActualizado.save).toHaveBeenCalled();
  });

  test('dos llamadas concurrentes por el MISMO movimiento: la segunda findOneAndUpdate no matchea (null) y lanza ConflictError, nunca pisa a la primera', async () => {
    BankMovement.findOneAndUpdate = jest.fn(() => fakeQuery(null));

    await expect(bankService.setErpIds(
      'mov-1',
      [{ erpId: 'NETPAY-T1-2026-09-10', origen: 'netpay-matching', saldoActual: 0 }],
      { _id: 'motor-netpay-evaluacion', role: 'admin' },
      { guardSinVinculos: true },
    )).rejects.toThrow(/ya fue vinculado por otro proceso concurrente/);
  });

  test('historialVinculacion/identificadoPor SÍ registran el alta (erpIdsAntes se trata como vacío, no se lee de mov ya reescrito)', async () => {
    const movActualizado = fakeMov({ erpLinks: [{ erpId: 'NETPAY-T1-2026-09-10', origen: 'netpay-matching' }], erpIds: ['NETPAY-T1-2026-09-10'], identificadoPor: [] });
    BankMovement.findOneAndUpdate = jest.fn(() => fakeQuery(movActualizado));

    await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'NETPAY-T1-2026-09-10', origen: 'netpay-matching', saldoActual: 0 }],
      { _id: 'motor-netpay-evaluacion', role: 'admin', nombre: 'Motor de Evaluación Netpay (automático)' },
      { guardSinVinculos: true },
    );

    expect(movActualizado.identificadoPor).toEqual([
      expect.objectContaining({ erpId: 'NETPAY-T1-2026-09-10', userId: 'motor-netpay-evaluacion' }),
    ]);
    expect(movActualizado.historialVinculacion?.[0]).toEqual(expect.objectContaining({ accion: 'vinculado', erpId: 'NETPAY-T1-2026-09-10' }));
  });
});

// conciliacion-manual-cxc-tags-identidad (PR2, Phase 4.1): cleanLinks() es la ÚNICA puerta
// de entrada por la que saldoErpAportado/abonosSeleccionadosKore pueden llegar del PUT
// (client-supplied, ver design.md "Trust of amounts") — gateado por aporteFuente para que
// NINGÚN otro caller existente (cobro-panel, Solicitudes de Cobro, Netpay, transferencias
// de caja) que nunca manda aporteFuente pueda, ni por accidente, pisar saldoErpAportado con
// un valor arbitrario del body.
describe('setErpIds — cleanLinks: gating de saldoErpAportado/abonosSeleccionadosKore/aporteFuente', () => {
  test('aporteFuente "kore-tag": persiste saldoErpAportado/abonosSeleccionadosKore tal cual', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{
        erpId: 'CXC-1', saldoActual: 0, aporteFuente: 'kore-tag',
        saldoErpAportado: 150.5, abonosSeleccionadosKore: ['123-456', '789-012'],
      }],
      { _id: 'user-1', role: 'admin' },
    );

    expect(updated.erpLinks[0]).toEqual(expect.objectContaining({
      aporteFuente: 'kore-tag', saldoErpAportado: 150.5, abonosSeleccionadosKore: ['123-456', '789-012'],
    }));
  });

  test('aporteFuente "seleccion-manual": persiste igual que "kore-tag"', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0, aporteFuente: 'seleccion-manual', saldoErpAportado: 75, abonosSeleccionadosKore: ['111-222'] }],
      { _id: 'user-1', role: 'admin' },
    );

    expect(updated.erpLinks[0]).toEqual(expect.objectContaining({
      aporteFuente: 'seleccion-manual', saldoErpAportado: 75, abonosSeleccionadosKore: ['111-222'],
    }));
  });

  // Hueco de seguridad cerrado 2026-11-30 (encontrado en revisión del permiso nuevo
  // banks:erp:solo-pendientes, ver rbac.js): aporteFuente:'seleccion-manual' ahora exige
  // este permiso — antes bastaba banks:erp:link/banks:cobro para fabricar el saldo
  // aportado de una CxC a mano, sin pasar por el selector manual de la UI.
  test('aporteFuente "seleccion-manual" SIN banks:erp:solo-pendientes: lanza ForbiddenError, no persiste nada', async () => {
    rbacStore.hasPermission.mockResolvedValue(false);
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    await expect(bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0, aporteFuente: 'seleccion-manual', saldoErpAportado: 75, abonosSeleccionadosKore: ['111-222'] }],
      { _id: 'user-1', role: 'cobranza', extraPermissions: [] },
    )).rejects.toThrow('No tienes permiso para usar la selección manual de abonos.');

    expect(rbacStore.hasPermission).toHaveBeenCalledWith('cobranza', 'banks:erp:solo-pendientes', []);
    expect(mov.save).not.toHaveBeenCalled();
  });

  test('aporteFuente "seleccion-manual" CON banks:erp:solo-pendientes: persiste normalmente', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0, aporteFuente: 'seleccion-manual', saldoErpAportado: 75, abonosSeleccionadosKore: ['111-222'] }],
      { _id: 'user-1', role: 'admin', extraPermissions: [] },
    );

    expect(rbacStore.hasPermission).toHaveBeenCalledWith('admin', 'banks:erp:solo-pendientes', []);
    expect(updated.erpLinks[0]).toEqual(expect.objectContaining({
      aporteFuente: 'seleccion-manual', saldoErpAportado: 75, abonosSeleccionadosKore: ['111-222'],
    }));
  });

  test('aporteFuente "kore-tag" SIN banks:erp:solo-pendientes: NO exige el permiso nuevo, persiste igual (la sugerencia automática sigue abierta a banks:erp:link/banks:cobro)', async () => {
    // Solo banks:erp:solo-pendientes falla — banks:erp:link/banks:cobro (seAgregaAlgo, más
    // abajo en setErpIds) deben seguir en true, no es parte de lo que este test cubre.
    rbacStore.hasPermission.mockImplementation(async (_role, permiso) => permiso !== 'banks:erp:solo-pendientes');
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0, aporteFuente: 'kore-tag', saldoErpAportado: 150.5 }],
      { _id: 'user-1', role: 'cobranza', extraPermissions: [] },
    );

    expect(rbacStore.hasPermission).not.toHaveBeenCalledWith(
      'cobranza', 'banks:erp:solo-pendientes', expect.anything(),
    );
    expect(updated.erpLinks[0].aporteFuente).toBe('kore-tag');
  });

  test('sin aporteFuente (callers existentes: cobro-panel/Solicitudes de Cobro/Netpay/transferencias de caja): saldoErpAportado/abonosSeleccionadosKore se ignoran aunque el body los traiga', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0, saldoErpAportado: 999, abonosSeleccionadosKore: ['no-deberia-persistir'] }],
      { _id: 'user-1', role: 'admin' },
    );

    expect(updated.erpLinks[0]).toEqual(expect.objectContaining({
      aporteFuente: null, saldoErpAportado: null, abonosSeleccionadosKore: [],
    }));
  });

  test('aporteFuente con valor arbitrario (no kore-tag/seleccion-manual): se trata como null, igual que sin aporteFuente', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0, aporteFuente: 'otra-cosa', saldoErpAportado: 50 }],
      { _id: 'user-1', role: 'admin' },
    );

    expect(updated.erpLinks[0]).toEqual(expect.objectContaining({
      aporteFuente: null, saldoErpAportado: null, abonosSeleccionadosKore: [],
    }));
  });

  test('aporteFuente válido pero saldoErpAportado negativo o no finito: se guarda null', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0, aporteFuente: 'kore-tag', saldoErpAportado: -5 }],
      { _id: 'user-1', role: 'admin' },
    );

    expect(updated.erpLinks[0].saldoErpAportado).toBeNull();
  });

  test('aporteFuente válido sin abonosSeleccionadosKore en el body: se guarda arreglo vacío (no undefined)', async () => {
    const mov = fakeMov();
    BankMovement.findById.mockReturnValue(fakeQuery(mov));

    const updated = await bankService.setErpIds(
      'mov-1',
      [{ erpId: 'CXC-1', saldoActual: 0, aporteFuente: 'kore-tag', saldoErpAportado: 20 }],
      { _id: 'user-1', role: 'admin' },
    );

    expect(updated.erpLinks[0].abonosSeleccionadosKore).toEqual([]);
  });
});

describe('setErpIds — opts.session (multi-bank-movement, D5, comportamiento nuevo)', () => {
  test('con session: BankMovement.findById().session(session), mov.save({session}), emit DIFERIDO (no se llama)', async () => {
    const mov = fakeMov();
    const query = fakeQuery(mov);
    BankMovement.findById.mockReturnValue(query);
    const sesionFalsa = { id: 'sesion-falsa' };

    const updated = await bankService.setErpIds('mov-1', [{ erpId: 'CXC-1', saldoActual: 0 }], { _id: 'user-1', role: 'admin' }, { session: sesionFalsa });

    expect(query.session).toHaveBeenCalledWith(sesionFalsa);
    expect(mov.save).toHaveBeenCalledWith({ session: sesionFalsa });
    expect(emitToBanco).not.toHaveBeenCalled(); // el caller (identificar()) emite tras el commit
    expect(updated.erpIds).toEqual(['CXC-1']); // el payload SÍ se devuelve, para que el caller lo emita después
  });
});
