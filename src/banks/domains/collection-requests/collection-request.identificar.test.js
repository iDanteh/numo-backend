'use strict';

// collection-request.identificar.test.js — identificar(): capa de integración
// (design's "Testing Strategy" table). No hay Mongo/Kore reales disponibles en
// este repo (ver sdd/numo-backend/testing-capabilities) — se mockean los
// límites de I/O (2 modelos Mongoose, bankService, koreCaja, erpRoutes,
// mongo-tx, socket, logger). 8 mocks para una función de orquestación que
// cruza 2 colecciones Mongo + 1 API externa (Kore) + un wrapper transaccional
// es una excepción deliberada a la regla de higiene de mocks (strict-tdd.md:
// "OR move the test to integration/E2E layer where real dependencies exist")
// — es EXACTAMENTE la capa de integración que el propio design prescribe para
// esta pieza, no hay forma de bajar el conteo sin infraestructura de Mongo/
// Kore de prueba que no existe en este repo.

jest.mock('./CollectionRequest.model');
jest.mock('../banks/BankMovement.model');
jest.mock('../banks/bank.service');
jest.mock('../erp/kore-caja.service');
jest.mock('../erp/erp.routes');
jest.mock('../../shared/utils/mongo-tx');
jest.mock('../../shared/socket');
jest.mock('../../shared/utils/logger');
jest.mock('../../../loyalty/domains/ledger/loyalty-kore-venta.service');

const CollectionRequest = require('./CollectionRequest.model');
const BankMovement      = require('../banks/BankMovement.model');
const bankService       = require('../banks/bank.service');
const koreCaja          = require('../erp/kore-caja.service');
const erpRoutes         = require('../erp/erp.routes');
const { conTransaccion } = require('../../shared/utils/mongo-tx');
const { emitToAll, emitToBanco } = require('../../shared/socket');
const { logger }         = require('../../shared/utils/logger');
const { procesarVentaKore } = require('../../../loyalty/domains/ledger/loyalty-kore-venta.service');

const service = require('./collection-request.service');

// ── Helpers de fixtures ──────────────────────────────────────────────────────

class KoreCajaError extends Error {}
koreCaja.KoreCajaError = KoreCajaError;
koreCaja.estatusActualDeErrorKore = jest.fn(() => null);

function formaPago(id, descripcion, importe, extra = {}) {
  return {
    _id: id,
    formaPagoId: `fp-${id}`,
    formaPagoDescripcion: descripcion,
    importe,
    toObject() { return { _id: id, formaPagoId: `fp-${id}`, formaPagoDescripcion: descripcion, importe, ...extra }; },
    ...extra,
  };
}

function makeCr({ id = 'cr-1', formasPago, cxcs, monto, conceptoId = 'concepto-1', status = 'pendiente', telefono } = {}) {
  return {
    _id: id,
    solicitudIdErp: 'SOL-1',
    solicitanteUserId: 'cajero-1',
    conceptoId,
    status,
    formasPago,
    cxcs,
    monto,
    telefono, // undefined por default a propósito — los tests existentes de ANTES del
              // gancho de Lealtad (2026-10-27) nunca lo pasan, así que el bloque nuevo
              // de identificar() (if (cr.telefono)) nunca se ejecuta para ellos: cero
              // cambio de comportamiento, cero necesidad de tocar esos tests.
    save: jest.fn().mockResolvedValue(undefined),
  };
}

// `fecha` (2026-08-14): valor por default fijo para que fecha_real_pago sea
// determinístico en los tests que no la sobreescriben — mismo criterio de
// fixtures fijas que el resto del archivo (folio/numeroAutorizacion).
function bankMovement(id, overrides = {}) {
  return { _id: id, folio: `F-${id}`, banco: 'BBVA', numeroAutorizacion: `AUT-${id}`, erpLinks: [], fecha: new Date('2026-08-01T00:00:00.000Z'), ...overrides };
}

function setupHappyKore() {
  koreCaja.obtenerSesionCaja.mockResolvedValue({ sesionId: 'sesion-1', koreToken: 'token-1' });
  koreCaja.obtenerCuentasKore.mockResolvedValue([{ id: 'CXC-1', saldoActual: 100000, total: 100000 }]);
  koreCaja.obtenerTokenKore.mockResolvedValue('token-revisor');
  koreCaja.actualizarEstatusSolicitud.mockResolvedValue({ ok: true });
  koreCaja.listarFormasPago.mockResolvedValue([{ id: 'fp-f1', claveSAT: '03' }, { id: 'fp-f2', claveSAT: '03' }]);
  koreCaja.listarBancos.mockResolvedValue([{ id: 'banco-bbva', claveBanco: 'BBVA', descripcion: 'BBVA' }]);
  koreCaja.aplicarSolicitudOperacion.mockResolvedValue({ ok: true, folio: 'KORE-1' });
  erpRoutes._rangoDesdeFollo.mockReturnValue(null); // sin rescate de folioFiscal en estos tests
  bankService.setErpIds.mockImplementation(async (id, erpLinks, user, opts = {}) => ({
    _id: id, banco: 'BBVA', erpLinks, erpIds: erpLinks.map(l => l.erpId), status: 'identificado',
  }));
}

beforeEach(() => {
  jest.clearAllMocks();
  koreCaja.estatusActualDeErrorKore = jest.fn(() => null);
  conTransaccion.mockImplementation((fn) => fn(null)); // standalone: sin sesión real
  jest.spyOn(console, 'log').mockImplementation(() => {});
  jest.spyOn(console, 'warn').mockImplementation(() => {});
});

afterEach(() => {
  console.log.mockRestore();
  console.warn.mockRestore();
});

describe('identificar() — N=1 (atajo escalar, comportamiento sin cambios)', () => {
  test('1 sola BankMovement.find, 1 solo buildErpLinksParaCobro/setErpIds, 1 sola llamada a Kore', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();

    const resultado = await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(BankMovement.find).toHaveBeenCalledTimes(1);
    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    expect(bankService.setErpIds).toHaveBeenCalledTimes(1);
    expect(cr.status).toBe('identificada');
    expect(resultado.reconciliacion).toBeDefined();
    expect(emitToAll).toHaveBeenCalledWith('collection-request:updated', expect.objectContaining({ _id: 'cr-1' }));

    // 2026-08-14: fecha_real_pago viaja como campo hermano de FormaPagoID, con
    // la fecha del movimiento asignado (2026-08-01) + el ajuste de offset.
    // 2026-08-20: Kore renombró el campo a snake_case y cambió el offset a
    // +10hrs (antes fechaRealPago/+7hrs) — solo para Solicitudes de Cobro.
    const [, , , datosAdicionales, fechaRealPagoRaiz] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];
    expect(datosAdicionales[0].fecha_real_pago).toBe('2026-08-01T10:00:00Z');
    // 2026-08-20 (mismo día): Kore también exige fecha_real_pago A NIVEL RAÍZ
    // del body (rechazo real: "obligatorio para Tipo=REVISION_CONTABLE").
    expect(fechaRealPagoRaiz).toBe('2026-08-01T10:00:00Z');
  });
});

describe('identificar() — N=2 (asignaciones explícitas, multi-bank-movement)', () => {
  test('EXACTAMENTE 1 llamada a aplicarSolicitudOperacion para N=2 movimientos, con Aut/Numo propios de cada uno', async () => {
    const f1 = formaPago('f1', 'Transferencia', 60000);
    const f2 = formaPago('f2', 'Transferencia', 40000);
    const cr = makeCr({ formasPago: [f1, f2], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    // Fechas distintas por movimiento (2026-08-14): confirma que cada forma de
    // pago manda SU PROPIA fecha_real_pago, no una fecha global de la solicitud.
    BankMovement.find.mockResolvedValue([
      bankMovement('mov-A', { fecha: new Date('2026-08-10T00:00:00.000Z') }),
      bankMovement('mov-B', { fecha: new Date('2026-08-12T00:00:00.000Z') }),
    ]);
    setupHappyKore();

    await service.identificar(
      'cr-1',
      { asignaciones: [{ formaPagoDocId: 'f1', bankMovementId: 'mov-A' }, { formaPagoDocId: 'f2', bankMovementId: 'mov-B' }] },
      { _id: 'user-1', nombre: 'Ana' },
    );

    // La regla central del spec/design: NUNCA dos llamadas a Kore, sin importar N.
    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    const [, , , datosAdicionales, fechaRealPagoRaiz] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];
    expect(datosAdicionales).toHaveLength(2);
    expect(datosAdicionales.find(d => d.FormaPagoID === 'fp-f1').DatosAdicionales).toEqual(
      expect.arrayContaining([{ Nombre: 'Aut', Valor: 'F-mov-A' }, { Nombre: 'Numo', Valor: 'AUT-mov-A' }]),
    );
    expect(datosAdicionales.find(d => d.FormaPagoID === 'fp-f2').DatosAdicionales).toEqual(
      expect.arrayContaining([{ Nombre: 'Aut', Valor: 'F-mov-B' }, { Nombre: 'Numo', Valor: 'AUT-mov-B' }]),
    );
    expect(datosAdicionales.find(d => d.FormaPagoID === 'fp-f1').fecha_real_pago).toBe('2026-08-10T10:00:00Z');
    expect(datosAdicionales.find(d => d.FormaPagoID === 'fp-f2').fecha_real_pago).toBe('2026-08-12T10:00:00Z');
    // 2026-08-20: fecha_real_pago de raíz usa el PRIMER movimiento asignado
    // (mov-A, 08-10) — decisión confirmada con el usuario, el desglose real
    // por depósito sigue viviendo en cada elemento del arreglo (arriba).
    expect(fechaRealPagoRaiz).toBe('2026-08-10T10:00:00Z');

    // Dos movimientos distintos -> dos setErpIds, uno por grupo.
    expect(bankService.setErpIds).toHaveBeenCalledTimes(2);
    expect(bankService.setErpIds.mock.calls.map(c => c[0]).sort()).toEqual(['mov-A', 'mov-B']);

    // Ambas formasPago persisten su propio bankMovementId.
    expect(cr.formasPago.find(f => f._id === 'f1').bankMovementId).toBe('mov-A');
    expect(cr.formasPago.find(f => f._id === 'f2').bankMovementId).toBe('mov-B');
    expect(cr.save).toHaveBeenCalledTimes(1);

    // El aviso en tiempo real ('collection-request:updated') lleva AMBOS
    // movimientos distintos, no solo el primero.
    const evento = emitToAll.mock.calls.find(c => c[0] === 'collection-request:updated')[1];
    expect(evento.bankMovements.map(m => m._id)).toEqual(['mov-A', 'mov-B']);
    expect(evento.bankMovementId._id).toBe('mov-A'); // compat: primer movimiento
  });
});

// 2026-08-27 — caso real confirmado contra Kore: la solicitud trae 1 SOLA forma
// de pago pero 2 comprobantes, porque el cliente pagó ese único monto con 2
// depósitos bancarios separados. Antes de este cambio no había forma de asignar
// ambos sin duplicar el importe completo (100000) en el erpLink de CADA
// movimiento — el riesgo real que motivó montoEfectivo().
describe('identificar() — 1 forma de pago repartida entre 2 depósitos (split, sin doble conteo)', () => {
  test('cada erpLink usa el depósito REAL de su movimiento, nunca el importe completo de la forma de pago', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([
      bankMovement('mov-A', { deposito: 60000, fecha: new Date('2026-08-10T00:00:00.000Z') }),
      bankMovement('mov-B', { deposito: 40000, fecha: new Date('2026-08-12T00:00:00.000Z') }),
    ]);
    setupHappyKore();

    await service.identificar(
      'cr-1',
      { asignaciones: [{ formaPagoDocId: 'f1', bankMovementId: 'mov-A' }, { formaPagoDocId: 'f1', bankMovementId: 'mov-B' }] },
      { _id: 'user-1', nombre: 'Ana' },
    );

    // 1 sola forma de pago -> 1 SOLO elemento en el arreglo (nunca uno repetido
    // por depósito, ver corrección 2026-08-27 tras rechazo real de Kore: "debe
    // indicar el dato adicional... con N valor(es) separados por coma") — Aut/
    // Numo llevan los 2 folios/autorizaciones JUNTOS, separados por coma.
    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    const [, , , datosAdicionales] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];
    expect(datosAdicionales).toHaveLength(1);
    expect(datosAdicionales[0].FormaPagoID).toBe('fp-f1');
    expect(datosAdicionales[0].DatosAdicionales).toEqual(
      expect.arrayContaining([{ Nombre: 'Aut', Valor: 'F-mov-A,F-mov-B' }, { Nombre: 'Numo', Valor: 'AUT-mov-A,AUT-mov-B' }]),
    );

    // El punto central: 2 setErpIds, cada uno con el monto REAL de SU depósito
    // (60000 y 40000) — NUNCA el importe completo (100000) repetido en los 2.
    expect(bankService.setErpIds).toHaveBeenCalledTimes(2);
    const erpLinksPorMov = new Map(bankService.setErpIds.mock.calls.map(c => [c[0], c[1][0]]));
    expect(erpLinksPorMov.get('mov-A').saldoPagado).toBe(60000);
    expect(erpLinksPorMov.get('mov-A').saldoPagadoTotal).toBe(60000);
    expect(erpLinksPorMov.get('mov-B').saldoPagado).toBe(40000);
    expect(erpLinksPorMov.get('mov-B').saldoPagadoTotal).toBe(40000);

    // La forma de pago persiste el depósito PRIMARIO en bankMovementId y el
    // segundo en depositosAdicionales, con su monto real.
    const fGuardada = cr.formasPago.find(f => f._id === 'f1');
    expect(fGuardada.bankMovementId).toBe('mov-A');
    expect(fGuardada.depositosAdicionales).toEqual([{ bankMovementId: 'mov-B', montoEfectivo: 40000 }]);
  });
});

describe('identificar() — Depósito en efectivo manda "Num Recibo" vacío + "Numo"/"Aut" invertidos', () => {
  test('DatosAdicionales trae Num Recibo vacío, Numo=folio, Aut=autorización bancaria, CON BancoID', async () => {
    const f1 = formaPago('f1', 'Depósito en efectivo', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    // Depósito en efectivo no tiene claveSAT propia en Kore (se reporta como
    // Efectivo, '01') — se distingue por nombre, igual que el resto del código.
    koreCaja.listarFormasPago.mockResolvedValue([{ id: 'fp-f1', claveSAT: '01', nombre: 'Depósito en efectivo' }]);

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    const [, , , datosAdicionales, fechaRealPagoRaiz] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];
    expect(datosAdicionales).toHaveLength(1);
    // 2026-09-01 (pedido explícito del usuario, SIN CONFIRMAR todavía contra Kore
    // real): Depósito en efectivo también manda BancoID ahora — mismo
    // bancoDefaultPorMovId ya resuelto por movimiento que usa Transferencia,
    // reusado en vez de duplicado (ver collection-request.service.js ~línea 933).
    expect(datosAdicionales[0].BancoID).toBe('banco-bbva');
    // 2026-08-28: confirmado contra Kore real — "Num Recibo" siempre vacío,
    // "Numo" lleva el folio interno (autJuntos) y "Aut" la autorización
    // bancaria (numoJuntos). Semántica INVERTIDA a propósito respecto a
    // Transferencia (ver collection-request.service.js ~línea 935).
    expect(datosAdicionales[0].DatosAdicionales).toEqual([
      { Nombre: 'Num Recibo', Valor: '' },
      { Nombre: 'Numo', Valor: 'F-mov-1' },
      { Nombre: 'Aut', Valor: 'AUT-mov-1' },
    ]);
    // 2026-08-14: fecha_real_pago se manda igual para depósito en efectivo, sin
    // condición de tipo (a diferencia de BancoID/DatosAdicionales).
    expect(datosAdicionales[0].fecha_real_pago).toBe('2026-08-01T10:00:00Z');
    expect(fechaRealPagoRaiz).toBe('2026-08-01T10:00:00Z');
  });
});

describe('identificar() — sin autorización bancaria (OCR no la detectó), se manda "NULL"', () => {
  test('el campo de autorización bancaria trae la leyenda "NULL" en vez de vacío', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1', { numeroAutorizacion: null })]);
    setupHappyKore();

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    const [, , , datosAdicionales] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];
    // 2026-08-31: pedido explícito del usuario — SOLO Solicitudes de Cobro, el
    // cobro manual (cobro-panel.component.ts) no manda el tag en vez de "NULL".
    expect(datosAdicionales[0].DatosAdicionales).toEqual(
      expect.arrayContaining([{ Nombre: 'Aut', Valor: 'F-mov-1' }, { Nombre: 'Numo', Valor: 'NULL' }]),
    );
  });
});

describe('identificar() — Cheque manda "Numo"/"Aut" (su catálogo no tiene "Num Recibo")', () => {
  test('DatosAdicionales trae Numo=folio, Aut=autorización bancaria, CON BancoID', async () => {
    const f1 = formaPago('f1', 'Cheque', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    // Cheque no tiene claveSAT propia distintiva (no es '03') — se distingue
    // por nombre, mismo criterio que Depósito en efectivo.
    koreCaja.listarFormasPago.mockResolvedValue([{ id: 'fp-f1', claveSAT: '02', nombre: 'Cheque' }]);

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    const [, , , datosAdicionales, fechaRealPagoRaiz] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];
    expect(datosAdicionales).toHaveLength(1);
    // 2026-09-01 (pedido explícito del usuario, caso real: solicitud con Cheque +
    // Transferencia en bancos distintos donde Kore devolvía el mismo banco para
    // ambos — SIN CONFIRMAR todavía contra Kore real si acepta BancoID acá):
    // Cheque también manda BancoID ahora, mismo bancoDefaultPorMovId resuelto
    // por movimiento que ya usa Transferencia.
    expect(datosAdicionales[0].BancoID).toBe('banco-bbva');
    // 2026-08-28: confirmado contra Kore real — Cheque no tiene "Num Recibo" en
    // su catálogo ("los campos configurados son: Numo"), manda Numo=folio y
    // Aut=autorización bancaria, mismos 2 campos que Depósito en efectivo.
    expect(datosAdicionales[0].DatosAdicionales).toEqual([
      { Nombre: 'Numo', Valor: 'F-mov-1' },
      { Nombre: 'Aut', Valor: 'AUT-mov-1' },
    ]);
    expect(datosAdicionales[0].fecha_real_pago).toBe('2026-08-01T10:00:00Z');
    expect(fechaRealPagoRaiz).toBe('2026-08-01T10:00:00Z');
  });
});

// 2026-09-01 — caso real reportado por el usuario: solicitud con Cheque
// (depósito en Bancomer) + Transferencia (depósito en Banco Azteca), Kore
// devolvía "BANCOMER" para AMBAS formas de pago. Causa: bancoDefaultPorMovId ya
// se resolvía por movimiento para los 2, pero el payload solo aplicaba
// BancoID a Transferencia — Cheque se quedaba sin mandar nada. Este test
// confirma que, tras el fix, cada forma de pago manda el BancoID de SU PROPIO
// movimiento, nunca el mismo para las 2.
describe('identificar() — Cheque + Transferencia en bancos DISTINTOS: cada uno manda su propio BancoID', () => {
  test('BancoID de Cheque ≠ BancoID de Transferencia cuando los movimientos son de bancos distintos', async () => {
    const f1 = formaPago('f1', 'Cheque', 728.12);
    const f2 = formaPago('f2', 'Transferencia', 55);
    const cr = makeCr({ formasPago: [f1, f2], cxcs: [{ erpId: 'CXC-1', total: 783.12 }], monto: 783.12 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([
      bankMovement('mov-cheque',        { banco: 'BANCOMER' }),
      bankMovement('mov-transferencia', { banco: 'AZTECA' }),
    ]);
    setupHappyKore();
    koreCaja.listarFormasPago.mockResolvedValue([
      { id: 'fp-f1', claveSAT: '02', nombre: 'Cheque' },
      { id: 'fp-f2', claveSAT: '03', nombre: 'Transferencia' },
    ]);
    koreCaja.listarBancos.mockResolvedValue([
      { id: 'banco-bancomer', claveBanco: 'BANCOMER', descripcion: 'BANCOMER' },
      { id: 'banco-azteca',   claveBanco: 'AZTECA',   descripcion: 'BANCO AZTECA' },
    ]);

    await service.identificar(
      'cr-1',
      { asignaciones: [{ formaPagoDocId: 'f1', bankMovementId: 'mov-cheque' }, { formaPagoDocId: 'f2', bankMovementId: 'mov-transferencia' }] },
      { _id: 'user-1', nombre: 'Ana' },
    );

    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    const [, , , datosAdicionales] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];
    const cheque        = datosAdicionales.find(d => d.FormaPagoID === 'fp-f1');
    const transferencia = datosAdicionales.find(d => d.FormaPagoID === 'fp-f2');
    expect(cheque.BancoID).toBe('banco-bancomer');
    expect(transferencia.BancoID).toBe('banco-azteca');
    expect(cheque.BancoID).not.toBe(transferencia.BancoID);
  });
});

describe('identificar() — otra forma de pago (saldo a favor) sin BancoID ni DatosAdicionales', () => {
  test('fecha_real_pago SÍ se manda aunque no haya BancoID ni DatosAdicionales', async () => {
    const f1 = formaPago('f1', 'Saldo a favor', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    // Saldo a favor: ni claveSAT '03' (transferencia), ni "DEPOSITO EFECTIVO" ni
    // "CHEQUE" por nombre — no dispara ni BancoID ni DatosAdicionales.
    koreCaja.listarFormasPago.mockResolvedValue([{ id: 'fp-f1', claveSAT: '99', nombre: 'Saldo a favor' }]);

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    const [, , , datosAdicionales, fechaRealPagoRaiz] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];
    expect(datosAdicionales).toHaveLength(1);
    expect(datosAdicionales[0].BancoID).toBeUndefined();
    expect(datosAdicionales[0].DatosAdicionales).toBeUndefined();
    expect(datosAdicionales[0].fecha_real_pago).toBe('2026-08-01T10:00:00Z');
    expect(fechaRealPagoRaiz).toBe('2026-08-01T10:00:00Z');
  });
});

describe('identificar() — todo-o-nada (spec: rechazo antes de Kore/Mongo)', () => {
  test('1 bancaria de 2 sin asignar -> BadRequestError, NINGÚN Kore/Mongo tocado', async () => {
    // Efectivo fue reemplazado por Cheque (bancaria) para mantener el test del
    // guard "todo-o-nada" — Efectivo (no bancario) es exento y no aplica acá.
    const f1 = formaPago('f1', 'Transferencia', 60000);
    const f2 = formaPago('f2', 'Cheque', 40000);
    const cr = makeCr({ formasPago: [f1, f2], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    setupHappyKore();

    await expect(
      service.identificar('cr-1', { asignaciones: [{ formaPagoDocId: 'f1', bankMovementId: 'mov-A' }] }, { _id: 'user-1' }),
    ).rejects.toThrow(/Faltan 1 de 2/);

    expect(BankMovement.find).not.toHaveBeenCalled();
    expect(koreCaja.obtenerSesionCaja).not.toHaveBeenCalled();
    expect(koreCaja.aplicarSolicitudOperacion).not.toHaveBeenCalled();
    expect(bankService.setErpIds).not.toHaveBeenCalled();
  });
});

describe('identificar() — reconciliación advisory (nunca bloquea)', () => {
  test('abono parcial: identificar() completa OK y devuelve reconciliacion.mensaje con el faltante', async () => {
    const f1 = formaPago('f1', 'Transferencia', 70000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1', { deposito: 70000 })]);
    setupHappyKore();

    const resultado = await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1' });

    expect(cr.status).toBe('identificada'); // NUNCA bloquea
    expect(resultado.reconciliacion.cubreParcial).toBe(true);
    expect(resultado.reconciliacion.mensaje).toBe('cubre $70,000 de $100,000 — quedan $30,000 pendientes');
  });
});

// Bug real 2026-08-24: el filtro de BankMovement.find() usaba `uuidXML: null`
// (= "sin NINGÚN erpLink con folioFiscal"), lo que bloqueaba reutilizar un
// movimiento con un abono parcial previo para agregar OTRO abono parcial
// legítimo contra la MISMA CxC vía una solicitud de cobro distinta. Regla de
// negocio confirmada: un movimiento sigue siendo candidato mientras su
// `status` sea 'no_identificado' o 'reclasificado' — 'identificado'/'otros' lo
// excluyen. Estos tests fijan el filtro real usado (antes no había cobertura
// de este guard en absoluto).
describe('identificar() — guard de disponibilidad del movimiento (status, no uuidXML)', () => {
  test('BankMovement.find() filtra por status no_identificado/reclasificado, nunca por uuidXML', async () => {
    const f1 = formaPago('f1', 'Transferencia', 10000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 220336 }], monto: 10000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    // Movimiento con un erpLink previo (abono parcial de otra solicitud) — uuidXML
    // ya no-nulo en un escenario real, pero eso no debe ser lo que se filtra.
    BankMovement.find.mockResolvedValue([bankMovement('mov-1', {
      uuidXML: 'FOLIO-FISCAL-EXISTENTE',
      erpLinks: [{ erpId: 'CXC-1', saldoPagado: 50000, saldoPagadoTotal: 50000, folioFiscal: 'FOLIO-FISCAL-EXISTENTE' }],
    })]);
    setupHappyKore();

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1' });

    expect(BankMovement.find).toHaveBeenCalledWith({
      _id: { $in: ['mov-1'] },
      status: { $in: ['nuevo', 'no_identificado', 'reclasificado'] },
    });
  });

  test('movimiento excluido por la query (ej. status identificado/otros) -> NotFoundError', async () => {
    const f1 = formaPago('f1', 'Transferencia', 10000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 10000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    // Simula lo que Mongo devolvería para un movimiento con status 'identificado'/'otros':
    // no matchea el filtro, así que el find real ya lo excluye del arreglo.
    BankMovement.find.mockResolvedValue([]);
    setupHappyKore();

    await expect(
      service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1' }),
    ).rejects.toThrow('Movimiento bancario');

    expect(koreCaja.obtenerSesionCaja).not.toHaveBeenCalled();
  });
});

// Caso real folioExterno 260800204 (2026-08-24): tras el fix del guard de status, un
// movimiento con un abono parcial previo ($500, otra solicitud) vuelve a ser candidato
// para un 2do abono ($100) contra la MISMA CxC. Esto solo es correcto si
// buildErpLinksParaCobro (collection-request-erp-links.js, NO mockeado en este archivo —
// corre real) ACUMULA sobre el erpLink existente en vez de reemplazarlo. El guard nuevo
// (test de arriba) prueba que la query ya no bloquea el movimiento; este prueba que, una
// vez adentro, el dato queda bien sumado — la mitad de la regla de negocio que faltaba
// cubrir end-to-end.
describe('identificar() — 2do abono parcial ACUMULA sobre erpLink existente (regla de negocio, caso real folioExterno 260800204)', () => {
  test('buildErpLinksParaCobro suma sobre el erpLink previo de la misma CxC, no lo reemplaza', async () => {
    const f1 = formaPago('f1', 'Depósito en efectivo', 100);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 2203.36 }], monto: 100 });
    CollectionRequest.findById.mockResolvedValue(cr);
    // Movimiento con un erpLink previo de $500 (otra solicitud de cobro, ya autorizada) —
    // status sigue 'no_identificado' (el depósito de $4361.38 no fue cubierto por ese solo
    // abono), así que pasa el guard nuevo y llega a acumular.
    BankMovement.find.mockResolvedValue([bankMovement('mov-1', {
      erpLinks: [{
        erpId: 'CXC-1', saldoActual: 1703.36, saldoPagado: 500, saldoPagadoTotal: 500,
        total: 2203.36, serie: 'A0', folioExterno: '260800204', tipoPago: 'PPD',
        desglosePorFormaPago: [{
          formaPagoId: 'fp-anterior', formaPagoDescripcion: 'DEPOSITO EN EFECTIVO',
          monto: 500, fecha: new Date('2026-08-24T18:40:00Z'),
        }],
      }],
    })]);
    setupHappyKore();
    koreCaja.obtenerCuentasKore.mockResolvedValue([{ id: 'CXC-1', saldoActual: 1703.36, total: 2203.36 }]);
    koreCaja.listarFormasPago.mockResolvedValue([{ id: 'fp-f1', claveSAT: '01', nombre: 'Depósito en efectivo' }]);

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    const erpLinksArg = bankService.setErpIds.mock.calls[0][1];
    const link = erpLinksArg.find(l => l.erpId === 'CXC-1');
    // Acumulado, NO reemplazado: 500 (previo) + 100 (nuevo) = 600.
    expect(link.saldoPagadoTotal).toBe(600);
    expect(link.saldoPagado).toBe(600);
    // El desglose del abono viejo se PRESERVA junto al nuevo — no se pisa.
    expect(link.desglosePorFormaPago).toHaveLength(2);
    expect(link.desglosePorFormaPago[0].monto).toBe(500);
    expect(link.desglosePorFormaPago[1].monto).toBe(100);
    // saldoActual baja solo por el pago NUEVO ($100), sobre el saldoActual fresco de Kore
    // (1703.36), no se recalcula sobre el histórico completo.
    expect(link.saldoActual).toBeCloseTo(1603.36, 2);
  });
});

describe('identificar() — abort post-Kore (D4: inconsistenciaPostKore, NO reintentar)', () => {
  test('Kore acepta pero el 2do setErpIds falla -> marca inconsistenciaPostKore y NO reintenta', async () => {
    const f1 = formaPago('f1', 'Transferencia', 60000);
    const f2 = formaPago('f2', 'Transferencia', 40000);
    const cr = makeCr({ formasPago: [f1, f2], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    CollectionRequest.updateOne = jest.fn().mockResolvedValue({ acknowledged: true });
    BankMovement.find.mockResolvedValue([bankMovement('mov-A'), bankMovement('mov-B')]);
    setupHappyKore();
    bankService.setErpIds
      .mockResolvedValueOnce({ _id: 'mov-A', banco: 'BBVA', erpLinks: [], erpIds: [] })
      .mockRejectedValueOnce(new Error('Mongo write failed mid-transaction'));

    await expect(
      service.identificar(
        'cr-1',
        { asignaciones: [{ formaPagoDocId: 'f1', bankMovementId: 'mov-A' }, { formaPagoDocId: 'f2', bankMovementId: 'mov-B' }] },
        { _id: 'user-1' },
      ),
    ).rejects.toThrow(/NO reintentar/);

    // Kore YA aceptó el cobro antes de que el segundo setErpIds fallara — el
    // punto entero de D4 es que este hecho es irreversible.
    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    expect(CollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: 'cr-1' },
      expect.objectContaining({
        inconsistenciaPostKore: expect.objectContaining({
          movimientosPendientes: ['mov-A', 'mov-B'],
        }),
      }),
    );
    // cr.save() nunca se completa dentro del bloque que abortó.
    expect(cr.save).not.toHaveBeenCalled();
  });

  // Incidente real 2026-08-19: un error de RED (sin `response`, ej. timeout) al
  // llamar aplicarSolicitudOperacion dejaba la CxC cobrada en Kore SIN ningún
  // rastro en Numo — ni inconsistenciaPostKore ni bankMovementId — porque el
  // catch de ese paso solo reconocía KoreCajaError (Kore respondió) y relanzaba
  // cualquier otro error tal cual. Este test cubre el fix: un error de red en
  // ESE paso específico también debe marcar inconsistenciaPostKore.
  test('aplicarSolicitudOperacion falla por error de RED (sin response, no KoreCajaError) -> marca inconsistenciaPostKore igual', async () => {
    const f1 = formaPago('f1', 'Transferencia', 60000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    CollectionRequest.updateOne = jest.fn().mockResolvedValue({ acknowledged: true });
    BankMovement.find.mockResolvedValue([bankMovement('mov-A')]);
    setupHappyKore();
    const errorDeRed = new Error('timeout of 15000ms exceeded');
    errorDeRed.code = 'ECONNABORTED'; // sin `response` — no es instancia de KoreCajaError
    koreCaja.aplicarSolicitudOperacion.mockRejectedValue(errorDeRed);

    await expect(
      service.identificar('cr-1', { bankMovementId: 'mov-A' }, { _id: 'user-1' }),
    ).rejects.toThrow(/no se pudo confirmar si Kore aplicó el cobro/i);

    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    // Nunca se llega a setErpIds/cr.save — el catch corta antes de la transacción.
    expect(bankService.setErpIds).not.toHaveBeenCalled();
    expect(cr.save).not.toHaveBeenCalled();
    expect(CollectionRequest.updateOne).toHaveBeenCalledWith(
      { _id: 'cr-1' },
      expect.objectContaining({
        inconsistenciaPostKore: expect.objectContaining({
          movimientosPendientes: ['mov-A'],
          mensaje: expect.stringContaining('Error de red'),
        }),
      }),
    );
  });
});

// Caso real: un intento anterior de identificar() SÍ llegó a avisar APROBADO
// y a aplicar el cobro (Kore ya en APLICADO), pero falló guardar el resultado
// en Numo (ver describe de arriba, "abort post-Kore") — o el aviso de ESTE
// intento llegó tarde y Kore ya había avanzado. Antes de este fix, un
// reintento chocaba con "no puede cambiar el estatus... con estatus:
// APLICADO" sin que Numo lo reconociera, y quedaba trabado para siempre
// (ver memoria del bug). El fix: reconciliar en vez de reavisar/reaplicar.
describe('identificar() — Kore ya en APLICADO (reintento tras falla post-Kore) — reconciliación', () => {
  test('estatusActualDeErrorKore=APLICADO -> NO reavisa/reaplica, reconcilia el movimiento y marca koreOperacionResult.reconciliado', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    koreCaja.actualizarEstatusSolicitud.mockRejectedValue(
      new KoreCajaError('No puede cambiar el estatus de la solicitud con estatus: APLICADO'),
    );
    koreCaja.estatusActualDeErrorKore.mockReturnValue('APLICADO');

    const resultado = await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    // No se vuelve a resolver banco (paso 5) ni a aplicar el cobro (paso 6) —
    // Kore YA lo aplicó, reaplicar lo duplicaría (acumula sobre saldos existentes).
    expect(koreCaja.listarFormasPago).not.toHaveBeenCalled();
    expect(koreCaja.listarBancos).not.toHaveBeenCalled();
    expect(koreCaja.aplicarSolicitudOperacion).not.toHaveBeenCalled();

    // Igual se reconcilia: el movimiento queda vinculado y la solicitud identificada.
    expect(bankService.setErpIds).toHaveBeenCalledTimes(1);
    expect(cr.status).toBe('identificada');
    expect(cr.cobroAplicado).toBe(true);
    expect(cr.koreOperacionResult).toEqual(expect.objectContaining({ reconciliado: true }));
    expect(resultado.reconciliacion).toBeDefined();
    expect(emitToAll).toHaveBeenCalledWith('collection-request:updated', expect.objectContaining({ _id: 'cr-1' }));
  });

  // ── Caso real 2026-09-19: TRANSFERENCIA + EFECTIVO, 3 comprobantes ──────────
  //    Log real: autJuntos="047669,047662,047668", numoJuntos="307419,306120,308212"
  //    EFECTIVO no tiene depósito bancario — queda sin DatosAdicionales y sin
  //    bankMovementId en Mongo; su fecha_real_pago usa hoy como fallback.

  test('estatusActualDeErrorKore=APROBADO (reintento normal, ya cubierto antes del fix) -> sigue aplicando el cobro, sin reconciliar', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    koreCaja.actualizarEstatusSolicitud.mockRejectedValue(
      new KoreCajaError('No puede cambiar el estatus de la solicitud con estatus: APROBADO'),
    );
    koreCaja.estatusActualDeErrorKore.mockReturnValue('APROBADO');

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    expect(cr.status).toBe('identificada');
    expect(cr.koreOperacionResult).not.toEqual(expect.objectContaining({ reconciliado: true }));
  });
});

// Incidente real 2026-10-07/08: Kore rechaza aplicarSolicitudOperacion porque
// la solicitud tiene registrada (del lado de Kore) una forma de pago —
// típicamente un anticipo — que nunca llegó al registro de Numo (gap en el
// webhook de creación de Kore, no un bug de parseo de Numo). CONFIRMADO contra
// un caso real 2026-10-08: para cuando este error ocurre, Kore YA aceptó el
// aviso APROBADO y no ofrece ninguna forma de revertirlo desde su API — ni
// reintentando Identificar ni con Rechazar. La única vía que desatascó el caso
// real fue una corrección manual directa en la base de datos de Kore. Este
// describe cubre el guard (`esMismatchAnticipo`) que detecta el patrón del
// mensaje de Kore y avisa explícitamente de esa escalación — antes de este
// test, NINGÚN test ejercitaba este catch (el único test con "APROBADO" que
// existía arriba prueba actualizarEstatusSolicitud, una función distinta).
describe('identificar() — mismatch de anticipo (Kore rechaza aplicarSolicitudOperacion, ya quedó en APROBADO sin forma de revertir)', () => {
  test('mensaje de Kore menciona "catálogo de anticipos" -> BadRequestError con la advertencia de escalación', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    koreCaja.aplicarSolicitudOperacion.mockRejectedValue(
      new KoreCajaError('Kore rechazó: no existe ese catálogo de anticipos'),
    );

    await expect(
      service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' }),
    ).rejects.toThrow(/no permite revertir/i);

    // Nunca se llega a la transacción de Mongo — el cobro quedó aprobado en
    // Kore pero sin escritura correspondiente en Numo (escalado a revisión manual).
    expect(bankService.setErpIds).not.toHaveBeenCalled();
    expect(cr.save).not.toHaveBeenCalled();
  });

  test('mensaje de Kore menciona "forma de pago del anticipo" -> misma advertencia de escalación', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    koreCaja.aplicarSolicitudOperacion.mockRejectedValue(
      new KoreCajaError('forma de pago del anticipo no configurada'),
    );

    await expect(
      service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' }),
    ).rejects.toThrow(/no permite revertir/i);
  });

  test('mayúsculas/minúsculas no importan (regex con flag /i)', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    koreCaja.aplicarSolicitudOperacion.mockRejectedValue(
      new KoreCajaError('FORMA DE PAGO DEL ANTICIPO no configurada'),
    );

    await expect(
      service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' }),
    ).rejects.toThrow(/no permite revertir/i);
  });

  test('mismatch de anticipo NUNCA marca inconsistenciaPostKore (a diferencia del error de red) -> confirma que toma la rama KoreCajaError, no la de red', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    CollectionRequest.updateOne = jest.fn().mockResolvedValue({ acknowledged: true });
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    koreCaja.aplicarSolicitudOperacion.mockRejectedValue(
      new KoreCajaError('forma de pago identificable no encontrada'),
    );

    await expect(
      service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' }),
    ).rejects.toThrow(/no permite revertir/i);

    expect(CollectionRequest.updateOne).not.toHaveBeenCalled();
  });

  test('KoreCajaError cuyo mensaje NO matchea ninguna de las 3 frases -> BadRequestError genérico, SIN la advertencia de escalación', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({ formasPago: [f1], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    koreCaja.aplicarSolicitudOperacion.mockRejectedValue(
      new KoreCajaError('Datos adicionales inválidos'),
    );

    const promesa = service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    await expect(promesa).rejects.toThrow(/Kore rechazó el cobro: Datos adicionales inválidos/);
    await expect(promesa).rejects.not.toThrow(/no permite revertir/i);
  });
});

// ══════════════════════════════════════════════════════════════════════════════
// TRANSFERENCIA + EFECTIVO — caso real 2026-09-19
//   Solicitud con 2 formas de pago: TRANSFERENCIA (bancaria, 3 depósitos) y
//   EFECTIVO (no bancaria, sin depósito). Kore exige 3 "Aut" values separados
//   por coma; EFECTIVO solo necesita FormaPagoID + fecha_real_pago.
// ══════════════════════════════════════════════════════════════════════════════
describe('identificar() — TRANSFERENCIA + EFECTIVO (3 depósitos, 0 para efectivo)', () => {
  // Helper local: Kore catalog tiene TRANSFERENCIA como claveSAT='03' y EFECTIVO como '01'
  function setupKoreTransferenciaEfectivo() {
    koreCaja.obtenerSesionCaja.mockResolvedValue({ sesionId: 'ses-1', koreToken: 'tok-1' });
    koreCaja.obtenerCuentasKore.mockResolvedValue([{ id: 'CXC-1', saldoActual: 115774, total: 115774 }]);
    koreCaja.obtenerTokenKore.mockResolvedValue('tok-revisor');
    koreCaja.actualizarEstatusSolicitud.mockResolvedValue({ ok: true });
    // fp-trans = TRANSFERENCIA (claveSAT '03'), fp-efec = EFECTIVO (claveSAT '01')
    koreCaja.listarFormasPago.mockResolvedValue([
      { id: 'fp-trans', claveSAT: '03', nombre: 'Transferencia' },
      { id: 'fp-efec',  claveSAT: '01', nombre: 'Efectivo'      },
    ]);
    koreCaja.listarBancos.mockResolvedValue([{ id: 'banco-banamex', claveBanco: 'Banamex', descripcion: 'Banamex' }]);
    koreCaja.aplicarSolicitudOperacion.mockResolvedValue({ ok: true, folio: 'KORE-OK' });
    erpRoutes._rangoDesdeFollo.mockReturnValue(null);
    bankService.setErpIds.mockImplementation(async (id, erpLinks) => ({
      _id: id, banco: 'Banamex', erpLinks, erpIds: erpLinks.map(l => l.erpId), status: 'identificado',
    }));
  }

  test('3 "Aut" separados por coma para TRANSFERENCIA; EFECTIVO sin DatosAdicionales ni BancoID', async () => {
    const fTrans = formaPago('f-trans', 'Transferencia', 100000, { formaPagoId: 'fp-trans' });
    const fEfec  = formaPago('f-efec',  'Efectivo',      15774,  { formaPagoId: 'fp-efec'  });
    const cr = makeCr({ formasPago: [fTrans, fEfec], cxcs: [{ erpId: 'CXC-1', total: 115774 }], monto: 115774 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([
      bankMovement('mov-0', { folio: '047669', numeroAutorizacion: '307419', deposito: 47669, fecha: new Date('2026-09-19T00:00:00.000Z') }),
      bankMovement('mov-1', { folio: '047662', numeroAutorizacion: '306120', deposito: 36620, fecha: new Date('2026-09-19T00:00:00.000Z') }),
      bankMovement('mov-2', { folio: '047668', numeroAutorizacion: '308212', deposito: 15711, fecha: new Date('2026-09-19T00:00:00.000Z') }),
    ]);
    setupKoreTransferenciaEfectivo();

    // 3 slots para TRANSFERENCIA (::0, ::1, ::2); EFECTIVO sin asignación.
    await service.identificar('cr-1', {
      asignaciones: [
        { formaPagoDocId: 'f-trans', bankMovementId: 'mov-0' },
        { formaPagoDocId: 'f-trans', bankMovementId: 'mov-1' },
        { formaPagoDocId: 'f-trans', bankMovementId: 'mov-2' },
      ],
    }, { _id: 'user-1', nombre: 'Ana' });

    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    const [, , , datosAdicionales, fechaRealPagoRaiz] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];

    // TRANSFERENCIA: Aut y Numo concatenados con coma (3 valores cada uno)
    const trans = datosAdicionales.find(d => d.FormaPagoID === 'fp-trans');
    expect(trans.BancoID).toBe('banco-banamex');
    expect(trans.DatosAdicionales).toEqual(expect.arrayContaining([
      { Nombre: 'Aut',  Valor: '047669,047662,047668' },
      { Nombre: 'Numo', Valor: '307419,306120,308212' },
    ]));
    expect(trans.fecha_real_pago).toBe('2026-09-19T10:00:00Z');

    // EFECTIVO: sin BancoID, sin DatosAdicionales, fecha_real_pago present (hoy)
    const efec = datosAdicionales.find(d => d.FormaPagoID === 'fp-efec');
    expect(efec.BancoID).toBeUndefined();
    expect(efec.DatosAdicionales).toBeUndefined();
    expect(efec.fecha_real_pago).toBeDefined(); // fallback = hoy

    // Raíz: fecha del primer movimiento de TRANSFERENCIA
    expect(fechaRealPagoRaiz).toBe('2026-09-19T10:00:00Z');

    // Persistencia: TRANSFERENCIA guarda mov-0 como principal, EFECTIVO queda null
    expect(cr.formasPago.find(f => f._id === 'f-trans').bankMovementId).toBe('mov-0');
    expect(cr.formasPago.find(f => f._id === 'f-efec').bankMovementId).toBeNull();

    // 3 setErpIds — uno por cada movimiento de TRANSFERENCIA
    expect(bankService.setErpIds).toHaveBeenCalledTimes(3);
    expect(bankService.setErpIds.mock.calls.map(c => c[0]).sort()).toEqual(['mov-0', 'mov-1', 'mov-2']);

    expect(cr.status).toBe('identificada');
  });

  test('EFECTIVO sin movimiento asignado NO lanza — guard exime formas no bancarias', async () => {
    const fTrans = formaPago('f-trans', 'Transferencia', 80000, { formaPagoId: 'fp-trans' });
    const fEfec  = formaPago('f-efec',  'Efectivo',      20000, { formaPagoId: 'fp-efec'  });
    const cr = makeCr({ formasPago: [fTrans, fEfec], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-A')]);
    setupKoreTransferenciaEfectivo();

    // Solo TRANSFERENCIA asignada; EFECTIVO sin asignación → NO debe lanzar
    await expect(
      service.identificar('cr-1', { asignaciones: [{ formaPagoDocId: 'f-trans', bankMovementId: 'mov-A' }] }, { _id: 'user-1' }),
    ).resolves.toBeDefined();

    expect(cr.status).toBe('identificada');
    expect(BankMovement.find).toHaveBeenCalledTimes(1);
    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
  });

  test('TRANSFERENCIA sin movimiento + EFECTIVO sin movimiento → lanza por TRANSFERENCIA bancaria', async () => {
    const fTrans = formaPago('f-trans', 'Transferencia', 80000, { formaPagoId: 'fp-trans' });
    const fEfec  = formaPago('f-efec',  'Efectivo',      20000, { formaPagoId: 'fp-efec'  });
    const cr = makeCr({ formasPago: [fTrans, fEfec], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    setupKoreTransferenciaEfectivo();

    await expect(
      service.identificar('cr-1', { asignaciones: [] }, { _id: 'user-1' }),
    ).rejects.toThrow(/Faltan 1 de 2.*Transferencia/);

    // Nada tocado antes del guard
    expect(BankMovement.find).not.toHaveBeenCalled();
    expect(koreCaja.obtenerSesionCaja).not.toHaveBeenCalled();
  });

  test('EFECTIVO solo (sin depósito): bankMovementId persiste null, fecha_real_pago usa hoy como fallback', async () => {
    // Caso extremo: la solicitud es 100% efectivo, sin ningún depósito bancario.
    const fEfec = formaPago('f-efec', 'Efectivo', 50000, { formaPagoId: 'fp-efec' });
    const cr = makeCr({ formasPago: [fEfec], cxcs: [{ erpId: 'CXC-1', total: 50000 }], monto: 50000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    // BankMovement.find nunca se llamará (movIds vacío)
    BankMovement.find.mockResolvedValue([]);
    setupKoreTransferenciaEfectivo();
    // Solo EFECTIVO en catálogo Kore
    koreCaja.listarFormasPago.mockResolvedValue([{ id: 'fp-efec', claveSAT: '01', nombre: 'Efectivo' }]);

    await service.identificar('cr-1', { asignaciones: [] }, { _id: 'user-1' });

    expect(koreCaja.aplicarSolicitudOperacion).toHaveBeenCalledTimes(1);
    const [, , , datosAdicionales, fechaRealPagoRaiz] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];

    expect(datosAdicionales).toHaveLength(1);
    expect(datosAdicionales[0].FormaPagoID).toBe('fp-efec');
    expect(datosAdicionales[0].BancoID).toBeUndefined();
    expect(datosAdicionales[0].DatosAdicionales).toBeUndefined();
    expect(datosAdicionales[0].fecha_real_pago).toBeDefined(); // hoy

    // fechaRealPagoRaiz también usa el fallback (movsOrdenados[0] = undefined)
    // — el servicio llama _fechaRealPagoKore(movsOrdenados[0].fecha) con
    // movsOrdenados = [] en este caso extremo, lo que lanza TypeError. Este test
    // confirma que no llegamos a ese punto porque BankMovement.find([]) no falla.
    expect(fechaRealPagoRaiz).toBeDefined();

    expect(cr.formasPago[0].bankMovementId).toBeNull();
    expect(cr.status).toBe('identificada');
  });

  test('TRANSFERENCIA con 2 depósitos + EFECTIVO: autJuntos tiene exactamente 2 folios, EFECTIVO sin DatosAdicionales', async () => {
    const fTrans = formaPago('f-trans', 'Transferencia', 60000, { formaPagoId: 'fp-trans' });
    const fEfec  = formaPago('f-efec',  'Efectivo',      40000, { formaPagoId: 'fp-efec'  });
    const cr = makeCr({ formasPago: [fTrans, fEfec], cxcs: [{ erpId: 'CXC-1', total: 100000 }], monto: 100000 });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([
      bankMovement('mov-A', { folio: 'F-A', numeroAutorizacion: 'N-A' }),
      bankMovement('mov-B', { folio: 'F-B', numeroAutorizacion: 'N-B' }),
    ]);
    setupKoreTransferenciaEfectivo();

    await service.identificar('cr-1', {
      asignaciones: [
        { formaPagoDocId: 'f-trans', bankMovementId: 'mov-A' },
        { formaPagoDocId: 'f-trans', bankMovementId: 'mov-B' },
      ],
    }, { _id: 'user-1' });

    const [, , , datosAdicionales] = koreCaja.aplicarSolicitudOperacion.mock.calls[0];
    const trans = datosAdicionales.find(d => d.FormaPagoID === 'fp-trans');
    expect(trans.DatosAdicionales.find(d => d.Nombre === 'Aut').Valor).toBe('F-A,F-B');
    expect(trans.DatosAdicionales.find(d => d.Nombre === 'Numo').Valor).toBe('N-A,N-B');

    const efec = datosAdicionales.find(d => d.FormaPagoID === 'fp-efec');
    expect(efec.DatosAdicionales).toBeUndefined();

    // 2 setErpIds solo para TRANSFERENCIA; EFECTIVO no genera setErpIds
    expect(bankService.setErpIds).toHaveBeenCalledTimes(2);
    expect(bankService.setErpIds.mock.calls.map(c => c[0]).sort()).toEqual(['mov-A', 'mov-B']);
  });
});

// ══════════════════════════════════════════════════════════════════════════════
// Gancho de acumulación de puntos de Lealtad (2026-10-27, ACTIVO desde 2026-11-06)
// — reusa procesarVentaKore() del webhook de Lealtad TAL CUAL, después del commit
// del paso 7, adaptado al contrato `abonos[]` (1 CxC = 1 abono, sin `puntosAbonados`
// — Numo lo calcula con el % real del nivel). Mockeado como módulo completo
// (jest.mock arriba) — acá solo se verifica QUE se llame (o no) con el payload
// correcto y cómo se maneja su respuesta/error, nunca la lógica interna del webhook
// (eso ya lo prueba loyalty-kore-venta.service.test.js).
// ══════════════════════════════════════════════════════════════════════════════
describe('identificar() — gancho de acumulación de puntos de Lealtad', () => {
  beforeEach(() => {
    logger.warn = jest.fn();
  });

  test('cr.telefono ausente -> procesarVentaKore NUNCA se llama', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({
      formasPago: [f1],
      cxcs: [{ erpId: 'CXC-1', total: 100000, serie: 'A0', folioExterno: '123', subtotal: 86206.90 }],
      monto: 100000,
    });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(procesarVentaKore).not.toHaveBeenCalled();
  });

  test('Modo 1 (1 CxC) con serie/folioExterno/subtotal y telefono -> procesarVentaKore se llama UNA vez con el payload correcto', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({
      formasPago: [f1],
      cxcs: [{ erpId: 'CXC-1', total: 100000, serie: 'A0', folioExterno: '123456', subtotal: 86206.90, tipoPago: 'PUE' }],
      monto: 100000,
      telefono: '5512345678',
    });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    procesarVentaKore.mockResolvedValue({ serieFolio: 'A0-123456', status: 'aplicado' });

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(procesarVentaKore).toHaveBeenCalledTimes(1);
    expect(procesarVentaKore).toHaveBeenCalledWith(expect.objectContaining({
      telefono: '5512345678',
      serieFolio: 'A0-123456',
      conceptoId: 'concepto-1',
      metodoPago: 'PUE',
      abonos: [expect.objectContaining({
        idAbono: 'A0-123456',
        formasPago: [{ formaPagoId: 'fp-f1', importe: 100000 }],
        subtotal: 86206.90,
        total: 100000,
        usuarioAplicaId: 'user-1',
      })],
    }));
    // `usuarioAplicaNombre` (eliminado del contrato) nunca debe viajar. `puntosAbonados`
    // (2026-11-06): esta CxC no trajo pre-cálculo de Kore al crearse -> undefined, deja
    // el fallback genérico de loyalty-kore-venta.service.js.
    const abonoEnviado = procesarVentaKore.mock.calls[0][0].abonos[0];
    expect(abonoEnviado).not.toHaveProperty('usuarioAplicaNombre');
    expect(abonoEnviado.puntosAbonados).toBeUndefined();
  });

  test('CxC con puntosAbonados pre-calculado por Kore (guardado en create()) -> se pasa TAL CUAL al abono, sin recalcular', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({
      formasPago: [f1],
      cxcs: [{
        erpId: 'CXC-1', total: 100000, serie: 'A0', folioExterno: '123456',
        subtotal: 86206.90, tipoPago: 'PUE', puntosAbonados: 8.69,
      }],
      monto: 100000,
      telefono: '5512345678',
    });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    procesarVentaKore.mockResolvedValue({ serieFolio: 'A0-123456', status: 'aplicado' });

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    const abonoEnviado = procesarVentaKore.mock.calls[0][0].abonos[0];
    expect(abonoEnviado.puntosAbonados).toBe(8.69);
  });

  test('Modo 2 (2 CxC, 1 forma de pago global) -> procesarVentaKore se llama DOS veces, una por CxC, cada una con su propio serieFolio/total/formasPago prorrateado', async () => {
    const f1 = formaPago('f1', 'Transferencia', 150000);
    const cr = makeCr({
      formasPago: [f1],
      cxcs: [
        { erpId: 'CXC-1', total: 100000, serie: 'A0', folioExterno: '111', subtotal: 86206.90, tipoPago: 'PUE', montoAsignado: 100000 },
        { erpId: 'CXC-2', total: 50000, serie: 'A0', folioExterno: '222', subtotal: 43103.45, tipoPago: 'PUE', montoAsignado: 50000 },
      ],
      monto: 150000,
      telefono: '5512345678',
    });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    procesarVentaKore.mockResolvedValue({ serieFolio: 'A0-x', status: 'aplicado' });

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(procesarVentaKore).toHaveBeenCalledTimes(2);
    expect(procesarVentaKore).toHaveBeenNthCalledWith(1, expect.objectContaining({
      serieFolio: 'A0-111',
      abonos: [expect.objectContaining({
        idAbono: 'A0-111', total: 100000, formasPago: [{ formaPagoId: 'fp-f1', importe: 100000 }], subtotal: 86206.90,
      })],
    }));
    expect(procesarVentaKore).toHaveBeenNthCalledWith(2, expect.objectContaining({
      serieFolio: 'A0-222',
      abonos: [expect.objectContaining({
        idAbono: 'A0-222', total: 50000, formasPago: [{ formaPagoId: 'fp-f1', importe: 50000 }], subtotal: 43103.45,
      })],
    }));
  });

  test('una CxC sin serie (o sin folioExterno/subtotal) se omite del loop, las demas CxC validas de Modo 2 si se procesan', async () => {
    const f1 = formaPago('f1', 'Transferencia', 150000);
    const cr = makeCr({
      formasPago: [f1],
      cxcs: [
        { erpId: 'CXC-1', total: 100000, serie: null, folioExterno: '111', subtotal: 86206.90, tipoPago: 'PUE', montoAsignado: 100000 },
        { erpId: 'CXC-2', total: 50000, serie: 'A0', folioExterno: '222', subtotal: 43103.45, tipoPago: 'PUE', montoAsignado: 50000 },
      ],
      monto: 150000,
      telefono: '5512345678',
    });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    procesarVentaKore.mockResolvedValue({ serieFolio: 'A0-222', status: 'aplicado' });

    await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(procesarVentaKore).toHaveBeenCalledTimes(1);
    expect(procesarVentaKore).toHaveBeenCalledWith(expect.objectContaining({ serieFolio: 'A0-222' }));
  });

  test('procesarVentaKore rechaza con 404 (cliente sin tarjeta) -> NO loguea warning, y en Modo 2 corta el loop', async () => {
    const f1 = formaPago('f1', 'Transferencia', 150000);
    const cr = makeCr({
      formasPago: [f1],
      cxcs: [
        { erpId: 'CXC-1', total: 100000, serie: 'A0', folioExterno: '111', subtotal: 86206.90, tipoPago: 'PUE', montoAsignado: 100000 },
        { erpId: 'CXC-2', total: 50000, serie: 'A0', folioExterno: '222', subtotal: 43103.45, tipoPago: 'PUE', montoAsignado: 50000 },
      ],
      monto: 150000,
      telefono: '5512345678',
    });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    const notFound = new Error('Tarjeta de Lealtad no encontrada');
    notFound.statusCode = 404;
    procesarVentaKore.mockRejectedValue(notFound);

    const resultado = await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(procesarVentaKore).toHaveBeenCalledTimes(1);
    expect(logger.warn).not.toHaveBeenCalled();
    expect(resultado.status).toBe('identificada');
  });

  test('procesarVentaKore rechaza con un error que NO es 404 -> loguea warning, pero identificar() sigue devolviendo exito', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({
      formasPago: [f1],
      cxcs: [{ erpId: 'CXC-1', total: 100000, serie: 'A0', folioExterno: '123456', subtotal: 86206.90, tipoPago: 'PUE' }],
      monto: 100000,
      telefono: '5512345678',
    });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    const conceptoDesconocido = new Error('Concepto desconocido en Numo: xyz');
    conceptoDesconocido.statusCode = 422;
    procesarVentaKore.mockRejectedValue(conceptoDesconocido);

    const resultado = await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(logger.warn).toHaveBeenCalledTimes(1);
    expect(logger.warn.mock.calls[0][0]).toMatch(/Concepto desconocido en Numo/);
    expect(resultado.status).toBe('identificada');
  });

  test('procesarVentaKore resuelve con el abono fallido (sin throw, contrato abonos[] aisla el error) -> loguea warning, pero identificar() sigue devolviendo exito', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({
      formasPago: [f1],
      cxcs: [{ erpId: 'CXC-1', total: 100000, serie: 'A0', folioExterno: '123456', subtotal: 86206.90, tipoPago: 'PUE' }],
      monto: 100000,
      telefono: '5512345678',
    });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    // Con el contrato `abonos[]` (2026-11-06), un error de negocio del abono (tarjeta
    // inactiva, saldo insuficiente, etc.) ya NO lanza — queda aislado en `abonos[0]`.
    procesarVentaKore.mockResolvedValue({
      serieFolio: 'A0-123456',
      status: 'fallido',
      abonos: [{
        idAbono: 'A0-123456', success: false, statusCode: 400,
        error: 'La tarjeta está inactiva, no se puede acumular puntos (abono "A0-123456").',
      }],
    });

    const resultado = await service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(logger.warn).toHaveBeenCalledTimes(1);
    expect(logger.warn.mock.calls[0][0]).toMatch(/tarjeta está inactiva/);
    expect(resultado.status).toBe('identificada');
  });

  test('si el commit del paso 7 falla, el gancho de Lealtad NUNCA se llega a ejecutar', async () => {
    const f1 = formaPago('f1', 'Transferencia', 100000);
    const cr = makeCr({
      formasPago: [f1],
      cxcs: [{ erpId: 'CXC-1', total: 100000, serie: 'A0', folioExterno: '123456', subtotal: 86206.90, tipoPago: 'PUE' }],
      monto: 100000,
      telefono: '5512345678',
    });
    CollectionRequest.findById.mockResolvedValue(cr);
    BankMovement.find.mockResolvedValue([bankMovement('mov-1')]);
    setupHappyKore();
    conTransaccion.mockRejectedValue(new Error('Mongo no disponible'));

    await expect(
      service.identificar('cr-1', { bankMovementId: 'mov-1' }, { _id: 'user-1', nombre: 'Ana' }),
    ).rejects.toThrow(/no se pudo guardar en Numo/);

    expect(procesarVentaKore).not.toHaveBeenCalled();
  });
});
