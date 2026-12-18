'use strict';

// erp.routes.test.js — _aporteConRatchet(): función NUEVA (fix 2026-08-06, folio 032686).
// Un depósito bancario ya identificado por un humano NUNCA debe bajar su aporte en una
// corrida posterior de "Recalcular saldo ERP", sin importar la causa (RET/CAC/DEV,
// retención, cancelación, devolución) — solo sube si Kore trae un monto MAYOR atribuible a
// este movimiento. Requerir el router real no pega a Mongo/Kore — los modelos solo
// declaran esquemas y las llamadas HTTP viven dentro de handlers, nunca a nivel de módulo.
//
// Tests de la ruta GET /cuentas-pendientes — 2026-08-07: se mockean auth.real
// (authenticate/permit) para controlar el permiso del usuario de prueba vía headers,
// y rbac-store (chequeo inline de banks:erp:anticipos que NO pasa por permit()) —
// mismo criterio de "mockear los límites de I/O" que ya usa
// collection-request.identificar.test.js en este mismo repo.
jest.mock('../../shared/middleware/auth.real', () => ({
  authenticate: (req, _res, next) => {
    req.user = {
      _id:  'user-test',
      role: 'test-role',
      extraPermissions: [],
    };
    next();
  },
  permit: (...perms) => (req, res, next) => {
    const granted = JSON.parse(req.headers['x-test-permissions'] || '[]');
    const ok = perms.every(p => granted.includes(p));
    if (!ok) {
      return res.status(403).json({ error: 'Permisos insuficientes para esta acción.', required: perms });
    }
    next();
  },
  // permitAny — OR en vez de AND (addendum PR2, permitAny compartido): GET /cuenta-por-serie-folio
  // la usa para aceptar banks:cfdi:read O collections:shopify:write O collections:shopify:confirm.
  // Mismo header x-test-permissions que permit() arriba, para no cambiar el estilo de este archivo.
  permitAny: (...perms) => (req, res, next) => {
    const granted = JSON.parse(req.headers['x-test-permissions'] || '[]');
    const ok = perms.some(p => granted.includes(p));
    if (!ok) {
      return res.status(403).json({ error: 'Permisos insuficientes para esta acción.', required: perms });
    }
    next();
  },
}));

jest.mock('../../../shared/services/rbac-store', () => ({
  hasPermission:     jest.fn(),
  hasAllPermissions:  jest.fn(),
  invalidate:         jest.fn(),
  getPermissions:     jest.fn(),
  roleExists:         jest.fn(),
}));

jest.mock('./kore-caja.service', () => ({
  KoreCajaError:          class KoreCajaError extends Error {},
  koreTokenCache:         new Map(),
  // obtenerCajaBaseUrl reemplaza al viejo export KORE_CAJA_BASE_URL (ahora viene de
  // Configuraciones Globales, sección `kore`) — ningún test de este archivo ejercita
  // las rutas que la usan (/cobros/conceptos, /cobros/anticipos/*), se deja igual mockeada
  // por completitud del mock del módulo.
  obtenerCajaBaseUrl:     jest.fn().mockResolvedValue('http://kore.test'),
  obtenerSesionCaja:      jest.fn(),
  obtenerCuentasKore:     jest.fn(),
  aplicarCobroOperacion:  jest.fn(),
  aplicarCobroOperacionMultiple: jest.fn(),
  listarBancos:           jest.fn(),
  listarFormasPago:       jest.fn(),
  buscarTransferenciasCajas: jest.fn(),
}));

// erp-sync.service (sincronizarCuentasPendientes) — límite de I/O real de
// GET /cuenta-por-serie-folio (2026-08-07, segunda parte del buscador de CFDI). Los tests
// preexistentes de este archivo nunca lo necesitaron porque solo cubrían el 403 de
// permisos, que corta ANTES de llegar a esta llamada.
jest.mock('./erp-sync.service', () => ({
  sincronizarCuentasPendientes: jest.fn(),
}));

// CFDI (dominio visor) — límite de I/O real del fallback nuevo de GET /cuenta-por-serie-folio
// (2026-08-10: factura liquidada al 100%, Kore la excluye de /cuentas-pendientes sin importar
// el rango de fecha). Mismo patrón de mock ya usado en bank.routes.test.js para /cfdis/buscar.
jest.mock('../../../visor/models/CFDI', () => ({
  findOne: jest.fn(() => ({
    lean: jest.fn(),
  })),
}));

// Fase D (bandeja + confirmar transferencias de caja) — límite de I/O real de las 2 rutas
// nuevas. caja-transferencia-match/confirm.service tienen sus propios tests unitarios
// (caja-transferencia-match.service.test.js / caja-transferencia-confirm.service.test.js);
// acá solo se cubre el cableado HTTP (params, permisos, códigos de respuesta).
jest.mock('./CajaTransferencia.model');
// BankMovement (dominio banks) — límite de I/O real de GET /cxc-abonos (conciliacion-manual-
// cxc-tags-identidad, PR2, Phase 3): necesita leer numeroAutorizacion/folio/deposito/retiro/
// erpLinks del movimiento para el matching por tag y el premarcado de abonosSeleccionadosKore.
// Auto-mock (mismo criterio que CajaTransferencia.model/NetpayMatch.model abajo) — ningún
// otro test de este archivo toca BankMovement, así que no hay riesgo de romper nada existente.
jest.mock('../banks/BankMovement.model');
jest.mock('./caja-transferencia-match.service', () => ({ buscarCandidatosBatch: jest.fn() }));
jest.mock('./caja-transferencia-confirm.service', () => ({ confirmarMatch: jest.fn() }));
jest.mock('./caja-transferencia-descartar-manual.service', () => ({ descartarManual: jest.fn() }));
jest.mock('./caja-transferencia-sync.service', () => ({ sincronizarTransferenciasCajasManual: jest.fn(), init: jest.fn() }));
// ficha-efectivo-transferencia (2026-12-17, roadmap avisado por el usuario): reemplazo de
// transferencias-cajas — mismo criterio de mock, servicios propios con sus propios tests
// unitarios, acá solo se cubre el cableado HTTP.
jest.mock('./FichaEfectivoMatch.model');
jest.mock('./ficha-efectivo-transferencia-sync.service', () => ({ sincronizarPendientes: jest.fn() }));
jest.mock('./ficha-efectivo-transferencia-match.service', () => ({ buscarCandidatosBatch: jest.fn() }));
jest.mock('./ficha-efectivo-transferencia-confirm.service', () => ({ confirmarMatch: jest.fn() }));
jest.mock('./ficha-efectivo-transferencia-descartar-manual.service', () => ({ descartarManual: jest.fn() }));
jest.mock('./netpay-transacciones.service', () => ({ consultarTransaccionesNetpay: jest.fn() }));

// Netpay: carga manual del reporte (Implementación 1) — límite de I/O real de las nuevas
// rutas. netpay-reporte.service tiene sus propios tests unitarios
// (netpay-reporte.service.test.js); acá solo se cubre el cableado HTTP (multer, permisos,
// params, códigos de respuesta) — mismo criterio que caja-transferencia-confirm.service
// arriba. netpay-matching-v2 (Fase 3, route wiring): confirmarReporte/descartarReporte
// fueron ELIMINADOS (dead code v1, ver netpay-reporte.service.js) — reemplazados por
// evaluarReporte/resolverReporte/rechazarReporte/eliminarReporte/restaurarReporte.
jest.mock('./netpay-reporte.service', () => ({
  cargarReporte:                    jest.fn(),
  iniciarCargaReporteJob:           jest.fn(),
  obtenerEstadoJobCarga:            jest.fn(),
  listar:                           jest.fn(),
  obtenerUltimaCarga:               jest.fn(),
  obtenerDetalle:                   jest.fn(),
  obtenerPorMovimiento:             jest.fn(),
  buscarCandidatos:                 jest.fn(),
  evaluarReporte:                   jest.fn(),
  resolverReporte:                  jest.fn(),
  rechazarReporte:                  jest.fn(),
  eliminarReporte:                  jest.fn(),
  restaurarReporte:                 jest.fn(),
  consultarFolioKore:               jest.fn(),
  consultarFoliosPendientes:        jest.fn(),
  consultarFoliosPendientesDeLote:  jest.fn(),
  obtenerReportesPorIds:            jest.fn(),
}));
jest.mock('./netpay-reporte-export.service', () => ({
  generarExcelReporteNetpay: jest.fn(), generarExcelReportesNetpay: jest.fn(),
}));
// netpay-comisiones (pedido explícito del usuario, 2026-10-07): detectar variación de tasa de
// comisión por almacén — límite de I/O real de la ruta, la agregación en sí no se testea acá
// (netpay-comision.service.test.js).
jest.mock('./netpay-comision.service', () => ({ obtenerVariacionComisiones: jest.fn() }));

// Shopify: conciliación de payouts (PR2) — límite de I/O real de las nuevas rutas.
// shopify-reporte.service tiene sus propios tests unitarios (shopify-reporte.service.test.js);
// acá solo se cubre el cableado HTTP (multer .csv, permisos, params, códigos de respuesta) —
// mismo criterio que netpay-reporte.service arriba. init() de shopify-reporte-revert.service
// se mockea (registra un hook en bank.service.js, sin I/O real que probar acá).
jest.mock('./shopify-reporte.service', () => ({
  cargarReporte:      jest.fn(),
  listar:             jest.fn(),
  obtenerDetalle:     jest.fn(),
  buscarCandidatos:   jest.fn(),
  evaluarReporte:     jest.fn(),
  resolverReporte:    jest.fn(),
  rechazarReporte:    jest.fn(),
  eliminarReporte:    jest.fn(),
  restaurarReporte:   jest.fn(),
}));
jest.mock('./shopify-reporte-revert.service', () => ({ init: jest.fn() }));

// netpay-matching-v2 (Fase 3, route wiring): GET /netpay/bandeja pasa a leer directamente
// los buckets YA persistidos (NetpayMatch) — ya no llama a Kore en vivo (design.md API
// table: "Modified: reads persisted buckets only, no call to Kore"). Mismo criterio de mock
// que CajaTransferencia.model arriba (find().sort().lean()).
jest.mock('./NetpayMatch.model');
// netpay-evaluacion.service / netpay-resolver.service — límite de I/O real de las rutas
// nuevas de la bandeja (evaluar/resolver/rechazar/candidatos); ambos tienen sus propios
// tests unitarios (netpay-evaluacion.service.test.js / netpay-resolver.service.test.js).
jest.mock('./netpay-evaluacion.service', () => ({ evaluarRango: jest.fn() }));
jest.mock('./netpay-resolver.service', () => ({ resolver: jest.fn(), rechazar: jest.fn(), candidatos: jest.fn() }));

// global-config.service — límite de I/O real de refrescarTagsIdentidad() (conciliacion-
// manual-cxc-tags-identidad, PR1): ningún test de este archivo necesita tocar
// Postgres/pgcrypto, solo controlar qué devuelve getValue('bancos', 'TAGS_IDENTIDAD_*').
jest.mock('../../../shared/services/global-config.service', () => ({
  getValue: jest.fn(),
}));

const express      = require('express');
const request      = require('supertest');
const router       = require('./erp.routes');
const rbacStore    = require('../../../shared/services/rbac-store');
const koreCaja     = require('./kore-caja.service');
const { sincronizarCuentasPendientes } = require('./erp-sync.service');
const CFDI         = require('../../../visor/models/CFDI');
const CajaTransferencia = require('./CajaTransferencia.model');
const BankMovement = require('../banks/BankMovement.model');
const { buscarCandidatosBatch } = require('./caja-transferencia-match.service');
const { confirmarMatch }   = require('./caja-transferencia-confirm.service');
const { descartarManual }  = require('./caja-transferencia-descartar-manual.service');
const { sincronizarTransferenciasCajasManual } = require('./caja-transferencia-sync.service');
const FichaEfectivoMatch = require('./FichaEfectivoMatch.model');
const { sincronizarPendientes: sincronizarFichaEfectivoTransferencias } = require('./ficha-efectivo-transferencia-sync.service');
const { buscarCandidatosBatch: buscarCandidatosFichaEfectivoTransferencias } = require('./ficha-efectivo-transferencia-match.service');
const { confirmarMatch: confirmarMatchFichaEfectivoTransferencia } = require('./ficha-efectivo-transferencia-confirm.service');
const { descartarManual: descartarManualFichaEfectivoTransferencia } = require('./ficha-efectivo-transferencia-descartar-manual.service');
const { consultarTransaccionesNetpay } = require('./netpay-transacciones.service');
const {
  cargarReporte, iniciarCargaReporteJob, obtenerEstadoJobCarga,
  listar: listarNetpayReportes, obtenerUltimaCarga: obtenerUltimaCargaNetpayReporte,
  obtenerDetalle: obtenerDetalleNetpayReporte,
  obtenerPorMovimiento: obtenerNetpayReportePorMovimiento,
  buscarCandidatos: buscarCandidatosNetpayReporte,
  evaluarReporte, resolverReporte, rechazarReporte, eliminarReporte, restaurarReporte,
  consultarFolioKore, consultarFoliosPendientes,
  consultarFoliosPendientesDeLote, obtenerReportesPorIds,
} = require('./netpay-reporte.service');
const { generarExcelReporteNetpay, generarExcelReportesNetpay } = require('./netpay-reporte-export.service');
const { obtenerVariacionComisiones } = require('./netpay-comision.service');
const {
  cargarReporte: cargarReporteShopify, listar: listarShopify, obtenerDetalle: obtenerDetalleShopify,
  buscarCandidatos: buscarCandidatosShopify, evaluarReporte: evaluarReporteShopify,
  resolverReporte: resolverReporteShopify, rechazarReporte: rechazarReporteShopify,
  eliminarReporte: eliminarReporteShopify, restaurarReporte: restaurarReporteShopify,
} = require('./shopify-reporte.service');
const NetpayMatch = require('./NetpayMatch.model');
const { evaluarRango } = require('./netpay-evaluacion.service');
const {
  resolver: resolverNetpayMatch, rechazar: rechazarNetpayMatch, candidatos: candidatosNetpayMatch,
} = require('./netpay-resolver.service');
const { PERMISSIONS } = require('../../../shared/config/rbac');
const globalConfigService = require('../../../shared/services/global-config.service');

describe('_aporteConRatchet', () => {
  test('caso real 032686: calculado null (sin tag Aut/Numo) + saldoErpAportado/saldoPagadoTotal ya en null + un único link -> usa el monto del depósito bancario como piso', () => {
    const link = { saldoErpAportado: null, saldoPagadoTotal: null };
    const mov  = { deposito: 3620.48, retiro: null };

    const resultado = router._aporteConRatchet(link, null, mov, 1);

    expect(resultado).toBe(3620.48);
  });

  test('nunca baja: calculado trae menos que el piso ya confirmado (ej. una devolución/retención posterior)', () => {
    const link = { saldoErpAportado: 3620.48, saldoPagadoTotal: null };
    const mov  = { deposito: 3620.48, retiro: null };

    const resultado = router._aporteConRatchet(link, 0, mov, 1);

    expect(resultado).toBe(3620.48);
  });

  test('sí sube: calculado trae MÁS que el piso ya confirmado (bonificación real atribuible a este movimiento)', () => {
    const link = { saldoErpAportado: 3620.48, saldoPagadoTotal: null };
    const mov  = { deposito: 3620.48, retiro: null };

    const resultado = router._aporteConRatchet(link, 4000, mov, 1);

    expect(resultado).toBe(4000);
  });

  test('piso usa saldoPagadoTotal cuando saldoErpAportado nunca se determinó', () => {
    const link = { saldoErpAportado: null, saldoPagadoTotal: 1500 };
    const mov  = { deposito: 1500, retiro: null };

    const resultado = router._aporteConRatchet(link, null, mov, 1);

    expect(resultado).toBe(1500);
  });

  test('sin ningún piso disponible y calculado null (link recién detectado, aún sin confirmar) -> null', () => {
    const link = { saldoErpAportado: null, saldoPagadoTotal: null };
    const mov  = { deposito: 500, retiro: null };

    const resultado = router._aporteConRatchet(link, null, mov, 2);

    expect(resultado).toBeNull();
  });

  test('el fallback al monto del depósito NUNCA aplica si el movimiento tiene más de un erpLink (ambiguo, no se puede atribuir todo el depósito a un solo link)', () => {
    const link = { saldoErpAportado: null, saldoPagadoTotal: null };
    const mov  = { deposito: 5000, retiro: null };

    const resultado = router._aporteConRatchet(link, null, mov, 2);

    expect(resultado).toBeNull();
  });

  test('retiro se usa como piso cuando el movimiento es un cargo (deposito null)', () => {
    const link = { saldoErpAportado: null, saldoPagadoTotal: null };
    const mov  = { deposito: null, retiro: 800 };

    const resultado = router._aporteConRatchet(link, null, mov, 1);

    expect(resultado).toBe(800);
  });
});

// _debeRecalcularAporte — CORRECCIÓN 2026-09-04 (pedido explícito del usuario): un link
// finalizadoManualmente (vino de cobro-panel/Solicitudes de Cobro, con saldoErp ya fijado
// por un humano al aplicar el cobro) NUNCA vuelve a recalcular su aporte en
// _recomputeErpKoreJob — ese saldoErp es la fuente de la verdad definitiva. El flujo
// tradicional (nunca cumple finalizadoManualmente) sigue recalculando igual que siempre.
describe('_debeRecalcularAporte', () => {
  test('vínculo humano tradicional (finalizadoManualmente=false): SÍ recalcula', () => {
    expect(router._debeRecalcularAporte(true, false)).toBe(true);
  });

  test('vínculo humano ya finalizado manualmente (cobro-panel/Solicitudes): NUNCA recalcula', () => {
    expect(router._debeRecalcularAporte(true, true)).toBe(false);
  });

  test('vínculo de motor automático (esHumano=false): nunca recalcula acá, sin importar finalizadoManualmente', () => {
    expect(router._debeRecalcularAporte(false, false)).toBe(false);
    expect(router._debeRecalcularAporte(false, true)).toBe(false);
  });
});

// _aporteParaFinalizacionSync — 2026-09-14, bug real confirmado con 10 movimientos en
// producción (uno de $196,431.39, folio 038309): la rama de finalización de
// _syncErpKoreJob recalculaba el aporte de CUALQUIER vínculo humano en cuanto Kore
// reportaba la CxC cerrada, sin respetar finalizadoManualmente (a diferencia de
// _recomputeErpKoreJob, que ya lo hacía vía _debeRecalcularAporte) — pisando un saldo ya
// correcto (fijado por un cobro real en Numo) con el cálculo viejo y buggy de
// _montoSaldoLinkPorMovimiento.
describe('_aporteParaFinalizacionSync', () => {
  const mov = { numeroAutorizacion: '039033', identificadoPor: [] };

  test('vínculo de motor (esHumano=false): calcula por autorización bancaria, ignora finalizadoManualmente', () => {
    const raw0 = {
      saldoActual: 0,
      movimientos: [
        { serie: 'A0', total: 1000 },
        { serie: 'ABO', total: -1000, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', adicionales: [
          { nombre: 'Aut', valor: '039033' },
        ] }] },
      ],
    };
    const link = { saldoErpAportado: null };

    expect(router._aporteParaFinalizacionSync(false, false, raw0, mov, link)).toBe(1000);
    expect(router._aporteParaFinalizacionSync(false, true, raw0, mov, link)).toBe(1000);
  });

  test('vínculo humano, SIN finalizar manualmente: recalcula con _montoSaldoLinkPorMovimiento (comportamiento de siempre, sin cambios)', () => {
    const movHumano = { numeroAutorizacion: '040727', identificadoPor: [] };
    const raw0 = {
      saldoActual: 0,
      movimientos: [
        { serie: 'A0', total: 1500 },
        { serie: 'ABO', total: -1500, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA',
          adicionales: [{ nombre: 'Aut', valor: '040727' }] }] },
      ],
    };
    const link = { saldoErpAportado: 999 }; // valor viejo, distinto al que SÍ debe recalcularse

    const resultado = router._aporteParaFinalizacionSync(true, false, raw0, movHumano, link);

    expect(resultado).toBe(1500); // recalculado de verdad, no el valor viejo del link
  });

  test('CRÍTICO: vínculo humano YA finalizado manualmente (cobro real en Numo) — preserva saldoErpAportado tal cual, aunque el kardex de Kore traiga una reversión sin tag que haría netear a 0 (el bug real)', () => {
    // Caso real simplificado (folio 038309, $196,431.39, D0-260802730): el pago bancario real
    // ($196,431.71) queda tageado a este movimiento, pero el kardex trae además una reversión
    // sin tag de identidad de la MISMA magnitud — _montoSaldoLinkPorMovimiento (acumulador
    // plano) neta esto a 0 exacto, aunque el pago sea real y ya esté confirmado por un cobro
    // humano en Numo.
    const movReal = { numeroAutorizacion: 'AUT-196431', identificadoPor: [] };
    const raw0 = {
      saldoActual: 0,
      movimientos: [
        { serie: 'D0', total: 196431.71 },
        { serie: 'ABO', total: -196431.71, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA',
          adicionales: [{ nombre: 'Aut', valor: 'AUT-196431' }] }] },
        // Reversión SIN tag de identidad, signo opuesto y misma magnitud — la que causaba
        // el neteo a 0 (mismo patrón que el caso real folioExterno 260800166 de más abajo).
        { serie: 'REV ABO', total: 196431.71, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA' }] },
      ],
    };
    const link = { saldoErpAportado: 196431.71 }; // ya fijado por el cobro real en Numo

    // Sin la corrección, esto habría llamado _montoSaldoLinkPorMovimiento y dado 0 (o algo
    // distinto de 196431.71) — con la corrección, preserva el valor ya confirmado tal cual.
    const resultado = router._aporteParaFinalizacionSync(true, true, raw0, movReal, link);

    expect(resultado).toBe(196431.71);
  });

  test('vínculo humano finalizado manualmente pero saldoErpAportado nunca determinado: preserva null, no inventa un valor', () => {
    const raw0 = { saldoActual: 0, movimientos: [] };
    const link = { saldoErpAportado: null };
    expect(router._aporteParaFinalizacionSync(true, true, raw0, mov, link)).toBeNull();
  });
});

describe('_aportesPorErpIdCronologico (2026-08-21, bug real de atribución cruzada entre movimientos)', () => {
  // Caso real simple, folioExterno 260800166: 2 movimientos pagan $100 cada uno a la misma
  // CxC, se revierte 1 sin Aut/Numo — la reversión canceló el abono MÁS RECIENTE (American
  // Express), no el más viejo (BANCOMER). _montoSaldoLinkPorMovimiento (evaluado por
  // separado) daba 0 y 0 para este caso — Kore reportaba $100 pagados de verdad.
  test('caso real folioExterno 260800166: reversión sin tag cancela el abono MÁS RECIENTE, no el más viejo', () => {
    const raw0 = {
      total: 1591.72,
      saldoActual: 1491.72,
      movimientos: [
        { serie: 'A0', folio: '260800186', fecha: '2026-08-21T16:40:25.531697Z', total: 1591.72 },
        { serie: 'ABO', folio: '260800300', fecha: '2026-08-21T16:45:15.898396Z', total: -100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [
            { nombre: 'Aut', valor: '039033' }, { nombre: 'Numo', valor: '18411758' }, { nombre: 'Banco', valor: 'BANCOMER' },
          ] }] },
        { serie: 'ABO', folio: '260800302', fecha: '2026-08-21T16:46:02.926969Z', total: -100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [
            { nombre: 'Aut', valor: '040727' }, { nombre: 'Numo', valor: '477911' }, { nombre: 'Banco', valor: 'American Express' },
          ] }] },
        { serie: 'REV ABO', folio: '260800024', fecha: '2026-08-21T16:50:11.280541Z', total: 100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100 }] },
      ],
    };
    const movBancomer = { numeroAutorizacion: '18411758', folio: 'X' }; // se revierte NUNCA — debe quedar con $100
    const movAmex      = { numeroAutorizacion: '477911',   folio: 'Y' }; // se revierte — debe quedar sin aporte

    const resultado = router._aportesPorErpIdCronologico(raw0, [movBancomer, movAmex]);

    expect(resultado.get(0)).toBe(100); // BANCOMER, índice 0
    expect(resultado.has(1)).toBe(false); // American Express, índice 1 — completamente revertido
  });

  // Caso real complejo, folioExterno 260800164: 2 movimientos (BANCOMER/American Express)
  // con 3 ciclos de aplicar→revertir intercalados en ~5 minutos. Verificado a mano contra el
  // propio total de Kore (total-saldoActual=150): BANCOMER debía terminar en $100 (su primer
  // abono, nunca tocado de nuevo) y American Express en $50 (su última reaplicación, la única
  // que no se volvió a revertir). _montoSaldoLinkPorMovimiento (evaluado por separado) daba 0
  // y 0 para este caso.
  test('caso real folioExterno 260800164: 3 ciclos de aplicar/revertir intercalados entre 2 movimientos, cada reversión cancela lo más reciente', () => {
    const raw0 = {
      total: 346.62,
      saldoActual: 196.62,
      movimientos: [
        { serie: 'A0', folio: '260800183', fecha: '2026-08-21T14:59:51.206396Z', total: 346.62 },
        { serie: 'ABO', folio: '260800288', fecha: '2026-08-21T15:09:13.048446Z', total: -100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [
            { nombre: 'Aut', valor: '039033' }, { nombre: 'Numo', valor: '18411758' }, { nombre: 'Banco', valor: 'BANCOMER' },
          ] }] },
        { serie: 'ABO', folio: '260800290', fecha: '2026-08-21T15:12:19.709737Z', total: -100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [
            { nombre: 'Aut', valor: '040727' }, { nombre: 'Numo', valor: '477911' }, { nombre: 'Banco', valor: 'American Express' },
          ] }] },
        { serie: 'REV ABO', folio: '260800021', fecha: '2026-08-21T16:10:10.799155Z', total: 100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100 }] },
        { serie: 'ABO', folio: '260800292', fecha: '2026-08-21T16:11:31.330654Z', total: -246.62,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 246.62, adicionales: [
            { nombre: 'Aut', valor: '040727' }, { nombre: 'Numo', valor: '477911' }, { nombre: 'Banco', valor: 'American Express' },
          ] }] },
        { serie: 'REV ABO', folio: '260800022', fecha: '2026-08-21T16:12:04.677325Z', total: 246.62,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 246.62 }] },
        { serie: 'ABO', folio: '260800294', fecha: '2026-08-21T16:13:02.653023Z', total: -50,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 50, adicionales: [
            { nombre: 'Aut', valor: '040727' }, { nombre: 'Numo', valor: '477911' }, { nombre: 'Banco', valor: 'American Express' },
          ] }] },
        { serie: 'ABO', folio: '260800296', fecha: '2026-08-21T16:13:54.622154Z', total: -50,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 50, adicionales: [
            { nombre: 'Aut', valor: '039033' }, { nombre: 'Numo', valor: '18411758' }, { nombre: 'Banco', valor: 'BANCOMER' },
          ] }] },
        { serie: 'REV ABO', folio: '260800023', fecha: '2026-08-21T16:14:20.116981Z', total: 50,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 50 }] },
      ],
    };
    const movBancomer = { numeroAutorizacion: '18411758', folio: 'X' };
    const movAmex      = { numeroAutorizacion: '477911',   folio: 'Y' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [movBancomer, movAmex]);

    expect(resultado.get(0)).toBe(100); // BANCOMER: solo su primer abono (288) sigue vigente
    expect(resultado.get(1)).toBe(50);  // American Express: solo su última reaplicación (294) sigue vigente
    // Reconcilia exacto con Kore: total-saldoActual = 346.62-196.62 = 150 = 100+50.
    expect(resultado.get(0) + resultado.get(1)).toBeCloseTo(raw0.total - raw0.saldoActual, 2);
  });

  // 2026-09-10 (Kore agregó `movimientos[].id`, y `referencia` del webhook de reversión
  // resultó ser EXACTAMENTE ese `id` — caso real del usuario, erpId 6a977a40b0b61300017367f8):
  // sin `referenciasConocidas`, una reversa sin tag SIEMPRE cancela la entrada MÁS RECIENTE
  // que empata en magnitud (ver test de folioExterno 260800166 arriba) — pero eso es una
  // suposición, no una certeza. Este caso prueba que, cuando Kore SÍ nos dice con certeza cuál
  // abono revirtió (por su `id` real, no por magnitud), el resultado es correcto aunque sea
  // el abono MÁS VIEJO el que se revirtió — algo que la heurística de magnitud sola
  // adivinaría MAL (cancelaría el más nuevo, BANCOMER quedaría en 0 en vez de AMEX).
  test('con referenciasConocidas: resuelve por identidad real aunque 2 movimientos empaten en magnitud, incluso si el revertido es el MÁS VIEJO', () => {
    const raw0 = {
      total: 200, saldoActual: 100,
      movimientos: [
        { serie: 'ABO', folio: '1', id: 'abono-bancomer', fecha: '2026-09-10T10:00:00Z', total: -100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [
            { nombre: 'Aut', valor: '039033' }, { nombre: 'Numo', valor: '18411758' }, { nombre: 'Banco', valor: 'BANCOMER' },
          ] }] },
        { serie: 'ABO', folio: '2', id: 'abono-amex', fecha: '2026-09-10T10:01:00Z', total: -100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [
            { nombre: 'Aut', valor: '040727' }, { nombre: 'Numo', valor: '477911' }, { nombre: 'Banco', valor: 'American Express' },
          ] }] },
        { serie: 'REV ABO', folio: '3', fecha: '2026-09-10T10:05:00Z', total: 100, // sin adicionales — Kore nunca tagea las reversas
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100 }] },
      ],
    };
    const movBancomer = { numeroAutorizacion: '18411758', folio: 'X' };
    const movAmex      = { numeroAutorizacion: '477911',   folio: 'Y' };

    // Sin referenciasConocidas: la heurística de magnitud cancela el MÁS RECIENTE (Amex) —
    // en este caso sería la atribución EQUIVOCADA (el real revertido fue Bancomer).
    const sinReferencia = router._aportesPorErpIdCronologico(raw0, [movBancomer, movAmex]);
    expect(sinReferencia.get(0)).toBe(100); // Bancomer "sobrevive" por casualidad de orden
    expect(sinReferencia.has(1)).toBe(false); // Amex cancelado — INCORRECTO en este escenario

    // Con referenciasConocidas={'abono-bancomer'}: se sabe con certeza que Bancomer fue el
    // revertido — el resultado ahora es el correcto, sin importar el orden cronológico.
    const referenciasConocidas = new Set(['abono-bancomer']);
    const conReferencia = router._aportesPorErpIdCronologico(raw0, [movBancomer, movAmex], () => true, referenciasConocidas);
    expect(conReferencia.has(0)).toBe(false); // Bancomer: revertido, correctamente excluido
    expect(conReferencia.get(1)).toBe(100);   // Amex: su abono nunca se tocó, sigue vigente
  });

  test('reversa cuyo monto no coincide con NINGUNA entrada de la pila se ignora (no se inventa a qué abono pertenece)', () => {
    const raw0 = {
      total: 200, saldoActual: 100,
      movimientos: [
        { serie: 'ABO', folio: '1', fecha: '2026-01-01T00:00:00Z', total: -100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [
            { nombre: 'Numo', valor: '111' },
          ] }] },
        { serie: 'REV ABO', folio: '2', fecha: '2026-01-01T00:05:00Z', total: 37, // no coincide con nada
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 37 }] },
      ],
    };
    const mov = { numeroAutorizacion: '111', folio: 'X' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(100); // la reversa sin match no toca nada
  });

  test('un abono tageado que pertenece a OTRO movimiento fuera del grupo no compite por la pila de este grupo', () => {
    const raw0 = {
      total: 200, saldoActual: 100,
      movimientos: [
        { serie: 'ABO', folio: '1', fecha: '2026-01-01T00:00:00Z', total: -100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [{ nombre: 'Numo', valor: '111' }] }] },
        { serie: 'ABO', folio: '2', fecha: '2026-01-01T00:01:00Z', total: -100,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [{ nombre: 'Numo', valor: '999-AJENO' }] }] },
      ],
    };
    const mov = { numeroAutorizacion: '111', folio: 'X' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(100); // solo el propio, el ajeno se ignora por completo
  });

  // Caso real 2026-08-24, folioExterno 260800204: "Depósito en efectivo" manda un tag
  // DISTINTO a Aut/Numo — { Nombre: 'Num Recibo', Valor: mov.folio } (collection-request.
  // service.js). Antes del fix, _perteneceAEsteMovimiento/_tieneTagIdentidadPropia no
  // reconocían 'Num Recibo': los 2 abonos ($500 y $100) caían como "sin tag propio", nunca se
  // empujaban a la pila, y la reversión de $100 (sin tag, como toda REV ABO) no encontraba
  // nada que cancelar — calculado quedaba en 0 (vacío) aunque Kore reportara $500 vigentes
  // (total-saldoActual=500), disparando la red de seguridad de atribución y bloqueando la
  // reversión entera ("NO se toca ningún link").
  test('caso real folioExterno 260800204: Depósito en efectivo (tag "Num Recibo") se reconoce como aporte propio, no como reversa anónima', () => {
    const raw0 = {
      total: 2203.36,
      saldoActual: 1703.36, // total-saldoActual = 500 (el abono de $500 sigue vigente)
      movimientos: [
        { serie: 'A0', folio: '260800204', fecha: '2026-08-01T00:00:00Z', total: 2203.36 },
        { serie: 'ABO', folio: '1', fecha: '2026-08-24T18:40:00Z', total: -500,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 500, adicionales: [
            { nombre: 'Num Recibo', valor: 'F-4361' },
          ] }] },
        { serie: 'ABO', folio: '2', fecha: '2026-08-24T18:52:00Z', total: -100,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 100, adicionales: [
            { nombre: 'Num Recibo', valor: 'F-4361' },
          ] }] },
        { serie: 'REV ABO', folio: '3', fecha: '2026-08-24T18:52:11Z', total: 100,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 100 }] },
      ],
    };
    const mov = { numeroAutorizacion: null, folio: 'F-4361' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(500);
    expect(resultado.get(0)).toBeCloseTo(raw0.total - raw0.saldoActual, 2);
  });

  // Misma CxC pagada con 2 movimientos de tipos DISTINTOS: uno por Depósito en efectivo
  // (tag 'Num Recibo') y otro por Transferencia (tags 'Aut'/'Numo'). Antes del fix ambos
  // tags convivían sin problema entre sí (el bug era que 'Num Recibo' no se reconocía EN
  // ABSOLUTO, no que se confundiera con 'Aut'/'Numo') — este test fija que, con los 3 tags
  // ahora reconocidos, cada aporte sigue atribuyéndose EXCLUSIVAMENTE a su propio
  // movimiento, sin cruzarse entre el depósito en efectivo y la transferencia.
  test('depósito en efectivo (Num Recibo) y transferencia (Aut/Numo) como aportes de 2 movimientos distintos a la misma CxC, sin cruzarse', () => {
    const raw0 = {
      total: 1000, saldoActual: 400, // 600 pagados entre los dos
      movimientos: [
        { serie: 'A0', folio: '1', fecha: '2026-01-01T00:00:00Z', total: 1000 },
        { serie: 'ABO', folio: '2', fecha: '2026-01-01T00:01:00Z', total: -400,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 400, adicionales: [
            { nombre: 'Num Recibo', valor: 'F-EFECTIVO' },
          ] }] },
        { serie: 'ABO', folio: '3', fecha: '2026-01-01T00:02:00Z', total: -200,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 200, adicionales: [
            { nombre: 'Aut', valor: '039033' }, { nombre: 'Numo', valor: '18411758' },
          ] }] },
      ],
    };
    const movEfectivo      = { numeroAutorizacion: null,          folio: 'F-EFECTIVO' };
    const movTransferencia = { numeroAutorizacion: '18411758',    folio: 'F-TRANSFER' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [movEfectivo, movTransferencia]);

    expect(resultado.get(0)).toBe(400); // efectivo: solo lo suyo
    expect(resultado.get(1)).toBe(200); // transferencia: solo lo suyo
    expect(resultado.get(0) + resultado.get(1)).toBeCloseTo(raw0.total - raw0.saldoActual, 2);
  });
});

// 2026-09-01 — bug real encontrado investigando una reversión con "atribución ambigua" que no
// debería haber sido ambigua (erpId 6a971dd5b6007400011db4de, folioExterno 260900009).
// _perteneceAEsteMovimiento solo reconocía la convención de Transferencia (Numo=autorización,
// Aut=folio) — desde el 2026-08-28, Depósito en efectivo y Cheque mandan DatosAdicionales con
// la convención INVERTIDA (Numo=folio, Aut=autorización; "Num Recibo" queda vacío, ver
// collection-request.service.js). Los tests de arriba ("Num Recibo") cubren el contrato VIEJO
// (anterior al 28/08) — estos cubren el contrato REAL vigente hoy para las 3 formas de pago.
describe('_aportesPorErpIdCronologico — convención invertida (Numo=folio, Aut=autorización) para Depósito en efectivo y Cheque', () => {
  test('Depósito en efectivo (contrato vigente: Numo=folio, Aut=autorización, Num Recibo vacío) se atribuye a su propio movimiento', () => {
    const raw0 = {
      total: 500, saldoActual: 0,
      movimientos: [
        { serie: 'A0', folio: '1', fecha: '2026-01-01T00:00:00Z', total: 500 },
        { serie: 'ABO', folio: '2', fecha: '2026-01-01T00:01:00Z', total: -500,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 500, adicionales: [
            { nombre: 'Num Recibo', valor: '' },
            { nombre: 'Numo', valor: 'F-EFECTIVO' },   // folio de Numo
            { nombre: 'Aut', valor: '291441' },         // autorización bancaria
          ] }] },
      ],
    };
    const mov = { numeroAutorizacion: '291441', folio: 'F-EFECTIVO' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(500);
  });

  test('Cheque (mismo contrato invertido que Depósito en efectivo: Numo=folio, Aut=autorización) se atribuye a su propio movimiento', () => {
    const raw0 = {
      total: 728.12, saldoActual: 0,
      movimientos: [
        { serie: 'A0', folio: '1', fecha: '2026-01-01T00:00:00Z', total: 728.12 },
        { serie: 'ABO', folio: '2', fecha: '2026-01-01T00:01:00Z', total: -728.12,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 728.12, adicionales: [
            { nombre: 'Numo', valor: 'F-CHEQUE' },  // folio de Numo
            { nombre: 'Aut', valor: '13280' },       // autorización bancaria
          ] }] },
      ],
    };
    const mov = { numeroAutorizacion: '13280', folio: 'F-CHEQUE' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(728.12);
  });

  // Reproduce el caso real (sin el 4to movimiento artificial que el usuario aplicó a mano
  // desde Kore solo para cerrar la CxC de prueba): UN SOLO BankMovement recibió 2 abonos —
  // Efectivo $500 y Transferencia $691.26 — y Kore revirtió la parte de Transferencia. Antes
  // del fix, el abono de efectivo nunca entraba a la pila (quedaba "de otro" / ignorado) y el
  // resultado daba 0 en vez de 500, disparando la red de seguridad de atribución ambigua.
  test('caso real: mismo movimiento con Efectivo + Transferencia, se revierte la Transferencia — queda el aporte de Efectivo', () => {
    const raw0 = {
      total: 1191.26, saldoActual: 691.26, // reversión ya aplicada, SIN el 3er abono de prueba
      movimientos: [
        { serie: 'A0', folio: '260900009', fecha: '2026-09-01T18:47:49Z', total: 1191.26 },
        { serie: 'ABO', folio: '260900022', fecha: '2026-09-01T18:49:23Z', total: -500,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 500, adicionales: [
            { nombre: 'Num Recibo', valor: '' },
            { nombre: 'Numo', valor: '040443' },
            { nombre: 'Aut', valor: '291441' },
          ] }] },
        { serie: 'ABO', folio: '260900024', fecha: '2026-09-01T18:50:33Z', total: -691.26,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 691.26, adicionales: [
            { nombre: 'Aut', valor: '040443' },
            { nombre: 'Numo', valor: '291441' },
          ] }] },
        { serie: 'REV ABO', folio: '260900003', fecha: '2026-09-01T18:51:35Z', total: 691.26,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 691.26 }] }, // sin adicionales, como toda REV ABO
      ],
    };
    const mov = { numeroAutorizacion: '291441', folio: '040443' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(500);
    expect(resultado.get(0)).toBeCloseTo(raw0.total - raw0.saldoActual, 2);
  });

  // 2026-09-01 — caso real CONFIRMADO por el usuario contra Kore real (erpId
  // 6a9724fdb6007400011db6df, folioExterno 260900011): mismo movimiento con Transferencia
  // $500 + Depósito en efectivo $660, se revierte la parte de Efectivo. Resultado real en
  // producción: "Ajustado (siguió vinculado)", aporte 1160 -> 500. Fijado acá como regresión.
  test('caso real CONFIRMADO: mismo movimiento con Transferencia + Efectivo, se revierte el Efectivo — queda el aporte de Transferencia', () => {
    const raw0 = {
      total: 1160, saldoActual: 660,
      movimientos: [
        { serie: 'A0', folio: '260900011', fecha: '2026-09-01T19:18:21Z', total: 1160 },
        { serie: 'ABO', folio: '260900028', fecha: '2026-09-01T19:19:44Z', total: -500,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 500, adicionales: [
            { nombre: 'Aut', valor: '040443' },
            { nombre: 'Numo', valor: '291441' },
          ] }] },
        { serie: 'ABO', folio: '260900030', fecha: '2026-09-01T19:20:42Z', total: -660,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 660, adicionales: [
            { nombre: 'Num Recibo', valor: '' },
            { nombre: 'Numo', valor: '040443' },
            { nombre: 'Aut', valor: '291441' },
          ] }] },
        { serie: 'REV ABO', folio: '260900004', fecha: '2026-09-01T19:21:04Z', total: 660,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 660 }] },
      ],
    };
    const mov = { numeroAutorizacion: '291441', folio: '040443' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(500);
    expect(resultado.get(0)).toBeCloseTo(raw0.total - raw0.saldoActual, 2);
  });

  test('mismo movimiento con Cheque + Transferencia, se revierte el Cheque — queda el aporte de Transferencia', () => {
    const raw0 = {
      total: 1000, saldoActual: 700, // se revirtieron los $700 del cheque, quedan los $300 de transferencia como deuda cubierta y $700 pendiente
      movimientos: [
        { serie: 'A0', folio: '1', fecha: '2026-01-01T00:00:00Z', total: 1000 },
        { serie: 'ABO', folio: '2', fecha: '2026-01-01T00:01:00Z', total: -300,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 300, adicionales: [
            { nombre: 'Aut', valor: 'F-1' }, { nombre: 'Numo', valor: 'AUT-1' },
          ] }] },
        { serie: 'ABO', folio: '3', fecha: '2026-01-01T00:02:00Z', total: -700,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 700, adicionales: [
            { nombre: 'Numo', valor: 'F-1' }, { nombre: 'Aut', valor: 'AUT-1' },
          ] }] },
        { serie: 'REV ABO', folio: '4', fecha: '2026-01-01T00:03:00Z', total: 700,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 700 }] },
      ],
    };
    const mov = { numeroAutorizacion: 'AUT-1', folio: 'F-1' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(300);
    expect(resultado.get(0)).toBeCloseTo(raw0.total - raw0.saldoActual, 2);
  });

  test('mismo movimiento con Cheque + Efectivo (los 2 con la convención invertida), se revierte el Efectivo — queda el aporte del Cheque', () => {
    const raw0 = {
      total: 900, saldoActual: 400,
      movimientos: [
        { serie: 'A0', folio: '1', fecha: '2026-01-01T00:00:00Z', total: 900 },
        { serie: 'ABO', folio: '2', fecha: '2026-01-01T00:01:00Z', total: -500,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 500, adicionales: [
            { nombre: 'Numo', valor: 'F-1' }, { nombre: 'Aut', valor: 'AUT-1' },
          ] }] },
        { serie: 'ABO', folio: '3', fecha: '2026-01-01T00:02:00Z', total: -400,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 400, adicionales: [
            { nombre: 'Num Recibo', valor: '' }, { nombre: 'Numo', valor: 'F-1' }, { nombre: 'Aut', valor: 'AUT-1' },
          ] }] },
        { serie: 'REV ABO', folio: '4', fecha: '2026-01-01T00:03:00Z', total: 400,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 400 }] },
      ],
    };
    const mov = { numeroAutorizacion: 'AUT-1', folio: 'F-1' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(500);
    expect(resultado.get(0)).toBeCloseTo(raw0.total - raw0.saldoActual, 2);
  });

  // Riesgo real introducido por el fix: al probar las 2 lecturas (Numo/Aut) para CUALQUIER
  // tag, ¿un abono de Efectivo/Cheque de UN movimiento podría "contaminar" a OTRO movimiento
  // de la misma CxC si sus folios/autorizaciones cruzan por coincidencia? Este test fija 2
  // movimientos SEPARADOS, cada uno pagado con una forma de pago de convención invertida
  // distinta, con folios/autorizaciones que NO se repiten entre sí — confirma que cada aporte
  // sigue cayendo exclusivamente en su propio movimiento.
  test('2 movimientos separados, cada uno con una forma de pago de convención invertida distinta — sin contaminación cruzada', () => {
    const raw0 = {
      total: 1200, saldoActual: 0,
      movimientos: [
        { serie: 'A0', folio: '1', fecha: '2026-01-01T00:00:00Z', total: 1200 },
        { serie: 'ABO', folio: '2', fecha: '2026-01-01T00:01:00Z', total: -500,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 500, adicionales: [
            { nombre: 'Num Recibo', valor: '' }, { nombre: 'Numo', valor: 'F-EFECTIVO' }, { nombre: 'Aut', valor: 'AUT-EFECTIVO' },
          ] }] },
        { serie: 'ABO', folio: '3', fecha: '2026-01-01T00:02:00Z', total: -700,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 700, adicionales: [
            { nombre: 'Numo', valor: 'F-CHEQUE' }, { nombre: 'Aut', valor: 'AUT-CHEQUE' },
          ] }] },
      ],
    };
    const movEfectivo = { numeroAutorizacion: 'AUT-EFECTIVO', folio: 'F-EFECTIVO' };
    const movCheque    = { numeroAutorizacion: 'AUT-CHEQUE',  folio: 'F-CHEQUE' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [movEfectivo, movCheque]);

    expect(resultado.get(0)).toBe(500); // efectivo: solo lo suyo
    expect(resultado.get(1)).toBe(700); // cheque: solo lo suyo
  });

  // Ciclo aplicar -> revertir -> reaplicar con Cheque (convención invertida): el neteo con
  // signo debe seguir quedando en el último valor vigente, sin triplicar ni perder el aporte.
  test('ciclo aplicar -> revertir -> reaplicar con Cheque: neteo con signo, sin triplicar', () => {
    const raw0 = {
      total: 500, saldoActual: 0,
      movimientos: [
        { serie: 'A0', folio: '1', fecha: '2026-01-01T00:00:00Z', total: 500 },
        { serie: 'ABO', folio: '2', fecha: '2026-01-01T00:01:00Z', total: -500,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 500, adicionales: [
            { nombre: 'Numo', valor: 'F-1' }, { nombre: 'Aut', valor: 'AUT-1' },
          ] }] },
        { serie: 'REV ABO', folio: '3', fecha: '2026-01-01T00:02:00Z', total: 500,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 500 }] },
        { serie: 'ABO', folio: '4', fecha: '2026-01-01T00:03:00Z', total: -500,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 500, adicionales: [
            { nombre: 'Numo', valor: 'F-1' }, { nombre: 'Aut', valor: 'AUT-1' },
          ] }] },
      ],
    };
    const mov = { numeroAutorizacion: 'AUT-1', folio: 'F-1' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(500); // no 1000 (triplicado) ni 0 (perdido)
  });

  // Reversa cuyo monto no coincide con NADA en la pila (ej. Kore manda un monto raro, o el
  // reversal pertenece a un abono fuera de este grupo) — con tags de convención invertida de
  // por medio, sigue sin inventarse a qué abono pertenece.
  test('reversa de Efectivo cuyo monto no coincide con ninguna entrada de la pila se ignora, no se resta de cualquier cosa', () => {
    const raw0 = {
      total: 500, saldoActual: 500,
      movimientos: [
        { serie: 'A0', folio: '1', fecha: '2026-01-01T00:00:00Z', total: 500 },
        { serie: 'ABO', folio: '2', fecha: '2026-01-01T00:01:00Z', total: -500,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 500, adicionales: [
            { nombre: 'Num Recibo', valor: '' }, { nombre: 'Numo', valor: 'F-1' }, { nombre: 'Aut', valor: 'AUT-1' },
          ] }] },
        { serie: 'REV ABO', folio: '3', fecha: '2026-01-01T00:02:00Z', total: 999, // monto que no cancela nada
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 999 }] },
      ],
    };
    const mov = { numeroAutorizacion: 'AUT-1', folio: 'F-1' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(500); // el abono de $500 sigue intacto, la reversa de $999 se ignoró
  });
});

describe('_montoSaldoLinkPorMovimiento — convención invertida (Numo=folio, Aut=autorización) para Depósito en efectivo y Cheque', () => {
  test('Depósito en efectivo (contrato vigente) se atribuye a "mío", no a "de otro"', () => {
    const raw0 = {
      movimientos: [
        { serie: 'ABO', folio: '1', total: -500,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 500, adicionales: [
            { nombre: 'Num Recibo', valor: '' },
            { nombre: 'Numo', valor: 'F-EFECTIVO' },
            { nombre: 'Aut', valor: '291441' },
          ] }] },
      ],
    };
    const mov = { numeroAutorizacion: '291441', folio: 'F-EFECTIVO' };

    const resultado = router._montoSaldoLinkPorMovimiento(raw0, mov);

    expect(resultado).toBe(500);
  });

  test('Cheque (contrato vigente) se atribuye a "mío", no a "de otro"', () => {
    const raw0 = {
      movimientos: [
        { serie: 'ABO', folio: '1', total: -728.12,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 728.12, adicionales: [
            { nombre: 'Numo', valor: 'F-CHEQUE' },
            { nombre: 'Aut', valor: '13280' },
          ] }] },
      ],
    };
    const mov = { numeroAutorizacion: '13280', folio: 'F-CHEQUE' };

    const resultado = router._montoSaldoLinkPorMovimiento(raw0, mov);

    expect(resultado).toBe(728.12);
  });
});

describe('_montoSaldoLinkPorMovimiento — línea combinada de Kore con 2+ depósitos reales (caso real 2026-09-17, Ferrocarril F0-260900334/SD SOLUTIONS)', () => {
  // Kore reportó un solo `total` ($1,563.26) para 2 depósitos bancarios reales
  // distintos ($1,483.32 + $79.94), con "Aut"/"Numo" listando AMBOS folios
  // separados por coma — el bug real: cada movimiento se atribuía el total
  // combinado completo (dos veces $1,563.26) en vez de su propia porción.
  const raw0 = {
    movimientos: [
      { serie: 'CBT', folio: '260909894', total: -1563.26,
        formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 1563.26, adicionales: [
          { nombre: 'Numo', valor: '1114920,1108956' },
          { nombre: 'Aut', valor: '044785,044571' },
        ] }] },
    ],
  };

  test('movimiento 044571 ($1,483.32) se topa a su propio depósito, no al total combinado', () => {
    const mov = { numeroAutorizacion: '1108956', folio: '044571', deposito: 1483.32 };
    expect(router._montoSaldoLinkPorMovimiento(raw0, mov)).toBe(1483.32);
  });

  test('movimiento 044785 ($79.94) se topa a su propio depósito, no al total combinado', () => {
    const mov = { numeroAutorizacion: '1114920', folio: '044785', deposito: 79.94 };
    expect(router._montoSaldoLinkPorMovimiento(raw0, mov)).toBe(79.94);
  });

  test('sin depósito propio conocido (null), se conserva el comportamiento anterior (total completo) en vez de forzar 0', () => {
    const mov = { numeroAutorizacion: '1108956', folio: '044571', deposito: null };
    expect(router._montoSaldoLinkPorMovimiento(raw0, mov)).toBe(1563.26);
  });

  test('línea con un solo folio (caso normal, sin coma) NO se topa — comportamiento sin cambios', () => {
    const raw0Simple = {
      movimientos: [
        { serie: 'CBT', folio: '1', total: -1000,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 1000, adicionales: [
            { nombre: 'Aut', valor: '999888' },
          ] }] },
      ],
    };
    const mov = { numeroAutorizacion: '999888', folio: '999888', deposito: 500 };
    // Aunque el depósito propio (500) sea menor al total (1000), NO es línea
    // multi-depósito (un solo número en "Aut") — se respeta el total, como siempre.
    expect(router._montoSaldoLinkPorMovimiento(raw0Simple, mov)).toBe(1000);
  });
});

describe('_montoSaldoLinkPorMovimiento — reconoce "Num Recibo" (Depósito en efectivo, caso real 2026-08-24)', () => {
  test('abono propio tageado con Num Recibo se atribuye a este movimiento (no cae en el neteo de "reversa sin tag")', () => {
    const raw0 = {
      movimientos: [
        { serie: 'ABO', folio: '1', total: -500,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 500, adicionales: [
            { nombre: 'Num Recibo', valor: 'F-4361' },
          ] }] },
      ],
    };
    const mov = { numeroAutorizacion: null, folio: 'F-4361' };

    const resultado = router._montoSaldoLinkPorMovimiento(raw0, mov);

    expect(resultado).toBe(500);
  });

  test('abono con Num Recibo de OTRO movimiento se atribuye a "de otro", no se confunde con una reversa sin tag propia', () => {
    const raw0 = {
      movimientos: [
        { serie: 'ABO', folio: '1', total: -500,
          formasPago: [{ nombreFormaPago: 'DEPOSITO EN EFECTIVO', monto: 500, adicionales: [
            { nombre: 'Num Recibo', valor: 'F-OTRO' },
          ] }] },
      ],
    };
    const mov = { numeroAutorizacion: null, folio: 'F-4361' };

    const resultado = router._montoSaldoLinkPorMovimiento(raw0, mov);

    // Sin ninguna coincidencia PROPIA, huboCoincidenciaPropia queda false -> null (no 0).
    expect(resultado).toBeNull();
  });
});

// 2026-09-18 (bug real de producción, folio 038309, $196,431.71 — reportado por el usuario:
// un movimiento vinculado manualmente volvía a "no_identificado"/saldoErp:0 en CADA corrida
// de _syncErpKoreJob). Causa: una línea "SALDO A FAVOR" del kardex de Kore, SIN ningún tag
// de identidad, resuelve una retención previa — su monto coincide EXACTO con la retención, y
// por casualidad también coincide con el abono real tageado, así que tanto
// _montoSaldoLinkPorMovimiento como _aportesPorErpIdCronologico la trataban como "reversa sin
// tag que cancela el abono real" y daban 0/null pese a que el pago sí ocurrió.
//
// El fix (_esResolucionDeRetencionGenuina) NO excluye por NOMBRE de forma de pago — "SALDO A
// FAVOR" también tiene un uso legítimo como reversión real de un pago (confirmado con el
// usuario) — excluye SOLO cuando el monto de la línea sin tag coincide con una línea de
// retención GENUINA (formasPago vacío) del mismo kardex, la misma señal que ya usa
// _retencionVigente.
describe('_esResolucionDeRetencionGenuina — fix del falso cero por retención (caso real folio 038309, $196,431.71)', () => {
  test('SALDO A FAVOR sin tag que coincide con una retención genuina del kardex NO cancela el abono real — _montoSaldoLinkPorMovimiento', () => {
    const raw0 = {
      movimientos: [
        { serie: 'A0', folio: '1', total: 196431.71 },
        { serie: 'CBT', folio: '2', total: -196431.71,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 196431.71, adicionales: [
            { nombre: 'Numo', valor: '1306685' }, { nombre: 'Aut', valor: '038309' }, { nombre: 'Banco', valor: 'BANAMEX 6971' },
          ] }] },
        { serie: 'RET', folio: '3', total: -196431.71 }, // retención genuina, sin formasPago
        { serie: 'APA', folio: '4', total: 196431.71,
          formasPago: [{ nombreFormaPago: 'SALDO A FAVOR', monto: 196431.71 }] }, // sin adicionales — sin tag
      ],
    };
    const mov = { numeroAutorizacion: '1306685', folio: '038309' };

    const resultado = router._montoSaldoLinkPorMovimiento(raw0, mov);

    expect(resultado).toBe(196431.71); // antes del fix: 0
  });

  test('SALDO A FAVOR sin tag que coincide con una retención genuina del kardex NO cancela el abono real — _aportesPorErpIdCronologico', () => {
    const raw0 = {
      movimientos: [
        { serie: 'A0', folio: '1', total: 196431.71 },
        { serie: 'CBT', folio: '2', total: -196431.71,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 196431.71, adicionales: [
            { nombre: 'Numo', valor: '1306685' }, { nombre: 'Aut', valor: '038309' }, { nombre: 'Banco', valor: 'BANAMEX 6971' },
          ] }] },
        { serie: 'RET', folio: '3', total: -196431.71 },
        { serie: 'APA', folio: '4', total: 196431.71,
          formasPago: [{ nombreFormaPago: 'SALDO A FAVOR', monto: 196431.71 }] },
      ],
    };
    const mov = { numeroAutorizacion: '1306685', folio: '038309' };

    const resultado = router._aportesPorErpIdCronologico(raw0, [mov]);

    expect(resultado.get(0)).toBe(196431.71); // antes del fix: ausente del Map (null)
  });

  // CRÍTICO — protege el uso LEGÍTIMO de "SALDO A FAVOR" que el usuario confirmó que existe:
  // sin ninguna línea de retención genuina en el kardex, una reversa sin tag de igual
  // magnitud sigue cancelando exactamente como antes del fix. El fix es específico a la
  // coincidencia estructural con una retención, no una exclusión general por nombre.
  test('CRÍTICO — sin retención genuina en el kardex, SALDO A FAVOR sin tag sigue cancelando el abono (comportamiento sin cambios)', () => {
    const raw0 = {
      movimientos: [
        { serie: 'A0', folio: '1', total: 500 },
        { serie: 'CBT', folio: '2', total: -500,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 500, adicionales: [
            { nombre: 'Numo', valor: 'F-1' }, { nombre: 'Aut', valor: 'AUT-1' },
          ] }] },
        { serie: 'APA', folio: '3', total: 500,
          formasPago: [{ nombreFormaPago: 'SALDO A FAVOR', monto: 500 }] }, // sin tag, sin retención que lo respalde
      ],
    };
    const mov = { numeroAutorizacion: 'AUT-1', folio: 'F-1' };

    expect(router._montoSaldoLinkPorMovimiento(raw0, mov)).toBe(0);
    expect(router._aportesPorErpIdCronologico(raw0, [mov]).has(0)).toBe(false);
  });

  // CRÍTICO — no tocar el ciclo real ABO→RAB→ABO (folios 042623/041140/042622, verificados
  // contra datos reales de producción): la línea RAB sin tag NO coincide con ninguna
  // retención del kardex (coincide con el propio abono, que es un caso distinto: una
  // reversión real seguida de reaplicación por otro medio de pago) — debe seguir cancelando.
  test('CRÍTICO — ciclo real ABO→RAB→ABO (folio 041140): RAB sin tag no coincide con ninguna retención, sigue cancelando', () => {
    const raw0 = {
      movimientos: [
        { serie: 'ABO', folio: '1', total: -16801.23,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 16801.23, adicionales: [
            { nombre: 'Numo', valor: '850543' }, { nombre: 'Aut', valor: '041140' }, { nombre: 'Banco', valor: 'BANAMEX 6971' },
          ] }] },
        { serie: 'RAB', folio: '2', total: 16801.23,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 16801.23 }] }, // sin tag, sin retención en el kardex
        { serie: 'ABO', folio: '3', total: -16801.23,
          formasPago: [{ nombreFormaPago: 'CHEQUE', monto: 16801.23, adicionales: [
            { nombre: 'Banco', valor: 'BANAMEX 6971' },
          ] }] },
      ],
    };
    const mov = { numeroAutorizacion: '041140', folio: '041140' };

    expect(router._montoSaldoLinkPorMovimiento(raw0, mov)).toBe(0);
  });

  // Retención genuina presente en el kardex, pero de OTRO monto — la exclusión es específica
  // por coincidencia de magnitud, no "cualquier retención presente excluye todo".
  test('retención genuina presente pero de monto distinto al de la reversa sin tag — sigue cancelando normal', () => {
    const raw0 = {
      movimientos: [
        { serie: 'A0', folio: '1', total: 1000 },
        { serie: 'CBT', folio: '2', total: -1000,
          formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 1000, adicionales: [
            { nombre: 'Numo', valor: 'F-1' }, { nombre: 'Aut', valor: 'AUT-1' },
          ] }] },
        { serie: 'RET', folio: '3', total: -50 }, // retención genuina, pero de $50 — NO coincide con la reversa de $1000
        { serie: 'APA', folio: '4', total: 1000,
          formasPago: [{ nombreFormaPago: 'SALDO A FAVOR', monto: 1000 }] },
      ],
    };
    const mov = { numeroAutorizacion: 'AUT-1', folio: 'F-1' };

    expect(router._montoSaldoLinkPorMovimiento(raw0, mov)).toBe(0);
  });
});

describe('_backfillFormasPagoYFolioFiscal — aporteBancarioPrevio (2026-08-21, bug real: saldoPagado quedaba en $0 en el dropdown "CxC vinculadas")', () => {
  // Reproduce el caso real folioExterno 260800166: BANCOMER debía terminar en $150
  // (saldoErpAportado ya viene corregido por fuera vía _aportesPorErpIdCronologico), pero
  // saldoPagado (bancario-únicamente) se calculaba con _montoSaldoLinkPorMovimiento evaluado
  // AISLADO — el mismo bug de atribución cruzada, dando $0 en vez de $150. El dropdown "CxC
  // vinculadas" (banks.component.html) muestra `saldoPagado` con prioridad sobre saldoActual.
  const raw0 = {
    total: 1591.72, saldoActual: 1441.72,
    movimientos: [
      { serie: 'ABO', fecha: '2026-08-21T16:45:15Z', total: -100,
        formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [{ nombre: 'Numo', valor: '18411758' }] }] },
      { serie: 'ABO', fecha: '2026-08-21T16:46:02Z', total: -100,
        formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100, adicionales: [{ nombre: 'Numo', valor: '477911' }] }] },
      { serie: 'REV ABO', fecha: '2026-08-21T16:50:11Z', total: 100,
        formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 100 }] },
      { serie: 'ABO', fecha: '2026-08-21T17:11:55Z', total: -50,
        formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 50, adicionales: [{ nombre: 'Numo', valor: '18411758' }] }] },
      { serie: 'ABO', fecha: '2026-08-21T17:12:59Z', total: -50,
        formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 50, adicionales: [{ nombre: 'Numo', valor: '477911' }] }] },
      { serie: 'REV ABO', fecha: '2026-08-21T17:13:43Z', total: 50,
        formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', monto: 50 }] },
    ],
  };
  const movBancomer = { numeroAutorizacion: '18411758', folio: 'X' };
  const link = { saldoErpAportado: null, saldoPagadoTotal: null, saldoPagado: null, folioFiscal: null };

  test('sin aporteBancarioPrevio (llamadores viejos, sync/recompute): sigue con el cálculo aislado de siempre (bug preexistente, sin cambios)', () => {
    const resultado = router._backfillFormasPagoYFolioFiscal(link, raw0, movBancomer, true, 150);

    expect(resultado.saldoPagadoTotal).toBe(150); // este SÍ viene del aporteNuevo pasado, no del cálculo aislado
    expect(resultado.saldoPagado).toBe(0); // bug preexistente: el cálculo aislado interno sigue dando 0
  });

  test('CON aporteBancarioPrevio (erp-reversion.service.js): usa el valor ya calculado por la pasada cronológica, corrigiendo el bug', () => {
    const resultado = router._backfillFormasPagoYFolioFiscal(link, raw0, movBancomer, true, 150, 150);

    expect(resultado.saldoPagadoTotal).toBe(150);
    expect(resultado.saldoPagado).toBe(150); // corregido — coincide con saldoErpAportado
  });

  test('aporteBancarioPrevio=0 (movimiento completamente revertido) se respeta tal cual, no cae al fallback', () => {
    const resultado = router._backfillFormasPagoYFolioFiscal(link, raw0, movBancomer, true, null, 0);

    expect(resultado.saldoPagado).toBe(0);
  });
});

// _FILTRO_LINK_ATRAPADO — fix 2026-08-06: antes exigía conciliacionFinalizadaAt != null,
// invisible para los links de Solicitudes de Cobro/Aplicar cobro manual (ese campo NUNCA se
// llena en ese flujo). Ahora el patrón "atrapado" (checkpoint avanzó, folioFiscal sin
// resolver) no exige de qué flujo vino el link.
describe('_FILTRO_LINK_ATRAPADO', () => {
  test('ya no exige conciliacionFinalizadaAt', () => {
    expect(router._FILTRO_LINK_ATRAPADO).not.toHaveProperty('conciliacionFinalizadaAt');
  });

  test('solo exige checkpoint avanzado + folioFiscal sin resolver', () => {
    expect(router._FILTRO_LINK_ATRAPADO).toEqual({
      recomputedFormasPagoAt: { $ne: null },
      folioFiscal:            { $in: [null, ''] },
    });
  });
});

// claveTagsIdentidad — conciliacion-manual-cxc-tags-identidad (PR1, spec
// kore-identity-tags-config, Requirement: Literal Mechanical Key Normalization): transformación
// mecánica y literal del nombre de una forma de pago de Kore a la clave de Configuraciones
// Globales que la representa. Nunca se omite ni abrevia una palabra.
describe('claveTagsIdentidad', () => {
  test('nombre con acento y multi-palabra: ningún caracter se pierde (scenario del spec)', () => {
    expect(router._claveTagsIdentidad('DEPÓSITO EN EFECTIVO')).toBe('TAGS_IDENTIDAD_DEPOSITO_EN_EFECTIVO');
  });

  test('nombre simple sin acentos ni espacios', () => {
    expect(router._claveTagsIdentidad('Transferencia')).toBe('TAGS_IDENTIDAD_TRANSFERENCIA');
  });

  test('Ñ se normaliza a N (transliteración mecánica, no se omite la palabra)', () => {
    expect(router._claveTagsIdentidad('Depósito Señas')).toBe('TAGS_IDENTIDAD_DEPOSITO_SENAS');
  });

  test('puntuación arbitraria se reemplaza por guion bajo, uno por caracter', () => {
    expect(router._claveTagsIdentidad('Cheque (nominativo)')).toBe('TAGS_IDENTIDAD_CHEQUE__NOMINATIVO_');
  });
});

// refrescarTagsIdentidad — carga el snapshot del módulo (_tagsIdentidad) desde Configuraciones
// Globales. Nunca tira: cualquier falla de lectura o JSON inválido deja esa clave en null
// (fallback hardcodeado), nunca interrumpe la carga de las demás formas de pago.
describe('refrescarTagsIdentidad', () => {
  afterEach(() => {
    router._setTagsIdentidadParaTest(null);
    jest.clearAllMocks();
  });

  test('carga y parsea un JSON array válido de "Tag:rol" para las 3 formas de pago soportadas', async () => {
    globalConfigService.getValue.mockResolvedValue(
      JSON.stringify(['Numo:autorizacion', 'Numo:folio', 'Aut:folio_contiene', 'Aut:autorizacion', 'Num Recibo:folio']),
    );

    await router._refrescarTagsIdentidad();

    expect(globalConfigService.getValue).toHaveBeenCalledWith('bancos', 'TAGS_IDENTIDAD_TRANSFERENCIA');
    expect(globalConfigService.getValue).toHaveBeenCalledWith('bancos', 'TAGS_IDENTIDAD_DEPOSITO_EN_EFECTIVO');
    expect(globalConfigService.getValue).toHaveBeenCalledWith('bancos', 'TAGS_IDENTIDAD_CHEQUE');
    expect(router._entradasTagsIdentidadParaTest('Transferencia')).toEqual([
      { tag: 'Numo', rol: 'autorizacion' },
      { tag: 'Numo', rol: 'folio' },
      { tag: 'Aut', rol: 'folio_contiene' },
      { tag: 'Aut', rol: 'autorizacion' },
      { tag: 'Num Recibo', rol: 'folio' },
    ]);
  });

  test('fila ausente en Configuraciones Globales (getValue rechaza) -> null para esa clave, no tira', async () => {
    globalConfigService.getValue.mockRejectedValue(new Error('No existe la configuración'));

    await expect(router._refrescarTagsIdentidad()).resolves.toBeUndefined();
    expect(router._entradasTagsIdentidadParaTest('Transferencia')).toBeNull();
  });

  test('JSON inválido -> null para esa clave, no tira (fallback hardcodeado)', async () => {
    globalConfigService.getValue.mockResolvedValue('{esto no es un array de json}');

    await router._refrescarTagsIdentidad();

    expect(router._entradasTagsIdentidadParaTest('Transferencia')).toBeNull();
  });

  test('entrada con rol desconocido -> null para esa clave completa (no matchea parcial)', async () => {
    globalConfigService.getValue.mockResolvedValue(JSON.stringify(['Numo:rol_inventado']));

    await router._refrescarTagsIdentidad();

    expect(router._entradasTagsIdentidadParaTest('Transferencia')).toBeNull();
  });
});

// _movimientosKoreDesde — koreId (conciliacion-manual-cxc-tags-identidad, PR1, Phase 2.4):
// aditivo — no cambia ningún otro campo del snapshot ya existente.
describe('_movimientosKoreDesde — koreId', () => {
  test('usa String(m.id) cuando Kore trae id', () => {
    const raw0 = { movimientos: [{ id: 'cargo-original' }, { id: 123456, serie: 'A', folio: '001', total: 100 }] };
    const resultado = router._movimientosKoreDesde(raw0);
    expect(resultado).toHaveLength(1); // el primero (cargo original) se descarta, como ya hacía antes
    expect(resultado[0].koreId).toBe('123456');
  });

  test('fallback a `${serie}-${folio}` cuando Kore no trae id', () => {
    const raw0 = { movimientos: [{ id: 'cargo-original' }, { serie: 'ABO', folio: '000777', total: 50 }] };
    const resultado = router._movimientosKoreDesde(raw0);
    expect(resultado[0].koreId).toBe('ABO-000777');
  });
});

// Tag matching config-driven — conciliacion-manual-cxc-tags-identidad (PR1, Phase 2.2/2.3):
// parity test — con el snapshot en null (nunca refrescado) o con la config seteada EXACTAMENTE
// al default union que seed-global-config-banks.js siembra, el resultado de
// _tieneTagIdentidadPropia/_perteneceAEsteMovimiento/_esLineaMultiDeposito debe ser IDÉNTICO —
// la config-driven path con el union default debe reproducir el comportamiento hardcodeado
// bit a bit (spec kore-identity-tags-config, Requirement: Fallback On Missing Or Invalid Config
// + Non-Destructive Seeding "mismos 3 tags/roles por forma de pago que ya existen hoy").
describe('Tag matching — paridad snapshot null vs union default sembrado', () => {
  const UNION_DEFAULT = ['Numo:autorizacion', 'Numo:folio', 'Aut:folio_contiene', 'Aut:autorizacion', 'Num Recibo:folio'];

  afterEach(() => {
    router._setTagsIdentidadParaTest(null);
  });

  function conUnionDefaultSeteado(fn) {
    router._setTagsIdentidadParaTest(null);
    const resultadoNull = fn();
    router._setTagsIdentidadParaTest({
      TAGS_IDENTIDAD_TRANSFERENCIA:        UNION_DEFAULT.map(e => { const [tag, rol] = e.split(':'); return { tag, rol }; }),
      TAGS_IDENTIDAD_DEPOSITO_EN_EFECTIVO: UNION_DEFAULT.map(e => { const [tag, rol] = e.split(':'); return { tag, rol }; }),
      TAGS_IDENTIDAD_CHEQUE:               UNION_DEFAULT.map(e => { const [tag, rol] = e.split(':'); return { tag, rol }; }),
    });
    const resultadoUnion = fn();
    return { resultadoNull, resultadoUnion };
  }

  test('_tieneTagIdentidadPropia — Transferencia con tag Numo', () => {
    const fp = { nombreFormaPago: 'Transferencia', adicionales: [{ nombre: 'Numo', valor: '044785' }] };
    const { resultadoNull, resultadoUnion } = conUnionDefaultSeteado(() => router._tieneTagIdentidadPropia(fp));
    expect(resultadoNull).toBe(true);
    expect(resultadoUnion).toBe(true);
  });

  test('_tieneTagIdentidadPropia — forma de pago sin ningún tag conocido', () => {
    const fp = { nombreFormaPago: 'Transferencia', adicionales: [{ nombre: 'OtroCampo', valor: 'x' }] };
    const { resultadoNull, resultadoUnion } = conUnionDefaultSeteado(() => router._tieneTagIdentidadPropia(fp));
    expect(resultadoNull).toBe(false);
    expect(resultadoUnion).toBe(false);
  });

  test('_perteneceAEsteMovimiento — Transferencia, Numo=autorización bancaria', () => {
    const fp = { nombreFormaPago: 'Transferencia', adicionales: [{ nombre: 'Numo', valor: '044785' }] };
    const mov = { numeroAutorizacion: '044785', folio: '000111' };
    const { resultadoNull, resultadoUnion } = conUnionDefaultSeteado(() => router._perteneceAEsteMovimiento(fp, mov));
    expect(resultadoNull).toBe(true);
    expect(resultadoUnion).toBe(true);
  });

  test('_perteneceAEsteMovimiento — Depósito en efectivo, Num Recibo=folio (convención propia)', () => {
    const fp = { nombreFormaPago: 'Depósito en efectivo', adicionales: [{ nombre: 'Num Recibo', valor: '000222' }] };
    const mov = { numeroAutorizacion: null, folio: '000222' };
    const { resultadoNull, resultadoUnion } = conUnionDefaultSeteado(() => router._perteneceAEsteMovimiento(fp, mov));
    expect(resultadoNull).toBe(true);
    expect(resultadoUnion).toBe(true);
  });

  test('_perteneceAEsteMovimiento — Cheque, Aut=autorización bancaria (convención invertida)', () => {
    const fp = { nombreFormaPago: 'Cheque', adicionales: [{ nombre: 'Aut', valor: '099887' }] };
    const mov = { numeroAutorizacion: '099887', folio: '000333' };
    const { resultadoNull, resultadoUnion } = conUnionDefaultSeteado(() => router._perteneceAEsteMovimiento(fp, mov));
    expect(resultadoNull).toBe(true);
    expect(resultadoUnion).toBe(true);
  });

  test('_perteneceAEsteMovimiento — ningún tag coincide -> false en ambos caminos', () => {
    const fp = { nombreFormaPago: 'Transferencia', adicionales: [{ nombre: 'Numo', valor: '000000' }] };
    const mov = { numeroAutorizacion: '999999', folio: '888888' };
    const { resultadoNull, resultadoUnion } = conUnionDefaultSeteado(() => router._perteneceAEsteMovimiento(fp, mov));
    expect(resultadoNull).toBe(false);
    expect(resultadoUnion).toBe(false);
  });

  test('_esLineaMultiDeposito — Numo con lista de 2+ autorizaciones (línea combinada)', () => {
    const fp = { nombreFormaPago: 'Transferencia', adicionales: [{ nombre: 'Numo', valor: '044785,044571' }] };
    const { resultadoNull, resultadoUnion } = conUnionDefaultSeteado(() => router._esLineaMultiDeposito(fp));
    expect(resultadoNull).toBe(true);
    expect(resultadoUnion).toBe(true);
  });

  test('_esLineaMultiDeposito — Num Recibo nunca cuenta como multi-depósito (solo rol folio)', () => {
    const fp = { nombreFormaPago: 'Depósito en efectivo', adicionales: [{ nombre: 'Num Recibo', valor: '000222,000333' }] };
    const { resultadoNull, resultadoUnion } = conUnionDefaultSeteado(() => router._esLineaMultiDeposito(fp));
    expect(resultadoNull).toBe(false);
    expect(resultadoUnion).toBe(false);
  });

  test('forma de pago SIN config (no es de las 3 soportadas) -> siempre cae al fallback hardcodeado', () => {
    const fp = { nombreFormaPago: 'Tarjeta de crédito', adicionales: [{ nombre: 'Numo', valor: '044785' }] };
    router._setTagsIdentidadParaTest({
      TAGS_IDENTIDAD_TRANSFERENCIA: [{ tag: 'Numo', rol: 'autorizacion' }],
    });
    // 'Tarjeta de crédito' no tiene entrada propia en el snapshot (solo Transferencia la
    // tiene) -> _entradasTagsIdentidadPara devuelve null para esta fp -> fallback hardcodeado,
    // que SÍ reconoce el tag 'Numo' sin importar la forma de pago.
    expect(router._tieneTagIdentidadPropia(fp)).toBe(true);
  });
});

// GET /cuentas-pendientes — cobertura mínima de permisos (banks:erp:read,
// banks:erp:anticipos, banks:ficha) confirmada como faltante en la revisión 4R 2026-08-07.
describe('GET /cuentas-pendientes', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('GET /cuentas-pendientes responde 403 sin banks:erp:read', async () => {
    const res = await request(app)
      .get('/cuentas-pendientes')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([PERMISSIONS.BANKS_ERP_READ]);
  });

  test('GET /cuentas-pendientes?origen=anticipo responde 403 con banks:erp:read pero sin banks:erp:anticipos', async () => {
    rbacStore.hasPermission.mockResolvedValue(false);

    const res = await request(app)
      .get('/cuentas-pendientes?origen=anticipo')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ERP_READ]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([PERMISSIONS.BANKS_ERP_ANTICIPOS]);
    expect(rbacStore.hasPermission).toHaveBeenCalledWith(
      'test-role', PERMISSIONS.BANKS_ERP_ANTICIPOS, [],
    );
  });

  test('GET /cuentas-pendientes sin estadoCobro=pendiente responde 403 con banks:erp:read pero sin banks:erp:solo-pendientes', async () => {
    rbacStore.hasPermission.mockResolvedValue(false);

    const res = await request(app)
      .get('/cuentas-pendientes')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ERP_READ]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([PERMISSIONS.BANKS_ERP_SOLO_PENDIENTES]);
    expect(rbacStore.hasPermission).toHaveBeenCalledWith(
      'test-role', PERMISSIONS.BANKS_ERP_SOLO_PENDIENTES, [],
    );
  });

  test('GET /cuentas-pendientes?estadoCobro=pendiente NO exige banks:erp:solo-pendientes ("Solo pendientes" marcado)', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });

    const res = await request(app)
      .get('/cuentas-pendientes?estadoCobro=pendiente')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ERP_READ]));

    expect(res.status).toBe(200);
    expect(rbacStore.hasPermission).not.toHaveBeenCalled();
  });

  test('GET /cuentas-pendientes sin estadoCobro, con banks:erp:solo-pendientes: pasa el gate', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });

    const res = await request(app)
      .get('/cuentas-pendientes')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ERP_READ]));

    expect(res.status).toBe(200);
    expect(rbacStore.hasPermission).toHaveBeenCalledWith(
      'test-role', PERMISSIONS.BANKS_ERP_SOLO_PENDIENTES, [],
    );
  });

  // Regresión real encontrada en revisión (2026-11-30): el switch "Solo anticipos" manda
  // la request sin estadoCobro (igual que "Solo pendientes" desmarcado), pero ya tiene su
  // propio permiso independiente (banks:erp:anticipos) — exigir TAMBIÉN
  // banks:erp:solo-pendientes rompía este switch para cobranza/contabilidad (lo tienen en
  // producción, pero no banks:erp:solo-pendientes).
  test('GET /cuentas-pendientes?origen=anticipo sin estadoCobro, con banks:erp:anticipos pero SIN banks:erp:solo-pendientes: pasa el gate (no exige también solo-pendientes)', async () => {
    rbacStore.hasPermission.mockImplementation(
      async (_role, permission) => permission === PERMISSIONS.BANKS_ERP_ANTICIPOS,
    );
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });

    const res = await request(app)
      .get('/cuentas-pendientes?origen=anticipo')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ERP_READ]));

    expect(res.status).toBe(200);
    expect(rbacStore.hasPermission).toHaveBeenCalledWith(
      'test-role', PERMISSIONS.BANKS_ERP_ANTICIPOS, [],
    );
    expect(rbacStore.hasPermission).not.toHaveBeenCalledWith(
      'test-role', PERMISSIONS.BANKS_ERP_SOLO_PENDIENTES, expect.anything(),
    );
  });
});

// GET /transferencias-cajas — solo trae los datos crudos de Kore (transferencias internas
// entre cajas), sin ninguna lógica de matching contra BankMovement (fase posterior).
describe('GET /transferencias-cajas', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:transferencias-caja', async () => {
    const res = await request(app)
      .get('/transferencias-cajas')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]);
    expect(koreCaja.buscarTransferenciasCajas).not.toHaveBeenCalled();
  });

  test('pasa fechaDesde/fechaHasta a buscarTransferenciasCajas y devuelve los datos crudos mapeados', async () => {
    koreCaja.buscarTransferenciasCajas.mockResolvedValue({
      raw: [{
        id: '6a97291ab6007400011db828', monto: 1500, estatus: 'RECIBIDO',
        cajaOrigenId: '62cdb5782d75cf00018309da', nombreCajaOrigen: 'CAJA SILVA', almacenCajaOrigen: 'A0',
        cajaDestinoId: '6a7b7d115f9c490001f589a8', nombreCajaDestino: 'CAJA - HECTOR', almacenCajaDestino: 'A0',
        sessionOrigenId: '6a831ed77a16ce000158fba5', sessionDestinoId: '6a972934b6007400011db834',
        formaPago: '5f85d826acfcf300018a088a', nombreFormaPago: 'EFECTIVO',
        solicito: '602ec3ccb0aeec0001a58200', nombreSolicito: 'CARLOS MARTINEZ SILVA',
        recibio: '6a7a0e9cfe132d0001cfab40', nombreRecibio: 'ROBERTO HECTOR CORONA QUINTAS',
        autorizo: '', nombreAutorizo: '',
        fechaSolicitud: '2026-09-01T19:35:54.606037Z', fechaRecepcion: '2026-09-01T19:36:32.057614Z',
        observacion: 'FONDO INICIAL 1500, dotación por traslado',
        idTipoTransferencia: '6573be21a19c710001571324', nombreTipoTransferencia: 'INICIO DE SESIÓN',
      }],
    });

    const res = await request(app)
      .get('/transferencias-cajas')
      .query({ fechaDesde: '2026-09-01T00:00:00Z', fechaHasta: '2026-09-01T23:59:59Z' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(koreCaja.buscarTransferenciasCajas).toHaveBeenCalledWith({
      fechaDesde: '2026-09-01T00:00:00Z', fechaHasta: '2026-09-01T23:59:59Z',
    });
    expect(res.body.total).toBe(1);
    expect(res.body.data[0]).toMatchObject({
      id: '6a97291ab6007400011db828', monto: 1500, estatus: 'RECIBIDO',
      nombreCajaOrigen: 'CAJA SILVA', nombreCajaDestino: 'CAJA - HECTOR',
      nombreFormaPago: 'EFECTIVO', nombreTipoTransferencia: 'INICIO DE SESIÓN',
    });
  });

  test('responde 503 si el ERP no está configurado en este ambiente', async () => {
    koreCaja.buscarTransferenciasCajas.mockRejectedValue(new Error('No existe la configuración kore.CAJA_BASE_URL'));

    const res = await request(app)
      .get('/transferencias-cajas')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(503);
  });
});

// POST /transferencias-cajas/sincronizar-manual — pedido del usuario: sincronización con
// fechaDesde/fechaHasta a mano. 2026-09-03: banks:admin -> banks:transferencias-caja (mismo
// permiso que el resto de la sección, admin-only por ahora de cualquier forma).
describe('POST /transferencias-cajas/sincronizar-manual', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:transferencias-caja', async () => {
    const res = await request(app)
      .post('/transferencias-cajas/sincronizar-manual')
      .send({ fechaDesde: '2020-01-01T00:00:00Z', fechaHasta: '2020-01-31T23:59:59Z' })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(sincronizarTransferenciasCajasManual).not.toHaveBeenCalled();
  });

  test('delega en sincronizarTransferenciasCajasManual con las fechas del body', async () => {
    sincronizarTransferenciasCajasManual.mockResolvedValue({ sincronizadas: 3, descartadas: 1, rango: {} });

    const res = await request(app)
      .post('/transferencias-cajas/sincronizar-manual')
      .send({ fechaDesde: '2020-01-01T00:00:00Z', fechaHasta: '2020-01-31T23:59:59Z' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(sincronizarTransferenciasCajasManual).toHaveBeenCalledWith({
      fechaDesde: '2020-01-01T00:00:00Z', fechaHasta: '2020-01-31T23:59:59Z',
    });
    expect(res.body.sincronizadas).toBe(3);
  });

  test('400 si faltan las fechas', async () => {
    sincronizarTransferenciasCajasManual.mockRejectedValue(new Error('Se requieren fechaDesde y fechaHasta.'));

    const res = await request(app)
      .post('/transferencias-cajas/sincronizar-manual')
      .send({})
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(400);
  });

  test('409 si ya hay una sincronización manual en curso', async () => {
    sincronizarTransferenciasCajasManual.mockRejectedValue(new Error('Ya hay una sincronización manual de transferencias de caja en curso.'));

    const res = await request(app)
      .post('/transferencias-cajas/sincronizar-manual')
      .send({ fechaDesde: '2020-01-01T00:00:00Z', fechaHasta: '2020-01-31T23:59:59Z' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(409);
  });
});

// GET /transferencias-cajas/bandeja — Fase D: pendientes con candidatos (Fase C, en vivo).
// (2026-09-02: se eliminó el apartado de huérfanas — pedido explícito del usuario.)
describe('GET /transferencias-cajas/bandeja', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:transferencias-caja', async () => {
    const res = await request(app)
      .get('/transferencias-cajas/bandeja')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(CajaTransferencia.find).not.toHaveBeenCalled();
  });

  test('devuelve pendientes con sus candidatos calculados (batch, 2026-09-14 — antes N llamadas a buscarCandidatos, ahora 1 sola a buscarCandidatosBatch)', async () => {
    const pendiente = { _id: 't-1', estatusMatch: 'pendiente', monto: 1500 };
    CajaTransferencia.find = jest.fn(() => ({
      sort: jest.fn(() => ({
        lean: jest.fn().mockResolvedValue([pendiente]),
      })),
    }));
    buscarCandidatosBatch.mockResolvedValue(new Map([['t-1', [[{ _id: 'mov-1' }]]]]));

    const res = await request(app)
      .get('/transferencias-cajas/bandeja')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(buscarCandidatosBatch).toHaveBeenCalledTimes(1);
    expect(buscarCandidatosBatch).toHaveBeenCalledWith([pendiente]);
    expect(res.body.pendientes).toEqual([{ transferencia: pendiente, candidatos: [[{ _id: 'mov-1' }]] }]);
    expect(res.body.huerfanas).toBeUndefined();
  });

  test('transferencia sin entrada en el Map (defensivo): candidatos []', async () => {
    const pendiente = { _id: 't-2', estatusMatch: 'pendiente', monto: 500 };
    CajaTransferencia.find = jest.fn(() => ({
      sort: jest.fn(() => ({
        lean: jest.fn().mockResolvedValue([pendiente]),
      })),
    }));
    buscarCandidatosBatch.mockResolvedValue(new Map());

    const res = await request(app)
      .get('/transferencias-cajas/bandeja')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(res.body.pendientes).toEqual([{ transferencia: pendiente, candidatos: [] }]);
  });
});

// POST /transferencias-cajas/:id/confirmar — Fase D. 2026-09-03: ahora SÍ lleva permit()
// propio (banks:transferencias-caja) — antes se dejaba sin permit() a propósito porque
// setErpIds() ya exige banks:erp:link/banks:cobro internamente, pero el usuario pidió
// explícitamente acotar TODA la sección a admin (ver comentario en erp.routes.js).
describe('POST /transferencias-cajas/:id/confirmar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:transferencias-caja', async () => {
    const res = await request(app)
      .post('/transferencias-cajas/t-1/confirmar')
      .send({ movementIds: ['mov-1'] })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(confirmarMatch).not.toHaveBeenCalled();
  });

  test('delega en confirmarMatch con los movementIds del body y el usuario autenticado', async () => {
    confirmarMatch.mockResolvedValue({ transferencia: { _id: 't-1', estatusMatch: 'matcheada' }, movimientos: [] });

    const res = await request(app)
      .post('/transferencias-cajas/t-1/confirmar')
      .send({ movementIds: ['mov-1', 'mov-2'] })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(confirmarMatch).toHaveBeenCalledWith('t-1', ['mov-1', 'mov-2'], expect.objectContaining({ _id: 'user-test' }));
    expect(res.body.transferencia.estatusMatch).toBe('matcheada');
  });

  test('propaga el status code de un error de negocio (ej. ConflictError) a la respuesta', async () => {
    const { ConflictError } = require('../../../shared/errors/AppError');
    confirmarMatch.mockRejectedValue(new ConflictError('El movimiento ya tiene un ID ERP vinculado'));

    const res = await request(app)
      .post('/transferencias-cajas/t-1/confirmar')
      .send({ movementIds: ['mov-1'] })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(409);
  });
});

// POST /transferencias-cajas/:id/descartar-manual — pedido explícito del usuario
// 2026-09-10: descarta manualmente una transferencia 'pendiente' sin candidatos. Mismo
// permiso que el resto de la sección (banks:transferencias-caja, admin-only por ahora).
describe('POST /transferencias-cajas/:id/descartar-manual', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:transferencias-caja', async () => {
    const res = await request(app)
      .post('/transferencias-cajas/t-1/descartar-manual')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(descartarManual).not.toHaveBeenCalled();
  });

  test('delega en descartarManual con el id y el usuario autenticado', async () => {
    descartarManual.mockResolvedValue({ transferencia: { _id: 't-1', estatusMatch: 'descartada-manual' } });

    const res = await request(app)
      .post('/transferencias-cajas/t-1/descartar-manual')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(descartarManual).toHaveBeenCalledWith('t-1', expect.objectContaining({ _id: 'user-test' }));
    expect(res.body.transferencia.estatusMatch).toBe('descartada-manual');
  });

  test('propaga el status code de un error de negocio (ej. ConflictError) a la respuesta', async () => {
    const { ConflictError } = require('../../../shared/errors/AppError');
    descartarManual.mockRejectedValue(new ConflictError('Esta transferencia ya tiene candidato(s) para revisar'));

    const res = await request(app)
      .post('/transferencias-cajas/t-1/descartar-manual')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(409);
  });
});

// ── Ficha de efectivo: transferencias (2026-12-17, roadmap avisado por el usuario) ─────────
// Reemplazo de transferencias-cajas: mismo permiso banks:transferencias-caja, mismo criterio
// de test (solo cableado HTTP — la lógica de cada service tiene sus propios tests unitarios).
describe('POST /fichas-efectivo-transferencias/sincronizar-manual', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:transferencias-caja', async () => {
    const res = await request(app)
      .post('/fichas-efectivo-transferencias/sincronizar-manual')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(sincronizarFichaEfectivoTransferencias).not.toHaveBeenCalled();
  });

  test('delega en sincronizarPendientes y devuelve su resultado', async () => {
    sincronizarFichaEfectivoTransferencias.mockResolvedValue({ nuevos: 3 });

    const res = await request(app)
      .post('/fichas-efectivo-transferencias/sincronizar-manual')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ nuevos: 3 });
  });
});

describe('GET /fichas-efectivo-transferencias/bandeja', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:transferencias-caja', async () => {
    const res = await request(app)
      .get('/fichas-efectivo-transferencias/bandeja')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(FichaEfectivoMatch.find).not.toHaveBeenCalled();
  });

  test('sincroniza primero y luego devuelve pendientes con sus candidatos calculados', async () => {
    const pendiente = { _id: 'm-1', estatusMatch: 'pendiente', importe: 1500 };
    sincronizarFichaEfectivoTransferencias.mockResolvedValue({ nuevos: 0 });
    FichaEfectivoMatch.find = jest.fn(() => ({
      sort: jest.fn(() => ({
        lean: jest.fn().mockResolvedValue([pendiente]),
      })),
    }));
    buscarCandidatosFichaEfectivoTransferencias.mockResolvedValue(new Map([['m-1', [[{ _id: 'mov-1' }]]]]));

    const res = await request(app)
      .get('/fichas-efectivo-transferencias/bandeja')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(sincronizarFichaEfectivoTransferencias).toHaveBeenCalledTimes(1);
    expect(buscarCandidatosFichaEfectivoTransferencias).toHaveBeenCalledWith([pendiente]);
    expect(res.body.pendientes).toEqual([{ match: pendiente, candidatos: [[{ _id: 'mov-1' }]] }]);
  });

  test('match sin entrada en el Map (defensivo): candidatos []', async () => {
    const pendiente = { _id: 'm-2', estatusMatch: 'pendiente', importe: 500 };
    sincronizarFichaEfectivoTransferencias.mockResolvedValue({ nuevos: 0 });
    FichaEfectivoMatch.find = jest.fn(() => ({
      sort: jest.fn(() => ({
        lean: jest.fn().mockResolvedValue([pendiente]),
      })),
    }));
    buscarCandidatosFichaEfectivoTransferencias.mockResolvedValue(new Map());

    const res = await request(app)
      .get('/fichas-efectivo-transferencias/bandeja')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(res.body.pendientes).toEqual([{ match: pendiente, candidatos: [] }]);
  });
});

describe('POST /fichas-efectivo-transferencias/:id/confirmar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:transferencias-caja', async () => {
    const res = await request(app)
      .post('/fichas-efectivo-transferencias/m-1/confirmar')
      .send({ movementIds: ['mov-1'] })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(confirmarMatchFichaEfectivoTransferencia).not.toHaveBeenCalled();
  });

  test('delega en confirmarMatch con los movementIds del body y el usuario autenticado', async () => {
    confirmarMatchFichaEfectivoTransferencia.mockResolvedValue({ match: { _id: 'm-1', estatusMatch: 'matcheada' }, movimientos: [] });

    const res = await request(app)
      .post('/fichas-efectivo-transferencias/m-1/confirmar')
      .send({ movementIds: ['mov-a', 'mov-b'] })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(confirmarMatchFichaEfectivoTransferencia).toHaveBeenCalledWith('m-1', ['mov-a', 'mov-b'], expect.objectContaining({ _id: 'user-test' }));
    expect(res.body.match.estatusMatch).toBe('matcheada');
  });

  test('propaga el status code de un error de negocio (ej. ConflictError) a la respuesta', async () => {
    const { ConflictError } = require('../../../shared/errors/AppError');
    confirmarMatchFichaEfectivoTransferencia.mockRejectedValue(new ConflictError('El movimiento ya tiene un ID ERP vinculado'));

    const res = await request(app)
      .post('/fichas-efectivo-transferencias/m-1/confirmar')
      .send({ movementIds: ['mov-1'] })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(409);
  });
});

describe('POST /fichas-efectivo-transferencias/:id/descartar-manual', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:transferencias-caja', async () => {
    const res = await request(app)
      .post('/fichas-efectivo-transferencias/m-1/descartar-manual')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(descartarManualFichaEfectivoTransferencia).not.toHaveBeenCalled();
  });

  test('delega en descartarManual con el id y el usuario autenticado', async () => {
    descartarManualFichaEfectivoTransferencia.mockResolvedValue({ match: { _id: 'm-1', estatusMatch: 'descartada-manual' } });

    const res = await request(app)
      .post('/fichas-efectivo-transferencias/m-1/descartar-manual')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(200);
    expect(descartarManualFichaEfectivoTransferencia).toHaveBeenCalledWith('m-1', expect.objectContaining({ _id: 'user-test' }));
    expect(res.body.match.estatusMatch).toBe('descartada-manual');
  });

  test('propaga el status code de un error de negocio (ej. ConflictError) a la respuesta', async () => {
    const { ConflictError } = require('../../../shared/errors/AppError');
    descartarManualFichaEfectivoTransferencia.mockRejectedValue(new ConflictError('Este match ya tiene candidato(s) para revisar'));

    const res = await request(app)
      .post('/fichas-efectivo-transferencias/m-1/descartar-manual')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_TRANSFERENCIAS_CAJA]));

    expect(res.status).toBe(409);
  });
});

// GET /netpay/transacciones — Fase 1 de la sección Netpay: solo cablea permiso/params,
// la lógica de agregación (totales/porAlmacen) ya se cubre en
// netpay-transacciones.service.test.js.
describe('GET /netpay/transacciones', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .get('/netpay/transacciones')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([PERMISSIONS.BANKS_NETPAY]);
    expect(consultarTransaccionesNetpay).not.toHaveBeenCalled();
  });

  test('pasa responseCode/almacenes y devuelve el resultado del service tal cual', async () => {
    const resultado = {
      transacciones: [{ ID: 603, amount: 2495.44, commission: 28.65763296, almacen: 'A0' }],
      totales: { monto: 2495.44, comision: 28.65763296, neto: 2466.78236704 },
      porAlmacen: [{ almacen: 'A0', totalMonto: 2495.44, totalComision: 28.65763296, neto: 2466.78236704 }],
    };
    consultarTransaccionesNetpay.mockResolvedValue(resultado);

    const res = await request(app)
      .get('/netpay/transacciones')
      .query({ responseCode: '00', almacenes: 'A0,N0', dateFrom: '2026-09-04T00:00:00Z', dateTo: '2026-09-04T23:59:59Z' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(consultarTransaccionesNetpay).toHaveBeenCalledWith({
      responseCode: '00', almacenes: 'A0,N0', dateFrom: '2026-09-04T00:00:00Z', dateTo: '2026-09-04T23:59:59Z',
    });
    expect(res.body).toEqual(resultado);
  });

  // 2026-09-15: terminalID agregado — primer paso hacia el matching contra
  // BankMovement, confirmado por el usuario contra Kore real vía Insomnia.
  test('pasa terminalID al service', async () => {
    consultarTransaccionesNetpay.mockResolvedValue({ transacciones: [], totales: { monto: 0, comision: 0, neto: 0 }, porAlmacen: [] });

    const res = await request(app)
      .get('/netpay/transacciones')
      .query({ terminalID: '2840403056' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(consultarTransaccionesNetpay).toHaveBeenCalledWith(
      expect.objectContaining({ terminalID: '2840403056' }),
    );
  });

  test('pasa status al service', async () => {
    consultarTransaccionesNetpay.mockResolvedValue({ transacciones: [], totales: { monto: 0, comision: 0, neto: 0 }, porAlmacen: [] });

    const res = await request(app)
      .get('/netpay/transacciones')
      .query({ status: 'completed' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(consultarTransaccionesNetpay).toHaveBeenCalledWith(
      expect.objectContaining({ status: 'completed' }),
    );
  });
});

// GET /netpay/bandeja — netpay-matching-v2 (design.md API table: "Modified: reads persisted
// buckets only, no call to Kore"). Ya NO agrupa transacciones en vivo (netpay-match.service.js
// #obtenerBandejaNetpay, ya no se llama desde acá) — solo lista los NetpayMatch YA evaluados
// por POST .../evaluar, filtrando por dateFrom/dateTo/terminalID/estatus.
describe('GET /netpay/bandeja', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
    // Cadena real del handler: .populate().sort().lean() (ver erp.routes.js, punto (c) de
    // las mejoras a Netpay-matching-v2) — el mock debe encadenar los 3 métodos en ese orden.
    NetpayMatch.find = jest.fn(() => ({
      populate: jest.fn(() => ({ sort: jest.fn(() => ({ lean: jest.fn().mockResolvedValue([]) })) })),
    }));
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app).get('/netpay/bandeja').set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(NetpayMatch.find).not.toHaveBeenCalled();
    expect(consultarTransaccionesNetpay).not.toHaveBeenCalled();
  });

  test('sin filtros: lista todos los buckets persistidos, NUNCA llama a Kore', async () => {
    const bucket = { _id: 'nm-1', terminalID: 'T1', estatusMatch: 'discrepancia' };
    NetpayMatch.find = jest.fn(() => ({
      populate: jest.fn(() => ({ sort: jest.fn(() => ({ lean: jest.fn().mockResolvedValue([bucket]) })) })),
    }));

    const res = await request(app)
      .get('/netpay/bandeja')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ buckets: [bucket] });
    expect(consultarTransaccionesNetpay).not.toHaveBeenCalled();
  });

  test('filtra por dateFrom/dateTo/terminalID/estatus', async () => {
    const res = await request(app)
      .get('/netpay/bandeja')
      .query({ dateFrom: '2026-09-01', dateTo: '2026-09-10', terminalID: 'T1', estatus: 'discrepancia' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    const filtro = NetpayMatch.find.mock.calls[0][0];
    expect(filtro.terminalID).toBe('T1');
    expect(filtro.estatusMatch).toBe('discrepancia');
    expect(filtro.dia.$gte).toEqual(new Date('2026-09-01T00:00:00.000Z'));
    expect(filtro.dia.$lte).toEqual(new Date('2026-09-10T00:00:00.000Z'));
  });

  // Fix de revisión de riesgo (2026-10-07): antes un dateFrom/dateTo no parseable pasaba como
  // Invalid Date directo al filtro Mongo, sin aviso.
  test('dateFrom inválido: 400, nunca llega a Mongo', async () => {
    const res = await request(app)
      .get('/netpay/bandeja')
      .query({ dateFrom: 'no-es-una-fecha' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(400);
    expect(NetpayMatch.find).not.toHaveBeenCalled();
  });
});

// POST /netpay/bandeja/evaluar — netpay-matching-v2 (design.md API table: New; "When
// evaluation runs": "Explicit POST ... A GET must stay read-only"). Dispara
// netpay-evaluacion.service.js#evaluarRango sobre el rango/terminal pedido.
describe('POST /netpay/bandeja/evaluar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .post('/netpay/bandeja/evaluar')
      .send({ dateFrom: '2026-09-01', dateTo: '2026-09-10' })
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(evaluarRango).not.toHaveBeenCalled();
  });

  test('pasa dateFrom/dateTo/terminalID al service y devuelve el resultado tal cual', async () => {
    evaluarRango.mockResolvedValue({ evaluados: [{ _id: 'nm-1' }] });

    const res = await request(app)
      .post('/netpay/bandeja/evaluar')
      .send({ dateFrom: '2026-09-01', dateTo: '2026-09-10', terminalID: 'T1' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(evaluarRango).toHaveBeenCalledWith({ dateFrom: '2026-09-01', dateTo: '2026-09-10', terminalID: 'T1' });
    expect(res.body).toEqual({ evaluados: [{ _id: 'nm-1' }] });
  });

  // Fix (2026-09-29, pedido explícito del usuario): el tab "Matching" ahora comparte
  // responseCode/almacenes/status con "Consulta" — la ruta tiene que reenviarlos al service.
  test('pasa también responseCode/almacenes/status al service cuando vienen en el body', async () => {
    evaluarRango.mockResolvedValue({ evaluados: [] });

    const res = await request(app)
      .post('/netpay/bandeja/evaluar')
      .send({
        dateFrom: '2026-09-01', dateTo: '2026-09-10', terminalID: 'T1',
        responseCode: '00', almacenes: 'A0,N0', status: 'completed',
      })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(evaluarRango).toHaveBeenCalledWith({
      dateFrom: '2026-09-01', dateTo: '2026-09-10', terminalID: 'T1',
      responseCode: '00', almacenes: 'A0,N0', status: 'completed',
    });
  });
});

// POST /netpay/bandeja/:id/resolver — netpay-matching-v2 (design.md API table: New).
// Delegación pura al service (netpay-resolver.service.js#resolver tiene sus propios tests
// unitarios) — acá solo se cubre el cableado HTTP.
describe('POST /netpay/bandeja/:id/resolver', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .post('/netpay/bandeja/nm-1/resolver')
      .send({ justificacion: 'ok' })
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(resolverNetpayMatch).not.toHaveBeenCalled();
  });

  test('pasa id + justificacion + movementIds + usuario al service', async () => {
    resolverNetpayMatch.mockResolvedValue({ bucket: { _id: 'nm-1', estatusMatch: 'resuelto_manual' }, movimientos: [] });

    const res = await request(app)
      .post('/netpay/bandeja/nm-1/resolver')
      .send({ justificacion: 'ok', movementIds: ['mov-1'] })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(resolverNetpayMatch).toHaveBeenCalledWith(
      'nm-1', { justificacion: 'ok', movementIds: ['mov-1'] }, expect.objectContaining({ _id: 'user-test' }),
    );
    expect(res.body.bucket.estatusMatch).toBe('resuelto_manual');
  });

  test('propaga 400 de una justificación vacía (BadRequestError del service)', async () => {
    const { BadRequestError } = require('../../shared/errors/AppError');
    resolverNetpayMatch.mockRejectedValue(new BadRequestError('Se requiere una justificación.'));

    const res = await request(app)
      .post('/netpay/bandeja/nm-1/resolver')
      .send({ justificacion: '' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(400);
  });

  test('propaga 409 de un conflicto de negocio (ej. bucket no está en discrepancia)', async () => {
    const { ConflictError } = require('../../shared/errors/AppError');
    resolverNetpayMatch.mockRejectedValue(new ConflictError('Este bucket no está en discrepancia'));

    const res = await request(app)
      .post('/netpay/bandeja/nm-1/resolver')
      .send({ justificacion: 'ok' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(409);
  });
});

// POST /netpay/bandeja/:id/rechazar — netpay-matching-v2 (design.md API table: "Replaces
// /bandeja/descartar"). A diferencia del viejo /bandeja/descartar (terminalID+almacen+dia en
// el body), ahora identifica el bucket por :id, mismo criterio que el resto de la migración.
describe('POST /netpay/bandeja/:id/rechazar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .post('/netpay/bandeja/nm-1/rechazar')
      .send({ motivo: 'ya identificado a mano' })
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(rechazarNetpayMatch).not.toHaveBeenCalled();
  });

  test('pasa id + motivo + usuario al service', async () => {
    rechazarNetpayMatch.mockResolvedValue({ bucket: { _id: 'nm-1', estatusMatch: 'rechazado' } });

    const res = await request(app)
      .post('/netpay/bandeja/nm-1/rechazar')
      .send({ motivo: 'ya identificado a mano' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(rechazarNetpayMatch).toHaveBeenCalledWith(
      'nm-1', { motivo: 'ya identificado a mano' }, expect.objectContaining({ _id: 'user-test' }),
    );
  });
});

// GET /netpay/bandeja/:id/candidatos — netpay-matching-v2 (design.md API table: "New: all
// eligible movements in the window, sorted by |diff| (resolve dialog only)").
describe('GET /netpay/bandeja/:id/candidatos', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .get('/netpay/bandeja/nm-1/candidatos')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(candidatosNetpayMatch).not.toHaveBeenCalled();
  });

  test('no existe: propaga 404', async () => {
    const { NotFoundError } = require('../../shared/errors/AppError');
    candidatosNetpayMatch.mockRejectedValue(new NotFoundError('Bucket Netpay'));

    const res = await request(app)
      .get('/netpay/bandeja/nm-1/candidatos')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(404);
  });

  test('pasa el id y devuelve los candidatos tal cual', async () => {
    candidatosNetpayMatch.mockResolvedValue({ candidatos: [{ _id: 'mov-1', diferencia: 10 }] });

    const res = await request(app)
      .get('/netpay/bandeja/nm-1/candidatos')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(candidatosNetpayMatch).toHaveBeenCalledWith('nm-1');
    expect(res.body).toEqual({ candidatos: [{ _id: 'mov-1', diferencia: 10 }] });
  });
});

// Rutas ELIMINADAS (design.md API table: "POST /netpay/bandeja/confirmar,
// POST /netpay/reporte/:id/confirmar | Removed (candidate picker removed)"; "POST
// /netpay/bandeja/:id/rechazar | Replaces /bandeja/descartar") — el candidate picker manual
// (netpay-match-confirm.service.js#confirmarMatchNetpay/descartarMatchNetpay, ya removidos
// del service en PR2) ya no tiene ruta HTTP.
describe('rutas Netpay eliminadas (candidate picker manual, v1)', () => {
  let app;

  beforeEach(() => {
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('POST /netpay/bandeja/confirmar ya no existe (404)', async () => {
    const res = await request(app)
      .post('/netpay/bandeja/confirmar')
      .send({ terminalID: 'T1', dia: '2026-09-10', movementIds: ['mov-1'] })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));
    expect(res.status).toBe(404);
  });

  test('POST /netpay/bandeja/descartar ya no existe (404)', async () => {
    const res = await request(app)
      .post('/netpay/bandeja/descartar')
      .send({ terminalID: 'T1', dia: '2026-09-10' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));
    expect(res.status).toBe(404);
  });

  test('POST /netpay/reporte/:id/confirmar ya no existe (404)', async () => {
    const res = await request(app)
      .post('/netpay/reporte/r1/confirmar')
      .send({ movementId: 'mov-1' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));
    expect(res.status).toBe(404);
  });
});

// GET /cuenta-por-serie-folio — segunda parte del buscador de CFDI (2026-08-07): resuelve
// la CxC real de Kore por serie-folio antes de vincularla, en vez de confiar en el `total`
// del CFDI (que no refleja pagos parciales).
describe('GET /cuenta-por-serie-folio', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  // Addendum PR2 (permitAny compartido + fix de permiso): esta ruta ahora acepta
  // banks:cfdi:read O collections:shopify:write O collections:shopify:confirm (OR) — el
  // create-dialog de Numo-Shopify llama este endpoint directo sin tener (ni deber tener)
  // banks:cfdi:read, ver design.md "RBAC" y apply-progress "Open Question 2".
  test('responde 403 sin NINGUNO de los 3 permisos aceptados (banks:cfdi:read / collections:shopify:write / collections:shopify:confirm)', async () => {
    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'A0', folio: '260800216' })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([
      PERMISSIONS.BANKS_CFDI_READ,
      PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE,
      PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM,
    ]);
    expect(sincronizarCuentasPendientes).not.toHaveBeenCalled();
  });

  test('autoriza con SOLO collections:shopify:write (sin banks:cfdi:read) — create-dialog Numo-Shopify', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'A0', folio: '260800216' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE]));

    expect(res.status).toBe(404); // pasó el gate de permiso, llegó a la lógica (sin match en Kore)
    expect(sincronizarCuentasPendientes).toHaveBeenCalled();
  });

  test('autoriza con SOLO collections:shopify:confirm (sin banks:cfdi:read)', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'A0', folio: '260800216' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM]));

    expect(res.status).toBe(404);
    expect(sincronizarCuentasPendientes).toHaveBeenCalled();
  });

  test('responde 400 sin serie o sin folio', async () => {
    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'A0' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(400);
    expect(sincronizarCuentasPendientes).not.toHaveBeenCalled();
  });

  test('responde 404 si Kore no devuelve ninguna cuenta para esa serie-folio', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'A0', folio: '260800216' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(404);
  });

  test('calcula el rango de fecha del folio (YYMM) y devuelve la cuenta con saldoActual en vivo', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({
      raw: [{
        id: 'erp-1', serie: 'A0', folio: '1', serieExterna: 'A0', folioExterno: '260800216',
        folioFiscal: 'UUID-1', tipoPago: 'PPD', subtotal: 1000, impuesto: 160, total: 1160,
        saldoActual: 500, fechaVencimiento: null, nombrePersona: 'Cliente Test',
        nombreTipoMovimiento: 'Venta', personaId: 'p1', esAnticipo: false, origen: null,
      }],
    });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'A0', folio: '260800216' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(200);
    expect(sincronizarCuentasPendientes).toHaveBeenCalledWith({
      serieExterna: 'A0', folioExterno: '260800216',
      fechaDesde: '2026-08-01T00:00:00Z', fechaHasta: '2026-08-31T23:59:59Z',
    });
    // saldoActual viene de Kore EN VIVO (500), no del `total` que traería un CFDI (1160) —
    // es exactamente lo que este endpoint existe para garantizar.
    expect(res.body.saldoActual).toBe(500);
    expect(res.body.id).toBe('erp-1');
  });

  test('sin match exacto entre lo que devuelve Kore: responde 404, NUNCA vincula la primera cuenta que venga (sin fallback a raw[0])', async () => {
    // Bug real de revisión: la versión original caía a raw[0] si el .find() exacto
    // fallaba — esto simula que Kore devuelve una cuenta de OTRA serie-folio en la misma
    // ventana de fecha, y confirma que ya NO se vincula por error.
    sincronizarCuentasPendientes.mockResolvedValue({
      raw: [{ id: 'erp-otra', serie: 'B0', folio: '9', serieExterna: 'B0', folioExterno: '999999' }],
    });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'A0', folio: '260800216' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(404);
  });

  test('ventana normal vacía: reintenta con la ventana de spillover de fin de mes y encuentra la cuenta ahí', async () => {
    sincronizarCuentasPendientes
      .mockResolvedValueOnce({ raw: [] }) // ventana normal (agosto completo) — vacía
      .mockResolvedValueOnce({ // spillover (1 día de septiembre) — acá sí está
        raw: [{
          id: 'erp-spillover', serie: 'A0', folio: '1', serieExterna: 'A0', folioExterno: '260800216',
          total: 800, saldoActual: 800,
        }],
      });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'A0', folio: '260800216' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(200);
    expect(res.body.id).toBe('erp-spillover');
    expect(sincronizarCuentasPendientes).toHaveBeenCalledTimes(2);
    expect(sincronizarCuentasPendientes).toHaveBeenNthCalledWith(2, {
      serieExterna: 'A0', folioExterno: '260800216',
      fechaDesde: '2026-09-01T00:00:00.000Z', fechaHasta: '2026-09-01T23:59:59.000Z',
    });
  }, 10000);

  // Fallback nuevo (2026-08-10): factura YA LIQUIDADA (pagada al 100%) — Kore la excluye
  // por completo de /cuentas-pendientes sin importar el rango de fecha, así que raw0 nunca
  // aparece. Caso real: CFDI H0-260100639, pago 488.73 == total 488.73. Pedido explícito
  // del usuario: permitir vincular igual esa CxC ("es solo una relación simple"), sin
  // verificarla en vivo contra Kore.
  test('Kore sin match + CFDI local encontrado con erpId válido y sin cancelar -> 200 con saldoActual:0 y origen:cfdi_liquidado', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });
    CFDI.findOne.mockReturnValue({
      lean: jest.fn().mockResolvedValue({
        erpId:     'erp-liquidado-1',
        serie:     'H0',
        folio:     '260100639',
        uuid:      'UUID-LIQUIDADO-1',
        formaPago: '03',
        subTotal:  421.32,
        impuestos: { totalImpuestosTrasladados: 67.41 },
        total:     488.73,
        receptor:  { nombre: 'Cliente Test' },
        erpStatus: 'Timbrado',
        satStatus: 'Vigente',
      }),
    });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'H0', folio: '260100639' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toMatchObject({
      id:                   'erp-liquidado-1',
      serie:                'H0',
      folio:                '260100639',
      serieExterna:         'H0',
      folioExterno:         '260100639',
      folioFiscal:          'UUID-LIQUIDADO-1',
      tipoPago:             '03',
      subtotal:             421.32,
      impuesto:             67.41,
      total:                488.73,
      saldoActual:          0,
      fechaVencimiento:     null,
      nombrePersona:        'Cliente Test',
      nombreTipoMovimiento: null,
      personaId:            null,
      esAnticipo:           false,
      origen:               'cfdi_liquidado',
    });
    expect(CFDI.findOne).toHaveBeenCalledWith({ source: 'ERP', serie: 'H0', folio: '260100639' });
  });

  test('Kore sin match + CFDI local SIN erpId -> 404 con mensaje específico (sin ID de Kore no se puede vincular)', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });
    CFDI.findOne.mockReturnValue({
      lean: jest.fn().mockResolvedValue({
        erpId: null, serie: 'H0', folio: '260100639', total: 488.73,
      }),
    });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'H0', folio: '260100639' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(404);
    expect(res.body.error).toBe('Esta factura no tiene un identificador de ERP asociado — no se puede vincular.');
  });

  test('Kore sin match + CFDI local con erpStatus:Cancelado -> 404 con mensaje específico', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });
    CFDI.findOne.mockReturnValue({
      lean: jest.fn().mockResolvedValue({
        erpId: 'erp-cancelado-1', serie: 'H0', folio: '260100639', total: 488.73,
        erpStatus: 'Cancelado',
      }),
    });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'H0', folio: '260100639' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(404);
    expect(res.body.error).toBe('Esta factura está cancelada — no se puede vincular.');
  });

  test('Kore sin match + CFDI no existe tampoco localmente -> 404 genérico (sin regresión)', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });
    CFDI.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(null) });

    const res = await request(app)
      .get('/cuenta-por-serie-folio')
      .query({ serie: 'H0', folio: '260100639' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(404);
    expect(res.body.error).toBe('No se encontró esta CxC en Kore — puede que ya no esté disponible para vincular.');
  });
});

// _previewEstadoYSugerencia — función pura (conciliacion-manual-cxc-tags-identidad, PR2,
// Phase 3): decide el `estado` del preview GET /cxc-abonos reusando EXACTAMENTE
// _montoSaldoLinkPorMovimiento/_perteneceAEsteMovimiento/_esLineaMultiDeposito (PR1), sin
// ningún criterio nuevo de matching — solo interpreta su resultado (design.md, "Data Flow"):
// confiable (match propio, > 0, sin línea multi-depósito), ambigua (match propio pero
// multi-depósito, o neto 0), sin_coincidencia (null).
describe('_previewEstadoYSugerencia', () => {
  test('confiable: match propio único, positivo, sin línea multi-depósito -> sugerencia con los 3 montos', () => {
    const raw0 = {
      movimientos: [
        { serie: 'A0', total: 1000 },
        { serie: 'ABO', total: -1000, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', adicionales: [
          { nombre: 'Aut', valor: '039033' },
        ] }] },
      ],
    };
    const mov = { numeroAutorizacion: '039033', folio: 'X' };

    const resultado = router._previewEstadoYSugerencia(raw0, mov);

    expect(resultado).toEqual({
      estado: 'confiable',
      sugerencia: { saldoErpAportado: 1000, saldoPagadoTotal: 1000, saldoPagado: 1000 },
    });
  });

  test('confiable: forma de pago NO bancaria (ej. tarjeta) -> saldoPagado (bancario-only) queda null, saldoErpAportado/saldoPagadoTotal sí cuentan el monto', () => {
    const raw0 = {
      movimientos: [
        { serie: 'A0', total: 500 },
        { serie: 'ABO', total: -500, formasPago: [{ nombreFormaPago: 'TARJETA', adicionales: [
          { nombre: 'Aut', valor: '040727' },
        ] }] },
      ],
    };
    const mov = { numeroAutorizacion: '040727', folio: 'Y' };

    const resultado = router._previewEstadoYSugerencia(raw0, mov);

    expect(resultado.estado).toBe('confiable');
    expect(resultado.sugerencia).toEqual({ saldoErpAportado: 500, saldoPagadoTotal: 500, saldoPagado: null });
  });

  test('sin_coincidencia: ningún movimiento trae un tag propio de este movimiento', () => {
    const raw0 = {
      movimientos: [
        { serie: 'A0', total: 1000 },
        { serie: 'ABO', total: -1000, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', adicionales: [
          { nombre: 'Aut', valor: 'OTRO-DISTINTO' },
        ] }] },
      ],
    };
    const mov = { numeroAutorizacion: '039033', folio: 'X' };

    expect(router._previewEstadoYSugerencia(raw0, mov)).toEqual({ estado: 'sin_coincidencia', sugerencia: null });
  });

  test('ambigua: match propio pero neteado a 0 (reversa sin tag cancela exacto el abono propio)', () => {
    const raw0 = {
      movimientos: [
        { serie: 'A0', total: 1000 },
        { serie: 'ABO', total: -1000, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', adicionales: [
          { nombre: 'Aut', valor: '039033' },
        ] }] },
        { serie: 'REV ABO', total: 1000, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA' }] },
      ],
    };
    const mov = { numeroAutorizacion: '039033', folio: 'X' };

    expect(router._previewEstadoYSugerencia(raw0, mov)).toEqual({ estado: 'ambigua', sugerencia: null });
  });

  // Caso real (bug 2026-09-17, Ferrocarril F0-260900334/SD SOLUTIONS): Kore reporta 2+
  // depósitos bancarios reales en UNA sola línea combinada (un "Aut" con ambos folios
  // separados por coma) — _esLineaMultiDeposito detecta esto, el preview lo marca ambiguo en
  // vez de ofrecer una sugerencia que no sabe partir el total entre los 2 depósitos.
  test('ambigua: línea multi-depósito (Aut con 2+ autorizaciones combinadas)', () => {
    const raw0 = {
      movimientos: [
        { serie: 'A0', total: 1563.26 },
        { serie: 'ABO', total: -1563.26, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', adicionales: [
          { nombre: 'Aut', valor: '044785,044571' },
        ] }] },
      ],
    };
    const mov = { numeroAutorizacion: null, folio: '044785' };

    expect(router._previewEstadoYSugerencia(raw0, mov)).toEqual({ estado: 'ambigua', sugerencia: null });
  });
});

// _previewCxcAbonos — núcleo async del preview GET /cxc-abonos (conciliacion-manual-cxc-
// tags-identidad, PR2, Phase 3): reconsulta Kore EN VIVO (mismo _sincronizarConRetry +
// spillover que /cuenta-por-serie-folio) bajo un withTimeout(20s), y arma
// {estado, sugerencia, movimientos}. Se testea DIRECTO (sin supertest) para el caso de
// timeout — mismo criterio que erp-reversion.routes.test.js (fake timers, llamando a la
// función async directamente, sin pasar por un servidor HTTP real).
describe('_previewCxcAbonos', () => {
  beforeEach(() => {
    jest.clearAllMocks();
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  test('kore_no_disponible: Kore nunca responde dentro de los 20s del timeout', async () => {
    jest.useFakeTimers();
    sincronizarCuentasPendientes.mockImplementation(() => new Promise(() => {})); // nunca resuelve
    const mov = { numeroAutorizacion: '039033', folio: 'X', deposito: 1000, retiro: null };

    const promise = router._previewCxcAbonos('A0', '260800216', mov);
    await jest.advanceTimersByTimeAsync(20_000);
    const resultado = await promise;

    expect(resultado).toEqual({ estado: 'kore_no_disponible', sugerencia: null, movimientos: [] });
  });

  test('kore_no_disponible: _sincronizarConRetry termina lanzando (error no recuperable de Kore)', async () => {
    sincronizarCuentasPendientes.mockRejectedValue(new Error('ERP no configurado'));
    const mov = { numeroAutorizacion: '039033', folio: 'X', deposito: 1000, retiro: null };

    const resultado = await router._previewCxcAbonos('A0', '260800216', mov);

    expect(resultado).toEqual({ estado: 'kore_no_disponible', sugerencia: null, movimientos: [] });
  });

  test('cxc_no_encontrada: Kore responde pero sin ninguna cuenta para esta serie/folio', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });
    const mov = { numeroAutorizacion: '039033', folio: 'X', deposito: 1000, retiro: null };

    const resultado = await router._previewCxcAbonos('A0', '260800216', mov);

    expect(resultado).toEqual({ estado: 'cxc_no_encontrada', sugerencia: null, movimientos: [] });
  });

  test('confiable: devuelve movimientos[] con key/esPropio y la sugerencia calculada', async () => {
    sincronizarCuentasPendientes.mockResolvedValue({
      raw: [{
        id: 'erp-1', serie: 'A0', folio: '1', serieExterna: 'A0', folioExterno: '260800216',
        total: 1000, saldoActual: 0,
        movimientos: [
          { id: 'm0', serie: 'A0', folio: '1', total: 1000 },
          { id: 'm1', serie: 'ABO', folio: '2', total: -1000, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', adicionales: [
            { nombre: 'Aut', valor: '039033' },
          ] }] },
        ],
      }],
    });
    const mov = { numeroAutorizacion: '039033', folio: 'X', deposito: 1000, retiro: null };

    const resultado = await router._previewCxcAbonos('A0', '260800216', mov);

    expect(resultado.estado).toBe('confiable');
    expect(resultado.sugerencia).toEqual({ saldoErpAportado: 1000, saldoPagadoTotal: 1000, saldoPagado: 1000 });
    expect(resultado.movimientos).toEqual([
      expect.objectContaining({ key: 'm1', esPropio: true, total: -1000 }),
    ]);
  });

  test('ventana normal vacía: reintenta con la ventana de spillover de fin de mes, igual que /cuenta-por-serie-folio', async () => {
    sincronizarCuentasPendientes
      .mockResolvedValueOnce({ raw: [] })
      .mockResolvedValueOnce({ raw: [{ id: 'erp-spillover', serie: 'A0', folio: '1', serieExterna: 'A0', folioExterno: '260800216', total: 800, saldoActual: 800, movimientos: [] }] });
    const mov = { numeroAutorizacion: '039033', folio: 'X', deposito: 800, retiro: null };

    const resultado = await router._previewCxcAbonos('A0', '260800216', mov);

    expect(resultado.estado).toBe('sin_coincidencia');
    expect(sincronizarCuentasPendientes).toHaveBeenCalledTimes(2);
  }, 10000);
});

describe('GET /cxc-abonos', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:erp:read', async () => {
    const res = await request(app)
      .get('/cxc-abonos')
      .query({ serie: 'A0', folioExterno: '260800216', movementId: 'mov-1' })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(BankMovement.findById).not.toHaveBeenCalled();
  });

  test('responde 400 sin serie, folioExterno o movementId', async () => {
    const res = await request(app)
      .get('/cxc-abonos')
      .query({ serie: 'A0' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ERP_READ]));

    expect(res.status).toBe(400);
    expect(sincronizarCuentasPendientes).not.toHaveBeenCalled();
  });

  test('responde 404 si el movementId no corresponde a ningún BankMovement', async () => {
    BankMovement.findById.mockReturnValue({ lean: jest.fn().mockResolvedValue(null) });

    const res = await request(app)
      .get('/cxc-abonos')
      .query({ serie: 'A0', folioExterno: '260800216', movementId: 'mov-inexistente' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ERP_READ]));

    expect(res.status).toBe(404);
  });

  test('200 confiable: refresca tags ANTES de consultar Kore, y premarca abonosSeleccionadosKore de un link ya guardado para esta misma serie/folio', async () => {
    globalConfigService.getValue.mockResolvedValue(null); // sin config -> fallback hardcodeado, mismo criterio que el resto del archivo
    BankMovement.findById.mockReturnValue({
      lean: jest.fn().mockResolvedValue({
        _id: 'mov-1', numeroAutorizacion: '039033', folio: 'X', deposito: 1000, retiro: null,
        erpLinks: [{ erpId: 'erp-1', serie: 'A0', folioExterno: '260800216', abonosSeleccionadosKore: ['m1'] }],
      }),
    });
    sincronizarCuentasPendientes.mockResolvedValue({
      raw: [{
        id: 'erp-1', serie: 'A0', folio: '1', serieExterna: 'A0', folioExterno: '260800216',
        total: 1000, saldoActual: 0,
        movimientos: [
          { id: 'm0', serie: 'A0', folio: '1', total: 1000 },
          { id: 'm1', serie: 'ABO', folio: '2', total: -1000, formasPago: [{ nombreFormaPago: 'TRANSFERENCIA', adicionales: [
            { nombre: 'Aut', valor: '039033' },
          ] }] },
        ],
      }],
    });

    const res = await request(app)
      .get('/cxc-abonos')
      .query({ serie: 'A0', folioExterno: '260800216', movementId: 'mov-1' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ERP_READ]));

    expect(res.status).toBe(200);
    expect(res.body.estado).toBe('confiable');
    expect(res.body.sugerencia).toEqual({ saldoErpAportado: 1000, saldoPagadoTotal: 1000, saldoPagado: 1000 });
    expect(res.body.abonosSeleccionadosKore).toEqual(['m1']);
    // refrescarTagsIdentidad corre ANTES de llamar a Kore — se verifica indirectamente: la
    // config se consultó (3 veces, una por cada forma de pago soportada) antes de responder.
    expect(globalConfigService.getValue).toHaveBeenCalledWith('bancos', 'TAGS_IDENTIDAD_TRANSFERENCIA');
  });

  test('sin link previo para esta serie/folio: abonosSeleccionadosKore responde vacío', async () => {
    BankMovement.findById.mockReturnValue({
      lean: jest.fn().mockResolvedValue({ _id: 'mov-1', numeroAutorizacion: 'X', folio: 'Y', erpLinks: [] }),
    });
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });

    const res = await request(app)
      .get('/cxc-abonos')
      .query({ serie: 'A0', folioExterno: '260800216', movementId: 'mov-1' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ERP_READ]));

    expect(res.status).toBe(200);
    expect(res.body.estado).toBe('cxc_no_encontrada');
    expect(res.body.abonosSeleccionadosKore).toEqual([]);
  });
});

// POST /backfill-desglose-por-folio — backfill puntual de desglosePorFormaPago para links
// de selección manual creados antes del fix de 2026-12-01 (folio real 062121). Mismo patrón
// de mock de BankMovement/Kore que GET /cxc-abonos arriba.
describe('POST /backfill-desglose-por-folio', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:admin', async () => {
    const res = await request(app)
      .post('/backfill-desglose-por-folio')
      .send({ folio: '062121' })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(BankMovement.findOne).not.toHaveBeenCalled();
  });

  test('responde 400 sin folio', async () => {
    const res = await request(app)
      .post('/backfill-desglose-por-folio')
      .send({})
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ADMIN]));

    expect(res.status).toBe(400);
    expect(BankMovement.findOne).not.toHaveBeenCalled();
  });

  test('responde 404 si el folio no existe', async () => {
    BankMovement.findOne.mockResolvedValue(null);

    const res = await request(app)
      .post('/backfill-desglose-por-folio')
      .send({ folio: '062121' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ADMIN]));

    expect(res.status).toBe(404);
  });

  test('sin links calificables (sin abonosSeleccionadosKore, o ya con desglose): 0 actualizados y no llama a Kore', async () => {
    const mov = {
      folio: '062121',
      erpLinks: [
        { erpId: 'erp-1', serie: 'A0', folioExterno: '260800216', abonosSeleccionadosKore: [], desglosePorFormaPago: [] },
        { erpId: 'erp-2', serie: 'A0', folioExterno: '260800217', abonosSeleccionadosKore: ['m1'], desglosePorFormaPago: [{ formaPagoId: '1', monto: 100 }] },
      ],
      save: jest.fn(),
    };
    BankMovement.findOne.mockResolvedValue(mov);

    const res = await request(app)
      .post('/backfill-desglose-por-folio')
      .send({ folio: '062121' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ADMIN]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ ok: true, folio: '062121', actualizados: 0, detalle: [] });
    expect(sincronizarCuentasPendientes).not.toHaveBeenCalled();
    expect(mov.save).not.toHaveBeenCalled();
  });

  test('caso feliz: reconstruye desglosePorFormaPago desde Kore para un link con selección manual sin desglose', async () => {
    const link = {
      erpId: 'erp-1', serie: 'A0', folioExterno: '260800216',
      abonosSeleccionadosKore: ['m1'], desglosePorFormaPago: [],
    };
    const mov = { folio: '062121', erpLinks: [link], save: jest.fn().mockResolvedValue(undefined) };
    BankMovement.findOne.mockResolvedValue(mov);
    sincronizarCuentasPendientes.mockResolvedValue({
      raw: [{
        id: 'erp-1', serie: 'A0', folio: '1', serieExterna: 'A0', folioExterno: '260800216',
        total: 1000, saldoActual: 0,
        movimientos: [
          { id: 'm0', serie: 'A0', folio: '1', total: 1000 },
          { id: 'm1', serie: 'ABO', folio: '2', fecha: '2026-11-20T12:00:00Z', total: -1000, formasPago: [
            { formasPago: 'FP-1', nombreFormaPago: 'TRANSFERENCIA', monto: -1000 },
          ] },
        ],
      }],
    });

    const res = await request(app)
      .post('/backfill-desglose-por-folio')
      .send({ folio: '062121' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_ADMIN]));

    expect(res.status).toBe(200);
    expect(res.body.ok).toBe(true);
    expect(res.body.actualizados).toBe(1);
    expect(res.body.detalle).toEqual([{ erpId: 'erp-1', resultado: 'actualizado', entradas: 1 }]);
    expect(link.desglosePorFormaPago).toEqual([
      { formaPagoId: 'FP-1', formaPagoDescripcion: 'TRANSFERENCIA', monto: 1000, fecha: new Date('2026-11-20T12:00:00Z') },
    ]);
    expect(mov.save).toHaveBeenCalledTimes(1);
  });
});

// _resolverCuentaDesdeCfdiLiquidado — función pura del fallback nuevo (2026-08-10),
// testeada aislada sin pasar por la ruta ni mockear Mongo.
describe('_resolverCuentaDesdeCfdiLiquidado', () => {
  test('sin erpId -> error específico', () => {
    const resultado = router._resolverCuentaDesdeCfdiLiquidado({ erpId: null, total: 100 });
    expect(resultado).toEqual({ error: 'Esta factura no tiene un identificador de ERP asociado — no se puede vincular.' });
  });

  test('erpStatus Cancelado -> error específico', () => {
    const resultado = router._resolverCuentaDesdeCfdiLiquidado({ erpId: 'x', erpStatus: 'Cancelado', total: 100 });
    expect(resultado).toEqual({ error: 'Esta factura está cancelada — no se puede vincular.' });
  });

  test('satStatus Cancelado -> error específico', () => {
    const resultado = router._resolverCuentaDesdeCfdiLiquidado({ erpId: 'x', satStatus: 'Cancelado', total: 100 });
    expect(resultado).toEqual({ error: 'Esta factura está cancelada — no se puede vincular.' });
  });

  test('CFDI válido -> cuenta con saldoActual:0 y origen cfdi_liquidado', () => {
    const resultado = router._resolverCuentaDesdeCfdiLiquidado({
      erpId: 'erp-1', serie: 'H0', folio: '260100639', uuid: 'UUID-1',
      formaPago: '03', subTotal: 421.32, impuestos: { totalImpuestosTrasladados: 67.41 },
      total: 488.73, receptor: { nombre: 'Cliente Test' },
      erpStatus: 'Timbrado', satStatus: 'Vigente',
    });

    expect(resultado).toEqual({
      cuenta: {
        id: 'erp-1', serie: 'H0', folio: '260100639',
        serieExterna: 'H0', folioExterno: '260100639',
        folioFiscal: 'UUID-1', tipoPago: '03',
        subtotal: 421.32, impuesto: 67.41, total: 488.73,
        saldoActual: 0, fechaVencimiento: null,
        nombrePersona: 'Cliente Test', nombreTipoMovimiento: null,
        personaId: null, esAnticipo: false, origen: 'cfdi_liquidado',
      },
    });
  });
});

// ── Netpay: carga manual del reporte (Implementación 1) ─────────────────────────────────
// Solo cableado HTTP — la lógica real de parseo/matching/confirmación está cubierta en
// netpay-reporte-parser.service.test.js y netpay-reporte.service.test.js.
describe('POST /netpay/reporte/upload', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .post('/netpay/reporte/upload')
      .set('x-test-permissions', JSON.stringify([]))
      .attach('excelFile', Buffer.from('dummy'), 'reporte.xlsx');

    expect(res.status).toBe(403);
    expect(iniciarCargaReporteJob).not.toHaveBeenCalled();
  });

  test('sin archivo adjunto: 400', async () => {
    const res = await request(app)
      .post('/netpay/reporte/upload')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(400);
    expect(iniciarCargaReporteJob).not.toHaveBeenCalled();
  });

  test('archivo con extensión no permitida: rechazado por el fileFilter de multer, nunca llega a iniciarCargaReporteJob', async () => {
    const res = await request(app)
      .post('/netpay/reporte/upload')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]))
      .attach('excelFile', Buffer.from('dummy'), 'reporte.pdf');

    // El fileFilter de `uploadCyc` rechaza con un Error plano (no MulterError) — el
    // error-handler genérico solo reconoce err.name==='MulterError' para dar 400, así que
    // este camino cae a su branch AppError con status 500 (comportamiento YA existente,
    // idéntico al de los demás uploads .../cyc/upload de este mismo archivo — no forma
    // parte del alcance de esta feature). Lo que sí es responsabilidad de esta ruta: NUNCA
    // debe llegar a arrancar un job con un archivo rechazado.
    expect(res.status).toBe(500);
    expect(iniciarCargaReporteJob).not.toHaveBeenCalled();
  });

  // EN BACKGROUND (pedido explícito del usuario, 2026-10-08): la ruta ya NO espera a que
  // termine de procesar — responde 202+jobId de inmediato (ver incidente real documentado
  // en netpay-reporte.service.js#iniciarCargaReporteJob). El procesamiento en sí (parseo,
  // matching, progreso) está cubierto en netpay-reporte.service.test.js — acá solo el
  // cableado HTTP.
  test('archivo válido: arranca el job con el buffer, el nombre original y el usuario, responde 202+jobId', async () => {
    iniciarCargaReporteJob.mockResolvedValue({ jobId: 'netpay-upload-123-abc', total: 3 });

    const res = await request(app)
      .post('/netpay/reporte/upload')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]))
      .attach('excelFile', Buffer.from('dummy'), 'reporte.xlsx');

    expect(res.status).toBe(202);
    expect(iniciarCargaReporteJob).toHaveBeenCalledTimes(1);
    const [buffer, nombreArchivo, user] = iniciarCargaReporteJob.mock.calls[0];
    expect(Buffer.isBuffer(buffer)).toBe(true);
    expect(nombreArchivo).toBe('reporte.xlsx');
    expect(user._id).toBe('user-test');
    expect(res.body).toEqual({ jobId: 'netpay-upload-123-abc', total: 3 });
  });

  // El parseo (y SOLO el parseo) sigue siendo síncrono dentro de iniciarCargaReporteJob — un
  // Excel inválido sigue fallando al instante, con el código HTTP correcto, sin pasar por el
  // job. El procesamiento posterior (duplicados, etc.) ya no puede fallar la respuesta HTTP
  // porque corre después de que esta ya se mandó — eso se emite por socket, cubierto en
  // netpay-reporte.service.test.js.
  test('el archivo no se puede leer: propaga el status code tal cual (ej. 400 de un Excel corrupto)', async () => {
    const { BadRequestError } = require('../../shared/errors/AppError');
    iniciarCargaReporteJob.mockRejectedValue(new BadRequestError('El archivo no es un Excel válido'));

    const res = await request(app)
      .post('/netpay/reporte/upload')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]))
      .attach('excelFile', Buffer.from('dummy'), 'reporte.xlsx');

    expect(res.status).toBe(400);
  });
});

// GET /netpay/reporte/upload-job/:jobId — fallback de recuperación tras un reload de página
// (mismo criterio que GET /sync-erp-kore/:jobId/status, pero CON chequeo de dueño: acá
// conviven jobs de distintas personas en el mismo Map — ver
// netpay-reporte.service.js#obtenerEstadoJobCarga).
describe('GET /netpay/reporte/upload-job/:jobId', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app).get('/netpay/reporte/upload-job/job-1').set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(obtenerEstadoJobCarga).not.toHaveBeenCalled();
  });

  test('job inexistente, expirado, o de otro usuario: 404 (obtenerEstadoJobCarga ya filtra por dueño)', async () => {
    obtenerEstadoJobCarga.mockReturnValue(null);

    const res = await request(app)
      .get('/netpay/reporte/upload-job/job-ajeno')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(404);
    expect(obtenerEstadoJobCarga).toHaveBeenCalledWith('job-ajeno', 'user-test');
  });

  test('job propio en curso: devuelve el estado tal cual', async () => {
    obtenerEstadoJobCarga.mockReturnValue({ status: 'running', nombreArchivo: 'x.xlsx', procesados: 5, total: 10 });

    const res = await request(app)
      .get('/netpay/reporte/upload-job/job-1')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ status: 'running', nombreArchivo: 'x.xlsx', procesados: 5, total: 10 });
  });
});

describe('GET /netpay/reporte', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app).get('/netpay/reporte').set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
  });

  test('pasa el filtro estatus al service y devuelve el resultado tal cual', async () => {
    listarNetpayReportes.mockResolvedValue({ reportes: [{ _id: 'r1' }] });

    const res = await request(app)
      .get('/netpay/reporte')
      .query({ estatus: 'pendiente' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(listarNetpayReportes).toHaveBeenCalledWith({ estatus: 'pendiente', incluirEliminados: false });
    expect(res.body).toEqual({ reportes: [{ _id: 'r1' }] });
  });

  // design.md API table: "GET /netpay/reporte?estatus&incluirEliminados | Hides eliminado by default"
  test('incluirEliminados=true: lo pasa al service como boolean', async () => {
    listarNetpayReportes.mockResolvedValue({ reportes: [] });

    const res = await request(app)
      .get('/netpay/reporte')
      .query({ incluirEliminados: 'true' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(listarNetpayReportes).toHaveBeenCalledWith({ estatus: undefined, incluirEliminados: true });
  });

  // dateFrom/dateTo (pedido explícito del usuario, 2026-10-07): filtro de rango sobre
  // fechaMovimiento, para no tener que scrollear toda la lista buscando un depósito de una
  // fecha puntual — la lógica del filtro en sí se cubre en netpay-reporte.service.test.js,
  // acá solo el cableado HTTP.
  test('pasa dateFrom/dateTo al service', async () => {
    listarNetpayReportes.mockResolvedValue({ reportes: [] });

    const res = await request(app)
      .get('/netpay/reporte')
      .query({ dateFrom: '2026-09-01', dateTo: '2026-09-30' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(listarNetpayReportes).toHaveBeenCalledWith(
      expect.objectContaining({ dateFrom: '2026-09-01', dateTo: '2026-09-30' }),
    );
  });

  // search (pedido explícito del usuario, 2026-10-08): clave de rastreo o importe — la
  // lógica del filtro en sí se cubre en netpay-reporte.service.test.js, acá solo el cableado HTTP.
  test('pasa search al service', async () => {
    listarNetpayReportes.mockResolvedValue({ reportes: [] });

    const res = await request(app)
      .get('/netpay/reporte')
      .query({ search: 'A0-123' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(listarNetpayReportes).toHaveBeenCalledWith(expect.objectContaining({ search: 'A0-123' }));
  });

  // propaga el BadRequestError que listar() lanza ante una fecha inválida (asyncHandler ->
  // error-handler.js lo mapea a 400).
  test('dateFrom inválido: propaga 400 del service', async () => {
    const { BadRequestError } = require('../../shared/errors/AppError');
    listarNetpayReportes.mockRejectedValue(new BadRequestError('dateFrom inválido: x'));

    const res = await request(app)
      .get('/netpay/reporte')
      .query({ dateFrom: 'x' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(400);
  });
});

// GET /netpay/reporte/export-lote — pedido explícito del usuario (2026-10-07): "excel general"
// de TODOS los depósitos de un archivo recién cargado. DEBE registrarse ANTES de
// GET /netpay/reporte/:id (si no, Express matchearía "export-lote" como si fuera un :id) — este
// describe existe específicamente para blindar ese orden contra una reordenación futura
// (hallazgo de revisión de confiabilidad, 2026-10-07: el fix original no tenía ningún test).
describe('GET /netpay/reporte/export-lote', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .get('/netpay/reporte/export-lote')
      .query({ ids: 'r1,r2' })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(consultarFoliosPendientesDeLote).not.toHaveBeenCalled();
  });

  test('responde 400 si no se manda ningún id', async () => {
    const res = await request(app)
      .get('/netpay/reporte/export-lote')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(400);
    expect(consultarFoliosPendientesDeLote).not.toHaveBeenCalled();
  });

  // Regresión de orden de rutas: "export-lote" NUNCA debe caer en el handler de
  // GET /netpay/reporte/:id (que llamaría a obtenerDetalleNetpayReporte con el string literal
  // "export-lote" como si fuera un _id de Mongo).
  test('el path literal "export-lote" NUNCA cae en el handler de GET /netpay/reporte/:id', async () => {
    consultarFoliosPendientesDeLote.mockResolvedValue({ fallos: [], omitidosPorTiempo: [], reportesFallidos: [] });
    obtenerReportesPorIds.mockResolvedValue([{ _id: 'r1', claveRastreo: 'C1', folios: [] }]);
    generarExcelReportesNetpay.mockResolvedValue(Buffer.from('xlsx'));

    const res = await request(app)
      .get('/netpay/reporte/export-lote')
      .query({ ids: 'r1' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(obtenerDetalleNetpayReporte).not.toHaveBeenCalled();
    expect(consultarFoliosPendientesDeLote).toHaveBeenCalledWith(['r1']);
  });

  test('arma el Excel y expone X-Netpay-Export-Incompleto sumando fallos, omitidos, reportes fallidos e ids no encontrados', async () => {
    consultarFoliosPendientesDeLote.mockResolvedValue({
      fallos: [{ reporteId: 'r1', referencia: 'F1', error: 'x' }],
      omitidosPorTiempo: ['r2'],
      reportesFallidos: [{ reporteId: 'r3', error: 'y' }],
    });
    // Solo r1 "existe" -> r2, r3 y r4 cuentan como ids no encontrados.
    obtenerReportesPorIds.mockResolvedValue([{ _id: 'r1', claveRastreo: 'C1', folios: [] }]);
    generarExcelReportesNetpay.mockResolvedValue(Buffer.from('xlsx'));

    const res = await request(app)
      .get('/netpay/reporte/export-lote')
      .query({ ids: 'r1,r2,r3,r4' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toContain('spreadsheetml');
    // 1 fallo + 1 omitido + 1 reporte fallido + 3 ids no encontrados (r2, r3, r4) = 6
    expect(res.headers['x-netpay-export-incompleto']).toBe('6');
    expect(res.headers['x-netpay-export-ids-no-encontrados']).toBe('3');
  });

  test('ningún reporte encontrado: 404, nunca genera el Excel', async () => {
    consultarFoliosPendientesDeLote.mockResolvedValue({ fallos: [], omitidosPorTiempo: [], reportesFallidos: [] });
    obtenerReportesPorIds.mockResolvedValue([]);

    const res = await request(app)
      .get('/netpay/reporte/export-lote')
      .query({ ids: 'r1' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(404);
    expect(generarExcelReportesNetpay).not.toHaveBeenCalled();
  });
});

// GET /netpay/comisiones — pedido explícito del usuario (2026-10-07): detectar variación de
// tasa de comisión base por almacén. Límite de I/O real de la ruta — la agregación en sí tiene
// sus propios tests unitarios (netpay-comision.service.test.js).
describe('GET /netpay/comisiones', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app).get('/netpay/comisiones').set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(obtenerVariacionComisiones).not.toHaveBeenCalled();
  });

  test('devuelve el resultado del service tal cual', async () => {
    const resultado = {
      almacenes: [{ storeId: 'S1', sucursal: 'Oaxaca 02', variacion: true, tasas: [] }],
      foliosSinAlmacenIdentificado: 2,
    };
    obtenerVariacionComisiones.mockResolvedValue(resultado);

    const res = await request(app)
      .get('/netpay/comisiones')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(resultado);
  });
});

// GET /netpay/reporte/ultima-carga — pedido explícito del usuario (2026-10-08): fecha y
// persona de la última carga, para el mensaje del panel. DEBE registrarse ANTES de
// GET /netpay/reporte/:id (mismo motivo que /export-lote más arriba) — este describe existe
// específicamente para blindar ese orden contra una reordenación futura.
describe('GET /netpay/reporte/ultima-carga', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app).get('/netpay/reporte/ultima-carga').set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(obtenerUltimaCargaNetpayReporte).not.toHaveBeenCalled();
  });

  test('NO se interpreta como GET /netpay/reporte/:id — nunca llama a obtenerDetalle', async () => {
    obtenerUltimaCargaNetpayReporte.mockResolvedValue({ ultimaCarga: null });

    await request(app).get('/netpay/reporte/ultima-carga').set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(obtenerDetalleNetpayReporte).not.toHaveBeenCalled();
  });

  test('devuelve el resultado del service tal cual', async () => {
    const resultado = {
      ultimaCarga: { cargadoEn: '2026-10-08T15:04:52.999Z', cargadoPor: { userId: 'u1', nombre: 'jesuscruz' }, nombreArchivoOriginal: 'archivo.xlsx' },
    };
    obtenerUltimaCargaNetpayReporte.mockResolvedValue(resultado);

    const res = await request(app)
      .get('/netpay/reporte/ultima-carga')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(resultado);
  });
});

describe('GET /netpay/reporte/:id', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app).get('/netpay/reporte/r1').set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
  });

  test('no existe: propaga 404', async () => {
    const { NotFoundError } = require('../../shared/errors/AppError');
    obtenerDetalleNetpayReporte.mockRejectedValue(new NotFoundError('Reporte Netpay'));

    const res = await request(app)
      .get('/netpay/reporte/r1')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(404);
  });

  test('existe: devuelve el detalle', async () => {
    obtenerDetalleNetpayReporte.mockResolvedValue({ reporte: { _id: 'r1', folios: [] } });

    const res = await request(app)
      .get('/netpay/reporte/r1')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(obtenerDetalleNetpayReporte).toHaveBeenCalledWith('r1');
    expect(res.body).toEqual({ reporte: { _id: 'r1', folios: [] } });
  });
});

describe('GET /netpay/reporte/:id/candidatos', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .get('/netpay/reporte/r1/candidatos')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(buscarCandidatosNetpayReporte).not.toHaveBeenCalled();
  });

  test('no existe: propaga 404', async () => {
    const { NotFoundError } = require('../../shared/errors/AppError');
    buscarCandidatosNetpayReporte.mockRejectedValue(new NotFoundError('Reporte Netpay'));

    const res = await request(app)
      .get('/netpay/reporte/r1/candidatos')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(404);
  });

  test('pasa el id y devuelve los candidatos recalculados tal cual', async () => {
    buscarCandidatosNetpayReporte.mockResolvedValue({ candidatos: [{ _id: 'mov-1', banco: 'BBVA', deposito: 1000 }] });

    const res = await request(app)
      .get('/netpay/reporte/r1/candidatos')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(buscarCandidatosNetpayReporte).toHaveBeenCalledWith('r1', undefined);
    expect(res.body).toEqual({ candidatos: [{ _id: 'mov-1', banco: 'BBVA', deposito: 1000 }] });
  });

  // design.md API table: "GET /netpay/reporte/:id/candidatos?modo=ventana | Adds the window mode"
  test('modo=ventana: lo pasa al service', async () => {
    buscarCandidatosNetpayReporte.mockResolvedValue({ candidatos: [] });

    const res = await request(app)
      .get('/netpay/reporte/r1/candidatos')
      .query({ modo: 'ventana' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(buscarCandidatosNetpayReporte).toHaveBeenCalledWith('r1', 'ventana');
  });
});

// POST /netpay/reporte/:id/confirmar fue ELIMINADO — ver describe('rutas Netpay eliminadas
// (candidate picker manual, v1)') más arriba (junto a las 2 rutas eliminadas de /bandeja).

// POST /netpay/reporte/:id/reevaluar — netpay-matching-v2 (design.md API table: New).
// Re-dispara evaluarReporte() para un reporte ya persistido (ej. tras un ajuste manual de
// datos que no cambia el archivo original).
describe('POST /netpay/reporte/:id/reevaluar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .post('/netpay/reporte/r1/reevaluar')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(evaluarReporte).not.toHaveBeenCalled();
  });

  test('pasa el id al service y devuelve el resultado tal cual', async () => {
    evaluarReporte.mockResolvedValue({ reporte: { _id: 'r1', estatus: 'resuelto_por_reporte' }, candidatos: [] });

    const res = await request(app)
      .post('/netpay/reporte/r1/reevaluar')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(evaluarReporte).toHaveBeenCalledWith('r1');
    expect(res.body.reporte.estatus).toBe('resuelto_por_reporte');
  });
});

// POST /netpay/reporte/:id/resolver — netpay-matching-v2 (design.md API table: New; addición
// explícita de esta batch de apply — PR2 solo implementó el resolver a nivel bucket). Mismas
// reglas de validación que el bucket-level resolver (netpay-resolver.service.js), acá
// delegadas a netpay-reporte.service.js#resolverReporte (con sus propios tests unitarios).
describe('POST /netpay/reporte/:id/resolver', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .post('/netpay/reporte/r1/resolver')
      .send({ justificacion: 'ok' })
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(resolverReporte).not.toHaveBeenCalled();
  });

  test('pasa id + justificacion + movementIds + usuario al service', async () => {
    resolverReporte.mockResolvedValue({ reporte: { _id: 'r1', estatus: 'resuelto_manual' }, movimientos: [] });

    const res = await request(app)
      .post('/netpay/reporte/r1/resolver')
      .send({ justificacion: 'ok', movementIds: ['mov-1'] })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(resolverReporte).toHaveBeenCalledWith(
      'r1', { justificacion: 'ok', movementIds: ['mov-1'] }, expect.objectContaining({ _id: 'user-test' }),
    );
    expect(res.body.reporte.estatus).toBe('resuelto_manual');
  });

  test('propaga 400 de una justificación vacía (BadRequestError del service)', async () => {
    const { BadRequestError } = require('../../shared/errors/AppError');
    resolverReporte.mockRejectedValue(new BadRequestError('Se requiere una justificación.'));

    const res = await request(app)
      .post('/netpay/reporte/r1/resolver')
      .send({ justificacion: '' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(400);
  });

  test('propaga 409 de un conflicto de negocio (ej. reporte no está en discrepancia)', async () => {
    const { ConflictError } = require('../../shared/errors/AppError');
    resolverReporte.mockRejectedValue(new ConflictError('Este reporte no está en discrepancia'));

    const res = await request(app)
      .post('/netpay/reporte/r1/resolver')
      .send({ justificacion: 'ok' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(409);
  });
});

// POST /netpay/reporte/:id/descartar — netpay-matching-v2 (design.md API table: "Maps to
// rechazado, also allowed from discrepancia"). Reemplaza descartarReporte (v1, ELIMINADO) —
// ahora delega en rechazarReporte.
describe('POST /netpay/reporte/:id/descartar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .post('/netpay/reporte/r1/descartar')
      .send({ motivo: 'ya identificado a mano' })
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(rechazarReporte).not.toHaveBeenCalled();
  });

  test('pasa id + motivo + usuario al service', async () => {
    rechazarReporte.mockResolvedValue({ reporte: { _id: 'r1', estatus: 'rechazado' } });

    const res = await request(app)
      .post('/netpay/reporte/r1/descartar')
      .send({ motivo: 'ya identificado a mano' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(rechazarReporte).toHaveBeenCalledWith(
      'r1', { motivo: 'ya identificado a mano' }, expect.objectContaining({ _id: 'user-test' }),
    );
  });

  test('propaga 409 desde un estado terminal (ej. ya rechazado)', async () => {
    const { ConflictError } = require('../../shared/errors/AppError');
    rechazarReporte.mockRejectedValue(new ConflictError('Este reporte ya está en un estado terminal'));

    const res = await request(app)
      .post('/netpay/reporte/r1/descartar')
      .send({ motivo: 'x' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(409);
  });
});

// POST /netpay/reporte/:id/eliminar — netpay-matching-v2 (design.md API table: New;
// "Report Soft-Delete", "Ocultar" en el frontend).
describe('POST /netpay/reporte/:id/eliminar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .post('/netpay/reporte/r1/eliminar')
      .send({ motivo: 'cargado por error' })
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(eliminarReporte).not.toHaveBeenCalled();
  });

  test('pasa id + motivo + usuario al service', async () => {
    eliminarReporte.mockResolvedValue({ reporte: { _id: 'r1', eliminado: true } });

    const res = await request(app)
      .post('/netpay/reporte/r1/eliminar')
      .send({ motivo: 'cargado por error' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(eliminarReporte).toHaveBeenCalledWith('r1', 'cargado por error', expect.objectContaining({ _id: 'user-test' }));
    expect(res.body.reporte.eliminado).toBe(true);
  });
});

// POST /netpay/reporte/:id/restaurar — netpay-matching-v2 (design.md API table: New;
// "Restoring a hidden report": "clears eliminado and its audit fields only").
describe('POST /netpay/reporte/:id/restaurar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .post('/netpay/reporte/r1/restaurar')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(restaurarReporte).not.toHaveBeenCalled();
  });

  test('pasa el id al service', async () => {
    restaurarReporte.mockResolvedValue({ reporte: { _id: 'r1', eliminado: false } });

    const res = await request(app)
      .post('/netpay/reporte/r1/restaurar')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(restaurarReporte).toHaveBeenCalledWith('r1');
    expect(res.body.reporte.eliminado).toBe(false);
  });
});

describe('GET /netpay/reporte/:id/folio/:referencia/kore', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .get('/netpay/reporte/r1/folio/F20260924-00311/kore')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(consultarFolioKore).not.toHaveBeenCalled();
  });

  test('pasa id + referencia (con guiones) tal cual al service', async () => {
    consultarFolioKore.mockResolvedValue({ cuenta: { SerieExterna: 'H0' }, consultadoEn: new Date().toISOString() });

    const res = await request(app)
      .get('/netpay/reporte/r1/folio/F20260924-00311/kore')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(consultarFolioKore).toHaveBeenCalledWith('r1', 'F20260924-00311');
    expect(res.body.cuenta).toEqual({ SerieExterna: 'H0' });
  });

  test('folio sin match en Kore: propaga 404 legible (no cachea nada falso)', async () => {
    const { NotFoundError } = require('../../shared/errors/AppError');
    consultarFolioKore.mockRejectedValue(new NotFoundError('No se encontró la cuenta en Kore para el folio F1'));

    const res = await request(app)
      .get('/netpay/reporte/r1/folio/F1/kore')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(404);
  });
});

describe('GET /netpay/reporte/:id/export', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .get('/netpay/reporte/r1/export')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(generarExcelReporteNetpay).not.toHaveBeenCalled();
    expect(consultarFoliosPendientes).not.toHaveBeenCalled();
  });

  test('genera el Excel y lo manda como attachment con el claveRastreo en el nombre', async () => {
    consultarFoliosPendientes.mockResolvedValue({ consultados: 0, fallos: [] });
    obtenerDetalleNetpayReporte.mockResolvedValue({ reporte: { _id: 'r1', claveRastreo: 'CLAVE-1' } });
    generarExcelReporteNetpay.mockResolvedValue(Buffer.from('excel-fake'));

    const res = await request(app)
      .get('/netpay/reporte/r1/export')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(generarExcelReporteNetpay).toHaveBeenCalledWith({ _id: 'r1', claveRastreo: 'CLAVE-1' });
    expect(res.headers['content-disposition']).toContain('netpay-reporte-CLAVE-1.xlsx');
  });

  // Fix 2a (2026-09-25): antes de generar el Excel, la ruta consulta Kore para los folios
  // pendientes (consultarFoliosPendientes) — SIEMPRE, y ANTES de leer el detalle para
  // generar el Excel (así el Excel exportado refleja el koreCache recién actualizado).
  test('llama a consultarFoliosPendientes con el id del reporte ANTES de generar el Excel', async () => {
    const orden = [];
    consultarFoliosPendientes.mockImplementation(async (id) => {
      orden.push(`consultarFoliosPendientes:${id}`);
      return { consultados: 2, fallos: [] };
    });
    obtenerDetalleNetpayReporte.mockImplementation(async () => {
      orden.push('obtenerDetalle');
      return { reporte: { _id: 'r1', claveRastreo: 'CLAVE-1' } };
    });
    generarExcelReporteNetpay.mockResolvedValue(Buffer.from('excel-fake'));

    await request(app)
      .get('/netpay/reporte/r1/export')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(orden).toEqual(['consultarFoliosPendientes:r1', 'obtenerDetalle']);
  });

  // Un fallo PARCIAL de Kore en algunos folios (consultarFoliosPendientes nunca lanza, ver
  // netpay-reporte.service.test.js) nunca debe convertir el export en un 500 — el Excel se
  // genera igual con lo que sí se pudo resolver.
  test('fallos parciales al consultar Kore no abortan el export', async () => {
    consultarFoliosPendientes.mockResolvedValue({ consultados: 1, fallos: [{ referencia: 'F2', error: 'boom' }] });
    obtenerDetalleNetpayReporte.mockResolvedValue({ reporte: { _id: 'r1', claveRastreo: 'CLAVE-1' } });
    generarExcelReporteNetpay.mockResolvedValue(Buffer.from('excel-fake'));

    const res = await request(app)
      .get('/netpay/reporte/r1/export')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
  });
});

// Fix 3 (2026-09-25): ver folios relacionados desde el modal ERP de Bancos sin depender de
// abrir el panel de Netpay ni de exportar el Excel — mismo criterio de "solo cablea el HTTP"
// que el resto de este archivo (obtenerPorMovimiento tiene sus propios tests unitarios en
// netpay-reporte.service.test.js).
describe('GET /netpay/reporte/by-movement/:movementId', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('responde 403 sin banks:netpay', async () => {
    const res = await request(app)
      .get('/netpay/reporte/by-movement/mov-1')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(obtenerNetpayReportePorMovimiento).not.toHaveBeenCalled();
  });

  test('200: devuelve el reporte encontrado para ese movimiento', async () => {
    obtenerNetpayReportePorMovimiento.mockResolvedValue({ reporte: { _id: 'r1', movementIdConfirmado: 'mov-1' } });

    const res = await request(app)
      .get('/netpay/reporte/by-movement/mov-1')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(200);
    expect(obtenerNetpayReportePorMovimiento).toHaveBeenCalledWith('mov-1');
    expect(res.body).toEqual({ reporte: { _id: 'r1', movementIdConfirmado: 'mov-1' } });
  });

  test('404 legible cuando no hay ningún reporte para este movimiento', async () => {
    const { NotFoundError } = require('../../shared/errors/AppError');
    obtenerNetpayReportePorMovimiento.mockRejectedValue(new NotFoundError('Reporte Netpay para este movimiento'));

    const res = await request(app)
      .get('/netpay/reporte/by-movement/mov-sin-reporte')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_NETPAY]));

    expect(res.status).toBe(404);
  });
});

// ── Shopify: conciliación de payouts (PR2) ──────────────────────────────────────────────────
// design.md "Routes": todas gatean con PERMISSIONS.BANKS_SHOPIFY. El upload es SÍNCRONO (sin
// llamadas a Kore, CSVs chicos) — a diferencia de /netpay/reporte/upload, responde 200 directo
// con el resultado de cargarReporte(), nunca 202+jobId.
describe('/shopify/reporte/* — requiere banks:shopify', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test.each([
    ['post', '/shopify/reporte/upload'],
    ['get', '/shopify/reporte'],
    ['get', '/shopify/reporte/r1'],
    ['get', '/shopify/reporte/r1/candidatos'],
    ['post', '/shopify/reporte/r1/reevaluar'],
    ['post', '/shopify/reporte/r1/resolver'],
    ['post', '/shopify/reporte/r1/descartar'],
    ['post', '/shopify/reporte/r1/eliminar'],
    ['post', '/shopify/reporte/r1/restaurar'],
  ])('%s %s responde 403 sin banks:shopify', async (metodo, ruta) => {
    const res = await request(app)[metodo](ruta).set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
  });
});

describe('POST /shopify/reporte/upload', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('sin archivo adjunto: 400', async () => {
    const res = await request(app)
      .post('/shopify/reporte/upload')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(400);
    expect(cargarReporteShopify).not.toHaveBeenCalled();
  });

  test('archivo con extensión no permitida (.xlsx): rechazado por el fileFilter de multer', async () => {
    const res = await request(app)
      .post('/shopify/reporte/upload')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]))
      .attach('csvFile', Buffer.from('dummy'), 'reporte.xlsx');

    expect(res.status).toBe(500);
    expect(cargarReporteShopify).not.toHaveBeenCalled();
  });

  // Síncrono (design.md "Upload": "sync 200") — a diferencia de Netpay, responde 200 con el
  // resultado completo de cargarReporte(), nunca 202+jobId (sin Kore de por medio, CSV chico).
  test('archivo .csv válido: llama a cargarReporte con el buffer/nombre/usuario y responde 200 con el resultado', async () => {
    cargarReporteShopify.mockResolvedValue({
      payouts: [{ payoutId: 'PO-1', estatusCarga: 'creado' }],
      pendientes: { filas: [], total: 0, montoNeto: 0 },
      resumen: { total: 1, creados: 1, yaCargados: 0, conflictos: 0, errores: 0 },
    });

    const res = await request(app)
      .post('/shopify/reporte/upload')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]))
      .attach('csvFile', Buffer.from('dummy'), 'payment_transactions_export.csv');

    expect(res.status).toBe(200);
    expect(cargarReporteShopify).toHaveBeenCalledTimes(1);
    const [buffer, nombreArchivo, user] = cargarReporteShopify.mock.calls[0];
    expect(Buffer.isBuffer(buffer)).toBe(true);
    expect(nombreArchivo).toBe('payment_transactions_export.csv');
    expect(user._id).toBe('user-test');
    expect(res.body.resumen).toEqual({ total: 1, creados: 1, yaCargados: 0, conflictos: 0, errores: 0 });
  });

  test('el archivo no se puede leer: propaga el status code tal cual (ej. 400 de un CSV sin columnas requeridas)', async () => {
    const { BadRequestError } = require('../../shared/errors/AppError');
    cargarReporteShopify.mockRejectedValue(new BadRequestError('El archivo CSV no tiene las columnas requeridas'));

    const res = await request(app)
      .post('/shopify/reporte/upload')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]))
      .attach('csvFile', Buffer.from('dummy'), 'payment_transactions_export.csv');

    expect(res.status).toBe(400);
  });
});

describe('GET /shopify/reporte', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('pasa estatus/incluirEliminados al service y devuelve el resultado tal cual', async () => {
    listarShopify.mockResolvedValue({ reportes: [{ _id: 'r1' }] });

    const res = await request(app)
      .get('/shopify/reporte')
      .query({ estatus: 'discrepancia' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(200);
    expect(listarShopify).toHaveBeenCalledWith(expect.objectContaining({ estatus: 'discrepancia', incluirEliminados: false }));
    expect(res.body).toEqual({ reportes: [{ _id: 'r1' }] });
  });
});

describe('GET /shopify/reporte/:id', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('200: devuelve el detalle', async () => {
    obtenerDetalleShopify.mockResolvedValue({ reporte: { _id: 'r1', payoutId: 'PO-1' } });

    const res = await request(app)
      .get('/shopify/reporte/r1')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(200);
    expect(obtenerDetalleShopify).toHaveBeenCalledWith('r1');
    expect(res.body).toEqual({ reporte: { _id: 'r1', payoutId: 'PO-1' } });
  });

  test('404 legible cuando no existe', async () => {
    const { NotFoundError } = require('../../shared/errors/AppError');
    obtenerDetalleShopify.mockRejectedValue(new NotFoundError('Reporte Shopify'));

    const res = await request(app)
      .get('/shopify/reporte/r-inexistente')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(404);
  });
});

describe('GET /shopify/reporte/:id/candidatos', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('pasa modo=ventana al service', async () => {
    buscarCandidatosShopify.mockResolvedValue({ candidatos: [] });

    const res = await request(app)
      .get('/shopify/reporte/r1/candidatos')
      .query({ modo: 'ventana' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(200);
    expect(buscarCandidatosShopify).toHaveBeenCalledWith('r1', 'ventana');
  });
});

describe('POST /shopify/reporte/:id/reevaluar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(router);
  });

  test('re-dispara evaluarReporte', async () => {
    evaluarReporteShopify.mockResolvedValue({ reporte: { _id: 'r1', estatus: 'discrepancia' }, candidatos: [] });

    const res = await request(app)
      .post('/shopify/reporte/r1/reevaluar')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(200);
    expect(evaluarReporteShopify).toHaveBeenCalledWith('r1');
  });
});

describe('POST /shopify/reporte/:id/resolver', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('pasa justificacion/movementIds y devuelve el resultado', async () => {
    resolverReporteShopify.mockResolvedValue({ reporte: { _id: 'r1', estatus: 'resuelto_manual' }, movimientos: [] });

    const res = await request(app)
      .post('/shopify/reporte/r1/resolver')
      .send({ justificacion: 'confirmado a mano', movementIds: ['mov-1'] })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(200);
    expect(resolverReporteShopify).toHaveBeenCalledWith(
      'r1', { justificacion: 'confirmado a mano', movementIds: ['mov-1'] }, expect.objectContaining({ _id: 'user-test' }),
    );
  });

  test('propaga 400 cuando el service rechaza por falta de justificación', async () => {
    const { BadRequestError } = require('../../shared/errors/AppError');
    resolverReporteShopify.mockRejectedValue(new BadRequestError('Se requiere una justificación.'));

    const res = await request(app)
      .post('/shopify/reporte/r1/resolver')
      .send({})
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(400);
  });
});

describe('POST /shopify/reporte/:id/descartar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('pasa motivo y devuelve el resultado', async () => {
    rechazarReporteShopify.mockResolvedValue({ reporte: { _id: 'r1', estatus: 'rechazado' } });

    const res = await request(app)
      .post('/shopify/reporte/r1/descartar')
      .send({ motivo: 'depósito duplicado' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(200);
    expect(rechazarReporteShopify).toHaveBeenCalledWith('r1', { motivo: 'depósito duplicado' }, expect.objectContaining({ _id: 'user-test' }));
  });
});

describe('POST /shopify/reporte/:id/eliminar y /restaurar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use(router);
  });

  test('eliminar: pasa motivo y usuario', async () => {
    eliminarReporteShopify.mockResolvedValue({ reporte: { _id: 'r1', eliminado: true } });

    const res = await request(app)
      .post('/shopify/reporte/r1/eliminar')
      .send({ motivo: 'duplicado' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(200);
    expect(eliminarReporteShopify).toHaveBeenCalledWith('r1', 'duplicado', expect.objectContaining({ _id: 'user-test' }));
  });

  test('restaurar: no requiere body', async () => {
    restaurarReporteShopify.mockResolvedValue({ reporte: { _id: 'r1', eliminado: false } });

    const res = await request(app)
      .post('/shopify/reporte/r1/restaurar')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_SHOPIFY]));

    expect(res.status).toBe(200);
    expect(restaurarReporteShopify).toHaveBeenCalledWith('r1');
  });
});
