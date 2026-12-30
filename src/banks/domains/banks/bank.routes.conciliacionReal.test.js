'use strict';

// bank.routes.conciliacionReal.test.js — Fase 5 ("rutas + permisos") de "Conciliación
// Bancaria contra Estado de Cuenta Real" (design.md sección F, tasks.md 5.1-5.2, topic
// sdd/conciliacion-bancaria-estado-cuenta-real). Archivo separado de bank.routes.test.js
// (mismo criterio ya usado por erp.routes.recuperarFolioFiscal.test.js /
// erp.routes.ultimaCorridaFolioFiscal.test.js: una unidad nueva, autocontenida, sin
// arriesgar los demás tests de ese archivo).
//
// Cobertura (tasks.md 5.2): 403 revertir con solo banks:import (sin banks:admin), 403
// sin ningún permiso otorgado (simula no autenticado — mismo criterio de mock de
// auth.real ya usado en bank.routes.test.js: `authenticate` siempre puebla req.user,
// `permit` resuelve 403 contra el header `x-test-permissions`; sin ese header, el mock
// usa `[]`, igual que un caller sin credenciales nunca llegaría a pasar ningún gate de
// permiso real), happy-path 200 en las 4 rutas (servicio mockeado, nunca una corrida
// real) y rechazo de un upload que no sea application/pdf vía el multer dedicado
// `uploadEstadoCuenta`. Incluye además (2026-12-15) 403 con el permiso genérico
// correspondiente (banks:import/banks:read/banks:admin) pero SIN banks:conciliacion-real
// en las 5 rutas — segundo candado de sección (ver PERMISSIONS.BANKS_CONCILIACION_REAL en
// rbac.js), exigido ADEMÁS del permiso genérico, no en su lugar.
jest.mock('../../shared/middleware/auth.real', () => ({
  authenticate: (req, _res, next) => {
    req.user = {
      _id:    'user-test',
      nombre: 'Usuario de Prueba',
      role:   req.headers['x-test-role'] || 'test-role',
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
  // permitAny (addendum solicitud-cobro-numo-shopify) — requerido solo porque este archivo
  // termina cargando erp.routes.js vía bank.routes.js; mismo header x-test-permissions, OR.
  permitAny: (...perms) => (req, res, next) => {
    const granted = JSON.parse(req.headers['x-test-permissions'] || '[]');
    const ok = perms.some(p => granted.includes(p));
    if (!ok) {
      return res.status(403).json({ error: 'Permisos insuficientes para esta acción.', required: perms });
    }
    next();
  },
}));

jest.mock('./conciliacion-real.service', () => ({
  correrConciliacion:          jest.fn(),
  obtenerCorrida:              jest.fn(),
  listarCorridas:              jest.fn(),
  revertirCorrida:             jest.fn(),
  exportarNoConciliados:       jest.fn(),
  obtenerCruceConPolizas:      jest.fn(),
  obtenerCruceSinEstadoCuenta: jest.fn(),
}));

jest.mock('./estado-cuenta-pdf', () => ({
  parseEstadoCuentaReal: jest.fn(),
}));

jest.mock('./conciliacion-manual-poliza-movimientos.service', () => ({
  getMovimientosPorPoliza: jest.fn(),
}));

jest.mock('./estado-cuenta-auditoria.service', () => ({
  registrarAuditoriaEstadoCuenta: jest.fn().mockResolvedValue(undefined),
  buscarArchivoDuplicado: jest.fn().mockResolvedValue(null),
}));

// CRITICAL de riesgo (revisión 4R): /correr y /export ahora calculan `rolActual`
// vía hasOcultoRolesBypass(req.user) (mismo patrón que el resto de bank.routes.js,
// ver /auxiliar ~línea 892) — necesita rbac-store mockeado, igual que
// bank.routes.test.js (jest.mock('../../../shared/services/rbac-store')), para no
// golpear Postgres real desde este archivo de test.
jest.mock('../../../shared/services/rbac-store');

const express = require('express');
const request = require('supertest');
const router  = require('./bank.routes');
const conciliacionRealService = require('./conciliacion-real.service');
const { getMovimientosPorPoliza } = require('./conciliacion-manual-poliza-movimientos.service');
const { parseEstadoCuentaReal } = require('./estado-cuenta-pdf');
const estadoCuentaAuditoriaService = require('./estado-cuenta-auditoria.service');
const { PERMISSIONS } = require('../../../shared/config/rbac');
const { NotFoundError } = require('../../shared/errors/AppError');
const rbacStore = require('../../../shared/services/rbac-store');

const PDF_MINIMO = Buffer.from('%PDF-1.4 contenido de prueba');

function appConRouter() {
  const app = express();
  app.use(express.json());
  app.use('/', router);
  return app;
}

describe('POST /conciliacion-real/correr', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false); // sin banks:admin/bypass por defecto
    app = appConRouter();
  });

  test('403 sin ningún permiso otorgado (simula no autenticado)', async () => {
    const res = await request(app)
      .post('/conciliacion-real/correr')
      .field('banco', 'BBVA')
      .field('year', '2026')
      .field('month', '10')
      .attach('pdf', PDF_MINIMO, { filename: 'estado.pdf', contentType: 'application/pdf' });

    expect(res.status).toBe(403);
    expect(parseEstadoCuentaReal).not.toHaveBeenCalled();
    expect(conciliacionRealService.correrConciliacion).not.toHaveBeenCalled();
  });

  test('403 con banks:import pero SIN banks:conciliacion-real (segundo candado de sección)', async () => {
    const res = await request(app)
      .post('/conciliacion-real/correr')
      .set('x-test-permissions', JSON.stringify(['banks:import']))
      .field('banco', 'BBVA')
      .field('year', '2026')
      .field('month', '10')
      .attach('pdf', PDF_MINIMO, { filename: 'estado.pdf', contentType: 'application/pdf' });

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual(['banks:import', PERMISSIONS.BANKS_CONCILIACION_REAL]);
    expect(conciliacionRealService.correrConciliacion).not.toHaveBeenCalled();
  });

  test('rechaza un upload que no sea application/pdf (uploadEstadoCuenta dedicado)', async () => {
    const res = await request(app)
      .post('/conciliacion-real/correr')
      .set('x-test-permissions', JSON.stringify(['banks:import', PERMISSIONS.BANKS_CONCILIACION_REAL]))
      .field('banco', 'BBVA')
      .field('year', '2026')
      .field('month', '10')
      .attach('pdf', Buffer.from('no es un pdf'), { filename: 'estado.xlsx', contentType: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' });

    // Los 3 multers del archivo (`upload`, `uploadFichaImagen`, `uploadEstadoCuenta`)
    // rechazan con un BadRequestError (AppError, statusCode 400) en vez del Error
    // genérico de antes (que error-handler.js no reconocía y caía al fallback 500
    // — hallazgo CRITICAL de confiabilidad, review de la Fase 5, cerrado acá).
    // Este router de prueba no monta error-handler.js (solo prueba ruteo/permisos,
    // mismo criterio que el resto de este archivo) — el status 400 ya lo resuelve
    // el manejador DEFAULT de Express a partir de `err.statusCode`, sin necesitar
    // el middleware centralizado; el body JSON con `{error}` SÍ depende de ese
    // middleware (ver error-handler.js) y se prueba en producción vía app.js, no acá.
    expect(res.status).toBe(400);
    expect(parseEstadoCuentaReal).not.toHaveBeenCalled();
    expect(conciliacionRealService.correrConciliacion).not.toHaveBeenCalled();
  });

  test('responde 400 si no se envía ningún archivo', async () => {
    const res = await request(app)
      .post('/conciliacion-real/correr')
      .set('x-test-permissions', JSON.stringify(['banks:import', PERMISSIONS.BANKS_CONCILIACION_REAL]))
      .field('banco', 'BBVA')
      .field('year', '2026')
      .field('month', '10');

    expect(res.status).toBe(400);
    expect(parseEstadoCuentaReal).not.toHaveBeenCalled();
  });

  test('happy path: parsea el PDF y delega en correrConciliacion con las líneas ya parseadas', async () => {
    const lineasParseadas = [{ idx: 1, fecha: new Date('2026-10-05'), concepto: 'SPEI', deposito: 1000, retiro: null, saldo: 5000, numeroAutorizacion: null, referenciaNumerica: '123456789' }];
    parseEstadoCuentaReal.mockResolvedValue({ lineas: lineasParseadas, meta: { banco: 'BBVA', periodo: { desde: null, hasta: null }, cuentaUltimos4: null, totalesDeclarados: null, paginas: 1 } });
    conciliacionRealService.correrConciliacion.mockResolvedValue({
      runId: 'run-1', resumen: { conciliado: 1, diferencia: 0, ambiguo: 0, falta: 0, sobra: 0, fueraDeMes: 0 },
    });

    const res = await request(app)
      .post('/conciliacion-real/correr')
      .set('x-test-permissions', JSON.stringify(['banks:import', PERMISSIONS.BANKS_CONCILIACION_REAL]))
      .field('banco', 'BBVA')
      .field('year', '2026')
      .field('month', '10')
      .attach('pdf', PDF_MINIMO, { filename: 'estado.pdf', contentType: 'application/pdf' });

    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      runId: 'run-1',
      resumen: { conciliado: 1, diferencia: 0, ambiguo: 0, falta: 0, sobra: 0, fueraDeMes: 0 },
      archivoDuplicado: null,
    });

    // Auditoría (best-effort, nunca bloquea): se registra ANTES de correrConciliacion,
    // con las mismas líneas ya parseadas y el mismo archivo/usuario.
    expect(estadoCuentaAuditoriaService.registrarAuditoriaEstadoCuenta).toHaveBeenCalledWith(
      'BBVA', '2026', '10', lineasParseadas,
      { _id: 'user-test', nombre: 'Usuario de Prueba' },
      expect.objectContaining({ nombre: 'estado.pdf' }),
    );
    expect(estadoCuentaAuditoriaService.buscarArchivoDuplicado).toHaveBeenCalledTimes(1);

    expect(parseEstadoCuentaReal).toHaveBeenCalledTimes(1);
    const [buffer, banco] = parseEstadoCuentaReal.mock.calls[0];
    expect(Buffer.isBuffer(buffer)).toBe(true);
    expect(banco).toBe('BBVA');

    expect(conciliacionRealService.correrConciliacion).toHaveBeenCalledTimes(1);
    const [bancoArg, yearArg, monthArg, lineasArg, usuarioArg, archivoArg, rolActualArg] = conciliacionRealService.correrConciliacion.mock.calls[0];
    expect(bancoArg).toBe('BBVA');
    expect(yearArg).toBe('2026');
    expect(monthArg).toBe('10');
    expect(lineasArg).toEqual(lineasParseadas);
    expect(usuarioArg).toEqual({ _id: 'user-test', nombre: 'Usuario de Prueba' });
    expect(archivoArg.nombre).toBe('estado.pdf');
    expect(typeof archivoArg.sha256).toBe('string');
    expect(archivoArg.sha256).toHaveLength(64);
    // CRITICAL de riesgo (revisión 4R): sin banks:admin/bypass, rolActual = rol real.
    expect(rolActualArg).toBe('test-role');
  });

  test('CRITICAL (revisión 4R): con banks:admin (bypass de oculto-por-rol), rolActual viaja null', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_ADMIN);
    const lineasParseadas = [{ idx: 1, fecha: new Date('2026-10-05'), concepto: 'SPEI', deposito: 1000, retiro: null, saldo: 5000, numeroAutorizacion: null, referenciaNumerica: '123456789' }];
    parseEstadoCuentaReal.mockResolvedValue({ lineas: lineasParseadas, meta: {} });
    conciliacionRealService.correrConciliacion.mockResolvedValue({ runId: 'run-2', resumen: {} });

    await request(app)
      .post('/conciliacion-real/correr')
      .set('x-test-permissions', JSON.stringify(['banks:import', PERMISSIONS.BANKS_CONCILIACION_REAL]))
      .field('banco', 'BBVA')
      .field('year', '2026')
      .field('month', '10')
      .attach('pdf', PDF_MINIMO, { filename: 'estado.pdf', contentType: 'application/pdf' });

    const [, , , , , , rolActualArg] = conciliacionRealService.correrConciliacion.mock.calls[0];
    expect(rolActualArg).toBeNull();
  });

  test('si el archivo ya se subió antes (mismo sha256), la corrida igual corre y la respuesta trae el aviso', async () => {
    const lineasParseadas = [{ idx: 1, fecha: new Date('2026-10-05'), concepto: 'SPEI', deposito: 1000, retiro: null, saldo: 5000, numeroAutorizacion: null, referenciaNumerica: '123456789' }];
    parseEstadoCuentaReal.mockResolvedValue({ lineas: lineasParseadas, meta: {} });
    conciliacionRealService.correrConciliacion.mockResolvedValue({ runId: 'run-3', resumen: {} });
    estadoCuentaAuditoriaService.buscarArchivoDuplicado.mockResolvedValueOnce({
      runId: 'run-viejo', banco: 'BBVA', year: 2026, month: 9, fecha: new Date('2026-11-01'),
    });

    const res = await request(app)
      .post('/conciliacion-real/correr')
      .set('x-test-permissions', JSON.stringify(['banks:import', PERMISSIONS.BANKS_CONCILIACION_REAL]))
      .field('banco', 'BBVA')
      .field('year', '2026')
      .field('month', '10')
      .attach('pdf', PDF_MINIMO, { filename: 'estado.pdf', contentType: 'application/pdf' });

    expect(res.status).toBe(200);
    expect(res.body.archivoDuplicado).toEqual(expect.objectContaining({ runId: 'run-viejo', banco: 'BBVA' }));
    // Solo advertencia: correrConciliacion se invoca igual, la carga nunca se bloquea.
    expect(conciliacionRealService.correrConciliacion).toHaveBeenCalledTimes(1);
  });
});

describe('GET /conciliacion-real/corridas', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = appConRouter();
  });

  test('403 sin ningún permiso otorgado (simula no autenticado)', async () => {
    const res = await request(app).get('/conciliacion-real/corridas').query({ banco: 'BBVA', year: 2026, month: 10 });

    expect(res.status).toBe(403);
    expect(conciliacionRealService.listarCorridas).not.toHaveBeenCalled();
  });

  test('403 con banks:read pero SIN banks:conciliacion-real (segundo candado de sección)', async () => {
    const res = await request(app)
      .get('/conciliacion-real/corridas')
      .query({ banco: 'BBVA', year: 2026, month: 10 })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(403);
    expect(conciliacionRealService.listarCorridas).not.toHaveBeenCalled();
  });

  test('happy path: delega en listarCorridas con los query params', async () => {
    conciliacionRealService.listarCorridas.mockResolvedValue([{ runId: 'run-1', estado: 'aplicada' }]);

    const res = await request(app)
      .get('/conciliacion-real/corridas')
      .query({ banco: 'BBVA', year: '2026', month: '10' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual([{ runId: 'run-1', estado: 'aplicada' }]);
    expect(conciliacionRealService.listarCorridas).toHaveBeenCalledWith({ banco: 'BBVA', year: '2026', month: '10' });
  });
});

// GET /conciliacion-real/cruce-sin-estado-cuenta — decisión de sesión 2026-12-24
// ("Opción B"): Conciliación Manual sin estado de cuenta cargado, proyección en
// vivo sobre BankMovement, mismo permiso que /corridas (lectura del mismo dominio).
describe('GET /conciliacion-real/cruce-sin-estado-cuenta', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false); // sin banks:admin/bypass por defecto
    app = appConRouter();
  });

  test('403 sin ningún permiso otorgado (simula no autenticado)', async () => {
    const res = await request(app)
      .get('/conciliacion-real/cruce-sin-estado-cuenta')
      .query({ banco: 'BBVA', year: 2026, month: 10 });

    expect(res.status).toBe(403);
    expect(conciliacionRealService.obtenerCruceSinEstadoCuenta).not.toHaveBeenCalled();
  });

  test('403 con banks:read pero SIN banks:conciliacion-real (segundo candado de sección)', async () => {
    const res = await request(app)
      .get('/conciliacion-real/cruce-sin-estado-cuenta')
      .query({ banco: 'BBVA', year: 2026, month: 10 })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(403);
    expect(conciliacionRealService.obtenerCruceSinEstadoCuenta).not.toHaveBeenCalled();
  });

  test('happy path: delega en obtenerCruceSinEstadoCuenta con banco/year/month y rolActual = rol real', async () => {
    const cruce = { runId: null, banco: 'BBVA', year: 2026, month: 10, lineas: [] };
    conciliacionRealService.obtenerCruceSinEstadoCuenta.mockResolvedValue(cruce);

    const res = await request(app)
      .get('/conciliacion-real/cruce-sin-estado-cuenta')
      .query({ banco: 'BBVA', year: '2026', month: '10' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(cruce);
    expect(conciliacionRealService.obtenerCruceSinEstadoCuenta).toHaveBeenCalledWith('BBVA', '2026', '10', 'test-role');
  });

  test('CRITICAL (mismo criterio que /correr y /export): con banks:admin (bypass de oculto-por-rol), rolActual viaja null', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_ADMIN);
    conciliacionRealService.obtenerCruceSinEstadoCuenta.mockResolvedValue({ runId: null, banco: 'BBVA', year: 2026, month: 10, lineas: [] });

    await request(app)
      .get('/conciliacion-real/cruce-sin-estado-cuenta')
      .query({ banco: 'BBVA', year: '2026', month: '10' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    const [, , , rolActualArg] = conciliacionRealService.obtenerCruceSinEstadoCuenta.mock.calls[0];
    expect(rolActualArg).toBeNull();
  });
});

describe('GET /conciliacion-real/corridas/:runId', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = appConRouter();
  });

  test('403 sin ningún permiso otorgado (simula no autenticado)', async () => {
    const res = await request(app).get('/conciliacion-real/corridas/run-1');

    expect(res.status).toBe(403);
    expect(conciliacionRealService.obtenerCorrida).not.toHaveBeenCalled();
  });

  test('403 con banks:read pero SIN banks:conciliacion-real (segundo candado de sección)', async () => {
    const res = await request(app)
      .get('/conciliacion-real/corridas/run-1')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(403);
    expect(conciliacionRealService.obtenerCorrida).not.toHaveBeenCalled();
  });

  test('happy path: delega en obtenerCorrida con el runId', async () => {
    conciliacionRealService.obtenerCorrida.mockResolvedValue({ runId: 'run-1', estado: 'aplicada', lineas: [] });

    const res = await request(app)
      .get('/conciliacion-real/corridas/run-1')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ runId: 'run-1', estado: 'aplicada', lineas: [] });
    expect(conciliacionRealService.obtenerCorrida).toHaveBeenCalledWith('run-1');
  });
});

// GET /conciliacion-real/corridas/:runId/cruce-polizas — change conciliacion-manual-fase-c
// (2026-12-16, vista de solo lectura: cruza Fase A con Fase B). Mismo permiso que
// GET /corridas/:runId (BANKS_READ + BANKS_CONCILIACION_REAL) — una vista de lectura
// más sobre la misma corrida (design.md).
describe('GET /conciliacion-real/corridas/:runId/cruce-polizas', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = appConRouter();
  });

  test('403 sin ningún permiso otorgado (simula no autenticado)', async () => {
    const res = await request(app).get('/conciliacion-real/corridas/run-1/cruce-polizas');

    expect(res.status).toBe(403);
    expect(conciliacionRealService.obtenerCruceConPolizas).not.toHaveBeenCalled();
  });

  test('403 con banks:read pero SIN banks:conciliacion-real (segundo candado de sección)', async () => {
    const res = await request(app)
      .get('/conciliacion-real/corridas/run-1/cruce-polizas')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(403);
    expect(conciliacionRealService.obtenerCruceConPolizas).not.toHaveBeenCalled();
  });

  test('404 cuando el runId no existe', async () => {
    conciliacionRealService.obtenerCruceConPolizas.mockRejectedValue(new NotFoundError('Corrida de conciliación'));

    const res = await request(app)
      .get('/conciliacion-real/corridas/no-existe/cruce-polizas')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(404);
  });

  test('happy path: delega en obtenerCruceConPolizas con el runId', async () => {
    const cruce = { runId: 'run-1', banco: 'BBVA', year: 2026, month: 10, lineas: [] };
    conciliacionRealService.obtenerCruceConPolizas.mockResolvedValue(cruce);

    const res = await request(app)
      .get('/conciliacion-real/corridas/run-1/cruce-polizas')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(cruce);
    expect(conciliacionRealService.obtenerCruceConPolizas).toHaveBeenCalledWith('run-1');
  });
});

// GET /conciliacion-real/polizas/:polizaId/movimientos — ver movimientos de la póliza
// (2026-12-30, pedido explícito del usuario). Mismo permiso que cruce-polizas: vive en
// Bancos, no en Pólizas, a propósito (ver cabecera del servicio).
describe('GET /conciliacion-real/polizas/:polizaId/movimientos', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = appConRouter();
  });

  test('403 sin ningún permiso otorgado (simula no autenticado)', async () => {
    const res = await request(app).get('/conciliacion-real/polizas/348/movimientos');

    expect(res.status).toBe(403);
    expect(getMovimientosPorPoliza).not.toHaveBeenCalled();
  });

  test('403 con banks:read pero SIN banks:conciliacion-real (segundo candado de sección)', async () => {
    const res = await request(app)
      .get('/conciliacion-real/polizas/348/movimientos')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(403);
    expect(getMovimientosPorPoliza).not.toHaveBeenCalled();
  });

  test('404 cuando la póliza no existe', async () => {
    getMovimientosPorPoliza.mockRejectedValue(new NotFoundError('Póliza'));

    const res = await request(app)
      .get('/conciliacion-real/polizas/no-existe/movimientos')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(404);
  });

  test('happy path: delega en getMovimientosPorPoliza con el polizaId y la serie/folioExterno de la query', async () => {
    const detalle = { polizaId: 348, polizaNumero: 802, tipo: 'I', fecha: '2026-10-15', estado: 'contabilizada', movimientos: [] };
    getMovimientosPorPoliza.mockResolvedValue(detalle);

    const res = await request(app)
      .get('/conciliacion-real/polizas/348/movimientos?serie=E0&folioExterno=260700017')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(detalle);
    expect(getMovimientosPorPoliza).toHaveBeenCalledWith('348', { serie: 'E0', folioExterno: '260700017' });
  });

  test('sin serie/folioExterno en la query, se llaman como null (no "undefined" string)', async () => {
    getMovimientosPorPoliza.mockResolvedValue({ polizaId: 348, movimientos: [] });

    await request(app)
      .get('/conciliacion-real/polizas/348/movimientos')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(getMovimientosPorPoliza).toHaveBeenCalledWith('348', { serie: null, folioExterno: null });
  });
});

describe('POST /conciliacion-real/corridas/:runId/revertir', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = appConRouter();
  });

  test('403 sin ningún permiso otorgado (simula no autenticado)', async () => {
    const res = await request(app).post('/conciliacion-real/corridas/run-1/revertir');

    expect(res.status).toBe(403);
    expect(conciliacionRealService.revertirCorrida).not.toHaveBeenCalled();
  });

  test('403 con banks:import pero SIN banks:admin', async () => {
    const res = await request(app)
      .post('/conciliacion-real/corridas/run-1/revertir')
      .set('x-test-permissions', JSON.stringify(['banks:import']));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual(['banks:admin', PERMISSIONS.BANKS_CONCILIACION_REAL]);
    expect(conciliacionRealService.revertirCorrida).not.toHaveBeenCalled();
  });

  test('403 con banks:admin pero SIN banks:conciliacion-real (segundo candado de sección)', async () => {
    const res = await request(app)
      .post('/conciliacion-real/corridas/run-1/revertir')
      .set('x-test-permissions', JSON.stringify(['banks:admin']));

    expect(res.status).toBe(403);
    expect(conciliacionRealService.revertirCorrida).not.toHaveBeenCalled();
  });

  test('happy path: con banks:admin delega en revertirCorrida con el runId y el usuario autenticado', async () => {
    conciliacionRealService.revertirCorrida.mockResolvedValue({ runId: 'run-1', estado: 'revertida' });

    const res = await request(app)
      .post('/conciliacion-real/corridas/run-1/revertir')
      .set('x-test-permissions', JSON.stringify(['banks:admin', PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ runId: 'run-1', estado: 'revertida' });
    expect(conciliacionRealService.revertirCorrida).toHaveBeenCalledWith('run-1', expect.objectContaining({ _id: 'user-test', nombre: 'Usuario de Prueba' }));
  });
});

describe('GET /conciliacion-real/corridas/:runId/export', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false); // sin banks:admin/bypass por defecto
    app = appConRouter();
  });

  test('403 sin ningún permiso otorgado (simula no autenticado)', async () => {
    const res = await request(app).get('/conciliacion-real/corridas/run-1/export');

    expect(res.status).toBe(403);
    expect(conciliacionRealService.obtenerCorrida).not.toHaveBeenCalled();
    expect(conciliacionRealService.exportarNoConciliados).not.toHaveBeenCalled();
  });

  // Solo lectura: BANKS_READ alcanza, a diferencia de /correr (banks:import) y
  // /revertir (banks:admin) — mismo criterio que /indicadores/reporte.
  test('404 cuando el runId no existe', async () => {
    conciliacionRealService.obtenerCorrida.mockRejectedValue(new NotFoundError('Corrida de conciliación'));

    const res = await request(app)
      .get('/conciliacion-real/corridas/no-existe/export')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(404);
    expect(conciliacionRealService.exportarNoConciliados).not.toHaveBeenCalled();
  });

  test('403 con banks:read pero SIN banks:conciliacion-real (segundo candado de sección)', async () => {
    const res = await request(app)
      .get('/conciliacion-real/corridas/run-1/export')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(403);
    expect(conciliacionRealService.obtenerCorrida).not.toHaveBeenCalled();
    expect(conciliacionRealService.exportarNoConciliados).not.toHaveBeenCalled();
  });

  test('happy path: delega en exportarNoConciliados con el `run` ya obtenido (sin doble fetch) y responde el xlsx con headers de descarga', async () => {
    const run = { runId: 'run-1', banco: 'BBVA', year: 2026, month: 10 };
    conciliacionRealService.obtenerCorrida.mockResolvedValue(run);
    conciliacionRealService.exportarNoConciliados.mockResolvedValue(Buffer.from('xlsx-fake'));

    const res = await request(app)
      .get('/conciliacion-real/corridas/run-1/export')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toBe('application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    expect(res.headers['content-disposition']).toBe('attachment; filename="Conciliacion-BBVA-2026-10-NoMatcheados.xlsx"');
    expect(conciliacionRealService.obtenerCorrida).toHaveBeenCalledWith('run-1');
    expect(conciliacionRealService.obtenerCorrida).toHaveBeenCalledTimes(1); // WARNING resiliencia/legibilidad: un solo fetch del documento
    // WARNING (revisión 4R): exportarNoConciliados recibe el `run` ya obtenido, no el runId crudo.
    expect(conciliacionRealService.exportarNoConciliados).toHaveBeenCalledWith(run, 'test-role');
  });

  test('CRITICAL (revisión 4R): con banks:admin (bypass de oculto-por-rol), rolActual viaja null al export', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_ADMIN);
    const run = { runId: 'run-1', banco: 'BBVA', year: 2026, month: 10 };
    conciliacionRealService.obtenerCorrida.mockResolvedValue(run);
    conciliacionRealService.exportarNoConciliados.mockResolvedValue(Buffer.from('xlsx-fake'));

    await request(app)
      .get('/conciliacion-real/corridas/run-1/export')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL]));

    expect(conciliacionRealService.exportarNoConciliados).toHaveBeenCalledWith(run, null);
  });
});
