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
// `uploadEstadoCuenta`.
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
  correrConciliacion: jest.fn(),
  obtenerCorrida:     jest.fn(),
  listarCorridas:     jest.fn(),
  revertirCorrida:    jest.fn(),
}));

jest.mock('./estado-cuenta-pdf', () => ({
  parseEstadoCuentaReal: jest.fn(),
}));

const express = require('express');
const request = require('supertest');
const router  = require('./bank.routes');
const conciliacionRealService = require('./conciliacion-real.service');
const { parseEstadoCuentaReal } = require('./estado-cuenta-pdf');
const { PERMISSIONS } = require('../../../shared/config/rbac');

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

  test('rechaza un upload que no sea application/pdf (uploadEstadoCuenta dedicado)', async () => {
    const res = await request(app)
      .post('/conciliacion-real/correr')
      .set('x-test-permissions', JSON.stringify(['banks:import']))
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
      .set('x-test-permissions', JSON.stringify(['banks:import']))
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
      .set('x-test-permissions', JSON.stringify(['banks:import']))
      .field('banco', 'BBVA')
      .field('year', '2026')
      .field('month', '10')
      .attach('pdf', PDF_MINIMO, { filename: 'estado.pdf', contentType: 'application/pdf' });

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ runId: 'run-1', resumen: { conciliado: 1, diferencia: 0, ambiguo: 0, falta: 0, sobra: 0, fueraDeMes: 0 } });

    expect(parseEstadoCuentaReal).toHaveBeenCalledTimes(1);
    const [buffer, banco] = parseEstadoCuentaReal.mock.calls[0];
    expect(Buffer.isBuffer(buffer)).toBe(true);
    expect(banco).toBe('BBVA');

    expect(conciliacionRealService.correrConciliacion).toHaveBeenCalledTimes(1);
    const [bancoArg, yearArg, monthArg, lineasArg, usuarioArg, archivoArg] = conciliacionRealService.correrConciliacion.mock.calls[0];
    expect(bancoArg).toBe('BBVA');
    expect(yearArg).toBe('2026');
    expect(monthArg).toBe('10');
    expect(lineasArg).toEqual(lineasParseadas);
    expect(usuarioArg).toEqual({ _id: 'user-test', nombre: 'Usuario de Prueba' });
    expect(archivoArg.nombre).toBe('estado.pdf');
    expect(typeof archivoArg.sha256).toBe('string');
    expect(archivoArg.sha256).toHaveLength(64);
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

  test('happy path: delega en listarCorridas con los query params', async () => {
    conciliacionRealService.listarCorridas.mockResolvedValue([{ runId: 'run-1', estado: 'aplicada' }]);

    const res = await request(app)
      .get('/conciliacion-real/corridas')
      .query({ banco: 'BBVA', year: '2026', month: '10' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual([{ runId: 'run-1', estado: 'aplicada' }]);
    expect(conciliacionRealService.listarCorridas).toHaveBeenCalledWith({ banco: 'BBVA', year: '2026', month: '10' });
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

  test('happy path: delega en obtenerCorrida con el runId', async () => {
    conciliacionRealService.obtenerCorrida.mockResolvedValue({ runId: 'run-1', estado: 'aplicada', lineas: [] });

    const res = await request(app)
      .get('/conciliacion-real/corridas/run-1')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ runId: 'run-1', estado: 'aplicada', lineas: [] });
    expect(conciliacionRealService.obtenerCorrida).toHaveBeenCalledWith('run-1');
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
    expect(res.body.required).toEqual(['banks:admin']);
    expect(conciliacionRealService.revertirCorrida).not.toHaveBeenCalled();
  });

  test('happy path: con banks:admin delega en revertirCorrida con el runId y el usuario autenticado', async () => {
    conciliacionRealService.revertirCorrida.mockResolvedValue({ runId: 'run-1', estado: 'revertida' });

    const res = await request(app)
      .post('/conciliacion-real/corridas/run-1/revertir')
      .set('x-test-permissions', JSON.stringify(['banks:admin']));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ runId: 'run-1', estado: 'revertida' });
    expect(conciliacionRealService.revertirCorrida).toHaveBeenCalledWith('run-1', expect.objectContaining({ _id: 'user-test', nombre: 'Usuario de Prueba' }));
  });
});
