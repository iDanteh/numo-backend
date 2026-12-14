'use strict';

// numo-collection-request.routes.test.js — solicitud-cobro-numo-shopify (PR2, Phase 3.2).
// Mismo criterio de "mockear los límites de I/O" que collection-request.routes.test.js:
// prueba el CONTRATO HTTP de este router (permit()/permitAny() wiring, parseo de "cxcs",
// paso de args al service, 404 de /:id/buscar) — no la lógica interna de
// numo-collection-request.service.js (ya cubierta en numo-collection-request.service.test.js)
// ni la de numoShopifyMatchCron.js (ya cubierta en numoShopifyMatchCron.test.js).
jest.mock('./NumoCollectionRequest.model');
jest.mock('./numo-collection-request.service');
jest.mock('../../jobs/numoShopifyMatchCron', () => ({ evaluarPendientes: jest.fn() }));
jest.mock('../../../shared/services/rbac-store', () => ({
  hasPermission:     jest.fn(),
  hasAllPermissions: jest.fn(),
  invalidate:        jest.fn(),
  getPermissions:    jest.fn(),
  roleExists:        jest.fn(),
}));

// Mismo "mockReqUser" mutable que collection-request.routes.test.js — permitAny() local de
// este router llama rbacStore.hasPermission (no solo permit()), así que cada test fija
// explícitamente qué permisos tiene el rol simulado vía mocks de rbacStore + el header
// x-test-permissions (para permit()).
let mockReqUser = { _id: 'user-1', role: 'test-role', extraPermissions: [] };

jest.mock('../../shared/middleware/auth.real', () => ({
  authenticate: (req, _res, next) => {
    req.user = mockReqUser;
    next();
  },
  permit: (...perms) => (req, res, next) => {
    const granted = JSON.parse(req.headers['x-test-permissions'] || '[]');
    const ok = perms.every((p) => granted.includes(p));
    if (!ok) return res.status(403).json({ error: 'Permisos insuficientes para esta acción.', required: perms });
    next();
  },
  // permitAny — ahora compartido (addendum PR2, ya no local a este router), re-exportado vía
  // auth.real igual que permit/authenticate. Llama rbacStore.hasPermission (no el header
  // x-test-permissions) — cada test de este archivo ya fija rbacStore.hasPermission.mockImplementation
  // explícitamente para las rutas gateadas con permitAny, ver comentario de mockReqUser arriba.
  permitAny: (...perms) => async (req, res, next) => {
    const role = req.user?.role;
    if (!role) return res.status(401).json({ error: 'No autenticado' });
    const rbacStoreMock = require('../../../shared/services/rbac-store');
    const checks = await Promise.all(
      perms.map((p) => rbacStoreMock.hasPermission(role, p, req.user.extraPermissions)),
    );
    if (!checks.some(Boolean)) {
      return res.status(403).json({ error: 'Permisos insuficientes para esta acción.', required: perms });
    }
    next();
  },
}));

const express = require('express');
const request = require('supertest');
const errorHandler = require('../../shared/middleware/error-handler');
const { ForbiddenError } = require('../../shared/errors/AppError');
const router = require('./numo-collection-request.routes');
const service = require('./numo-collection-request.service');
const NumoCollectionRequest = require('./NumoCollectionRequest.model');
const { evaluarPendientes } = require('../../jobs/numoShopifyMatchCron');
const rbacStore = require('../../../shared/services/rbac-store');
const { PERMISSIONS } = require('../../../shared/config/rbac');

const WRITE_ONLY = JSON.stringify([PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE]);
const CONFIRM_ONLY = JSON.stringify([PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM]);

function buildApp() {
  const app = express();
  app.use(express.json());
  app.use('/', router);
  app.use(errorHandler);
  return app;
}

describe('numo-collection-request.routes.js', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    mockReqUser = { _id: 'user-1', role: 'test-role', extraPermissions: [] };
    app = buildApp();
  });

  describe('POST / — spec.md "Creation"', () => {
    test('sin collections:shopify:write -> 403, service.create nunca se llama', async () => {
      const res = await request(app).post('/').set('x-test-permissions', JSON.stringify([]))
        .field('cxcs', '[]').field('fechaVenta', '2026-11-10');

      expect(res.status).toBe(403);
      expect(res.body.required).toEqual([PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE]);
      expect(service.create).not.toHaveBeenCalled();
    });

    test('con permiso: parsea "cxcs" (JSON stringificado) + adjunta el comprobante -> service.create recibe el input armado', async () => {
      service.create.mockResolvedValue({ _id: 'ncr-1', status: 'buscando' });

      const res = await request(app)
        .post('/')
        .set('x-test-permissions', WRITE_ONLY)
        .field('cxcs', JSON.stringify([{ erpId: 'CXC-1', montoVenta: 500 }]))
        .field('fechaVenta', '2026-11-10T00:00:00.000Z')
        .attach('comprobante', Buffer.from('fake-img'), { filename: 'foto.png', contentType: 'image/png' });

      expect(res.status).toBe(201);
      expect(res.body).toEqual({ _id: 'ncr-1', status: 'buscando' });
      expect(service.create).toHaveBeenCalledTimes(1);
      const [input, actor] = service.create.mock.calls[0];
      expect(input.cxcs).toEqual([{ erpId: 'CXC-1', montoVenta: 500 }]);
      expect(input.fechaVenta).toBe('2026-11-10T00:00:00.000Z');
      expect(input.comprobante).toMatchObject({ mimetype: 'image/png', originalName: 'foto.png' });
      expect(actor).toBe(mockReqUser);
    });

    test('"cxcs" con JSON inválido -> 400, nunca llega al service (BadRequestError vía errorHandler real)', async () => {
      const res = await request(app)
        .post('/')
        .set('x-test-permissions', WRITE_ONLY)
        .field('cxcs', '{esto no es un arreglo JSON válido')
        .field('fechaVenta', '2026-11-10');

      expect(res.status).toBe(400);
      expect(service.create).not.toHaveBeenCalled();
    });

    // RESIL-002 (ronda de corrección post-review, hallazgo determinístico): el fileFilter de
    // multer lanzaba un Error plano para un mimetype no soportado -> error-handler.js solo
    // reconoce err.name === 'MulterError', así que esto caía al branch genérico -> 500 +
    // mensaje enmascarado en producción. Debe ser un 400 real (BadRequestError) con el
    // mensaje real.
    test('comprobante con mimetype no soportado -> 400 con el mensaje real (BadRequestError, no 500 enmascarado)', async () => {
      const res = await request(app)
        .post('/')
        .set('x-test-permissions', WRITE_ONLY)
        .field('cxcs', JSON.stringify([{ erpId: 'CXC-1', montoVenta: 500 }]))
        .field('fechaVenta', '2026-11-10')
        .attach('comprobante', Buffer.from('fake-exe'), { filename: 'virus.exe', contentType: 'application/x-msdownload' });

      expect(res.status).toBe(400);
      expect(res.body.error).toMatch(/Tipo no soportado/);
      expect(service.create).not.toHaveBeenCalled();
    });
  });

  describe('GET / — design.md "RBAC": solo collections:shopify:confirm ve TODAS', () => {
    test('con solo collections:shopify:write -> 403', async () => {
      const res = await request(app).get('/').set('x-test-permissions', WRITE_ONLY);
      expect(res.status).toBe(403);
      expect(service.list).not.toHaveBeenCalled();
    });

    test('con collections:shopify:confirm -> 200, delega en service.list(req.query)', async () => {
      service.list.mockResolvedValue([{ _id: 'ncr-1' }]);
      const res = await request(app).get('/').query({ status: 'candidatos' }).set('x-test-permissions', CONFIRM_ONLY);
      expect(res.status).toBe(200);
      expect(service.list).toHaveBeenCalledWith(expect.objectContaining({ status: 'candidatos' }));
    });
  });

  describe('GET /mias y GET /stats — permitAny(write, confirm)', () => {
    test('GET /mias sin NINGUNO de los 2 permisos -> 403', async () => {
      rbacStore.hasPermission.mockResolvedValue(false);
      const res = await request(app).get('/mias');
      expect(res.status).toBe(403);
      expect(service.listMine).not.toHaveBeenCalled();
    });

    test('GET /mias con collections:shopify:write (vía rbacStore) -> 200, usa req.user._id', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE);
      service.listMine.mockResolvedValue([]);
      const res = await request(app).get('/mias');
      expect(res.status).toBe(200);
      expect(service.listMine).toHaveBeenCalledWith('user-1');
    });

    test('GET /stats con collections:shopify:confirm (vía rbacStore) -> 200', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM);
      service.stats.mockResolvedValue({ buscando: 0, candidatos: 0, conciliada: 0, cancelada: 0 });
      const res = await request(app).get('/stats');
      expect(res.status).toBe(200);
      expect(service.stats).toHaveBeenCalledTimes(1);
    });
  });

  describe('POST /:id/buscar — botón "Buscar ahora" (reusa evaluarPendientes del cron)', () => {
    test('sin ningún permiso del feature -> 403, evaluarPendientes nunca se llama', async () => {
      rbacStore.hasPermission.mockResolvedValue(false);
      const res = await request(app).post('/ncr-1/buscar');
      expect(res.status).toBe(403);
      expect(evaluarPendientes).not.toHaveBeenCalled();
    });

    test('con permiso: llama evaluarPendientes({soloIds:[id]}) y devuelve la solicitud ya actualizada', async () => {
      rbacStore.hasPermission.mockResolvedValue(true);
      evaluarPendientes.mockResolvedValue({ evaluadas: 1, conCambios: 1 });
      NumoCollectionRequest.findById.mockResolvedValue({ _id: 'ncr-1', status: 'candidatos' });

      const res = await request(app).post('/ncr-1/buscar');

      expect(res.status).toBe(200);
      expect(evaluarPendientes).toHaveBeenCalledWith({ soloIds: ['ncr-1'] });
      expect(res.body).toEqual({ _id: 'ncr-1', status: 'candidatos' });
    });

    test('id inexistente -> 404 (NotFoundError vía errorHandler real)', async () => {
      rbacStore.hasPermission.mockResolvedValue(true);
      evaluarPendientes.mockResolvedValue({ evaluadas: 0, conCambios: 0 });
      NumoCollectionRequest.findById.mockResolvedValue(null);

      const res = await request(app).post('/no-existe/buscar');

      expect(res.status).toBe(404);
    });

    // RISK-001 (ronda de corrección post-review, hallazgo determinístico): permitAny(write,
    // confirm) no acota por sí solo a las solicitudes propias — antes del fix, cualquier
    // usuario con SOLO collections:shopify:write podía disparar /:id/buscar sobre CUALQUIER
    // solicitud ajena. Ahora la ruta llama service.assertPuedeAccederSolicitud(id, user,
    // puedeConfirmar) ANTES de evaluarPendientes — mismo criterio de ownership que cancel().
    test('RISK-001: usuario con SOLO write intentando buscar sobre una solicitud de OTRO usuario -> 403, evaluarPendientes nunca se llama', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE);
      service.assertPuedeAccederSolicitud.mockRejectedValue(new ForbiddenError('No puedes acceder a una solicitud de otro usuario'));

      const res = await request(app).post('/ncr-1/buscar');

      expect(res.status).toBe(403);
      expect(service.assertPuedeAccederSolicitud).toHaveBeenCalledWith('ncr-1', mockReqUser, false);
      expect(evaluarPendientes).not.toHaveBeenCalled();
    });

    test('RISK-001: usuario CON collections:shopify:confirm SÍ puede buscar, sea o no la suya', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM);
      service.assertPuedeAccederSolicitud.mockResolvedValue(undefined);
      evaluarPendientes.mockResolvedValue({ evaluadas: 1, conCambios: 0 });
      NumoCollectionRequest.findById.mockResolvedValue({ _id: 'ncr-1', status: 'candidatos' });

      const res = await request(app).post('/ncr-1/buscar');

      expect(res.status).toBe(200);
      expect(service.assertPuedeAccederSolicitud).toHaveBeenCalledWith('ncr-1', mockReqUser, true);
      expect(evaluarPendientes).toHaveBeenCalledWith({ soloIds: ['ncr-1'] });
    });
  });

  describe('PATCH /:id/cxcs — agrega CxC(s) nuevas, mismo ownership que POST /:id/buscar', () => {
    test('usuario con SOLO write intentando agregar CxC a una solicitud AJENA -> 403, service.agregarCxcs nunca se llama', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE);
      service.assertPuedeAccederSolicitud.mockRejectedValue(new ForbiddenError('No puedes acceder a una solicitud de otro usuario'));

      const res = await request(app).patch('/ncr-1/cxcs').send({ cxcs: [{ erpId: 'C', montoVenta: 300 }] });

      expect(res.status).toBe(403);
      expect(service.assertPuedeAccederSolicitud).toHaveBeenCalledWith('ncr-1', mockReqUser, false);
      expect(service.agregarCxcs).not.toHaveBeenCalled();
    });

    test('usuario CON collections:shopify:confirm sí puede agregar CxC, sea o no la suya -> delega en service.agregarCxcs(id, cxcs, user)', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM);
      service.assertPuedeAccederSolicitud.mockResolvedValue(undefined);
      service.agregarCxcs.mockResolvedValue({ _id: 'ncr-1', status: 'buscando' });

      const res = await request(app).patch('/ncr-1/cxcs').send({ cxcs: [{ erpId: 'C', montoVenta: 300 }] });

      expect(res.status).toBe(200);
      expect(service.assertPuedeAccederSolicitud).toHaveBeenCalledWith('ncr-1', mockReqUser, true);
      expect(service.agregarCxcs).toHaveBeenCalledWith('ncr-1', [{ erpId: 'C', montoVenta: 300 }], mockReqUser);
      expect(res.body).toEqual({ _id: 'ncr-1', status: 'buscando' });
    });

    test('sin ningún permiso del feature -> 403, ni assertPuedeAccederSolicitud ni agregarCxcs se llaman', async () => {
      rbacStore.hasPermission.mockResolvedValue(false);
      const res = await request(app).patch('/ncr-1/cxcs').send({ cxcs: [] });
      expect(res.status).toBe(403);
      expect(service.assertPuedeAccederSolicitud).not.toHaveBeenCalled();
      expect(service.agregarCxcs).not.toHaveBeenCalled();
    });
  });

  describe('POST /:id/confirmar — spec.md "Manual confirmation only": SIEMPRE collections:shopify:confirm', () => {
    test('con solo collections:shopify:write -> 403, service.confirm nunca se llama', async () => {
      const res = await request(app).post('/ncr-1/confirmar').set('x-test-permissions', WRITE_ONLY).send({ movementId: 'mov-1' });
      expect(res.status).toBe(403);
      expect(service.confirm).not.toHaveBeenCalled();
    });

    test('con collections:shopify:confirm -> delega en service.confirm(id, movementId, user)', async () => {
      service.confirm.mockResolvedValue({ _id: 'ncr-1', status: 'conciliada' });
      const res = await request(app).post('/ncr-1/confirmar').set('x-test-permissions', CONFIRM_ONLY).send({ movementId: 'mov-1' });
      expect(res.status).toBe(200);
      expect(service.confirm).toHaveBeenCalledWith('ncr-1', 'mov-1', mockReqUser);
    });
  });

  describe('POST /:id/cancelar — puedeCancelarCualquiera resuelto vía rbacStore', () => {
    test('rol con collections:shopify:confirm -> puedeCancelarCualquiera:true', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM);
      service.cancel.mockResolvedValue({ _id: 'ncr-1', status: 'cancelada' });

      const res = await request(app).post('/ncr-1/cancelar');

      expect(res.status).toBe(200);
      expect(service.cancel).toHaveBeenCalledWith('ncr-1', mockReqUser, { puedeCancelarCualquiera: true });
    });

    test('rol con SOLO collections:shopify:write -> puedeCancelarCualquiera:false', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE);
      service.cancel.mockResolvedValue({ _id: 'ncr-1', status: 'cancelada' });

      await request(app).post('/ncr-1/cancelar');

      expect(service.cancel).toHaveBeenCalledWith('ncr-1', mockReqUser, { puedeCancelarCualquiera: false });
    });
  });

  describe('PATCH /:id/revision-manual — puedeConfirmar resuelto vía rbacStore', () => {
    test('rol con SOLO collections:shopify:write -> puedeConfirmar:false (solo puede PRENDER el flag)', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE);
      service.setRevisionManual.mockResolvedValue({ _id: 'ncr-1' });

      await request(app).patch('/ncr-1/revision-manual').send({ activo: true });

      expect(service.setRevisionManual).toHaveBeenCalledWith(
        'ncr-1', { activo: true }, mockReqUser, { puedeConfirmar: false },
      );
    });

    test('rol con collections:shopify:confirm -> puedeConfirmar:true', async () => {
      rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM);
      service.setRevisionManual.mockResolvedValue({ _id: 'ncr-1' });

      await request(app).patch('/ncr-1/revision-manual').send({ activo: false });

      expect(service.setRevisionManual).toHaveBeenCalledWith(
        'ncr-1', { activo: false }, mockReqUser, { puedeConfirmar: true },
      );
    });
  });
});
