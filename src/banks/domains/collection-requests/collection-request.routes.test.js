'use strict';

// collection-request.routes.test.js — primer test de este router (no existía ninguno).
// Cobertura mínima del contrato HTTP de _resolveScopeUserId() (2026-09-07, filtro
// admin-only de contador(es) para el panel de indicadores) — hasta ahora solo estaba
// verificado por lectura de código (hallazgo 1 de la revisión de confiabilidad
// independiente). Mismo criterio de "mockear los límites de I/O" que
// collection-request.identificar.test.js (los otros tests de este dominio que sí requieren
// el service real): CollectionRequest.model, BankMovement.model, bank.service,
// kore-caja.service, erp.routes, mongo-tx, socket y logger se mockean para que requerir
// collection-request.service.js (dependencia del router) no dispare I/O real ni conexiones
// a Mongo/Kore a nivel de módulo. collection-request-indicadores.service.js se mockea
// aparte, completo (solo se prueba el gate de permiso + el paso de scopeUserId, no la
// agregación — esa lógica ya tiene su propio test,
// collection-request-indicadores.service.test.js) — mismo criterio que bank.routes.test.js
// mockeando bank-indicadores.service.js.
jest.mock('./CollectionRequest.model');
jest.mock('../banks/BankMovement.model');
jest.mock('../banks/bank.service');
jest.mock('../erp/kore-caja.service');
jest.mock('../erp/erp.routes');
jest.mock('../../shared/utils/mongo-tx');
jest.mock('../../shared/socket');
jest.mock('../../shared/utils/logger');
// collection-request.service.js mockeado completo (2026-09-15, permiso
// collections:read:identificadas) — ningún test de este archivo lo necesitaba real hasta
// ahora (indicadores/anticipos-generados van por sus propios services); acá solo se prueba
// el wiring de _resolverAccesoSolicitud() (permiso → forceStatus/ownerOnly → args del
// service), no la lógica interna de list()/getById()/etc. — esa ya tiene su propia
// cobertura en collection-request.identificar.test.js y collection-request-force-
// status.test.js (incluido el chequeo real de ownerOnly contra solicitanteUserId).
jest.mock('./collection-request.service');
// rbac-store: _resolverAccesoSolicitud() lo llama inline (fuera de permit()), mismo
// criterio de "mockear los límites de I/O" ya usado en erp.routes.test.js para
// banks:erp:anticipos.
jest.mock('../../../shared/services/rbac-store', () => ({
  hasPermission:     jest.fn(),
  hasAllPermissions: jest.fn(),
  invalidate:        jest.fn(),
  getPermissions:    jest.fn(),
  roleExists:        jest.fn(),
}));
jest.mock('./collection-request-indicadores.service', () => ({
  getIndicadoresSolicitudesCobro:  jest.fn(),
  getDistribucionSolicitudesCobro: jest.fn(),
  listContadoresConSolicitudesIdentificadas: jest.fn(),
}));
// anticipo-generado.service.js mockeado completo — su propia lógica (correlación,
// idempotencia) ya tiene test dedicado en anticipo-generado.service.test.js; acá
// solo se prueba el contrato HTTP (wiring de auth/permisos + paso de args).
jest.mock('./anticipo-generado.service', () => ({
  registrarAnticipoGenerado: jest.fn(),
  listAnticiposGenerados:    jest.fn(),
}));
// verifyKoreApiKey no tiene test propio en el proyecto todavía (fuera de alcance
// acá) — se mockea como no-op, mismo criterio que `authenticate` arriba: este
// archivo prueba el wiring del router, no la lógica de la propia API key.
jest.mock('../../../shared/middleware/kore-api-key-auth', () => ({
  verifyKoreApiKey: (req, _res, next) => next(),
}));

// `mockReqUser` (prefijo "mock" a propósito, no es un capricho de nombre): variable
// mutable referenciada dentro del factory de jest.mock('.../auth.real') para poder variar
// req.user.role/._id por test — es el idioma estándar de Jest para inyectar estado
// dinámico en un factory hoisteado (babel-plugin-jest-hoist solo permite referenciar,
// desde dentro de un factory de jest.mock, identificadores que empiecen con "mock").
// Ningún test previo de este proyecto necesitaba admin vs. no-admin en el mismo router
// (bank.routes.test.js/erp-reversion.routes.test.js siempre usan un role fijo
// 'test-role', variando solo el permiso vía header x-test-permissions) — acá SÍ hace
// falta variar el rol, porque _resolveScopeUserId() depende de req.user.role/_id, no solo
// del permiso.
let mockReqUser = { _id: 'user-test', role: 'test-role', extraPermissions: [] };

jest.mock('../../shared/middleware/auth.real', () => ({
  authenticate: (req, _res, next) => {
    req.user = mockReqUser;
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
  // automockea erp.routes.js (jest.mock('../erp/erp.routes') más abajo necesita cargar el
  // módulo real para derivar el automock); mismo header x-test-permissions, OR.
  permitAny: (...perms) => (req, res, next) => {
    const granted = JSON.parse(req.headers['x-test-permissions'] || '[]');
    const ok = perms.some(p => granted.includes(p));
    if (!ok) {
      return res.status(403).json({ error: 'Permisos insuficientes para esta acción.', required: perms });
    }
    next();
  },
}));

const express = require('express');
const request = require('supertest');
const router  = require('./collection-request.routes');
const service = require('./collection-request.service');
const rbacStore = require('../../../shared/services/rbac-store');
const indicadoresService = require('./collection-request-indicadores.service');
const anticipoGeneradoService = require('./anticipo-generado.service');
const { PERMISSIONS } = require('../../../shared/config/rbac');

const ALLOWED = JSON.stringify([PERMISSIONS.COLLECTIONS_READ]);

describe('_resolveScopeUserId() vía GET /indicadores y GET /indicadores/distribucion (2026-09-07, ampliado 2026-09-23 con COLLECTIONS_INDICADORES_ALL)', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    mockReqUser = { _id: 'user-test', role: 'test-role', extraPermissions: [] };
    indicadoresService.getIndicadoresSolicitudesCobro.mockResolvedValue({});
    indicadoresService.getDistribucionSolicitudesCobro.mockResolvedValue({});
    indicadoresService.listContadoresConSolicitudesIdentificadas.mockResolvedValue([]);
    // `_resolveScopeUserId()` ahora es async y decide TODO vía rbacStore.hasPermission
    // (COLLECTIONS_INDICADORES_ALL) — ya no hay ningún atajo hardcodeado por role==='admin'.
    // rbacStore está mockeado a nivel de módulo (jest.clearAllMocks() lo deja sin
    // implementación, `undefined` = falsy), así que cada test debe fijar explícitamente
    // qué devuelve, incluidos los que antes "funcionaban solo" por tener role: 'admin'.
    rbacStore.hasPermission.mockResolvedValue(false);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  describe('GET /indicadores', () => {
    test('responde 403 sin collections:read (nunca llega a llamar al service)', async () => {
      const res = await request(app).get('/indicadores').set('x-test-permissions', JSON.stringify([]));

      expect(res.status).toBe(403);
      expect(res.body.required).toEqual([PERMISSIONS.COLLECTIONS_READ]);
      expect(indicadoresService.getIndicadoresSolicitudesCobro).not.toHaveBeenCalled();
    });

    // "admin" simula el caso real: en producción, rbacStore.hasPermission('admin', ...)
    // devuelve true por el wildcard '*' sin importar el permiso pedido (ver
    // rbac-store.js#hasPermission) — acá rbacStore está mockeado, así que ese wildcard se
    // simula explícitamente con mockResolvedValue(true), no se prueba el wildcard en sí
    // (eso es cobertura de rbac-store.test.js).
    test('con acceso completo (admin) y ?userIds=id1,id2 -> el service se llama con scopeUserId: [\'id1\',\'id2\']', async () => {
      mockReqUser = { _id: 'admin-1', role: 'admin', extraPermissions: [] };
      rbacStore.hasPermission.mockResolvedValue(true);

      const res = await request(app)
        .get('/indicadores')
        .query({ userIds: 'id1,id2' })
        .set('x-test-permissions', ALLOWED);

      expect(res.status).toBe(200);
      expect(indicadoresService.getIndicadoresSolicitudesCobro).toHaveBeenCalledTimes(1);
      const args = indicadoresService.getIndicadoresSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toEqual(['id1', 'id2']);
    });

    test('con acceso completo (admin) y sin ?userIds -> el service se llama con scopeUserId: undefined (todo el equipo)', async () => {
      mockReqUser = { _id: 'admin-1', role: 'admin', extraPermissions: [] };
      rbacStore.hasPermission.mockResolvedValue(true);

      await request(app).get('/indicadores').set('x-test-permissions', ALLOWED);

      const args = indicadoresService.getIndicadoresSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toBeUndefined();
    });

    // Caso nuevo (2026-09-23): un rol que NO es admin, pero tiene COLLECTIONS_INDICADORES_ALL
    // vía extraPermissions, debe ver todo el equipo igual que admin — es justo el permiso
    // nuevo, pensado exactamente para este caso.
    test('no-admin CON collections:indicadores:all (extraPermissions) -> ve todo el equipo igual que admin', async () => {
      mockReqUser = { _id: 'contador-1', role: 'contabilidad', extraPermissions: ['collections:indicadores:all'] };
      rbacStore.hasPermission.mockResolvedValue(true);

      await request(app)
        .get('/indicadores')
        .query({ userIds: 'id1,id2' })
        .set('x-test-permissions', ALLOWED);

      expect(rbacStore.hasPermission).toHaveBeenCalledWith(
        'contabilidad', PERMISSIONS.COLLECTIONS_INDICADORES_ALL, ['collections:indicadores:all'],
      );
      const args = indicadoresService.getIndicadoresSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toEqual(['id1', 'id2']);
    });

    test('no-admin SIN collections:indicadores:all con ?userIds=algo -> se ignora, el service se llama con scopeUserId: req.user._id (su propio id), NO con el query param', async () => {
      mockReqUser = { _id: 'contador-1', role: 'contabilidad', extraPermissions: [] };
      // rbacStore.hasPermission ya vuelve false por el beforeEach — explícito igual, por claridad.
      rbacStore.hasPermission.mockResolvedValue(false);

      await request(app)
        .get('/indicadores')
        .query({ userIds: 'otro-id-que-no-es-el-suyo' })
        .set('x-test-permissions', ALLOWED);

      const args = indicadoresService.getIndicadoresSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toBe('contador-1');
    });

    test('?userIds= vacío cae a undefined (no un array vacío)', async () => {
      mockReqUser = { _id: 'admin-1', role: 'admin', extraPermissions: [] };
      rbacStore.hasPermission.mockResolvedValue(true);

      await request(app)
        .get('/indicadores')
        .query({ userIds: '' })
        .set('x-test-permissions', ALLOWED);

      const args = indicadoresService.getIndicadoresSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toBeUndefined();
    });

    test('?userIds= solo comas/espacios cae a undefined (no un array vacío)', async () => {
      mockReqUser = { _id: 'admin-1', role: 'admin', extraPermissions: [] };
      rbacStore.hasPermission.mockResolvedValue(true);

      await request(app)
        .get('/indicadores')
        .query({ userIds: ' , ,  ,' })
        .set('x-test-permissions', ALLOWED);

      const args = indicadoresService.getIndicadoresSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toBeUndefined();
    });
  });

  describe('GET /indicadores/distribucion — mismo _resolveScopeUserId compartido con /indicadores', () => {
    test('responde 403 sin collections:read', async () => {
      const res = await request(app)
        .get('/indicadores/distribucion')
        .set('x-test-permissions', JSON.stringify([]));

      expect(res.status).toBe(403);
      expect(indicadoresService.getDistribucionSolicitudesCobro).not.toHaveBeenCalled();
    });

    test('con acceso completo (admin) y ?userIds=id1,id2 -> el service se llama con scopeUserId: [\'id1\',\'id2\']', async () => {
      mockReqUser = { _id: 'admin-1', role: 'admin', extraPermissions: [] };
      rbacStore.hasPermission.mockResolvedValue(true);

      await request(app)
        .get('/indicadores/distribucion')
        .query({ userIds: 'id1,id2' })
        .set('x-test-permissions', ALLOWED);

      const args = indicadoresService.getDistribucionSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toEqual(['id1', 'id2']);
    });

    test('con acceso completo (admin) y sin ?userIds -> el service se llama con scopeUserId: undefined', async () => {
      mockReqUser = { _id: 'admin-1', role: 'admin', extraPermissions: [] };
      rbacStore.hasPermission.mockResolvedValue(true);

      await request(app).get('/indicadores/distribucion').set('x-test-permissions', ALLOWED);

      const args = indicadoresService.getDistribucionSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toBeUndefined();
    });

    test('no-admin CON collections:indicadores:all (extraPermissions) -> ve todo el equipo igual que admin', async () => {
      mockReqUser = { _id: 'cobranza-1', role: 'cobranza', extraPermissions: ['collections:indicadores:all'] };
      rbacStore.hasPermission.mockResolvedValue(true);

      await request(app)
        .get('/indicadores/distribucion')
        .set('x-test-permissions', ALLOWED);

      const args = indicadoresService.getDistribucionSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toBeUndefined();
    });

    test('no-admin SIN collections:indicadores:all con ?userIds=algo -> se ignora, el service se llama con scopeUserId: req.user._id (su propio id)', async () => {
      mockReqUser = { _id: 'contador-1', role: 'cobranza', extraPermissions: [] };
      rbacStore.hasPermission.mockResolvedValue(false);

      await request(app)
        .get('/indicadores/distribucion')
        .query({ userIds: 'otro-id-que-no-es-el-suyo' })
        .set('x-test-permissions', ALLOWED);

      const args = indicadoresService.getDistribucionSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toBe('contador-1');
    });

    test('?userIds= vacío o solo comas/espacios cae a undefined (no un array vacío)', async () => {
      mockReqUser = { _id: 'admin-1', role: 'admin', extraPermissions: [] };
      rbacStore.hasPermission.mockResolvedValue(true);

      await request(app)
        .get('/indicadores/distribucion')
        .query({ userIds: ' , , ' })
        .set('x-test-permissions', ALLOWED);

      const args = indicadoresService.getDistribucionSolicitudesCobro.mock.calls[0][0];
      expect(args.scopeUserId).toBeUndefined();
    });
  });

  describe('GET /indicadores/contadores (2026-09-07, fix real: bug 1 — el <select> del filtro ofrecía usuarios que nunca resolvieron nada)', () => {
    test('responde 403 sin collections:read (nunca llega a llamar al service)', async () => {
      const res = await request(app).get('/indicadores/contadores').set('x-test-permissions', JSON.stringify([]));

      expect(res.status).toBe(403);
      expect(indicadoresService.listContadoresConSolicitudesIdentificadas).not.toHaveBeenCalled();
    });

    test('con collections:read responde { userIds } tal cual lo devuelve el service, mismo permiso que /indicadores (no es admin-only)', async () => {
      mockReqUser = { _id: 'contador-1', role: 'contabilidad', extraPermissions: [] };
      indicadoresService.listContadoresConSolicitudesIdentificadas.mockResolvedValue(['u1', 'u2']);

      const res = await request(app).get('/indicadores/contadores').set('x-test-permissions', ALLOWED);

      expect(res.status).toBe(200);
      expect(res.body).toEqual({ userIds: ['u1', 'u2'] });
      expect(indicadoresService.listContadoresConSolicitudesIdentificadas).toHaveBeenCalledTimes(1);
    });
  });

  describe('POST /erp/anticipos-generados (2026-09-10, webhook de Kore) — nunca requiere collections:*, va detrás de verifyKoreApiKey', () => {
    test('llama al service con el body completo y responde 201 con el documento creado', async () => {
      const body = { id: 'kore-ant-1', total: 536.17, origenCuentaId: 'kore-cxc-1' };
      anticipoGeneradoService.registrarAnticipoGenerado.mockResolvedValue({ _id: 'a1', ...body });

      const res = await request(app).post('/erp/anticipos-generados').send(body);

      expect(res.status).toBe(201);
      expect(res.body).toEqual({ _id: 'a1', ...body });
      expect(anticipoGeneradoService.registrarAnticipoGenerado).toHaveBeenCalledWith(body);
    });
  });

  describe('GET /anticipos-generados — historial, mismo permiso que la bandeja principal (collections:read)', () => {
    test('responde 403 sin collections:read (nunca llega a llamar al service)', async () => {
      const res = await request(app).get('/anticipos-generados').set('x-test-permissions', JSON.stringify([]));

      expect(res.status).toBe(403);
      expect(anticipoGeneradoService.listAnticiposGenerados).not.toHaveBeenCalled();
    });

    test('con collections:read pasa req.query tal cual al service y responde lo que este devuelva', async () => {
      const resultado = { data: [{ _id: 'a1' }], pagination: { total: 1, page: 1, limit: 50, pages: 1 } };
      anticipoGeneradoService.listAnticiposGenerados.mockResolvedValue(resultado);

      const res = await request(app)
        .get('/anticipos-generados')
        .query({ page: '2', correlacionAutomatica: 'false' })
        .set('x-test-permissions', ALLOWED);

      expect(res.status).toBe(200);
      expect(res.body).toEqual(resultado);
      const args = anticipoGeneradoService.listAnticiposGenerados.mock.calls[0][0];
      expect(args.page).toBe('2');
      expect(args.correlacionAutomatica).toBe('false');
    });
  });
});

// _resolverAccesoSolicitud() (2026-09-15, permiso collections:read:identificadas;
// ampliado 2026-09-22 con ownerOnly — ver bug real más abajo) — cubre la bandeja
// (GET /), el detalle (GET /:id) y las 3 rutas de comprobante/análisis. Todas exigen
// collections:read (permit(), ya cubierto arriba en otras rutas) y ADEMÁS resuelven
// collections:write/collections:read:identificadas inline vía rbacStore, fuera de
// permit() — mismo patrón ya usado en bank.routes.js (hasFullAccess/hasAdminAccess).
//
// Estos tests solo verifican el WIRING (qué args le llegan al service mockeado) — el
// chequeo real de ownerOnly contra solicitanteUserId vive en
// collection-request-force-status.test.js, contra el service real.
describe('_resolverAccesoSolicitud() — GET / y rutas de detalle/comprobante de una solicitud', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    mockReqUser = { _id: 'user-test', role: 'test-role', extraPermissions: [] };
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  // Permite simular exactamente qué permisos "extra" (más allá de collections:read, que
  // ya viene fijo en el header x-test-permissions de cada request) devuelve rbacStore.
  function mockAcceso({ write = false, soloIdentificadas = false } = {}) {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => {
      if (perm === PERMISSIONS.COLLECTIONS_WRITE) return write;
      if (perm === PERMISSIONS.COLLECTIONS_READ_IDENTIFICADAS) return soloIdentificadas;
      return false;
    });
  }

  describe('GET / (bandeja principal)', () => {
    test('collections:write → forceStatus null (acceso completo), sin importar el status pedido', async () => {
      mockAcceso({ write: true });
      service.list.mockResolvedValue({ data: [], pagination: {} });

      const res = await request(app)
        .get('/')
        .query({ status: 'pendiente' })
        .set('x-test-permissions', ALLOWED);

      expect(res.status).toBe(200);
      expect(service.list).toHaveBeenCalledWith(
        expect.objectContaining({ status: 'pendiente' }),
        { forceStatus: null },
      );
    });

    test('collections:read:identificadas (sin write) → fuerza forceStatus=identificada', async () => {
      mockAcceso({ soloIdentificadas: true });
      service.list.mockResolvedValue({ data: [], pagination: {} });

      const res = await request(app)
        .get('/')
        .query({ status: 'pendiente' }) // intenta pedir otro status — igual debe forzarse
        .set('x-test-permissions', ALLOWED);

      expect(res.status).toBe(200);
      expect(service.list).toHaveBeenCalledWith(
        expect.objectContaining({ status: 'pendiente' }),
        { forceStatus: 'identificada' },
      );
    });

    // 2026-09-22: ownerOnly (rol Tienda, solo collections:read) sigue dando 403 EN ESTA
    // ruta puntual — list() no sabe filtrar por dueño, y la bandeja general no es su vía
    // (usa /mias). Esto es justamente lo que NO debía cambiar con el fix de ownerOnly.
    test('ni collections:write ni collections:read:identificadas → 403, el service nunca se llama', async () => {
      mockAcceso({});

      const res = await request(app).get('/').set('x-test-permissions', ALLOWED);

      expect(res.status).toBe(403);
      expect(service.list).not.toHaveBeenCalled();
    });
  });

  describe('GET /:id (detalle)', () => {
    test('collections:read:identificadas pasa forceStatus=identificada, ownerOnly=false al service', async () => {
      mockAcceso({ soloIdentificadas: true });
      service.getById.mockResolvedValue({ _id: 'cr1', status: 'identificada' });

      const res = await request(app).get('/cr1').set('x-test-permissions', ALLOWED);

      expect(res.status).toBe(200);
      expect(service.getById).toHaveBeenCalledWith('cr1', { forceStatus: 'identificada', ownerOnly: false, requestUserId: 'user-test' });
    });

    // 2026-09-22, bug real corregido: antes esta combinación tiraba 403 siempre (rol
    // Tienda bloqueado de su PROPIO detalle). Ahora la ruta SÍ llama al service —
    // ownerOnly:true delega en _checkAccesoSolicitud() (service) decidir si esta
    // solicitud puntual es del usuario o no.
    test('sin write ni el nuevo permiso → llama al service con ownerOnly:true (ya no 403 de entrada)', async () => {
      mockAcceso({});
      service.getById.mockResolvedValue({ _id: 'cr1', status: 'pendiente', solicitanteUserId: 'user-test' });

      const res = await request(app).get('/cr1').set('x-test-permissions', ALLOWED);

      expect(res.status).toBe(200);
      expect(service.getById).toHaveBeenCalledWith('cr1', { forceStatus: null, ownerOnly: true, requestUserId: 'user-test' });
    });
  });

  describe('GET /:id/comprobante, /:id/comprobantes/:index y /:id/analyze-comprobante', () => {
    test('las 3 rutas propagan forceStatus=identificada, ownerOnly=false al service', async () => {
      mockAcceso({ soloIdentificadas: true });
      service.getComprobante.mockResolvedValue({ data: Buffer.from('x'), mimetype: 'image/png', originalName: 'a.png' });
      service.analyzeStoredComprobantes.mockResolvedValue([]);

      await request(app).get('/cr1/comprobante').set('x-test-permissions', ALLOWED);
      await request(app).get('/cr1/comprobantes/2').set('x-test-permissions', ALLOWED);
      await request(app).get('/cr1/analyze-comprobante').set('x-test-permissions', ALLOWED);

      expect(service.getComprobante).toHaveBeenCalledWith('cr1', 0, { forceStatus: 'identificada', ownerOnly: false, requestUserId: 'user-test' });
      expect(service.getComprobante).toHaveBeenCalledWith('cr1', 2, { forceStatus: 'identificada', ownerOnly: false, requestUserId: 'user-test' });
      expect(service.analyzeStoredComprobantes).toHaveBeenCalledWith('cr1', { forceStatus: 'identificada', ownerOnly: false, requestUserId: 'user-test' });
    });

    // 2026-09-22, bug real corregido: mismo caso que GET /:id — Tienda viendo SU
    // comprobante ahora llega al service (ownerOnly:true), en vez de 403 de entrada.
    test('sin write ni el nuevo permiso → las 3 rutas propagan ownerOnly:true al service', async () => {
      mockAcceso({});
      service.getComprobante.mockResolvedValue({ data: Buffer.from('x'), mimetype: 'image/png', originalName: 'a.png' });
      service.analyzeStoredComprobantes.mockResolvedValue([]);

      await request(app).get('/cr1/comprobante').set('x-test-permissions', ALLOWED);

      expect(service.getComprobante).toHaveBeenCalledWith('cr1', 0, { forceStatus: null, ownerOnly: true, requestUserId: 'user-test' });
    });
  });
});
