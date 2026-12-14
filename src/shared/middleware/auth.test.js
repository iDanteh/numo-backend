'use strict';

// auth.test.js — [Fix 6, ronda de corrección post-4R] permitAny() (auth.js, ~línea 173) nunca
// tenía un test unitario DIRECTO — cada consumidor lo reimplementaba como un fake local en sus
// propios tests de rutas (ver numo-collection-request.routes.test.js, que mockea
// `../../shared/middleware/auth.real` con su propia reimplementación). Este archivo prueba la
// función REAL contra rbacStore mockeado, sin pasar por ninguna ruta.
//
// Solo cubre permitAny() — authenticate()/permit()/resolveUser() dependen de Auth0 (JWT RS256
// real) y de PostgreSQL (user.service.js vía require perezoso) y quedan fuera de este fix
// puntual (mismo alcance que pidió la ronda de corrección).

jest.mock('../services/rbac-store', () => ({
  hasPermission: jest.fn(),
  hasAllPermissions: jest.fn(),
}));
jest.mock('../utils/logger', () => ({ logger: { warn: jest.fn(), debug: jest.fn(), error: jest.fn() } }));

const rbacStore = require('../services/rbac-store');
const { permitAny } = require('./auth');

beforeEach(() => {
  jest.resetAllMocks();
});

function correr(mw, { user = { role: 'tienda' } } = {}) {
  const req = { user };
  const res = {
    statusCode: 200,
    body: null,
    status(c) { this.statusCode = c; return this; },
    json(b) { this.body = b; return this; },
  };
  return new Promise((resolve) => {
    let siguio = false;
    const next = (err) => { siguio = true; resolve({ req, res, siguio, err }); };
    const resultado = mw(req, res, next);
    // permitAny es async — si next() nunca se llama de forma síncrona (caso 403/401, que SÍ
    // resuelve sync por el return), igual resolvemos cuando la promesa interna termine.
    Promise.resolve(resultado).then(() => {
      if (!siguio) resolve({ req, res, siguio, err: undefined });
    });
  });
}

describe('permitAny — al menos UNO de los permisos indicados habilita (OR), a diferencia de permit() (AND)', () => {
  test('sin req.user.role (no autenticado): 401, nunca consulta rbacStore', async () => {
    const { res, siguio } = await correr(permitAny('a:legado', 'b:nuevo'), { user: null });
    expect(res.statusCode).toBe(401);
    expect(siguio).toBe(false);
    expect(rbacStore.hasPermission).not.toHaveBeenCalled();
  });

  test('0 de los permisos concedidos: 403 con el detalle de los permisos requeridos', async () => {
    rbacStore.hasPermission.mockResolvedValue(false);
    const { res, siguio } = await correr(permitAny('a:legado', 'b:nuevo'));
    expect(res.statusCode).toBe(403);
    expect(res.body).toMatchObject({ required: ['a:legado', 'b:nuevo'] });
    expect(siguio).toBe(false);
  });

  test('1 de 2 permisos concedido (el legado): pasa (next() sin error)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === 'a:legado');
    const { siguio, err } = await correr(permitAny('a:legado', 'b:nuevo'));
    expect(siguio).toBe(true);
    expect(err).toBeUndefined();
  });

  test('1 de 2 permisos concedido (el nuevo, no el legado): también pasa — es OR, no importa cuál', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === 'b:nuevo');
    const { siguio } = await correr(permitAny('a:legado', 'b:nuevo'));
    expect(siguio).toBe(true);
  });

  test('2 de 2 permisos concedidos: pasa', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);
    const { siguio } = await correr(permitAny('a:legado', 'b:nuevo'));
    expect(siguio).toBe(true);
  });

  test('consulta rbacStore.hasPermission UNA vez por cada permiso indicado, con el role y extraPermissions del actor', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);
    const user = { role: 'admin', extraPermissions: ['x:extra'] };
    await correr(permitAny('a:legado', 'b:nuevo'), { user });

    expect(rbacStore.hasPermission).toHaveBeenCalledTimes(2);
    expect(rbacStore.hasPermission).toHaveBeenCalledWith('admin', 'a:legado', ['x:extra']);
    expect(rbacStore.hasPermission).toHaveBeenCalledWith('admin', 'b:nuevo', ['x:extra']);
  });

  test('rbacStore rechaza (error de infraestructura): propaga el error a next(err), nunca responde 403/401 por error', async () => {
    const boom = new Error('rbac-store caído');
    rbacStore.hasPermission.mockRejectedValue(boom);
    const { err, siguio } = await correr(permitAny('a:legado'));
    expect(siguio).toBe(true);
    expect(err).toBe(boom);
  });
});
