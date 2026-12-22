'use strict';

// bank.routes.test.js — primer test de este router (no existía ninguno). Cobertura
// mínima de la ruta nueva GET /cfdis/buscar (2026-08-07, permiso banks:cfdi:read):
// gate de permiso, filtro source='ERP' siempre fijo, match exacto vía collation
// (2026-08-12: reemplazó al regex case-insensitive original, que no podía usar
// ningún índice y terminó agotando maxTimeMS en producción), y el short-circuit
// de "sin serie ni folio". Requerir el router real no pega a Mongo — los modelos
// solo declaran esquemas, las llamadas HTTP viven dentro de handlers, nunca a
// nivel de módulo (mismo criterio ya documentado en erp.routes.test.js).
jest.mock('../../shared/middleware/auth.real', () => ({
  authenticate: (req, _res, next) => {
    req.user = {
      _id:  'user-test',
      role: req.headers['x-test-role'] || 'test-role',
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
  // termina cargando erp.routes.js (bank.routes.js lo requiere); ninguna ruta de ESTE test
  // ejercita permitAny directamente, así que basta con el mismo header x-test-permissions en
  // modo OR para no divergir del resto del mock.
  permitAny: (...perms) => (req, res, next) => {
    const granted = JSON.parse(req.headers['x-test-permissions'] || '[]');
    const ok = perms.some(p => granted.includes(p));
    if (!ok) {
      return res.status(403).json({ error: 'Permisos insuficientes para esta acción.', required: perms });
    }
    next();
  },
}));

// CFDI (dominio visor) mockeado — límite de I/O real de este endpoint. El mock
// replica la cadena .select().sort().limit().maxTimeMS().lean() que usa la ruta.
const mockLean = jest.fn();
jest.mock('../../../visor/models/CFDI', () => ({
  find: jest.fn(() => ({
    select:     jest.fn().mockReturnThis(),
    collation:  jest.fn().mockReturnThis(),
    sort:       jest.fn().mockReturnThis(),
    limit:      jest.fn().mockReturnThis(),
    maxTimeMS:  jest.fn().mockReturnThis(),
    lean:       mockLean,
  })),
}));

// GET /indicadores: bank-indicadores.service.js completo mockeado — esta ruta solo se
// prueba a nivel de gate de permiso + paso de query params, no de agregación (esa lógica
// tiene su propio test: bank-indicadores.service.test.js).
jest.mock('../../../shared/services/rbac-store');
// Users en Postgres (2026-10-09): bank.routes.js consulta role='cobranza' para acotar
// BANKS_COBRANZA_ALL a "mi equipo" — ver _cobranzaTeamAuth0Subs().
jest.mock('../../../shared/models/postgres', () => ({
  User: { findAll: jest.fn() },
}));
jest.mock('./bank-indicadores.service', () => ({
  getIndicadoresIdentificacion: jest.fn(),
  getCorteConciliacion: jest.fn(),
  getProgresoResolucionPorCorte: jest.fn(),
  getLedgerDiario: jest.fn(),
  getLedgerMensual: jest.fn(),
  getLedgerPorHora: jest.fn(),
  getUltimosMovimientos: jest.fn(),
  getAntiguedadDepositos: jest.fn(),
  getAntiguedadDepositosPorAnio: jest.fn(),
  getAntiguedadPorDiaMesActual: jest.fn(),
  getTiempoIdentificacionGlobal: jest.fn(),
  getTiempoIdentificacionPorPeriodo: jest.fn(),
  getTiempoIdentificacionCobranzaGlobal: jest.fn(),
  getTiempoIdentificacionCobranzaPorPeriodo: jest.fn(),
  buildReporteCortes: jest.fn(),
  listarDescargasCorte: jest.fn(),
  descargarReporteCorteHistorico: jest.fn(),
  buildReporteIdentificadosDetalle: jest.fn(),
  getPeriodoCortePorRol: jest.fn(),
  buildReporteCorte: jest.fn(),
  buildReporteIdentificacion: jest.fn(),
  listUsuariosConIdentificaciones: jest.fn(),
}));
// /clientes-codigo/* (2026-11-25): catálogo + matches persistidos — mismo criterio de mock
// completo que bank-indicadores.service.js de arriba (bank.routes.js importa por destructuring).
jest.mock('../clientes-codigo/clientes-codigo.service', () => ({
  importarCatalogo: jest.fn(),
  actualizarMatches: jest.fn(),
  listarMatchesPersistidos: jest.fn(),
  buscarMatches: jest.fn(),
  buildReporteMatches: jest.fn(),
}));
jest.mock('../clientes-codigo/clientes-codigo.parser', () => ({
  parseClientesIdsXlsx: jest.fn(),
}));
// GET /auxiliar/movimientos y /auxiliar/clientes (2026-10-14, fix de permiso + filtros de
// ocultamiento): bank.routes.js importa estas funciones por DESTRUCTURING, así que hace falta
// jest.mock del módulo entero (parchear el objeto exportado después de requerirlo no alcanza,
// bank.routes.js ya tiene su propia copia de la referencia).
jest.mock('./bank-auxiliary.parser', () => ({
  parseAuxiliaryFile: jest.fn(),
  applyAuxiliaryMatching: jest.fn(),
  resumenAuxiliarClientes: jest.fn(),
  listMovimientosAuxiliar: jest.fn(),
}));

const express = require('express');
const request = require('supertest');
const router  = require('./bank.routes');
const service = require('./bank.service');
const CFDI    = require('../../../visor/models/CFDI');
const rbacStore = require('../../../shared/services/rbac-store');
const indicadoresService = require('./bank-indicadores.service');
const clientesCodigoService = require('../clientes-codigo/clientes-codigo.service');
const auxiliaryParser = require('./bank-auxiliary.parser');
const { User: PgUser } = require('../../../shared/models/postgres');
const { PERMISSIONS, MOVEMENT_SCOPE } = require('../../../shared/config/rbac');
const OKPERMS = JSON.stringify([PERMISSIONS.BANKS_READ]); // header de permisos para GET /movements (ahora exige banks:read)

describe('GET /cfdis/buscar', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    mockLean.mockResolvedValue([]);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:cfdi:read', async () => {
    const res = await request(app)
      .get('/cfdis/buscar')
      .query({ serie: 'A0', folio: '123' })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([PERMISSIONS.BANKS_CFDI_READ]);
    expect(CFDI.find).not.toHaveBeenCalled();
  });

  test('sin serie ni folio: responde [] sin consultar Mongo', async () => {
    const res = await request(app)
      .get('/cfdis/buscar')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual([]);
    expect(CFDI.find).not.toHaveBeenCalled();
  });

  test('filtra siempre por source=ERP, match exacto (no regex) para serie/folio', async () => {
    await request(app)
      .get('/cfdis/buscar')
      .query({ serie: 'A0', folio: '123' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(CFDI.find).toHaveBeenCalledTimes(1);
    const filtroUsado = CFDI.find.mock.calls[0][0];
    expect(filtroUsado.source).toBe('ERP');
    // Igualdad exacta, sin regex — el case-insensitive lo resuelve la collation de Mongo
    // (ver .collation() abajo), no un patrón armado en JS.
    expect(filtroUsado.serie).toBe('A0');
    expect(filtroUsado.folio).toBe('123');
  });

  test('usa collation case-insensitive (strength:2) para aprovechar el índice parcial de CFDI.js', async () => {
    await request(app)
      .get('/cfdis/buscar')
      .query({ serie: 'A0', folio: '123' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    // El mock de CFDI.find() crea una cadena nueva por invocación — hay que leer la
    // instancia real que devolvió la llamada dentro del handler, no crear una propia.
    const cadenaUsada = CFDI.find.mock.results[0].value;
    expect(cadenaUsada.collation).toHaveBeenCalledWith({ locale: 'en', strength: 2 });
  });

  test('caracteres especiales en serie/folio viajan literales (sin interpretarse como patrón)', async () => {
    await request(app)
      .get('/cfdis/buscar')
      .query({ serie: 'A.*', folio: '1(2)3' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    const filtroUsado = CFDI.find.mock.calls[0][0];
    // Al ser igualdad exacta (no regex), no hay nada que escapar ni forma de inyectar un
    // patrón — el string se compara tal cual, literal.
    expect(filtroUsado.serie).toBe('A.*');
    expect(filtroUsado.folio).toBe('1(2)3');
  });

  test('acepta solo serie o solo folio (el otro no se agrega al filtro)', async () => {
    await request(app)
      .get('/cfdis/buscar')
      .query({ folio: '456' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    const filtroUsado = CFDI.find.mock.calls[0][0];
    expect(filtroUsado.serie).toBeUndefined();
    expect(filtroUsado.folio).toBe('456');
  });

  test('devuelve los resultados de Mongo tal cual (uuid/serie/folio/fecha/total)', async () => {
    mockLean.mockResolvedValue([
      { uuid: 'U1', serie: 'A0', folio: '123', fecha: '2026-08-01T00:00:00.000Z', total: 1500.5 },
    ]);

    const res = await request(app)
      .get('/cfdis/buscar')
      .query({ serie: 'A0', folio: '123' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_CFDI_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual([
      { uuid: 'U1', serie: 'A0', folio: '123', fecha: '2026-08-01T00:00:00.000Z', total: 1500.5 },
    ]);
  });
});

describe('GET /indicadores', () => {
  let app;

  const FAKE_RESULT = {
    promedioHoras: 12.5,
    totalIdentificadosConDato: 3,
    backlog: { menos24h: 1, de1a3d: 0, de3a7d: 0, mas7d: 0 },
    porUsuario: [{ userId: 'user-1', nombre: 'Ana', promedioHoras: 12.5, count: 3 }],
  };

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false); // sin banks:config por defecto
    indicadoresService.getIndicadoresIdentificacion.mockResolvedValue(FAKE_RESULT);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/indicadores')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([PERMISSIONS.BANKS_READ]);
    expect(indicadoresService.getIndicadoresIdentificacion).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco/categoria/year/month tal cual al service', async () => {
    const res = await request(app)
      .get('/indicadores')
      .query({ banco: 'BBVA', categoria: 'Renta', year: '2026', month: '8' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(indicadoresService.getIndicadoresIdentificacion).toHaveBeenCalledTimes(1);
    const args = indicadoresService.getIndicadoresIdentificacion.mock.calls[0][0];
    expect(args.banco).toBe('BBVA');
    expect(args.categoria).toBe('Renta');
    expect(args.year).toBe('2026');
    expect(args.month).toBe('8');
  });

  // 2026-09-17 (dashboard de Cobranza): reemplaza al viejo "no distingue scope por rol" — el
  // scope ahora se resuelve vía BANKS_CONFIG, mismo criterio que /cards, /stats, /years.
  test('sin BANKS_CONFIG: scopeUserId se fuerza al propio usuario, ignorando ?userIds= si lo manda', async () => {
    rbacStore.hasPermission.mockResolvedValue(false);

    await request(app)
      .get('/indicadores')
      .query({ userIds: 'otro-user' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(rbacStore.hasPermission).toHaveBeenCalledWith('test-role', PERMISSIONS.BANKS_CONFIG, []);
    const args = indicadoresService.getIndicadoresIdentificacion.mock.calls[0][0];
    expect(args.scopeUserId).toBe('user-test');
  });

  test('con BANKS_CONFIG y sin ?userIds=: scopeUserId undefined (ve todo el equipo, comportamiento previo)', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);

    await request(app)
      .get('/indicadores')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = indicadoresService.getIndicadoresIdentificacion.mock.calls[0][0];
    expect(args.scopeUserId).toBeUndefined();
  });

  test('con BANKS_CONFIG y ?userIds=id1,id2: pasa el array al service', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);

    await request(app)
      .get('/indicadores')
      .query({ userIds: 'id1,id2' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = indicadoresService.getIndicadoresIdentificacion.mock.calls[0][0];
    expect(args.scopeUserId).toEqual(['id1', 'id2']);
  });

  // 2026-10-09 (corrección: antes "veía todo el equipo" literal, incluyendo roles como
  // contabilidad — pedido explícito del usuario tras encontrarlo en producción). Ahora
  // BANKS_COBRANZA_ALL sin BANKS_CONFIG acota a auth0Subs con rol 'cobranza' ACTUAL
  // (_cobranzaTeamAuth0Subs), nunca a todos. mockImplementation distingue por permiso (a
  // diferencia del mockResolvedValue(true) de arriba, que no puede probar "solo UNO de los
  // dos está OK").
  test('sin BANKS_CONFIG pero con BANKS_COBRANZA_ALL: scopeUserId acotado al equipo de rol cobranza, no a todos', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_ALL);
    PgUser.findAll.mockResolvedValue([{ auth0Sub: 'cobranza-1' }, { auth0Sub: 'cobranza-2' }]);

    await request(app)
      .get('/indicadores')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(rbacStore.hasPermission).toHaveBeenCalledWith('test-role', PERMISSIONS.BANKS_COBRANZA_ALL, []);
    expect(PgUser.findAll).toHaveBeenCalledWith({ where: { role: 'cobranza' }, attributes: ['auth0Sub'], raw: true });
    const args = indicadoresService.getIndicadoresIdentificacion.mock.calls[0][0];
    expect(args.scopeUserId).toEqual(['cobranza-1', 'cobranza-2']);
  });

  test('con BANKS_COBRANZA_ALL y ?userIds= pidiendo a alguien fuera del equipo: se excluye (intersección, no se puede saltar la frontera a mano)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_ALL);
    PgUser.findAll.mockResolvedValue([{ auth0Sub: 'cobranza-1' }, { auth0Sub: 'cobranza-2' }]);

    await request(app)
      .get('/indicadores')
      .query({ userIds: 'cobranza-1,contabilidad-1' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = indicadoresService.getIndicadoresIdentificacion.mock.calls[0][0];
    expect(args.scopeUserId).toEqual(['cobranza-1']);
  });

  // Gotcha real que evita esta prueba: _matchScopeUserId() (bank-indicadores.service.js)
  // trata un array VACÍO como "sin filtro" → mostraría TODO en vez de NADA. Si el equipo
  // cobranza queda vacío (o la intersección con ?userIds= no matchea a nadie del equipo),
  // el scope resultante nunca debe quedar en un array vacío.
  test('con BANKS_COBRANZA_ALL y equipo cobranza vacío: scopeUserId NO queda en array vacío (evita el bug de "sin filtro" = ver todo)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_ALL);
    PgUser.findAll.mockResolvedValue([]);

    await request(app)
      .get('/indicadores')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = indicadoresService.getIndicadoresIdentificacion.mock.calls[0][0];
    expect(Array.isArray(args.scopeUserId)).toBe(true);
    expect(args.scopeUserId.length).toBeGreaterThan(0);
  });

  test('sin BANKS_CONFIG ni BANKS_COBRANZA_ALL: scopeUserId se fuerza al propio usuario', async () => {
    rbacStore.hasPermission.mockResolvedValue(false);

    await request(app)
      .get('/indicadores')
      .query({ userIds: 'id1,id2' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = indicadoresService.getIndicadoresIdentificacion.mock.calls[0][0];
    expect(args.scopeUserId).toBe('user-test');
  });

  test('devuelve el shape básico del resultado del service tal cual', async () => {
    const res = await request(app)
      .get('/indicadores')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(FAKE_RESULT);
  });

  // 2026-09-18 (rango de días del dashboard de Cobranza): fechaInicio/fechaFin viajan
  // igual que banco/categoria/year/month, tal cual, sin transformar.
  test('con banks:read pasa fechaInicio/fechaFin tal cual al service', async () => {
    await request(app)
      .get('/indicadores')
      .query({ fechaInicio: '2026-09-10', fechaFin: '2026-09-12' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = indicadoresService.getIndicadoresIdentificacion.mock.calls[0][0];
    expect(args.fechaInicio).toBe('2026-09-10');
    expect(args.fechaFin).toBe('2026-09-12');
  });
});

describe('GET /indicadores/reporte', () => {
  let app;
  const FAKE_BUFFER = Buffer.from('fake-xlsx');

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false);
    indicadoresService.buildReporteIdentificacion.mockResolvedValue(FAKE_BUFFER);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/indicadores/reporte')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([PERMISSIONS.BANKS_READ]);
    expect(indicadoresService.buildReporteIdentificacion).not.toHaveBeenCalled();
  });

  test('con banks:read pasa todos los filtros (incluido fechaInicio/fechaFin) tal cual al service', async () => {
    await request(app)
      .get('/indicadores/reporte')
      .query({ banco: 'BBVA', categoria: 'Renta', fechaInicio: '2026-09-10', fechaFin: '2026-09-12' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = indicadoresService.buildReporteIdentificacion.mock.calls[0][0];
    expect(args.banco).toBe('BBVA');
    expect(args.categoria).toBe('Renta');
    expect(args.fechaInicio).toBe('2026-09-10');
    expect(args.fechaFin).toBe('2026-09-12');
  });

  test('sin BANKS_CONFIG: scopeUserId se fuerza al propio usuario, mismo criterio que /indicadores', async () => {
    rbacStore.hasPermission.mockResolvedValue(false);

    await request(app)
      .get('/indicadores/reporte')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = indicadoresService.buildReporteIdentificacion.mock.calls[0][0];
    expect(args.scopeUserId).toBe('user-test');
  });

  // 2026-10-09: mismo criterio que /indicadores — BANKS_COBRANZA_ALL sin BANKS_CONFIG acota
  // al equipo de rol cobranza, nunca a todos (ver test equivalente en GET /indicadores).
  test('sin BANKS_CONFIG pero con BANKS_COBRANZA_ALL: scopeUserId acotado al equipo de rol cobranza', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_ALL);
    PgUser.findAll.mockResolvedValue([{ auth0Sub: 'cobranza-1' }]);

    await request(app)
      .get('/indicadores/reporte')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = indicadoresService.buildReporteIdentificacion.mock.calls[0][0];
    expect(args.scopeUserId).toEqual(['cobranza-1']);
  });

  test('responde con headers de descarga (superagent no parsea este content-type a Buffer por default, no se testea el body binario acá)', async () => {
    const res = await request(app)
      .get('/indicadores/reporte')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toBe('application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    expect(res.headers['content-disposition']).toMatch(/^attachment; filename="Cobranza-Identificacion-\d{4}-\d{2}-\d{2}\.xlsx"$/);
    expect(indicadoresService.buildReporteIdentificacion).toHaveBeenCalledTimes(1);
  });
});

describe('GET /cortes', () => {
  let app;

  const FAKE_CORTE = {
    periodo: 'semanal',
    inicio:  new Date('2026-10-05T06:00:00.000Z'),
    rezagados: { no_identificado: 1, reclasificado: 0, total: 1 },
    nuevos: { no_identificado: 2, reclasificado: 0, identificado: 3, otros: 0, pendientes: 2, total: 5 },
    identificadosEnPeriodo: { deRezagados: 1, deNuevos: 3, total: 4 },
  };

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false); // sin banks:config por defecto
    indicadoresService.getCorteConciliacion.mockResolvedValue(FAKE_CORTE);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(indicadoresService.getCorteConciliacion).not.toHaveBeenCalled();
  });

  test('con banks:read pasa periodo y banco tal cual al service, y devuelve el resultado', async () => {
    const res = await request(app)
      .get('/cortes')
      .query({ periodo: 'mensual', banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      ...FAKE_CORTE,
      inicio: FAKE_CORTE.inicio.toISOString(), // serializado a JSON
    });
    expect(indicadoresService.getCorteConciliacion).toHaveBeenCalledWith({
      periodo: 'mensual', banco: 'BBVA', fechaInicio: undefined, fechaFin: undefined, rolEquipo: 'test-role',
    });
  });

  test('sin ?banco: se pasa null (no el string vacío)', async () => {
    await request(app)
      .get('/cortes')
      .query({ periodo: 'semanal' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getCorteConciliacion).toHaveBeenCalledWith({
      periodo: 'semanal', banco: null, fechaInicio: undefined, fechaFin: undefined, rolEquipo: 'test-role',
    });
  });

  test('con fechaInicio/fechaFin: se pasan tal cual al service (corte histórico)', async () => {
    await request(app)
      .get('/cortes')
      .query({ periodo: 'semanal', fechaInicio: '2026-09-14', fechaFin: '2026-09-20' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getCorteConciliacion).toHaveBeenCalledWith({
      periodo: 'semanal', banco: null, fechaInicio: '2026-09-14', fechaFin: '2026-09-20', rolEquipo: 'test-role',
    });
  });

  // 2026-10-09: con BANKS_CONFIG, rolEquipo viaja null (admin ve el total real, sin acotar por rol).
  test('con BANKS_CONFIG: rolEquipo viaja null (sin acotar por rol)', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);

    await request(app)
      .get('/cortes')
      .query({ periodo: 'semanal' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getCorteConciliacion).toHaveBeenCalledWith({
      periodo: 'semanal', banco: null, fechaInicio: undefined, fechaFin: undefined, rolEquipo: null,
    });
  });
});

describe('GET /cortes/periodo-rol', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getPeriodoCortePorRol.mockResolvedValue({ periodo: 'semanal', puedeAlternar: false });
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/periodo-rol')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(indicadoresService.getPeriodoCortePorRol).not.toHaveBeenCalled();
  });

  test('con banks:read pasa el rol del usuario autenticado al service y devuelve el resultado', async () => {
    const res = await request(app)
      .get('/cortes/periodo-rol')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]))
      .set('x-test-role', 'contabilidad');

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ periodo: 'semanal', puedeAlternar: false });
    expect(indicadoresService.getPeriodoCortePorRol).toHaveBeenCalledWith('contabilidad');
  });
});

describe('GET /cortes/resolucion (2026-10-30: ledger iniciales/nuevos/identificados/total + mesOrigen)', () => {
  let app;
  const FAKE_RESOLUCION = { cortes: [{ fechaInicio: new Date(), fechaCierre: new Date(), iniciales: { count: 1, saldo: 100 }, nuevos: { count: 0, saldo: 0 }, identificados: { count: 0, saldo: 0 }, total: { count: 1, saldo: 100 } }] };

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getProgresoResolucionPorCorte.mockResolvedValue(FAKE_RESOLUCION);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/resolucion')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getProgresoResolucionPorCorte).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco/mesOrigen/desde/hasta/cantidad (numérico) al service', async () => {
    const res = await request(app)
      .get('/cortes/resolucion')
      .query({ banco: 'BBVA', mesOrigen: '2026-08', desde: '2026-09-01', hasta: '2026-10-04', cantidad: '5' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(JSON.parse(JSON.stringify(FAKE_RESOLUCION)));
    expect(indicadoresService.getProgresoResolucionPorCorte).toHaveBeenCalledWith({
      banco: 'BBVA', mesOrigen: '2026-08', desde: '2026-09-01', hasta: '2026-10-04', cantidad: 5,
    });
  });

  test('sin ?cantidad: viaja undefined (el service aplica su propio default)', async () => {
    await request(app)
      .get('/cortes/resolucion')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getProgresoResolucionPorCorte).toHaveBeenCalledWith({
      banco: null, mesOrigen: undefined, desde: undefined, hasta: undefined, cantidad: undefined,
    });
  });
});

describe('GET /cortes/ledger-diario (2026-10-30: mismo ledger, por día)', () => {
  let app;
  const FAKE_LEDGER_DIARIO = { dias: [{ fecha: new Date(), iniciales: { count: 1, saldo: 100 }, nuevos: { count: 0, saldo: 0 }, identificados: { count: 0, saldo: 0 }, total: { count: 1, saldo: 100 } }] };

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getLedgerDiario.mockResolvedValue(FAKE_LEDGER_DIARIO);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/ledger-diario')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getLedgerDiario).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco/mesOrigen/desde/hasta/cantidad (numérico) al service', async () => {
    const res = await request(app)
      .get('/cortes/ledger-diario')
      .query({ banco: 'BBVA', mesOrigen: '2026-08', desde: '2026-10-01', hasta: '2026-10-07', cantidad: '7' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(JSON.parse(JSON.stringify(FAKE_LEDGER_DIARIO)));
    expect(indicadoresService.getLedgerDiario).toHaveBeenCalledWith({
      banco: 'BBVA', mesOrigen: '2026-08', desde: '2026-10-01', hasta: '2026-10-07', cantidad: 7,
    });
  });

  test('sin ?cantidad: viaja undefined (el service aplica su propio default)', async () => {
    await request(app)
      .get('/cortes/ledger-diario')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getLedgerDiario).toHaveBeenCalledWith({
      banco: null, mesOrigen: undefined, desde: undefined, hasta: undefined, cantidad: undefined,
    });
  });
});

describe('GET /cortes/ledger-mensual (2026-10-30: mismo ledger, por mes — reemplaza el corte semanal de este dashboard)', () => {
  let app;
  const FAKE_LEDGER_MENSUAL = { meses: [{ mes: '2026-10', fechaInicio: new Date(), fechaFin: new Date(), iniciales: { count: 1, saldo: 100 }, nuevos: { count: 0, saldo: 0 }, identificados: { count: 0, saldo: 0 }, total: { count: 1, saldo: 100 } }] };

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getLedgerMensual.mockResolvedValue(FAKE_LEDGER_MENSUAL);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/ledger-mensual')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getLedgerMensual).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco/mesOrigen/desde/hasta/cantidad (numérico) al service', async () => {
    const res = await request(app)
      .get('/cortes/ledger-mensual')
      .query({ banco: 'BBVA', mesOrigen: '2026-08', desde: '2026-04-01', hasta: '2026-10-31', cantidad: '7' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(JSON.parse(JSON.stringify(FAKE_LEDGER_MENSUAL)));
    expect(indicadoresService.getLedgerMensual).toHaveBeenCalledWith({
      banco: 'BBVA', mesOrigen: '2026-08', desde: '2026-04-01', hasta: '2026-10-31', cantidad: 7,
    });
  });

  test('sin ?cantidad: viaja undefined (el service aplica su propio default)', async () => {
    await request(app)
      .get('/cortes/ledger-mensual')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getLedgerMensual).toHaveBeenCalledWith({
      banco: null, mesOrigen: undefined, desde: undefined, hasta: undefined, cantidad: undefined,
    });
  });
});

describe('GET /cortes/ledger-por-hora (2026-10-30: ledger por hora, SOLO hoy, en vivo)', () => {
  let app;
  const FAKE_LEDGER_HORA = { horas: [{ hora: '15:00', fechaInicio: new Date(), fechaFin: new Date(), iniciales: { count: 1, saldo: 100 }, nuevos: { count: 0, saldo: 0 }, identificados: { count: 0, saldo: 0 }, total: { count: 1, saldo: 100 } }] };

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getLedgerPorHora.mockResolvedValue(FAKE_LEDGER_HORA);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/ledger-por-hora')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getLedgerPorHora).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco al service (sin rango de fechas, es siempre "ahora")', async () => {
    const res = await request(app)
      .get('/cortes/ledger-por-hora')
      .query({ banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(JSON.parse(JSON.stringify(FAKE_LEDGER_HORA)));
    expect(indicadoresService.getLedgerPorHora).toHaveBeenCalledWith({ banco: 'BBVA' });
  });

  test('sin ?banco: se pasa null', async () => {
    await request(app)
      .get('/cortes/ledger-por-hora')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getLedgerPorHora).toHaveBeenCalledWith({ banco: null });
  });
});

describe('GET /cortes/ultimos-movimientos (2026-10-30: feed de actividad reciente)', () => {
  let app;
  const FAKE_FEED = { movimientos: [{ fechaEvento: new Date(), tipo: 'nuevo', mesOrigen: '2026-10', monto: 100, estatus: 'no_identificado', banco: 'BBVA', folio: 1 }] };

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getUltimosMovimientos.mockResolvedValue(FAKE_FEED);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/ultimos-movimientos')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getUltimosMovimientos).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco/limit (numérico) al service', async () => {
    const res = await request(app)
      .get('/cortes/ultimos-movimientos')
      .query({ banco: 'BBVA', limit: '5' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(JSON.parse(JSON.stringify(FAKE_FEED)));
    expect(indicadoresService.getUltimosMovimientos).toHaveBeenCalledWith({ banco: 'BBVA', limit: 5 });
  });

  test('sin ?limit: viaja undefined (el service aplica su propio default)', async () => {
    await request(app)
      .get('/cortes/ultimos-movimientos')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getUltimosMovimientos).toHaveBeenCalledWith({ banco: null, limit: undefined });
  });
});

describe('GET /cortes/antiguedad (2026-11-06: antigüedad del backlog vacío, por rango de días)', () => {
  let app;
  const FAKE_ANTIGUEDAD = {
    rangos: [
      { rango: '1 a 30 días', count: 1, saldo: 100 },
      { rango: '31 a 60 días', count: 0, saldo: 0 },
      { rango: '61 a 90 días', count: 0, saldo: 0 },
      { rango: 'Más de 90 días', count: 0, saldo: 0 },
    ],
    total: { count: 1, saldo: 100 },
  };

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getAntiguedadDepositos.mockResolvedValue(FAKE_ANTIGUEDAD);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/antiguedad')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getAntiguedadDepositos).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco al service', async () => {
    const res = await request(app)
      .get('/cortes/antiguedad')
      .query({ banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(JSON.parse(JSON.stringify(FAKE_ANTIGUEDAD)));
    expect(indicadoresService.getAntiguedadDepositos).toHaveBeenCalledWith({ banco: 'BBVA', fecha: null });
  });

  test('sin ?banco: se pasa null', async () => {
    await request(app)
      .get('/cortes/antiguedad')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getAntiguedadDepositos).toHaveBeenCalledWith({ banco: null, fecha: null });
  });

  // Corte por Día/Año (2026-11-06, segunda ronda) — `fecha` pasa al corte de un día puntual;
  // `anio` cambia de servicio por completo (getAntiguedadDepositosPorAnio).
  test('con ?fecha, se pasa al service (modo día, corte pasado)', async () => {
    await request(app)
      .get('/cortes/antiguedad')
      .query({ fecha: '2026-09-10' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getAntiguedadDepositos).toHaveBeenCalledWith({ banco: null, fecha: '2026-09-10' });
    expect(indicadoresService.getAntiguedadDepositosPorAnio).not.toHaveBeenCalled();
  });

  test('con ?anio, llama a getAntiguedadDepositosPorAnio en vez de getAntiguedadDepositos', async () => {
    const FAKE_POR_ANIO = { meses: [{ periodo: '2026-01', corte: '2026-01-31', rangos: FAKE_ANTIGUEDAD.rangos, total: FAKE_ANTIGUEDAD.total }] };
    indicadoresService.getAntiguedadDepositosPorAnio.mockResolvedValue(FAKE_POR_ANIO);

    const res = await request(app)
      .get('/cortes/antiguedad')
      .query({ anio: '2026', banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(JSON.parse(JSON.stringify(FAKE_POR_ANIO)));
    expect(indicadoresService.getAntiguedadDepositosPorAnio).toHaveBeenCalledWith({ banco: 'BBVA', anio: '2026' });
    expect(indicadoresService.getAntiguedadDepositos).not.toHaveBeenCalled();
  });

  test('?anio junto con ?fecha: gana anio', async () => {
    indicadoresService.getAntiguedadDepositosPorAnio.mockResolvedValue({ meses: [] });

    await request(app)
      .get('/cortes/antiguedad')
      .query({ anio: '2026', fecha: '2026-09-10' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getAntiguedadDepositosPorAnio).toHaveBeenCalled();
    expect(indicadoresService.getAntiguedadDepositos).not.toHaveBeenCalled();
  });
});

describe('GET /cortes/antiguedad-por-dia (2026-11-12: serie diaria del mes en curso + cierre del mes anterior)', () => {
  let app;
  const FAKE_SERIE = {
    cierreMesAnterior: { periodo: '2026-09', rangos: [], total: { count: 1, saldo: 300 } },
    dias: [{ fecha: '2026-10-01', rangos: [], total: { count: 1, saldo: 300 } }],
  };

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getAntiguedadPorDiaMesActual.mockResolvedValue(FAKE_SERIE);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/antiguedad-por-dia')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getAntiguedadPorDiaMesActual).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco al service y devuelve la serie', async () => {
    const res = await request(app)
      .get('/cortes/antiguedad-por-dia')
      .query({ banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(JSON.parse(JSON.stringify(FAKE_SERIE)));
    expect(indicadoresService.getAntiguedadPorDiaMesActual).toHaveBeenCalledWith({ banco: 'BBVA' });
  });

  test('sin ?banco: se pasa null', async () => {
    await request(app)
      .get('/cortes/antiguedad-por-dia')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getAntiguedadPorDiaMesActual).toHaveBeenCalledWith({ banco: null });
  });
});

describe('GET /cortes/tiempo-identificacion (2026-11-24: mediana/percentil 90 global, en horas hábiles desde 2026-11-25)', () => {
  let app;
  const FAKE_TIEMPO = { medianaHoras: 219, p90Horas: 579, count: 4 };

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getTiempoIdentificacionGlobal.mockResolvedValue(FAKE_TIEMPO);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/tiempo-identificacion')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getTiempoIdentificacionGlobal).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco al service y devuelve mediana/p90/count', async () => {
    const res = await request(app)
      .get('/cortes/tiempo-identificacion')
      .query({ banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(FAKE_TIEMPO);
    expect(indicadoresService.getTiempoIdentificacionGlobal).toHaveBeenCalledWith('BBVA');
  });

  test('sin ?banco: se pasa null', async () => {
    await request(app)
      .get('/cortes/tiempo-identificacion')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getTiempoIdentificacionGlobal).toHaveBeenCalledWith(null);
  });
});

describe('GET /cortes/tiempo-identificacion/periodo (2026-11-25: serie mensual/semanal, en horas hábiles)', () => {
  let app;
  const FAKE_SERIE = [{ periodo: '2026-01', medianaHoras: 36, p90Horas: 90, count: 5 }];

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getTiempoIdentificacionPorPeriodo.mockResolvedValue(FAKE_SERIE);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/tiempo-identificacion/periodo')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getTiempoIdentificacionPorPeriodo).not.toHaveBeenCalled();
  });

  test('default sin ?granularidad: pasa "mensual"', async () => {
    const res = await request(app)
      .get('/cortes/tiempo-identificacion/periodo')
      .query({ banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(FAKE_SERIE);
    expect(indicadoresService.getTiempoIdentificacionPorPeriodo).toHaveBeenCalledWith({ banco: 'BBVA', granularidad: 'mensual' });
  });

  test('?granularidad=semanal se respeta; cualquier otro valor cae a "mensual"', async () => {
    await request(app)
      .get('/cortes/tiempo-identificacion/periodo')
      .query({ granularidad: 'semanal' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));
    expect(indicadoresService.getTiempoIdentificacionPorPeriodo).toHaveBeenCalledWith({ banco: null, granularidad: 'semanal' });

    await request(app)
      .get('/cortes/tiempo-identificacion/periodo')
      .query({ granularidad: 'diaria-invalida' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));
    expect(indicadoresService.getTiempoIdentificacionPorPeriodo).toHaveBeenCalledWith({ banco: null, granularidad: 'mensual' });
  });
});

describe('GET /cortes/tiempo-identificacion-cobranza (2026-11-25: escenario Cobranza, sin filtro de código de cliente)', () => {
  let app;
  const FAKE_TIEMPO = { medianaHoras: 69.5, p90Horas: 103, count: 2 };

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getTiempoIdentificacionCobranzaGlobal.mockResolvedValue(FAKE_TIEMPO);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/tiempo-identificacion-cobranza')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getTiempoIdentificacionCobranzaGlobal).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco al service y devuelve mediana/p90/count', async () => {
    const res = await request(app)
      .get('/cortes/tiempo-identificacion-cobranza')
      .query({ banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(FAKE_TIEMPO);
    expect(indicadoresService.getTiempoIdentificacionCobranzaGlobal).toHaveBeenCalledWith('BBVA');
  });

  test('sin ?banco: se pasa null', async () => {
    await request(app)
      .get('/cortes/tiempo-identificacion-cobranza')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.getTiempoIdentificacionCobranzaGlobal).toHaveBeenCalledWith(null);
  });
});

describe('GET /cortes/tiempo-identificacion-cobranza/periodo (2026-11-25: serie mensual/semanal, escenario Cobranza)', () => {
  let app;
  const FAKE_SERIE = [{ periodo: '2026-01', medianaHoras: 36, p90Horas: 90, count: 5 }];

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.getTiempoIdentificacionCobranzaPorPeriodo.mockResolvedValue(FAKE_SERIE);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/tiempo-identificacion-cobranza/periodo')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(indicadoresService.getTiempoIdentificacionCobranzaPorPeriodo).not.toHaveBeenCalled();
  });

  test('default sin ?granularidad: pasa "mensual"', async () => {
    const res = await request(app)
      .get('/cortes/tiempo-identificacion-cobranza/periodo')
      .query({ banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(FAKE_SERIE);
    expect(indicadoresService.getTiempoIdentificacionCobranzaPorPeriodo).toHaveBeenCalledWith({ banco: 'BBVA', granularidad: 'mensual' });
  });

  test('?granularidad=semanal se respeta; cualquier otro valor cae a "mensual"', async () => {
    await request(app)
      .get('/cortes/tiempo-identificacion-cobranza/periodo')
      .query({ granularidad: 'semanal' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));
    expect(indicadoresService.getTiempoIdentificacionCobranzaPorPeriodo).toHaveBeenCalledWith({ banco: null, granularidad: 'semanal' });

    await request(app)
      .get('/cortes/tiempo-identificacion-cobranza/periodo')
      .query({ granularidad: 'diaria-invalida' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));
    expect(indicadoresService.getTiempoIdentificacionCobranzaPorPeriodo).toHaveBeenCalledWith({ banco: null, granularidad: 'mensual' });
  });
});

describe('/clientes-codigo (2026-11-25: importación de catálogo + reporte de matches persistidos)', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('POST /clientes-codigo/importar — sin archivo: 400', async () => {
    const res = await request(app)
      .post('/clientes-codigo/importar')
      .set('x-test-permissions', JSON.stringify(['banks:import']));
    expect(res.status).toBe(400);
  });

  test('POST /clientes-codigo/importar — 403 sin banks:import', async () => {
    const res = await request(app)
      .post('/clientes-codigo/importar')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
  });

  test('GET /clientes-codigo/reporte-matches — lee de listarMatchesPersistidos (NO buscarMatches) y arma el Excel', async () => {
    clientesCodigoService.listarMatchesPersistidos.mockResolvedValue([{ codigo: 24788, confianza: 'media' }]);
    clientesCodigoService.buildReporteMatches.mockResolvedValue(Buffer.from('xlsx-fake'));

    const res = await request(app)
      .get('/clientes-codigo/reporte-matches')
      .query({ banco: 'Banamex' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(clientesCodigoService.listarMatchesPersistidos).toHaveBeenCalledWith({ fechaInicio: undefined, fechaFin: undefined, banco: 'Banamex' });
    expect(clientesCodigoService.buscarMatches).not.toHaveBeenCalled();
    expect(clientesCodigoService.buildReporteMatches).toHaveBeenCalledWith([{ codigo: 24788, confianza: 'media' }]);
  });

  test('GET /clientes-codigo/reporte-matches — 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/clientes-codigo/reporte-matches')
      .set('x-test-permissions', JSON.stringify([]));
    expect(res.status).toBe(403);
    expect(clientesCodigoService.listarMatchesPersistidos).not.toHaveBeenCalled();
  });
});

describe('GET /cortes/descargar (2026-11-06: Excel de todo Cortes + registro en el historial)', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.buildReporteCortes.mockResolvedValue(Buffer.from('fake-xlsx'));
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/descargar')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(indicadoresService.buildReporteCortes).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco + usuario (de req.user) y responde con headers de descarga', async () => {
    const res = await request(app)
      .get('/cortes/descargar')
      .query({ banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toBe('application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    expect(res.headers['content-disposition']).toMatch(/^attachment; filename="Cortes-\d{4}-\d{2}-\d{2}\.xlsx"$/);
    expect(indicadoresService.buildReporteCortes).toHaveBeenCalledWith({
      banco: 'BBVA', usuario: { userId: 'user-test', nombre: undefined },
    });
  });

  test('sin ?banco: se pasa null', async () => {
    await request(app)
      .get('/cortes/descargar')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.buildReporteCortes).toHaveBeenCalledWith({
      banco: null, usuario: { userId: 'user-test', nombre: undefined },
    });
  });
});

describe('GET /cortes/identificados-detalle (2026-12-01: drill-down de exportación de Identificados)', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.buildReporteIdentificadosDetalle.mockResolvedValue(Buffer.from('fake-xlsx'));
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/identificados-detalle')
      .query({ granularidad: 'diario', periodo: '2026-12-01' })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(indicadoresService.buildReporteIdentificadosDetalle).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco/granularidad/periodo y responde con headers de descarga (filename incluye granularidad+periodo)', async () => {
    const res = await request(app)
      .get('/cortes/identificados-detalle')
      .query({ banco: 'BBVA', granularidad: 'diario', periodo: '2026-12-01' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toBe('application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    expect(res.headers['content-disposition']).toBe('attachment; filename="Identificados-diario-2026-12-01.xlsx"');
    expect(indicadoresService.buildReporteIdentificadosDetalle).toHaveBeenCalledWith({
      banco: 'BBVA', granularidad: 'diario', periodo: '2026-12-01',
    });
  });

  test('sin ?banco: se pasa null', async () => {
    await request(app)
      .get('/cortes/identificados-detalle')
      .query({ granularidad: 'mensual', periodo: '2026-11' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.buildReporteIdentificadosDetalle).toHaveBeenCalledWith({
      banco: null, granularidad: 'mensual', periodo: '2026-11',
    });
  });
});

describe('GET /cortes/descargas (2026-11-06: historial de descargas de Cortes)', () => {
  let app;
  const FAKE_DESCARGAS = [
    { fecha: '2026-11-06', banco: null, depositosNoIdentificados: { count: 80, saldo: 8000 }, delta: { countPct: -20, saldoPct: -20, direccion: 'bajo' } },
  ];

  beforeEach(() => {
    jest.clearAllMocks();
    indicadoresService.listarDescargasCorte.mockResolvedValue(FAKE_DESCARGAS);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/descargas')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(indicadoresService.listarDescargasCorte).not.toHaveBeenCalled();
  });

  test('con banks:read pasa banco al service', async () => {
    const res = await request(app)
      .get('/cortes/descargas')
      .query({ banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual(JSON.parse(JSON.stringify(FAKE_DESCARGAS)));
    expect(indicadoresService.listarDescargasCorte).toHaveBeenCalledWith({ banco: 'BBVA' });
  });

  test('sin ?banco: se pasa null', async () => {
    await request(app)
      .get('/cortes/descargas')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.listarDescargasCorte).toHaveBeenCalledWith({ banco: null });
  });
});

describe('GET /cortes/descargas/:id/descargar (2026-11-06: redescargar el archivo real de una fila del historial)', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/descargas/1/descargar')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(indicadoresService.descargarReporteCorteHistorico).not.toHaveBeenCalled();
  });

  test('con banks:read, devuelve el binario con el content-type/nombre correctos', async () => {
    indicadoresService.descargarReporteCorteHistorico.mockResolvedValue({
      buffer: Buffer.from('fake-xlsx'), filename: 'Cortes-2026-10-05.xlsx',
    });

    const res = await request(app)
      .get('/cortes/descargas/abc123/descargar')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toBe('application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    expect(res.headers['content-disposition']).toContain('Cortes-2026-10-05.xlsx');
    expect(indicadoresService.descargarReporteCorteHistorico).toHaveBeenCalledWith('abc123');
  });
});

describe('GET /cortes/reporte', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false); // sin banks:config por defecto
    indicadoresService.buildReporteCorte.mockResolvedValue(Buffer.from('fake-xlsx'));
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cortes/reporte')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(indicadoresService.buildReporteCorte).not.toHaveBeenCalled();
  });

  test('con banks:read pasa periodo/banco y responde con headers de descarga', async () => {
    const res = await request(app)
      .get('/cortes/reporte')
      .query({ periodo: 'mensual', banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toBe('application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    expect(res.headers['content-disposition']).toMatch(/^attachment; filename="Corte-Conciliacion-\d{4}-\d{2}-\d{2}\.xlsx"$/);
    expect(indicadoresService.buildReporteCorte).toHaveBeenCalledWith({
      periodo: 'mensual', banco: 'BBVA', fechaInicio: undefined, fechaFin: undefined, rolEquipo: 'test-role',
    });
  });

  test('con fechaInicio/fechaFin: se pasan tal cual al service (reporte de corte histórico)', async () => {
    await request(app)
      .get('/cortes/reporte')
      .query({ periodo: 'mensual', banco: 'BBVA', fechaInicio: '2026-09-01', fechaFin: '2026-09-30' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.buildReporteCorte).toHaveBeenCalledWith({
      periodo: 'mensual', banco: 'BBVA', fechaInicio: '2026-09-01', fechaFin: '2026-09-30', rolEquipo: 'test-role',
    });
  });

  test('con BANKS_CONFIG: rolEquipo viaja null (sin acotar por rol)', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);

    await request(app)
      .get('/cortes/reporte')
      .query({ periodo: 'mensual', banco: 'BBVA' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(indicadoresService.buildReporteCorte).toHaveBeenCalledWith({
      periodo: 'mensual', banco: 'BBVA', fechaInicio: undefined, fechaFin: undefined, rolEquipo: null,
    });
  });
});

describe('GET /indicadores/usuarios-con-identificaciones', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false);
    indicadoresService.listUsuariosConIdentificaciones.mockResolvedValue(['cobranza-1', 'contabilidad-1']);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/indicadores/usuarios-con-identificaciones')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(indicadoresService.listUsuariosConIdentificaciones).not.toHaveBeenCalled();
  });

  test('sin BANKS_CONFIG ni BANKS_COBRANZA_ALL: devuelve { userIds } tal cual el service (comportamiento previo, sin cambios)', async () => {
    const res = await request(app)
      .get('/indicadores/usuarios-con-identificaciones')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ userIds: ['cobranza-1', 'contabilidad-1'] });
  });

  test('con BANKS_CONFIG: lista completa sin filtrar por rol (admin ve el historial real completo)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_CONFIG);

    const res = await request(app)
      .get('/indicadores/usuarios-con-identificaciones')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.body).toEqual({ userIds: ['cobranza-1', 'contabilidad-1'] });
    expect(PgUser.findAll).not.toHaveBeenCalled();
  });

  // 2026-10-09: sin esto, el <select> ofrecía elegir a alguien de contabilidad que el
  // scope de /indicadores igual iba a bloquear después — confuso ("0 resultados" sin
  // explicación). Se cruza contra el equipo de rol cobranza ACTUAL.
  test('con BANKS_COBRANZA_ALL sin BANKS_CONFIG: filtra la lista al equipo de rol cobranza', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_ALL);
    PgUser.findAll.mockResolvedValue([{ auth0Sub: 'cobranza-1' }]);

    const res = await request(app)
      .get('/indicadores/usuarios-con-identificaciones')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.body).toEqual({ userIds: ['cobranza-1'] });
  });
});

// GET /cards (2026-09-23, rango continuo del dashboard "Estatus" — combinar meses): igual
// criterio de test que GET /indicadores (líneas arriba), pero mockeando `service.getCards`
// directo sobre el módulo real (mismo patrón que service.adjuntarImagenFicha más abajo) en vez
// de un módulo aparte — bank.service.js no está mockeado a nivel de archivo.
describe('GET /cards', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false); // sin banks:config por defecto
    service.getCards = jest.fn().mockResolvedValue([]);
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/cards')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(res.body.required).toEqual([PERMISSIONS.BANKS_READ]);
    expect(service.getCards).not.toHaveBeenCalled();
  });

  test('con banks:read pasa year/month tal cual al service, sin fechaInicio/fechaFin (comportamiento previo intacto)', async () => {
    await request(app)
      .get('/cards')
      .query({ year: '2026', month: '8' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(service.getCards).toHaveBeenCalledTimes(1);
    const [, year, month, fechaInicio, fechaFin] = service.getCards.mock.calls[0];
    expect(year).toBe('2026');
    expect(month).toBe('8');
    expect(fechaInicio).toBeUndefined();
    expect(fechaFin).toBeUndefined();
  });

  test('con fechaInicio/fechaFin, se pasan al service tal cual junto con year/month (la precedencia la resuelve getCards, no la ruta)', async () => {
    await request(app)
      .get('/cards')
      .query({ year: '2026', month: '2', fechaInicio: '2026-01-01', fechaFin: '2026-03-31' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const [, year, month, fechaInicio, fechaFin] = service.getCards.mock.calls[0];
    expect(year).toBe('2026');
    expect(month).toBe('2');
    expect(fechaInicio).toBe('2026-01-01');
    expect(fechaFin).toBe('2026-03-31');
  });
});

// GET /movements (2026-09-30, permiso nuevo banks:cobranza:identificados:all) — primer test
// de esta ruta (no existía ninguno). Cobertura acotada al scope de 'identificado'/'otros', que
// es lo que cambia con el permiso nuevo — no repite cobertura de otros query params, eso ya lo
// cubre bank.service.test.js sobre listMovements() directo.
describe('GET /movements', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false); // sin banks:config ni permiso nuevo por defecto
    service.listMovements = jest.fn().mockResolvedValue({ data: [], pagination: { total: 0, page: 1, limit: 50, pages: 0 } });
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('con banks:config: no aplica restricciones, pasa el query tal cual (incluido status=otros)', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);

    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ status: 'otros' });

    const args = service.listMovements.mock.calls[0][0];
    expect(args.status).toBe('otros');
    expect(args.identificadoPorUsuario).toBeUndefined();
  });

  test('sin banks:read: 403 (antes cualquier usuario logueado veía movimientos)', async () => {
    const res = await request(app).get('/movements'); // sin x-test-permissions
    expect(res.status).toBe(403);
    expect(service.listMovements).not.toHaveBeenCalled();
  });

  test('movId sin banks:config (scope OWN): aplica excluirOtros y soloPropioONoIdentificado (cierra el IDOR)', async () => {
    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ movId: 'aaaaaaaaaaaaaaaaaaaaaaaa' });

    const args = service.listMovements.mock.calls[0][0];
    expect(args.movId).toBe('aaaaaaaaaaaaaaaaaaaaaaaa');
    expect(args.excluirOtros).toBe('1');
    expect(args.soloPropioONoIdentificado).toBe('user-test');
  });

  test('movId con banks:cobranza:identificados:all (scope ALL): excluirOtros sí, soloPropio no (ve todos los identificados)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_IDENTIFICADOS_ALL);
    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ movId: 'aaaaaaaaaaaaaaaaaaaaaaaa' });

    const args = service.listMovements.mock.calls[0][0];
    expect(args.excluirOtros).toBe('1');
    expect(args.soloPropioONoIdentificado).toBeUndefined();
  });

  test('movId con banks:config: pasa tal cual, sin restricciones de movId', async () => {
    rbacStore.hasPermission.mockResolvedValue(true);
    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ movId: 'aaaaaaaaaaaaaaaaaaaaaaaa' });

    const args = service.listMovements.mock.calls[0][0];
    expect(args.excluirOtros).toBeUndefined();
    expect(args.soloPropioONoIdentificado).toBeUndefined();
  });

  test('status=identificado,otros (scope OWN): se descarta otros y se acota identificado al dueño (cierra el bypass por coma)', async () => {
    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ status: 'identificado,otros' });

    const args = service.listMovements.mock.calls[0][0];
    expect(args.status).toBe('identificado');
    expect(args.identificadoPorUsuario).toBe('user-test');
  });

  test('status=" identificado " con espacios (scope OWN): se normaliza y se acota al dueño', async () => {
    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ status: ' identificado ' });

    const args = service.listMovements.mock.calls[0][0];
    expect(args.status).toBe('identificado');
    expect(args.identificadoPorUsuario).toBe('user-test');
  });

  test('sin banks:config ni el permiso nuevo: status=identificado fuerza identificadoPorUsuario al propio usuario', async () => {
    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ status: 'identificado' });

    const args = service.listMovements.mock.calls[0][0];
    expect(args.status).toBe('identificado');
    expect(args.identificadoPorUsuario).toBe('user-test');
  });

  // El permiso nuevo es el punto central de esta cobertura: separado de BANKS_COBRANZA_ALL
  // (decisión explícita del usuario, "todo debe estar descentralizado") — mockImplementation
  // distingue por permiso para probar que SOLO este habilita el scope ALL acá.
  test('sin banks:config pero con banks:cobranza:identificados:all: status=identificado NO fuerza identificadoPorUsuario (ve todos)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_IDENTIFICADOS_ALL);

    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ status: 'identificado' });

    expect(rbacStore.hasPermission).toHaveBeenCalledWith('test-role', PERMISSIONS.BANKS_COBRANZA_IDENTIFICADOS_ALL, []);
    const args = service.listMovements.mock.calls[0][0];
    expect(args.identificadoPorUsuario).toBeUndefined();
  });

  // 2026-10-09 — bug real reportado por el usuario: el buscador global de movimientos
  // (banks.component.ts#_wireGlobalSearch, busca por importe en TODOS los bancos) nunca manda
  // `status`, así que caía siempre en el default 'no_identificado,reclasificado' sin importar
  // el scope — alguien con banks:cobranza:identificados:all nunca podía encontrar por importe
  // un depósito YA identificado desde el buscador global, aunque sí podía verlo filtrando
  // "Identificados" a mano dentro de un banco puntual (ese camino manda status='identificado'
  // explícito, que ya funcionaba). Fix: con scope ALL y una búsqueda (`search`) activa, el
  // default también incluye 'identificado'.
  test('sin status pero CON search y banks:cobranza:identificados:all: el default también incluye identificado', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_IDENTIFICADOS_ALL);

    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ search: '1234' });

    const args = service.listMovements.mock.calls[0][0];
    expect(args.status).toBe('no_identificado,reclasificado,identificado');
  });

  test('sin status NI search, con banks:cobranza:identificados:all: el default NO cambia (sigue sin identificado)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_IDENTIFICADOS_ALL);

    await request(app).get('/movements').set('x-test-permissions', OKPERMS);

    const args = service.listMovements.mock.calls[0][0];
    expect(args.status).toBe('no_identificado,reclasificado');
  });

  test('sin el permiso nuevo (scope OWN), con search: el default NO se ensancha (sigue sin identificado)', async () => {
    await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ search: '1234' });

    const args = service.listMovements.mock.calls[0][0];
    expect(args.status).toBe('no_identificado,reclasificado');
  });

  test('con banks:cobranza:identificados:all pero status=otros: sigue vacío (el permiso nuevo NO desbloquea otros)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_COBRANZA_IDENTIFICADOS_ALL);

    const res = await request(app)
      .get('/movements')
      .set('x-test-permissions', OKPERMS)
      .query({ status: 'otros' });

    expect(res.body).toEqual({ data: [], pagination: { total: 0, page: 1, limit: 50, pages: 0 } });
    expect(service.listMovements).not.toHaveBeenCalled();
  });

  // banks:ocultar-roles:bypass (2026-10-02): bypass angosto de ocultamiento-por-rol,
  // separado de banks:admin a propósito — no debe depender de ningún otro permiso.
  test('sin ningún permiso: rolActual va con el rol del usuario (sigue restringido por ocultarRoles)', async () => {
    await request(app).get('/movements').set('x-test-permissions', OKPERMS);

    const args = service.listMovements.mock.calls[0][0];
    expect(args.rolActual).toBe('test-role');
  });

  test('con banks:ocultar-roles:bypass (sin banks:admin): rolActual viaja null (ve movimientos ocultos-por-rol)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_OCULTAR_ROLES_BYPASS);

    await request(app).get('/movements').set('x-test-permissions', OKPERMS);

    const args = service.listMovements.mock.calls[0][0];
    expect(args.rolActual).toBeNull();
  });
});

// POST /movements/:id/ficha/imagen (2026-09-03) — adjunta la foto/documento de respaldo de una
// ficha ya registrada. `service.adjuntarImagenFicha` se mockea directo sobre el módulo real de
// bank.service.js (no hay jest.mock('./bank.service') a nivel de archivo, mismo criterio que el
// resto de este test file: requerir el service real es seguro, no pega a Mongo a nivel de módulo).
describe('POST /movements/:id/ficha/imagen', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    service.adjuntarImagenFicha = jest.fn();
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:ficha', async () => {
    const res = await request(app)
      .post('/movements/mov-1/ficha/imagen')
      .attach('imagen', Buffer.from('fake-image'), { filename: 'ficha.png', contentType: 'image/png' })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(service.adjuntarImagenFicha).not.toHaveBeenCalled();
  });

  test('responde 400 si no se envía ningún archivo', async () => {
    const res = await request(app)
      .post('/movements/mov-1/ficha/imagen')
      .set('x-test-permissions', JSON.stringify(['banks:ficha']));

    expect(res.status).toBe(400);
    expect(service.adjuntarImagenFicha).not.toHaveBeenCalled();
  });

  test('con archivo y permiso, delega en service.adjuntarImagenFicha con el archivo recibido', async () => {
    service.adjuntarImagenFicha.mockResolvedValue({
      _id: 'mov-1', fichaDriveFileId: 'file-1', fichaDriveWebViewLink: 'https://drive/file-1',
    });

    const res = await request(app)
      .post('/movements/mov-1/ficha/imagen')
      .attach('imagen', Buffer.from('fake-image'), { filename: 'ficha.png', contentType: 'image/png' })
      .set('x-test-permissions', JSON.stringify(['banks:ficha']));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      _id: 'mov-1', fichaDriveFileId: 'file-1', fichaDriveWebViewLink: 'https://drive/file-1',
    });
    expect(service.adjuntarImagenFicha).toHaveBeenCalledTimes(1);
    const [id, file] = service.adjuntarImagenFicha.mock.calls[0];
    expect(id).toBe('mov-1');
    expect(file.originalname).toBe('ficha.png');
    expect(file.mimetype).toBe('image/png');
    expect(Buffer.isBuffer(file.buffer)).toBe(true);
  });
});

// DELETE /movements/:id/ficha/imagen (2026-09-04) — quita el documento sin tocar el folio.
describe('DELETE /movements/:id/ficha/imagen', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    service.quitarImagenFicha = jest.fn();
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:ficha', async () => {
    const res = await request(app)
      .delete('/movements/mov-1/ficha/imagen')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(service.quitarImagenFicha).not.toHaveBeenCalled();
  });

  test('con permiso, delega en service.quitarImagenFicha con el id del movimiento', async () => {
    service.quitarImagenFicha.mockResolvedValue({
      _id: 'mov-1', fichaDriveFileId: null, fichaDriveWebViewLink: null, fichaDriveMimeType: null,
    });

    const res = await request(app)
      .delete('/movements/mov-1/ficha/imagen')
      .set('x-test-permissions', JSON.stringify(['banks:ficha']));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      _id: 'mov-1', fichaDriveFileId: null, fichaDriveWebViewLink: null, fichaDriveMimeType: null,
    });
    expect(service.quitarImagenFicha).toHaveBeenCalledWith('mov-1');
  });
});

// GET /movements/:id/ficha/imagen (2026-09-03) — proxy autenticado de la imagen/PDF de
// respaldo de la ficha, permiso banks:read (no banks:ficha, ver comentario en bank.routes.js).
describe('GET /movements/:id/ficha/imagen', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    service.obtenerImagenFicha = jest.fn();
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/movements/mov-1/ficha/imagen')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(service.obtenerImagenFicha).not.toHaveBeenCalled();
  });

  test('con banks:read, responde 200 con el Content-Type correcto y delega en el service', async () => {
    service.obtenerImagenFicha.mockResolvedValue({ data: Buffer.from('contenido'), mimetype: 'image/png' });

    const res = await request(app)
      .get('/movements/mov-1/ficha/imagen')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toBe('image/png');
    expect(service.obtenerImagenFicha).toHaveBeenCalledWith('mov-1');
    expect(res.body).toEqual(Buffer.from('contenido'));
  });
});

// Fix de seguridad 2026-10-14 (auditoría real): estas 4 rutas solo pedían `authenticate`,
// sin ningún `permit()` — cualquier usuario logueado (cualquier rol) podía pegarles directo.
describe('GET /summary — gate de permiso', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    service.getSummary = jest.fn().mockResolvedValue({});
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/summary')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(service.getSummary).not.toHaveBeenCalled();
  });

  test('con banks:read, delega en el service', async () => {
    const res = await request(app)
      .get('/summary')
      .query({ fechaInicio: '2026-10-01', fechaFin: '2026-10-31' })
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(service.getSummary).toHaveBeenCalledWith('2026-10-01', '2026-10-31');
  });
});

describe('GET /config/:banco — gate de permiso', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    service.getConfig = jest.fn().mockResolvedValue({});
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/config/BBVA')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(service.getConfig).not.toHaveBeenCalled();
  });

  test('con banks:read, delega en el service', async () => {
    const res = await request(app)
      .get('/config/BBVA')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(service.getConfig).toHaveBeenCalledWith('BBVA');
  });
});

describe('GET /auxiliar/clientes — gate de permiso', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    auxiliaryParser.resumenAuxiliarClientes.mockResolvedValue({});
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/auxiliar/clientes')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(auxiliaryParser.resumenAuxiliarClientes).not.toHaveBeenCalled();
  });

  test('con banks:read, delega en el service', async () => {
    const res = await request(app)
      .get('/auxiliar/clientes')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    expect(res.status).toBe(200);
    expect(auxiliaryParser.resumenAuxiliarClientes).toHaveBeenCalled();
  });
});

// GET /auxiliar/movimientos: además del gate de permiso, rolActual se calcula SIEMPRE del
// lado del servidor (hasOcultoRolesBypass) — mismo criterio que /movements — nunca se confía
// en un valor que mande el cliente.
describe('GET /auxiliar/movimientos', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    rbacStore.hasPermission = jest.fn().mockResolvedValue(false); // sin bypass por defecto
    auxiliaryParser.listMovimientosAuxiliar.mockResolvedValue({ data: [], pagination: { total: 0, page: 1, limit: 50, pages: 0 } });
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:read', async () => {
    const res = await request(app)
      .get('/auxiliar/movimientos')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(auxiliaryParser.listMovimientosAuxiliar).not.toHaveBeenCalled();
  });

  test('sin bypass de ocultar-roles: rolActual viaja con el rol del usuario', async () => {
    await request(app)
      .get('/auxiliar/movimientos')
      .set('x-test-role', 'contabilidad')
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = auxiliaryParser.listMovimientosAuxiliar.mock.calls[0][0];
    expect(args.rolActual).toBe('contabilidad');
  });

  test('con banks:ocultar-roles:bypass: rolActual viaja null (ignora cualquier rolActual que mande el cliente)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === PERMISSIONS.BANKS_OCULTAR_ROLES_BYPASS);

    await request(app)
      .get('/auxiliar/movimientos')
      .query({ rolActual: 'tienda' }) // intento de bypass desde el cliente — se ignora
      .set('x-test-permissions', JSON.stringify([PERMISSIONS.BANKS_READ]));

    const args = auxiliaryParser.listMovimientosAuxiliar.mock.calls[0][0];
    expect(args.rolActual).toBeNull();
  });
});

// POST /movements/:id/erp-ids/vincular (2026-12-22) — alta quirúrgica de UNA CxC desde el
// modal simplificado de Conciliación Manual. Permiso resuelto inline (OR de
// banks:erp:link/banks:cobro, mismo criterio que setErpIds), no vía permit().
describe('POST /movements/:id/erp-ids/vincular', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    service.vincularCxcPorSerieFolio = jest.fn();
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:erp:link ni banks:cobro', async () => {
    rbacStore.hasPermission.mockResolvedValue(false);

    const res = await request(app)
      .post('/movements/mov-1/erp-ids/vincular')
      .send({ erpCxc: { erpId: 'CXC-1' } });

    expect(res.status).toBe(403);
    expect(service.vincularCxcPorSerieFolio).not.toHaveBeenCalled();
  });

  test('con banks:erp:link, delega en service.vincularCxcPorSerieFolio con el id y el erpCxc del body', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === 'banks:erp:link');
    service.vincularCxcPorSerieFolio.mockResolvedValue({ _id: 'mov-1', erpIds: ['CXC-1'] });

    const res = await request(app)
      .post('/movements/mov-1/erp-ids/vincular')
      .send({ erpCxc: { erpId: 'CXC-1', serie: 'E0', folioExterno: '1' } });

    expect(res.status).toBe(200);
    expect(res.body.erpIds).toEqual(['CXC-1']);
    expect(service.vincularCxcPorSerieFolio.mock.calls[0][0]).toBe('mov-1');
    expect(service.vincularCxcPorSerieFolio.mock.calls[0][1]).toEqual({ erpId: 'CXC-1', serie: 'E0', folioExterno: '1' });
  });

  test('con solo banks:cobro (sin banks:erp:link), igual permite el alta (bug 2026-07-31)', async () => {
    rbacStore.hasPermission.mockImplementation(async (_role, perm) => perm === 'banks:cobro');
    service.vincularCxcPorSerieFolio.mockResolvedValue({ _id: 'mov-1' });

    const res = await request(app)
      .post('/movements/mov-1/erp-ids/vincular')
      .send({ erpCxc: { erpId: 'CXC-1' } });

    expect(res.status).toBe(200);
  });
});

// PATCH /movements/:id/justificacion-manual (2026-12-22) — nota de auditoría para un retiro
// ya 'conciliado' en Fase A sin CxC/ficha que lo respalde. Mismo permiso que ficha.
describe('PATCH /movements/:id/justificacion-manual', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    service.setJustificacionManual = jest.fn();
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:ficha', async () => {
    const res = await request(app)
      .patch('/movements/mov-1/justificacion-manual')
      .send({ nota: 'Verificado contra recibo físico' })
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(service.setJustificacionManual).not.toHaveBeenCalled();
  });

  test('con permiso, delega en service.setJustificacionManual con el id y la nota del body', async () => {
    service.setJustificacionManual.mockResolvedValue({
      _id: 'mov-1', justificacionManual: 'Verificado contra recibo físico',
      justificacionManualBy: 'user-1', justificacionManualNombre: 'Ana', justificacionManualAt: new Date().toISOString(),
    });

    const res = await request(app)
      .patch('/movements/mov-1/justificacion-manual')
      .send({ nota: 'Verificado contra recibo físico' })
      .set('x-test-permissions', JSON.stringify(['banks:ficha']));

    expect(res.status).toBe(200);
    expect(res.body.justificacionManual).toBe('Verificado contra recibo físico');
    expect(service.setJustificacionManual.mock.calls[0][0]).toBe('mov-1');
    expect(service.setJustificacionManual.mock.calls[0][1]).toBe('Verificado contra recibo físico');
  });
});

// DELETE /movements/:id/justificacion-manual (2026-12-22) — el service valida autoría.
describe('DELETE /movements/:id/justificacion-manual', () => {
  let app;

  beforeEach(() => {
    jest.clearAllMocks();
    service.deleteJustificacionManual = jest.fn();
    app = express();
    app.use(express.json());
    app.use('/', router);
  });

  test('responde 403 sin banks:ficha', async () => {
    const res = await request(app)
      .delete('/movements/mov-1/justificacion-manual')
      .set('x-test-permissions', JSON.stringify([]));

    expect(res.status).toBe(403);
    expect(service.deleteJustificacionManual).not.toHaveBeenCalled();
  });

  test('con permiso, delega en service.deleteJustificacionManual con el id del movimiento', async () => {
    service.deleteJustificacionManual.mockResolvedValue({
      _id: 'mov-1', justificacionManual: null, justificacionManualBy: null,
      justificacionManualNombre: null, justificacionManualAt: null,
    });

    const res = await request(app)
      .delete('/movements/mov-1/justificacion-manual')
      .set('x-test-permissions', JSON.stringify(['banks:ficha']));

    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      _id: 'mov-1', justificacionManual: null, justificacionManualBy: null,
      justificacionManualNombre: null, justificacionManualAt: null,
    });
    expect(service.deleteJustificacionManual).toHaveBeenCalledWith('mov-1', expect.anything());
  });
});
