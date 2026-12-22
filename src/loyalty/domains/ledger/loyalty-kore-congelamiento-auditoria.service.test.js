'use strict';

// loyalty-kore-congelamiento-auditoria.service.test.js (2026-12-22, Opción C de la investigación
// cerrada con el usuario) — combina, sin migración ni modelo nuevo, LoyaltyCardAuditLog
// (accion='webhook_kore_desactivacion') + LoyaltyPointsLedger (origen='kore',
// referenciaExterna LIKE 'congelamiento:%'). 100% lectura/agregación de lo que
// loyalty-kore-congelamiento.service.js ya persiste — ese archivo no se toca.

jest.mock('../../../shared/models/postgres', () => ({
  LoyaltyCardAuditLog: { findAll: jest.fn(), count: jest.fn() },
  LoyaltyPointsLedger: { findAll: jest.fn(), count: jest.fn() },
  // Referencia real de modelo (ver shared/models/postgres/index.js#belongsTo) — acá solo hace
  // falta que exista como identidad para el `model: LoyaltyCard` del include, nunca se llama.
  LoyaltyCard: { name: 'LoyaltyCard' },
}));

const { Op } = require('sequelize');
const { LoyaltyCardAuditLog, LoyaltyPointsLedger } = require('../../../shared/models/postgres');
const { listarAuditoriaCongelamientoKore } = require('./loyalty-kore-congelamiento-auditoria.service');

function desactivacion(overrides = {}) {
  return {
    id: 1,
    cardId: 'card-1',
    accion: 'webhook_kore_desactivacion',
    origen: 'kore',
    usuarioId: null,
    usuarioNombre: null,
    cambios: { activa: { antes: true, despues: false } },
    fecha: new Date('2026-12-20T10:00:00Z'),
    card: { telefono: '9511771923', nombre: 'Juan Pérez' },
    ...overrides,
  };
}

function cancelacion(overrides = {}) {
  return {
    id: 1,
    cardId: 'card-2',
    puntos: '-50.00',
    saldoResultante: '0.00',
    justificacion: 'Cancelación automática de puntos por inactividad (webhook Kore, evento abc)',
    origen: 'kore',
    referenciaExterna: 'congelamiento:abc',
    usuarioId: null,
    usuarioNombre: null,
    createdAt: new Date('2026-12-21T10:00:00Z'),
    card: { telefono: '9512345678', nombre: 'Ana López' },
    ...overrides,
  };
}

beforeEach(() => {
  jest.clearAllMocks();
  LoyaltyCardAuditLog.findAll.mockResolvedValue([]);
  LoyaltyCardAuditLog.count.mockResolvedValue(0);
  LoyaltyPointsLedger.findAll.mockResolvedValue([]);
  LoyaltyPointsLedger.count.mockResolvedValue(0);
});

describe('listarAuditoriaCongelamientoKore', () => {
  test('combina ambas fuentes ordenadas por fecha descendente, cada item con su tipoEvento', async () => {
    LoyaltyCardAuditLog.findAll.mockResolvedValue([desactivacion()]);
    LoyaltyCardAuditLog.count.mockResolvedValue(1);
    LoyaltyPointsLedger.findAll.mockResolvedValue([cancelacion()]);
    LoyaltyPointsLedger.count.mockResolvedValue(1);

    const resultado = await listarAuditoriaCongelamientoKore();

    expect(resultado.total).toBe(2);
    expect(resultado.eventos).toEqual([
      expect.objectContaining({ tipoEvento: 'cancelacion_puntos', cardId: 'card-2' }),
      expect.objectContaining({ tipoEvento: 'desactivacion_tarjeta', cardId: 'card-1' }),
    ]);
  });

  test('consulta LoyaltyCardAuditLog filtrando por accion=webhook_kore_desactivacion', async () => {
    await listarAuditoriaCongelamientoKore();

    expect(LoyaltyCardAuditLog.findAll).toHaveBeenCalledWith(expect.objectContaining({
      where: { accion: 'webhook_kore_desactivacion' },
      order: [['fecha', 'DESC']],
    }));
  });

  test('consulta LoyaltyPointsLedger filtrando por origen=kore y referenciaExterna LIKE congelamiento:%', async () => {
    await listarAuditoriaCongelamientoKore();

    expect(LoyaltyPointsLedger.findAll).toHaveBeenCalledWith(expect.objectContaining({
      where: { origen: 'kore', referenciaExterna: { [Op.like]: 'congelamiento:%' } },
      order: [['createdAt', 'DESC']],
    }));
  });

  test('desde/hasta arman un rango en la columna de fecha propia de cada fuente', async () => {
    await listarAuditoriaCongelamientoKore({ desde: '2026-12-01', hasta: '2026-12-22' });

    const [{ where: whereDesactivaciones }] = LoyaltyCardAuditLog.findAll.mock.calls[0];
    const [{ where: whereCancelaciones }] = LoyaltyPointsLedger.findAll.mock.calls[0];
    expect(whereDesactivaciones.fecha[Op.gte]).toEqual(new Date('2026-12-01'));
    expect(whereDesactivaciones.fecha[Op.lte]).toEqual(new Date('2026-12-22'));
    expect(whereCancelaciones.createdAt[Op.gte]).toEqual(new Date('2026-12-01'));
    expect(whereCancelaciones.createdAt[Op.lte]).toEqual(new Date('2026-12-22'));
  });

  test('fecha inválida en "desde" → BadRequestError, nunca llega a la base', async () => {
    await expect(listarAuditoriaCongelamientoKore({ desde: 'no-es-una-fecha' })).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltyCardAuditLog.findAll).not.toHaveBeenCalled();
    expect(LoyaltyPointsLedger.findAll).not.toHaveBeenCalled();
  });

  test('pagina de verdad: pide offset+limit candidatos por fuente y corta en memoria', async () => {
    await listarAuditoriaCongelamientoKore({ limit: 10, offset: 20 });

    expect(LoyaltyCardAuditLog.findAll).toHaveBeenCalledWith(expect.objectContaining({ limit: 30 }));
    expect(LoyaltyPointsLedger.findAll).toHaveBeenCalledWith(expect.objectContaining({ limit: 30 }));
  });

  test('offset recorta correctamente la lista combinada ya ordenada', async () => {
    const d1 = desactivacion({ cardId: 'd1', fecha: new Date('2026-12-22T10:00:00Z') });
    const d2 = desactivacion({ cardId: 'd2', fecha: new Date('2026-12-20T10:00:00Z') });
    const c1 = cancelacion({ cardId: 'c1', createdAt: new Date('2026-12-21T10:00:00Z') });
    LoyaltyCardAuditLog.findAll.mockResolvedValue([d1, d2]);
    LoyaltyPointsLedger.findAll.mockResolvedValue([c1]);

    const resultado = await listarAuditoriaCongelamientoKore({ limit: 1, offset: 1 });

    expect(resultado.eventos).toEqual([expect.objectContaining({ cardId: 'c1' })]);
  });

  test('limit por encima del máximo (500) se recorta', async () => {
    await listarAuditoriaCongelamientoKore({ limit: 9999 });

    expect(LoyaltyCardAuditLog.findAll).toHaveBeenCalledWith(expect.objectContaining({ limit: 500 }));
    expect(LoyaltyPointsLedger.findAll).toHaveBeenCalledWith(expect.objectContaining({ limit: 500 }));
  });

  test('instancia real de Sequelize (columnas como getters del prototipo): se leen igual con .get({ plain: true })', async () => {
    class FilaFalsaSequelize {
      constructor(datos) { this._valores = datos; }
      get(opts) { return opts && opts.plain ? { ...this._valores } : this; }
    }
    for (const campo of ['cardId', 'usuarioId', 'usuarioNombre', 'cambios', 'fecha']) {
      Object.defineProperty(FilaFalsaSequelize.prototype, campo, {
        enumerable: true,
        get() { return this._valores[campo]; },
      });
    }
    const fila = new FilaFalsaSequelize(desactivacion());
    expect(Object.keys({ ...fila })).not.toContain('cardId');

    LoyaltyCardAuditLog.findAll.mockResolvedValue([fila]);

    const resultado = await listarAuditoriaCongelamientoKore();

    expect(resultado.eventos[0]).toEqual(expect.objectContaining({ tipoEvento: 'desactivacion_tarjeta', cardId: 'card-1' }));
  });

  // 2026-12-22, pedido explícito del usuario: la columna "Tarjeta" mostraba el UUID crudo —
  // ahora cada evento trae teléfono/nombre de la tarjeta asociada (join de solo lectura).
  describe('teléfono/nombreCliente (join con LoyaltyCard)', () => {
    test('cada evento incluye telefono y nombreCliente de la tarjeta asociada', async () => {
      LoyaltyCardAuditLog.findAll.mockResolvedValue([desactivacion()]);
      LoyaltyPointsLedger.findAll.mockResolvedValue([cancelacion()]);

      const { eventos } = await listarAuditoriaCongelamientoKore();

      expect(eventos).toEqual(expect.arrayContaining([
        expect.objectContaining({ cardId: 'card-1', telefono: '9511771923', nombreCliente: 'Juan Pérez' }),
        expect.objectContaining({ cardId: 'card-2', telefono: '9512345678', nombreCliente: 'Ana López' }),
      ]));
    });

    test('sin tarjeta asociada (no debería pasar, pero no se asume), telefono/nombreCliente quedan null', async () => {
      LoyaltyCardAuditLog.findAll.mockResolvedValue([desactivacion({ card: undefined })]);

      const { eventos } = await listarAuditoriaCongelamientoKore();

      expect(eventos[0]).toEqual(expect.objectContaining({ telefono: null, nombreCliente: null }));
    });

    test('sin `search`, el include de LoyaltyCard es LEFT JOIN (sin where, no required)', async () => {
      await listarAuditoriaCongelamientoKore();

      const [{ include }] = LoyaltyCardAuditLog.findAll.mock.calls[0];
      expect(include).toEqual([expect.objectContaining({ as: 'card', attributes: ['telefono', 'nombre'] })]);
      expect(include[0].where).toBeUndefined();
    });
  });

  // 2026-12-22, pedido explícito del usuario: buscador por teléfono/nombre del cliente.
  describe('search (buscador por teléfono/nombre, mismo criterio que loyalty-card.service.js#listar)', () => {
    test('arma un `where` de prefijo de teléfono O ILIKE nombre, sobre el include de LoyaltyCard', async () => {
      await listarAuditoriaCongelamientoKore({ search: '951' });

      const [{ include: includeDesact }] = LoyaltyCardAuditLog.findAll.mock.calls[0];
      const [{ include: includeCancel }] = LoyaltyPointsLedger.findAll.mock.calls[0];
      const whereEsperado = {
        [Op.or]: [
          { telefono: { [Op.like]: '951%' } },
          { nombre:   { [Op.iLike]: '%951%' } },
        ],
      };
      expect(includeDesact[0].where).toEqual(whereEsperado);
      expect(includeCancel[0].where).toEqual(whereEsperado);
    });

    test('también se aplica al `count` de ambas fuentes (el total tiene que reflejar el filtro)', async () => {
      await listarAuditoriaCongelamientoKore({ search: 'Juan' });

      const [{ include: includeDesact }] = LoyaltyCardAuditLog.count.mock.calls[0];
      const [{ include: includeCancel }] = LoyaltyPointsLedger.count.mock.calls[0];
      expect(includeDesact[0].where).toBeDefined();
      expect(includeCancel[0].where).toBeDefined();
    });

    test('sin search, no agrega `where` al include (LEFT JOIN de solo lectura)', async () => {
      await listarAuditoriaCongelamientoKore({});

      const [{ include }] = LoyaltyCardAuditLog.findAll.mock.calls[0];
      expect(include[0].where).toBeUndefined();
    });
  });
});
