'use strict';

/**
 * domains/ledger/loyalty-ledger.service.test.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad (PR2) — ledger transaccional (D4: lock de fila + CHECK
 * saldo_puntos >= 0 como respaldo). Mismo patrón de mocking que
 * `poliza.netpay-reporte.test.js` (jest.mock de shared/models/postgres con
 * objetos planos), extendido con un mock de `sequelize.transaction` que
 * invoca el callback con una transacción falsa — no hay Postgres real en CI
 * (ver tasks.md Phase 2, nota de mocking del prompt de apply).
 */

const { Transaction, Op } = require('sequelize');

jest.mock('../../../shared/models/postgres', () => ({
  LoyaltyCard:             { findByPk: jest.fn() },
  LoyaltyPointsLedger:     { create: jest.fn(), findAndCountAll: jest.fn(), findOne: jest.fn(), findAll: jest.fn() },
  LoyaltyTierHistory:      { findAll: jest.fn() },
  LoyaltyAdjustmentReason: { findByPk: jest.fn(), findOne: jest.fn() },
  CentroCosto:             { findByPk: jest.fn() },
}));
jest.mock('../../../config/database.postgres', () => ({
  // `query` (2026-12-03) — Pago de comisiones consume `nextval('pago_comisiones_folio_seq')` vía
  // sequelize.query dentro de la transacción (ver registrarPagoComisiones); el resto de este
  // archivo nunca llama a `query`, solo a `transaction`.
  sequelize: { transaction: jest.fn(), query: jest.fn() },
}));
// loyalty-config.service.js se mockea completo (no hay require circular real:
// config no importa nada de ledger, verificado en el código). `obtenerPorcentajeNivel`
// (2026-11-06) reemplazó a `globalConfigService.getValue('lealtad','PORCENTAJE_<NIVEL>')`
// como fuente del % de nivel — ya no se mockea global-config.service para esto.
jest.mock('../config/loyalty-config.service', () => ({
  obtenerPromocionVigente: jest.fn(),
  obtenerPorcentajeNivel: jest.fn(),
  // Pago de comisiones (2026-12-03) — "Elaboró"/"Autoriza" ya no vienen del cliente, se resuelven
  // acá (ver registrarPagoComisiones/generarComprobantePreview/generarComprobanteOficial).
  obtenerComprobanteComisionesConfig: jest.fn(),
  // Bonificación configurable de Pago de comisiones (2026-12-24) — Opción A/B de % efectivo+puntos.
  obtenerComisionBonificacionConfig: jest.fn(),
}));
// pdfkit arrastra fontkit, que distribuye un archivo ESM que Jest no puede parsear sin
// transformIgnorePatterns (confirmado empíricamente: cualquier test que ejecute el pdfkit real
// revienta con "Cannot use import statement outside a module", sin importar qué mock de fontkit
// se use — linebreak, otra dependencia transitiva de pdfkit, tiene el mismo problema). Se mockea
// el módulo completo (mismo criterio que centros-costo.service/erp-sync.service arriba) y se
// prueban los DATOS que se le pasan al renderer, no los bytes del PDF.
jest.mock('./pago-comisiones-comprobante.pdf', () => ({
  renderComprobantePagoComisiones: jest.fn().mockResolvedValue(Buffer.from('%PDF-FAKE')),
}));
// Serie-Folio (2026-10-21): registrarAcumulacion/registrarCanje ya no reciben
// centroCostoId directo — resuelven la serie contra este mapa (mismo que usa
// el generador de pólizas, reutilizado vía require, nunca copiado).
jest.mock('../../../banks/domains/centros-costo/centros-costo.service', () => ({
  resolveBySerieMap: jest.fn(),
}));
// Consulta real a Kore (2026-10-21): registrarAcumulacion ya no recibe
// montoVenta del body — lo resuelve consultando la CxC real por Serie-Folio.
jest.mock('../../../banks/domains/erp/erp-sync.service', () => ({
  sincronizarCuentasPendientes: jest.fn(),
}));
// Reimpresión de comprobante (2026-12-04) — auditoría de quién/cuándo + contador, ver
// loyalty-card-audit.service.js#registrarReimpresionComprobante.
jest.mock('../cards/loyalty-card-audit.service', () => ({
  registrarReimpresionComprobante: jest.fn(),
}));

const {
  LoyaltyCard, LoyaltyPointsLedger, LoyaltyTierHistory, LoyaltyAdjustmentReason, CentroCosto,
} = require('../../../shared/models/postgres');
const { sequelize } = require('../../../config/database.postgres');
const configService = require('../config/loyalty-config.service');
const centrosCostoService = require('../../../banks/domains/centros-costo/centros-costo.service');
const erpSyncService = require('../../../banks/domains/erp/erp-sync.service');
const cardAuditService = require('../cards/loyalty-card-audit.service');
const { renderComprobantePagoComisiones } = require('./pago-comisiones-comprobante.pdf');
const ledgerService = require('./loyalty-ledger.service');

/** Simula una instancia Sequelize mínima: estado mutable + `.update()`. */
function makeCard(overrides = {}) {
  const card = {
    id: 1,
    telefono: '5512345678',
    nivel: 'Plata',
    saldoPuntos: '0.00',
    activa: true,
    ...overrides,
  };
  card.update = jest.fn(async (changes) => {
    Object.assign(card, changes);
    return card;
  });
  return card;
}

function makeCentroCosto(overrides = {}) {
  return { id: 10, clave: 'D0', isActive: true, participaLealtad: true, permiteCanjeLealtad: true, ...overrides };
}

/** Respuesta cruda de Kore (/cuentas-pendientes) para UNA cuenta — ver el
 *  Mensaje/Data/cuentas que pegó el usuario; solo se usan subtotal/total. */
function makeCuentaKore(overrides = {}) {
  return {
    serieExterna: 'A0', folioExterno: '260605320', subtotal: 1000, impuesto: 160, total: 1160,
    ...overrides,
  };
}

const USER = { dbId: 99, nombre: 'Tester' };

beforeEach(() => {
  jest.clearAllMocks();
  // sequelize.transaction invoca el callback con una transacción falsa — basta
  // con un objeto distinto de undefined, nada lo inspecciona en estos mocks.
  sequelize.transaction.mockImplementation(async (cb) => cb({ fake: true }));
  LoyaltyPointsLedger.create.mockImplementation(async (data) => ({ ...data }));
  // Sin acreditación previa de Kore por default — mismo comportamiento que hoy
  // en todos los tests existentes que no mencionan el blindaje cruzado manual/kore.
  LoyaltyPointsLedger.findOne.mockResolvedValue(null);
  // Sin promo vigente por default — mismo comportamiento que hoy en todos los
  // tests existentes que no la mencionan explícitamente.
  configService.obtenerPromocionVigente.mockResolvedValue(null);
  // Serie "A0" → mismo centro de costo (id 10) que CentroCosto.findByPk
  // devuelve por default (makeCentroCosto) — todos los tests existentes de
  // registrarAcumulacion/registrarCanje siguen usando ese centro, ahora
  // resuelto desde una serie en vez de mandar centroCostoId directo.
  centrosCostoService.resolveBySerieMap.mockResolvedValue({ A0: { id: 10, clave: 'D0', sucursal: 'Matriz' } });
  // Kore encuentra la venta por default con subtotal 1000 (igual a los
  // montoVenta de siempre en estos tests) — los tests que necesitan un
  // subtotal distinto lo sobreescriben explícitamente.
  erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({ raw: [makeCuentaKore()] });
});

describe('registrarAcumulacion', () => {
  test('participaLealtad=false en el centro de costo → 422, no se escribe nada (nunca llega a consultar Kore)', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto({ participaLealtad: false }));
    const card = makeCard();
    LoyaltyCard.findByPk.mockResolvedValue(card);

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 422 });

    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
    expect(card.update).not.toHaveBeenCalled();
  });

  test('CentroCosto inactivo → 422', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto({ isActive: false }));

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 422 });
  });

  test('tarjeta inactiva → 422', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ activa: false }));

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 422 });

    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('falta configurar el % del nivel (D11) → 422, nunca usa 0%', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ nivel: 'Oro' }));
    configService.obtenerPorcentajeNivel.mockResolvedValue(null);

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 422 });

    expect(configService.obtenerPorcentajeNivel).toHaveBeenCalledWith('Oro');
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('acumula sobre el SUBTOTAL de Kore (no el total) y actualiza el saldo denormalizado', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ nivel: 'Plata', saldoPuntos: '0.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({
      raw: [makeCuentaKore({ subtotal: 1000, total: 1160 })],
    });

    const { movimiento, saldoPuntos } = await ledgerService.registrarAcumulacion(
      { cardId: 1, serieFolio: 'A0-260605320' }, USER,
    );

    expect(movimiento.tipo).toBe('ACUMULACION');
    expect(movimiento.puntos).toBe('50.00');
    expect(movimiento.porcentajeAplicado).toBe(5);
    expect(movimiento.nivelAplicado).toBe('Plata');
    expect(movimiento.saldoResultante).toBe('50.00');
    expect(saldoPuntos).toBe('50.00');
    expect(card.saldoPuntos).toBe('50.00');
    // El monto de venta auditado es el SUBTOTAL (base real del cálculo).
    expect(movimiento.montoVenta).toBe(1000);
    // El total (con impuesto) se guarda aparte, solo para auditoría.
    expect(movimiento.montoVentaTotal).toBe(1160);
    // montoBaseCalculo (2026-10-27): en el flujo manual nunca hay prorrateo, siempre coincide con montoVenta.
    expect(movimiento.montoBaseCalculo).toBe(1000);
  });

  test('el % aplicado queda congelado aunque la config cambie después (snapshot, no referencia viva)', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ nivel: 'Plata', saldoPuntos: '0.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);

    const primera = await ledgerService.registrarAcumulacion(
      { cardId: 1, serieFolio: 'A0-260605320' }, USER,
    );
    expect(primera.movimiento.porcentajeAplicado).toBe(5);

    // La configuración "cambia" — una acumulación nueva usa el valor nuevo,
    // pero la fila ya escrita (verificada arriba) nunca se recalcula.
    configService.obtenerPorcentajeNivel.mockResolvedValue(8);
    const segunda = await ledgerService.registrarAcumulacion(
      { cardId: 1, serieFolio: 'A0-260605320' }, USER,
    );
    expect(segunda.movimiento.porcentajeAplicado).toBe(8);
    expect(primera.movimiento.porcentajeAplicado).toBe(5);
  });

  test('Serie-Folio con formato inválido → 400, nunca resuelve centro de costo ni consulta Kore', async () => {
    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'folio-sin-serie' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(centrosCostoService.resolveBySerieMap).not.toHaveBeenCalled();
    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
    expect(CentroCosto.findByPk).not.toHaveBeenCalled();
  });

  test('serie del Serie-Folio no existe en ningún centro de costo → 400, nunca consulta Kore', async () => {
    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'Z9-123' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(CentroCosto.findByPk).not.toHaveBeenCalled();
    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
  });

  test('la serie se resuelve sin distinguir mayúsculas/minúsculas', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard());
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'a0-260605320' }, USER),
    ).resolves.toBeDefined();
    expect(CentroCosto.findByPk).toHaveBeenCalledWith(10);
  });

  test('consulta Kore con serieExterna/folioExterno y el rango de fecha derivado del folio (YYMM)', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard());
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);

    await ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER);

    // Folio "260605320" → año 2026, mes 06 (ver _rangoDesdeFollo).
    expect(erpSyncService.sincronizarCuentasPendientes).toHaveBeenCalledWith({
      serieExterna: 'A0',
      folioExterno: '260605320',
      fechaDesde: '2026-06-01T00:00:00Z',
      fechaHasta: '2026-06-30T23:59:59Z',
    });
  });

  test('si el rango normal no encuentra nada, reintenta con la ventana de spillover de fin de mes', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard());
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);
    erpSyncService.sincronizarCuentasPendientes
      .mockResolvedValueOnce({ raw: [] })
      .mockResolvedValueOnce({ raw: [makeCuentaKore()] });

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).resolves.toBeDefined();
    expect(erpSyncService.sincronizarCuentasPendientes).toHaveBeenCalledTimes(2);
  });

  test('Kore no encuentra la venta (ni en el mes normal ni en el spillover) → 400', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('Kore responde pero ninguna cuenta calza EXACTO con la serie/folio pedidos → 400 (nunca usa raw[0] a ciegas)', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({
      raw: [makeCuentaKore({ serieExterna: 'B0', folioExterno: '999999999' })],
    });

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
  });

  test('Kore falla (red/timeout) → 422, mensaje claro, nunca escribe nada', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    erpSyncService.sincronizarCuentasPendientes.mockRejectedValue(new Error('timeout'));

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 422 });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('la cuenta encontrada en Kore no tiene subtotal válido (<=0) → 422', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({
      raw: [makeCuentaKore({ subtotal: 0 })],
    });

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 422 });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('idempotencia: el mismo folio no puede generar puntos dos veces → 409, sin recalcular', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard());
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);
    const dupErr = new Error('duplicate');
    dupErr.name = 'SequelizeUniqueConstraintError';
    LoyaltyPointsLedger.create.mockRejectedValueOnce(dupErr);

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 409 });
  });

  test('blindaje cruzado: el folio ya fue acreditado por el webhook de Kore → 409, nunca consulta a Kore ni escribe', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyPointsLedger.findOne.mockResolvedValue({ id: 5, origen: 'kore', referenciaExterna: 'A0-260605320:ACUMULACION' });

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 409 });

    expect(LoyaltyPointsLedger.findOne).toHaveBeenCalledWith({
      where: { origen: 'kore', referenciaExterna: { [Op.like]: 'A0-260605320%' } },
    });
    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('el resultado da 0 puntos → 400', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard());
    configService.obtenerPorcentajeNivel.mockResolvedValue(0.01);
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({
      raw: [makeCuentaKore({ subtotal: 0.01, total: 0.01 })],
    });

    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
  });
});

describe('registrarAcumulacion con promoción vigente (2026-10-27: filas separadas nivel/promoción)', () => {
  test('sin promo vigente se comporta exactamente igual que hoy (regresión) — sin fila de promoción', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ nivel: 'Plata', saldoPuntos: '0.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);
    configService.obtenerPromocionVigente.mockResolvedValue(null);

    const { movimiento, movimientoPromocion } = await ledgerService.registrarAcumulacion(
      { cardId: 1, serieFolio: 'A0-260605320' }, USER,
    );

    expect(movimiento.porcentajeAplicado).toBe(5);
    expect(movimiento.puntos).toBe('50.00');
    expect(movimiento.promocionNombre).toBeNull();
    expect(movimiento.promocionPorcentaje).toBeNull();
    expect(movimientoPromocion).toBeNull();
  });

  test('con promo vigente genera DOS filas separadas en el ledger: una de nivel y otra de promoción', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ nivel: 'Plata', saldoPuntos: '0.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);
    configService.obtenerPromocionVigente.mockResolvedValue({ nombre: 'Buen Fin', porcentajeBono: '3' });

    const { movimiento, movimientoPromocion, saldoPuntos } = await ledgerService.registrarAcumulacion(
      { cardId: 1, serieFolio: 'A0-260605320' }, USER,
    );

    // Fila del nivel: % propio (NO combinado), sin datos de promoción.
    expect(movimiento.porcentajeAplicado).toBe(5);
    expect(movimiento.puntos).toBe('50.00');
    expect(movimiento.promocionNombre).toBeNull();
    expect(movimiento.referenciaExterna).toBe('A0-260605320');

    // Fila de la promoción: referenciaExterna con sufijo propio (no choca con la de nivel).
    expect(movimientoPromocion.porcentajeAplicado).toBe(3);
    expect(movimientoPromocion.puntos).toBe('30.00');
    expect(movimientoPromocion.promocionNombre).toBe('Buen Fin');
    expect(movimientoPromocion.promocionPorcentaje).toBe('3');
    expect(movimientoPromocion.nivelAplicado).toBeNull();
    expect(movimientoPromocion.referenciaExterna).toBe('A0-260605320:PROMOCION');

    // El saldo final ya refleja AMBOS movimientos (50 + 30).
    expect(saldoPuntos).toBe('80.00');
    expect(card.saldoPuntos).toBe('80.00');
  });

  test('el bono de promoción redondea a 0 centavos → no escribe fila de promoción', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ nivel: 'Plata', saldoPuntos: '0.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({
      raw: [makeCuentaKore({ subtotal: 1, total: 1 })],
    });
    configService.obtenerPromocionVigente.mockResolvedValue({ nombre: 'Micro Promo', porcentajeBono: '0.01' });

    const { movimiento, movimientoPromocion, saldoPuntos } = await ledgerService.registrarAcumulacion(
      { cardId: 1, serieFolio: 'A0-260605320' }, USER,
    );

    expect(movimiento.puntos).toBe('0.05');
    expect(movimientoPromocion).toBeNull();
    expect(saldoPuntos).toBe('0.05');
  });
});

describe('registrarCanje', () => {
  // Default global: makeCuentaKore() → subtotal 1000, total 1160 (beforeEach).

  test('permiteCanjeLealtad=false → 422, mientras la acumulación en esa misma serie sigue funcionando', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto({ permiteCanjeLealtad: false, participaLealtad: true }));

    await expect(
      ledgerService.registrarCanje({ cardId: 1, puntos: '10.00', serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 422 });

    // La misma sucursal, con participaLealtad true, sí deja acumular (flags independientes)
    const card = makeCard({ nivel: 'Plata', saldoPuntos: '0.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);
    configService.obtenerPorcentajeNivel.mockResolvedValue(5);
    await expect(
      ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER),
    ).resolves.toBeDefined();
  });

  test('Serie-Folio con serie que no existe en ningún centro de costo → 400, nunca consulta a Kore', async () => {
    await expect(
      ledgerService.registrarCanje({ cardId: 1, puntos: '10.00', serieFolio: 'Z9-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(CentroCosto.findByPk).not.toHaveBeenCalled();
    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
  });

  test('folio no encontrado en Kore → 400, no se inventa una venta', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({ raw: [] });

    await expect(
      ledgerService.registrarCanje({ cardId: 1, puntos: '10.00', serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('blindaje cruzado: la venta ya tiene un canje aplicado por Kore → 409, nunca consulta a Kore', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyPointsLedger.findOne.mockResolvedValue({ id: 9, origen: 'kore', referenciaExterna: 'A0-260605320:CANJE' });

    await expect(
      ledgerService.registrarCanje({ cardId: 1, puntos: '10.00', serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 409 });

    expect(LoyaltyPointsLedger.findOne).toHaveBeenCalledWith({
      where: { origen: 'kore', referenciaExterna: 'A0-260605320:CANJE' },
    });
    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('puntos a canjear superan el total de la venta en Kore → 400', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ saldoPuntos: '5000.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);
    // total de la venta (default) = 1160.00

    await expect(
      ledgerService.registrarCanje({ cardId: 1, puntos: '1200.00', serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('canje mayor al saldo disponible → 409, verificado DESPUÉS del lock de fila', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ saldoPuntos: '40.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);

    await expect(
      ledgerService.registrarCanje({ cardId: 1, puntos: '60.00', serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 409 });

    expect(LoyaltyCard.findByPk).toHaveBeenCalled();
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
    expect(card.saldoPuntos).toBe('40.00');
  });

  test('canje dentro del saldo y del total de la venta se registra con signo negativo, referenciaExterna y saldoResultante correctos', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ saldoPuntos: '100.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);

    const { movimiento, saldoPuntos } = await ledgerService.registrarCanje(
      { cardId: 1, puntos: '60.00', serieFolio: 'A0-260605320' }, USER,
    );

    expect(movimiento.tipo).toBe('CANJE');
    expect(movimiento.puntos).toBe('-60.00');
    expect(movimiento.saldoResultante).toBe('40.00');
    expect(movimiento.referenciaExterna).toBe('A0-260605320:CANJE');
    expect(saldoPuntos).toBe('40.00');
    expect(movimiento.centroCostoId).toBe(10);
  });

  test('idempotencia: reintentar el mismo folio → 409 por índice único, no se reintenta', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ saldoPuntos: '100.00' }));
    const dupErr = new Error('duplicate');
    dupErr.name = 'SequelizeUniqueConstraintError';
    LoyaltyPointsLedger.create.mockRejectedValueOnce(dupErr);

    await expect(
      ledgerService.registrarCanje({ cardId: 1, puntos: '10.00', serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 409 });
  });

  test('tarjeta inactiva → 422', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ activa: false, saldoPuntos: '100.00' }));

    await expect(
      ledgerService.registrarCanje({ cardId: 1, puntos: '10.00', serieFolio: 'A0-260605320' }, USER),
    ).rejects.toMatchObject({ statusCode: 422 });
  });

  test('la serie se resuelve sin distinguir mayúsculas/minúsculas', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ saldoPuntos: '100.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);

    await expect(
      ledgerService.registrarCanje({ cardId: 1, puntos: '10.00', serieFolio: 'a0-260605320' }, USER),
    ).resolves.toBeDefined();
    expect(CentroCosto.findByPk).toHaveBeenCalledWith(10);
  });
});

describe('registrarAjuste — motivo manual (puntosFijos: null)', () => {
  test('falta justificacion → 400', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 3, nombre: 'correccion', activo: true, puntosFijos: null });

    await expect(
      ledgerService.registrarAjuste({ cardId: 1, puntos: '20.00', reasonId: 3, justificacion: '  ' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
  });

  test('puntos del body en 0 → 400, no escribe nada', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 3, nombre: 'correccion', activo: true, puntosFijos: null });

    await expect(
      ledgerService.registrarAjuste({ cardId: 1, puntos: '0', reasonId: 3, justificacion: 'ajuste sin monto' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  test('ajuste positivo manual actualiza el saldo', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 1, nombre: 'bono', activo: true, puntosFijos: null });
    const card = makeCard({ saldoPuntos: '10.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);

    const { movimiento, saldoPuntos } = await ledgerService.registrarAjuste(
      { cardId: 1, puntos: '20.00', reasonId: 1, justificacion: 'bono de cumpleaños' }, USER,
    );

    expect(movimiento.tipo).toBe('AJUSTE');
    expect(movimiento.puntos).toBe('20.00');
    expect(saldoPuntos).toBe('30.00');
  });

  test('ajuste negativo manual (ya no hay signoPermitido que lo restrinja)', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 3, nombre: 'correccion', activo: true, puntosFijos: null });
    const card = makeCard({ saldoPuntos: '30.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);

    const { movimiento, saldoPuntos } = await ledgerService.registrarAjuste(
      { cardId: 1, puntos: '-20.00', reasonId: 3, justificacion: 'corrección de prueba' }, USER,
    );

    expect(movimiento.puntos).toBe('-20.00');
    expect(saldoPuntos).toBe('10.00');
  });

  test('motivo inactivo → 400', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 4, nombre: 'viejo', activo: false, puntosFijos: null });

    await expect(
      ledgerService.registrarAjuste({ cardId: 1, puntos: '20.00', reasonId: 4, justificacion: 'motivo inactivo' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
  });

  test('el ajuste no puede dejar el saldo en negativo', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 3, nombre: 'correccion', activo: true, puntosFijos: null });
    const card = makeCard({ saldoPuntos: '10.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);

    await expect(
      ledgerService.registrarAjuste({ cardId: 1, puntos: '-20.00', reasonId: 3, justificacion: 'corrección de saldo' }, USER),
    ).rejects.toMatchObject({ statusCode: 409 });

    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });
});

describe('registrarAjuste — motivo con puntosFijos (rediseño 2026-10-23)', () => {
  test('ignora "puntos" del body y aplica EXACTAMENTE el valor fijo positivo (ej. "Bono" = 100)', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 10, nombre: 'Bono', activo: true, puntosFijos: 100 });
    const card = makeCard({ saldoPuntos: '0.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);

    const { movimiento, saldoPuntos } = await ledgerService.registrarAjuste(
      { cardId: 1, puntos: '999.00', reasonId: 10, justificacion: 'bono de bienvenida' }, USER,
    );

    expect(movimiento.puntos).toBe('100.00');
    expect(saldoPuntos).toBe('100.00');
  });

  test('aplica EXACTAMENTE el valor fijo negativo (ej. "Comisión por mora" = -200)', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 11, nombre: 'Comisión por mora', activo: true, puntosFijos: -200 });
    const card = makeCard({ saldoPuntos: '500.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);

    const { movimiento, saldoPuntos } = await ledgerService.registrarAjuste(
      { cardId: 1, reasonId: 11, justificacion: 'mora de octubre' }, USER,
    );

    expect(movimiento.puntos).toBe('-200.00');
    expect(saldoPuntos).toBe('300.00');
  });

  test('un puntosFijos negativo que deja el saldo en negativo → 409, no escribe nada', async () => {
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 11, nombre: 'Comisión por mora', activo: true, puntosFijos: -200 });
    const card = makeCard({ saldoPuntos: '10.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);

    await expect(
      ledgerService.registrarAjuste({ cardId: 1, reasonId: 11, justificacion: 'mora de octubre' }, USER),
    ).rejects.toMatchObject({ statusCode: 409 });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });
});

describe('saldoResultante encadenado', () => {
  test('una cadena de movimientos mantiene saldoResultante = suma acumulada', async () => {
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    const card = makeCard({ nivel: 'Plata', saldoPuntos: '0.00' });
    LoyaltyCard.findByPk.mockResolvedValue(card);
    configService.obtenerPorcentajeNivel.mockResolvedValue(10);
    LoyaltyAdjustmentReason.findByPk.mockResolvedValue({ id: 1, nombre: 'bono', activo: true, puntosFijos: null });
    // Subtotal 100 × 10% = 10 puntos, para que la cadena coincida con los
    // valores de siempre (antes montoVenta='100.00' venía directo del body).
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({ raw: [makeCuentaKore({ subtotal: 100, total: 116 })] });

    const r1 = await ledgerService.registrarAcumulacion({ cardId: 1, serieFolio: 'A0-260605320' }, USER);
    expect(r1.movimiento.saldoResultante).toBe('10.00');

    const r2 = await ledgerService.registrarAjuste({ cardId: 1, puntos: '5.00', reasonId: 1, justificacion: 'bono extra' }, USER);
    expect(r2.movimiento.saldoResultante).toBe('15.00');

    const r3 = await ledgerService.registrarCanje({ cardId: 1, puntos: '15.00', serieFolio: 'A0-260605320' }, USER);
    expect(r3.movimiento.saldoResultante).toBe('0.00');
  });
});

describe('listarMovimientos / listarNiveles', () => {
  test('listarMovimientos pagina y ordena por fecha descendente', async () => {
    LoyaltyPointsLedger.findAndCountAll.mockResolvedValue({ count: 2, rows: [{ id: 2 }, { id: 1 }] });
    const result = await ledgerService.listarMovimientos(1, { page: 1, limit: 50 });
    expect(result.total).toBe(2);
    expect(result.movimientos).toHaveLength(2);
  });

  // saldoAnterior/saldoActual (2026-11-03, pedido explícito del usuario): CALCULADOS a partir de
  // saldoResultante - puntos, nunca persistidos. saldoActual es un alias explícito de
  // saldoResultante (se conserva también, por compatibilidad con cualquier consumidor existente).
  test('agrega saldoAnterior (saldoResultante - puntos) y saldoActual (alias de saldoResultante)', async () => {
    LoyaltyPointsLedger.findAndCountAll.mockResolvedValue({
      count: 1,
      rows: [{ id: 1, tipo: 'ACUMULACION', puntos: '15.00', saldoResultante: '115.00' }],
    });

    const result = await ledgerService.listarMovimientos(1, { page: 1, limit: 50 });

    expect(result.movimientos[0]).toMatchObject({
      saldoResultante: '115.00', saldoActual: '115.00', saldoAnterior: '100.00',
    });
  });

  test('fila con datos incompletos (mock mínimo) nunca revienta — saldoAnterior queda null', async () => {
    LoyaltyPointsLedger.findAndCountAll.mockResolvedValue({ count: 1, rows: [{ id: 1 }] });

    const result = await ledgerService.listarMovimientos(1, { page: 1, limit: 50 });

    expect(result.movimientos[0].saldoAnterior).toBeNull();
  });

  // Bug real corregido (2026-12-04, reportado por el usuario): el detalle de COMISION_EFECTIVO no
  // mostraba los puntos del 2% (viven en la fila hermana :COMISION_PUNTOS, nunca en esta).
  test('COMISION_EFECTIVO trae puntosComisionAbonados de su fila hermana :COMISION_PUNTOS', async () => {
    LoyaltyPointsLedger.findAndCountAll.mockResolvedValue({
      count: 1,
      rows: [{
        id: 5, tipo: 'COMISION_EFECTIVO', puntos: '0.00', saldoResultante: '100.00', referenciaExterna: 'A0-260605320:COMISION_EFECTIVO',
      }],
    });
    LoyaltyPointsLedger.findAll.mockResolvedValue([
      { referenciaExterna: 'A0-260605320:COMISION_PUNTOS', puntos: '15.00' },
    ]);

    const result = await ledgerService.listarMovimientos(1, { page: 1, limit: 50 });

    expect(result.movimientos[0].puntosComisionAbonados).toBe('15.00');
    expect(LoyaltyPointsLedger.findAll).toHaveBeenCalledWith(expect.objectContaining({
      where: expect.objectContaining({ cardId: 1, tipo: 'AJUSTE' }),
    }));
  });

  test('COMISION_EFECTIVO sin hermana (2% redondeó a $0 y se omitió) cae a puntosComisionAbonados=0', async () => {
    LoyaltyPointsLedger.findAndCountAll.mockResolvedValue({
      count: 1,
      rows: [{
        id: 5, tipo: 'COMISION_EFECTIVO', puntos: '0.00', saldoResultante: '100.00', referenciaExterna: 'A0-260605320:COMISION_EFECTIVO',
      }],
    });
    LoyaltyPointsLedger.findAll.mockResolvedValue([]);

    const result = await ledgerService.listarMovimientos(1, { page: 1, limit: 50 });

    expect(result.movimientos[0].puntosComisionAbonados).toBe(0);
  });

  test('sin ninguna fila COMISION_EFECTIVO en el lote, nunca pega el query de hermanas (no N+1 por gusto)', async () => {
    LoyaltyPointsLedger.findAndCountAll.mockResolvedValue({
      count: 1,
      rows: [{
        id: 1, tipo: 'ACUMULACION', puntos: '15.00', saldoResultante: '115.00',
      }],
    });

    await ledgerService.listarMovimientos(1, { page: 1, limit: 50 });

    expect(LoyaltyPointsLedger.findAll).not.toHaveBeenCalled();
  });

  test('listarNiveles delega en LoyaltyTierHistory', async () => {
    LoyaltyTierHistory.findAll.mockResolvedValue([{ id: 1 }]);
    const result = await ledgerService.listarNiveles(1);
    expect(result).toHaveLength(1);
    expect(LoyaltyTierHistory.findAll).toHaveBeenCalledWith(expect.objectContaining({ where: { cardId: 1 } }));
  });
});

describe('listarMovimientosPublicos — historial para la consulta pública (2026-11-03)', () => {
  test('recorta el payload a fecha/tipoLabel/puntos/saldoAnterior/saldoActual, nunca reasonId/usuarioId/justificacion', async () => {
    LoyaltyPointsLedger.findAll.mockResolvedValue([
      { id: 1, tipo: 'CANJE', puntos: '-10.00', saldoResultante: '90.00', createdAt: '2026-11-01T00:00:00Z', reasonId: 5, usuarioId: 'u1', justificacion: 'x' },
    ]);

    const result = await ledgerService.listarMovimientosPublicos(1);

    expect(result).toEqual([
      { fecha: '2026-11-01T00:00:00Z', tipoLabel: 'Canje', puntos: '-10.00', saldoAnterior: '100.00', saldoActual: '90.00' },
    ]);
    expect(LoyaltyPointsLedger.findAll).toHaveBeenCalledWith(expect.objectContaining({ where: { cardId: 1 }, limit: 20 }));
  });

  test('AJUSTE con reason categoria=bonificacion → tipoLabel "Bonificación"', async () => {
    LoyaltyPointsLedger.findAll.mockResolvedValue([
      { id: 1, tipo: 'AJUSTE', puntos: '100.00', saldoResultante: '100.00', createdAt: '2026-11-01', reason: { categoria: 'bonificacion' } },
    ]);

    const result = await ledgerService.listarMovimientosPublicos(1);

    expect(result[0].tipoLabel).toBe('Bonificación');
  });

  test('AJUSTE con reason categoria=ajuste (o sin reason resuelto) → tipoLabel "Ajuste"', async () => {
    LoyaltyPointsLedger.findAll.mockResolvedValue([
      { id: 1, tipo: 'AJUSTE', puntos: '-5.00', saldoResultante: '95.00', createdAt: '2026-11-01', reason: { categoria: 'ajuste' } },
      { id: 2, tipo: 'AJUSTE', puntos: '-5.00', saldoResultante: '90.00', createdAt: '2026-11-02', reason: null },
    ]);

    const result = await ledgerService.listarMovimientosPublicos(1);

    expect(result[0].tipoLabel).toBe('Ajuste');
    expect(result[1].tipoLabel).toBe('Ajuste');
  });

  test('respeta un limit custom', async () => {
    LoyaltyPointsLedger.findAll.mockResolvedValue([]);
    await ledgerService.listarMovimientosPublicos(1, { limit: 5 });
    expect(LoyaltyPointsLedger.findAll).toHaveBeenCalledWith(expect.objectContaining({ limit: 5 }));
  });
});

describe('listarMovimientosGlobal — reporte "Movimientos" (2026-10-29)', () => {
  beforeEach(() => {
    LoyaltyPointsLedger.findAll.mockResolvedValue([{ id: 1 }]);
  });

  test('sin filtros: where vacío, include de card/reason/centroCosto, order createdAt DESC', async () => {
    const resultado = await ledgerService.listarMovimientosGlobal();

    expect(LoyaltyPointsLedger.findAll).toHaveBeenCalledWith({
      where: {},
      include: [
        { model: LoyaltyCard, as: 'card', attributes: ['telefono', 'nombre'] },
        { model: LoyaltyAdjustmentReason, as: 'reason', attributes: ['nombre', 'categoria'] },
        { model: CentroCosto, as: 'centroCosto', attributes: [['sucursal', 'nombre'], 'serieFacturacion'] },
      ],
      order: [['createdAt', 'DESC'], ['id', 'ASC']],
    });
    expect(resultado).toEqual([{ id: 1 }]);
  });

  test('sin paginación: nunca manda limit/offset a findAll', async () => {
    await ledgerService.listarMovimientosGlobal({});

    const args = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(args).not.toHaveProperty('limit');
    expect(args).not.toHaveProperty('offset');
  });

  test('fechaInicio/fechaFin acotan createdAt (Op.gte/Op.lte), fin de día inclusivo', async () => {
    await ledgerService.listarMovimientosGlobal({ fechaInicio: '2026-10-01', fechaFin: '2026-10-29' });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.createdAt[Op.gte]).toEqual(new Date('2026-10-01'));
    expect(where.createdAt[Op.lte]).toEqual(new Date('2026-10-29T23:59:59.999Z'));
  });

  test('tipo comma-separated → Op.in con los valores del enum', async () => {
    await ledgerService.listarMovimientosGlobal({ tipo: 'ACUMULACION,CANJE' });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.tipo[Op.in]).toEqual(['ACUMULACION', 'CANJE']);
  });

  test('un solo tipo sin coma también resuelve a Op.in', async () => {
    await ledgerService.listarMovimientosGlobal({ tipo: 'AJUSTE' });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.tipo[Op.in]).toEqual(['AJUSTE']);
  });

  test('nivelAplicado filtra directo', async () => {
    await ledgerService.listarMovimientosGlobal({ nivelAplicado: 'Oro' });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.nivelAplicado).toBe('Oro');
  });

  test('origen filtra la columna PROPIA del ledger (manual|migracion|kore), no el origen derivado de cards', async () => {
    await ledgerService.listarMovimientosGlobal({ origen: 'kore' });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.origen).toBe('kore');
  });

  test('reasonId filtra directo', async () => {
    await ledgerService.listarMovimientosGlobal({ reasonId: 7 });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.reasonId).toBe(7);
  });

  // "Movimientos por centro" mejorado (2026-12-29) — antes este endpoint siempre traía TODOS los
  // centros; un gerente de sucursal que selecciona su propio centro no debe bajarse el ledger
  // completo de la empresa.
  test('centroCostoId filtra directo (reporte "Movimientos por centro" con un centro específico)', async () => {
    await ledgerService.listarMovimientosGlobal({ centroCostoId: 3 });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.centroCostoId).toBe(3);
  });

  test('centroCostoId ausente ("Todos"): no agrega la llave al where', async () => {
    await ledgerService.listarMovimientosGlobal({});

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.centroCostoId).toBeUndefined();
  });

  test('include de reason trae también categoria (para separar Bonos de Cargos en el reporte)', async () => {
    await ledgerService.listarMovimientosGlobal({});

    const { include } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    const reasonInclude = include.find((i) => i.as === 'reason');
    expect(reasonInclude.attributes).toEqual(['nombre', 'categoria']);
  });

  test('usuarioNombre usa Op.iLike de substring (mismo criterio que search de cards)', async () => {
    await ledgerService.listarMovimientosGlobal({ usuarioNombre: 'Ana' });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.usuarioNombre[Op.iLike]).toBe('%Ana%');
  });

  test('puntosMin/puntosMax acotan la columna puntos con signo (Op.gte/Op.lte)', async () => {
    await ledgerService.listarMovimientosGlobal({ puntosMin: -50, puntosMax: 100 });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.puntos[Op.gte]).toBe(-50);
    expect(where.puntos[Op.lte]).toBe(100);
  });

  test('solo puntosMin, sin puntosMax → solo agrega Op.gte', async () => {
    await ledgerService.listarMovimientosGlobal({ puntosMin: 10 });

    const { where } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    expect(where.puntos[Op.gte]).toBe(10);
    expect(where.puntos[Op.lte]).toBeUndefined();
  });

  // Filtro "Teléfono/tarjeta" (2026-11-20) — filtra por el CLIENTE, distinto de `usuarioNombre`
  // (operador/staff). Mismo criterio que la búsqueda de tarjetas (Op.like de prefijo).
  test('telefono filtra el include de card con Op.like de prefijo (mismo criterio que search de cards)', async () => {
    await ledgerService.listarMovimientosGlobal({ telefono: '555' });

    const { include } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    const cardInclude = include.find((inc) => inc.as === 'card');
    expect(cardInclude.where).toEqual({ telefono: { [Op.like]: '555%' } });
  });

  test('sin telefono: el include de card no lleva where (no cambia a required:true por default)', async () => {
    await ledgerService.listarMovimientosGlobal({});

    const { include } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    const cardInclude = include.find((inc) => inc.as === 'card');
    expect(cardInclude.where).toBeUndefined();
  });

  // Fix 2026-11-20: un telefono solo-espacios es truthy ANTES de recortar — sin trim-primero, esto
  // forzaba un where con LIKE '%' (no filtra nada) pero SÍ dejaba el include en required:true,
  // exactamente la regresión que el test de arriba ("sin telefono") existe para evitar.
  test('telefono solo espacios: el include de card no lleva where (mismo criterio que sin telefono)', async () => {
    await ledgerService.listarMovimientosGlobal({ telefono: '   ' });

    const { include } = LoyaltyPointsLedger.findAll.mock.calls[0][0];
    const cardInclude = include.find((inc) => inc.as === 'card');
    expect(cardInclude.where).toBeUndefined();
  });

  // Bug real corregido (2026-12-04, reportado por el usuario): el Excel de "Movimientos" mostraba
  // puntos:0 en toda fila COMISION_EFECTIVO sin rastro del 2% de su hermana :COMISION_PUNTOS —
  // mismo bug ya corregido en listarMovimientos, nunca aplicado acá. El lote puede traer filas de
  // más de una tarjeta, así que la hermana se resuelve por (origen, referenciaExterna), no por cardId.
  test('COMISION_EFECTIVO trae puntosComisionAbonados de su hermana, resuelta sin cardId', async () => {
    LoyaltyPointsLedger.findAll
      .mockResolvedValueOnce([
        { id: 9, tipo: 'COMISION_EFECTIVO', puntos: '0.00', referenciaExterna: 'A0-260605320:COMISION_EFECTIVO' },
      ])
      .mockResolvedValueOnce([
        { referenciaExterna: 'A0-260605320:COMISION_PUNTOS', puntos: '15.00' },
      ]);

    const resultado = await ledgerService.listarMovimientosGlobal();

    expect(resultado[0].puntosComisionAbonados).toBe('15.00');
    const { where } = LoyaltyPointsLedger.findAll.mock.calls[1][0];
    expect(where).toEqual({
      origen: 'manual',
      tipo: 'AJUSTE',
      referenciaExterna: { [Op.in]: ['A0-260605320:COMISION_PUNTOS'] },
    });
  });

  test('COMISION_EFECTIVO sin hermana (2% redondeó a $0 y se omitió) cae a puntosComisionAbonados=0', async () => {
    LoyaltyPointsLedger.findAll
      .mockResolvedValueOnce([
        { id: 9, tipo: 'COMISION_EFECTIVO', puntos: '0.00', referenciaExterna: 'A0-260605320:COMISION_EFECTIVO' },
      ])
      .mockResolvedValueOnce([]);

    const resultado = await ledgerService.listarMovimientosGlobal();

    expect(resultado[0].puntosComisionAbonados).toBe(0);
  });

  test('sin ninguna fila COMISION_EFECTIVO en el lote, nunca pega el query de hermanas (no N+1 por gusto)', async () => {
    LoyaltyPointsLedger.findAll.mockResolvedValueOnce([{ id: 1, tipo: 'ACUMULACION' }]);

    await ledgerService.listarMovimientosGlobal();

    expect(LoyaltyPointsLedger.findAll).toHaveBeenCalledTimes(1);
  });
});

// Transaction.LOCK.UPDATE se usa en el servicio real — este `require` solo
// confirma que la librería expone la constante que el servicio consumirá.
test('Transaction.LOCK.UPDATE existe en la librería real de Sequelize', () => {
  expect(Transaction.LOCK.UPDATE).toBeDefined();
});

// ── Pago de comisiones (2026-12-03) ───────────────────────────────────────────────────────────
// Tres ajustes sobre lo ya implementado (pedido explícito del usuario): folio propio arrancando
// en 0001 (secuencia Postgres dedicada), "Elaboró"/"Autoriza" resueltos 100% server-side desde
// Configuración de Tuberos (ya no aceptados del cliente), y estos tests. Se prioriza lo que mueve
// dinero/folios real — no cobertura exhaustiva de UI (ver directiva).

function setupComisionesMocks() {
  centrosCostoService.resolveBySerieMap.mockResolvedValue({ A0: { id: 10, clave: 'D0', sucursal: 'Matriz' } });
  CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
  erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({ raw: [makeCuentaKore({ subtotal: 1000, total: 1160 })] });
  LoyaltyAdjustmentReason.findOne.mockResolvedValue({ id: 5, activo: true });
  configService.obtenerComprobanteComisionesConfig.mockResolvedValue({
    rfc: 'XAXX010101000', telefono: '5555555555', fax: '', correo: '',
    elabora: 'Ana Admin', autoriza: 'Carlos Jefe',
  });
  // Opción A = los % históricos (8% efectivo / 2% puntos), Opción B = 4%/1% (2026-12-24).
  configService.obtenerComisionBonificacionConfig.mockResolvedValue({
    opcionAEfectivo: 8, opcionAPuntos: 2, opcionBEfectivo: 4, opcionBPuntos: 1,
  });
  // Por defecto, Kore nunca acreditó puntos sobre este folio (nada que retirar al liquidar) —
  // los tests que sí lo necesitan sobreescriben esto explícitamente.
  LoyaltyPointsLedger.findAll.mockResolvedValue([]);
  // `nextval()` simulado: cada llamada a sequelize.query devuelve un folio consecutivo nuevo,
  // igual que la secuencia real `pago_comisiones_folio_seq` (arranca en 1, nunca se repite).
  let folioCounter = 0;
  sequelize.query.mockImplementation(async () => {
    folioCounter += 1;
    return [[{ folio: folioCounter }]];
  });
}

const PAGO_COMISIONES_PAYLOAD = {
  cardId: 1,
  serieFolio: 'A0-260605320',
  opcionBonificacion: 'A',
  justificacionEfectivo: 'Pago autorizado por el gerente de sucursal',
  agente: 'Juan Pérez',
  recibe: 'Cliente de prueba',
};

describe('previewPagoComisiones', () => {
  beforeEach(() => setupComisionesMocks());

  test('calcula 2%/8% sobre el SUBTOTAL de Kore sin escribir nada ni tocar el folio', async () => {
    const preview = await ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'A' });

    expect(preview.subtotal).toBe(1000);
    // fromCents() devuelve string formateado (DECIMAL-like), no number — mismo criterio que el
    // resto del ledger (ACUMULACION ya hace esto, ver movimiento.puntos arriba en este archivo).
    expect(preview.bonificacionPuntos).toBe('20.00'); // 2% de 1000
    expect(preview.efectivo).toBe('80.00'); // 8% de 1000
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
    expect(sequelize.query).not.toHaveBeenCalled();
  });

  test('llamarlo dos veces nunca mueve el folio real de la secuencia (sequelize.query jamás se invoca)', async () => {
    await ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'A' });
    await ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'A' });

    expect(sequelize.query).not.toHaveBeenCalled();
  });

  test('folio ya con una comisión pagada → 409 (ConflictError), nunca consulta Kore', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValueOnce({ id: 1 }); // blindaje "ya tiene comisión" → sí existe

    await expect(
      ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'A' }),
    ).rejects.toMatchObject({ statusCode: 409 });
    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
  });

  test('opcionBonificacion inválido → 400, nunca consulta nada', async () => {
    await expect(
      ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'C' }),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
  });

  test('Opción B usa 4% efectivo / 1% puntos (configurable)', async () => {
    const preview = await ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'B' });

    expect(preview.bonificacionPuntos).toBe('10.00'); // 1% de 1000
    expect(preview.efectivo).toBe('40.00'); // 4% de 1000
  });

  // Bug real corregido (2026-12-28): el PDF del comprobante mostraba "8%"/"2%" hardcodeado sin
  // importar la opción elegida -- el preview debe devolver también el % crudo, no solo el monto ya
  // calculado, para que generarComprobantePreview pueda pasárselo al PDF.
  test('devuelve también el % crudo de cada opción (no solo los montos ya calculados), para el PDF', async () => {
    const previewA = await ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'A' });
    expect(previewA.porcentajeEfectivo).toBe(8);
    expect(previewA.porcentajePuntos).toBe(2);

    const previewB = await ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'B' });
    expect(previewB.porcentajeEfectivo).toBe(4);
    expect(previewB.porcentajePuntos).toBe(1);
  });

  test('CxC con saldo pendiente en Kore → 422, no se puede pagar la comisión', async () => {
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({
      raw: [makeCuentaKore({ subtotal: 1000, total: 1160, saldoActual: 160 })],
    });

    await expect(
      ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'A' }),
    ).rejects.toMatchObject({ statusCode: 422 });
  });

  test('CxC con saldo en $0 (dentro de tolerancia de centavos) permite continuar', async () => {
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({
      raw: [makeCuentaKore({ subtotal: 1000, total: 1160, saldoActual: 0.001 })],
    });

    await expect(
      ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'A' }),
    ).resolves.toBeDefined();
  });

  test('informa puntosARetirar si Kore ya acreditó puntos sobre esta venta', async () => {
    LoyaltyPointsLedger.findAll.mockResolvedValue([
      { cardId: 1, puntos: '15.00', referenciaExterna: 'A0-260605320:ACUMULACION' },
    ]);

    const preview = await ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'A' });

    expect(preview.puntosARetirar).toBe('15.00');
  });

  test('puntosARetirar es null si Kore nunca acreditó nada sobre esta venta', async () => {
    const preview = await ledgerService.previewPagoComisiones({ serieFolio: 'A0-260605320', opcionBonificacion: 'A' });

    expect(preview.puntosARetirar).toBeNull();
  });
});

describe('registrarPagoComisiones', () => {
  beforeEach(() => {
    setupComisionesMocks();
    LoyaltyCard.findByPk.mockResolvedValue(makeCard());
  });

  test('happy path: AJUSTE 2% + COMISION_EFECTIVO 8%, folio inicia en 1, elabora/autoriza salen de Configuración de Tuberos', async () => {
    const result = await ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER);

    expect(result.movimientoPuntos.tipo).toBe('AJUSTE');
    expect(result.movimientoPuntos.puntos).toBe('20.00'); // 2% de 1000
    expect(result.movimientoEfectivo.tipo).toBe('COMISION_EFECTIVO');
    expect(result.movimientoEfectivo.montoAsociado).toBe('80.00'); // 8% de 1000
    // El primer folio pedido en todo el test run es 1 — ver setupComisionesMocks.
    expect(result.movimientoEfectivo.folioComprobante).toBe(1);
    expect(result.movimientoEfectivo.elabora).toBe('Ana Admin');
    expect(result.movimientoEfectivo.autoriza).toBe('Carlos Jefe');
  });

  test('el folio es estrictamente creciente entre llamadas sucesivas (nunca se repite, nunca baja)', async () => {
    // Mismo Serie-Folio en las 3 llamadas a propósito: el mock de LoyaltyPointsLedger.findOne no
    // persiste estado real (siempre null, ver setupComisionesMocks → beforeEach de arriba), así
    // que el blindaje de idempotencia nunca se dispara acá — lo único bajo prueba es que CADA
    // llamada pide un folio nuevo a la secuencia (nextval simulado) y que crece estrictamente.
    const primera = await ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER);
    const segunda = await ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER);
    const tercera = await ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER);

    expect(primera.movimientoEfectivo.folioComprobante).toBe(1);
    expect(segunda.movimientoEfectivo.folioComprobante).toBe(2);
    expect(tercera.movimientoEfectivo.folioComprobante).toBe(3);
  });

  test('"Elaboró"/"Autoriza" NUNCA se aceptan del body, aunque el caller los mande', async () => {
    const result = await ledgerService.registrarPagoComisiones({
      ...PAGO_COMISIONES_PAYLOAD, elabora: 'Intento desde el cliente', autoriza: 'Otro intento',
    }, USER);

    expect(result.movimientoEfectivo.elabora).toBe('Ana Admin'); // viene de config, no del body
    expect(result.movimientoEfectivo.autoriza).toBe('Carlos Jefe');
  });

  test('justificación del pago en efectivo < 5 caracteres → 400, nunca consulta Kore ni toca el folio', async () => {
    await expect(
      ledgerService.registrarPagoComisiones({ ...PAGO_COMISIONES_PAYLOAD, justificacionEfectivo: 'no' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });

    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
    expect(sequelize.query).not.toHaveBeenCalled();
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  // `agente` es opcional a nivel de servicio por diseño (la UI sí lo exige antes de confirmar,
  // ver pago-comisiones-modal.component.ts#confirmar) — este test documenta ese comportamiento
  // real, no lo que un lector apresurado asumiría del nombre del campo.
  test('agente vacío NO rechaza el registro a nivel de servicio (la obligatoriedad vive en el modal)', async () => {
    await expect(
      ledgerService.registrarPagoComisiones({ ...PAGO_COMISIONES_PAYLOAD, agente: '' }, USER),
    ).resolves.toBeDefined();
  });

  test('folio duplicado (venta con comisión ya pagada) → 409, no se escribe nada ni se consume el folio', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValueOnce({ id: 1 }); // blindaje "ya tiene comisión"

    await expect(
      ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER),
    ).rejects.toMatchObject({ statusCode: 409 });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
    expect(sequelize.query).not.toHaveBeenCalled();
  });

  // 2026-12-24 — revisión review-reliability: el catch de SequelizeUniqueConstraintError de este
  // método específico nunca se había ejercitado (solo ACUMULACION/CANJE lo tenían cubierto) — este
  // es el camino real de una doble-petición concurrente que pasa el pre-check (findOne) antes de
  // que ninguna de las dos haya hecho commit.
  test('índice único choca pese al pre-check (doble-petición concurrente) → 409, mismo mensaje que el pre-check', async () => {
    const dupErr = new Error('duplicate');
    dupErr.name = 'SequelizeUniqueConstraintError';
    LoyaltyPointsLedger.create.mockRejectedValueOnce(dupErr);

    await expect(
      ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER),
    ).rejects.toMatchObject({ statusCode: 409, message: expect.stringContaining('Ya se pagó una comisión') });
  });

  test('opcionBonificacion inválido → 400, nunca consulta Kore ni toca el folio', async () => {
    await expect(
      ledgerService.registrarPagoComisiones({ ...PAGO_COMISIONES_PAYLOAD, opcionBonificacion: 'Z' }, USER),
    ).rejects.toMatchObject({ statusCode: 400 });
    expect(erpSyncService.sincronizarCuentasPendientes).not.toHaveBeenCalled();
    expect(sequelize.query).not.toHaveBeenCalled();
  });

  test('Opción B registra 4% efectivo / 1% puntos', async () => {
    const result = await ledgerService.registrarPagoComisiones(
      { ...PAGO_COMISIONES_PAYLOAD, opcionBonificacion: 'B' }, USER,
    );

    expect(result.movimientoPuntos.puntos).toBe('10.00'); // 1% de 1000
    expect(result.movimientoEfectivo.montoAsociado).toBe('40.00'); // 4% de 1000
  });

  test('CxC con saldo pendiente en Kore → 422, no se escribe nada', async () => {
    erpSyncService.sincronizarCuentasPendientes.mockResolvedValue({
      raw: [makeCuentaKore({ subtotal: 1000, total: 1160, saldoActual: 160 })],
    });

    await expect(
      ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER),
    ).rejects.toMatchObject({ statusCode: 422 });
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
  });

  // Decisión de negocio confirmada por el usuario (2026-12-24): si Kore ya acreditó puntos sobre
  // esta venta, se retiran al liquidar la comisión -- con saldo suficiente, el retiro es completo.
  test('retira los puntos que Kore acreditó sobre la venta (saldo suficiente → retiro completo)', async () => {
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ saldoPuntos: '100.00' }));
    LoyaltyPointsLedger.findAll.mockResolvedValue([
      { cardId: 1, puntos: '15.00', referenciaExterna: 'A0-260605320:ACUMULACION' },
    ]);

    const result = await ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER);

    expect(result.movimientoRetiroPuntos.tipo).toBe('AJUSTE');
    expect(result.movimientoRetiroPuntos.origen).toBe('kore');
    expect(result.movimientoRetiroPuntos.referenciaExterna).toBe('A0-260605320:REVERSION:COMISION');
    expect(result.movimientoRetiroPuntos.puntos).toBe('-15.00');
    expect(result.puntosRetirados).toBe('15.00');
    expect(result.remanentePuntosNoRecuperado).toBe('0.00');
    // 100 (saldo inicial) + 20 (bonificación 2%) - 15 (retiro) = 105
    expect(result.saldoPuntos).toBe('105.00');
  });

  // Decisión de negocio confirmada por el usuario: si el saldo NO alcanza (el cliente ya gastó
  // parte), se retira lo que haya disponible y la comisión se paga igual -- nunca bloquea.
  test('retira lo que haya disponible si el saldo no alcanza para el remanente completo (nunca bloquea)', async () => {
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ saldoPuntos: '0.00' }));
    LoyaltyPointsLedger.findAll.mockResolvedValue([
      { cardId: 1, puntos: '50.00', referenciaExterna: 'A0-260605320:ACUMULACION' },
    ]);

    const result = await ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER);

    // 0 (saldo inicial) + 20 (bonificación 2%) = 20 disponibles de los 50 que se querían retirar.
    expect(result.movimientoRetiroPuntos.puntos).toBe('-20.00');
    expect(result.puntosRetirados).toBe('20.00');
    expect(result.remanentePuntosNoRecuperado).toBe('30.00');
    expect(result.saldoPuntos).toBe('0.00');
    // La comisión se pagó igual -- nunca se bloqueó por el faltante.
    expect(result.movimientoEfectivo.montoAsociado).toBe('80.00');
  });

  test('sin puntos acreditados por Kore sobre la venta, no se escribe ningún retiro', async () => {
    const result = await ledgerService.registrarPagoComisiones(PAGO_COMISIONES_PAYLOAD, USER);

    expect(result.movimientoRetiroPuntos).toBeNull();
    expect(result.puntosRetirados).toBe('0.00');
    expect(result.remanentePuntosNoRecuperado).toBe('0.00');
  });
});

describe('generarComprobantePreview', () => {
  beforeEach(() => {
    setupComisionesMocks();
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ nombre: 'Cliente de prueba' }));
  });

  test('arma el PDF (mockeado) con folio "VISTA PREVIA" y elabora/autoriza de config, sin escribir nada', async () => {
    const pdf = await ledgerService.generarComprobantePreview(
      { cardId: 1, serieFolio: 'A0-260605320', opcionBonificacion: 'A', agente: 'Juan', recibe: 'Cliente de prueba' }, USER,
    );

    expect(Buffer.isBuffer(pdf)).toBe(true);
    expect(renderComprobantePagoComisiones).toHaveBeenCalledWith(expect.objectContaining({
      folio: 'VISTA PREVIA',
      esPreview: true,
      elabora: 'Ana Admin',
      autoriza: 'Carlos Jefe',
      rfc: 'XAXX010101000',
    }));
    expect(LoyaltyPointsLedger.create).not.toHaveBeenCalled();
    expect(sequelize.query).not.toHaveBeenCalled();
  });

  test('llamarlo dos veces nunca mueve el folio real de la secuencia', async () => {
    await ledgerService.generarComprobantePreview({ cardId: 1, serieFolio: 'A0-260605320', opcionBonificacion: 'A' }, USER);
    await ledgerService.generarComprobantePreview({ cardId: 1, serieFolio: 'A0-260605320', opcionBonificacion: 'A' }, USER);

    expect(sequelize.query).not.toHaveBeenCalled();
  });

  // Bug real corregido (2026-12-28): el PDF mostraba "8%"/"2%" hardcodeado aunque se eligiera la
  // Opción B -- acá se confirma que el % real de la opción elegida SÍ llega hasta el renderer.
  test('Opción B: el % real (4/1) llega al renderer, no el histórico 8/2', async () => {
    await ledgerService.generarComprobantePreview(
      { cardId: 1, serieFolio: 'A0-260605320', opcionBonificacion: 'B', agente: 'Juan', recibe: 'Cliente de prueba' }, USER,
    );

    expect(renderComprobantePagoComisiones).toHaveBeenCalledWith(expect.objectContaining({
      porcentajeEfectivo: 4,
      porcentajePuntos:   1,
    }));
  });
});

describe('generarComprobanteOficial', () => {
  test('arma el PDF (mockeado) desde la fila persistida: folio zero-padded, elabora/autoriza SNAPSHOT (no la config vigente)', async () => {
    LoyaltyPointsLedger.findOne
      .mockResolvedValueOnce({
        id: 42, cardId: 1, tipo: 'COMISION_EFECTIVO',
        referenciaExterna: 'A0-260605320:COMISION_EFECTIVO', origen: 'manual',
        folioComprobante: 7, montoAsociado: '80.00', montoVenta: 1000, montoVentaTotal: 1160,
        recibe: 'Cliente de prueba', elabora: 'Snapshot Elaboró', autoriza: 'Snapshot Autoriza',
        agente: 'Juan', centroCostoId: 10, createdAt: new Date('2026-12-03T10:00:00Z'),
      })
      .mockResolvedValueOnce({ puntos: '20.00' }); // fila hermana :COMISION_PUNTOS
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ nombre: 'Cliente de prueba' }));
    // Config "vigente" DISTINTA del snapshot a propósito — si el comprobante oficial la usara en
    // vez del snapshot, este test lo detecta (regresión real: ver orden del spread en el servicio).
    configService.obtenerComprobanteComisionesConfig.mockResolvedValue({
      rfc: 'XAXX010101000', telefono: '5555555555', fax: '', correo: '',
      elabora: 'Config vigente (NO debe aparecer)', autoriza: 'Config vigente (NO debe aparecer)',
    });

    const pdf = await ledgerService.generarComprobanteOficial({ cardId: 1, movimientoId: 42 });

    expect(Buffer.isBuffer(pdf)).toBe(true);
    expect(renderComprobantePagoComisiones).toHaveBeenCalledWith(expect.objectContaining({
      folio: '0007',
      esPreview: false,
      elabora: 'Snapshot Elaboró',
      autoriza: 'Snapshot Autoriza',
      rfc: 'XAXX010101000', // RFC sigue siendo EN VIVO de config, a diferencia de elabora/autoriza
    }));
  });

  test('movimiento inexistente → 404', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValueOnce(null);

    await expect(
      ledgerService.generarComprobanteOficial({ cardId: 1, movimientoId: 999 }),
    ).rejects.toMatchObject({ statusCode: 404 });
  });

  // Bug real corregido (2026-12-28): a diferencia del preview, el comprobante oficial nunca
  // recalcula -- lee el % ya persistido por fila (`porcentajeAplicado`, snapshot al confirmar el
  // pago), para que un comprobante emitido con la Opción B nunca muestre el % histórico 8/2.
  test('lee el % real desde el snapshot persistido por fila, no recalcula', async () => {
    LoyaltyPointsLedger.findOne
      .mockResolvedValueOnce({
        id: 42, cardId: 1, tipo: 'COMISION_EFECTIVO',
        referenciaExterna: 'A0-260605320:COMISION_EFECTIVO', origen: 'manual',
        folioComprobante: 7, montoAsociado: '40.00', montoVenta: 1000, montoVentaTotal: 1160,
        recibe: 'Cliente de prueba', elabora: 'Ana Admin', autoriza: 'Carlos Jefe',
        agente: 'Juan', centroCostoId: 10, createdAt: new Date('2026-12-03T10:00:00Z'),
        porcentajeAplicado: 4,
      })
      .mockResolvedValueOnce({ puntos: '10.00', porcentajeAplicado: 1 }); // fila hermana :COMISION_PUNTOS
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ nombre: 'Cliente de prueba' }));

    await ledgerService.generarComprobanteOficial({ cardId: 1, movimientoId: 42 });

    expect(renderComprobantePagoComisiones).toHaveBeenCalledWith(expect.objectContaining({
      porcentajeEfectivo: 4,
      porcentajePuntos:   1,
    }));
  });
});

// Reimpresión MANUAL (2026-12-04, pedido explícito del usuario) — distinta de la descarga
// automática al confirmar: esta SÍ audita (ver loyalty-card-audit.service.js), la otra nunca.
describe('reimprimirComprobante', () => {
  test('audita con folioComprobante/usuario y devuelve el mismo PDF que generarComprobanteOficial', async () => {
    LoyaltyPointsLedger.findOne
      // 1ra llamada: la de reimprimirComprobante (solo folioComprobante)
      .mockResolvedValueOnce({ folioComprobante: 7 })
      // 2da/3ra llamada: dentro de generarComprobanteOficial (movimiento completo + hermana)
      .mockResolvedValueOnce({
        id: 42, cardId: 1, tipo: 'COMISION_EFECTIVO',
        referenciaExterna: 'A0-260605320:COMISION_EFECTIVO', origen: 'manual',
        folioComprobante: 7, montoAsociado: '80.00', montoVenta: 1000, montoVentaTotal: 1160,
        recibe: 'Cliente de prueba', elabora: 'Elaboró', autoriza: 'Autoriza',
        agente: 'Juan', centroCostoId: 10, createdAt: new Date('2026-12-03T10:00:00Z'),
      })
      .mockResolvedValueOnce({ puntos: '20.00' });
    CentroCosto.findByPk.mockResolvedValue(makeCentroCosto());
    LoyaltyCard.findByPk.mockResolvedValue(makeCard({ nombre: 'Cliente de prueba' }));
    configService.obtenerComprobanteComisionesConfig.mockResolvedValue({});
    cardAuditService.registrarReimpresionComprobante.mockResolvedValue({ id: 1 });

    const pdf = await ledgerService.reimprimirComprobante({ cardId: 1, movimientoId: 42 }, USER);

    expect(Buffer.isBuffer(pdf)).toBe(true);
    expect(cardAuditService.registrarReimpresionComprobante).toHaveBeenCalledWith({
      cardId: 1, folioComprobante: 7, usuarioId: '99', usuarioNombre: 'Tester',
    });
  });

  test('movimiento inexistente → 404, nunca audita ni genera el PDF', async () => {
    LoyaltyPointsLedger.findOne.mockResolvedValueOnce(null);

    await expect(
      ledgerService.reimprimirComprobante({ cardId: 1, movimientoId: 999 }, USER),
    ).rejects.toMatchObject({ statusCode: 404 });
    expect(cardAuditService.registrarReimpresionComprobante).not.toHaveBeenCalled();
  });
});
