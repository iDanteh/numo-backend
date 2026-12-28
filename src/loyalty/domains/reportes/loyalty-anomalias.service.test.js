'use strict';

/**
 * loyalty-anomalias.service.test.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Integración contra Postgres REAL (mismo patrón que
 * shared/services/global-config.service.test.js) — el servicio es 100% SQL
 * parametrizado con JOINs, HAVING y una window function (LAG). Mockear
 * `sequelize.query` solo probaría "se llamó con este string", no que la SQL
 * es correcta — el riesgo real de este servicio vive en la SQL, no en glue
 * code de JS, así que un mock no serviría de nada acá.
 *
 * Todas las filas de prueba usan teléfonos con prefijo `9999999` e IPs del
 * rango TEST-NET-3 (203.0.113.0/24, RFC 5737 — reservado para documentación/
 * pruebas, nunca tráfico real) para no poder chocar jamás con datos reales, y
 * se limpian por completo en afterAll.
 */

const { Op } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');
const {
  LoyaltyCard, LoyaltyPointsLedger, LoyaltyAdjustmentReason, LoyaltySecurityEvent, CentroCosto,
} = require('../../../shared/models/postgres');
const {
  generarReporteAnomalias, UMBRAL_AJUSTE_LIBRE, FRACCION_CHURNING,
} = require('./loyalty-anomalias.service');

const TELEFONO_PREFIX = '9999999';
const IP_TEST = '203.0.113.50';
const REASON_LIBRE_CLAVE = '__test_anomalias_libre__';
const REASON_FIJO_CLAVE  = '__test_anomalias_fijo__';

const cardIds = [];
let reasonLibreId;
let reasonFijoId;

function telefono(n) {
  return `${TELEFONO_PREFIX}${String(n).padStart(3, '0')}`;
}

async function crearTarjeta(n, overrides = {}) {
  const card = await LoyaltyCard.create({
    telefono: telefono(n), nipHash: 'x', nombre: `Test Anomalías ${n}`, ...overrides,
  });
  cardIds.push(card.id);
  return card;
}

async function crearMovimiento(cardId, overrides = {}) {
  return LoyaltyPointsLedger.create({
    cardId, tipo: 'AJUSTE', puntos: 0, saldoResultante: 0, origen: 'manual', ...overrides,
  });
}

describe('loyalty-anomalias.service (integración Postgres)', () => {
  const desde = '2026-01-01';
  const hasta = '2026-01-02';
  const base = new Date('2026-01-01T12:00:00.000Z');
  const min = (n) => new Date(base.getTime() + n * 60 * 1000);

  beforeAll(async () => {
    await sequelize.authenticate();

    // Solo las 4 tablas que este test necesita (no el syncModels() completo de
    // la app) — mismo criterio que global-config.service.test.js. En un
    // Postgres persistente de desarrollo estas tablas ya existen de antes, por
    // lo que su ausencia pasaba desapercibida: en el Postgres efímero y vacío
    // de CI (services.postgres del workflow, sin ningún paso de sync previo)
    // el INSERT de abajo fallaba con "relation does not exist". Orden fijo por
    // FK: LoyaltyPointsLedger referencia loyalty_cards, centros_costo Y
    // loyalty_adjustment_reasons (confirmado corriendo el sync contra una base
    // vacía de verdad, no asumido) — las 3 tienen que existir ANTES. Mismo
    // orden que shared/models/postgres/index.js#syncModels.
    await LoyaltyCard.sync({ force: false });
    await LoyaltyAdjustmentReason.sync({ force: false });
    await CentroCosto.sync({ force: false });
    await LoyaltyPointsLedger.sync({ force: false });
    await LoyaltySecurityEvent.sync({ force: false });

    const reasonLibre = await LoyaltyAdjustmentReason.create({
      clave: REASON_LIBRE_CLAVE, nombre: 'Corrección (test)', puntosFijos: null, categoria: 'ajuste',
    });
    reasonLibreId = reasonLibre.id;
    const reasonFijo = await LoyaltyAdjustmentReason.create({
      clave: REASON_FIJO_CLAVE, nombre: 'Bono (test)', puntosFijos: 1000, categoria: 'bonificacion',
    });
    reasonFijoId = reasonFijo.id;

    // ── 1. Ajuste libre grande ────────────────────────────────────────────
    const cardAjusteLibre = await crearTarjeta(1);
    await crearMovimiento(cardAjusteLibre.id, {
      tipo: 'AJUSTE', puntos: UMBRAL_AJUSTE_LIBRE + 1, saldoResultante: UMBRAL_AJUSTE_LIBRE + 1,
      reasonId: reasonLibreId, usuarioNombre: 'Tester', createdAt: min(0),
    });
    // Control: mismo monto grande pero motivo FIJO — NO debe aparecer.
    const cardAjusteFijo = await crearTarjeta(2);
    await crearMovimiento(cardAjusteFijo.id, {
      tipo: 'AJUSTE', puntos: UMBRAL_AJUSTE_LIBRE + 1, saldoResultante: UMBRAL_AJUSTE_LIBRE + 1,
      reasonId: reasonFijoId, usuarioNombre: 'Tester', createdAt: min(0),
    });
    // Control: motivo libre pero por DEBAJO del umbral — NO debe aparecer.
    const cardAjusteChico = await crearTarjeta(3);
    await crearMovimiento(cardAjusteChico.id, {
      tipo: 'AJUSTE', puntos: UMBRAL_AJUSTE_LIBRE - 1, saldoResultante: UMBRAL_AJUSTE_LIBRE - 1,
      reasonId: reasonLibreId, usuarioNombre: 'Tester', createdAt: min(0),
    });

    // ── 2. Churning ───────────────────────────────────────────────────────
    const cardChurning = await crearTarjeta(4);
    await crearMovimiento(cardChurning.id, {
      tipo: 'ACUMULACION', puntos: 1000, saldoResultante: 1000, montoVenta: 500, createdAt: min(60),
    });
    await crearMovimiento(cardChurning.id, {
      tipo: 'CANJE', puntos: -(1000 * FRACCION_CHURNING + 10), saldoResultante: 100, createdAt: min(70),
    });
    // Control: canje consume poco de la acumulación — NO debe aparecer.
    const cardSinChurningFraccion = await crearTarjeta(5);
    await crearMovimiento(cardSinChurningFraccion.id, {
      tipo: 'ACUMULACION', puntos: 1000, saldoResultante: 1000, montoVenta: 500, createdAt: min(60),
    });
    await crearMovimiento(cardSinChurningFraccion.id, {
      tipo: 'CANJE', puntos: -100, saldoResultante: 900, createdAt: min(65),
    });
    // Control: canje consume casi todo pero MUY tarde (fuera de ventana) — NO debe aparecer.
    const cardSinChurningVentana = await crearTarjeta(6);
    await crearMovimiento(cardSinChurningVentana.id, {
      tipo: 'ACUMULACION', puntos: 1000, saldoResultante: 1000, montoVenta: 500, createdAt: min(60),
    });
    await crearMovimiento(cardSinChurningVentana.id, {
      tipo: 'CANJE', puntos: -950, saldoResultante: 50, createdAt: min(60 + 200),
    });

    // ── 3. Saldo negativo reincidente ─────────────────────────────────────
    const cardReincidente = await crearTarjeta(7);
    await crearMovimiento(cardReincidente.id, { tipo: 'CANJE', puntos: -50, saldoResultante: -50, createdAt: min(120) });
    await crearMovimiento(cardReincidente.id, { tipo: 'CANJE', puntos: -20, saldoResultante: -20, createdAt: min(130) });
    // Control: solo 1 ocurrencia — NO debe aparecer.
    const cardUnaVez = await crearTarjeta(8);
    await crearMovimiento(cardUnaVez.id, { tipo: 'CANJE', puntos: -10, saldoResultante: -10, createdAt: min(120) });

    // ── 4. Correlación de IP ──────────────────────────────────────────────
    const telefonosCorrelacion = [telefono(10), telefono(11), telefono(12), telefono(13)];
    for (const tel of telefonosCorrelacion) {
      await LoyaltySecurityEvent.create({
        telefono: tel, tipo: 'solicitud_codigo', resultado: 'exito', ip: IP_TEST, createdAt: min(180),
      });
    }
    // Control: solo 3 teléfonos distintos en la misma IP/ventana — NO debe aparecer.
    const ipControlPocas = '203.0.113.51';
    for (const tel of [telefono(20), telefono(21), telefono(22)]) {
      await LoyaltySecurityEvent.create({
        telefono: tel, tipo: 'solicitud_codigo', resultado: 'exito', ip: ipControlPocas, createdAt: min(180),
      });
    }
    // Control: 4 teléfonos en la misma IP pero repartidos en buckets de 15 min distintos
    // (oficina con IP compartida usándose a lo largo del día) — NO debe aparecer.
    const ipControlDispersa = '203.0.113.52';
    const telefonosDispersos = [telefono(30), telefono(31), telefono(32), telefono(33)];
    for (let i = 0; i < telefonosDispersos.length; i++) {
      await LoyaltySecurityEvent.create({
        telefono: telefonosDispersos[i], tipo: 'solicitud_codigo', resultado: 'exito',
        ip: ipControlDispersa, createdAt: min(180 + i * 20),
      });
    }
  });

  afterAll(async () => {
    await LoyaltyPointsLedger.destroy({ where: { cardId: { [Op.in]: cardIds } } });
    await LoyaltyCard.destroy({ where: { id: { [Op.in]: cardIds } } });
    await LoyaltyAdjustmentReason.destroy({ where: { clave: { [Op.in]: [REASON_LIBRE_CLAVE, REASON_FIJO_CLAVE] } } });
    await LoyaltySecurityEvent.destroy({
      where: { ip: { [Op.in]: ['203.0.113.50', '203.0.113.51', '203.0.113.52'] } },
    });
    await sequelize.close();
  });

  test('detecta exactamente los 4 positivos esperados y ningún control', async () => {
    const reporte = await generarReporteAnomalias({ desde, hasta });
    const porTipo = (tipo) => reporte.filter((a) => a.tipo === tipo);

    expect(porTipo('ajuste_libre_grande')).toHaveLength(1);
    expect(porTipo('ajuste_libre_grande')[0].telefono).toBe(telefono(1));

    expect(porTipo('churning')).toHaveLength(1);
    expect(porTipo('churning')[0].telefono).toBe(telefono(4));

    expect(porTipo('saldo_negativo_reincidente')).toHaveLength(1);
    expect(porTipo('saldo_negativo_reincidente')[0].telefono).toBe(telefono(7));
    expect(porTipo('saldo_negativo_reincidente')[0].datos.ocurrencias).toBe(2);

    expect(porTipo('correlacion_ip')).toHaveLength(1);
    expect(porTipo('correlacion_ip')[0].datos.ip).toBe(IP_TEST);
    expect(porTipo('correlacion_ip')[0].datos.tarjetasDistintas).toBe(4);
  });

  test('desde/hasta son obligatorios', async () => {
    await expect(generarReporteAnomalias({ hasta })).rejects.toMatchObject({ statusCode: 400 });
    await expect(generarReporteAnomalias({ desde })).rejects.toMatchObject({ statusCode: 400 });
    await expect(generarReporteAnomalias({})).rejects.toMatchObject({ statusCode: 400 });
  });

  test('"desde" posterior a "hasta" es rechazado', async () => {
    await expect(generarReporteAnomalias({ desde: '2026-02-01', hasta: '2026-01-01' }))
      .rejects.toMatchObject({ statusCode: 400 });
  });

  test('rango sin movimientos no devuelve nada (nunca explota con el ledger vacío)', async () => {
    const reporte = await generarReporteAnomalias({ desde: '2020-01-01', hasta: '2020-01-02' });
    expect(reporte).toEqual([]);
  });
});
