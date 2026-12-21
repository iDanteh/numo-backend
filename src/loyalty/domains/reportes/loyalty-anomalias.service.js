'use strict';

/**
 * domains/reportes/loyalty-anomalias.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — reporte "Anomalías" (Reportes de Tuberos, v1, pedido
 * explícito del usuario). A diferencia del resto de los reportes de esta
 * pantalla (ver lealtad-reportes-panel.component.ts: agregan/filtran en
 * memoria sobre `GET /loyalty/ledger/export`/`GET /loyalty/cards/export`),
 * este cruza varias tablas con ventanas de tiempo — no es una agregación
 * simple de filas ya traídas, necesita su propio query server-side.
 *
 * 4 criterios v1, decididos explícitamente con el usuario (no agregar más acá
 * sin pedirlo de nuevo):
 *   1. Ajuste manual LIBRE (sin `puntosFijos`) de magnitud grande.
 *   2. Churning: acumula y canjea casi de inmediato.
 *   3. Saldo negativo reincidente en una misma tarjeta.
 *   4. Correlación de IP: una IP usada por muchas tarjetas en poco tiempo.
 *
 * Todas las queries van parametrizadas con `replacements` (mismo patrón que
 * `poliza.repository.js#findDescuadradas`) — NUNCA interpolación de string del
 * rango de fechas. El ledger es la tabla de mayor crecimiento de Lealtad (ya
 * existe el índice `loyalty_ledger_card_created (card_id, created_at)`): el
 * rango `desde`/`hasta` es OBLIGATORIO, nunca se permite un query sin filtro
 * de fecha (ver `generarReporteAnomalias`).
 */

const { QueryTypes } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');
const { BadRequestError } = require('../../../shared/errors/AppError');

// ── Constantes v1 (no configurables por GlobalConfig a propósito — ver docstring arriba) ──
const UMBRAL_AJUSTE_LIBRE       = 500; // |puntos| mínimo de un AJUSTE libre para considerarse grande
const VENTANA_CHURNING_MINUTOS  = 30;  // minutos máximos entre ACUMULACION y el CANJE que la consume
const FRACCION_CHURNING         = 0.8; // fracción mínima de la acumulación que el canje debe consumir
const UMBRAL_REINCIDENCIA       = 2;   // ocurrencias mínimas de saldo negativo para "reincidente"
const UMBRAL_IP_TARJETAS        = 4;   // tarjetas (teléfonos) distintas mínimas por IP/bucket
const BUCKET_IP_SEGUNDOS        = 15 * 60; // tamaño del bucket de tiempo para correlación de IP

function _parseFechaObligatoria(valor, nombreCampo, { finDia = false } = {}) {
  if (!valor) throw new BadRequestError(`"${nombreCampo}" es obligatorio (usar formato YYYY-MM-DD).`);
  // Mismo criterio que loyalty-ledger.service.js#listarMovimientosGlobal (fechaFin): fin de día UTC
  // para no cortar movimientos del mismo día cuando el cliente manda solo la fecha, sin hora.
  const texto = finDia && /^\d{4}-\d{2}-\d{2}$/.test(valor) ? `${valor}T23:59:59.999Z` : valor;
  const fecha = new Date(texto);
  if (Number.isNaN(fecha.getTime())) throw new BadRequestError(`"${nombreCampo}" no es una fecha válida.`);
  return fecha;
}

async function _ajustesLibresGrandes(desde, hasta) {
  const rows = await sequelize.query(`
    SELECT l.id, l.card_id AS "cardId", c.telefono, l.puntos, l.created_at AS "createdAt",
           l.usuario_nombre AS "usuarioNombre", r.nombre AS "reasonNombre"
    FROM loyalty_points_ledger l
    JOIN loyalty_cards c ON c.id = l.card_id
    LEFT JOIN loyalty_adjustment_reasons r ON r.id = l.reason_id
    WHERE l.tipo = 'AJUSTE'
      AND l.created_at BETWEEN :desde AND :hasta
      AND ABS(l.puntos) >= :umbral
      AND r.puntos_fijos IS NULL
    ORDER BY l.created_at DESC
  `, { replacements: { desde, hasta, umbral: UMBRAL_AJUSTE_LIBRE }, type: QueryTypes.SELECT });

  return rows.map((r) => ({
    tipo:     'ajuste_libre_grande',
    cardId:   r.cardId,
    telefono: r.telefono,
    fecha:    new Date(r.createdAt).toISOString(),
    detalle:  `Ajuste de ${Number(r.puntos) >= 0 ? '+' : ''}${r.puntos} pts (motivo "${r.reasonNombre ?? 'sin motivo'}") aplicado por ${r.usuarioNombre ?? 'desconocido'}`,
    datos:    { puntos: Number(r.puntos), usuarioNombre: r.usuarioNombre, reasonNombre: r.reasonNombre },
  }));
}

async function _churning(desde, hasta) {
  // Lookback de 1 día antes de `desde`: LAG() necesita la fila ANTERIOR de cada tarjeta para poder
  // calcular la ventana de churning — si el rango se filtrara ANTES de calcular LAG, se perdería el
  // contexto de una acumulación ocurrida justo antes de `desde`. La ventana real de churning es de
  // minutos (VENTANA_CHURNING_MINUTOS); 1 día de margen es sobrado y barato (el índice
  // (card_id, created_at) ya cubre el filtro, nunca es full scan).
  const desdeConMargen = new Date(desde.getTime() - 24 * 60 * 60 * 1000);

  const rows = await sequelize.query(`
    WITH movs AS (
      SELECT id, card_id, tipo, puntos, created_at,
             LAG(tipo)       OVER (PARTITION BY card_id ORDER BY created_at) AS tipo_anterior,
             LAG(puntos)     OVER (PARTITION BY card_id ORDER BY created_at) AS puntos_anterior,
             LAG(created_at) OVER (PARTITION BY card_id ORDER BY created_at) AS fecha_anterior
      FROM loyalty_points_ledger
      WHERE created_at BETWEEN :desdeConMargen AND :hasta
    )
    SELECT m.id, m.card_id AS "cardId", c.telefono, m.puntos AS "puntosCanje",
           m.puntos_anterior AS "puntosAcumulados", m.created_at AS "createdAt",
           m.fecha_anterior AS "fechaAcumulacion"
    FROM movs m
    JOIN loyalty_cards c ON c.id = m.card_id
    WHERE m.tipo = 'CANJE'
      AND m.tipo_anterior = 'ACUMULACION'
      AND m.created_at BETWEEN :desde AND :hasta
      AND m.created_at - m.fecha_anterior <= (:ventanaMinutos || ' minutes')::interval
      AND ABS(m.puntos) >= :fraccion * m.puntos_anterior
    ORDER BY m.created_at DESC
  `, {
    replacements: {
      desdeConMargen, desde, hasta,
      ventanaMinutos: VENTANA_CHURNING_MINUTOS, fraccion: FRACCION_CHURNING,
    },
    type: QueryTypes.SELECT,
  });

  return rows.map((r) => ({
    tipo:     'churning',
    cardId:   r.cardId,
    telefono: r.telefono,
    fecha:    new Date(r.createdAt).toISOString(),
    detalle:  `Canjeó ${Math.abs(Number(r.puntosCanje))} pts a los ${Math.round((new Date(r.createdAt) - new Date(r.fechaAcumulacion)) / 60000)} min de haber acumulado ${Number(r.puntosAcumulados)} pts`,
    datos:    {
      puntosAcumulados:  Number(r.puntosAcumulados),
      puntosCanje:       Number(r.puntosCanje),
      fechaAcumulacion:  new Date(r.fechaAcumulacion).toISOString(),
    },
  }));
}

async function _saldoNegativoReincidente(desde, hasta) {
  const rows = await sequelize.query(`
    SELECT l.card_id AS "cardId", c.telefono, COUNT(*)::int AS ocurrencias,
           MAX(l.created_at) AS fecha, MIN(l.saldo_resultante) AS "peorSaldo"
    FROM loyalty_points_ledger l
    JOIN loyalty_cards c ON c.id = l.card_id
    WHERE l.saldo_resultante < 0
      AND l.created_at BETWEEN :desde AND :hasta
    GROUP BY l.card_id, c.telefono
    HAVING COUNT(*) >= :umbral
    ORDER BY ocurrencias DESC
  `, { replacements: { desde, hasta, umbral: UMBRAL_REINCIDENCIA }, type: QueryTypes.SELECT });

  return rows.map((r) => ({
    tipo:     'saldo_negativo_reincidente',
    cardId:   r.cardId,
    telefono: r.telefono,
    fecha:    new Date(r.fecha).toISOString(),
    detalle:  `Cayó en saldo negativo ${r.ocurrencias} veces en el rango (peor saldo: ${r.peorSaldo} pts)`,
    datos:    { ocurrencias: r.ocurrencias, peorSaldo: Number(r.peorSaldo) },
  }));
}

async function _correlacionIp(desde, hasta) {
  // Bucket de 15 min + umbral de VARIAS tarjetas distintas (no la IP sola): el proyecto YA tuvo un
  // incidente real de falsos positivos por red de oficina compartida bloqueando rate-limiting (ver
  // memoria `project_rate_limit_ip_red_produccion`, diagnosticado pero sin resolver todavía) —
  // agrupar por ventana CORTA busca separar "oficina con IP compartida consultando normalmente
  // durante el día" (tarjetas distintas distribuidas a lo largo de varias horas) de una ráfaga real
  // concentrada en pocos minutos. `to_timestamp(floor(epoch/N)*N)` es el bucket — se evita
  // `date_bin` (PG14+) para no asumir versión de Postgres.
  const rows = await sequelize.query(`
    SELECT ip,
           to_timestamp(floor(extract(epoch FROM created_at) / :bucketSegundos) * :bucketSegundos) AS bucket,
           COUNT(DISTINCT telefono)::int AS "tarjetasDistintas",
           ARRAY_AGG(DISTINCT telefono) AS telefonos,
           MAX(created_at) AS fecha
    FROM loyalty_security_events
    WHERE ip IS NOT NULL AND telefono IS NOT NULL
      AND created_at BETWEEN :desde AND :hasta
    GROUP BY ip, bucket
    HAVING COUNT(DISTINCT telefono) >= :umbral
    ORDER BY fecha DESC
  `, {
    replacements: { desde, hasta, umbral: UMBRAL_IP_TARJETAS, bucketSegundos: BUCKET_IP_SEGUNDOS },
    type: QueryTypes.SELECT,
  });

  return rows.map((r) => ({
    tipo:     'correlacion_ip',
    cardId:   null,
    telefono: null,
    fecha:    new Date(r.fecha).toISOString(),
    detalle:  `IP ${r.ip} usada por ${r.tarjetasDistintas} tarjetas distintas en una ventana de 15 min`,
    datos:    { ip: r.ip, telefonos: r.telefonos, tarjetasDistintas: r.tarjetasDistintas },
  }));
}

/**
 * Corre los 4 criterios v1 siempre (sin filtro por tipo todavía) sobre el rango `[desde, hasta]`,
 * ambos OBLIGATORIOS. Devuelve un array plano, más reciente primero.
 *
 * @param {{desde: string, hasta: string}} filtros — YYYY-MM-DD (u ISO completo).
 */
async function generarReporteAnomalias({ desde, hasta } = {}) {
  const desdeFecha = _parseFechaObligatoria(desde, 'desde');
  const hastaFecha = _parseFechaObligatoria(hasta, 'hasta', { finDia: true });
  if (desdeFecha > hastaFecha) throw new BadRequestError('"desde" no puede ser posterior a "hasta".');

  const [ajustes, churning, saldoNegativo, correlacionIp] = await Promise.all([
    _ajustesLibresGrandes(desdeFecha, hastaFecha),
    _churning(desdeFecha, hastaFecha),
    _saldoNegativoReincidente(desdeFecha, hastaFecha),
    _correlacionIp(desdeFecha, hastaFecha),
  ]);

  return [...ajustes, ...churning, ...saldoNegativo, ...correlacionIp]
    .sort((a, b) => new Date(b.fecha) - new Date(a.fecha));
}

module.exports = {
  generarReporteAnomalias,
  UMBRAL_AJUSTE_LIBRE,
  VENTANA_CHURNING_MINUTOS,
  FRACCION_CHURNING,
  UMBRAL_REINCIDENCIA,
  UMBRAL_IP_TARJETAS,
};
