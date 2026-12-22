'use strict';

/**
 * domains/ledger/loyalty-kore-congelamiento-auditoria.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — auditoría de solo lectura del webhook de congelamiento
 * por inactividad de Kore (`procesarLoteCongelamientoKore`/
 * `procesarCongelamientoKore`, ver `loyalty-kore-congelamiento.service.js`).
 * Opción C de la investigación cerrada con el usuario: sin migración ni modelo
 * nuevo — combina lo que los dos eventos del webhook YA persisten en tablas
 * distintas:
 *
 *   - `desactivacion_tarjeta`: una fila en `LoyaltyCardAuditLog` con
 *     `accion = 'webhook_kore_desactivacion'` (ver `_procesarDesactivacionTarjeta`).
 *   - `cancelacion_puntos`: una fila en `LoyaltyPointsLedger` con
 *     `origen = 'kore'` y `referenciaExterna` con el prefijo `congelamiento:`
 *     (ver `_procesarCancelacionPuntos`/`_referenciaCancelacion`).
 *
 * 100% lectura/agregación — nunca toca `_procesarDesactivacionTarjeta` ni
 * `_procesarCancelacionPuntos`, que quedan fuera de alcance a propósito.
 */

const { Op } = require('sequelize');
const { LoyaltyCardAuditLog, LoyaltyPointsLedger, LoyaltyCard } = require('../../../shared/models/postgres');
const { BadRequestError } = require('../../../shared/errors/AppError');

const LIMITE_DEFAULT = 100;
const LIMITE_MAX = 500;

const ACCION_DESACTIVACION = 'webhook_kore_desactivacion';
const ORIGEN_KORE = 'kore';
const PREFIJO_REFERENCIA_CANCELACION = 'congelamiento:';

function _parseFecha(valor, nombreCampo) {
  if (!valor) return null;
  const fecha = new Date(valor);
  if (Number.isNaN(fecha.getTime())) {
    throw new BadRequestError(`${nombreCampo} no es una fecha válida (usar ISO 8601).`);
  }
  return fecha;
}

/** Misma convención `.get({ plain: true })` que `loyalty-security-event.service.js` — las columnas
 *  de una instancia de Sequelize son getters del prototipo, `{...fila}` las pierde todas. */
function _plano(fila) {
  return typeof fila.get === 'function' ? fila.get({ plain: true }) : fila;
}

function _mapDesactivacion(fila) {
  const plano = _plano(fila);
  return {
    tipoEvento:     'desactivacion_tarjeta',
    cardId:         plano.cardId,
    // Teléfono/nombre (2026-12-22, pedido explícito del usuario: la columna "Tarjeta" mostraba el
    // UUID crudo) — vienen del join con LoyaltyCard, nunca de una columna nueva acá. Null si la
    // tarjeta ya no existe (no debería pasar, cardId no es borrable, pero no se asume).
    telefono:       plano.card?.telefono ?? null,
    nombreCliente:  plano.card?.nombre ?? null,
    fecha:          plano.fecha,
    usuarioId:      plano.usuarioId,
    usuarioNombre:  plano.usuarioNombre,
    cambios:        plano.cambios,
  };
}

function _mapCancelacion(fila) {
  const plano = _plano(fila);
  return {
    tipoEvento:       'cancelacion_puntos',
    cardId:           plano.cardId,
    telefono:         plano.card?.telefono ?? null,
    nombreCliente:    plano.card?.nombre ?? null,
    fecha:            plano.createdAt,
    usuarioId:        plano.usuarioId,
    usuarioNombre:    plano.usuarioNombre,
    puntos:           plano.puntos,
    saldoResultante:  plano.saldoResultante,
    justificacion:    plano.justificacion,
    referenciaExterna: plano.referenciaExterna,
  };
}

/**
 * Lista el historial combinado de los 2 eventos del webhook de congelamiento, más reciente
 * primero. Todos los filtros son opcionales.
 *
 * `search` (2026-12-22, pedido explícito del usuario): mismo criterio EXACTO que
 * `loyalty-card.service.js#listar` — prefijo de teléfono O ILIKE sobre nombre — pero acá filtra
 * sobre la tarjeta asociada (join), no sobre una tabla de tarjetas directa.
 *
 * @param {{desde?: string, hasta?: string, limit?: number, offset?: number, search?: string}} filtros
 */
async function listarAuditoriaCongelamientoKore({
  desde, hasta, limit, offset, search,
} = {}) {
  const desdeFecha = _parseFecha(desde, 'desde');
  const hastaFecha = _parseFecha(hasta, 'hasta');

  const limitFinal = Number(limit) > 0 ? Math.min(Number(limit), LIMITE_MAX) : LIMITE_DEFAULT;
  const offsetFinal = Number(offset) > 0 ? Number(offset) : 0;

  const whereDesactivaciones = { accion: ACCION_DESACTIVACION };
  const whereCancelaciones = {
    origen: ORIGEN_KORE,
    referenciaExterna: { [Op.like]: `${PREFIJO_REFERENCIA_CANCELACION}%` },
  };
  if (desdeFecha || hastaFecha) {
    whereDesactivaciones.fecha = {};
    whereCancelaciones.createdAt = {};
    if (desdeFecha) {
      whereDesactivaciones.fecha[Op.gte] = desdeFecha;
      whereCancelaciones.createdAt[Op.gte] = desdeFecha;
    }
    if (hastaFecha) {
      whereDesactivaciones.fecha[Op.lte] = hastaFecha;
      whereCancelaciones.createdAt[Op.lte] = hastaFecha;
    }
  }

  // Join de solo-lectura contra LoyaltyCard (asociación ya existente, `belongsTo` por cardId, ver
  // shared/models/postgres/index.js) — nunca una columna/migración nueva. Sin `search`, LEFT JOIN
  // (required:false) para no perder eventos si por lo que sea el join no matchea; con `search`,
  // Sequelize vuelve el include `required:true` automáticamente al traer un `where` propio (INNER
  // JOIN), que es lo que se necesita para FILTRAR eventos por tarjeta.
  const cardWhere = {};
  if (search) {
    const s = String(search).trim();
    cardWhere[Op.or] = [
      { telefono: { [Op.like]: `${s}%` } },
      { nombre:   { [Op.iLike]: `%${s}%` } },
    ];
  }
  const includeCard = {
    model: LoyaltyCard,
    as: 'card',
    attributes: ['telefono', 'nombre'],
    ...(search ? { where: cardWhere } : {}),
  };

  const [totalDesactivaciones, totalCancelaciones] = await Promise.all([
    LoyaltyCardAuditLog.count({ where: whereDesactivaciones, include: [includeCard] }),
    LoyaltyPointsLedger.count({ where: whereCancelaciones, include: [includeCard] }),
  ]);
  const total = totalDesactivaciones + totalCancelaciones;

  // Combinar+paginar 2 fuentes heterogéneas (tablas/columna de fecha distintas) no es trivial de
  // forma 100% eficiente con el ORM actual (no hay una vista/UNION modelada) — en vez de traer TODO
  // de cada tabla, se trae de cada una solo lo que alcanza para cubrir esta página
  // (offset + limit filas, ya ordenadas DESC por su propia columna de fecha) y se mezcla/corta en
  // memoria. El volumen esperado de este webhook es bajo (igual criterio que
  // listarVentasFallidas/listarVentasRetiradasConDeposito), así que offset+limit candidatos por
  // fuente es un techo razonable, nunca "traer todo".
  const candidatosPorFuente = offsetFinal + limitFinal;
  const [desactivaciones, cancelaciones] = await Promise.all([
    LoyaltyCardAuditLog.findAll({
      where: whereDesactivaciones,
      include: [includeCard],
      order: [['fecha', 'DESC']],
      limit: candidatosPorFuente,
    }),
    LoyaltyPointsLedger.findAll({
      where: whereCancelaciones,
      include: [includeCard],
      order: [['createdAt', 'DESC']],
      limit: candidatosPorFuente,
    }),
  ]);

  const eventos = [
    ...desactivaciones.map(_mapDesactivacion),
    ...cancelaciones.map(_mapCancelacion),
  ]
    .sort((a, b) => new Date(b.fecha) - new Date(a.fecha))
    .slice(offsetFinal, offsetFinal + limitFinal);

  return { total, eventos };
}

module.exports = { listarAuditoriaCongelamientoKore };
