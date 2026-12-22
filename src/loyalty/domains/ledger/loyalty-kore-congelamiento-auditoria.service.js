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
const { LoyaltyCardAuditLog, LoyaltyPointsLedger } = require('../../../shared/models/postgres');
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
 * @param {{desde?: string, hasta?: string, limit?: number, offset?: number}} filtros
 */
async function listarAuditoriaCongelamientoKore({
  desde, hasta, limit, offset,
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

  const [totalDesactivaciones, totalCancelaciones] = await Promise.all([
    LoyaltyCardAuditLog.count({ where: whereDesactivaciones }),
    LoyaltyPointsLedger.count({ where: whereCancelaciones }),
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
      order: [['fecha', 'DESC']],
      limit: candidatosPorFuente,
    }),
    LoyaltyPointsLedger.findAll({
      where: whereCancelaciones,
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
