'use strict';

/**
 * domains/cards/loyalty-card-audit.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — historial de cambios de catálogo de una tarjeta
 * (teléfono, nombre, activa, tarjetaLegada, koreClienteId, koreMonedero).
 * Único punto de escritura de `LoyaltyCardAuditLog` — mismo patrón que
 * `_aplicarMovimiento` para el ledger de puntos: todo el que quiera auditar un
 * cambio de tarjeta pasa por acá, nunca inserta en el modelo directamente.
 *
 * `registrarCambioTarjeta` recibe explícitamente `antes`/`despues` (nunca lee
 * la instancia de `LoyaltyCard` directamente) a propósito: en Sequelize,
 * `card.update(...)` muta la instancia en memoria apenas se resuelve, así que
 * si esta función leyera `card[campo]` DESPUÉS del update ya vería el valor
 * nuevo de los dos lados — el caller tiene que capturar `antes` ANTES de
 * llamar a `.update()`. Esto evita ese bug de orden silenciosamente.
 *
 * Alcance deliberado (gap real cerrado 2026-11-04): teléfono, nombre, activa,
 * tarjetaLegada, koreClienteId, koreMonedero — los campos de identidad/catálogo
 * que hoy se pueden editar después de creada la tarjeta y que NO tenían ningún
 * historial. Fuera de alcance a propósito: `nivel` (ya tiene su propio
 * `LoyaltyTierHistory`, no se duplica acá), `nipHash` (decisión explícita del
 * usuario 2026-10-19 de NO loguear valores de un secreto, solo quién/cuándo —
 * ver `cambiarNip`), `fotoUrl`/`revisionPendiente` cuando el cambio viene del
 * staff vía `PATCH/POST /cards/:id` (ya tienen sus propias columnas de
 * quién/cuándo en `LoyaltyCard`, menor criticidad que identidad) — y el campo
 * legado `fechaNacimiento` (texto libre sin formato garantizado del import de
 * clientes.csv, nunca usado para lógica de negocio, ver LoyaltyCard.js).
 *
 * Ampliado 2026-11-23 (pedido explícito del usuario, consulta pública): la
 * fecha de nacimiento NUEVA que el cliente certifica él mismo
 * (`fechaNacimientoCliente`, distinta de la legada) y la foto que el cliente
 * sube él mismo (`fotoUrl`/`fotoDriveFileId`/`fotoMimeType`, mismas columnas
 * que el staff pero con `origen: 'cliente'`) SÍ se auditan acá — ver
 * `guardarFechaNacimientoConsulta`/`guardarFotoConsulta` en
 * `loyalty-recovery.service.js`. La exclusión de `fotoUrl` de arriba aplica
 * solo al camino de staff (`subirFoto`), que sigue sin pasar por acá.
 */

const { Op } = require('sequelize');
const { LoyaltyCardAuditLog } = require('../../../shared/models/postgres');

/**
 * Compara `antes` contra `despues` campo por campo y, si hay al menos una
 * diferencia real, inserta UNA fila con todos los campos que cambiaron en esa
 * acción. Si nada cambió (ej. Kore reenvía el mismo valor que ya había), no
 * inserta nada — devuelve `null`.
 */
async function registrarCambioTarjeta({
  cardId, antes, despues, accion, origen, usuarioId = null, usuarioNombre = null, transaction,
} = {}) {
  const cambios = {};
  for (const campo of Object.keys(despues ?? {})) {
    const valorAnterior = antes?.[campo] ?? null;
    const valorNuevo = despues[campo] ?? null;
    if (valorAnterior !== valorNuevo) {
      cambios[campo] = { antes: valorAnterior, despues: valorNuevo };
    }
  }

  if (!Object.keys(cambios).length) return null;

  const datos = {
    cardId, accion, origen, usuarioId, usuarioNombre, cambios,
  };
  return transaction
    ? LoyaltyCardAuditLog.create(datos, { transaction })
    : LoyaltyCardAuditLog.create(datos);
}

/** Historial de cambios de catálogo de una tarjeta, más reciente primero. */
async function listarHistorialCambios(cardId) {
  return LoyaltyCardAuditLog.findAll({ where: { cardId }, order: [['fecha', 'DESC']] });
}

/**
 * Reimpresión del comprobante de "Pago de comisiones" (2026-12-04, pedido explícito del usuario:
 * "un contador para saber cuántas veces se ha estado reimprimiendo" + "el detalle de quién" —
 * visible SOLO en esta auditoría, nunca en el historial de movimientos). No es un cambio de campo
 * de catálogo como el resto de este log (no pasa por `registrarCambioTarjeta`, que exige un
 * `antes`/`despues` reales): acá el "cambio" es el contador mismo, que se resuelve CONTANDO las
 * filas previas de esta misma acción — sin columna de contador dedicada en ninguna tabla, el
 * conteo de filas de auditoría ya es la fuente de verdad (mismo criterio append-only/inmutable que
 * el resto de este log).
 *
 * `folioComprobante` (no `movimientoId`) es la llave de conteo: es la secuencia dedicada
 * `pago_comisiones_folio_seq` (ver registrarPagoComisiones en loyalty-ledger.service.js) — ÚNICA
 * en todo el sistema, nunca se repite entre tarjetas, así que basta para identificar "este
 * comprobante" sin necesitar `cardId` ni `movimientoId` en el filtro. La containment de Postgres
 * (`cambios @> {...}`, vía `Op.contains`) matchea anidado: filtrar por
 * `{ folioComprobante: { despues: X } }` encuentra las filas cuyo `cambios.folioComprobante.despues`
 * es exactamente X, sin tocar el resto de la estructura.
 */
async function registrarReimpresionComprobante({
  cardId, folioComprobante, usuarioId = null, usuarioNombre = null,
} = {}) {
  const vecesPrevias = await LoyaltyCardAuditLog.count({
    where: {
      accion: 'reimpresion_comprobante',
      cambios: { [Op.contains]: { folioComprobante: { despues: folioComprobante } } },
    },
  });

  return LoyaltyCardAuditLog.create({
    cardId,
    accion: 'reimpresion_comprobante',
    origen: 'numo',
    usuarioId,
    usuarioNombre,
    cambios: {
      folioComprobante: { antes: null, despues: folioComprobante },
      numeroReimpresion: { antes: vecesPrevias, despues: vecesPrevias + 1 },
    },
  });
}

module.exports = { registrarCambioTarjeta, listarHistorialCambios, registrarReimpresionComprobante };
