'use strict';

// ficha-efectivo-transferencia-confirm.service.js — reemplazo de caja-transferencia-confirm.service.js
// (2026-12-17, roadmap avisado por el usuario). Mismo mecanismo EXACTO: reusa setErpIds()
// (bank.service.js) con un erpId sintético (FICHA-<fichaEfectivoId> en vez de CAJA-<koreId>) y
// origen:'ficha-efectivo-transferencia' — string NUEVO y DISTINTO de 'ficha-efectivo-manual'
// (ese es el link manual que YA convive con CxC en erp-modal, ver
// arquitectura-erp-modal-fichas-efectivo); este es exclusivo y dispara modoSoloFicha (oculta
// CxC), misma razón de fondo que 'transferencia-caja': si el depósito ya lo explica una Ficha
// de efectivo, no hay CxC real que vincular ahí.
//
// Solo 1 BankMovement por match (a diferencia del original, que admitía 1 o 2 — acá no aplica
// el caso de split: el importe de la ficha es un monto fijo, no hay "transferencia grande" que
// requiera partirse en 2 depósitos).
//
// CORRECCIÓN 2026-12-17 (bug real reportado por el usuario): el erpId sintético ya NO lleva
// bancoIndex — 1 match es por FICHA completa, no por banco (ver FichaEfectivoMatch.model.js).

const BankMovement = require('../banks/BankMovement.model');
const FichaEfectivoMatch = require('./FichaEfectivoMatch.model');
const { setErpIds, ERP_TOLERANCE } = require('../banks/bank.service');
const { esCategoriaDepositoEfectivo } = require('./ficha-efectivo-transferencia-match.service');
const { NotFoundError, BadRequestError, ConflictError } = require('../../shared/errors/AppError');
const { emitToBanco, emitToAll } = require('../../shared/socket');
const mongoose = require('mongoose');

function _erpIdSintetico(match) {
  return `FICHA-${match.fichaEfectivoId}`;
}

async function _confirmarConSesion(match, movimiento, user, session) {
  const erpId = _erpIdSintetico(match);

  const actualizado = await setErpIds(movimiento._id, [{
    erpId,
    origen:           'ficha-efectivo-transferencia',
    saldoPagadoTotal: movimiento.deposito,
    saldoPagado:      movimiento.deposito,
    total:            movimiento.deposito,
  }], user, { session });

  await FichaEfectivoMatch.updateOne(
    { _id: match._id },
    {
      $set: {
        estatusMatch: 'matcheada',
        confirmadoPor: { userId: user?._id ?? null, nombre: user?.nombre || user?.email || null },
        confirmadoEn: new Date(),
        movementIdConfirmado: movimiento._id,
      },
    },
    { session },
  );

  return actualizado;
}

// Confirma el match: debe estar 'pendiente', movementId es el BankMovement que el usuario
// eligió desde la bandeja — se RE-VALIDA server-side contra el match real, nunca se confía en
// que el cliente mandó un candidato válido (elegibilidad + monto).
async function confirmarMatch(matchId, movementId, user) {
  if (!movementId) throw new BadRequestError('Se requiere movementId.');

  const match = await FichaEfectivoMatch.findById(matchId);
  if (!match) throw new NotFoundError('Match de Ficha de efectivo');
  if (match.estatusMatch !== 'pendiente') {
    throw new ConflictError(`Este match ya no está pendiente (estatusMatch=${match.estatusMatch}).`);
  }

  const movimiento = await BankMovement.findById(movementId);
  if (!movimiento) throw new NotFoundError('Movimiento bancario');
  if (!esCategoriaDepositoEfectivo(movimiento.categoria)) {
    throw new ConflictError(`El movimiento ${movimiento._id} no es Depósito en efectivo.`);
  }
  if ((movimiento.erpLinks ?? []).length > 0) {
    throw new ConflictError(`El movimiento ${movimiento._id} ya tiene un ID ERP vinculado — puede que otro usuario ya lo haya usado.`);
  }
  if (Math.abs((movimiento.deposito ?? 0) - match.importe) > ERP_TOLERANCE) {
    throw new ConflictError(
      `El monto del movimiento (${movimiento.deposito}) no coincide con el importe del banco en la ficha (${match.importe}).`,
    );
  }

  let session = null;
  let actualizado;
  try {
    session = await mongoose.connection.startSession();
    session.startTransaction();
    actualizado = await _confirmarConSesion(match, movimiento, user, session);
    await session.commitTransaction();
  } catch (err) {
    if (session?.inTransaction?.()) {
      try { await session.abortTransaction(); } catch (_) { /* ignorar */ }
    }
    const sinSoporteTransacciones = err.code === 20
      || /transaction numbers are only allowed/i.test(err.message);
    if (!sinSoporteTransacciones) throw err;
    // Mongo standalone (sin replica set) — mismo fallback que caja-transferencia-confirm.service.js.
    actualizado = await _confirmarConSesion(match, movimiento, user, null);
  } finally {
    if (session) {
      try { await session.endSession(); } catch (_) { /* ignorar */ }
    }
  }

  emitToBanco(actualizado.banco, 'bank:movement:updated', actualizado);
  // Señal cross-banco (mismo criterio que caja-transferencia-confirm.service.js) para que la
  // bandeja de "pendientes de ficha" se autorefresque.
  emitToAll('bank:ficha-pendiente:changed', { movementId: actualizado._id });

  return { match: { ...match.toObject(), estatusMatch: 'matcheada' }, movimiento: actualizado };
}

module.exports = { confirmarMatch };
