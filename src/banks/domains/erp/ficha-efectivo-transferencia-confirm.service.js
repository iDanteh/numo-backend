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
// AJUSTE 2026-12-17 (pedido explícito del usuario, caso real: una ficha de $395,475.00 se
// depositó en 2 exhibiciones porque no entraba en una sola boleta) — acepta 1 a MAX_COMBINACION
// BankMovement (ver ficha-efectivo-transferencia-match.service.js), igual que
// caja-transferencia-confirm.service.js admitía 1 o 2. saldoPagadoTotal/saldoPagado/total se
// setean al monto de CADA movimiento (no al importe total de la ficha) para que
// aplicarLogicaErp() compute saldoErp === bankAmount de ESE movimiento y lo marque
// 'identificado' — necesario incluso en un split, donde cada movimiento cubre solo una parte.
//
// CORRECCIÓN 2026-12-17 (bug real reportado por el usuario): el erpId sintético ya NO lleva
// bancoIndex — 1 match es por FICHA completa, no por banco (ver FichaEfectivoMatch.model.js).
//
// AJUSTE 2026-12-17 #2 (pedido explícito del usuario): a diferencia de 'transferencia-caja'
// (donde "ficha" es un folio FÍSICO que nadie conoce hasta que alguien lo escribe a mano, sin
// ningún documento digital de respaldo), acá YA sabemos exactamente qué Ficha de efectivo
// explica el depósito — es el propio match.fichaEfectivoId. Pedirle al usuario que lo
// vuelva a tipear en el modal ("Paso 1 · Nº ficha") es redundante y, peor, dejaba la columna
// "IDS ERP" de banks.component.html en "—" hasta que alguien lo hiciera a mano. Se autocompleta
// `ficha` (mov.ficha/fichaBy/fichaNombre/fichaAt, el mismo campo que erp-modal.component.ts
// llena con setFicha()) al confirmar, con el folio REAL de la ficha — el modal/columna lo
// muestran igual que si lo hubiera tecleado el usuario, solo que ya no hace falta pedírselo
// (ver fichaObligatoriaCompleta en erp-modal.component.ts, que ahora solo exige el comprobante
// para este origen).

const BankMovement = require('../banks/BankMovement.model');
const FichaEfectivoMatch = require('./FichaEfectivoMatch.model');
const { setErpIds, ERP_TOLERANCE } = require('../banks/bank.service');
const { esCategoriaDepositoEfectivo, MAX_COMBINACION } = require('./ficha-efectivo-transferencia-match.service');
const { NotFoundError, BadRequestError, ConflictError } = require('../../shared/errors/AppError');
const { emitToBanco, emitToAll } = require('../../shared/socket');
const mongoose = require('mongoose');

function _erpIdSintetico(match) {
  return `FICHA-${match.fichaEfectivoId}`;
}

async function _confirmarConSesion(match, movimientos, user, session) {
  const erpId = _erpIdSintetico(match);
  // Mismo formato ya usado en todo el resto de la UI para una Ficha de efectivo real
  // (ver banks.component.html: "Ficha {{link.folio}}/{{link.anio}}").
  const fichaFields = {
    ficha:       `${match.folio}/${match.anio}`,
    fichaBy:     user?._id ?? user?.auth0Sub ?? null,
    fichaNombre: user?.nombre ?? null,
    fichaAt:     new Date(),
  };
  const actualizados = [];

  for (const mov of movimientos) {
    // eslint-disable-next-line no-await-in-loop
    const updated = await setErpIds(mov._id, [{
      erpId,
      origen:           'ficha-efectivo-transferencia',
      saldoPagadoTotal: mov.deposito,
      saldoPagado:      mov.deposito,
      total:            mov.deposito,
    }], user, { session });

    // setErpIds ya persistió erpLinks/status (ver su propio comentario, devuelve solo un
    // subconjunto de campos) — acá solo agregamos ficha/fichaBy/fichaNombre/fichaAt, que
    // esa función no toca. Update independiente, misma sesión/transacción.
    const fichaQuery = BankMovement.updateOne({ _id: mov._id }, { $set: fichaFields });
    // eslint-disable-next-line no-await-in-loop
    await (session ? fichaQuery.session(session) : fichaQuery);

    actualizados.push({ ...updated, ...fichaFields });
  }

  await FichaEfectivoMatch.updateOne(
    { _id: match._id },
    {
      $set: {
        estatusMatch: 'matcheada',
        confirmadoPor: { userId: user?._id ?? null, nombre: user?.nombre || user?.email || null },
        confirmadoEn: new Date(),
        movementIdsConfirmados: movimientos.map(m => m._id),
      },
    },
    { session },
  );

  return actualizados;
}

// Confirma el match: debe estar 'pendiente', movementIds son 1 a MAX_COMBINACION BankMovement
// que el usuario eligió desde la bandeja — se RE-VALIDAN server-side contra el match real,
// nunca se confía en que el cliente mandó un candidato válido (elegibilidad + suma de monto).
async function confirmarMatch(matchId, movementIds, user) {
  const ids = [...new Set((movementIds ?? []).map(String))];
  if (ids.length < 1 || ids.length > MAX_COMBINACION) {
    throw new BadRequestError(`Se requiere de 1 a ${MAX_COMBINACION} movementIds.`);
  }

  const match = await FichaEfectivoMatch.findById(matchId);
  if (!match) throw new NotFoundError('Match de Ficha de efectivo');
  if (match.estatusMatch !== 'pendiente') {
    throw new ConflictError(`Este match ya no está pendiente (estatusMatch=${match.estatusMatch}).`);
  }

  const movimientos = await BankMovement.find({ _id: { $in: ids } });
  if (movimientos.length !== ids.length) {
    throw new NotFoundError('Uno o más movimientos bancarios');
  }
  for (const mov of movimientos) {
    if (!esCategoriaDepositoEfectivo(mov.categoria)) {
      throw new ConflictError(`El movimiento ${mov._id} no es Depósito en efectivo.`);
    }
    if ((mov.erpLinks ?? []).length > 0) {
      throw new ConflictError(`El movimiento ${mov._id} ya tiene un ID ERP vinculado — puede que otro usuario ya lo haya usado.`);
    }
  }

  const suma = movimientos.reduce((acc, m) => acc + (m.deposito ?? 0), 0);
  if (Math.abs(suma - match.importe) > ERP_TOLERANCE) {
    throw new ConflictError(
      `La suma de los movimientos elegidos (${suma}) no coincide con el importe de la ficha (${match.importe}).`,
    );
  }

  let session = null;
  let actualizados;
  try {
    session = await mongoose.connection.startSession();
    session.startTransaction();
    actualizados = await _confirmarConSesion(match, movimientos, user, session);
    await session.commitTransaction();
  } catch (err) {
    if (session?.inTransaction?.()) {
      try { await session.abortTransaction(); } catch (_) { /* ignorar */ }
    }
    const sinSoporteTransacciones = err.code === 20
      || /transaction numbers are only allowed/i.test(err.message);
    if (!sinSoporteTransacciones) throw err;
    // Mongo standalone (sin replica set) — mismo fallback que caja-transferencia-confirm.service.js.
    actualizados = await _confirmarConSesion(match, movimientos, user, null);
  } finally {
    if (session) {
      try { await session.endSession(); } catch (_) { /* ignorar */ }
    }
  }

  for (const updated of actualizados) {
    emitToBanco(updated.banco, 'bank:movement:updated', updated);
    // Señal cross-banco (mismo criterio que caja-transferencia-confirm.service.js) para que la
    // bandeja de "pendientes de ficha" se autorefresque.
    emitToAll('bank:ficha-pendiente:changed', { movementId: updated._id });
  }

  return { match: { ...match.toObject(), estatusMatch: 'matcheada' }, movimientos: actualizados };
}

module.exports = { confirmarMatch };
