'use strict';

// ficha-efectivo-transferencia-descartar-manual.service.js — reemplazo de
// caja-transferencia-descartar-manual.service.js (2026-12-17, roadmap avisado por el usuario).
// Descarte MANUAL de un match 'pendiente' SIN candidatos: un contador puede saber, por fuera
// de este panel, que el depósito correspondiente ya fue identificado — NO vincula nada contra
// BankMovement, es puramente "sacar de la bandeja, no hay nada más que revisar acá".
//
// Re-valida SERVER-SIDE (nunca confiar en lo que el navegador ya cargó, mismo criterio que
// confirmarMatch()) que el match sigue sin candidatos ANTES de descartarlo — si apareció
// alguno desde que se cargó la bandeja, hay algo real que revisar, no se permite descartar a
// ciegas.

const FichaEfectivoBancoMatch = require('./FichaEfectivoBancoMatch.model');
const { buscarCandidatos } = require('./ficha-efectivo-transferencia-match.service');
const { NotFoundError, ConflictError } = require('../../shared/errors/AppError');

async function descartarManual(matchId, user) {
  const match = await FichaEfectivoBancoMatch.findById(matchId);
  if (!match) throw new NotFoundError('Match de Ficha de efectivo');
  if (match.estatusMatch !== 'pendiente') {
    throw new ConflictError(`Este match ya no está pendiente (estatusMatch=${match.estatusMatch}).`);
  }

  const candidatos = await buscarCandidatos(match);
  if (candidatos.length > 0) {
    throw new ConflictError('Este match ya tiene candidato(s) para revisar, no se puede descartar manualmente sin revisarlos primero.');
  }

  await FichaEfectivoBancoMatch.updateOne(
    { _id: match._id },
    {
      $set: {
        estatusMatch: 'descartada-manual',
        descartadoManualmentePor: { userId: user?._id ?? null, nombre: user?.nombre || user?.email || null },
        descartadoManualmenteEn: new Date(),
      },
    },
  );

  return {
    match: {
      ...(match.toObject ? match.toObject() : match),
      estatusMatch: 'descartada-manual',
    },
  };
}

module.exports = { descartarManual };
