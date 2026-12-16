'use strict';

const EstadoCuentaAuditLog = require('./EstadoCuentaAuditLog.model');
const ConciliacionRealRun = require('./ConciliacionRealRun.model');
const { logger } = require('../../shared/utils/logger');

// Escribe el snapshot crudo del estado de cuenta recién parseado, DESACOPLADO
// de correrConciliacion (ConciliacionRealRun): nunca lanza, para que un fallo
// de este log jamás bloquee ni revierta la conciliación real. El caller
// (bank.routes.js) lo invoca ANTES de correrConciliacion, así que el registro
// sobrevive incluso si la corrida de negocio después falla o es rechazada por
// el mutex (409 por carrera, ConflictError, etc.) — ver EstadoCuentaAuditLog.model.js.
async function registrarAuditoriaEstadoCuenta(banco, year, month, lineas, usuario, archivo = null) {
  try {
    await EstadoCuentaAuditLog.create({
      banco,
      year,
      month,
      archivo: { nombre: archivo?.nombre ?? null, sha256: archivo?.sha256 ?? null },
      usuario: { userId: usuario?._id ?? null, nombre: usuario?.nombre ?? null },
      totalLineas: lineas.length,
      lineas,
    });
  } catch (err) {
    logger.warn(`[estado-cuenta-auditoria] no se pudo registrar la auditoría de ${banco} ${year}-${month}: ${err.message}`);
  }
}

// Solo advertencia, nunca bloquea (decisión explícita del usuario): si el
// mismo archivo (mismo sha256, sin importar banco/mes) ya se subió en una
// corrida anterior, el caller informa al usuario pero deja correr la
// conciliación igual — necesario para re-correr un mismo estado de cuenta
// tras un fix del clasificador, como el de conciliacion-matching.pure.js.
async function buscarArchivoDuplicado(sha256) {
  if (!sha256) return null;
  const corridaPrevia = await ConciliacionRealRun
    .findOne({ 'archivo.sha256': sha256 })
    .sort({ createdAt: -1 })
    .lean();
  if (!corridaPrevia) return null;
  return {
    runId: corridaPrevia.runId,
    banco: corridaPrevia.banco,
    year: corridaPrevia.year,
    month: corridaPrevia.month,
    fecha: corridaPrevia.createdAt,
  };
}

module.exports = { registrarAuditoriaEstadoCuenta, buscarArchivoDuplicado };
