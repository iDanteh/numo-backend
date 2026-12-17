'use strict';

/**
 * Cálculo de la ficha de efectivo guardado 10 minutos (2026-12-17, pedido del usuario: "¿por qué tarda
 * tanto Guardando?"). Al GENERAR la ficha el servidor guarda lo que calculó; al "Guardar e imprimir"
 * dentro de esos 10 minutos usa ese cálculo (más las ventas quitadas / agregadas) en lugar de volver a
 * pedir todo a Kore. La pantalla solo manda el id: los números nunca vienen del navegador. Se guarda en
 * Mongo (no en memoria) porque el backend corre en varios procesos; Mongo lo borra solo (índice TTL).
 * Si no existe, ya venció, es de otro usuario o de otra sucursal / fechas, se recalcula como antes.
 */
const mongoose = require('mongoose');

const VIGENCIA_MS = 10 * 60 * 1000;

const fichaCalculoSchema = new mongoose.Schema({
  rfc:           { type: String, required: true },
  centroCostoId: { type: Number, required: true },
  fechaInicio:   { type: String, required: true },
  fechaFin:      { type: String, required: true },
  usuarioId:     { type: String, default: null },
  datos:         { type: mongoose.Schema.Types.Mixed, required: true },
  creadoEn:      { type: Date, default: Date.now, expires: Math.round(VIGENCIA_MS / 1000) },
}, { collection: 'fichas_calculos', minimize: false });

const FichaCalculo = mongoose.models.FichaCalculo || mongoose.model('FichaCalculo', fichaCalculoSchema);

// Mismo id que guarda la ficha (fichas-guardadas _usuario).
const _usuarioId = user => { const v = user?.dbId ?? user?._id ?? null; return v == null ? null : String(v); };

/** Guarda el cálculo y regresa su id (null si no se pudo: la ficha se guarda recalculando). */
async function guardarCalculo({ rfc, ficha, user }) {
  if (!ficha || ficha.incompleta) return null;
  try {
    const { yaEnFicha, ...datos } = ficha;
    const doc = await FichaCalculo.create({
      rfc, centroCostoId: Number(ficha.centroCostoId), fechaInicio: ficha.fechaInicio, fechaFin: ficha.fechaFin,
      usuarioId: _usuarioId(user), datos,
    });
    return String(doc._id);
  } catch {
    return null;
  }
}

/** El cálculo vigente que coincide con la ficha a guardar, o null. */
async function leerCalculo({ id, rfc, centroCostoId, fechaInicio, fechaFin, user }) {
  if (!id || !mongoose.isValidObjectId(id)) return null;
  const doc = await FichaCalculo.findOne({ _id: id, rfc }).lean().catch(() => null);
  if (!doc) return null;
  if (Date.now() - new Date(doc.creadoEn).getTime() > VIGENCIA_MS) return null;
  if (doc.centroCostoId !== Number(centroCostoId) || doc.fechaInicio !== fechaInicio || doc.fechaFin !== (fechaFin || fechaInicio)) return null;
  const uid = _usuarioId(user);
  if (!uid || doc.usuarioId !== uid) return null;
  return doc.datos;
}

/** Ya se usó para guardar: no se vuelve a usar. */
async function borrarCalculo(id) {
  if (id && mongoose.isValidObjectId(id)) await FichaCalculo.deleteOne({ _id: id }).catch(() => {});
}

module.exports = { guardarCalculo, leerCalculo, borrarCalculo, VIGENCIA_MS, FichaCalculo };
