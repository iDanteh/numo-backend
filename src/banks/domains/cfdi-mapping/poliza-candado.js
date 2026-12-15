'use strict';

const mongoose = require('mongoose');
const os = require('os');

/**
 * Candado COMPARTIDO de generación de pólizas (2026-12-15, pedido del usuario: REFORMA 14-dic se
 * generó dos veces en paralelo — pólizas 2146 y 2147 idénticas). El candado en memoria de
 * `generarYGuardar` no alcanzaba: prod corre en cluster (3 procesos, desde 27-nov) y el segundo
 * clic caía en otro proceso. Se guarda en Mongo (las 4 ramas lo tienen; Redis no) con `_id` =
 * clave de la póliza: el segundo `insertOne` choca con el índice único.
 *
 * Mientras la generación corre se renueva cada minuto; si un proceso se cae a medias (despliegue,
 * reinicio), el candado deja de renovarse y a los 3 minutos se considera abandonado y se toma.
 */
const VIGENCIA_MS = 3 * 60 * 1000;
const RENOVAR_MS = 60 * 1000;

const schema = new mongoose.Schema({
  _id:      { type: String },              // clave de la póliza (rfc|tipo|ejercicio|periodo|sucursal|desde|hasta)
  desde:    { type: Date, required: true },
  expiraEn: { type: Date, required: true },
  usuario:  { type: String, default: null },
  proceso:  { type: String, default: null },
}, { collection: 'polizas_generacion_en_curso', versionKey: false });
// Limpieza automática de candados abandonados (además de la revisión de `expiraEn` al chocar).
schema.index({ expiraEn: 1 }, { expireAfterSeconds: 0 });

const Candado = mongoose.models.PolizaGeneracionEnCurso || mongoose.model('PolizaGeneracionEnCurso', schema);

const _esDuplicado = err => err?.code === 11000;

/**
 * Toma el candado de `clave`. Regresa una función para soltarlo, o `null` si otra generación
 * (en cualquier proceso) lo tiene vigente — en ese caso `ocupadoPor` trae quién y desde cuándo.
 */
async function tomar(clave, usuario = null) {
  const ahora = new Date();
  const doc = { _id: clave, desde: ahora, expiraEn: new Date(ahora.getTime() + VIGENCIA_MS), usuario, proceso: `${os.hostname()}:${process.pid}` };
  try {
    await Candado.create(doc);
  } catch (err) {
    if (!_esDuplicado(err)) throw err;
    // ¿Abandonado? Se reemplaza solo si sigue vencido (otro proceso pudo tomarlo en este instante).
    const r = await Candado.findOneAndUpdate({ _id: clave, expiraEn: { $lt: ahora } }, { $set: doc }, { new: true }).lean();
    if (!r) {
      const actual = await Candado.findById(clave).lean();
      return { soltar: null, ocupadoPor: actual };
    }
  }
  const renovar = setInterval(() => {
    Candado.updateOne({ _id: clave, proceso: doc.proceso }, { $set: { expiraEn: new Date(Date.now() + VIGENCIA_MS) } }).catch(() => {});
  }, RENOVAR_MS);
  renovar.unref?.();
  const soltar = async () => {
    clearInterval(renovar);
    await Candado.deleteOne({ _id: clave, proceso: doc.proceso }).catch(() => {});
  };
  return { soltar, ocupadoPor: null };
}

/** ¿Hay una generación vigente de `clave` en algún proceso? (sin tomar el candado) */
async function ocupado(clave) {
  const actual = await Candado.findById(clave).lean();
  return actual && actual.expiraEn > new Date() ? actual : null;
}

module.exports = { tomar, ocupado, VIGENCIA_MS, RENOVAR_MS, Candado };
