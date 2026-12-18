'use strict';
const mongoose = require('mongoose');

// FichaEfectivoMatch — reemplazo de CajaTransferencia (2026-12-17, roadmap avisado por el
// usuario: deprecar "Transferencias entre cajas" en favor de sugerencias basadas en Fichas de
// efectivo). Mismo propósito: persistencia local del estado de matching contra BankMovement.
//
// CORRECCIÓN 2026-12-17 (bug real reportado por el usuario en su Mongo local): el diseño
// original era 1 match por CADA entrada de FichaEfectivo.bancos[] (bancoIndex), comparando
// contra bancos[].importe. Ese campo NUNCA se llena por el sistema — reportes-por-facturar.
// fichas-guardadas.js#guardar() lo crea siempre en `null` a propósito (decisión de Daniel,
// 2026-11-17: "ya no se elige banco ni se captura la denominación... se llena a mano" — es una
// columna en blanco en el PAPEL impreso para que el contador la escriba con pluma, jamás vuelve
// a la base de datos). Las 16 entradas que el usuario encontró en local tenían `importe:0` y por
// eso nunca matcheaban contra ningún depósito real.
//
// Ahora es 1 match por FICHA completa (no por banco): se compara contra
// `FichaEfectivo.totales.totalEntregar` (el único importe que sí existe digitalmente — mismo
// campo que ya usa ficha-efectivo-candidatas.service.js para el link manual), sin acotar a una
// cuenta específica (mismo criterio que el original con Kore: "un mismo depósito puede caer en
// cualquiera de los bancos manejados, no hay forma confiable de acotar").
//
// A diferencia de CajaTransferencia, acá NO hace falta sync externo (Kore) — FichaEfectivo ya
// vive local en Mongo (se guarda al imprimir la ficha) — ver ficha-efectivo-transferencia-sync.service.js.
const fichaEfectivoMatchSchema = new mongoose.Schema({
  // _id de FichaEfectivo como string (NO ref/populate — dominio separado del de Daniel,
  // mismo criterio que ficha-efectivo-candidatas.service.js: solo se lee, nunca se acopla).
  fichaEfectivoId: { type: String, required: true, unique: true, index: true },

  // Snapshot denormalizado de la ficha (evita releer FichaEfectivo en cada listado de la
  // bandeja) — se graba una sola vez al sincronizar (ver $setOnInsert en el servicio de sync),
  // nunca se actualiza después.
  folio:         { type: Number, default: null },
  anio:          { type: Number, default: null },
  sucursal:      { type: String, default: null },
  centroCostoId: { type: Number, default: null },
  // Lista informativa de los bancos que trae la ficha (para mostrar en la tarjeta de la
  // bandeja) — SIN importe por banco, porque ese campo no existe digitalmente (ver arriba).
  // El depósito real puede caer en cualquiera de estas cuentas, o en ninguna (otro banco).
  bancos:        [new mongoose.Schema({ banco: String, numeroCuenta: String }, { _id: false })],
  // El importe a matchear es SIEMPRE totales.totalEntregar de la ficha completa.
  importe:       { type: Number, required: true },
  fechaFin:      { type: String, default: null },

  // Estado interno del matching — nunca se toca desde el sync (ver $setOnInsert), solo se
  // setea al insertar, para que un re-sync no pise el resultado de un matching ya resuelto.
  estatusMatch: {
    type:    String,
    enum:    ['pendiente', 'matcheada', 'descartada', 'descartada-manual'],
    default: 'pendiente',
    index:   true,
  },

  // Trazabilidad de la confirmación humana.
  confirmadoPor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  confirmadoEn: { type: Date, default: null },
  // Array (no un solo ObjectId) — AJUSTE 2026-12-17 (pedido explícito del usuario, caso real:
  // una ficha depositada en 2+ exhibiciones porque no entraba en una sola boleta) — ver
  // MAX_COMBINACION en ficha-efectivo-transferencia-match.service.js. Mismo patrón que
  // CajaTransferencia.movementIdsConfirmados.
  movementIdsConfirmados: [{ type: mongoose.Schema.Types.ObjectId, ref: 'BankMovement' }],

  // Trazabilidad del descarte manual.
  descartadoManualmentePor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  descartadoManualmenteEn: { type: Date, default: null },
}, { timestamps: true, collection: 'ficha_efectivo_matches' });

module.exports = mongoose.model('FichaEfectivoMatch', fichaEfectivoMatchSchema);
