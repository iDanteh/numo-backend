'use strict';

const mongoose = require('mongoose');

/**
 * Catálogo de clientes de Kore (Reportes › Cuentas y clientes, 2026-12-11): se carga
 * desde el Excel "Clientes-ids" (id, Nombrecte / razón social, RFC). Sirve para
 * encontrar al cliente por el nombre del emisor de Banamex cuando esa cuenta nunca se
 * había identificado, y el RFC de un PersonaId de Kore. Cada carga reemplaza todo.
 */
const clienteSchema = new mongoose.Schema({
  kid:      { type: String, index: true },   // id de persona en Kore
  nombre:   { type: String, required: true },
  rfc:      { type: String, default: null, index: true },
  palabras: { type: [String], index: true }, // nombre normalizado, sin palabras vacías
  // Para duplicados (2026-12-11): palabras EN ORDEN (al revés es otra persona: DAVID GARCIA
  // MARTINEZ ≠ DAVID MARTINEZ GARCIA) y nombres basura ("0 0", "X X", "CC C").
  clave:    { type: String, index: true },
  nombreInvalido: { type: Boolean, default: false, index: true },
}, { collection: 'clientes_catalogo', versionKey: false });

const cargaSchema = new mongoose.Schema({
  en:      { type: Date, required: true },
  por:     { type: String, default: null },
  archivo: { type: String, default: null },
  total:   { type: Number, default: 0 },
}, { collection: 'clientes_catalogo_cargas', versionKey: false });

module.exports = {
  ClienteCatalogo: mongoose.model('ClienteCatalogo', clienteSchema),
  CatalogoCarga:   mongoose.model('ClienteCatalogoCarga', cargaSchema),
};
