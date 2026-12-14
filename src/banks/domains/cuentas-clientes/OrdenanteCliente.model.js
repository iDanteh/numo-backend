'use strict';

const mongoose = require('mongoose');

/**
 * Rastro cuenta → cliente (Reportes › Cuentas y clientes, 2026-12-10): una
 * cuenta / CLABE / nombre del emisor (ver huella-ordenante.js) que pagó facturas
 * de un cliente (RFC del receptor de la factura). Un documento por huella y
 * cliente. Se arma con todos los depósitos ya ligados a facturas y se actualiza
 * cada noche; NUNCA se borra (si después se desliga un depósito, el rastro que
 * ya se vio queda).
 */
const ordenanteClienteSchema = new mongoose.Schema({
  clave:      { type: String, required: true },          // BBVA-CTA:0479381945 · CLABE:… · EMISOR:…
  tipo:       { type: String, enum: ['cuenta', 'clabe', 'emisor', 'referencia', 'netcash'], required: true },
  valor:      { type: String, required: true },
  banco:      { type: String, default: null },           // banco donde se recibió
  rfc:        { type: String, required: true },
  nombre:     { type: String, default: null },
  depositos:  { type: Number, default: 0 },              // depósitos ligados a facturas de este cliente
  total:      { type: Number, default: 0 },              // suma de esos depósitos
  primerPago: { type: Date, default: null },
  ultimoPago: { type: Date, default: null },
  facturas:   { type: [String], default: [] },           // serie-folio (las más recientes)
  actualizadoEn: { type: Date, default: null },
}, { timestamps: true, collection: 'ordenante_clientes' });

ordenanteClienteSchema.index({ clave: 1, rfc: 1 }, { unique: true });
ordenanteClienteSchema.index({ rfc: 1 });
ordenanteClienteSchema.index({ ultimoPago: -1 });

module.exports = mongoose.model('OrdenanteCliente', ordenanteClienteSchema);
