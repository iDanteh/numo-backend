'use strict';
const mongoose = require('mongoose');

/**
 * Datos de una remisión de Kore que NO cambian (2026-10-29, reporte "Por
 * facturar"): cliente, tipo de pago y estatus ("POR FACTURAR", "TICKET
 * SENCILLO"… — Kore no lo cambia al facturar). Se guardan la primera vez que
 * se consultan en /cuentas-pendientes para no volver a preguntarle a Kore por
 * cada remisión en cada reporte (con cientos, Kore responde 429). El saldo y
 * la factura sí cambian: NO se guardan aquí.
 */
const koreRemisionSchema = new mongoose.Schema({
  rfc:                  { type: String, required: true },
  serie:                { type: String, required: true },
  folio:                { type: String, required: true },
  nombre:               { type: String, default: null },
  tipoPago:             { type: String, default: null },
  nombreTipoMovimiento: { type: String, default: null },
  consultadoEn:         { type: Date,   default: null },
  // Cuándo quedó en saldo 0 (2026-10-30): ya no cambia → no se vuelve a pedir el saldo.
  liquidadaEl:          { type: Date,   default: null },
  // Historial de abonos (2026-11-10, reporte "Por facturar"): ya liquidada no
  // cambia → no se vuelve a pedir. [{ fecha, movimiento, forma, importe, saldo, idNumo, … }]
  abonos:               { type: [mongoose.Schema.Types.Mixed], default: undefined },
  // Factura de Kore 'SERIE-FOLIO' (2026-12-16, reporte "Por facturar"): ya facturada no cambia → las
  // saldadas de días anteriores que siguen sin factura se arrastran sin volver a preguntar las facturadas.
  factura:              { type: String, default: null },
}, { timestamps: true, collection: 'kore_remisiones' });

koreRemisionSchema.index({ rfc: 1, serie: 1, folio: 1 }, { unique: true });

module.exports = mongoose.model('KoreRemision', koreRemisionSchema);
