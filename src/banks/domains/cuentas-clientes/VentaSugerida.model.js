'use strict';

const mongoose = require('mongoose');

/**
 * Venta sugerida para un depósito no identificado (Reportes › Cuentas y clientes,
 * 2026-12-10): la(s) cuenta(s) por cobrar con saldo en Kore del cliente probable
 * que cuadran con el importe del depósito. Se precalcula (Kore tarda ~10 s por
 * cliente) cada 2 horas en horario de oficina, de noche y al recalcular. Solo es
 * sugerencia: la liga se sigue haciendo en Bancos.
 */
const cuentaSchema = new mongoose.Schema({
  id: String, remision: String, factura: String, fecha: String,
  total: Number, saldo: Number, almacen: String,
  // Pronto pago vigente en Kore: saldo con el descuento (SaldoActualCalculado) y de cuánto es
  conDescuento: { type: new mongoose.Schema({ saldo: Number, monto: Number, porcentaje: Number, politica: String, vencido: Boolean }, { _id: false }), default: null },
}, { _id: false });

const ventaSugeridaSchema = new mongoose.Schema({
  movId:     { type: String, required: true, unique: true },
  deposito:  { type: Number, required: true },
  rfc:       { type: String, default: null },
  nombre:    { type: String, default: null },
  // 'saldo' = una cuenta cuyo saldo cuadra · 'total' = una cuyo total cuadra ·
  // 'suma' = varias cuentas cuyos saldos suman el depósito · 'descuento' = una cuyo saldo con
  // el descuento de pronto pago cuadra · 'descuento_vencido' = con pronto pago a todas, también a las
  // que ya no lo tenían (cuenta.conDescuento.vencido) · null = ninguna cuadra
  // 'importe_unico' = sin cliente probable: la única cuenta pendiente de todo Kore con ese saldo
  // 'plataforma' = depósito de Shopify / Stripe: venta(s) en línea de Kore menos la comisión
  tipo:      { type: String, enum: ['saldo', 'total', 'suma', 'descuento', 'descuento_vencido', 'plataforma', 'importe_unico', null], default: null },
  cuentas:   { type: [cuentaSchema], default: [] },
  // Sin coincidencia exacta: las cuentas cuyo saldo se acerca al depósito (las 3 más cercanas),
  // de la más cercana a la más lejana, con la diferencia (depósito − saldo).
  aproximadas: { type: [new mongoose.Schema({ cuenta: cuentaSchema, dif: Number, porDescuento: { type: Boolean, default: false } }, { _id: false })], default: [] },
  // Otras combinaciones que también cuadran (para avisar que hay más de una opción)
  alternativas: { type: Number, default: 0 },
  // Solo tipo 'plataforma': procesador, total de las ventas, comisión ($ y %) y, si no hubo
  // ventas sueltas que cuadren, el tramo de días seguidos.
  plataforma: { type: mongoose.Schema.Types.Mixed, default: null },
  // Calculada solo por importe, sin cliente probable (2026-12-29, venta-por-importe.js)
  porImporte: { type: Boolean, default: false },
  advertencia:  { type: String, default: null },
  // Posible anticipo (2026-12-14): ningún cliente probable tiene cuentas con saldo en Kore.
  sinPendientes: { type: Boolean, default: false },
  calculadoEn:  { type: Date, default: null },
}, { collection: 'cuentas_clientes_ventas_sugeridas' });

module.exports = mongoose.model('VentaSugerida', ventaSugeridaSchema);
