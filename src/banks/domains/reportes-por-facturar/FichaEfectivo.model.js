'use strict';
const mongoose = require('mongoose');

/**
 * Ficha de efectivo GUARDADA (2026-11-05, Reportes › Fichas de efectivo): se
 * guarda al imprimir, con folio propio, banco, denominaciones y el DETALLE de
 * cada venta / cobro / salida que la forma, para no perder el rastro venta →
 * factura o global → ficha. Una caja (serie + día) solo puede estar en UNA
 * ficha vigente; cancelar la ficha libera sus cajas.
 */
const montosSchema = new mongoose.Schema({
  efectivoFacturado:   Number,
  consignacionFacturada: Number, // 2026-11-25
  efectivoPorFacturar: Number,
  // 2026-11-26: cobro de una remisión de otra sucursal SIN factura (no suma hasta que se facture).
  cobroOtraSucursalSinFactura: Number,
  // 2026-12-28: cobro cuya factura está cancelada y no tiene otra vigente (no suma; renglón propio).
  facturaCancelada:    Number,
  miscelaneaEfectivo:  Number,
  cobranzaEfectivo:    Number,
  abonosEfectivo:      Number,
  cobroOtraSucursal:   Number,
  devoluciones:        Number,
  pagoGastos:          Number, // 2026-11-26 (PG)
  pagoViaticos:        Number, // 2026-11-26 (PV)
  retiroEfectivo:      Number,
  faltante:            Number,
  depositoEfectivo:    Number,
  saldoFavor:          Number,
  // 2026-11-26: BN que Kore aplica al timbrar la global (la factura sale por menos de lo cobrado).
  bonificacionGlobal:  Number,
  // 2026-11-27: devolución antes de timbrar la global que quedó como saldo a favor (efectivo en caja sin factura).
  saldoFavorDevolucion: Number,
  // 2026-12-14: retiro por devolución / cancelación de una venta sin factura (no se resta).
  devolucionSinFactura: Number,
  // 2026-11-27: todo el efectivo que entró a la caja en el día (con y sin factura, antes de BN y salidas).
  efectivoCobrado:     Number,
  // 2026-11-27: "Recibí efectivo" (lo cobrado del día): mostrador / cobranza / otras sucursales.
  recibidoMostrador:   Number,
  recibidoCobranza:    Number,
  recibidoOtrasSucursales: Number,
  recibidoDiasAnteriores: Number, // 2026-11-27: cobrado antes, facturado (global timbrada) hoy
  mostradorKoreEfectivo: Number,  // 2026-11-27: facturado en efectivo de las globales propias con cobros del día
  contadoFacturadoEfectivo: Number, // 2026-11-30: efectivo del día con factura individual (hoja CONTADO FACTURADO)
  pendienteFacturarEfectivo: Number, // 2026-12-23: mostrador cobrado ese día y aún sin factura (Recibí efectivo)
  // 2026-12-17: dotaciones de caja (transferencias entre cajas de Kore), solo informativas.
  dotacionFondo:       Number,
  regresoFondo:        Number,
  dotacionGastos:      Number,
  dotacionViaticos:    Number,
  // 2026-12-17 (botón "Ventas"): venta quitada de otra ficha que suma aquí / venta quitada (informativo).
  ventaAgregada:       Number,
  ventaQuitada:        Number,
  totalEntregar:       Number,
}, { _id: false });

const corteSchema = new mongoose.Schema({
  serie: String,
  dia:   String,
}, { _id: false, strict: false });

const detalleSchema = new mongoose.Schema({
  dia:         String,
  serie:       String,
  concepto:    String,
  remision:    String,
  factura:     String,
  facturaUuid: String,
  esGlobal:    Boolean,
  // La venta estaba sin factura al hacer la ficha y se facturó después (Anexo › Actualizar, 2026-11-06).
  facturadaDespues: Boolean,
  cliente:     String,
  cobro:       String,
  origen:      String,
  usuario:     String,
  fecha:       Date,
  importe:     Number,
  // Tipo de venta en Kore y saldo de la cuenta después del cobro (2026-11-25/26): el anexo
  // separa la consignación sin factura con saldo pendiente de la que quedó en saldo 0.
  tipoVenta:    String,
  saldoDespues: Number,
  // 2026-11-26: cobro sin factura que ampara una global de un día posterior — el día del cobro
  // va como sin factura (facturaPosterior / facturaPosteriorDia) y en la ficha del día de la
  // global suma con el día en que se cobró (cobradoEl).
  // Importe facturado del cobro = cobrado − BN de la global (2026-11-26); es lo que suma.
  facturado:           Number,
  facturaPosterior:    String,
  facturaPosteriorDia: String,
  cobradoEl:           String,
  // 2026-12-28: factura cancelada que tenía la venta (sin otra vigente).
  facturaCanceladaFolio: String,
  facturaCanceladaUuid:  String,
  // Fecha de creación de la remisión en Kore (la pide /cuentas-pendientes): para revisar
  // después si un cobro de otra sucursal sin factura ya se facturó (2026-11-26).
  remisionCreada:      Date,
  // 2026-11-27: devolución sobre el pago antes de timbrar la global (DEV-… en Kore): lo que se
  // regresó en efectivo, lo que sigue a favor del cliente, y en el renglón de la remisión pagada
  // con ese saldo a favor, de qué remisión salió.
  devolucion:            Number,
  devolucionReembolsada: Number,
  saldoFavorPendiente:   Number,
  saldoFavorDe:          String,
  // 2026-12-14: devolución / cancelación (DEV-… / CAC-…) de un retiro RETD
  devolucionDe:          String,
  // 2026-12-01: renglón de "Recibí efectivo" (recibidoCobranza, recibidoOtrasSucursales, contadoFacturadoEfectivo…).
  recibi:                String,
  // 2026-12-17 (botón "Ventas"): por qué se quitó o de qué venta quitada viene el renglón agregado.
  motivo:                String,
  // Venta agregada: por qué se agregó (2026-12-17).
  motivoAgregar:         String,
  conceptoOriginal:      String,
  // Venta retirada: el renglón de "Recibí efectivo" que tenía, por si regresa a su ficha (2026-12-28).
  recibiOriginal:        String,
  ventaQuitadaId:        String,
  // 2026-12-22 (permiso mover): venta movida de categoría — de cuál, por qué, quién y cuándo.
  conceptoMovidoDe:      String,
  motivoMover:           String,
  movidaPor:             String,
  movidaEn:              Date,
  // 2026-12-30: la venta también se pagó con otra forma (transferencia, depósito…). Solo informa.
  // { pagos: [{ forma, importe, fecha, movimiento, idNumo, totalDeposito }], ajustes: [{ tipo, folio, fecha, importe }], saldadaEl }
  pagoMixto:             { type: mongoose.Schema.Types.Mixed, default: undefined },
}, { _id: false });

const denominacionSchema = new mongoose.Schema({
  tipo:     String,
  valor:    Number,
  cantidad: Number,
  importe:  Number,
}, { _id: false });

const fichaEfectivoSchema = new mongoose.Schema({
  /** 5 dígitos = mes (2) + consecutivo del mes (3): 11001, 11002… (2026-11-05). Único por año. */
  folio:          { type: Number, required: true, min: 1, max: 99999 },
  /** Año (México) en que se guardó: el folio solo es único dentro del año. */
  anio:           { type: Number, default: null },
  rfc:            { type: String, required: true },
  centroCostoId:  { type: Number, default: null },
  sucursal:       { type: String, default: null },
  series:         [String],
  fechaInicio:    String,
  fechaFin:       String,
  /** `SERIE|YYYY-MM-DD` de cada caja incluida. */
  cajas:          [String],
  /** Uno o varios bancos (2026-11-05) con lo que se deposita en cada uno. */
  bancos:         [new mongoose.Schema({ banco: String, numeroCuenta: String, importe: Number }, { _id: false })],
  sucursalBanco:  { type: String, default: null },
  denominaciones: [denominacionSchema],
  totalContado:   Number,
  diferencia:     Number,
  totales:        montosSchema,
  // 2026-11-26: el retiro de efectivo (RETEF) es informativo, no resta (fichas anteriores: sí restaba).
  retiroEfectivoInformativo: { type: Boolean, default: false },
  // 2026-12-17: devoluciones, gastos, viáticos y faltante ya no restan (leyenda). Fichas anteriores: sí restaban.
  salidasInformativas: { type: Boolean, default: false },
  cortes:         [corteSchema],
  detalle:        [detalleSchema],
  // Ventas que SUMAN a lo que se deposita (2026-12-17, pedido del usuario: "para que bancos pueda matchear
  // de manera correcta se asocie a solo las ventas que suman a lo que se depositará"). El detalle conserva
  // toda la información (informativos, sin factura, retiradas…); aquí van solo los renglones que suman al
  // total a depositar. cuadra = su suma es igual a totales.totalEntregar (fichas guardadas antes del
  // 2026-12-17 restaban gastos / viáticos / faltante y pueden no cuadrar).
  deposito: {
    ventas: [new mongoose.Schema({
      dia: String, serie: String, concepto: String, remision: String, factura: String, facturaUuid: String,
      esGlobal: Boolean, cliente: String, cobro: String, cobradoEl: String, importe: Number,
    }, { _id: false })],
    total:  { type: Number, default: null },
    cuadra: { type: Boolean, default: null },
  },
  // Ventas movidas de categoría (2026-12-22, pedido del usuario): solo cambia el renglón, no el total.
  // ↻ Actualizar las vuelve a aplicar; al cancelar la ficha se quedan aquí como historial.
  movidas: [new mongoose.Schema({
    serie: String, dia: String, remision: String, cobro: String, factura: String, cliente: String, importe: Number,
    de: String, a: String, motivo: String, por: { id: String, nombre: String }, en: Date,
  }, { _id: false })],
  // Conciliación manual (2026-12-30, pedido del usuario): se acepta el faltante (o sobrante) contra los depósitos.
  // Vale mientras la diferencia sea la que se aceptó; el historial guarda cada vez que se concilió o se deshizo.
  conciliacionManual: {
    type: new mongoose.Schema({
      diferencia: Number, total: Number, cubierto: Number, motivo: String, por: { id: String, nombre: String }, en: Date,
    }, { _id: false }),
    default: null,
  },
  conciliacionHistorial: [new mongoose.Schema({
    accion: { type: String, enum: ['conciliar', 'deshacer'] },
    diferencia: Number, total: Number, cubierto: Number, motivo: String, por: { id: String, nombre: String }, en: Date,
  }, { _id: false })],
  anexoActualizadoEn: { type: Date, default: null },
  estado:         { type: String, enum: ['vigente', 'cancelada'], default: 'vigente' },
  creadoPor:      { id: String, nombre: String },
  canceladaPor:   { id: String, nombre: String },
  // Actualizar (2026-12-10, pedido del usuario): se recalcula con los datos actuales; queda quién y cuándo.
  actualizadaEn:  { type: Date, default: null },
  actualizadaPor: { id: String, nombre: String },
  actualizaciones: [new mongoose.Schema({
    en: Date, por: { id: String, nombre: String }, totalAntes: Number, totalDespues: Number,
  }, { _id: false })],
  canceladaEn:    { type: Date, default: null },
  motivoCancelacion: { type: String, default: null },
}, { timestamps: true, collection: 'fichas_efectivo' });

fichaEfectivoSchema.index({ anio: 1, folio: 1 }, { unique: true });
fichaEfectivoSchema.index({ rfc: 1, estado: 1, cajas: 1 });
fichaEfectivoSchema.index({ rfc: 1, 'detalle.remision': 1 });
fichaEfectivoSchema.index({ rfc: 1, 'detalle.factura': 1 });
fichaEfectivoSchema.index({ rfc: 1, createdAt: -1 });

module.exports = mongoose.model('FichaEfectivo', fichaEfectivoSchema);
