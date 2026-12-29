'use strict';
const mongoose = require('mongoose');

// ConciliacionBorrador — conciliacion-bancaria-persistencia-sin-estado-cuenta
// (sesión 2026-12-29, batch 2 del plan): un documento por cada snapshot DIARIO de
// "Conciliación Manual sin estado de cuenta" (conciliacion-real.service.js#
// obtenerCruceSinEstadoCuenta) para un banco+mes -- esa función es una proyección
// de SOLO LECTURA, EN VIVO, que nunca persiste nada (se recalcula en cada
// llamada); este modelo es el HISTÓRICO congelado de esas evaluaciones día a día,
// para que al cerrar el mes (cargar el estado de cuenta real) el trabajo hecho
// durante esos días no se pierda/recalculese a ciegas.
//
// "Como mucho un snapshot por banco+mes+día" (decisión explícita del usuario, para
// no saturar la colección): conciliacion-borrador.service.js#tomarSnapshotBorrador
// hace UPSERT sobre {banco,year,month,dia}, nunca insert -- ver el índice único de
// abajo, que blinda ese invariante también a nivel de datos.
//
// Mismo criterio que ConciliacionRealRun.banco: sin enum propio acá a propósito,
// para no duplicar esa lista (BankMovement.banco) y arriesgar que diverjan.
const conciliacionBorradorSchema = new mongoose.Schema({
  banco: { type: String, required: true, index: true },

  // "Mes" = el mes calendario del banco+mes evaluado (mismo criterio que
  // ConciliacionRealRun.year/month), NO inferido de las líneas -- lo echa de
  // vuelta obtenerCruceSinEstadoCuenta() ya parseado/validado.
  year:  { type: Number, required: true },
  month: { type: Number, required: true }, // 1-12

  // Día calendario del snapshot, anclado a las 12:00:00.000 UTC de ese día en
  // horario de México -- MISMO criterio que BankMovement.fecha ya usa para
  // anclar un día calendario (ver estado-cuenta-pdf/bbva.estado-cuenta.js,
  // `new Date(Date.UTC(anio, mes-1, dia, 12))`), para que `dia` sea directamente
  // comparable contra `fecha` sin conversiones. El cálculo de CUÁL es el día en
  // México (vs. medianoche UTC) reusa el mismo desplazamiento fijo de -6h que
  // netpay-match.service.js#_diaMx -- ver conciliacion-borrador.service.js#_hoyAncladoMexico.
  dia: { type: Date, required: true },

  // 'cron' — snapshot automático (conciliacionBorradorCron.js, cierre de jornada).
  // 'manual' — botón "guardar progreso" del usuario (POST /conciliacion-real/snapshot-borrador).
  origen: { type: String, enum: ['cron', 'manual'], required: true },

  // Quién disparó el snapshot: el usuario real si origen='manual', un snapshot
  // sintético si origen='cron' (mismo patrón que USUARIO_MOTOR_EVALUACION en
  // netpay-evaluacion.service.js).
  usuario: {
    userId: { type: String, default: null },
    nombre: { type: String, default: null },
  },

  // Conteo de lineas[].resultado -- en esta vista SOLO existen 'registrado'/
  // 'diferencia' (obtenerCruceSinEstadoCuenta() nunca emite 'conciliado': el cap
  // incondicional sin estado de cuenta siempre lo baja a 'registrado'; 'ambiguo'/
  // 'sobra'/'falta' tampoco aplican -- no hay Capa A que los produzca sin estado de
  // cuenta real). Sin campos para resultados que no pueden ocurrir acá.
  resumen: {
    registrado: { type: Number, default: 0 },
    diferencia: { type: Number, default: 0 },
    total:      { type: Number, default: 0 },
  },

  // Congelado TAL CUAL lo devuelve obtenerCruceSinEstadoCuenta() el día del
  // snapshot: [{idx, resultado, fecha, concepto, deposito, retiro, diferencia,
  // movimientos:[...]}]. Mixed a propósito -- esa forma (incluido el detalle
  // anidado de cxcs/pólizas por movimiento, _construirMovimientoConCxcs en
  // conciliacion-real.service.js) la posee y evoluciona ese servicio, no este
  // modelo; duplicarla acá como sub-schema estricto arriesgaría que las 2
  // definiciones diverjan en silencio en el próximo cambio de forma.
  lineas: { type: [mongoose.Schema.Types.Mixed], default: [] },
}, {
  timestamps: true,
  collection: 'conciliacion_borradores',
});

// Invariante de datos ("como mucho un snapshot por banco+mes+día", ver comentario
// de cabecera) -- nombre explícito (mismo criterio que ConciliacionRealRun.model.js:
// Mongoose autogenera nombres por *keys* que pueden colisionar con otro índice
// sobre el mismo set de campos).
conciliacionBorradorSchema.index(
  { banco: 1, year: 1, month: 1, dia: 1 },
  { unique: true, name: 'banco_year_month_dia_unique' },
);

// Soporta listarSnapshotsBorrador({banco,year,month}) -- orden descendente por día
// sin tener que ordenar en memoria.
conciliacionBorradorSchema.index({ banco: 1, year: 1, month: 1, dia: -1 });

module.exports = mongoose.model('ConciliacionBorrador', conciliacionBorradorSchema);
