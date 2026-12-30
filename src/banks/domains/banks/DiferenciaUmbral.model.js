'use strict';
const mongoose = require('mongoose');

// DiferenciaUmbral — Central de configuración › Bancos (sesión 2026-12-29, Tarea 4
// del plan de Conciliación Manual): catálogo de "cubetas" configurables para la
// pestaña Diferencia de Conciliación Manual. Cada umbral es {nombre, limiteSuperior}
// y una línea 'diferencia' cae en el PRIMER umbral (ordenado ascendente por
// limiteSuperior) cuyo limiteSuperior > |linea.diferencia|; si no cae en ninguno,
// va a la cubeta implícita "Los demás" (nunca se crea como documento). Ese cálculo
// de clasificación es 100% frontend (conciliacion-manual-ui.util.ts#clasificarPorUmbral)
// -- este modelo solo persiste la configuración, no clasifica nada.
const diferenciaUmbralSchema = new mongoose.Schema({
  nombre: { type: String, required: true, trim: true },

  // Límite superior EXCLUSIVO del umbral (ver comentario de cabecera). Único a nivel
  // de datos -- 2 umbrales con el mismo límite serían indistinguibles al clasificar
  // (¿cuál gana?) y generarían un bug de UI silencioso, no un error.
  limiteSuperior: { type: Number, required: true, min: 0.01 },

  creadoPor: {
    userId: { type: String, default: null },
    nombre: { type: String, default: null },
  },

  // Soft-delete (mismo criterio que el resto del módulo: nunca se borra físico un
  // documento con posible historial de uso) -- listarUmbrales() solo trae isActive:true.
  isActive: { type: Boolean, default: true },
}, {
  timestamps: true,
  collection: 'diferencia_umbrales',
});

diferenciaUmbralSchema.index(
  { limiteSuperior: 1 },
  { unique: true, partialFilterExpression: { isActive: true }, name: 'limite_superior_unique_activo' },
);

module.exports = mongoose.model('DiferenciaUmbral', diferenciaUmbralSchema);
