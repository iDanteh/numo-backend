'use strict';
const mongoose = require('mongoose');
const { MATCH_LAYER } = require('./bank-match.predicates');

// ConciliacionRealRun — conciliacion-bancaria-estado-cuenta-real (Fase 2, 2026-12-08):
// un documento por cada corrida de conciliacion-real.service.js#correrConciliacion (Fase 4),
// para un banco+mes. Es la UNIDAD de historia: guarda tanto el resumen (para el history
// endpoint) como el detalle línea por línea del estado de cuenta real subido, INCLUYENDO
// las líneas "falta en Numo" — esas no tienen un BankMovement al que colgarse, así que viven
// acá y no en una colección aparte (ver design.md "Architecture Decisions" — un mes son unos
// pocos miles de líneas, muy por debajo del límite de 16MB de un doc; guard: 422 arriba de
// 20k líneas, ver Fase 3/4).
//
// Cada re-subida del mismo banco+mes crea un runId nuevo y re-evalúa el mes completo desde
// cero ("la corrida más reciente gana" — ver spec.md "Progressive Re-upload"): la corrida
// `aplicada` anterior pasa a `reemplazada`. `revertirCorrida` (Fase 4) solo permite revertir
// la corrida `aplicada` más reciente de su banco+mes (LIFO, 409 si no es la última — cada
// `de` es la `a` de la corrida previa, revertir fuera de orden corrompería la cadena).
const conciliacionRealRunSchema = new mongoose.Schema({
  // UUID generado por conciliacion-real.service.js (crypto.randomUUID(), mismo patrón que
  // el resto del módulo — ver bank.service.js). No autogenerado por el schema.
  runId: { type: String, required: true, unique: true },

  // Mismo dominio de valores que BankMovement.banco — sin enum propio acá a propósito, para
  // no duplicar esa lista y arriesgar que diverjan. La Fase 3 (parser) restringe en runtime
  // a BBVA/Banamex; este modelo no repite esa restricción.
  banco: { type: String, required: true, index: true },

  // "Mes" = el mes calendario que el usuario eligió al subir el archivo (_rangoAnioMesMexico),
  // NO inferido de las fechas de las líneas — ver spec.md "Month Scope".
  year:  { type: Number, required: true },
  month: { type: Number, required: true }, // 1-12

  archivo: {
    nombre: { type: String, default: null },
    sha256: { type: String, default: null },
  },

  usuario: {
    userId: { type: String, default: null },
    nombre: { type: String, default: null },
  },

  // 'procesando' — corrida recién insertada, todavía escribiendo BankMovement. NO
  //                compite con el índice único parcial de 'aplicada' de abajo, pero
  //                SÍ compite con el índice único parcial de 'procesando' (ronda 3
  //                del fix, ver ese índice más abajo): es el mutex universal por
  //                banco+mes, y una corrida sale de este estado (a 'aplicada' o
  //                'fallida') antes de terminar, así que nunca queda "huérfana y
  //                bloqueada" (ver fix de los CRITICAL de la review de PR4 en
  //                conciliacion-real.service.js).
  // 'aplicada'   — corrida vigente, su resultado es el que se ve reflejado en BankMovement.conciliacionReal
  // 'reemplazada' — una re-subida posterior del mismo banco+mes la reemplazó
  // 'revertida'  — un usuario con banks:admin la revirtió (ver revertidaPor/revertidaEn)
  // 'fallida'    — quedó 'procesando' y el bulkWrite sobre BankMovement falló a
  //                medio camino (standalone, sin transacción real); no bloquea
  //                nada, una re-subida posterior del mismo banco+mes la reemplaza.
  estado: {
    type:     String,
    enum:     ['procesando', 'aplicada', 'reemplazada', 'revertida', 'fallida'],
    default:  'procesando',
    index:    true,
  },

  // Nota de diagnóstico cuando `estado==='fallida'` — llenado por
  // conciliacion-real.service.js#marcarFallida (bulkWrite que revienta a medio
  // camino) o por el sweep de arranque/cron de corridas huérfanas (ver
  // src/banks/jobs/conciliacionRealHuerfanaCron.js: una corrida 'procesando'
  // sin avance por el proceso que murió entre el paso 1 y el paso 5 de
  // correrConciliacion, detectada por `updatedAt` vencido). `null` en el resto
  // de los casos (incluidos los 'fallida' de versiones anteriores a este
  // campo).
  error: { type: String, default: null },

  // Nota de auditoría (ronda 4 del fix, defecto encontrado por un validador de
  // fix-delta detached sobre el fix que agregó conciliacionRealHuerfanaCron.js):
  // se llena únicamente cuando conciliacion-real.service.js#persistir detecta, en
  // el paso 5, que el cron de corridas huérfanas ganó la carrera y marcó esta
  // corrida 'fallida' justo DESPUÉS de que su bulkWrite sobre BankMovement ya
  // había comiteado (standalone, sin transacción real) — en ese caso los datos
  // reales ya reflejaban el resultado correcto de esta corrida, así que se
  // recupera a 'aplicada' en vez de dejarla 'fallida' con cambios huérfanos.
  // `null` en el resto de los casos (la inmensa mayoría).
  recuperacionCarreraCron: {
    at:   { type: Date,   default: null },
    nota: { type: String, default: null },
  },

  // Conteos para el history endpoint (GET /conciliacion-real/corridas) sin tener que recorrer
  // `lineas[]` cada vez. Mismas 7 categorías que la respuesta de correrConciliacion (ver
  // design.md "Data Flow" — run summary; 'registrado' agregado Fase A 2026-12-15).
  resumen: {
    conciliado:  { type: Number, default: 0 },
    registrado:  { type: Number, default: 0 },
    diferencia:  { type: Number, default: 0 },
    ambiguo:     { type: Number, default: 0 },
    falta:       { type: Number, default: 0 },
    sobra:       { type: Number, default: 0 },
    fueraDeMes:  { type: Number, default: 0 },

    // WARNING de resiliencia (revisión 4R): desglose por capa de match
    // (MATCH_LAYER) de las líneas conciliadas/con diferencia — poblado por
    // conciliacion-matching.pure.js#calcularMatching junto al resto de
    // `resumen`. Objeto plano `{[capa]: count}` (Mixed, no Map): un Map de
    // Mongoose serializa distinto en JSON por default (necesitaría
    // {flattenMaps:true} en cada .lean()/toJSON para verse como objeto plano),
    // y las claves ya son un conjunto fijo y acotado (MATCH_LAYER). Solo cuenta
    // líneas con `resultado` en conciliado/diferencia que tengan `capa` no-null
    // — permite al panel distinguir un match determinístico (1a-1e) de uno
    // heurístico (1f, "orden del día") sin recorrer `lineas[]` en el frontend.
    porCapa: { type: mongoose.Schema.Types.Mixed, default: {} },
  },

  // Una entrada por cada línea del estado de cuenta real subido (incluidas las que no
  // matchearon ningún BankMovement — 'falta' — y las 'fuera_mes', que se registran pero no
  // participan del matching). `idx` es el índice 0-based de la línea dentro del archivo
  // original — es el mismo valor que BankMovement.conciliacionReal.lineaIdx para las líneas
  // que sí matchearon.
  lineas: {
    type: [{
      idx: { type: Number, required: true },

      // Snapshot de los campos tal como el parser los leyó del estado de cuenta real.
      fecha:               { type: Date,   default: null },
      concepto:            { type: String, default: null },
      deposito:            { type: Number, default: null },
      retiro:              { type: Number, default: null },
      saldo:               { type: Number, default: null },
      numeroAutorizacion:  { type: String, default: null },
      referenciaNumerica:  { type: String, default: null },

      // 'conciliado'  — Capa A matcheó y (retiro, o diferencia===0 exacto Y todas las CxC
      //                 vinculadas tienen folioFiscal — facturado)
      // 'registrado'  — igual que 'conciliado' pero sin folioFiscal completo (no facturado
      //                 todavía) — cruce con pólizas CONTPAQ (Fase A, 2026-12-15)
      // 'diferencia'  — Capa A matcheó pero diferencia!=0 (visible-no-conciliado, "por conciliar")
      // 'ambiguo'     — 2+ candidatos para esta línea, o el candidato fue reclamado por 2+ líneas
      // 'falta'       — ningún BankMovement comparte fecha+importe+numeroAutorizacion/referencia ("missing in Numo")
      // 'fuera_mes'   — la línea cae fuera del mes seleccionado; no participó del matching
      resultado: {
        type:     String,
        enum:     ['conciliado', 'registrado', 'diferencia', 'ambiguo', 'falta', 'fuera_mes'],
        required: true,
      },

      // BankMovement(s) que esta línea matcheó — 0 cuando resultado es 'falta'/'fuera_mes',
      // 1 en el caso normal, 2+ cuando resultado==='ambiguo' por candidato múltiple.
      movementIds: { type: [{ type: mongoose.Schema.Types.ObjectId, ref: 'BankMovement' }], default: [] },

      // Capa de match (bank-match.predicates.js#MATCH_LAYER) que resolvió esta línea — null
      // cuando resultado es 'falta'/'fuera_mes'/'ambiguo' (ambiguo no tiene una capa única).
      capa: {
        type:    String,
        enum:    [...Object.values(MATCH_LAYER), null],
        default: null,
      },

      // Snapshot de erpDiferencia(mov) para esta línea — null cuando no aplica.
      diferencia: { type: Number, default: null },
    }],
    default: [],
  },

  // BankMovement ids del banco+mes que ninguna línea del estado de cuenta referenció
  // ("extra en Numo") — no tienen entrada propia en `lineas[]` porque no vienen del archivo
  // subido, así que se listan aparte.
  sobraIds: { type: [{ type: mongoose.Schema.Types.ObjectId, ref: 'BankMovement' }], default: [] },

  // Se llena únicamente cuando estado pasa a 'revertida' (mismo patrón que
  // NetpayReporte.eliminadoPor/eliminadoEn).
  revertidaPor: {
    userId: { type: String, default: null },
    nombre: { type: String, default: null },
  },
  revertidaEn: { type: Date, default: null },
}, {
  timestamps: true,
  collection: 'conciliacion_real_runs',
});

// Soporta listarCorridas({banco, year, month}) (Fase 4) y el guard de re-subida ("¿cuál es
// la corrida 'aplicada' vigente de este banco+mes?") — orden descendente por fecha de creación
// dentro de cada banco+año+mes.
conciliacionRealRunSchema.index({ banco: 1, year: 1, month: 1, createdAt: -1 });

// Garantiza a nivel de base de datos el invariante documentado arriba ("la corrida más
// reciente siempre gana"): como mucho un documento `estado:'aplicada'` por combinación
// banco+year+month. La Fase 4 (servicio orquestador) debe voltear la corrida 'aplicada'
// anterior a 'reemplazada' ANTES de insertar la nueva corrida como 'aplicada', en la misma
// operación/transacción — de lo contrario este índice rechaza el insert.
// Nombre explícito (ronda 4 del fix): sin esto, Mongoose autogenera el nombre del
// índice a partir de las *keys* ({banco,year,month}) e ignora partialFilterExpression,
// así que este índice y el de 'procesando' de abajo colisionaban en el mismo nombre
// autogenerado `banco_1_year_1_month_1` y MongoDB descartaba el segundo en silencio —
// confirmado empíricamente contra Mongo real: dos creates concurrentes con
// estado:'procesando' para el mismo banco+mes tenían éxito ambos, sin ningún E11000.
conciliacionRealRunSchema.index(
  { banco: 1, year: 1, month: 1 },
  { unique: true, partialFilterExpression: { estado: 'aplicada' }, name: 'banco_year_month_aplicada' },
);

// Mutex universal por banco+mes (ronda 3 del fix del CRITICAL residual de la review
// de PR4, conciliacion-real.service.js#persistir): a lo sumo UNA corrida puede estar
// `estado:'procesando'` para un banco+mes dado en cualquier instante — sin importar
// si ya existe o no una corrida 'aplicada' previa. El índice de arriba (partial sobre
// 'aplicada') por sí solo NO alcanzaba para la PRIMERA conciliación de un banco+mes
// (sin corrida 'aplicada' previa que voltear): dos corridas concurrentes de "primera
// vez" podían ejecutar ambas su bulkWrite sobre BankMovement antes de competir recién
// al final por ese índice. Este índice nuevo cierra ese hueco: el insert inicial de
// la corrida como 'procesando' (persistir(), paso 1) es ahora el gate universal —
// cubre tanto "primera vez" como "ya había corrida previa" con el mismo mecanismo,
// antes de cualquier bulkWrite. Como una corrida sale de 'procesando' (a 'aplicada' o
// 'fallida') antes de terminar, el slot se libera para la siguiente re-subida de ese
// banco+mes.
// Nombre explícito (ronda 4 del fix) — ver comentario arriba del índice de 'aplicada':
// sin `name` propio, este índice colisionaba con el de 'aplicada' (mismo nombre
// autogenerado por keys) y MongoDB lo descartaba, dejando el mutex sin efecto real.
conciliacionRealRunSchema.index(
  { banco: 1, year: 1, month: 1 },
  { unique: true, partialFilterExpression: { estado: 'procesando' }, name: 'banco_year_month_procesando' },
);

module.exports = mongoose.model('ConciliacionRealRun', conciliacionRealRunSchema);
