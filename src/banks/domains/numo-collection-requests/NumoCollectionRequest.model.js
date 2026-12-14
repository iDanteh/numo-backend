'use strict';
const mongoose = require('mongoose');

/**
 * NumoCollectionRequest — solicitud-cobro-numo-shopify (PR1, Phase 1.1): bandeja de ventas
 * Shopify Payments registradas por una tienda DESDE Numo (nunca desde Kore ni el CSV de
 * ShopifyReporte) — dominio nuevo e independiente, nunca importa CollectionRequest ni nada
 * de Kore (design.md "Technical Approach").
 *
 * Ciclo de vida (spec.md "Lifecycle"):
 *   buscando   → creada, el job recurrente (Phase 3, cron) aún no propuso ningún candidato
 *   candidatos → 1+ BankMovement propuestos dentro de tolerancia/ventana — nunca auto-vinculados
 *   conciliada → un usuario confirmó un candidato explícitamente (ver numo-collection-request.service.js#confirm)
 *   cancelada  → cancelada por el solicitante (propia, no conciliada) o por quien tiene
 *                collections:shopify:confirm (cualquiera) — nunca cancelable desde conciliada
 *
 * `revisionManual` es independiente del ciclo de vida de arriba — puede estar activo en
 * CUALQUIER estado no terminal y NUNCA pausa el job de matching (spec.md "Flag does not
 * halt the job").
 */
const numoCollectionRequestSchema = new mongoose.Schema({

  // ── CxC de Kore cubiertas por esta venta ─────────────────────────────────────────────────
  cxcs: {
    type: [{
      erpId:          { type: String, required: true, trim: true }, // Cuenta ID en Kore
      serie:          { type: String, trim: true, default: null },
      folioExterno:   { type: String, trim: true, default: null },
      cliente:        { type: String, trim: true, default: null },
      total:          { type: Number, default: null }, // importe original de la CxC
      // Snapshot del saldo de Kore AL CREAR la solicitud — nunca se refresca después (ver
      // design.md "Partial payment (Q5)"); es el TOPE de montoVenta, no una fuente en vivo.
      saldo:          { type: Number, default: null },
      // Porción de esta CxC cubierta por ESTA venta Shopify — obligatorio > 0 y <= saldo
      // (validado en service.create, default = saldo). Es la base de estimarMontoEsperado(),
      // NUNCA el monto del comprobante (la foto no se OCR'ea — design.md "Partial payment").
      montoVenta:     { type: Number, required: true, min: 0.01 },
      // Número de order de Shopify, si la tienda lo captura — design.md "Fixed fee $3.02":
      // 2+ CxC con el MISMO pedidoShopify comparten un solo fee fijo estimado (ver
      // numo-shopify-matcher.js#agruparPorPedidoShopify). Vacío = esta CxC es su propio grupo.
      pedidoShopify:  { type: String, trim: true, default: null },
      // Forma de pago real de la venta Shopify — determina qué tarifa de fee aplica
      // (numo-shopify-config.js#tarifasConfig()). El vendedor la conoce al crear la solicitud.
      // Default 'tarjeta_nacional': mismo criterio de fallback que ya usaba este dominio antes
      // de que existiera el concepto de forma de pago (ronda "fee por forma de pago") — no
      // rompe solicitudes creadas antes de este cambio.
      formaPago:      {
        type: String,
        enum: ['tarjeta_nacional', 'tarjeta_internacional', 'amex', 'usdc', 'oxxo', 'msi'],
        default: 'tarjeta_nacional',
      },
      // Comisión manual (0 < x < 1) para formaPago='msi' — msi no tiene tarifa de catálogo
      // (tasa variable 5%-12.5% sin cargo fijo, negociada por venta); el vendedor la captura a
      // mano. Irrelevante para cualquier otra formaPago (debe quedar null). Validación de
      // negocio (requerido/rango solo cuando formaPago==='msi') vive en el service, no acá —
      // el schema solo valida el tipo.
      feeManualPct:   { type: Number, default: null },
    }],
    default: [],
    validate: {
      validator: (v) => Array.isArray(v) && v.length > 0,
      message:   'Se requiere al menos una CxC',
    },
  },

  // ── Venta / estimación ───────────────────────────────────────────────────────────────────
  fechaVenta:    { type: Date, required: true },
  // Σ de estimarNetoShopify() por grupo pedidoShopify (numo-shopify-matcher.js) — NUNCA
  // net(Σ CxC) a secas, salvo que todas compartan el mismo pedidoShopify.
  montoEsperado: { type: Number, required: true },
  // max(2% de montoEsperado, $5 MXN) — snapshot al crear/recalcular, nunca derivado on-the-fly
  // en queries (design.md "Tolerance").
  tolerancia:    { type: Number, required: true },
  // [fechaVenta-1d, fechaVenta+VENTANA_DIAS] anclada a medianoche MX (design.md "Window") —
  // snapshot al crear; el cron (Phase 3) la recalcula solo si cambia GlobalConfig.
  ventana: {
    type: {
      desde: { type: Date, required: true },
      hasta: { type: Date, required: true },
    },
    required: true,
  },

  // ── Comprobante(s) de la venta (Drive) — mismo patrón que CollectionRequest.comprobantes[]
  // (drive-comprobantes.service.js), nunca Buffer en Mongo. La validación de "exactamente 1
  // foto al crear" (spec.md "Missing receipt") es responsabilidad del service, no del schema
  // — un documento ya creado puede necesitar comprobantes adicionales después. ──────────────
  comprobantes: {
    type: [{
      driveFileId:      { type: String, required: true, trim: true },
      driveWebViewLink: { type: String, default: null },
      mimetype:         { type: String, default: null },
      originalName:     { type: String, default: null },
      uploadedAt:       { type: Date, default: Date.now },
    }],
    default: [],
  },

  // ── Estado ────────────────────────────────────────────────────────────────────────────────
  // 'confirmando' — estado TRANSITORIO (ronda de corrección post-4R, finding de concurrencia
  // real): numo-collection-request.service.js#confirm()/cancel() lo usan como lock atómico
  // (findOneAndUpdate con filtro de status) para reclamar la solicitud ANTES de tocar Drive/
  // BankMovement — en el camino normal nunca persiste más que la duración de un confirm()/
  // cancel() en curso; si algo falla antes de llegar a 'conciliada'/'cancelada', el propio
  // service lo revierte a 'buscando'/'candidatos'. Fix post-F1: si el proceso muere ANTES de
  // revertir (crash/OOM — ya ocurrido en este proyecto en producción), SÍ puede persistir más
  // de lo esperado; `_filtroReclamoAtomico`/`CONFIRMANDO_STALE_MINUTOS` en el service tratan un
  // 'confirmando' con `updatedAt` más viejo que el umbral como recuperable en el PRÓXIMO
  // confirm()/cancel() — no hay cron todavía (Phase 3/PR2), así que la auto-recuperación vive
  // acá. Nunca es un estado visible/estable para la UI.
  status: {
    type:    String,
    enum:    ['buscando', 'candidatos', 'confirmando', 'conciliada', 'cancelada'],
    default: 'buscando',
    index:   true,
  },

  // Bandera independiente del ciclo de vida — ver comentario de arriba. `por`/`at` registran
  // quién la prendió/apagó por última vez, no un historial propio (eso vive en historial[]).
  revisionManual: {
    type: {
      activo: { type: Boolean, default: false },
      motivo: { type: String, default: null },
      por: {
        type: {
          userId: { type: String, default: null },
          nombre: { type: String, default: null },
        },
        default: null,
      },
      at: { type: Date, default: null },
    },
    default: () => ({ activo: false, motivo: null, por: null, at: null }),
  },

  // ── Candidatos propuestos por el job (nunca auto-vinculados) ────────────────────────────
  candidatos: {
    type: [{
      movementId:      { type: mongoose.Schema.Types.ObjectId, ref: 'BankMovement', required: true },
      fecha:           { type: Date, default: null },
      banco:           { type: String, default: null },
      concepto:        { type: String, default: null },
      deposito:        { type: Number, default: null },
      // deposito - montoEsperado (mismo signo que numo-shopify-matcher.js#rankearCandidatos)
      diferencia:      { type: Number, default: null },
      // true si `concepto` menciona "shopify" (/shopify/i) — solo clave de ranking/UI, nunca
      // un filtro (design.md "Query cost").
      conceptoShopify: { type: Boolean, default: false },
      // true si este MISMO movementId también es candidato de OTRA solicitud abierta — el
      // confirm (guardSinVinculos) es el árbitro real, esto es solo un badge informativo en
      // la UI (design.md "Candidate exclusivity").
      compartido:      { type: Boolean, default: false },
    }],
    default: [],
  },
  // Throttle del job recurrente para ventanas ya expiradas (design.md "Expiry") — null hasta
  // la primera corrida.
  ultimaBusquedaAt: { type: Date, default: null },

  // ── Conciliación (confirm explícito del usuario) ─────────────────────────────────────────
  conciliacion: {
    type: {
      movementId: { type: mongoose.Schema.Types.ObjectId, ref: 'BankMovement', default: null },
      por: {
        type: {
          userId: { type: String, default: null },
          nombre: { type: String, default: null },
        },
        default: null,
      },
      at: { type: Date, default: null },
    },
    default: null,
  },

  // ── Solicitante (usuario Numo que registró la venta) — denormalizado, sin ref/populate
  // (mismo patrón que CollectionRequest.solicitanteUserId/Nombre: los usuarios viven en
  // Postgres, no en Mongo). ──────────────────────────────────────────────────────────────
  solicitante: {
    type: {
      userId: { type: String, required: true, trim: true },
      nombre: { type: String, trim: true, default: null },
    },
    required: true,
  },

  // ── Cancelación ───────────────────────────────────────────────────────────────────────────
  canceladoPor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },
  canceladoAt: { type: Date, default: null },

  // ── Auditoría genérica — una entrada por transición/evento relevante (creada, candidato
  // agregado, revisionManual cambiada, conciliada, cancelada, revertida por desvinculación). ─
  historial: {
    type: [{
      at:      { type: Date, default: Date.now },
      tipo:    { type: String, required: true },
      detalle: { type: String, default: null },
      por: {
        type: {
          userId: { type: String, default: null },
          nombre: { type: String, default: null },
        },
        default: null,
      },
    }],
    default: [],
  },

}, { timestamps: true, collection: 'numo_collection_requests' });

// design.md "Indexes" — exactos, los 3 declarados en Interfaces.
numoCollectionRequestSchema.index({ status: 1, ultimaBusquedaAt: 1 });
numoCollectionRequestSchema.index({ 'solicitante.userId': 1, createdAt: -1 });
numoCollectionRequestSchema.index({ 'cxcs.erpId': 1 });

module.exports = mongoose.model('NumoCollectionRequest', numoCollectionRequestSchema);
