'use strict';

// numo-collection-request.service.js — solicitud-cobro-numo-shopify (PR1, Phase 2.2/2.3/2.4).
// Orquestación de NumoCollectionRequest: create/list/listMine/stats (Phase 2.2), confirm
// (Phase 2.3, único punto que vincula un BankMovement) y cancel/setRevisionManual/hook de
// desvinculación (Phase 2.4). RUTAS/CRON/RBAC son Phase 3 — fuera de alcance de este PR; las
// funciones de abajo que dependen de un permiso ("¿puede confirmar/cancelar cualquiera?")
// reciben esa decisión YA RESUELTA por el caller (la ruta de Phase 3), nunca importan
// rbac.js — mismo desacople que bank.service.js usa para registerErpUnlinkHook.

const NumoCollectionRequest = require('./NumoCollectionRequest.model');
const BankMovement = require('../banks/BankMovement.model');
const bankService = require('../banks/bank.service');
const { conTransaccion } = require('../../shared/utils/mongo-tx');
// Reusa el uploader YA existente de Solicitudes de Cobro (drive-comprobantes.service.js) —
// design.md "File Changes" no lo lista para recrear: es el mismo flujo/carpeta de Drive
// ("Comprobantes Numo"), solo un dominio nuevo que lo consume.
const driveComprobantes = require('../collection-requests/drive-comprobantes.service');
const { ventanaDiasConfig, tarifasConfig } = require('./numo-shopify-config');
const matcher = require('./numo-shopify-matcher');
const { MSI_PCT_MIN, MSI_PCT_MAX } = matcher;
const { emitToBanco } = require('../../shared/socket');
const {
  NotFoundError, BadRequestError, ConflictError, ForbiddenError,
} = require('../../shared/errors/AppError');

function _redondear2(n) {
  return Math.round((n + Number.EPSILON) * 100) / 100;
}

function _actorSnapshot(actor) {
  return { userId: actor?._id ?? null, nombre: actor?.nombre ?? null };
}

// Readability (ronda de corrección post-4R): un solo lugar que arma una entrada de
// historial[], en vez de repetir el literal `{at:new Date(), tipo, por}` en cada call-site.
function _entradaHistorial(tipo, actorSnapshot, detalle = null) {
  return { at: new Date(), tipo, detalle, por: actorSnapshot };
}

function _agregarHistorial(cr, tipo, actorSnapshot, detalle = null) {
  cr.historial = [...(cr.historial ?? []), _entradaHistorial(tipo, actorSnapshot, detalle)];
}

// ── Phase 2.2: create ────────────────────────────────────────────────────────────────────

// Mismo enum que NumoCollectionRequest.model.js#cxcs.formaPago — duplicado deliberado y chico
// (el modelo no se importa acá solo para leer su enum; mismo criterio que
// numoShopifyMatchCron.js#_esConceptoShopify duplicando una función chica del matcher).
const FORMAS_PAGO_VALIDAS = ['tarjeta_nacional', 'tarjeta_internacional', 'amex', 'usdc', 'oxxo', 'msi'];

// _normalizarCxcs — valida/normaliza cxcs[] del input de create(). `montoVenta` por CxC es
// obligatorio > 0 y <= saldo (snapshot), default = saldo cuando no se manda explícito
// (design.md "Partial payment (Q5)"). `formaPago`/`feeManualPct` (ronda "fee por forma de
// pago"): `formaPago` default 'tarjeta_nacional' si no se manda, debe estar en el catálogo si
// se manda; `feeManualPct` solo es relevante/validado para 'msi' (requerido, > 0 y < 1) — para
// cualquier otra formaPago se fuerza a null aunque el input lo traiga (nunca se usa fuera de
// msi, ver numo-shopify-matcher.js#estimarNetoShopifyPorFormaPago).
function _normalizarCxcs(cxcsInput) {
  if (!Array.isArray(cxcsInput) || cxcsInput.length === 0) {
    throw new BadRequestError('Se requiere al menos una CxC');
  }

  // Fix 3 (ronda de corrección post-4R, finding real): el MISMO erpId repetido 2+ veces DENTRO
  // de este array (ya sea en create() o en agregarCxcs()) duplicaba su montoVenta en
  // estimarMontoEsperado (lo suma una vez por cada repetición) — inflando el monto esperado sin
  // que exista una segunda CxC real. Se rechaza ANTES de normalizar/validar montos.
  const erpIdsVistos = new Map();
  for (const c of cxcsInput) {
    const erpId = String(c.erpId || '').trim();
    erpIdsVistos.set(erpId, (erpIdsVistos.get(erpId) ?? 0) + 1);
  }
  const repetidos = [...erpIdsVistos.entries()].filter(([, n]) => n > 1).map(([erpId]) => erpId);
  if (repetidos.length > 0) {
    throw new BadRequestError(`La(s) CxC ${repetidos.join(', ')} está(n) repetida(s) en la misma solicitud`);
  }

  return cxcsInput.map((c) => {
    const saldo = c.saldo != null ? Number(c.saldo) : null;
    const montoVenta = c.montoVenta != null ? Number(c.montoVenta) : saldo;
    if (!(montoVenta > 0)) {
      throw new BadRequestError(`La CxC ${c.erpId} requiere montoVenta > 0`);
    }
    if (saldo != null && montoVenta > saldo) {
      throw new BadRequestError(`La CxC ${c.erpId}: montoVenta (${montoVenta}) no puede exceder el saldo (${saldo})`);
    }

    const formaPago = c.formaPago ? String(c.formaPago).trim() : 'tarjeta_nacional';
    if (!FORMAS_PAGO_VALIDAS.includes(formaPago)) {
      throw new BadRequestError(`La CxC ${c.erpId}: formaPago '${formaPago}' no es válida (catálogo: ${FORMAS_PAGO_VALIDAS.join(', ')})`);
    }

    let feeManualPct = null;
    if (formaPago === 'msi') {
      feeManualPct = c.feeManualPct != null ? Number(c.feeManualPct) : null;
      if (!(typeof feeManualPct === 'number') || Number.isNaN(feeManualPct)) {
        throw new BadRequestError(`La CxC ${c.erpId}: formaPago 'msi' requiere feeManualPct numérico`);
      }
      // Fix 1 (RISK-F01, CRITICAL): rango REAL confirmado contra el PDF de tarifas de Shopify
      // Payments (5%-12.5%, ambos extremos válidos) — validado ACÁ (antes de subir el
      // comprobante a Drive en create()), no solo al final en el recálculo del matcher, para
      // no dejar un archivo huérfano en Drive por una CxC que de todos modos iba a rechazarse.
      if (feeManualPct < MSI_PCT_MIN || feeManualPct > MSI_PCT_MAX) {
        throw new BadRequestError(
          `La CxC ${c.erpId}: El % de comisión para 'Meses sin intereses' debe estar entre `
          + `5% y 12.5% (recibido: ${_redondear2(feeManualPct * 100)}%)`,
        );
      }
    }

    return {
      erpId: String(c.erpId || '').trim(),
      serie: c.serie ?? null,
      folioExterno: c.folioExterno ?? null,
      cliente: c.cliente ?? null,
      total: c.total != null ? Number(c.total) : null,
      saldo,
      montoVenta,
      pedidoShopify: c.pedidoShopify ? String(c.pedidoShopify).trim() : null,
      formaPago,
      feeManualPct,
    };
  });
}

// _recalcularEstimacionOThrow — envuelve matcher.recalcularEstimacion(): el matcher lanza un
// Error PLANO cuando agruparPorPedidoShopify() detecta 2+ CxC con el MISMO pedidoShopify pero
// formaPago DISTINTA (dato inconsistente, un pedido Shopify real es una sola forma de pago) —
// este service es quien decide convertir ese Error plano en un BadRequestError (400), nunca un
// 500 crudo hacia el caller HTTP.
function _recalcularEstimacionOThrow(cxcs, fechaVenta, ventanaDias, tarifas) {
  try {
    return matcher.recalcularEstimacion(cxcs, fechaVenta, ventanaDias, tarifas);
  } catch (err) {
    if (err instanceof BadRequestError) throw err;
    throw new BadRequestError(err.message);
  }
}

// Estados que bloquean reusar una CxC en una NUEVA solicitud — spec.md: "The create path
// rejects a CxC that already belongs to an open/conciliada request." 'cancelada' SÍ se puede
// reusar (quedó libre).
const ESTATUS_BLOQUEA_REUSO_CXC = ['buscando', 'candidatos', 'conciliada'];

// Ronda de corrección post-4R (finding real): acepta una `session` Mongo opcional para que
// create() pueda envolver este check + el create() final en la MISMA transacción
// (conTransaccion) y angostar la ventana de la race "2 creates concurrentes, misma CxC".
// NO es una prevención airtight — ver comentario en create() abajo — pero reduce la ventana
// de un roundtrip completo (find + lógica JS) a lo que dure la transacción.
// Fix 2 (ronda de corrección post-4R, finding real): `excludeId` opcional — agregarCxcs()
// lo pasa con el propio `id` de la solicitud para que esta búsqueda NUNCA choque contra el
// documento de la solicitud a la que se le están agregando CxC (ese caso ya lo cubre, ANTES de
// llegar acá, un chequeo específico con un mensaje distinto — ver agregarCxcs() abajo).
// create() sigue llamando esto SIN excludeId: no hay "documento propio" que excluir todavía.
async function _rechazarCxcsDuplicadas(cxcs, session = null, excludeId = null) {
  const erpIds = cxcs.map((c) => c.erpId);
  const filtro = {
    'cxcs.erpId': { $in: erpIds },
    status: { $in: ESTATUS_BLOQUEA_REUSO_CXC },
  };
  if (excludeId) filtro._id = { $ne: excludeId };
  const query = NumoCollectionRequest.find(filtro);
  const existentes = await (session ? query.session(session).lean() : query.lean());
  if (existentes.length === 0) return;

  const ocupados = new Set();
  for (const doc of existentes) {
    for (const c of doc.cxcs ?? []) {
      if (erpIds.includes(c.erpId)) ocupados.add(c.erpId);
    }
  }
  if (ocupados.size > 0) {
    throw new BadRequestError(
      `La(s) CxC ${[...ocupados].join(', ')} ya pertenece(n) a otra solicitud abierta o conciliada.`,
    );
  }
}

/**
 * create — registra una venta Shopify Payments (1+ CxC + exactamente 1 comprobante) en
 * estado 'buscando'. NUNCA busca candidatos acá (eso es el cron/botón "Buscar ahora" de
 * Phase 3, fuera de alcance de este PR) — solo snapshotea la estimación y la ventana.
 */
async function create(input, actor) {
  const cxcs = _normalizarCxcs(input?.cxcs);

  const comprobanteInput = input?.comprobante;
  if (!comprobanteInput?.buffer) {
    throw new BadRequestError('Se requiere exactamente un comprobante de la venta');
  }
  const fechaVenta = input?.fechaVenta ? new Date(input.fechaVenta) : null;
  if (!fechaVenta || Number.isNaN(fechaVenta.getTime())) {
    throw new BadRequestError('fechaVenta es requerida y debe ser una fecha válida');
  }

  // RES-004 (ronda de corrección post-4R): resolver la config de ventana ANTES de subir el
  // comprobante a Drive — si GlobalConfig explota por algo que NO es "no sembrada todavía"
  // (ver numo-shopify-config.js#ventanaDiasConfig), es mejor fallar acá que dejar un archivo
  // huérfano ya subido a Drive sin ninguna solicitud que lo referencie. Reordena el riesgo, no
  // lo elimina (Drive en sí sigue sin transacción — es un servicio externo, no Mongo).
  const [ventanaDias, tarifas] = await Promise.all([ventanaDiasConfig(), tarifasConfig()]);

  const subido = await driveComprobantes.subirComprobante(
    comprobanteInput.buffer, comprobanteInput.mimetype, comprobanteInput.originalName,
  );

  const { montoEsperado, tolerancia, ventana } = _recalcularEstimacionOThrow(cxcs, fechaVenta, ventanaDias, tarifas);
  const solicitante = _actorSnapshot(actor);

  // Ronda de corrección post-4R (finding real): el guard de "CxC ya en otra solicitud
  // abierta" era check-then-act (find, después create) SIN índice único que lo respalde —
  // 2 creates concurrentes con la MISMA CxC podían pasar ambos. Mitigación para este PR:
  // check + create() quedan en la MISMA transacción Mongo para angostar la ventana a lo que
  // dure la transacción (no a un roundtrip completo de red + lógica JS). Esto NO es una
  // prevención 100% airtight — un índice único verdaderamente a prueba de balas sobre
  // `cxcs.erpId` (campo array) + `status` (variable) necesitaría un diseño de índice más
  // elaborado (ej. un documento "lock" propio por erpId) — queda documentado como deuda
  // conocida para un follow-up, fuera de alcance de este PR.
  //
  // Efecto secundario conocido de este reordenamiento: el check ahora corre DESPUÉS de subir
  // el comprobante a Drive (el documento necesita `subido.driveFileId` antes de poder
  // crearse en la MISMA transacción que el check) — un intento con CxC duplicada deja un
  // archivo huérfano en Drive. Aceptado: es un archivo suelto, no un dato inconsistente, y
  // mucho menos grave que el BankMovement huérfano que resuelve este fix.
  const [creado] = await conTransaccion(async (session) => {
    await _rechazarCxcsDuplicadas(cxcs, session);
    return NumoCollectionRequest.create([{
      cxcs,
      fechaVenta,
      montoEsperado,
      tolerancia,
      ventana,
      comprobantes: [{
        driveFileId: subido.driveFileId,
        driveWebViewLink: subido.driveWebViewLink,
        mimetype: comprobanteInput.mimetype ?? null,
        originalName: comprobanteInput.originalName ?? null,
      }],
      status: 'buscando',
      solicitante,
      historial: [_entradaHistorial('creada', solicitante)],
    }], session ? { session } : undefined);
  });

  return creado;
}

async function list(filtros = {}) {
  return NumoCollectionRequest.find(filtros).sort({ createdAt: -1 });
}

async function listMine(userId) {
  return NumoCollectionRequest.find({ 'solicitante.userId': userId }).sort({ createdAt: -1 });
}

async function stats() {
  const filas = await NumoCollectionRequest.aggregate([
    { $group: { _id: '$status', total: { $sum: 1 } } },
  ]);
  const porStatus = Object.fromEntries(filas.map((f) => [f._id, f.total]));
  return {
    buscando: porStatus.buscando ?? 0,
    candidatos: porStatus.candidatos ?? 0,
    conciliada: porStatus.conciliada ?? 0,
    cancelada: porStatus.cancelada ?? 0,
  };
}

// ── Phase 2.3: confirm ───────────────────────────────────────────────────────────────────

/**
 * _construirErpLinksConfirm — resuelve Open Question 1 (design.md): aplicarLogicaErp()
 * (bank.service.js) es SEGURO ante el "fee gap" (la suma BRUTA de montoVenta siempre es
 * >= al depósito NETO real, así que `saldoErp >= bankAmount - ERP_TOLERANCE` sigue dando
 * 'identificado' sin falsos negativos). PERO erpDiferencia()/erpCuadra() (erp-cuadre.util.js
 * — columna "Diferencia" de la tabla de movimientos y el Excel export, `bankAmount -
 * saldoErp`) SÍ queda roto si saldoPagadoTotal fuera la suma bruta de montoVenta: la
 * diferencia saldría negativa y mayor al $1 de ERP_TOLERANCE para CUALQUIER venta con fee
 * real (ej. $800 de CxC vs $769.78 depositados por Shopify → "Diferencia" -$30.22,
 * erpCuadra()=false), aunque el match sea 100% correcto. Por eso, a diferencia de lo que el
 * placeholder original de design.md sugería (saldoPagadoTotal:montoVenta tal cual),
 * saldoPagadoTotal se reparte PROPORCIONALMENTE al depósito REAL (deposito * montoVenta/Σ
 * montoVenta, con el último link absorbiendo el remanente de redondeo) — así Σ
 * saldoPagadoTotal === deposito EXACTO, erpDiferencia()=0 y erpCuadra()=true, consistente
 * con spec.md "All-or-nothing settlement": "the system MUST treat the confirmed
 * BankMovement's actual amount as authoritative".
 */
function _construirErpLinksConfirm(cxcs, deposito) {
  const totalMontoVenta = cxcs.reduce((s, c) => s + (c.montoVenta ?? 0), 0);
  let acumulado = 0;
  return cxcs.map((cxc, idx) => {
    const esUltimo = idx === cxcs.length - 1;
    const share = totalMontoVenta > 0 ? (cxc.montoVenta ?? 0) / totalMontoVenta : 0;
    const saldoPagadoTotal = esUltimo
      ? _redondear2(deposito - acumulado)
      : _redondear2(deposito * share);
    acumulado = _redondear2(acumulado + saldoPagadoTotal);
    return {
      erpId: cxc.erpId,
      origen: 'numo-shopify',
      saldoPagadoTotal,
      // saldoPagado === saldoPagadoTotal: un depósito Shopify SIEMPRE es bancario (es un
      // BankMovement por definición), así que no hace falta distinguir "pagado por banco" de
      // "pagado total" como sí hace buildErpLinksParaCobro() para formas de pago mixtas
      // (efectivo de caja, tarjeta, etc. — ver collection-request-erp-links.js).
      saldoPagado: saldoPagadoTotal,
      total: cxc.total,
      saldoActual: Math.max(0, _redondear2((cxc.saldo ?? 0) - (cxc.montoVenta ?? 0))),
      serie: cxc.serie ?? null,
      folioExterno: cxc.folioExterno ?? null,
    };
  });
}

// Estados desde los que confirm() puede reclamar el lock — mismos 2 estados "abiertos" que
// ESTATUS_BLOQUEA_REUSO_CXC usa para create(), menos 'conciliada' (ya tiene movimiento).
const ESTATUS_CONFIRMABLES = ['buscando', 'candidatos'];

/**
 * agregarCxcs — agrega CxC(s) nuevas a una solicitud ya creada ("faltó añadir una tercera").
 * Solo permitido desde los mismos estados "abiertos" que confirm() (ESTATUS_CONFIRMABLES) —
 * nunca sobre 'conciliada'/'cancelada'/'confirmando'. Mantiene la MISMA fechaVenta (no se pide
 * una nueva) pero recalcula TODO lo demás (montoEsperado/tolerancia/ventana) con el matcher
 * sobre cxcs = [...existentes, ...nuevas], porque el PR1 nunca contempló que ese cómputo
 * pudiera correr dos veces sobre una misma solicitud. `candidatos[]` queda obsoleto (el monto
 * y/o la ventana cambiaron) y el status fuerza a 'buscando' aunque ya estuviera en
 * 'candidatos', para que el cron/"Buscar ahora" vuelva a evaluar desde cero.
 *
 * Mismo patrón de mitigación de carrera que create(): el check de CxC duplicada
 * (_rechazarCxcsDuplicadas) y el guardado final viajan en la MISMA transacción
 * (conTransaccion) — acá además la propia lectura/validación de `status` corre DENTRO de esa
 * transacción (vía session), para no dejar una ventana entre "leer status" y "guardar" en la
 * que otro confirm()/cancel() concurrente mueva la solicitud a un estado no-abierto.
 */
async function agregarCxcs(id, cxcsInput, actor) {
  const nuevasCxcs = _normalizarCxcs(cxcsInput);
  const [ventanaDias, tarifas] = await Promise.all([ventanaDiasConfig(), tarifasConfig()]);
  const actorSnapshot = _actorSnapshot(actor);

  return conTransaccion(async (session) => {
    const query = NumoCollectionRequest.findById(id);
    const cr = await (session ? query.session(session) : query);
    if (!cr) throw new NotFoundError('Solicitud de cobro Numo-Shopify');
    if (!ESTATUS_CONFIRMABLES.includes(cr.status)) {
      throw new ConflictError(`No se pueden agregar CxC a una solicitud en estado '${cr.status}'`);
    }

    // Fix 2 (ronda de corrección post-4R, finding real): chequeo específico ANTES de
    // _rechazarCxcsDuplicadas — repetir un erpId YA presente en cr.cxcs de ESTA MISMA solicitud
    // antes caía en el mensaje genérico "ya pertenece a OTRA solicitud abierta o conciliada",
    // que es engañoso cuando en realidad es la MISMA. Mensaje explícito y distinto para este caso.
    const erpIdsExistentes = new Set(cr.cxcs.map((c) => c.erpId));
    const yaEnEstaSolicitud = nuevasCxcs.filter((c) => erpIdsExistentes.has(c.erpId));
    if (yaEnEstaSolicitud.length > 0) {
      throw new BadRequestError(
        `La(s) CxC ${yaEnEstaSolicitud.map((c) => c.erpId).join(', ')} ya está(n) en esta misma solicitud`,
      );
    }

    await _rechazarCxcsDuplicadas(nuevasCxcs, session, id);

    const cxcsTotal = [...cr.cxcs, ...nuevasCxcs];
    const { montoEsperado, tolerancia, ventana } = _recalcularEstimacionOThrow(cxcsTotal, cr.fechaVenta, ventanaDias, tarifas);

    // Fix 1 (ronda de corrección post-4R, finding real): el cr.save() que había acá ANTES no
    // estaba guardado por status al momento de escribir — confirm()/cancel() usan
    // findOneAndUpdate con filtro de status y NUNCA llaman .save(), así que no bumpean __v y el
    // optimistic-concurrency check de Mongoose nunca dispara contra ellos. Un confirm()/cancel()
    // que corriera ENTRE el findById() de arriba y este commit final podía ver su transición de
    // estado pisada en silencio por este save, o chocar con un WriteConflict sin clasificar
    // (500 en vez de un 409 limpio). El chequeo de `ESTATUS_CONFIRMABLES` de arriba SIGUE
    // existiendo tal cual — sirve para devolver el mensaje específico y más informativo del
    // caso NO concurrente ("No se pueden agregar CxC a una solicitud en estado 'X'") — esto de
    // abajo es una SEGUNDA capa que cierra la ventana real de carrera, no un reemplazo.
    const historialEntry = _entradaHistorial('cxc-agregada', actorSnapshot, `CxC agregadas: ${nuevasCxcs.map((c) => c.erpId).join(', ')}`);
    const actualizado = await NumoCollectionRequest.findOneAndUpdate(
      { _id: id, status: { $in: ESTATUS_CONFIRMABLES } },
      {
        $set: {
          cxcs: cxcsTotal,
          montoEsperado,
          tolerancia,
          ventana,
          candidatos: [],
          status: 'buscando',
        },
        $push: { historial: historialEntry },
      },
      { session: session ?? undefined, new: true },
    );
    if (!actualizado) {
      throw new ConflictError('La solicitud cambió de estado mientras se agregaban las CxC — volvé a intentarlo');
    }
    return actualizado;
  });
}

// Fix post-F1 (validador independiente): el lock atómico de 'confirmando' resuelve la carrera
// entre dos confirm()/cancel() concurrentes, pero introduce un riesgo nuevo — si el proceso
// muere (crash/OOM; este proyecto ya sufrió mongod OOM-killed en producción, no es hipotético)
// justo entre reclamar el lock y terminar (conciliar o revertir), la solicitud queda trabada en
// 'confirmando' PARA SIEMPRE, porque ni confirm() ni cancel() matchean ese status. Todavía no
// existe un cron (Phase 3/PR2) que pueda barrer locks viejos, así que la única recuperación
// posible en este PR es que el PRÓXIMO intento de confirm()/cancel() sobre esa misma solicitud
// reclame el lock vencido en vez de chocar con un ConflictError permanente. Un lock reclamado
// hace MENOS de este umbral sigue bloqueando normalmente (no rompe el fix de F1); solo uno
// genuinamente viejo se trata como recuperable.
const CONFIRMANDO_STALE_MINUTOS = 10;

function _filtroReclamoAtomico(id) {
  const umbral = new Date(Date.now() - CONFIRMANDO_STALE_MINUTOS * 60 * 1000);
  return {
    _id: id,
    $or: [
      { status: { $in: ESTATUS_CONFIRMABLES } },
      { status: 'confirmando', updatedAt: { $lt: umbral } },
    ],
  };
}

/**
 * confirm — ÚNICO punto que vincula un BankMovement (spec.md "Manual confirmation only"):
 * siempre requiere que un usuario con collections:shopify:confirm llame esto explícitamente,
 * incluso con 1 solo candidato. Todo-o-nada: las N CxC de la solicitud se concilian juntas,
 * nunca un subconjunto (spec.md "All-or-nothing settlement on confirmation").
 *
 * Ronda de corrección post-4R (finding real de concurrencia): ANTES esto era
 * findById()->mutar en memoria->cr.save(), sin ningún lock. Dos confirm() concurrentes con
 * DOS movementId DISTINTOS sobre la MISMA solicitud podían ambos pasar el chequeo en memoria
 * (ninguno choca con el otro, son movimientos libres) y recién pelear el cr.save() al final —
 * el perdedor dejaba un BankMovement vinculado/conciliado (vía setErpIds, ya comiteado) que
 * nadie revertía, porque la solicitud "ganadora" no sabía nada del otro movimiento.
 *
 * Fix: (a) reclamo ATÓMICO de la transición de estado vía findOneAndUpdate con filtro de
 * status ANTES de tocar Drive/BankMovement — si no matchea, ConflictError inmediato sin
 * ningún efecto secundario; (b) recién con el lock adquirido se valida/llama setErpIds;
 * (c) si cualquier paso posterior falla, se revierte el lock con otro update atómico;
 * (d) si todo sale bien, el cierre final a 'conciliada' viaja en la MISMA cr.save() que ya
 * existía (dentro de conTransaccion, junto con setErpIds).
 */
async function confirm(id, movementId, actor) {
  const cr = await NumoCollectionRequest.findOneAndUpdate(
    _filtroReclamoAtomico(id),
    { $set: { status: 'confirmando' } },
    { new: true },
  );
  if (!cr) {
    const actual = await NumoCollectionRequest.findById(id);
    if (!actual) throw new NotFoundError('Solicitud de cobro Numo-Shopify');
    if (actual.status === 'conciliada') throw new ConflictError('Esta solicitud ya fue conciliada');
    if (actual.status === 'cancelada') throw new ConflictError('Esta solicitud está cancelada');
    // status === 'confirmando' y todavía DENTRO del umbral de staleness: otro confirm()
    // concurrente ya reclamó el lock hace poco — es el caso normal de F1, no el de Fix 5.
    throw new ConflictError('Esta solicitud ya está siendo confirmada por otro proceso — intentá de nuevo en un momento');
  }

  // Status al que revertir si algo falla DESPUÉS del lock — reconstruido desde candidatos[]
  // porque {new:true} ya no expone el valor previo; es la MISMA regla que usa el matcher
  // (Phase 3) para decidir buscando vs. candidatos, así que nunca queda inconsistente.
  const statusParaRevertir = (cr.candidatos ?? []).length > 0 ? 'candidatos' : 'buscando';

  let movActualizado;
  try {
    // (b) Validaciones de negocio — YA con el lock, ANTES de tocar Drive/BankMovement.
    if ((cr.candidatos ?? []).length === 0) {
      throw new BadRequestError('Todavía no hay candidatos para esta solicitud — esperá a que el buscador proponga alguno');
    }
    const movementIdStr = String(movementId);
    if (!cr.candidatos.some((c) => String(c.movementId) === movementIdStr)) {
      throw new BadRequestError('El movimiento indicado no es un candidato de esta solicitud');
    }

    const actorSnapshot = _actorSnapshot(actor);

    movActualizado = await conTransaccion(async (session) => {
      const query = BankMovement.findById(movementId);
      const mov = await (session ? query.session(session) : query);
      if (!mov) throw new NotFoundError('Movimiento bancario');

      const deposito = _redondear2(Math.abs(mov.deposito ?? 0));
      if (!(deposito > 0)) {
        throw new BadRequestError('El movimiento bancario no tiene un depósito válido (deposito debe ser > 0)');
      }
      // Re-validar tolerancia contra el depósito REAL — nunca confiar ciegamente en que
      // movementId ya estaba en candidatos[]: el cron (Phase 3) pudo haber vuelto a correr
      // entre que se mostró la lista al usuario y el click de "confirmar", o el candidato
      // pudo haber quedado desactualizado por cualquier otro motivo.
      const diferencia = Math.abs(deposito - (cr.montoEsperado ?? 0));
      if (diferencia > (cr.tolerancia ?? 0)) {
        throw new ConflictError(
          `El depósito ($${deposito}) quedó fuera de tolerancia del monto esperado `
          + `($${cr.montoEsperado} ± $${cr.tolerancia}) — volvé a buscar candidatos antes de confirmar.`,
        );
      }

      const links = _construirErpLinksConfirm(cr.cxcs, deposito);
      const actualizado = await bankService.setErpIds(movementId, links, actor, { session, guardSinVinculos: true });

      cr.status = 'conciliada';
      cr.conciliacion = { movementId, por: actorSnapshot, at: new Date() };
      _agregarHistorial(cr, 'conciliada', actorSnapshot);
      await cr.save(session ? { session } : undefined);

      return actualizado;
    });
  } catch (err) {
    // (c) Revertir el lock — nunca dejar la solicitud trabada en 'confirmando' si algo falló
    // ANTES de llegar a 'conciliada' (si cr.save() ya comiteó 'conciliada', este catch nunca
    // se alcanza — el try ya habría retornado).
    //
    // RESIL-001 (ronda de corrección post-review): si este MISMO revert también falla (ej.
    // Mongo caído en el peor momento posible), el error de negocio original (`err`, la razón
    // REAL por la que falló la confirmación) se perdía en silencio — el caller terminaba
    // viendo el error de infraestructura del revert, no la causa real. Ahora el revert va en
    // su propio try/catch: si falla, se loguean AMBOS errores (console.error, mismo patrón
    // que numoShopifyMatchCron.js) y de todos modos se relanza el error de NEGOCIO original
    // (nunca el del revert) — es el único de los dos que el caller necesita para reaccionar.
    try {
      await NumoCollectionRequest.updateOne(
        { _id: id, status: 'confirmando' },
        { $set: { status: statusParaRevertir } },
      );
    } catch (revertErr) {
      console.error(
        `[NumoCollectionRequest.confirm] Solicitud ${id}: el revert del lock 'confirmando' `
        + `TAMBIÉN falló tras un error de negocio — error original="${err.message}" | `
        + `error del revert="${revertErr.message}"`,
      );
    }
    throw err;
  }

  // Notificar DESPUÉS del try/catch — un fallo acá (ej. socket caído) nunca debe revertir una
  // conciliación que ya comiteó correctamente.
  emitToBanco(movActualizado.banco, 'bank:movement:updated', movActualizado);
  return cr;
}

// ── Phase 2.4: cancel / setRevisionManual / unlink hook ─────────────────────────────────

/**
 * cancel — spec.md "Cancellation": nunca cancela una 'conciliada'; descarta candidatos[] sin
 * tocar ningún BankMovement. `puedeCancelarCualquiera` llega YA resuelto por la ruta
 * (permiso collections:shopify:confirm) — sin él, solo el propio solicitante puede cancelar.
 *
 * Ronda de corrección post-4R: mismo patrón atómico que confirm() — la transición de estado
 * es UN SOLO findOneAndUpdate con filtro de status, nunca findById()->mutar->save(). Sin
 * esto, un cancel() y un confirm() concurrentes sobre la misma solicitud podían pelear el
 * save() final y el que escribiera último "ganaba" sin importar cuál reflejaba la realidad
 * (ej. cancel() pisando una conciliación real que ya había vinculado un BankMovement).
 */
async function cancel(id, actor, { puedeCancelarCualquiera = false } = {}) {
  const existente = await NumoCollectionRequest.findById(id);
  if (!existente) throw new NotFoundError('Solicitud de cobro Numo-Shopify');
  if (!puedeCancelarCualquiera && existente.solicitante?.userId !== actor?._id) {
    throw new ForbiddenError('No puedes cancelar una solicitud de otro usuario');
  }

  const actorSnapshot = _actorSnapshot(actor);
  const cr = await NumoCollectionRequest.findOneAndUpdate(
    _filtroReclamoAtomico(id),
    {
      $set: {
        status: 'cancelada', candidatos: [], canceladoPor: actorSnapshot, canceladoAt: new Date(),
      },
      $push: { historial: _entradaHistorial('cancelada', actorSnapshot) },
    },
    { new: true },
  );
  if (!cr) {
    // Perdió la carrera: el status cambió entre el chequeo de ownership de arriba y este
    // update (ej. un confirm() concurrente ya la dejó 'conciliada' o 'confirmando').
    const actual = await NumoCollectionRequest.findById(id);
    if (actual?.status === 'conciliada') throw new ConflictError('No se puede cancelar una solicitud ya conciliada');
    throw new ConflictError('Esta solicitud ya no está en un estado cancelable');
  }
  return cr;
}

// Estados terminales — ningún campo de la solicitud (ni revisionManual) debería cambiar una
// vez ahí. Reusado por setRevisionManual() (ronda de corrección post-4R: el modelo YA
// documentaba "cualquier estado NO terminal" pero el código nunca lo chequeaba).
const ESTATUS_TERMINALES = ['conciliada', 'cancelada'];

/**
 * assertPuedeAccederSolicitud — RISK-001 (ronda de corrección post-review, hallazgo
 * determinístico): reusado por POST /:id/buscar (numo-collection-request.routes.js), que
 * solo exigía permitAny(write, confirm) SIN chequear ownership — cualquier usuario con SOLO
 * collections:shopify:write podía disparar una búsqueda puntual y leer CUALQUIER solicitud
 * ajena, no solo las propias. Mismo criterio EXACTO que cancel() (`solicitante.userId !==
 * actor._id`) — un actor con collections:shopify:confirm sigue pudiendo actuar sobre
 * cualquier solicitud (intencional, spec.md).
 */
async function assertPuedeAccederSolicitud(id, actor, puedeConfirmar = false) {
  if (puedeConfirmar) return;
  const existente = await NumoCollectionRequest.findById(id);
  if (!existente) throw new NotFoundError('Solicitud de cobro Numo-Shopify');
  if (existente.solicitante?.userId !== actor?._id) {
    throw new ForbiddenError('No puedes acceder a una solicitud de otro usuario');
  }
}

/**
 * setRevisionManual — spec.md "Store role can set but not clear the flag": prender el flag
 * nunca requiere permiso extra; APAGARLO (activo:false) sí requiere `puedeConfirmar` (llega
 * YA resuelto por la ruta — permiso collections:shopify:confirm). El flag NUNCA pausa el job
 * de matching (ver NumoCollectionRequest.model.js) — este service tampoco lo toca.
 *
 * Ronda de corrección post-4R (finding real): el modelo documenta "revisionManual puede
 * estar activo en CUALQUIER estado NO terminal", pero el código no chequeaba `status` en
 * absoluto — una solicitud ya 'conciliada'/'cancelada' podía seguir recibiendo cambios de
 * revisionManual sin ningún efecto real (nadie vuelve a leerlo), confundiendo la auditoría.
 *
 * RISK-001 (ronda de corrección post-review): mismo criterio de ownership que cancel() —
 * un actor con SOLO collections:shopify:write solo puede prender/apagar el flag
 * de SU PROPIA solicitud; uno con collections:shopify:confirm puede actuar sobre cualquiera.
 */
async function setRevisionManual(id, { activo, motivo = null }, actor, { puedeConfirmar = false } = {}) {
  const cr = await NumoCollectionRequest.findById(id);
  if (!cr) throw new NotFoundError('Solicitud de cobro Numo-Shopify');
  if (!puedeConfirmar && cr.solicitante?.userId !== actor?._id) {
    throw new ForbiddenError('No puedes modificar la revisión manual de una solicitud de otro usuario');
  }
  if (ESTATUS_TERMINALES.includes(cr.status)) {
    throw new ConflictError(`No se puede modificar revisionManual en un estado terminal (status=${cr.status})`);
  }
  if (activo === false && !puedeConfirmar) {
    throw new ForbiddenError('No tienes permiso para quitar la revisión manual');
  }

  const actorSnapshot = _actorSnapshot(actor);
  cr.revisionManual = { activo: !!activo, motivo, por: actorSnapshot, at: new Date() };
  _agregarHistorial(cr, activo ? 'revision-manual-activada' : 'revision-manual-desactivada', actorSnapshot);
  await cr.save();
  return cr;
}

/**
 * _revertirConciliacionPorDesvinculacion — hook registrado en bank.service.js
 * (registerErpUnlinkHook, ver init() abajo). design.md "Unlink sync": si el erpId
 * desvinculado pertenecía a una solicitud 'conciliada' sobre ESE movimiento, la solicitud
 * vuelve a 'buscando' (nunca queda "conciliada" con un link que ya no existe).
 */
async function _revertirConciliacionPorDesvinculacion({ erpId, movementId, session, user }) {
  const query = NumoCollectionRequest.findOne({
    status: 'conciliada',
    'conciliacion.movementId': movementId,
    'cxcs.erpId': erpId,
  });
  const cr = await (session ? query.session(session) : query);
  if (!cr) return;

  const actorSnapshot = _actorSnapshot(user);
  cr.status = 'buscando';
  cr.conciliacion = null;
  _agregarHistorial(cr, 'revertida-por-desvinculacion', actorSnapshot, `erpId ${erpId} desvinculado del movimiento ${movementId}`);
  await cr.save(session ? { session } : undefined);
}

// Registro del hook — mismo patrón que caja-transferencia-revert.service.js#init(): este
// módulo se registra a sí mismo cuando algo lo requiere (Phase 3, routes), bank.service.js
// nunca importa nada de acá.
function init() {
  bankService.registerErpUnlinkHook(_revertirConciliacionPorDesvinculacion);
}

module.exports = {
  create, list, listMine, stats, confirm, cancel, setRevisionManual, agregarCxcs,
  assertPuedeAccederSolicitud,
  init, _revertirConciliacionPorDesvinculacion, _construirErpLinksConfirm,
  _filtroReclamoAtomico, CONFIRMANDO_STALE_MINUTOS,
};
