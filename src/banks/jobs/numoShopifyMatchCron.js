'use strict';

// numoShopifyMatchCron.js — solicitud-cobro-numo-shopify (PR2, Phase 3.1). Job recurrente
// que re-evalúa candidatos para NumoCollectionRequest abiertas (design.md "Cron frequency" /
// "Query cost" / "Expiry") — NUNCA vincula nada (eso es confirm(), en
// numo-collection-request.service.js, fuera de este archivo).
//
// Exporta evaluarPendientes() para que:
//   - el propio cron.schedule (abajo) lo llame cada 30 min sobre TODAS las abiertas elegibles,
//   - POST /:id/buscar (numo-collection-request.routes.js, botón "Buscar ahora" — design.md
//     "Cron frequency": "Also a ... manual 'Buscar ahora' button") lo llame acotado a UNA sola
//     solicitud vía {soloIds:[id]} — MISMA lógica de matching exacta, sin duplicar código.
//
// Gateado por esWorkerPrimario() DENTRO del archivo (design.md "Cluster"), ADEMÁS del
// require-site gateado en app.js: este módulo también se requiere desde
// numo-collection-request.routes.js (sin gate, para /:id/buscar) — mismo hallazgo real
// documentado en cluster-primario.js (satSyncJob.js/credencialesAlertJob.js) — el require-site
// de app.js por sí solo no alcanza. evaluarPendientes() en sí NO está gateada: la llama la
// ruta desde CUALQUIER worker, una vez por click/creación real, sin riesgo de duplicación (no
// es un timer recurrente) — solo el cron.schedule de abajo lo está.
const cron = require('node-cron');
const NumoCollectionRequest = require('../domains/numo-collection-requests/NumoCollectionRequest.model');
const BankMovement = require('../domains/banks/BankMovement.model');
const matcher = require('../domains/numo-collection-requests/numo-shopify-matcher');
const { ventanaDiasConfig, tarifasConfig } = require('../domains/numo-collection-requests/numo-shopify-config');
const globalConfigService = require('../../shared/services/global-config.service');
const { esWorkerPrimario } = require('../../shared/utils/cluster-primario');

// design.md "Lifecycle": únicos 2 estados donde el job todavía debe buscar — mismo criterio
// que ESTATUS_CONFIRMABLES en numo-collection-request.service.js (no se reexporta desde ahí:
// design.md nunca pide un acoplamiento cron↔service, cada archivo declara su propia lista).
const ESTATUS_ABIERTOS = ['buscando', 'candidatos'];

const MS_POR_DIA = 24 * 60 * 60 * 1000;
// design.md "Expiry": una solicitud cuya ventana terminó hace más de 30 días se evalúa como
// mucho 1 vez por día (no en cada corrida de 30 min) — bound de costo para solicitudes viejas
// que nunca encontraron nada.
const DIAS_EXPIRACION_VENTANA = 30;
const THROTTLE_EXPIRADA_MS = MS_POR_DIA;

// design.md "Cron" + Phase 4 (seed manual, sin código): GlobalConfig sección `bancos`, clave
// NUMO_SHOPIFY_MATCH_ENABLED (bool, default true si no está sembrada todavía) — short-circuit
// de la corrida completa, mismo patrón try/catch que numo-shopify-config.js#ventanaDiasConfig().
// El valor se guarda como texto ('true'/'false') — ver
// global-config.service.js, `valor` es siempre string.
async function _matchEnabled() {
  let valor;
  try {
    valor = await globalConfigService.getValue('bancos', 'NUMO_SHOPIFY_MATCH_ENABLED');
  } catch (err) {
    if (err.message?.includes('No existe la configuración')) return true;
    throw err;
  }
  return valor !== 'false' && valor !== false;
}

// _elegibleParaEvaluar — design.md "Expiry". `ignorarThrottle`: true para una llamada
// explícita de un solo id (botón "Buscar ahora", POST /:id/buscar) — una acción humana
// puntual nunca debe quedar bloqueada por el throttle pensado para la corrida batch.
function _elegibleParaEvaluar(cr, ahora, { ignorarThrottle = false } = {}) {
  const hasta = cr.ventana?.hasta;
  if (!hasta) return true;
  const ventanaExpirada = (ahora.getTime() - new Date(hasta).getTime()) > DIAS_EXPIRACION_VENTANA * MS_POR_DIA;
  if (!ventanaExpirada || ignorarThrottle) return true;
  if (!cr.ultimaBusquedaAt) return true;
  return (ahora.getTime() - new Date(cr.ultimaBusquedaAt).getTime()) >= THROTTLE_EXPIRADA_MS;
}

// Mismo criterio que numo-shopify-matcher.js#_esConceptoShopify (no exportado desde ahí) —
// duplicado deliberado y chico: evitar exportar una función privada del matcher solo para esto.
function _esConceptoShopify(concepto) {
  return /shopify/i.test(concepto ?? '');
}

/**
 * evaluarPendientes — design.md "Query cost": UNA sola query batched de BankMovement sobre la
 * UNIÓN de ventanas/tolerancias de todas las solicitudes elegibles, después matchea en memoria
 * por solicitud (numo-shopify-matcher.js#rankearCandidatos). Nunca vincula nada — solo
 * actualiza candidatos[]/status/ultimaBusquedaAt/historial. Un request individual que falle
 * (try/catch) NUNCA aborta el resto del batch (spec.md "one request's failure MUST NOT abort
 * the batch").
 *
 * @param {{soloIds?: Array<string>}} [opts] soloIds: restringe a esas solicitudes puntuales
 *   (POST /:id/buscar), ignorando el throttle de ventana expirada — ver _elegibleParaEvaluar.
 */
async function evaluarPendientes({ soloIds = null } = {}) {
  if (!(await _matchEnabled())) return { evaluadas: 0, conCambios: 0 };

  const filtro = { status: { $in: ESTATUS_ABIERTOS } };
  if (soloIds) filtro._id = { $in: soloIds };

  const abiertas = await NumoCollectionRequest.find(filtro);
  const ahora = new Date();
  const pendientes = abiertas.filter((cr) => _elegibleParaEvaluar(cr, ahora, { ignorarThrottle: !!soloIds }));
  if (pendientes.length === 0) return { evaluadas: 0, conCambios: 0 };

  // RETROACTIVO (ronda "fee por forma de pago" + recálculo retroactivo): montoEsperado/
  // tolerancia/ventana se snapshotean al crear/editar la solicitud (service.create/
  // agregarCxcs) y, sin esto, NUNCA se actualizan si GlobalConfig (ventana o tarifas) cambia
  // después — una solicitud abierta vieja seguiría buscando con un monto/tolerancia/ventana
  // obsoletos para siempre. Se lee la config UNA SOLA VEZ por corrida completa (mismo criterio
  // de costo que design.md "Query cost": no una query por solicitud) y se recalcula CADA
  // solicitud pendiente contra esos valores vigentes ANTES de construir la unión de ventanas/
  // tolerancias de abajo — así la query batched de BankMovement y el matching en memoria usan
  // el valor YA actualizado, nunca el snapshot viejo.
  //
  // Fix 5 (ronda de corrección post-4R, RESIL-002 WARNING): ventanaDiasConfig()/tarifasConfig()
  // YA manejan "no existe la configuración" (clave sin sembrar) internamente, pero CUALQUIER
  // otro error (Postgres caído, CONFIG_MASTER_KEY faltante, etc.) se propagaba SIN capturar y
  // abortaba el 100% del matching de esta corrida (todas las solicitudes abiertas, no solo las
  // que necesitaban recalcularse). Degradación: si la lectura falla, se loguea y se SALTEA el
  // recálculo retroactivo COMPLETO para esta corrida — cada solicitud sigue usando los valores
  // YA guardados (montoEsperado/tolerancia/ventana persistidos), sin tocar
  // idsConEstimacionActualizada, y el resto del cron (query batched, matching, persistencia)
  // sigue funcionando igual que antes de esta ronda.
  let ventanaDiasActual;
  let tarifasActuales;
  let configVigenteOk = true;
  try {
    [ventanaDiasActual, tarifasActuales] = await Promise.all([ventanaDiasConfig(), tarifasConfig()]);
  } catch (err) {
    configVigenteOk = false;
    console.error(
      '[CronNumoShopifyMatch] No se pudo leer la configuración vigente (ventana/tarifas) — '
      + `se continúa con los valores ya guardados sin recálculo retroactivo esta corrida: ${err.message}`,
    );
  }

  // Mismo patrón try/catch por solicitud que el resto de esta función (spec.md "one request's
  // failure MUST NOT abort the batch") — una CxC corrupta (ej. formaPago inconsistente entre
  // CxC del mismo pedidoShopify, detectado por el matcher) solo excluye ESA solicitud de esta
  // corrida, nunca aborta el batch. Sigue contando en `evaluadas` (pendientes.length, sin
  // cambios), igual que el caso de ventana/monto corrupto de abajo.
  // Fix 4 (ronda de corrección post-4R, RELIABILITY-002 WARNING): captura montoEsperado ANTES
  // de pisarlo con el valor recalculado — necesario para que la entrada de historial de abajo
  // pueda mostrar el viejo->nuevo, en vez de solo el valor nuevo (que para entonces ya pisó al
  // viejo en `cr`).
  const idsConEstimacionActualizada = new Set();
  const detalleEstimacionPorId = new Map();
  const pendientesRecalculadas = [];
  for (const cr of pendientes) {
    if (!configVigenteOk) {
      // Degradado (Fix 5): sin config vigente confiable, se usa cr tal cual (valores YA
      // guardados), sin marcar ninguna estimación como actualizada.
      pendientesRecalculadas.push(cr);
      continue;
    }
    try {
      const recalculado = matcher.recalcularEstimacion(cr.cxcs, cr.fechaVenta, ventanaDiasActual, tarifasActuales);
      const ventanaDesdeVieja = cr.ventana?.desde ? new Date(cr.ventana.desde).getTime() : null;
      const ventanaHastaVieja = cr.ventana?.hasta ? new Date(cr.ventana.hasta).getTime() : null;
      const cambio = (cr.montoEsperado ?? null) !== recalculado.montoEsperado
        || (cr.tolerancia ?? null) !== recalculado.tolerancia
        || ventanaDesdeVieja !== recalculado.ventana.desde.getTime()
        || ventanaHastaVieja !== recalculado.ventana.hasta.getTime();
      if (cambio) {
        detalleEstimacionPorId.set(String(cr._id), {
          montoEsperadoAnterior: cr.montoEsperado ?? null,
          montoEsperadoNuevo: recalculado.montoEsperado,
        });
        cr.montoEsperado = recalculado.montoEsperado;
        cr.tolerancia = recalculado.tolerancia;
        cr.ventana = recalculado.ventana;
        idsConEstimacionActualizada.add(String(cr._id));
      }
      pendientesRecalculadas.push(cr);
    } catch (err) {
      console.error(`[CronNumoShopifyMatch] Solicitud ${cr._id}: error recalculando montoEsperado/tolerancia/ventana, se omite de esta corrida: ${err.message}`);
    }
  }
  if (pendientesRecalculadas.length === 0) return { evaluadas: pendientes.length, conCambios: 0 };

  // Unión de ventanas/tolerancias — design.md "Query cost": una sola query batched, nunca una
  // por solicitud. try/catch por solicitud ACÁ TAMBIÉN (no solo en el loop de matching de
  // abajo): una `ventana`/`montoEsperado` corrupta en un solo documento no debe tirar abajo el
  // cálculo de la unión para TODAS las demás (spec.md "one request's failure MUST NOT abort
  // the batch") — se excluye de `pendientesConBounds` (ni matching ni persistencia), pero
  // sigue contando en `evaluadas` (estaba en alcance de esta corrida).
  let minDesde = null; let maxHasta = null; let minLo = null; let maxHi = null;
  const pendientesConBounds = [];
  for (const cr of pendientesRecalculadas) {
    try {
      const desde = new Date(cr.ventana.desde);
      const hasta = new Date(cr.ventana.hasta);
      if (Number.isNaN(desde.getTime()) || Number.isNaN(hasta.getTime())) {
        throw new Error('ventana.desde/hasta inválida');
      }
      const lo = (cr.montoEsperado ?? 0) - (cr.tolerancia ?? 0);
      const hi = (cr.montoEsperado ?? 0) + (cr.tolerancia ?? 0);
      if (minDesde === null || desde < minDesde) minDesde = desde;
      if (maxHasta === null || hasta > maxHasta) maxHasta = hasta;
      if (minLo === null || lo < minLo) minLo = lo;
      if (maxHi === null || hi > maxHi) maxHi = hi;
      pendientesConBounds.push(cr);
    } catch (err) {
      console.error(`[CronNumoShopifyMatch] Solicitud ${cr._id} con ventana/monto inválido, se omite de esta corrida: ${err.message}`);
    }
  }
  if (pendientesConBounds.length === 0) return { evaluadas: pendientes.length, conCambios: 0 };

  const movimientos = await BankMovement.find({
    deposito: { $gte: minLo, $lte: maxHi },
    fecha: { $gte: minDesde, $lte: maxHasta },
    erpLinks: { $size: 0 },
    status: { $ne: 'identificado' },
    isActive: { $ne: false },
  }).select('banco fecha concepto deposito').lean();

  // Matching en memoria por solicitud + conteo cross-solicitud para design.md "Candidate
  // exclusivity" (badge `compartido`) — se calcula ANTES de persistir nada, sobre el
  // resultado YA rankeado de cada solicitud. try/catch por solicitud: un error de matching en
  // UNA no debe impedir que las demás se evalúen.
  const porSolicitud = [];
  const conteoPorMovimiento = new Map();
  for (const cr of pendientesConBounds) {
    try {
      const enVentanaYTolerancia = movimientos.filter((m) => {
        const deposito = m.deposito ?? 0;
        const fecha = new Date(m.fecha);
        return deposito >= (cr.montoEsperado - cr.tolerancia)
          && deposito <= (cr.montoEsperado + cr.tolerancia)
          && fecha >= new Date(cr.ventana.desde)
          && fecha <= new Date(cr.ventana.hasta);
      });
      const rankeados = matcher.rankearCandidatos(enVentanaYTolerancia, cr.montoEsperado);
      porSolicitud.push({ cr, rankeados });
      for (const m of rankeados) {
        const key = String(m._id);
        conteoPorMovimiento.set(key, (conteoPorMovimiento.get(key) ?? 0) + 1);
      }
    } catch (err) {
      console.error(`[CronNumoShopifyMatch] Error evaluando solicitud ${cr._id}: ${err.message}`);
    }
  }

  // Persistencia — try/catch por solicitud (independiente del try/catch de matching de
  // arriba): un error al guardar UNA solicitud tampoco debe impedir que las demás se guarden.
  //
  // RELIABILITY-001 (ronda de corrección post-review, corroborado por refutador): ANTES esto
  // era cr.save() incondicional sobre un documento leído con find() plano, SIN re-chequear el
  // status vigente al momento de persistir. Si confirm()/cancel() corría ENTRE la lectura de
  // arriba y este punto, el cron podía pisar el status (volviéndolo a 'candidatos'/'buscando')
  // de una solicitud que mientras tanto quedó 'conciliada' con un BankMovement real ya
  // vinculado — erpLinks del movimiento quedaba bien, pero el status de la solicitud mentía.
  // Fix: reemplazar cr.save() por un updateOne ATÓMICO con el MISMO filtro de "abierto"
  // (ESTATUS_ABIERTOS, ya declarado arriba — no uno nuevo) aplicado en el momento de
  // escribir. Si matchedCount es 0, la solicitud ya cambió de estado por fuera (confirm/
  // cancel la movió a 'confirmando'/'conciliada'/'cancelada') — se descarta ESE resultado
  // puntual (no cuenta como cambio), se loguea a nivel debug y se sigue con el resto del
  // batch sin abortarlo.
  let conCambios = 0;
  for (const { cr, rankeados } of porSolicitud) {
    try {
      const nuevosCandidatos = rankeados.map((m) => ({
        movementId: m._id,
        fecha: m.fecha,
        banco: m.banco,
        concepto: m.concepto,
        deposito: m.deposito,
        diferencia: m.diferencia,
        conceptoShopify: _esConceptoShopify(m.concepto),
        compartido: (conteoPorMovimiento.get(String(m._id)) ?? 0) > 1,
      }));

      const idsAntes = new Set((cr.candidatos ?? []).map((c) => String(c.movementId)));
      const idsAhora = new Set(nuevosCandidatos.map((c) => String(c.movementId)));
      const huboCambioCandidatos = idsAntes.size !== idsAhora.size || [...idsAhora].some((id) => !idsAntes.has(id));
      // Fix 4 (RELIABILITY-002): antes, un recálculo retroactivo que SOLO cambiara
      // montoEsperado/tolerancia/ventana (sin cambiar la lista de candidatos) no escribía nada
      // en historial[] ni se contaba en conCambios — gap de auditoría real (el usuario podía
      // ver el monto esperado mutar sin ningún rastro de cuándo/por qué).
      const huboCambioEstimacion = idsConEstimacionActualizada.has(String(cr._id));
      const huboCambio = huboCambioCandidatos || huboCambioEstimacion;

      cr.candidatos = nuevosCandidatos;
      cr.ultimaBusquedaAt = ahora;
      const sets = { candidatos: nuevosCandidatos, ultimaBusquedaAt: ahora };
      // RETROACTIVO: si el recálculo de arriba cambió montoEsperado/tolerancia/ventana contra
      // la config vigente, persistirlo en el MISMO updateOne atómico — nunca un save() aparte
      // (angostaría de nuevo la ventana de carrera que RELIABILITY-001 ya cerró).
      if (huboCambioEstimacion) {
        sets.montoEsperado = cr.montoEsperado;
        sets.tolerancia = cr.tolerancia;
        sets.ventana = cr.ventana;
      }
      const update = { $set: sets };
      if (huboCambio) {
        // spec.md "Flag does not halt the job": el status se recalcula sin importar
        // revisionManual.activo — este archivo ni siquiera lee ese flag. Recomputarlo acá
        // aunque candidatos no haya cambiado es idempotente (es función pura de
        // nuevosCandidatos.length, que en ese caso es el mismo de antes).
        cr.status = nuevosCandidatos.length > 0 ? 'candidatos' : 'buscando';
        sets.status = cr.status;

        // Una SOLA entrada de historial combinada si AMBOS cambiaron (nunca 2 — evita
        // confundir "candidatos actualizados" con una estimación que en realidad no cambió).
        let tipo;
        let detalle = null;
        if (huboCambioEstimacion) {
          const d = detalleEstimacionPorId.get(String(cr._id));
          detalle = `montoEsperado: ${d.montoEsperadoAnterior} -> ${d.montoEsperadoNuevo}`;
          tipo = huboCambioCandidatos
            ? (nuevosCandidatos.length > 0 ? 'candidatos-actualizados' : 'candidatos-vaciados')
            : 'estimacion-recalculada';
        } else {
          tipo = nuevosCandidatos.length > 0 ? 'candidatos-actualizados' : 'candidatos-vaciados';
        }
        update.$push = { historial: { at: ahora, tipo, detalle, por: null } };
      }

      const resultadoUpdate = await NumoCollectionRequest.updateOne(
        { _id: cr._id, status: { $in: ESTATUS_ABIERTOS } },
        update,
      );
      const matched = resultadoUpdate?.matchedCount ?? resultadoUpdate?.n ?? 0;
      if (matched === 0) {
        console.debug(`[CronNumoShopifyMatch] Solicitud ${cr._id} ya no está abierta (cambió de estado fuera del cron, ej. confirm()/cancel()) — se descarta este resultado puntual, sin abortar el batch.`);
        continue;
      }
      if (huboCambio) conCambios += 1;
    } catch (err) {
      console.error(`[CronNumoShopifyMatch] Error guardando solicitud ${cr._id}: ${err.message}`);
    }
  }

  return { evaluadas: pendientes.length, conCambios };
}

// Cada 30 minutos, America/Mexico_City (design.md "Cron frequency") — ver nota de cabecera
// sobre el gate DENTRO del archivo.
if (esWorkerPrimario()) {
  cron.schedule('*/30 * * * *', async () => {
    try {
      // Fix 4 (ronda de corrección post-4R): la corrida no dejaba NINGÚN rastro de éxito en
      // los logs — solo console.error en caso de falla. Sin esto, confirmar que el cron corrió
      // (y qué encontró) en producción requería ir a Mongo a comparar `ultimaBusquedaAt`.
      const resultado = await evaluarPendientes();
      console.info(`[CronNumoShopifyMatch] Corrida completa: evaluadas=${resultado.evaluadas}, conCambios=${resultado.conCambios}`);
    } catch (err) {
      console.error(`[CronNumoShopifyMatch] Error fatal: ${err.message}`);
    }
  }, { timezone: 'America/Mexico_City' });
}

module.exports = { evaluarPendientes, _elegibleParaEvaluar };
