'use strict';

// conciliacion-real.service.js — Fase 4 ("servicio orquestador") de
// "Conciliación Bancaria contra Estado de Cuenta Real" (ver spec.md/design.md,
// topic sdd/conciliacion-bancaria-estado-cuenta-real).
//
// Este módulo NO depende de que el parser (Fase 3, BLOQUEADA — esperando archivos
// reales BBVA/Banamex del usuario) exista todavía. `correrConciliacion()` recibe un
// arreglo de "líneas de estado de cuenta" YA PARSEADAS — la misma forma que
// `ConciliacionRealRun.lineas[]` guarda como snapshot: `{idx, fecha, concepto,
// deposito, retiro, saldo, numeroAutorizacion, referenciaNumerica}`. Quien invoque
// esta función (la ruta HTTP de Fase 5, todavía no construida) es responsable de
// correr el parser real cuando exista y pasarle el resultado ya parseado.
//
// Pipeline (ver design.md "Data Flow"):
//   1. Resolver el rango exacto del mes elegido (_rangoAnioMesMexico, bank.service.js)
//      y un rango ampliado ±7 días (misma ventana que usa importFile() Capa 1e) para
//      traer candidatos de BankMovement.
//   2. Capa A (evaluarCandidato, bank-match.predicates.js): evaluar cada línea
//      DENTRO del mes exacto contra TODOS los candidatos del rango ampliado.
//   3. Resolver ambigüedad (2+ candidatos por línea, o 1 candidato reclamado por 2+
//      líneas) ANTES de clasificar — ver "Ambiguity" en design.md.
//   4. Capa B (clasificación, $0 de tolerancia — ver "Closed Decisions" en tasks.md,
//      que sobreescribe la tolerancia $1/erpCuadra() de spec.md para ESTA
//      clasificación específica): retiro -> conciliado solo por Capa A; no-retiro ->
//      conciliado = identificado && erpDiferencia(mov)===0.
//   5. Persistir (ver persistir() más abajo para el detalle completo, corregido en
//      3 rondas tras la review de PR4 — 2 CRITICAL originales, el #2 en 2 pasadas,
//      más 1 CRITICAL residual en la ronda 3): la corrida nueva se inserta PRIMERO
//      como 'procesando' — este insert es ahora el MUTEX UNIVERSAL por banco+mes
//      (índice único parcial {banco,year,month,estado:'procesando'},
//      ConciliacionRealRun.model.js, ronda 3), así que compite y puede rechazarse
//      con E11000 sin importar si ya existía o no una corrida 'aplicada' previa.
//      LUEGO, ya con ese mutex ganado, se gana el claim de metadata (optimistic
//      lock por runId: voltear la 'aplicada' anterior, si la había, condicionado a
//      que siga siendo la misma que se vio al leer) y SOLO entonces se aplica el
//      bulkWrite sobre BankMovement y se promueve la corrida nueva a 'aplicada'.
//      Todo dentro de conTransaccion() (banks/shared/utils/mongo-tx.js) —
//      transacción real cuando hay soporte (replica set), fallback a escritura
//      secuencial en Mongo standalone (la topología real del stress-test del repo:
//      `mongo:7` sin `--replSet`) donde NO hay atomicidad real entre las escrituras
//      — de ahí el orden "insert procesando (mutex) -> leer vigente -> claim/flip
//      condicionado -> bulkWrite -> promover" (y NO "procesando -> bulkWrite ->
//      flip -> promover": con el flip DESPUÉS del bulkWrite, ronda 1 de este fix,
//      dos corridas concurrentes del mismo banco+mes podían escribir BankMovement
//      ambas antes de que se resolviera cuál ganaba el lock — la perdedora ya había
//      pisado datos aunque terminara 'fallida'. Con el claim ANTES del bulkWrite,
//      la perdedora nunca llega a tocar BankMovement). La ronda 2 dejó el claim
//      condicionado dentro de `if (corridaVigenteId)`, lo que saltaba el gate por
//      completo cuando NO había corrida 'aplicada' previa ("primera vez" de un
//      banco+mes): dos corridas concurrentes de "primera vez" podían ejecutar
//      ambas su bulkWrite sin competir por nada hasta el final. La ronda 3 cierra
//      ese hueco moviendo el insert de 'procesando' a primer paso, protegido por el
//      índice único nuevo, en vez de crear la corrida directo como 'aplicada'.
//
//      Ronda 4 (defecto nuevo real, encontrado por un validador de fix-delta
//      detached sobre el fix que agregó conciliacionRealHuerfanaCron.js +
//      estado-cuenta-pdf/pdf-worker-pool.js/conciliacion-matching-worker-pool.js en
//      el mismo cierre): el cron de corridas huérfanas marca 'fallida' cualquier
//      'procesando' cuyo `updatedAt` venció CONCILIACION_REAL_HUERFANA_UMBRAL_MS
//      (15 min por defecto) asumiendo que una corrida real tarda segundos. Eso deja
//      de ser cierto bajo contención real (varios bancos/meses subiéndose a la vez,
//      Mongo lento, el proceso con carga) — y como el paso 4 (bulkWrite) YA comitió
//      sin transacción real en standalone antes de llegar al paso 5, una
//      reclasificación del cron justo entre el paso 4 y el paso 5 dejaría
//      BankMovement modificados "huérfanos" de una corrida que el sistema reporta
//      'fallida'. Dos piezas cierran esto, sin tocar los worker pools (ya
//      validados, ver sus propios headers) ni la lógica del cron:
//        (a) _iniciarHeartbeat/_detenerHeartbeat (abajo): desde que el paso 1 inserta
//            'procesando' hasta que persistir() resuelve (éxito o error), un
//            `setInterval` best-effort refresca `updatedAt` cada
//            CONCILIACION_REAL_HEARTBEAT_MS (2 min por defecto) — sin importar POR
//            QUÉ tarda (contención de Mongo, cola de un worker pool si algún día el
//            orden cambiara, lo que sea), el cron nunca ve esta corrida como vencida
//            mientras el proceso que la corre sigue vivo. Tras un crash real del
//            proceso el heartbeat simplemente deja de latir (el `setInterval` muere
//            con el proceso) y el `updatedAt` vuelve a congelarse — el cron sigue
//            reclasificando correctamente las huérfanas REALES, igual que antes.
//        (b) Paso 5 (promover a 'aplicada', más abajo): si pese al heartbeat el cron
//            ganó la carrera igual (p.ej. el propio heartbeat no alcanzó a correr a
//            tiempo), el `findOneAndUpdate({runId, estado:'procesando'})` no
//            encuentra nada — en vez de lanzar un 500 genérico fingiendo que la
//            corrida falló, se intenta una recuperación explícita
//            `findOneAndUpdate({runId, estado:'fallida'})` -> 'aplicada': los
//            BankMovement YA reflejan el resultado correcto de esta corrida (el
//            bulkWrite ya comitió), así que no hay nada que revertir — lo correcto
//            es reconocer que el trabajo real se completó, dejando una nota de
//            auditoría (`recuperacionCarreraCron`, ConciliacionRealRun.model.js)
//            para que quede visible que hubo una carrera con el cron.

const { randomUUID } = require('crypto');

const { conTransaccion } = require('../../shared/utils/mongo-tx');
const { logger } = require('../../../shared/utils/logger');
const BankMovement = require('./BankMovement.model');
const ConciliacionRealRun = require('./ConciliacionRealRun.model');
const { CROSS_DATE_WINDOW_MS } = require('./bank-match.predicates');
const { _rangoAnioMesMexico } = require('./bank.service');
const { runMatchInPool } = require('./conciliacion-matching-worker-pool');
const { _clasificarCandidato, _esConciliadoDirectoPorFuenteEspecial } = require('./conciliacion-matching.pure');
const { buscarPolizaPorCxcs } = require('../polizas/poliza-busqueda-por-cxc.repository');
const { construirSerieFolio } = require('../polizas/poliza-busqueda-por-cxc.pure');
const {
  NotFoundError, BadRequestError, ConflictError, UnprocessableError,
} = require('../../shared/errors/AppError');

// Guard documentado en design.md ("Blocked vs Ready" / "Architecture Decisions" —
// "Missing in Numo" lines): un mes son unos pocos miles de líneas, muy por debajo
// del límite de 16MB de un doc de Mongo. 20,000 es el techo acordado.
const MAX_LINEAS = 20000;

// Intervalo del heartbeat de 'procesando' (ver "Ronda 4" en el comentario de cabecera
// de este archivo) — deliberadamente mucho más chico que
// CONCILIACION_REAL_HUERFANA_UMBRAL_MS (15 min por defecto,
// jobs/conciliacionRealHuerfanaCron.js) para que, aunque un solo tick llegue tarde
// (GC pause, Mongo lento), el próximo tick refresque `updatedAt` mucho antes de que
// el cron la vea vencida.
const HEARTBEAT_MS = parseInt(process.env.CONCILIACION_REAL_HEARTBEAT_MS, 10) || 2 * 60 * 1000;

// ── Helpers puros ────────────────────────────────────────────────────────────

function _usuarioSnapshot(usuario) {
  return {
    userId: usuario?._id ?? usuario?.userId ?? null,
    nombre: usuario?.nombre ?? usuario?.email ?? null,
  };
}

// _iniciarHeartbeat/_detenerHeartbeat — ver "Ronda 4 (a)" en el comentario de
// cabecera: mantiene `updatedAt` fresco mientras una corrida sigue 'procesando' EN
// ESTE proceso, para que conciliacionRealHuerfanaCron.js nunca la reclasifique
// 'fallida' mientras sigue genuinamente viva. Deliberadamente SIN `session`: es un
// refresco best-effort fuera de la transacción de persistir() (no forma parte de
// ningún invariante que la transacción deba proteger) — si la transacción termina
// abortando, el único efecto perdido es que 'updatedAt' quedó más fresco de lo que
// "debería", lo cual nunca causa daño (como mucho, retrasa una reclasificación que
// de todos modos ya no aplica porque la corrida terminó). `unref()` para no mantener
// vivo el proceso (mismo criterio que los worker pools) ni colgar Jest.
function _iniciarHeartbeat(runId) {
  const timer = setInterval(() => {
    ConciliacionRealRun.updateOne(
      { runId, estado: 'procesando' },
      { $set: { updatedAt: new Date() } },
    ).catch((err) => {
      logger.warn(`[conciliacion-real] heartbeat de la corrida ${runId} falló (no fatal): ${err.message}`);
    });
  }, HEARTBEAT_MS);
  timer.unref?.();
  return timer;
}

function _detenerHeartbeat(timer) {
  clearInterval(timer);
}

// `_clasificarCandidato` (clasificador puro de Capa B) y `_snapshotLinea` ahora
// viven en conciliacion-matching.pure.js, junto con el resto del cómputo de
// matching que antes estaba inline acá (ver nota en correrConciliacion, más
// abajo, sobre por qué se movió a un worker thread) — `_clasificarCandidato`
// se re-importa arriba solo para no romper el contrato de export de este
// módulo (los tests de la Sección 1 lo importan desde acá).

// ── correrConciliacion ───────────────────────────────────────────────────────

/**
 * Corre (o re-corre) la conciliación contra el estado de cuenta real de un
 * banco+mes. Cada llamada crea un runId nuevo y re-evalúa el mes COMPLETO desde
 * cero — "la corrida más reciente siempre gana" (spec.md "Progressive Re-upload").
 *
 * @param {string} banco
 * @param {number} year
 * @param {number} month - 1-12
 * @param {Array<{idx:number, fecha:Date, concepto:?string, deposito:?number,
 *   retiro:?number, saldo:?number, numeroAutorizacion:?string,
 *   referenciaNumerica:?string}>} lineas - líneas YA PARSEADAS del estado de
 *   cuenta real (el parser de Fase 3, bloqueado, es responsabilidad del caller).
 * @param {{_id:?string, userId:?string, nombre:?string, email:?string}} usuario
 * @param {{nombre:?string, sha256:?string}} [archivo] - metadata del archivo
 *   subido; opcional porque Fase 4 no invoca el parser (no hay buffer acá
 *   todavía) — el caller de Fase 5 podrá pasarla cuando conecte el parser real.
 * @param {string|null} [rolActual] - rol del usuario que corre la conciliación;
 *   si viene (no tiene banks:ocultar-roles:bypass/banks:admin), excluye de los
 *   candidatos los BankMovement ocultos-por-regla para ese rol (mismo patrón
 *   que getStatusStats/getAvailableYears/listMovimientosAuxiliar en
 *   bank.service.js). CRITICAL de riesgo (revisión 4R): este módulo nunca
 *   aplicaba este filtro desde Fase 4 (en producción) — este fix NO recalcula
 *   corridas YA EXISTENTES en BD, solo aplica a corridas NUEVAS desde ahora.
 */
async function correrConciliacion(banco, year, month, lineas, usuario, archivo = null, rolActual = null) {
  if (!banco) throw new BadRequestError('banco es requerido');
  const y = parseInt(year, 10);
  const m = parseInt(month, 10);
  if (!y || !m || m < 1 || m > 12) throw new BadRequestError('year y month (1-12) son requeridos');
  if (!Array.isArray(lineas)) throw new BadRequestError('lineas debe ser un arreglo');
  if (lineas.length > MAX_LINEAS) {
    throw new UnprocessableError(`El estado de cuenta excede el límite de ${MAX_LINEAS} líneas.`);
  }

  const rangoMes = _rangoAnioMesMexico(y, m);
  const rangoAmpliado = {
    $gte: new Date(rangoMes.$gte.getTime() - CROSS_DATE_WINDOW_MS),
    $lt: new Date(rangoMes.$lt.getTime() + CROSS_DATE_WINDOW_MS),
  };

  // CRITICAL de riesgo (revisión 4R, preexistente desde Fase 4 en producción):
  // igual que el resto del módulo Bancos (ver getStatusStats/getAvailableYears/
  // listMovimientosAuxiliar en bank.service.js), los candidatos deben excluir
  // movimientos ocultos-por-regla para el rol que corre la conciliación.
  const candidatoFilter = { banco, isActive: true, fecha: rangoAmpliado, oculto: { $ne: true } };
  if (rolActual) candidatoFilter.ocultoRoles = { $ne: rolActual };
  const candidatos = await BankMovement.find(candidatoFilter).lean();
  const candidatosPorId = new Map(candidatos.map((c) => [String(c._id), c]));

  const runId = randomUUID();
  const now = new Date();

  // El matching (Capa A + Capa B, antes un loop O(n×m) inline acá mismo) ahora
  // corre en un worker thread dedicado (conciliacion-matching-worker-pool.js —
  // mismo patrón que estado-cuenta-pdf/pdf-worker-pool.js y
  // collection-requests/ocr-worker-pool.js, fix del hallazgo BLOCKER de
  // resiliencia: un mes son unos pocos miles de líneas × candidatos, CPU-bound
  // y síncrono, bloqueaba TODO el backend mientras corría en el hilo
  // principal). `candidatos` viaja con `_id` ya convertido a String: el
  // structured clone de worker_threads NO preserva el prototipo de un
  // ObjectId real (lo deja como objeto plano sin `toString()` hexadecimal) —
  // ver conciliacion-matching.pure.js para el detalle completo de qué campos
  // de `cand` sí sobreviven el clone sin conversión (todos primitivos/Date).
  const candidatosParaMatching = candidatos.map((c) => ({ ...c, _id: String(c._id) }));
  const {
    lineasFinal, resumen, movUpdates, sobraIds,
  } = await runMatchInPool({
    lineas, candidatos: candidatosParaMatching, rangoMes, banco, runId,
  });

  const nuevaCorrida = {
    runId,
    banco,
    year: y,
    month: m,
    archivo: { nombre: archivo?.nombre ?? null, sha256: archivo?.sha256 ?? null },
    usuario: _usuarioSnapshot(usuario),
    estado: 'procesando',
    resumen,
    lineas: lineasFinal,
    sobraIds,
  };

  // Marca best-effort (nunca lanza) una corrida 'procesando' como 'fallida' cuando
  // algo revienta antes de poder promoverla — no bloquea el índice único parcial
  // (que solo mira estado:'aplicada'), así que esto es solo para que
  // listarCorridas() no la muestre como ambigua/colgada; si el marcado mismo
  // falla, se loguea y se sigue (el error original siempre se re-lanza).
  async function marcarFallida(session) {
    await ConciliacionRealRun.updateOne(
      { runId, estado: 'procesando' },
      { $set: { estado: 'fallida' } },
      { session },
    ).catch((err) => {
      logger.warn(`[conciliacion-real] no se pudo marcar 'fallida' la corrida ${runId}: ${err.message}`);
    });
  }

  async function persistir(session) {
    // 1) Insertar la corrida nueva en 'procesando' — PRIMER paso, antes de leer
    //    nada más (ronda 3 del fix del CRITICAL residual de la review de PR4).
    //    Este insert es ahora el MUTEX UNIVERSAL por banco+mes: el índice único
    //    parcial {banco,year,month,estado:'procesando'} (ConciliacionRealRun.model.js)
    //    garantiza que, en cualquier instante, como máximo UNA corrida puede estar
    //    'procesando' para un banco+mes dado — sin importar si ya existe o no una
    //    corrida 'aplicada' previa. Antes de este fix, el claim/flip de más abajo
    //    vivía ENTERO dentro de `if (corridaVigenteId)`, así que la PRIMERA
    //    conciliación de un banco+mes (sin corrida 'aplicada' previa que voltear,
    //    corridaVigenteId===null) se saltaba el gate por completo: dos corridas
    //    concurrentes de "primera vez" (p.ej. dos usuarios subiendo el mismo
    //    archivo de un banco nuevo a la vez) podían ejecutar AMBAS su bulkWrite
    //    sobre los mismos BankMovement, pisándose en silencio, antes de competir
    //    recién al final por el índice único de 'aplicada' — para entonces el dato
    //    real ya estaba corrupto, sin rollback. Con este insert como primer paso,
    //    la corrida perdedora (de "primera vez" o de re-subida, da igual) recibe
    //    E11000 acá mismo — traducido a ConflictError por _traducirErrorDuplicado
    //    en el catch de correrConciliacion, el mismo helper que ya traduce el
    //    E11000 del índice de 'aplicada' más abajo — y nunca llega a leer
    //    corridaVigente ni a tocar BankMovement. Como una corrida sale de
    //    'procesando' (a 'aplicada' o 'fallida') antes de terminar, el slot se
    //    libera para la siguiente re-subida de ese banco+mes.
    const [runDoc] = await ConciliacionRealRun.create([nuevaCorrida], { session });

    // Desde acá ("Ronda 4", ver comentario de cabecera) hasta que persistir()
    // resuelve (éxito o error) refrescamos `updatedAt` best-effort para que
    // conciliacionRealHuerfanaCron.js nunca confunda esta corrida, genuinamente
    // viva, con una huérfana real — el `finally` la detiene sin importar por dónde
    // salga (promoción exitosa, ConflictError del paso 3, error del bulkWrite).
    const heartbeat = _iniciarHeartbeat(runId);
    try {
      // 2) Captura la corrida 'aplicada' vigente de este banco+mes (si hay), YA con
      //    el mutex de 'procesando' del paso 1 ganado — es la base del optimistic
      //    lock del paso 3 (el flip de metadata de cuál era la corrida anterior).
      const corridaVigente = await ConciliacionRealRun.findOne(
        { banco, year: y, month: m, estado: 'aplicada' },
        null,
        { session },
      ).lean();
      const corridaVigenteId = corridaVigente?.runId ?? null;

      // 3) CLAIM de metadata — ANTES de tocar BankMovement (ronda 2 del fix del
      //    CRITICAL #2 de la review de PR4): voltear la corrida 'aplicada' anterior
      //    (si la había) condicionado a que siga siendo la MISMA que vimos en el
      //    paso 2 (optimistic lock por runId). Con el mutex universal del paso 1 ya
      //    serializando TODOS los intentos concurrentes de este banco+mes (haya o no
      //    corrida previa), este flip ya no es el único mecanismo de protección
      //    contra la carrera — sigue existiendo para dejar la metadata de la corrida
      //    anterior correcta ('reemplazada') y como red de seguridad adicional. Si
      //    ya no encuentra la corrida vigente esperada (caso que en la práctica el
      //    mutex del paso 1 vuelve inalcanzable salvo bug futuro), se rechaza con
      //    409 ANTES de ejecutar el bulkWrite, no después.
      if (corridaVigenteId) {
        const flip = await ConciliacionRealRun.findOneAndUpdate(
          { banco, year: y, month: m, estado: 'aplicada', runId: corridaVigenteId },
          { $set: { estado: 'reemplazada' } },
          { session },
        );
        if (!flip) {
          await marcarFallida(session);
          logger.warn(`[conciliacion-real] corrida ${runId} abortada: otra corrida ya reemplazó la vigente de ${banco} ${y}-${m} antes de escribir BankMovement.`);
          throw new ConflictError(
            `Otra corrida reemplazó la conciliación vigente de ${banco} ${y}-${m} mientras esta se procesaba. Vuelve a intentar.`,
          );
        }
      }

      // 4) Solo con el claim ya ganado: aplicar los cambios a BankMovement antes de
      //    prometer nada a 'aplicada' (CRITICAL #1 original de la review de PR4): si
      //    esto revienta a medio camino en Mongo standalone (sin transacción real),
      //    la corrida nueva queda 'procesando' -> 'fallida' y la corrida anterior
      //    (ya 'reemplazada' por el paso 3, si existía) no vuelve a quedar huérfana
      //    bloqueando el índice único.
      if (movUpdates.size > 0) {
        const ops = [];
        for (const [id, conciliacionReal] of movUpdates) {
          const candActual = candidatosPorId.get(id);
          ops.push({
            updateOne: {
              filter: { _id: id },
              update: {
                $set: { conciliacionReal },
                $push: {
                  _changelog: {
                    at: now,
                    via: 'conciliacion-real',
                    campo: 'conciliacionReal',
                    de: candActual?.conciliacionReal ?? null,
                    a: conciliacionReal,
                    runId,
                  },
                },
              },
            },
          });
        }
        try {
          await BankMovement.bulkWrite(ops, { ordered: false, session });
        } catch (err) {
          await marcarFallida(session);
          throw err;
        }
      }

      // 5) Promover la corrida nueva a 'aplicada'. Si no había corrida vigente en el
      //    paso 2 pero alguien insertó una entre tanto, este $set choca con el
      //    índice único parcial (E11000 — mismo contrato de error que antes, ver
      //    catch de correrConciliacion abajo).
      let promovida = await ConciliacionRealRun.findOneAndUpdate(
        { runId, estado: 'procesando' },
        { $set: { estado: 'aplicada' } },
        { session, new: true },
      );
      if (!promovida) {
        // Ronda 4 (ver comentario de cabecera, "(b)"): no encontrar la corrida en
        // 'procesando' acá YA NO implica necesariamente un estado inesperado — el
        // heartbeat de arriba reduce la ventana pero no la elimina del todo (p.ej.
        // si el propio heartbeat no alcanzó a correr a tiempo bajo contención
        // extrema). El paso 4 (bulkWrite) de más arriba YA comitió sin transacción
        // real en standalone: si conciliacionRealHuerfanaCron.js ganó la carrera y
        // marcó esta corrida 'fallida' justo en este instante, los BankMovement YA
        // reflejan el resultado correcto de esta corrida — no hay nada que
        // revertir. Se intenta una recuperación explícita y auditable en vez de
        // lanzar el 500 genérico de abajo fingiendo que la corrida falló.
        const recuperada = await ConciliacionRealRun.findOneAndUpdate(
          { runId, estado: 'fallida' },
          {
            $set: {
              estado: 'aplicada',
              recuperacionCarreraCron: {
                at: now,
                nota: 'conciliacionRealHuerfanaCron.js marcó esta corrida \'fallida\' entre el bulkWrite sobre BankMovement (ya comiteado) y la promoción final a \'aplicada\'; los datos reales ya reflejaban el resultado de esta corrida, así que se recuperó a \'aplicada\' en vez de dejarla \'fallida\' con cambios huérfanos.',
              },
            },
          },
          { session, new: true },
        );
        if (!recuperada) {
          throw new Error(`conciliacion-real: no se pudo promover la corrida ${runId} a 'aplicada' (estado inesperado).`);
        }
        logger.warn(`[conciliacion-real] corrida ${runId} recuperada 'aplicada' tras una carrera con conciliacionRealHuerfanaCron.js (BankMovement ya reflejaba el resultado correcto).`);
        promovida = recuperada;
      }

      return promovida;
    } finally {
      _detenerHeartbeat(heartbeat);
    }
  }

  let runDoc;
  try {
    runDoc = await conTransaccion(persistir);
  } catch (err) {
    throw _traducirErrorDuplicado(err, banco, y, m);
  }

  return runDoc?.toObject ? runDoc.toObject() : runDoc;
}

function _traducirErrorDuplicado(err, banco, year, month) {
  if (err?.code === 11000) {
    return new ConflictError(
      `Ya hay una corrida aplicándose para ${banco} ${year}-${month}. Intenta de nuevo en unos segundos.`,
    );
  }
  return err;
}

// ── obtenerCorrida / listarCorridas ──────────────────────────────────────────

async function obtenerCorrida(runId) {
  const run = await ConciliacionRealRun.findOne({ runId }).lean();
  if (!run) throw new NotFoundError('Corrida de conciliación');
  return run;
}

async function listarCorridas({ banco, year, month }) {
  if (!banco || !year || !month) {
    throw new BadRequestError('banco, year y month son requeridos');
  }
  return ConciliacionRealRun.find({ banco, year: parseInt(year, 10), month: parseInt(month, 10) })
    .sort({ createdAt: -1 })
    .select('-lineas -sobraIds')
    .lean();
}

// ── obtenerCruceConPolizas ───────────────────────────────────────────────────

/**
 * Cruza, por cada línea de una corrida, el resultado de Fase A (ya persistido en
 * `lineas[].resultado`) con el resultado REAL de Fase B (`buscarPolizaPorCxcs`,
 * poliza-busqueda-por-cxc.repository.js) para cada CxC de los `erpLinks[]` de los
 * BankMovement que esa línea matcheó. Vista de SOLO LECTURA (change
 * conciliacion-manual-fase-c, design.md "Backend" — ver el contrato exacto de
 * respuesta ahí). No modifica nada de Fase A ni de Fase B, ambas se consumen tal
 * cual.
 *
 * @param {string} runId
 * @returns {Promise<{runId:string, banco:string, year:number, month:number,
 *   lineas:Array<{idx:number, resultado:string, fecha:?Date, concepto:?string,
 *   deposito:?number, movimientos:Array<{movementId:string, ficha:?string,
 *   fichaEfectivoLinks:Array<{fichaEfectivoId:string, folio:?number, anio:?number, sucursal:?string, importe:?number}>,
 *   justificacionManual:?string, justificacionManualNombre:?string, justificacionManualAt:?Date,
 *   cxcs:Array<{erpId:string, serie:?string, folioExterno:?string, folioFiscal:?string,
 *   polizas:Array<{polizaId:number, polizaNumero:number, folioContpaq:?number}>}>}>}>}>}
 */
// Lista plana de CxC deduplicados por Serie-Folio (misma clave que arma
// internamente poliza-busqueda-por-cxc.repository.js) — Fase B se consulta UNA
// sola vez para todos los movimientos recibidos, nunca una vez por
// movimiento/línea. Extraído de obtenerCruceConPolizas() (sin cambio de
// comportamiento) para reusarlo también en obtenerCruceSinEstadoCuenta().
async function _armarPolizasPorSerieFolio(movimientos) {
  const cxcsPorSerieFolio = new Map();
  for (const mov of movimientos) {
    for (const link of mov.erpLinks || []) {
      const serieFolio = construirSerieFolio(link);
      if (serieFolio && !cxcsPorSerieFolio.has(serieFolio)) {
        cxcsPorSerieFolio.set(serieFolio, { serie: link.serie ?? null, folioExterno: link.folioExterno ?? null });
      }
    }
  }
  return cxcsPorSerieFolio.size
    ? buscarPolizaPorCxcs([...cxcsPorSerieFolio.values()])
    : new Map();
}

// Arma un `MovimientoConCxcs` (cxcs+pólizas cruzadas contra Fase B, ficha,
// fichaEfectivoLinks, justificación manual) a partir de un BankMovement YA
// TRAÍDO. Extraído de obtenerCruceConPolizas() (sin cambio de comportamiento)
// para reusarlo también en obtenerCruceSinEstadoCuenta(). `mov` puede ser
// `undefined` (línea sin match real, caso ya existente de
// obtenerCruceConPolizas()) -- todos los campos caen a su default.
function _construirMovimientoConCxcs(mov, movId, polizasPorSerieFolio) {
  const cxcs = (mov?.erpLinks || []).map((link) => {
    const serieFolio = construirSerieFolio(link);
    return {
      // Pedido explícito del usuario (2026-12-22, "vincular/desvincular CxC desde
      // Conciliación Manual"): sin esto, el frontend no tiene con qué llamar a
      // removeErpId(movementId, erpId) -- antes esta proyección era deliberadamente
      // de solo lectura y nunca necesitó exponer el id real de la CxC.
      erpId: link.erpId ?? null,
      serie: link.serie ?? null,
      folioExterno: link.folioExterno ?? null,
      folioFiscal: link.folioFiscal ?? null,
      polizas: serieFolio ? (polizasPorSerieFolio.get(serieFolio) ?? []) : [],
    };
  });
  return {
    movementId: String(movId),
    folioNumo: mov?.folio ?? null,
    // Identificado por ficha física (BankMovement.model.js#ficha) en vez de CxC --
    // sin esto, la UI no podía distinguir "sin CxC vinculadas" de "identificado,
    // pero con ficha" (ver conciliacion-matching.pure.js, misma noción de ficha).
    ficha: mov?.ficha ?? null,
    // Identificado por Ficha de efectivo (fichaEfectivoLinks[], "Fichas de efectivo ↔
    // Depósito en efectivo") -- mismo motivo que `ficha` arriba: sin esto la UI
    // mostraba "Sin CxC vinculadas" para movimientos que SÍ estaban identificados,
    // solo que por esta vía en vez de ficha legacy o CxC (caso real 2026-12-22,
    // Ref. 301314).
    fichaEfectivoLinks: (mov?.fichaEfectivoLinks || []).map((l) => ({
      // Mismo motivo que `erpId` en cxcs arriba: hace falta para
      // removeFichaEfectivoId(movementId, fichaEfectivoId) desde el modal simplificado.
      fichaEfectivoId: l.fichaEfectivoId ? String(l.fichaEfectivoId) : null,
      folio: l.folio ?? null, anio: l.anio ?? null, sucursal: l.sucursal ?? null, importe: l.importe ?? null,
    })),
    saldoErp: mov?.saldoErp ?? null,
    // Nota de auditoría para un retiro ya 'conciliado' sin CxC/ficha que lo respalde
    // (pedido explícito del usuario, 2026-12-22) -- ver BankMovement.model.js y
    // bank.service.js#setJustificacionManual. Puramente informativa: no afecta
    // `resultado` ni el clasificador puro.
    justificacionManual: mov?.justificacionManual ?? null,
    justificacionManualNombre: mov?.justificacionManualNombre ?? null,
    justificacionManualAt: mov?.justificacionManualAt ?? null,
    // Mismo motivo que `ficha`/`fichaEfectivoLinks` arriba: sin esto la UI no podía
    // distinguir "sin CxC vinculadas" de "identificado por una fuente especial
    // (traspaso interno / compensación-interés / Netpay) que NUNCA tiene una CxC real
    // que facturar" -- para estos 3 casos, `cxcs` vacío (o sin póliza) es el estado
    // FINAL y correcto, no "sin resolver" (bug real, BBVA folio 067766).
    identificadoPorFuenteEspecial: _esConciliadoDirectoPorFuenteEspecial(mov || {}),
    // Estatus CRUDO de Numo (BankMovement.model.js#status, enum no_identificado/
    // identificado/otros/reclasificado) -- NO confundir con `resultado` de la línea
    // (ese es el resultado CALCULADO de Fase A/B, cruzado contra el estado de cuenta y
    // pólizas CONTPAQ). Son 3 conceptos distintos: status (dato de Numo), resultado
    // (Fase A) y Fase B (pólizas) -- pedido explícito del coordinador para que la UI
    // no los confunda.
    status: mov?.status ?? null,
    cxcs,
  };
}

async function obtenerCruceConPolizas(runId) {
  const run = await obtenerCorrida(runId);
  const lineas = run.lineas || [];

  // Un solo BankMovement.find para TODA la corrida (deduplicado), mismo criterio
  // de batching que el resto del módulo (exportarNoConciliados, más abajo).
  const movementIds = [...new Set(
    lineas.flatMap((l) => (l.movementIds || []).map((id) => String(id))),
  )];
  const movimientos = movementIds.length
    ? await BankMovement.find(
      { _id: { $in: movementIds } },
      'erpLinks folio ficha fichaEfectivoLinks saldoErp justificacionManual justificacionManualNombre'
        + ' justificacionManualAt ajusteCentavos identificadoPor status',
    ).lean()
    : [];
  const movimientoPorId = new Map(movimientos.map((m) => [String(m._id), m]));

  const polizasPorSerieFolio = await _armarPolizasPorSerieFolio(movimientos);

  const lineasConCruce = lineas.map((linea) => {
    const movimientos = (linea.movementIds || []).map((movId) => _construirMovimientoConCxcs(
      movimientoPorId.get(String(movId)), movId, polizasPorSerieFolio,
    ));

    // Downgrade presentacional 'conciliado' -> 'registrado' (pedido explícito del
    // usuario, NO un bug): el snapshot persistido de _clasificarCandidato
    // (conciliacion-matching.pure.js, intocable aquí) no conoce Fase B/pólizas CONTPAQ.
    // Si falta la póliza de CUALQUIER CxC de CUALQUIER movimiento de la línea -- lo
    // que incluye el caso borde de cero CxCs, que NO cuenta como "todas tienen
    // póliza" -- este endpoint la reporta como 'registrado'. Solo afecta la
    // respuesta: ni Mongo ni el clasificador puro se tocan.
    const todosCxcs = movimientos.flatMap((m) => m.cxcs);
    const resultadoPorPolizas = linea.resultado === 'conciliado'
      && todosCxcs.length > 0
      && todosCxcs.every((cxc) => cxc.polizas.length > 0)
      ? 'conciliado'
      : (linea.resultado === 'conciliado' ? 'registrado' : linea.resultado);

    // 3er override de `resultado` (Engram #977, retomado 2026-12-29, decisión 3 del
    // plan de persistencia sin estado de cuenta): el "Ajuste de centavos" es una
    // póliza entre cuentas del mayor que NUNCA toca el saldo de la CxC en Kore, así
    // que erpDiferencia()/saldoErp/el downgrade por pólizas de arriba jamás lo
    // reflejan por sí solos -- tiene PRIORIDAD sobre ese downgrade (el ajuste ya
    // explica/justifica la diferencia, sin importar si falta la póliza CONTPAQ de
    // facturación). Mismo criterio que los otros 2 overrides de este campo: solo
    // afecta la respuesta, ni Mongo ni el clasificador puro se tocan.
    //
    // Bug real corregido antes de commitear: solo aplica cuando la línea YA está
    // resuelta a un único movimiento (conciliado/registrado/diferencia) -- nunca
    // cuando sigue 'ambiguo' (2+ movementIds en disputa, Capa A nunca resolvió cuál
    // es el correcto: que CUALQUIERA de esos candidatos de más tenga
    // ajusteCentavos.aplicado por otra razón no resuelve la ambigüedad) ni
    // 'falta'/'fuera_mes' (sin match real, aunque hoy esos nunca traen movementIds).
    const lineaResueltaAUnMovimiento = !['ambiguo', 'falta', 'fuera_mes'].includes(linea.resultado);
    const tieneAjusteCentavos = lineaResueltaAUnMovimiento && (linea.movementIds || []).some(
      (movId) => movimientoPorId.get(String(movId))?.ajusteCentavos?.aplicado === true,
    );

    // 4to override de `resultado` (bug real encontrado probando con datos de
    // producción, BBVA folio 067766, traspaso-interno): el downgrade "Fase B/pólizas"
    // de arriba trata "cero CxCs"/"CxCs sin póliza" como "todavía no facturado" --
    // pero los 3 casos especiales (traspaso-interno, compensacion-interes-bancario,
    // netpay-matching) NUNCA tienen una CxC real que facturar, así que para ellos
    // "cero CxC"/"CxC sin póliza" es el estado FINAL y correcto, no "pendiente".
    // Misma prioridad que ajusteCentavos sobre el downgrade por pólizas.
    const tieneCasoEspecial = linea.resultado === 'conciliado' && (linea.movementIds || []).some(
      (movId) => _esConciliadoDirectoPorFuenteEspecial(movimientoPorId.get(String(movId)) || {}),
    );
    const resultado = (tieneAjusteCentavos || tieneCasoEspecial) ? 'conciliado' : resultadoPorPolizas;

    return {
      idx: linea.idx,
      resultado,
      fecha: linea.fecha,
      concepto: linea.concepto,
      deposito: linea.deposito,
      retiro: linea.retiro,
      // Snapshot de erpDiferencia(mov) ya persistido en la línea (erp-cuadre.util.js) --
      // junto a movimientos[].saldoErp, es lo que arma el modal "detalle de la
      // diferencia" cuando resultado==='diferencia' (pedido explícito del usuario).
      diferencia: linea.diferencia,
      movimientos,
    };
  });

  return {
    runId: run.runId,
    banco: run.banco,
    year: run.year,
    month: run.month,
    lineas: lineasConCruce,
  };
}

// ── obtenerCruceSinEstadoCuenta ──────────────────────────────────────────────

/**
 * Proyección de SOLO LECTURA, EN VIVO, de "Conciliación Manual" para un banco+mes
 * que TODAVÍA no tiene estado de cuenta real cargado. A diferencia de
 * obtenerCruceConPolizas(), NO lee `ConciliacionRealRun` -- sin estado de cuenta
 * no hay línea bancaria contra la cual correr Capa A, así que no hay corrida que
 * leer. No persiste nada: se recalcula en cada llamada, siempre refleja el
 * estado actual de Numo (decisión de diseño "Opción B", sesión 2026-12-24 --
 * cero cambios de schema/índices de ConciliacionRealRun, que ya es la pieza más
 * blindada del módulo).
 *
 * Clasifica cada BankMovement del mes directo por Capa B
 * (_clasificarCandidato(), conciliacion-matching.pure.js -- ya opera 100% sobre
 * datos propios de Numo, sin mirar el estado de cuenta) y aplica un cap
 * INCONDICIONAL 'conciliado' -> 'registrado' (regla de negocio confirmada por el
 * usuario): sin verificar contra el banco real, NINGÚN movimiento puede
 * declararse 'conciliado' todavía. A diferencia del downgrade presentacional de
 * obtenerCruceConPolizas() (condicional a si falta la póliza CONTPAQ), este cap
 * es SIEMPRE -- incluyendo el camino de retiros, que _clasificarCandidato()
 * declara 'conciliado' sin mirar ERP en absoluto (ver su comentario de
 * cabecera: "conciliado únicamente por Capa A"). Cuando más adelante se cargue
 * el estado de cuenta real (correrConciliacion(), sin tocar) y el movimiento
 * empate contra el banco, recién ahí puede pasar a 'conciliado' de verdad.
 *
 * `runId` viaja `null` en la respuesta -- mismo contrato de forma que
 * obtenerCruceConPolizas() (el frontend distingue el modo por este campo).
 *
 * @param {string} banco
 * @param {number|string} year
 * @param {number|string} month - 1-12
 * @param {string|null} [rolActual] - mismo criterio que correrConciliacion: si
 *   viene, excluye de los candidatos los BankMovement ocultos-por-regla para
 *   ese rol.
 * @returns {Promise<{runId:null, banco:string, year:number, month:number, lineas:Array}>}
 */
async function obtenerCruceSinEstadoCuenta(banco, year, month, rolActual = null) {
  if (!banco) throw new BadRequestError('banco es requerido');
  const y = parseInt(year, 10);
  const m = parseInt(month, 10);
  if (!y || !m || m < 1 || m > 12) throw new BadRequestError('year y month (1-12) son requeridos');

  // Rango EXACTO del mes -- a diferencia de correrConciliacion(), acá no hace
  // falta la ventana ampliada de ±7 días: esa ventana solo existe para que Capa A
  // pueda matchear una línea del estado de cuenta contra un BankMovement de un
  // mes calendario distinto (cross-date). Sin estado de cuenta no hay Capa A.
  const rangoMes = _rangoAnioMesMexico(y, m);

  // Mismo filtro base de candidatos que correrConciliacion() (oculto/ocultoRoles),
  // CRITICAL de riesgo ya documentado para ese flujo: esta proyección en vivo
  // nunca debe mostrar a un rol movimientos ocultos-por-regla para ese rol.
  const candidatoFilter = { banco, isActive: true, fecha: rangoMes, oculto: { $ne: true } };
  if (rolActual) candidatoFilter.ocultoRoles = { $ne: rolActual };

  const movimientos = await BankMovement.find(
    candidatoFilter,
    'fecha concepto deposito retiro status erpLinks folio ficha fichaEfectivoLinks saldoErp'
      + ' justificacionManual justificacionManualNombre justificacionManualAt identificadoPor ajusteCentavos',
  ).sort({ fecha: 1, _id: 1 }).lean();

  const polizasPorSerieFolio = await _armarPolizasPorSerieFolio(movimientos);

  const lineas = movimientos.map((mov, idx) => {
    const movimientoConCxcs = _construirMovimientoConCxcs(mov, mov._id, polizasPorSerieFolio);
    const { resultado: resultadoBase, diferencia } = _clasificarCandidato(mov);
    // Cap incondicional (regla de negocio confirmada por el usuario): sin estado de
    // cuenta real, NADA puede declararse 'conciliado' todavía -- aplica IGUAL a los
    // casos especiales de Pieza A (Traspasos/Compensaciones/Netpay), que por eso
    // necesitan `identificadoPor`/`erpLinks.origen` en el select de arriba: esta
    // función no sabe ni le importa por qué _clasificarCandidato dijo 'conciliado'.
    const resultadoCapeado = resultadoBase === 'conciliado' ? 'registrado' : resultadoBase;
    // 3er override de `resultado` (Engram #977, retomado 2026-12-29, decisión 3):
    // mismo criterio que el override gemelo en obtenerCruceConPolizas(), pero acá
    // sube como máximo a 'registrado' -- nunca 'conciliado' sin estado de cuenta
    // real, mismo cap de la línea de arriba.
    const resultado = mov.ajusteCentavos?.aplicado === true ? 'registrado' : resultadoCapeado;

    return {
      idx,
      resultado,
      fecha: mov.fecha ?? null,
      concepto: mov.concepto ?? null,
      deposito: mov.deposito ?? null,
      retiro: mov.retiro ?? null,
      diferencia,
      movimientos: [movimientoConCxcs],
    };
  });

  return {
    runId: null,
    banco,
    year: y,
    month: m,
    lineas,
  };
}

// ── revertirCorrida ──────────────────────────────────────────────────────────

/**
 * Revierte una corrida por runId. Solo permite revertir la corrida 'aplicada' MÁS
 * RECIENTE de su banco+mes (LIFO) — como el índice único parcial garantiza que
 * nunca hay más de una corrida 'aplicada' por banco+mes a la vez, basta con
 * exigir `estado==='aplicada'`: una corrida 'reemplazada'/'revertida' ya no es la
 * vigente y revertirla corrompería la cadena `de`/`a` de `_changelog` (409).
 */
async function revertirCorrida(runId, usuario) {
  const run = await ConciliacionRealRun.findOne({ runId });
  if (!run) throw new NotFoundError('Corrida de conciliación');
  if (run.estado !== 'aplicada') {
    throw new ConflictError(
      `Solo se puede revertir la corrida 'aplicada' más reciente de su banco+mes (estado actual: '${run.estado}').`,
    );
  }

  // Nombrada distinto de persistir() (correrConciliacion, arriba) a propósito —
  // dos funciones locales con el mismo nombre en el mismo archivo son fáciles de
  // confundir al leer sin IDE con scope resaltado (WARNING no bloqueante de la
  // review de PR4).
  async function persistirRevert(session) {
    const resultado = await BankMovement.updateMany(
      { banco: run.banco, 'conciliacionReal.runId': runId },
      [
        {
          $set: {
            _entradaRevert: {
              $first: {
                $filter: {
                  input: { $ifNull: ['$_changelog', []] },
                  as: 'c',
                  cond: {
                    $and: [
                      { $eq: ['$$c.via', 'conciliacion-real'] },
                      { $eq: ['$$c.runId', runId] },
                      { $eq: ['$$c.revertedAt', null] },
                    ],
                  },
                },
              },
            },
          },
        },
        {
          $set: {
            conciliacionReal: {
              $cond: [{ $ifNull: ['$_entradaRevert', false] }, '$_entradaRevert.de', '$conciliacionReal'],
            },
            _changelog: {
              $map: {
                input: { $ifNull: ['$_changelog', []] },
                as: 'c',
                in: {
                  $cond: [
                    {
                      $and: [
                        { $eq: ['$$c.via', 'conciliacion-real'] },
                        { $eq: ['$$c.runId', runId] },
                        { $eq: ['$$c.revertedAt', null] },
                      ],
                    },
                    { $mergeObjects: ['$$c', { revertedAt: '$$NOW' }] },
                    '$$c',
                  ],
                },
              },
            },
          },
        },
        { $unset: '_entradaRevert' },
      ],
      { session },
    );

    // CRITICAL #1 de la review de PR4: antes NUNCA se verificaba el resultado de
    // updateMany(), así que un pipeline que no encontraba la entrada de
    // _changelog a revertir (p.ej. changelog ya corrupto/revertido por otra vía)
    // reportaba éxito sin haber revertido nada. matchedCount>0 && modifiedCount===0
    // significa justo eso: había movimientos de esta corrida pero ninguno cambió.
    if (resultado.matchedCount > 0 && resultado.modifiedCount === 0) {
      logger.warn(`[conciliacion-real] revertirCorrida: ${resultado.matchedCount} movimiento(s) de la corrida ${runId} no se pudieron revertir (changelog inconsistente).`);
      throw new Error(
        `No se pudo revertir la corrida ${runId}: ${resultado.matchedCount} movimiento(s) encontrados pero ninguno se revirtió (changelog inconsistente).`,
      );
    }

    run.estado = 'revertida';
    run.revertidaPor = _usuarioSnapshot(usuario);
    run.revertidaEn = new Date();
    await run.save({ session });

    return run;
  }

  let runActualizado;
  try {
    runActualizado = await conTransaccion(persistirRevert);
  } catch (err) {
    throw _traducirErrorDuplicado(err, run.banco, run.year, run.month);
  }
  return runActualizado?.toObject ? runActualizado.toObject() : runActualizado;
}

// ── exportarNoConciliados ────────────────────────────────────────────────────

/**
 * Exporta a Excel las líneas NO matcheadas de una corrida (una corrida puntual,
 * no el histórico del banco+mes): "Solo banco" (resultado 'falta' — líneas del
 * estado de cuenta sin BankMovement que las reclame), "Ambiguos" (resultado
 * 'ambiguo', con sus candidatos de movementIds resueltos a `folio` en vez de
 * ObjectId crudo) y "Solo Numo" (sobraIds — BankMovement que ninguna línea del
 * archivo referenció). Mismo estilo visual que exportMovements()
 * (bank.service.js) — encabezado oscuro FF1E1B4B, filas pares FFF8FAFF, formato
 * numérico '#,##0.00', encabezado congelado — para no inventar un patrón nuevo.
 *
 * @param {object} run - documento de corrida YA OBTENIDO por el caller (p.ej.
 *   `obtenerCorrida(runId)` en bank.routes.js) — WARNING de resiliencia/
 *   legibilidad (revisión 4R): antes esta función re-buscaba el MISMO
 *   documento completo (lineas[] puede tener miles de filas) que el caller ya
 *   había traído solo para leer banco/year/month del nombre de archivo. Recibir
 *   el `run` ya resuelto evita el doble fetch sin duplicar el NotFoundError de
 *   `obtenerCorrida` (que el caller ya debe invocar antes).
 * @param {string|null} [rolActual] - mismo criterio que correrConciliacion:
 *   si viene, excluye de "Ambiguos"/"Solo Numo" los BankMovement ocultos-por-
 *   regla para ese rol. CRITICAL de riesgo (revisión 4R): este fix NO
 *   recalcula corridas YA EXISTENTES, solo exports hechos desde ahora.
 */
async function exportarNoConciliados(run, rolActual = null) {
  const lineas  = run.lineas || [];
  const sobraIds = run.sobraIds || [];

  // CRITICAL de resiliencia (revisión 4R): mismo tope ya acordado para
  // correrConciliacion (MAX_LINEAS, ver comentario de cabecera de ese
  // archivo) — sin esto, una corrida con mucho volumen (recordar: esta misma
  // feature ya documentó estados de cuenta reales de hasta 3760 líneas)
  // podría intentar armar un workbook gigante síncrono dentro del request
  // HTTP, bloqueando el event loop de TODO el backend.
  if (lineas.length + sobraIds.length > MAX_LINEAS) {
    throw new UnprocessableError(
      `El export excede el límite de ${MAX_LINEAS} filas. Contacta a soporte para exportar este volumen.`,
    );
  }

  const lineasFalta    = lineas.filter(l => l.resultado === 'falta');
  const lineasAmbiguo  = lineas.filter(l => l.resultado === 'ambiguo');

  // Candidatos de TODAS las líneas ambiguas resueltos en una sola consulta
  // (no una por línea) — mismo criterio de batching que el resto del módulo.
  const ambiguoIds = [...new Set(
    lineasAmbiguo.flatMap(l => (l.movementIds || []).map(id => String(id))),
  )];
  // CRITICAL de riesgo (revisión 4R, preexistente desde Fase 4 en producción):
  // mismo filtro oculto/ocultoRoles que el resto del módulo Bancos.
  const ambiguoFilter = { _id: { $in: ambiguoIds }, oculto: { $ne: true } };
  if (rolActual) ambiguoFilter.ocultoRoles = { $ne: rolActual };
  const candidatosAmbiguo = ambiguoIds.length
    ? await BankMovement.find(ambiguoFilter).lean()
    : [];
  const folioPorId = new Map(candidatosAmbiguo.map(m => [String(m._id), m.folio]));

  const sobraFilter = { _id: { $in: sobraIds }, oculto: { $ne: true } };
  if (rolActual) sobraFilter.ocultoRoles = { $ne: rolActual };
  const movsSobra = sobraIds.length
    ? await BankMovement.find(sobraFilter).lean()
    : [];

  const ExcelJS  = require('exceljs');
  const workbook = new ExcelJS.Workbook();

  const formatUTCDate = (raw) => {
    if (!raw) return null;
    const d = new Date(raw);
    return `${String(d.getUTCDate()).padStart(2, '0')}/${String(d.getUTCMonth() + 1).padStart(2, '0')}/${d.getUTCFullYear()}`;
  };

  const HEADER_FILL = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF1E1B4B' } };
  const HEADER_FONT = { bold: true, color: { argb: 'FFE0E7FF' }, size: 10 };
  const EVEN_FILL   = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFF8FAFF' } };
  const NUM_FMT     = '#,##0.00';

  // Mismo bloque de estilos que exportMovements() (bank.service.js), factorizado
  // acá porque esta función escribe 3 hojas en vez de 1. IMPORTANTE (mismo orden
  // que exportMovements(), bank.service.js:2290+): `sheet.columns` se asigna
  // ANTES de `addRow()` en cada hoja — ExcelJS solo mapea los objetos de
  // addRow() a las columnas por `key` si las columnas ya están definidas; si se
  // asignan después, los valores ya insertados quedan huérfanos (confirmado
  // empíricamente: con el orden invertido, `sheet.rowCount` quedaba en 1 pese a
  // haber llamado addRow()). Por eso esta función SOLO estiliza — no toca
  // `sheet.columns` — y se invoca después del loop de addRow(), nunca antes.
  function estilizarHoja(sheet, columns, numKeys) {
    const headerRow = sheet.getRow(1);
    headerRow.height = 22;
    headerRow.font   = HEADER_FONT;
    headerRow.fill   = HEADER_FILL;
    headerRow.alignment = { vertical: 'middle', horizontal: 'center' };
    headerRow.eachCell(cell => {
      cell.border = { bottom: { style: 'medium', color: { argb: 'FF4F46E5' } } };
    });

    sheet.eachRow((row, rowNumber) => {
      if (rowNumber === 1) return;
      const isEven = rowNumber % 2 === 0;
      for (let col = 1; col <= columns.length; col++) {
        const cell   = row.getCell(col);
        const colKey = columns[col - 1].key;
        const isNum  = numKeys.has(colKey);
        if (isEven) cell.fill = EVEN_FILL;
        cell.alignment = { vertical: 'middle', horizontal: isNum ? 'right' : 'left' };
        if (isNum && cell.value != null) cell.numFmt = NUM_FMT;
      }
    });

    sheet.views = [{ state: 'frozen', ySplit: 1 }];
  }

  // ── "Solo banco" (resultado === 'falta') ────────────────────────────────────
  const colsSoloBanco = [
    { header: 'Fecha',          key: 'fecha',              width: 13 },
    { header: 'Concepto',       key: 'concepto',           width: 48 },
    { header: 'Depósito',       key: 'deposito',           width: 16 },
    { header: 'Retiro',         key: 'retiro',             width: 16 },
    { header: 'Saldo',          key: 'saldo',              width: 16 },
    { header: 'Aut. Bancaria',  key: 'numeroAutorizacion', width: 20 },
    { header: 'Referencia',     key: 'referenciaNumerica', width: 20 },
  ];
  const soloBancoSheet = workbook.addWorksheet('Solo banco');
  soloBancoSheet.columns = colsSoloBanco;
  for (const l of lineasFalta) {
    soloBancoSheet.addRow({
      fecha:               formatUTCDate(l.fecha),
      concepto:            l.concepto ?? null,
      deposito:            l.deposito ?? null,
      retiro:              l.retiro ?? null,
      saldo:               l.saldo ?? null,
      numeroAutorizacion:  l.numeroAutorizacion ?? null,
      referenciaNumerica:  l.referenciaNumerica ?? null,
    });
  }
  estilizarHoja(soloBancoSheet, colsSoloBanco, new Set(['deposito', 'retiro', 'saldo']));

  // ── "Ambiguos" (resultado === 'ambiguo', + columna de candidatos) ───────────
  const colsAmbiguos = [...colsSoloBanco, { header: 'Candidatos', key: 'candidatos', width: 30 }];
  const ambiguosSheet = workbook.addWorksheet('Ambiguos');
  ambiguosSheet.columns = colsAmbiguos;
  for (const l of lineasAmbiguo) {
    const candidatos = (l.movementIds || [])
      .map(id => folioPorId.get(String(id)) ?? String(id))
      .join(', ') || null;
    ambiguosSheet.addRow({
      fecha:               formatUTCDate(l.fecha),
      concepto:            l.concepto ?? null,
      deposito:            l.deposito ?? null,
      retiro:              l.retiro ?? null,
      saldo:               l.saldo ?? null,
      numeroAutorizacion:  l.numeroAutorizacion ?? null,
      referenciaNumerica:  l.referenciaNumerica ?? null,
      candidatos,
    });
  }
  estilizarHoja(ambiguosSheet, colsAmbiguos, new Set(['deposito', 'retiro', 'saldo']));

  // ── "Solo Numo" (sobraIds resueltos contra BankMovement) ────────────────────
  const STATUS_LABELS = {
    no_identificado: 'No identificado',
    identificado:    'Identificado',
    otros:           'Otros',
    reclasificado:   'Reclasificado',
  };
  const colsSoloNumo = [
    { header: 'Folio',          key: 'folio',              width: 12 },
    { header: 'Fecha',          key: 'fecha',              width: 13 },
    { header: 'Concepto',       key: 'concepto',           width: 48 },
    { header: 'Depósito',       key: 'deposito',           width: 16 },
    { header: 'Retiro',         key: 'retiro',             width: 16 },
    { header: 'Saldo',          key: 'saldo',              width: 16 },
    { header: 'Aut. Bancaria',  key: 'numeroAutorizacion', width: 20 },
    { header: 'Estado',         key: 'status',             width: 17 },
  ];
  const soloNumoSheet = workbook.addWorksheet('Solo Numo');
  soloNumoSheet.columns = colsSoloNumo;
  for (const m of movsSobra) {
    soloNumoSheet.addRow({
      folio:               m.folio ?? null,
      fecha:               formatUTCDate(m.fecha),
      concepto:            m.concepto ?? null,
      deposito:            m.deposito ?? null,
      retiro:              m.retiro ?? null,
      saldo:               m.saldo ?? null,
      numeroAutorizacion:  m.numeroAutorizacion ?? null,
      status:              STATUS_LABELS[m.status] ?? m.status,
    });
  }
  estilizarHoja(soloNumoSheet, colsSoloNumo, new Set(['deposito', 'retiro', 'saldo']));

  return workbook.xlsx.writeBuffer();
}

module.exports = {
  correrConciliacion,
  obtenerCorrida,
  listarCorridas,
  revertirCorrida,
  exportarNoConciliados,
  obtenerCruceConPolizas,
  obtenerCruceSinEstadoCuenta,
  // Exportado para los tests del clasificador (RED, Fase 4.1) — función pura, sin I/O.
  _clasificarCandidato,
};
