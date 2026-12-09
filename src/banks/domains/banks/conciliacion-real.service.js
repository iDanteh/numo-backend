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

const { randomUUID } = require('crypto');

const { conTransaccion } = require('../../shared/utils/mongo-tx');
const { logger } = require('../../../shared/utils/logger');
const BankMovement = require('./BankMovement.model');
const ConciliacionRealRun = require('./ConciliacionRealRun.model');
const { evaluarCandidato, CROSS_DATE_WINDOW_MS } = require('./bank-match.predicates');
const { erpDiferencia } = require('./erp-cuadre.util');
const { _rangoAnioMesMexico } = require('./bank.service');
const {
  NotFoundError, BadRequestError, ConflictError, UnprocessableError,
} = require('../../shared/errors/AppError');

// Guard documentado en design.md ("Blocked vs Ready" / "Architecture Decisions" —
// "Missing in Numo" lines): un mes son unos pocos miles de líneas, muy por debajo
// del límite de 16MB de un doc de Mongo. 20,000 es el techo acordado.
const MAX_LINEAS = 20000;

// ── Helpers puros ────────────────────────────────────────────────────────────

function _usuarioSnapshot(usuario) {
  return {
    userId: usuario?._id ?? usuario?.userId ?? null,
    nombre: usuario?.nombre ?? usuario?.email ?? null,
  };
}

/**
 * Clasificador de Capa B (puro, sin I/O) para un BankMovement YA matcheado por
 * Capa A y YA resuelto de cualquier ambigüedad (candidato único para su línea, y
 * línea única para el candidato).
 *
 * Decisión cerrada (tasks.md "Closed Decisions", sobreescribe spec.md): tolerancia
 * EXACTA $0 (`erpDiferencia(mov) === 0`), MÁS ESTRICTA que `erpCuadra()`/
 * `ERP_TOLERANCE=1.00` (erp-cuadre.util.js) — ese helper y su tolerancia de $1
 * siguen intactos y SIN TOCAR para el uso existente de `identificado` en el resto
 * del sistema (aplicarLogicaErp/updateStatus en bank.service.js). Esta regla de $0
 * es adicional y acotada SOLO a esta clasificación de "conciliado" de Fase 4.
 *
 * Retiros (sin CxC posible — spec.md "Withdrawal Reconciliation"): conciliado
 * únicamente por Capa A, sin chequear erpDiferencia/identificado en absoluto.
 * `retiro > 0` es el mismo criterio que usa el resto de bank.service.js para
 * filtrar `tipo==='retiro'`.
 *
 * @param {{retiro:number|null, status:string, saldoErp:?number, erpLinks:Array}} cand
 * @returns {{resultado:'conciliado'|'diferencia', conciliado:boolean, diferencia:?number}}
 */
function _clasificarCandidato(cand) {
  const diferencia = erpDiferencia(cand);
  if (cand.retiro > 0) {
    return { resultado: 'conciliado', conciliado: true, diferencia };
  }
  const conciliado = cand.status === 'identificado' && diferencia === 0;
  return { resultado: conciliado ? 'conciliado' : 'diferencia', conciliado, diferencia };
}

function _snapshotLinea(linea, resultado, movementIds, capa, diferencia) {
  return {
    idx: linea.idx,
    fecha: linea.fecha ?? null,
    concepto: linea.concepto ?? null,
    deposito: linea.deposito ?? null,
    retiro: linea.retiro ?? null,
    saldo: linea.saldo ?? null,
    numeroAutorizacion: linea.numeroAutorizacion ?? null,
    referenciaNumerica: linea.referenciaNumerica ?? null,
    resultado,
    movementIds,
    capa,
    diferencia,
  };
}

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
 */
async function correrConciliacion(banco, year, month, lineas, usuario, archivo = null) {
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

  const candidatos = await BankMovement.find({
    banco, isActive: true, fecha: rangoAmpliado,
  }).lean();
  const candidatosPorId = new Map(candidatos.map((c) => [String(c._id), c]));

  const lineasProcesadas = lineas.map((l) => {
    const fecha = l.fecha instanceof Date ? l.fecha : new Date(l.fecha);
    const fechaValida = !Number.isNaN(fecha.getTime());
    const dentroDeMes = fechaValida && fecha >= rangoMes.$gte && fecha < rangoMes.$lt;
    return { ...l, fecha: fechaValida ? fecha : null, banco, dentroDeMes };
  });

  // Pass 1: matches de Capa A por línea (solo líneas dentro del mes exacto).
  const matchesPorLinea = new Map(); // idx -> [{cand, capa}]
  for (const linea of lineasProcesadas) {
    if (!linea.dentroDeMes) continue;
    const matches = [];
    for (const cand of candidatos) {
      const capa = evaluarCandidato(linea, cand);
      if (capa) matches.push({ cand, capa });
    }
    matchesPorLinea.set(linea.idx, matches);
  }

  // Pass 2: reclamos por candidato — "un candidato reclamado por 2+ líneas hace
  // ambiguas a ambas líneas" (design.md "Architecture Decisions" / Ambiguity).
  const claimsPorCandidato = new Map(); // candId -> Set<idx>
  for (const [idx, matches] of matchesPorLinea) {
    for (const { cand } of matches) {
      const id = String(cand._id);
      if (!claimsPorCandidato.has(id)) claimsPorCandidato.set(id, new Set());
      claimsPorCandidato.get(id).add(idx);
    }
  }

  const runId = randomUUID();
  const now = new Date();
  const movUpdates = new Map(); // candId -> conciliacionReal nuevo

  function marcarAmbiguo(cand, lineaIdx) {
    const id = String(cand._id);
    const prev = movUpdates.get(id);
    const prevIdxs = prev?.estado === 'ambiguo' ? prev.lineaIdx : [];
    const nuevos = Array.from(new Set([...prevIdxs, lineaIdx])).sort((a, b) => a - b);
    movUpdates.set(id, {
      estado: 'ambiguo', conciliado: false, conciliadoEn: null, runId, capa: null, diferencia: null, lineaIdx: nuevos,
    });
  }

  const resumen = {
    conciliado: 0, diferencia: 0, ambiguo: 0, falta: 0, sobra: 0, fueraDeMes: 0,
  };
  const lineasFinal = [];

  // Pass 3: clasificar cada línea (fuera_mes / falta / ambiguo / conciliado-diferencia).
  for (const linea of lineasProcesadas) {
    if (!linea.dentroDeMes) {
      resumen.fueraDeMes++;
      lineasFinal.push(_snapshotLinea(linea, 'fuera_mes', [], null, null));
      continue;
    }

    const matches = matchesPorLinea.get(linea.idx);

    if (matches.length === 0) {
      resumen.falta++;
      lineasFinal.push(_snapshotLinea(linea, 'falta', [], null, null));
      continue;
    }

    if (matches.length >= 2) {
      resumen.ambiguo++;
      lineasFinal.push(_snapshotLinea(linea, 'ambiguo', matches.map((mm) => mm.cand._id), null, null));
      for (const { cand } of matches) marcarAmbiguo(cand, linea.idx);
      continue;
    }

    // Exactamente 1 candidato para esta línea.
    const { cand, capa } = matches[0];
    const candId = String(cand._id);
    const claims = claimsPorCandidato.get(candId);

    if (claims.size >= 2) {
      resumen.ambiguo++;
      lineasFinal.push(_snapshotLinea(linea, 'ambiguo', [cand._id], null, null));
      marcarAmbiguo(cand, linea.idx);
      continue;
    }

    const { resultado, conciliado, diferencia } = _clasificarCandidato(cand);
    resumen[resultado]++;
    lineasFinal.push(_snapshotLinea(linea, resultado, [cand._id], capa, diferencia));
    movUpdates.set(candId, {
      estado: resultado, conciliado, conciliadoEn: conciliado ? now : null, runId, capa, diferencia, lineaIdx: [linea.idx],
    });
  }

  // "Sobra" (extra en Numo): candidatos DENTRO DEL MES EXACTO (no de la ventana
  // ampliada ±7d, que es solo para encontrar candidatos cross-date) que ninguna
  // línea reclamó. Los candidatos de la ventana ampliada que nadie tocó quedan
  // intactos — pertenecen a la corrida de OTRO banco+mes.
  const sobraIds = [];
  for (const cand of candidatos) {
    if (!(cand.fecha >= rangoMes.$gte && cand.fecha < rangoMes.$lt)) continue;
    const id = String(cand._id);
    if (movUpdates.has(id)) continue;
    sobraIds.push(cand._id);
    movUpdates.set(id, {
      estado: 'sobra', conciliado: false, conciliadoEn: null, runId, capa: null, diferencia: null, lineaIdx: [],
    });
  }
  resumen.sobra = sobraIds.length;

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
    const promovida = await ConciliacionRealRun.findOneAndUpdate(
      { runId, estado: 'procesando' },
      { $set: { estado: 'aplicada' } },
      { session, new: true },
    );
    if (!promovida) {
      throw new Error(`conciliacion-real: no se pudo promover la corrida ${runId} a 'aplicada' (estado inesperado).`);
    }

    return promovida;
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

module.exports = {
  correrConciliacion,
  obtenerCorrida,
  listarCorridas,
  revertirCorrida,
  // Exportado para los tests del clasificador (RED, Fase 4.1) — función pura, sin I/O.
  _clasificarCandidato,
};
