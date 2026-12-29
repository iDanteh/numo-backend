'use strict';

const { randomUUID }    = require('crypto');
const path               = require('path');
const { conTransaccion } = require('../../shared/utils/mongo-tx');
const BankMovement      = require('./BankMovement.model');
const bankConfigRepo    = require('./repositories/bank-config.repository');
const Counter           = require('../../shared/models/Counter');
const CollectionRequest = require('../collection-requests/CollectionRequest.model');
const { parseBankFile, makeHash, TEMPLATE_SIGNATURE_SHEET, TEMPLATE_SIGNATURE_VALUE } = require('./bank.parser');
const ExcelJS = require('exceljs');
const { NotFoundError, BadRequestError, ConflictError, ForbiddenError } = require('../../shared/errors/AppError');
const { emitToUser, emitToBanco, emitToAll } = require('../../shared/socket');
const { matchRegla }   = require('./bank-rules.service');
const bankRuleRepo     = require('./repositories/bank-rule.repository');
const { resolvePrimeraIdentificacion } = require('./identificacion-timestamp.util');
const { MOVEMENT_SCOPE, PERMISSIONS } = require('../../../shared/config/rbac');
const rbacStore = require('../../../shared/services/rbac-store');
const { logger }         = require('../../../shared/utils/logger');
const { subirImagenFicha, eliminarImagenFicha, descargarImagenFicha } = require('./drive-fichas.service');
// arquitectura-erp-modal-fichas-efectivo (2026-12-17): solo LEE el modelo de Daniel, no toca su código.
const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
// ── Constantes ────────────────────────────────────────────────────────────────

const BANCOS_VALIDOS = [
  'BBVA', 'Banamex', 'Santander', 'Azteca',
  'Banorte', 'HSBC', 'Inbursa', 'Scotiabank',
  'BanBajío', 'Afirme', 'Intercam', 'Nu',
  'Spin', 'Hey Banco', 'Albo',
];
const STATUS_VALIDOS = ['no_identificado', 'identificado', 'otros', 'reclasificado'];

const BANK_PREFIX = {
  bbva:       'BBVA',
  banamex:    'BNAM',
  santander:  'SANT',
  azteca:     'AZTC',
  banorte:    'BNRT',
  hsbc:       'HSBC',
  inbursa:    'INBR',
  scotiabank: 'SCOT',
  banbajío:   'BAJIO',
  afirme:     'AFRM',
  intercam:   'INTC',
  nu:         'NU',
  spin:       'SPIN',
  'hey banco':'HEY',
  albo:       'ALBO',
};

// ── Helpers ───────────────────────────────────────────────────────────────────

// Predicados de match de la cascada de dedup (Capas 1a-1e de importFile()) y
// el helper de cuadre ERP: extraídos a módulos puros en la Fase 1 del refactor
// de "Conciliación Bancaria contra Estado de Cuenta Real" (sin cambio de
// comportamiento — ver bank-match.predicates.js / erp-cuadre.util.js).
const {
  isBBVAPseudoAuth,
  tieneAuthReal,
  buildSoftEnrich,
  matchPorAuth,
  matchPorReferencia,
  matchSoft,
  matchCrossDate,
  CROSS_DATE_WINDOW_MS,
} = require('./bank-match.predicates');
const { ERP_TOLERANCE, erpDiferencia, ERP_DIFERENCIA_AGG_EXPR } = require('./erp-cuadre.util');

function generarFolio(seq) {
  const longitudBase = 6;
  const longitudSeq = seq.toString().length;
  const longitud = Math.max(longitudBase, longitudSeq);
  return seq.toString().padStart(longitud, '0');
}

// Rango $gte/$lt para filtrar BankMovement.fecha por año/mes en hora de MÉXICO, sin depender
// del TZ del proceso (el contenedor de producción corre en UTC, sin `TZ` fijado). `new Date(y,
// m-1, 1)` construye medianoche en la hora LOCAL del proceso — en un contenedor UTC eso corre
// el límite de mes 6hs, pudiendo contar mal un movimiento de fin de mes. México tiene offset
// FIJO (-06:00, sin horario de verano desde 2022), así que "medianoche en México" como instante
// UTC real es simplemente ese mismo día calendario + 6 horas — construirlo con Date.UTC(...,
// 6, 0, 0) es inmune al TZ del proceso. Usado por getCards() y getStatusStats() — mismo helper
// en los dos para no repetir el fix en 2 lugares por separado.
// Límites UTC de un día calendario de México (2026-09-11) — mismo criterio que
// _medianocheMx (collection-request-indicadores.service.js / cfdi-poliza-generator.
// service.js): México sin DST desde 2022, offset fijo UTC-6, no amerita Intl/timeZone
// para esto. Usados por exportMovements() en sus 3 filtros de fecha (fecha,
// fechaAplicacion, fechaImportacion) — antes armaban límites en UTC puro
// (`new Date(fechaStr)` = medianoche UTC, `${fin}T23:59:59.999Z` = fin de día UTC),
// así que un movimiento ocurrido entre las 18:00 y 23:59 hora MX (que ya cae en las
// 00:00-05:59 UTC del día siguiente) quedaba contado en el día calendario equivocado.
function _inicioDiaMx(fechaStr) {
  return new Date(`${fechaStr}T06:00:00.000Z`);
}
function _finDiaMx(fechaStr) {
  return new Date(_inicioDiaMx(fechaStr).getTime() + 24 * 60 * 60 * 1000 - 1);
}

function _rangoAnioMesMexico(year, month) {
  const y = parseInt(year, 10);
  const m = month ? parseInt(month, 10) : null;
  if (m && m >= 1 && m <= 12) {
    return {
      $gte: new Date(Date.UTC(y, m - 1, 1, 6, 0, 0)),
      $lt:  new Date(Date.UTC(y, m, 1, 6, 0, 0)),
    };
  }
  return {
    $gte: new Date(Date.UTC(y, 0, 1, 6, 0, 0)),
    $lt:  new Date(Date.UTC(y + 1, 0, 1, 6, 0, 0)),
  };
}

// ── Service ───────────────────────────────────────────────────────────────────

/**
 * Estadísticas de movimientos por banco.
 *
 * @param {{ scope: 'own'|'all', userId: string }|null} [restrictions] - null = acceso completo
 *   (banks:config). Mismo criterio que `getStatusStats()`: 'otros' queda excluido y el bucket
 *   'identificado'/'saldoIdentificado' se limita a `userId` cuando scope === MOVEMENT_SCOPE.OWN.
 *   NOTA: totalDepositos/totalRetiros/saldoFinal/saldoActualizado/cuentaContable/numeroCuenta/
 *   saldoInicial/lastImportBy NO se restringen aquí — son datos de configuración/saldo real del
 *   banco que hoy expone la tabla de resumen por banco (`banks-table-wrap`) sin ningún guard de
 *   permiso en el frontend; esa es una exposición aparte, pendiente de decidir por separado.
 * @param {string|number} [year] - si viene, limita movimientos/porStatus a ese año
 *   (y mes, si también viene). `saldoActualizado` NO se afecta: es el saldo real vigente, no
 *   tiene sentido acotarlo a un periodo pasado. Ignorado por completo si viene `fechaInicio`+
 *   `fechaFin` (ver abajo) — el rango explícito SIEMPRE gana, mismo criterio de precedencia
 *   que `_resolverMatchTiempo()` en `bank-indicadores.service.js`.
 * @param {string|number} [month]
 * @param {string} [fechaInicio] `YYYY-MM-DD` (hora de México) — junto con `fechaFin`, acota
 *   `fecha` a ese rango de DÍAS completos (inicio/fin de día en México, vía
 *   `_inicioDiaMx`/`_finDiaMx`). Ambos deben venir juntos para activar el rango explícito —
 *   si falta uno de los dos, se ignoran los dos y se cae al comportamiento de `year`/`month`.
 * @param {string} [fechaFin] Ver `fechaInicio`.
 *
 * 2026-07-31: a diferencia de listMovements()/exportMovements() (que sí excluyen por
 * `ocultoRoles`, ocultando las FILAS de un movimiento al rol correspondiente), este endpoint ya
 * NO recibe/aplica `rolActual` — decisión explícita del usuario: una categoría oculta-por-rol
 * ("solo cobranza", oculta para contabilidad) debe seguir sin mostrar sus movimientos en la
 * tabla, pero el DASHBOARD (KPIs) sí debe reflejar el panorama completo para cualquier rol —
 * permite "consultar la información" agregada sin exponer el detalle fila por fila. Aplica a
 * cualquier categoría que use ocultar-por-rol, no solo a una en particular.
 *
 * 2026-12-02: el desglose `porCategoria` (chips de categoría en la vista de tarjetas + filtro
 * "Filtrar por categoría" del dashboard) se eliminó junto con la segunda agregación que lo
 * calculaba — la columna "Categoría" y el motor de reglas dejaron de usarse en el frontend con
 * Conciliación Bancaria (ver banks:categorizacion, rbac.js), así que mantenerlo ya no se
 * justificaba: era un `BankMovement.aggregate()` completo adicional en cada carga del dashboard.
 */
async function getCards(restrictions = null, year = null, month = null, fechaInicio = null, fechaFin = null) {
  // Agregación MongoDB: estadísticas de movimientos por banco.
  // BankConfig ya no está en MongoDB → el $lookup se eliminó.
  // El join con la configuración se hace en la capa de aplicación.
  const match = { isActive: true, oculto: { $ne: true } };
  if (restrictions) match.status      = { $ne: 'otros' };
  // Rango explícito gana por completo sobre year/month — ni se evalúa _rangoAnioMesMexico.
  if (fechaInicio && fechaFin) {
    match.fecha = { $gte: _inicioDiaMx(fechaInicio), $lte: _finDiaMx(fechaFin) };
  } else if (year) {
    match.fecha = _rangoAnioMesMexico(year, month);
  }

  // Igual que en getStatusStats() (el endpoint que este KPI fusionado reemplaza como fuente):
  // estas 4 categorías cuentan solo depósitos, nunca retiros — el dashboard de conciliación
  // siempre trató "identificado/otros/por conciliar/no identificado" como buckets de depósitos.
  // Antes de esta fusión, porStatus solo se usaba como fallback ocasional (si /banks/stats
  // fallaba) y le faltaba este filtro sin que se notara; ahora es la fuente primaria de cada
  // carga, así que el descuido pasó de inofensivo a una discrepancia visible contra la columna
  // "No identificados" de la tabla (que sí filtra por depósito vía movimientoNoIdentificado).
  const depositoCond = { $gt: [{ $ifNull: ['$deposito', 0] }, 0] };
  const ownUserId = restrictions?.scope === MOVEMENT_SCOPE.OWN ? restrictions.userId : null;
  const identificadoCond = {
    $and: [
      { $eq: ['$status', 'identificado'] },
      depositoCond,
      ...(ownUserId ? [{ $in: [ownUserId, { $ifNull: ['$identificadoPor.userId', []] }] }] : []),
    ],
  };
  // Remanente sin cubrir por CxC — con saldoErp vinculado, solo la diferencia (nunca negativa);
  // sin CxC vinculada, el depósito completo. Aplica a no_identificado/otros/reclasificado — NO a
  // identificado, que por definición ya está 100% cubierto (aplicar esto ahí daría siempre 0).
  const saldoRestanteCxC = {
    $cond: [
      { $ne: ['$saldoErp', null] },
      { $max: [0, { $subtract: [{ $ifNull: ['$deposito', 0] }, '$saldoErp'] }] },
      { $ifNull: ['$deposito', 0] },
    ],
  };

  const [agg, configMap] = await Promise.all([
    BankMovement.aggregate([
      { $match: match },
      { $sort:  { banco: 1, fecha: 1, _id: 1 } },
      {
        $group: {
          _id:            '$banco',
          movimientos:    { $sum: 1 },
          movimientoNoIdentificado: {
            $sum: {
              $cond: [
                { $and: [
                  { $in: ['$status', ['no_identificado', null]] },
                  { $gt: [{ $ifNull: ['$deposito', 0] }, 0] },
                ]},
                1,
                0,
              ],
            },
          },
          totalDepositos: { $sum: { $ifNull: ['$deposito', 0] } },
          totalRetiros:   { $sum: { $ifNull: ['$retiro',   0] } },
          ultimaFecha:    { $max: '$fecha' },
          ultimaImport:   { $max: '$createdAt' },
          saldoFinal:     { $last: '$saldo' },
          no_identificado: { $sum: { $cond: [{ $and: [{ $in: ['$status', ['no_identificado', null]] }, depositoCond] }, 1, 0] } },
          identificado:    { $sum: { $cond: [identificadoCond, 1, 0] } },
          otros:           { $sum: { $cond: [{ $and: [{ $eq:  ['$status', 'otros'] },          depositoCond] }, 1, 0] } },
          reclasificado:   { $sum: { $cond: [{ $and: [{ $eq:  ['$status', 'reclasificado'] },  depositoCond] }, 1, 0] } },
          saldoPendiente: {
            // Σ de no_identificados ponderada por CxC vinculadas — ver saldoRestanteCxC arriba.
            $sum: {
              $cond: [
                { $in: ['$status', ['no_identificado', null]] },
                saldoRestanteCxC,
                0,
              ],
            },
          },
          // Identificado ya está 100% cubierto por su CxC — se cuenta el depósito completo, sin
          // restar retiro (estas 4 categorías son solo depósitos, ver comentario línea ~205).
          saldoIdentificado: {
            $sum: { $cond: [identificadoCond, { $ifNull: ['$deposito', 0] }, 0] },
          },
          saldoOtros: {
            $sum: {
              $cond: [
                { $in: ['$status', ['otros', 'reclasificado']] },
                { $subtract: [{ $ifNull: ['$deposito', 0] }, { $ifNull: ['$retiro', 0] }] },
                0,
              ],
            },
          },
          // Aditivos: `saldoOtros` (arriba) mezcla 'otros'+'reclasificado' y algo más podría
          // depender de ese valor combinado, así que se deja intacto. Estos dos separan el monto
          // para poder mostrar "Por conciliar" con su propia cifra en el KPI, en vez de agruparlo.
          // Mismo remanente-tras-CxC que saldoPendiente — 'otros'/'reclasificado' son estatus
          // asignados por una regla de categorización, independientes de la vinculación ERP, así
          // que pueden tener una CxC parcialmente vinculada igual que un no_identificado.
          saldoOtrosSolo: {
            $sum: { $cond: [{ $eq: ['$status', 'otros'] }, saldoRestanteCxC, 0] },
          },
          saldoReclasificado: {
            $sum: { $cond: [{ $eq: ['$status', 'reclasificado'] }, saldoRestanteCxC, 0] },
          },
        },
      },
      { $sort: { _id: 1 } },
    ], { allowDiskUse: true }),
    // Join en aplicación: config proviene de PostgreSQL
    bankConfigRepo.findAllAsMap(),
  ]);

  // ── Saldo actualizado por banco ────────────────────────────────────────────
  // Para cada banco que tiene saldo inicial definido, acumulamos el delta de
  // movimientos importados DESPUÉS del corte (createdAt > saldoInicialFechaCorte).
  // Se ejecutan en paralelo — el número de bancos con saldo inicial es pequeño.
  const banksWithSaldo = [...configMap.entries()].filter(
    ([, cfg]) => cfg.saldoInicial != null && cfg.saldoInicialFechaCorte != null,
  );

  const saldoActualizadoMap = {};
  if (banksWithSaldo.length > 0) {
    const deltaResults = await Promise.all(
      banksWithSaldo.map(async ([banco, cfg]) => {
        const [res] = await BankMovement.aggregate([
          { $match: { banco, isActive: true, createdAt: { $gt: cfg.saldoInicialFechaCorte } } },
          {
            $group: {
              _id:   null,
              delta: {
                $sum: {
                  $subtract: [{ $ifNull: ['$deposito', 0] }, { $ifNull: ['$retiro', 0] }],
                },
              },
            },
          },
        ]);
        return [banco, Number(cfg.saldoInicial) + (res?.delta ?? 0)];
      }),
    );
    for (const [banco, saldo] of deltaResults) {
      saldoActualizadoMap[banco] = saldo;
    }
  }

  return agg.map((b) => {
    const cfg = configMap.get(b._id);
    return {
      banco:          b._id,
      movimientos:    b.movimientos,
      movimientoNoIdentificado: b.movimientoNoIdentificado,
      totalDepositos: b.totalDepositos,
      totalRetiros:   b.totalRetiros,
      saldoFinal:     b.saldoFinal ?? null,
      ultimaFecha:    b.ultimaFecha,
      ultimaImport:   b.ultimaImport,
      cuentaContable: cfg?.cuentaContable ?? null,
      numeroCuenta:   cfg?.numeroCuenta   ?? null,
      saldoInicial:            cfg?.saldoInicial            != null ? Number(cfg.saldoInicial) : null,
      saldoInicialFechaCorte:  cfg?.saldoInicialFechaCorte  ?? null,
      saldoPendiente:    b.saldoPendiente    ?? 0,
      saldoIdentificado: b.saldoIdentificado ?? 0,
      saldoOtros:        b.saldoOtros        ?? 0,
      saldoOtrosSolo:      b.saldoOtrosSolo      ?? 0,
      saldoReclasificado:  b.saldoReclasificado  ?? 0,
      saldoActualizado:  saldoActualizadoMap[b._id] ?? null,
      lastImportBy:      cfg?.lastImportBy  ?? null,
      lastImportAt:      cfg?.lastImportAt  ?? null,
      porStatus: {
        no_identificado: b.no_identificado,
        identificado:    b.identificado,
        otros:           b.otros,
        reclasificado:   b.reclasificado,
      },
    };
  });
}

/**
 * Años con al menos un movimiento — para poblar el combo de año del dashboard.
 * 2026-07-31: extraída de getStatusStats() (mismo yearsAgg que ya traía) porque el dashboard
 * solo necesitaba esta lista y terminaba pagando también la agregación completa de
 * estadísticas (statsAgg) para descartarla entera — desperdicio real en cada carga. Además,
 * el dashboard nunca pasaba `banco`, así que el combo podía ofrecer años sin datos para el
 * banco activo (el filtro de banco es client-side, nunca llegaba a este query).
 *
 * @param {string|null} [banco] - si viene, acota los años a ese banco.
 * @param {string|null} [rolActual] - si viene, excluye movimientos ocultos-por-regla para ese rol.
 * @param {{ scope: 'own'|'all', userId: string }|null} [restrictions] - null = acceso completo.
 */
async function getAvailableYears(banco = null, rolActual = null, restrictions = null) {
  const yearsMatch = { isActive: true };
  if (rolActual)    yearsMatch.ocultoRoles = { $ne: rolActual };
  if (restrictions) yearsMatch.status      = { $ne: 'otros' };
  if (banco)        yearsMatch.banco       = banco;

  const yearsAgg = await BankMovement.aggregate([
    { $match: yearsMatch },
    { $group: { _id: { $year: '$fecha' } } },
    { $sort:  { _id: -1 } },
  ]);

  return yearsAgg.map(r => r._id).filter(y => y != null && y > 1990);
}

/**
 * Conteos globales por estado con filtro de año/mes opcional.
 *
 * @param {string|number} [year]
 * @param {string|number} [month]
 * @param {{ scope: 'own'|'all', userId: string }|null} [restrictions] - null = acceso completo
 *   (banks:config). Si viene, replica exactamente lo que `applyMovementRestrictions()` hace
 *   para el listado: 'otros' queda completamente excluido, y el bucket 'identificado' se
 *   limita a los movimientos identificados por `userId` cuando scope === MOVEMENT_SCOPE.OWN.
 *   'no_identificado' y 'reclasificado' son pool compartido (nadie los filtra por usuario),
 *   igual que en la tabla de movimientos.
 * @param {string|null} [rolActual] - si viene, excluye movimientos ocultos-por-regla para ese rol.
 * @param {string|null} [banco] - si viene, limita las estadísticas (y los años disponibles) a ese banco.
 */
async function getStatusStats(year, month, restrictions = null, rolActual = null, banco = null) {
  const match = { isActive: true, oculto: { $ne: true } };
  if (rolActual)    match.ocultoRoles = { $ne: rolActual };
  if (restrictions) match.status      = { $ne: 'otros' };
  if (banco)        match.banco       = banco;

  if (year) match.fecha = _rangoAnioMesMexico(year, month);

  const ownUserId = restrictions?.scope === MOVEMENT_SCOPE.OWN ? restrictions.userId : null;
  const identificadoCond = {
    $and: [
      { $eq: ['$status', 'identificado'] },
      { $gt: [{ $ifNull: ['$deposito', 0] }, 0] },
      ...(ownUserId ? [{ $in: [ownUserId, { $ifNull: ['$identificadoPor.userId', []] }] }] : []),
    ],
  };

  const yearsMatch = { isActive: true };
  if (rolActual)    yearsMatch.ocultoRoles = { $ne: rolActual };
  if (restrictions) yearsMatch.status      = { $ne: 'otros' };
  if (banco)        yearsMatch.banco       = banco;

  const [statsAgg, yearsAgg] = await Promise.all([
    BankMovement.aggregate([
      { $match: match },
      {
        $group: {
          _id:             null,
          no_identificado: { $sum: { $cond: [{ $and: [{ $in: ['$status', ['no_identificado', null]] }, { $gt: [{ $ifNull: ['$deposito', 0] }, 0] }] }, 1, 0] } },
          identificado:    { $sum: { $cond: [identificadoCond, 1, 0] } },
          otros:           { $sum: { $cond: [{ $and: [{ $eq:  ['$status', 'otros'] },                  { $gt: [{ $ifNull: ['$deposito', 0] }, 0] }] }, 1, 0] } },
          reclasificado:   { $sum: { $cond: [{ $and: [{ $eq:  ['$status', 'reclasificado'] },          { $gt: [{ $ifNull: ['$deposito', 0] }, 0] }] }, 1, 0] } },
          dep_no_identificado: { $sum: { $cond: [{ $in: ['$status', ['no_identificado', null]] }, { $cond: [{ $ne: ['$saldoErp', null] }, { $max: [0, { $subtract: [{ $ifNull: ['$deposito', 0] }, '$saldoErp'] }] }, { $ifNull: ['$deposito', 0] }] }, 0] } },
          dep_identificado:    { $sum: { $cond: [identificadoCond, { $ifNull: ['$deposito', 0] }, 0] } },
          dep_otros:           { $sum: { $cond: [{ $and: [{ $eq:  ['$status', 'otros'] },                  { $gt: [{ $ifNull: ['$deposito', 0] }, 0] }] }, { $ifNull: ['$deposito', 0] }, 0] } },
          dep_reclasificado:   { $sum: { $cond: [{ $and: [{ $eq:  ['$status', 'reclasificado'] },          { $gt: [{ $ifNull: ['$deposito', 0] }, 0] }] }, { $ifNull: ['$deposito', 0] }, 0] } },
        },
      },
    ]),
    BankMovement.aggregate([
      { $match: yearsMatch },
      { $group: { _id: { $year: '$fecha' } } },
      { $sort:  { _id: -1 } },
    ]),
  ]);

  return {
    no_identificado:     statsAgg[0]?.no_identificado     ?? 0,
    identificado:        statsAgg[0]?.identificado        ?? 0,
    otros:               statsAgg[0]?.otros               ?? 0,
    reclasificado:       statsAgg[0]?.reclasificado       ?? 0,
    dep_no_identificado: statsAgg[0]?.dep_no_identificado ?? 0,
    dep_identificado:    statsAgg[0]?.dep_identificado    ?? 0,
    dep_otros:           statsAgg[0]?.dep_otros           ?? 0,
    dep_reclasificado:   statsAgg[0]?.dep_reclasificado   ?? 0,
    years: yearsAgg.map(r => r._id).filter(y => y != null && y > 1990),
  };
}

async function listMovements(filters) {
  const {
    page = 1, limit = 50,
    banco, fechaInicio, fechaFin,
    fechaAplicacionInicio, fechaAplicacionFin,
    tipo, search, concepto,
    sortBy = 'fecha', sortDir = 'desc',
    status, categorias, identificadoPor,
    identificadoPorUsuario,
    // excluirOtros / soloPropioONoIdentificado: restricciones para la
    // navegación por `movId` de usuarios no-config (2026-10-19, auditoría) — ver
    // bank.routes.js GET /movements. excluirOtros oculta los 'otros';
    // soloPropioONoIdentificado (userId) deja ver solo lo aún no identificado o
    // lo identificado por ese mismo usuario.
    excluirOtros, soloPropioONoIdentificado,
    movId, rolActual,
    // 'amplia' (2026-07-31, pedido explícito para el buscador manual de "Conciliación
    // bancaria" en Solicitudes de Cobro — collection-request.component.ts): opt-in, no cambia
    // el comportamiento por default de este endpoint compartido (dashboard de Bancos, etc.).
    // Cuando viene, la tolerancia de la búsqueda por monto usa el mismo criterio ya
    // establecido para el matching de comprobantes OCR (receipt.service.js#findMatchingMovements,
    // max($0.50, monto*0.5%)) en vez del esquema por-decimales-tipeados de abajo.
    montoTolerancia,
  } = filters;

  const filter = { isActive: true, oculto: { $ne: true } };
  if (rolActual) filter.ocultoRoles = { $ne: rolActual };
  if (banco)  filter.banco  = banco;
  if (status) {
    const statusVals = status.split(',').map(v => v.trim()).filter(Boolean);
    filter.status = statusVals.length === 1 ? statusVals[0] : { $in: statusVals };
  }
  // Filtro por ID: acepta un ID exacto (OCR) o varios separados por coma (duplicados).
  // Cuando se pasan múltiples IDs se omiten los demás filtros de fecha/concepto/etc.
  if (movId) {
    const ids = movId.split(',').map(s => s.trim()).filter(Boolean);
    filter._id = ids.length === 1 ? ids[0] : { $in: ids };
  }

  if (categorias) {
    // Comma-separated list; __null__ represents null (sin categoría)
    const vals = categorias.split(',').map(v => v === '__null__' ? null : v);
    filter.categoria = { $in: vals };
  }
  if (tipo === 'deposito') filter.deposito = { $gt: 0 };
  if (tipo === 'retiro')   filter.retiro   = { $gt: 0 };

  if (concepto) {
    const esc = concepto.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    filter.concepto = new RegExp(esc, 'i');
  }

  if (identificadoPor) {
    const ids = identificadoPor.split(',').map(s => s.trim()).filter(Boolean);
    filter.$and = filter.$and ?? [];
    // Un movimiento puede haber sido identificado via CxC (identificadoPor[].userId)
    // o via ficha bancaria (fichaBy). Ambos caminos se incluyen en el filtro.
    filter.$and.push({ $or: [
      { 'identificadoPor.userId': { $in: ids } },
      { fichaBy: { $in: ids } },
    ]});
  }

  // Restricción de cobranza: solo sus propios movimientos identificados
  if (identificadoPorUsuario) {
    filter.$and = filter.$and ?? [];
    filter.$and.push({ 'identificadoPor.userId': identificadoPorUsuario });
  }

  // Restricciones de la navegación por `movId` (usuarios no-config, auditoría 2026-10-19).
  if (excluirOtros) {
    filter.$and = filter.$and ?? [];
    filter.$and.push({ status: { $ne: 'otros' } });
  }
  if (soloPropioONoIdentificado) {
    // Visible solo si aún no está identificado por nadie, o si lo identificó
    // este mismo usuario — así la navegación OCR a un depósito pendiente sigue
    // funcionando sin exponer los depósitos identificados por otros.
    filter.$and = filter.$and ?? [];
    filter.$and.push({ $or: [
      { identificadoPor: { $exists: false } },
      { identificadoPor: { $size: 0 } },
      { 'identificadoPor.userId': soloPropioONoIdentificado },
    ]});
  }

  if (fechaInicio || fechaFin) {
    filter.fecha = {};
    if (fechaInicio) filter.fecha.$gte = new Date(fechaInicio);
    if (fechaFin)    filter.fecha.$lte = new Date(`${fechaFin}T23:59:59.999Z`);
  }

  if (fechaAplicacionInicio || fechaAplicacionFin) {
    const df = {};
    if (fechaAplicacionInicio) df.$gte = new Date(fechaAplicacionInicio);
    if (fechaAplicacionFin)    df.$lte = new Date(`${fechaAplicacionFin}T23:59:59.999Z`);
    filter.$and = filter.$and ?? [];
    filter.$and.push({ $or: [
      { fichaAt: df },
      { identificadoPor: { $elemMatch: { fechaId: df } } },
    ]});
  }

  // Variables de búsqueda — se populan si search está activo y se reutilizan
  // tanto en el $match (filter.$or / filter.$and) como en el $addFields de scoring.
  let _searchEscaped = null;
  let _amountLo      = null;
  let _amountHi      = null;

  if (search) {
    const raw = search.trim();
    // Combinar monto + texto en el mismo término (2026-12-29, pedido explícito del usuario):
    // "10000 santander" antes NO filtraba por banco — parseFloat("10000santander") igual
    // extraía el 10000 (ignora el resto), pero el texto completo "10000 santander" no matcheaba
    // ningún campo de texto, así que el banco escrito quedaba sin efecto. Ahora se separa el
    // término en un token numérico + el resto como texto, y si hay AMBOS se exige monto Y texto
    // ($and), no uno u otro — así escribir el banco/concepto junto al monto REFINA la búsqueda
    // en vez de ignorarse. Con un solo token (monto puro o texto puro) el comportamiento es
    // idéntico al de siempre: cualquier campo que matchee alcanza ($or).
    const numMatch = raw.match(/\d[\d,]*\.?\d*/);
    const textoRestante = numMatch
      ? (raw.slice(0, numMatch.index) + raw.slice(numMatch.index + numMatch[0].length)).trim()
      : '';
    const huboTextoAdemas = !!numMatch && textoRestante.length > 0;

    _searchEscaped = (huboTextoAdemas ? textoRestante : raw).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const re = new RegExp(_searchEscaped, 'i');
    const textClauses = [
      { concepto: re }, { numeroAutorizacion: re },
      { referenciaNumerica: re }, { folio: re }, { uuidXML: re },
      { banco: re }, // 2026-12-29: antes no se podía refinar por nombre de banco en este buscador.
    ];

    // Búsqueda por monto — tolerancia basada en los decimales ingresados:
    // sin decimales → rango de 1 peso completo; 1 decimal → ±0.05; 2 decimales → ±0.005
    // `montoTolerancia === 'amplia'`: mismo criterio que el matching de comprobantes OCR
    // (max($0.50, monto*0.5%)) — ver comentario en la desestructuración de filters arriba.
    const amountClauses = [];
    if (numMatch) {
      const cleanNum = numMatch[0].replace(/,/g, '');
      const num      = parseFloat(cleanNum);
      if (!isNaN(num) && num > 0) {
        if (montoTolerancia === 'amplia') {
          const tol = Math.max(0.50, num * 0.005);
          _amountLo = num - tol;
          _amountHi = num + tol;
        } else {
          const decimalPlaces = (cleanNum.split('.')[1] || '').length;
          const tolerance = decimalPlaces === 0 ? 1 : decimalPlaces === 1 ? 0.05 : 0.005;
          _amountLo = decimalPlaces === 0 ? num             : num - tolerance;
          _amountHi = decimalPlaces === 0 ? num + tolerance : num + tolerance;
        }
        amountClauses.push({ deposito: { $gte: _amountLo, $lte: _amountHi } });
        amountClauses.push({ retiro:   { $gte: _amountLo, $lte: _amountHi } });
      }
    }

    if (huboTextoAdemas && amountClauses.length) {
      filter.$and = filter.$and ?? [];
      filter.$and.push({ $or: amountClauses });
      filter.$and.push({ $or: textClauses });
    } else {
      filter.$or = [...textClauses, ...amountClauses];
    }
  }

  const SORTABLE  = ['fecha', 'banco', 'deposito', 'retiro', 'saldo', 'saldo-erp', 'diferencia'];
  const rawSortBy = SORTABLE.includes(sortBy) ? sortBy : 'fecha';
  const FIELD_MAP = { 'saldo-erp': 'saldoErp' };
  const sortField = FIELD_MAP[rawSortBy] ?? rawSortBy;
  const sortOrder = sortDir === 'asc' ? 1 : -1;
  const skip      = (parseInt(page) - 1) * parseInt(limit);

  // ── Construcción del query ──────────────────────────────────────────────────
  // Usamos aggregation cuando:
  //   a) El usuario ordenó por "diferencia" (requiere campo calculado), O
  //   b) Hay búsqueda activa → añadimos _score para priorizar montos sobre concepto.
  //
  // Orden de prioridad de _score:
  //   3 → deposito / retiro  (monto exacto — mayor relevancia)
  //   2 → numeroAutorizacion / referenciaNumerica
  //   1 → folio / uuidXML / auxNombre
  //   0 → concepto (texto libre — menor relevancia)
  const useAggregation = rawSortBy === 'diferencia' || !!search;

  let movementsQuery;
  if (useAggregation) {
    const pipeline = [{ $match: filter }];

    // ── Scoring de relevancia (solo cuando hay búsqueda activa) ─────────────
    if (search) {
      const scoreBranches = [];

      // Score 3: match por monto (solo si el término es numérico)
      if (_amountLo !== null) {
        scoreBranches.push({
          case: { $or: [
            { $and: [{ $gte: ['$deposito', _amountLo] }, { $lt: ['$deposito', _amountHi] }] },
            { $and: [{ $gte: ['$retiro',   _amountLo] }, { $lt: ['$retiro',   _amountHi] }] },
          ]},
          then: 3,
        });
      }

      // Score 2: número de autorización, referencia numérica o nombre de banco
      // (banco agregado 2026-12-29: refinar "10000 santander" debe rankear ese banco primero).
      scoreBranches.push({
        case: { $or: [
          { $regexMatch: { input: { $ifNull: ['$numeroAutorizacion', ''] }, regex: _searchEscaped, options: 'i' } },
          { $regexMatch: { input: { $ifNull: ['$referenciaNumerica',  ''] }, regex: _searchEscaped, options: 'i' } },
          { $regexMatch: { input: { $ifNull: ['$banco',  ''] }, regex: _searchEscaped, options: 'i' } },
        ]},
        then: 2,
      });

      // Score 1: folio interno, UUID CFDI, nombre auxiliar
      scoreBranches.push({
        case: { $or: [
          { $regexMatch: { input: { $ifNull: ['$folio',     ''] }, regex: _searchEscaped, options: 'i' } },
          { $regexMatch: { input: { $ifNull: ['$uuidXML',   ''] }, regex: _searchEscaped, options: 'i' } },
          { $regexMatch: { input: { $ifNull: ['$auxNombre', ''] }, regex: _searchEscaped, options: 'i' } },
        ]},
        then: 1,
      });

      // Default 0: solo matcheó el concepto (texto libre, menor prioridad)
      pipeline.push({
        $addFields: { _score: { $switch: { branches: scoreBranches, default: 0 } } },
      });
    }

    // ── Campo calculado para ordenar por diferencia ──────────────────────────
    // ERP_DIFERENCIA_AGG_EXPR (erp-cuadre.util.js) — misma fórmula y gate que
    // erpDiferencia() en el frontend: null si no hay saldoErp o no hay ningún
    // vínculo, CxC o Ficha de efectivo (en vez de tratarlos como 0, que antes
    // producía una "diferencia" fantasma igual al depósito completo).
    if (rawSortBy === 'diferencia') {
      pipeline.push({ $addFields: { _diferencia: ERP_DIFERENCIA_AGG_EXPR } });
    }

    // ── Sort: primero por score (si hay búsqueda), luego por campo del usuario ─
    const sortStage = {};
    if (search)                        sortStage._score      = -1;
    if (rawSortBy === 'diferencia')    sortStage._diferencia = sortOrder;
    else                               sortStage[sortField]  = sortOrder;
    sortStage._id = 1;

    pipeline.push({ $sort: sortStage });
    pipeline.push({ $skip: skip });
    pipeline.push({ $limit: parseInt(limit) });

    movementsQuery = BankMovement.aggregate(pipeline);
  } else {
    movementsQuery = BankMovement.find(filter)
      .sort({ [sortField]: sortOrder, _id: 1 })
      .skip(skip)
      .limit(parseInt(limit))
      .lean();
  }

  const [movements, total] = await Promise.all([
    movementsQuery,
    BankMovement.countDocuments(filter),
  ]);

  // Enriquecer con solicitudes de cobro confirmadas vinculadas a cada movimiento
  const movIds = movements.map(m => m._id);
  const solicitudes = await CollectionRequest.find(
    { bankMovementId: { $in: movIds }, status: 'confirmado' },
    'bankMovementId monto clienteNombre clienteRFC confirmadoAt',
  ).lean();

  const solicitudesPorMov = {};
  for (const s of solicitudes) {
    const key = s.bankMovementId.toString();
    if (!solicitudesPorMov[key]) solicitudesPorMov[key] = [];
    solicitudesPorMov[key].push({
      _id:           s._id,
      monto:         s.monto,
      clienteNombre: s.clienteNombre,
      clienteRFC:    s.clienteRFC,
      confirmadoAt:  s.confirmadoAt,
    });
  }

  // ── Saldo calculado ────────────────────────────────────────────────────────
  // Solo aplica cuando el banco está filtrado y tiene saldo inicial registrado.
  const saldoMap = {};
  if (banco) {
    const cfg = await bankConfigRepo.findByBanco(banco);
    if (cfg?.saldoInicial != null && cfg?.saldoInicialFechaCorte) {
      // Traer todos los movimientos posteriores al corte, en orden cronológico.
      // Solo se usan deposito/retiro para el cálculo acumulado.
      const allMovs = await BankMovement.find(
        { banco, isActive: true, createdAt: { $gt: cfg.saldoInicialFechaCorte } },
        { deposito: 1, retiro: 1 },
      ).sort({ fecha: 1, _id: 1 }).lean();

      let saldo = Number(cfg.saldoInicial);
      for (const m of allMovs) {
        saldo += (m.deposito ?? 0) - (m.retiro ?? 0);
        saldoMap[m._id.toString()] = saldo;
      }
    }
  }

  const data = movements.map(m => ({
    ...m,
    saldoCalculado: saldoMap[m._id.toString()] ?? null,
    solicitudesConfirmadas: solicitudesPorMov[m._id.toString()] ?? [],
  }));

  return {
    data,
    pagination: {
      total,
      page:  parseInt(page),
      limit: parseInt(limit),
      pages: Math.ceil(total / parseInt(limit)),
    },
  };
}

async function getSummary(fechaInicio, fechaFin) {
  const match = { isActive: true };
  if (fechaInicio || fechaFin) {
    match.fecha = {};
    if (fechaInicio) match.fecha.$gte = new Date(fechaInicio);
    if (fechaFin)    match.fecha.$lte = new Date(fechaFin);
  }
  return BankMovement.aggregate([
    { $match: match },
    {
      $group: {
        _id:            '$banco',
        totalDepositos: { $sum: { $ifNull: ['$deposito', 0] } },
        totalRetiros:   { $sum: { $ifNull: ['$retiro',   0] } },
        movimientos:    { $sum: 1 },
        saldoFinal:     { $last: '$saldo' },
      },
    },
    { $sort: { _id: 1 } },
  ]);
}

async function importFile(buffer, banco, userId, { auth0Sub, nombre, filename } = {}) {
  const bancoValidado = BANCOS_VALIDOS.includes(banco) ? banco : null;
  const { movements, sinFecha, sinImporte, summary, errors, saldoWarnings } = await parseBankFile(buffer, bancoValidado);
  const sinFechaMovs   = sinFecha      || [];
  const sinImporteMovs = sinImporte    || [];
  const saldoWarningsList = saldoWarnings || [];

  if (!movements.length && errors.length) {
    const err = new Error('No se pudo procesar ninguna hoja del archivo');
    err.statusCode = 422;
    err.errors = errors;
    throw err;
  }

  // ── 1. Detectar duplicados ANTES de reservar secuenciales ─────────────────
  const hashes = movements.map(m => m.hash);
  const existentes = await BankMovement.find(
    { isActive: true, hash: { $in: hashes } },
    '_id hash banco numeroAutorizacion referenciaNumerica',
  ).lean();

  const hashesExistentes = new Set();
  // enrichmentUpdates: movimientos ya en DB que se pueden enriquecer con datos
  // que trae el reimport (ej. numeroAutorizacion que antes era null).
  // Se aplican después de la inserción de nuevos, con $set selectivo.
  const enrichmentUpdates = []; // [{ _id, $set: {...} }]

  const incomingByHash = new Map(movements.map(m => [m.hash, m]));
  for (const ex of existentes) {
    hashesExistentes.add(ex.hash);
    const inc = incomingByHash.get(ex.hash);
    if (!inc) continue;

    const enrich = {};
    // Enriquecer numeroAutorizacion si el existente no la tiene (o tiene pseudo-auth)
    // y el reimport trae un valor real (no pseudo-auth BBVA).
    const existingAuthIsPseudo = isBBVAPseudoAuth(ex.banco, ex.numeroAutorizacion);
    if (
      tieneAuthReal(inc.banco, inc.numeroAutorizacion) &&
      (!ex.numeroAutorizacion || existingAuthIsPseudo)
    ) {
      enrich.numeroAutorizacion = inc.numeroAutorizacion;
    }
    if (inc.referenciaNumerica && !ex.referenciaNumerica) {
      enrich.referenciaNumerica = inc.referenciaNumerica;
    }
    if (Object.keys(enrich).length > 0) {
      enrichmentUpdates.push({ _id: ex._id, $set: enrich, via: 'capa1a' });
    }
  }

  // ── 1b. Deduplicar por numeroAutorizacion (todos los bancos) ─────────────
  // Si un movimiento con el mismo número de autorización ya existe en el mismo
  // banco, se considera duplicado aunque el hash difiera (ej. fecha cambiada).
  // Aplica a Banamex (sub-fila "No. de Autorización"), BBVA (token numérico tras '/'),
  // Santander (col 8) y Azteca (col 7).
  //
  // BBVA excepción: si numeroAutorizacion es un pseudo-valor (BNET, REFBNTC),
  // se excluye de esta capa — no es un identificador estable y generaría falsos
  // positivos entre movimientos distintos con el mismo token.
  //
  // Manejo de ceros iniciales: Banamex puede exportar "199480" (fin de semana)
  // y "00199480" (estado del martes) para el mismo movimiento. Se normalizan
  // al parsear, pero registros históricos en DB pueden tener la forma sin
  // normalizar. La query incluye variantes con padding de ceros y la
  // comparación final es numérica (parseInt) + coincidencia de importe.
  const fechaUpdates = [];   // { _id, fecha }
  const authMovs = movements.filter(
    m => m.numeroAutorizacion && !isBBVAPseudoAuth(m.banco, m.numeroAutorizacion),
  );

  if (authMovs.length > 0) {
    // Para auth numbers puramente numéricos usar regex ^0*{n}$ que detecta
    // variantes con cualquier número de ceros iniciales ("67446012" ↔ "0067446012").
    // Para auth numbers alfanuméricos usar match exacto (la regex no aplica
    // y podría generar expresiones inválidas si contienen chars especiales).
    const uniqueAuthNums = [...new Set(authMovs.map(m => m.numeroAutorizacion))];
    const authConditions  = uniqueAuthNums.map(n =>
      /^\d+$/.test(n)
        ? { numeroAutorizacion: { $regex: `^0*${n}$` } }
        : { numeroAutorizacion: n },
    );
    const bancosAuth = [...new Set(authMovs.map(m => m.banco))];

    const existByAuth = await BankMovement.find(
      { isActive: true, banco: { $in: bancosAuth }, $or: authConditions },
      '_id banco numeroAutorizacion referenciaNumerica fecha deposito retiro',
    ).lean();

    for (const existing of existByAuth) {
      // authMatch compara numérico (entero, ignora ceros iniciales) o alfanumérico
      // (string exacto). parseInt fallback generaba NaN !== NaN → match imposible.
      // matchPorAuth (bank-match.predicates.js, Capa 1b) encapsula: banco igual +
      // authMatch + montoIgual (con la excepción de existente sin importe — bug de
      // parseo de DEP EN EFECTIVO de Banamex: el monto estaba en sub-fila
      // "Referencia alfanumérica" y no se extraía; con el auth coincidente y el
      // existing sin monto, se acepta el match y se enriquece el registro con el
      // importe que trae el reimport).
      const incoming = authMovs.find((m) => matchPorAuth(m, existing));
      if (!incoming) continue;
      // Layer 1b NO actualiza fecha: su propósito es enriquecer campos faltantes
      // (referenciaNumerica, deposito/retiro).  Los cambios de fecha por distinto
      // extracto bancario son responsabilidad de Layer 1e (cross-date dedup) que
      // aplica la lógica de "fecha de valor más reciente".
      // Enriquecer referenciaNumerica si el reimport la trae y el existente no la tiene
      if (incoming.referenciaNumerica && !existing.referenciaNumerica) {
        enrichmentUpdates.push({ _id: existing._id, $set: { referenciaNumerica: incoming.referenciaNumerica }, via: 'capa1b' });
      }
      // Enriquecer deposito/retiro si el existente no tiene importe (legacy del bug
      // de "Referencia alfanumérica") y el reimport ya lo trae correctamente parseado.
      if (existing.deposito == null && existing.retiro == null) {
        const enrich = {};
        if (incoming.deposito != null) enrich.deposito = incoming.deposito;
        if (incoming.retiro   != null) enrich.retiro   = incoming.retiro;
        if (Object.keys(enrich).length > 0) {
          enrichmentUpdates.push({ _id: existing._id, $set: enrich, via: 'capa1b' });
        }
      }
      // Marcar como ya existente para que no se re-inserte
      hashesExistentes.add(incoming.hash);
    }
  }

  // ── 1c. Deduplicar por referenciaNumerica (Banamex y BBVA MORA SPEI) ─────────
  // Banamex: identificador de operación estable entre exportaciones.
  // BBVA MORA SPEI: clave de rastreo extraída del concepto tras "COMPENSACION DE"
  //   (ej. "8846APR1202605085280762645").  El mismo movimiento puede aparecer con
  //   distinto whitespace en el concepto → hash diferente; la clave de rastreo es
  //   siempre idéntica y permite deduplicar con banco + referenciaNumerica + importe.
  //
  // Se excluye referenciaNumerica = "0": es el placeholder de Banamex para depósitos
  // en efectivo sin referencia real (Banamex exporta "0000000000" → normalizado a "0").
  // Usarlo como clave generaría falsos positivos entre transacciones distintas con
  // el mismo monto (el parser ya lo normaliza a null, pero se filtra aquí también
  // por si existen registros históricos con este valor).
  const refNumMovs = movements.filter(m =>
    m.referenciaNumerica &&
    m.referenciaNumerica !== '0' &&
    !hashesExistentes.has(m.hash)
  );

  if (refNumMovs.length > 0) {
    const uniqueRefNums   = [...new Set(refNumMovs.map(m => m.referenciaNumerica))];
    const refConditions   = uniqueRefNums.map(n =>
      /^\d+$/.test(n)
        ? { referenciaNumerica: { $regex: `^0*${n}$` } }
        : { referenciaNumerica: n },
    );
    const bancosRef = [...new Set(refNumMovs.map(m => m.banco))];

    const existByRef = await BankMovement.find(
      { isActive: true, banco: { $in: bancosRef }, $or: refConditions },
      '_id banco referenciaNumerica numeroAutorizacion deposito retiro',
    ).lean();

    for (const existing of existByRef) {
      if (!existing.referenciaNumerica) continue;
      // matchPorReferencia (bank-match.predicates.js, Capa 1c) encapsula: banco
      // igual + authMatch sobre referenciaNumerica + montoIgual + el guard de
      // numeroAutorizacion (referenciaNumerica puede ser código de sucursal/ruta,
      // no ID de transacción — si ambos lados tienen auth real debe coincidir).
      const incoming = refNumMovs.find((m) => matchPorReferencia(m, existing));
      if (!incoming) continue;
      // Enriquecer numeroAutorizacion si el reimport la trae y el existente no la tiene
      const existingAuthIsPseudo = isBBVAPseudoAuth(existing.banco, existing.numeroAutorizacion);
      if (
        tieneAuthReal(incoming.banco, incoming.numeroAutorizacion) &&
        (!existing.numeroAutorizacion || existingAuthIsPseudo)
      ) {
        enrichmentUpdates.push({ _id: existing._id, $set: { numeroAutorizacion: incoming.numeroAutorizacion }, via: 'capa1c' });
      }
      hashesExistentes.add(incoming.hash);
    }
  }

  // ── 1d. Soft dedup: same banco+fecha+importe+saldo + concept prefix match ─
  // Catches cases where the same movement was imported previously with a slightly
  // different concept (e.g. Banamex with/without authorization sub-rows).
  const aun_sin_dedup = movements.filter(m => !hashesExistentes.has(m.hash));
  let softDuplicados = 0;

  if (aun_sin_dedup.length > 0) {
    // Collect unique banco+fecha combos for a single batch query
    const fechaBancoMap = new Map();
    for (const m of aun_sin_dedup) {
      if (!m.fecha) continue;
      const key = `${m.banco}|${new Date(m.fecha).toISOString().slice(0, 10)}`;
      if (!fechaBancoMap.has(key)) {
        const fechaStart = new Date(m.fecha);
        fechaStart.setUTCHours(0, 0, 0, 0);
        const fechaEnd = new Date(fechaStart);
        fechaEnd.setUTCHours(23, 59, 59, 999);
        fechaBancoMap.set(key, { banco: m.banco, fechaStart, fechaEnd });
      }
    }

    if (fechaBancoMap.size > 0) {
      const orConds = [...fechaBancoMap.values()].map(({ banco, fechaStart, fechaEnd }) => ({
        banco, fecha: { $gte: fechaStart, $lte: fechaEnd },
      }));
      const dbCands = await BankMovement.find(
        { isActive: true, $or: orConds },
        '_id banco fecha deposito retiro saldo concepto numeroAutorizacion referenciaNumerica',
      ).limit(5000).lean();

      // Group DB candidates by banco+fecha key
      const candsByKey = new Map();
      for (const c of dbCands) {
        const key = `${c.banco}|${new Date(c.fecha).toISOString().slice(0, 10)}`;
        if (!candsByKey.has(key)) candsByKey.set(key, []);
        candsByKey.get(key).push(c);
      }

      for (const m of aun_sin_dedup) {
        if (!m.fecha) continue;
        const key = `${m.banco}|${new Date(m.fecha).toISOString().slice(0, 10)}`;
        const cands = candsByKey.get(key) || [];
        for (const cand of cands) {
          // matchSoft (bank-match.predicates.js, Capa 1d) encapsula el cascade
          // completo: 1. importe (±0.01) · 2a. BNET de BBVA (con guard de auth
          // real distinto) · 2b-bis. Banamex+saldo=null por auth · 2b. saldo
          // (±0.01) · BBVA sin concepto · 3. concepto (prefijo/sufijo, min 20).
          // Retorna la variante que matcheó o null — el efecto (marcar
          // duplicado + enriquecer + romper el loop de candidatos) es idéntico
          // sin importar cuál capa de la cascada haya matcheado.
          const variante = matchSoft(m, cand);
          if (!variante) continue;
          hashesExistentes.add(m.hash);
          softDuplicados++;
          const enrichSoft = buildSoftEnrich(m, cand);
          if (enrichSoft) enrichmentUpdates.push({ _id: cand._id, $set: enrichSoft, via: 'capa1d' });
          break;
        }
      }
    }
  }

  // ── 1e. Cross-date dedup: banco + saldo + importe (sin restricción de fecha) ─
  // BBVA asigna fechas distintas al mismo depósito según el extracto descargado:
  //   · Fecha de operación (cuando se depositó en sucursal)
  //   · Fecha de valor     (cuando acreditó en cuenta)
  // El hash difiere porque la fecha forma parte de la clave, y Capa 1d no los
  // detecta porque su ventana de búsqueda es el mismo día exacto.
  // El saldo resultante en cuenta es idéntico en ambas versiones y, combinado
  // con el importe y el concepto, identifica el movimiento de forma unívoca.
  //
  // Solo aplica a movimientos sin numeroAutorizacion ni referenciaNumerica
  // (los que tienen identificador ya quedan cubiertos por Capas 1b/1c).
  const sinIdentificador = movements.filter(m =>
    !hashesExistentes.has(m.hash) &&
    !m.numeroAutorizacion        &&
    !m.referenciaNumerica        &&
    m.saldo != null              &&
    (m.deposito != null || m.retiro != null),
  );

  if (sinIdentificador.length > 0) {
    // CROSS_DATE_WINDOW_MS (ventana máxima entre fecha de operación y fecha de
    // valor en extractos bancarios) importada de bank-match.predicates.js —
    // BBVA puede diferir 1-3 días hábiles; 7 días cubre cualquier caso real y
    // evita que un movimiento del mismo saldo+monto en un período distinto se
    // tome como dup.

    // Una condición por movimiento: banco + fecha ±7d + saldo ±0.01 + importe ±0.01
    const saldoConds = sinIdentificador.map(m => {
      const fechaBase = new Date(m.fecha).getTime();
      return {
        banco: m.banco,
        fecha: {
          $gte: new Date(fechaBase - CROSS_DATE_WINDOW_MS),
          $lte: new Date(fechaBase + CROSS_DATE_WINDOW_MS),
        },
        saldo: { $gte: m.saldo - 0.01, $lte: m.saldo + 0.01 },
        ...(m.deposito != null
          ? { deposito: { $gte: m.deposito - 0.01, $lte: m.deposito + 0.01 } }
          : { retiro:   { $gte: m.retiro   - 0.01, $lte: m.retiro   + 0.01 } }),
      };
    });

    const existBySaldo = await BankMovement.find(
      { isActive: true, $or: saldoConds },
      '_id banco saldo deposito retiro concepto numeroAutorizacion referenciaNumerica fecha',
    ).lean();

    for (const existing of existBySaldo) {
      // matchCrossDate (bank-match.predicates.js, Capa 1e) encapsula: banco
      // igual + saldo (±0.01) + montoIgual + BBVA sin concepto + concepto
      // (prefijo/sufijo, min 10). El check de `hashesExistentes` es estado de
      // la sesión de importFile() (qué ya se marcó en una iteración previa),
      // no parte del predicado puro — se mantiene en el caller.
      const incoming = sinIdentificador.find(m => {
        if (hashesExistentes.has(m.hash)) return false; // ya marcado en iteración previa
        return matchCrossDate(m, existing);
      });
      if (!incoming) continue;

      // Conservar la fecha de valor (la más reciente) como fecha definitiva
      const fechaExisting = new Date(existing.fecha).getTime();
      const fechaIncoming = new Date(incoming.fecha).getTime();
      if (fechaExisting !== fechaIncoming) {
        const fechaCorrecta = fechaIncoming > fechaExisting ? incoming.fecha : existing.fecha;
        fechaUpdates.push({ _id: existing._id, fecha: fechaCorrecta, de: existing.fecha, via: 'capa1e', importFile: filename });
      }

      const enrichCross = buildSoftEnrich(incoming, existing);
      if (enrichCross) enrichmentUpdates.push({ _id: existing._id, $set: enrichCross, via: 'capa1e' });
      hashesExistentes.add(incoming.hash);
      softDuplicados++;
    }
  }

  let nuevos = movements.filter(m => !hashesExistentes.has(m.hash));

  // ── 1f. Intra-lote: deduplicar nuevos contra otros nuevos del mismo batch ─
  // Capas 1a-1e solo comparan contra BD. Si un archivo contiene dos filas del
  // mismo movimiento (concepto distinto, saldo distinto, ninguna en BD todavía),
  // ambas pasan todas las capas y se insertan como documentos separados.
  // Esta capa aplica los mismos criterios del parser intra-lote (auth+monto y
  // monto+saldo) al subconjunto que sería insertado como nuevo.
  // En caso de colisión, se conserva el primer movimiento del lote y se descarta
  // el segundo — igual que el comportamiento del parser de Banamex.
  if (nuevos.length > 1) {
    const intraAuthSeen  = new Map(); // `banco|normAuth|dep|ret` → true
    const intraSaldoSeen = new Map(); // `banco|dep|ret|saldo`    → true
    const intraDupHashes = new Set();
    // Normaliza a centavos enteros para evitar falsos negativos por variación de
    // punto flotante entre filas del mismo archivo (0.01 threshold = 1 centavo).
    const toCents = v => v != null ? Math.round(v * 100) : '';

    for (const m of nuevos) {
      const auth = m.numeroAutorizacion;
      let isDup  = false;

      // Auth + monto (idéntico a Capa A del parser, bank-agnostic)
      if (auth && auth !== '0' && !isBBVAPseudoAuth(m.banco, auth)) {
        const normAuth = /^\d+$/.test(auth) ? String(parseInt(auth, 10)) : auth;
        const k = `${m.banco}|${normAuth}|${toCents(m.deposito)}|${toCents(m.retiro)}`;
        if (intraAuthSeen.has(k)) {
          isDup = true;
          softDuplicados++;
        } else {
          intraAuthSeen.set(k, true);
        }
      }

      // Monto + saldo (idéntico a Capa B del parser, bank-agnostic)
      if (!isDup && m.saldo != null && (m.deposito != null || m.retiro != null)) {
        const k = `${m.banco}|${toCents(m.deposito)}|${toCents(m.retiro)}|${toCents(m.saldo)}`;
        if (intraSaldoSeen.has(k)) {
          isDup = true;
          softDuplicados++;
        } else {
          intraSaldoSeen.set(k, true);
        }
      }

      if (isDup) intraDupHashes.add(m.hash);
    }

    if (intraDupHashes.size > 0) {
      nuevos = nuevos.filter(m => !intraDupHashes.has(m.hash));
    }
  }

  const duplicados = movements.length - nuevos.length;

  // ── 2. Reservar secuenciales solo para los movimientos nuevos ─────────────
  if (nuevos.length > 0) {
    const startSeq = await Counter.nextBatchSeq('bankMovement', nuevos.length);
    nuevos.forEach((m, i) => {
      m.folio = generarFolio(startSeq + i);
    });
  }

  // ── 3. Insertar solo los nuevos ───────────────────────────────────────────
  const BATCH = 500;
  let insertados = 0;
  const total = nuevos.length;

  for (let i = 0; i < nuevos.length; i += BATCH) {
    const batch = nuevos.slice(i, i + BATCH);
    const ops = batch.map((m) => ({
      updateOne: {
        filter: { hash: m.hash },
        update: {
          $setOnInsert: {
            ...m,
            categoria:  null,
            uploadedBy: userId,
            isActive:   true,
          },
        },
        upsert: true,
      },
    }));
    try {
      const result = await BankMovement.bulkWrite(ops, { ordered: false });
      insertados += result.upsertedCount;
    } catch (err) {
      // Hallazgo real 2026-07-30 (caso BBVA FOLIO:0097/0083, contador `folio`
      // desincronizado): antes este catch solo contaba cuántos SÍ se insertaron y
      // seguía — un fallo de escritura por documento (ej. E11000 en `folio`) quedaba
      // completamente silencioso, sin rastro en logs ni en la respuesta al usuario.
      // Loguear al menos un resumen evita que la próxima vez sea invisible.
      if (err.writeErrors?.length) {
        console.error(`[importFile] ${err.writeErrors.length} error(es) de escritura en el batch (${bancoValidado || banco}):`,
          err.writeErrors.map(we => ({ index: we.index, code: we.code, errmsg: we.errmsg })));
      }
      // BulkWriteError con ordered:false — algunos upserts pudieron completarse
      if (err.result) {
        insertados += err.result.nUpserted ?? 0;
      } else {
        // Error inesperado (ej. cast error en todos los docs) — relanzar para visibilidad
        throw err;
      }
    }

    // Emitir progreso al usuario que hizo la importación
    emitToUser(auth0Sub, 'bank:import:progress', {
      banco:      bancoValidado || banco,
      done:       Math.min(i + BATCH, total),
      total,
      importados: insertados,
      duplicados,
    });
  }

  // ── 3b. Actualizar fecha de movimientos deduplicados por cross-date (capa1e) ─
  if (fechaUpdates.length > 0) {
    const now = new Date();
    const fechaOps = fechaUpdates.map(({ _id, fecha, de, via, importFile: file }) => ({
      updateOne: {
        filter: { _id },
        update: {
          $set:  { fecha },
          $push: { _changelog: { at: now, via, campo: 'fecha', de, a: fecha, importFile: file } },
        },
      },
    }));
    await BankMovement.bulkWrite(fechaOps, { ordered: false });
  }

  // ── 3c. Enriquecer movimientos existentes con datos del reimport ──────────
  // Aplica $set selectivo (solo campos que el existente no tenía) sobre los
  // movimientos detectados como duplicados pero que ahora traen información
  // adicional: principalmente numeroAutorizacion y referenciaNumerica.
  // La salvaguarda de no-sobreescritura está en buildSoftEnrich / Capa 1:
  // solo se enriquece si el campo destino está vacío o era un pseudo-valor.
  let enriquecidos = 0;
  if (enrichmentUpdates.length > 0) {
    // Consolidar por _id: un mismo documento puede haber sido detectado en varias
    // capas (ej. Capa 1 por hash y Capa 2 por auth) generando entradas redundantes.
    // Fusionar los $set evita operaciones duplicadas y mantiene el conteo preciso.
    const enrichById = new Map();
    for (const { _id, $set, via } of enrichmentUpdates) {
      const key = String(_id);
      if (!enrichById.has(key)) {
        enrichById.set(key, { _id, $set: { ...$set }, vias: [via] });
      } else {
        const entry = enrichById.get(key);
        Object.assign(entry.$set, $set);
        if (!entry.vias.includes(via)) entry.vias.push(via);
      }
    }
    const enrichNow = new Date();
    const enrichOps = [...enrichById.values()].map(({ _id, $set, vias }) => ({
      updateOne: {
        filter: { _id },
        update: {
          $set,
          $push: {
            _changelog: {
              at:         enrichNow,
              via:        vias.join('+'),
              campos:     Object.keys($set),
              importFile: filename,
            },
          },
        },
      },
    }));
    try {
      const result = await BankMovement.bulkWrite(enrichOps, { ordered: false });
      enriquecidos = result.modifiedCount;
    } catch (err) {
      if (err.result) {
        enriquecidos = err.result.nModified ?? 0;
      } else {
        throw err;
      }
    }
  }

    // ── 4. Aplicar reglas a los movimientos recién insertados ─────────────────
    let categorizados  = 0;
    let sinReglasAviso = false;

    if (insertados > 0 && bancoValidado) {
      const [catRules, ocultarRules, cambiarEstadoRules] = await Promise.all([
        bankRuleRepo.listByBanco(bancoValidado, { accion: 'categorizar' }),
        bankRuleRepo.listByBanco(bancoValidado, { accion: 'ocultar' }),
        bankRuleRepo.listByBanco(bancoValidado, { accion: 'cambiar_estado' }),
      ]);

      if (catRules.length === 0 && ocultarRules.length === 0 && cambiarEstadoRules.length === 0) {
        sinReglasAviso = true;
      } else {
        const foliosNuevos   = nuevos.map(m => m.folio);
        const docsInsertados = await BankMovement.find(
          { folio: { $in: foliosNuevos }, isActive: true },
        ).lean();

        const ops = [];
        for (const mov of docsInsertados) {
          const $set = {};
          let estadoDestino = null;
          for (const rule of catRules) {
            if (matchRegla(mov, rule)) {
              $set.categoria = rule.nombre;
              if (rule.estadoDestino) estadoDestino = rule.estadoDestino;
              break;
            }
          }
          if ($set.categoria) categorizados++;
          for (const rule of ocultarRules) {
            if (matchRegla(mov, rule)) { $set.oculto = true; break; }
          }
          if (!estadoDestino) {
            for (const rule of cambiarEstadoRules) {
              if (matchRegla(mov, rule)) { estadoDestino = rule.estadoDestino; break; }
            }
          }
          if (estadoDestino) $set.status = estadoDestino;
          if (Object.keys($set).length > 0) {
            ops.push({ updateOne: { filter: { _id: mov._id }, update: { $set } } });
          }
        }

        if (ops.length) {
          await BankMovement.bulkWrite(ops, { ordered: false });
        }
      }
    }

  // ── 5. Registrar última carga por banco ─────────────────────────────────
  if (insertados > 0 && nombre) {
    const bancosAfectados = [...new Set(nuevos.map(m => m.banco).filter(Boolean))];
    const ahora = new Date();
    await Promise.all(
      bancosAfectados.map(b =>
        bankConfigRepo.upsert(b, { lastImportBy: nombre, lastImportAt: ahora }),
      ),
    );
  }

    return {
      message:      `${insertados} movimientos importados, ${duplicados} ya existían, ${enriquecidos} enriquecidos`,
      importados:   insertados,
      duplicados,
      enriquecidos,
      softDuplicados,
      categorizados,
      sinReglas:    sinReglasAviso,
      resumen:      summary,
      erroresHojas: errors,
      sinFecha:    sinFechaMovs.map(m => ({
        banco:    m.banco,
        concepto: (m.concepto || '').substring(0, 100),
        deposito: m.deposito,
        retiro:   m.retiro,
      })),
      sinImporte:  sinImporteMovs.map(m => ({
        banco:    m.banco,
        concepto: (m.concepto || '').substring(0, 100),
        fecha:    m.fecha,
      })),
      // Advertencia NO bloqueante: huecos de saldo detectados dentro del propio
      // archivo subido (saldo[i] no encadena con saldo[i-1] + deposito - retiro).
      // No impide el import — solo señala para revisión manual (ver bug real:
      // 7 movimientos BBVA de noviembre 2026 perdidos sin que nada lo detectara).
      saldoWarnings: saldoWarningsList.map(w => ({
        banco:         w.banco,
        fecha:         w.fecha,
        concepto:      (w.concepto || '').substring(0, 100),
        saldoAnterior: w.saldoAnterior,
        saldoEsperado: w.saldoEsperado,
        saldoReal:     w.saldoReal,
        diferencia:    w.diferencia,
      })),
    };
}

async function importIndividual(mov, banco, userId, { auth0Sub } = {}) {
  // ── 1. Validar banco ───────────────────────────────────────────────
  const bancoValidado = BANCOS_VALIDOS.includes(banco) ? banco : null;

  // ── 2. Validación básica del movimiento ────────────────────────────
  if (!mov.hash) {
    const err = new Error('El movimiento debe contener un hash');
    err.statusCode = 400;
    throw err;
  }

  // ── 3. Crear folio (secuencial) ────────────────────────────────────
  const seq   = await Counter.nextSeq('bankMovement');
  const folio = generarFolio(seq.seq);

  // ── 4. Construir documento ─────────────────────────────────────────
  const nuevo = new BankMovement({
    ...mov,
    banco: bancoValidado || banco,
    folio,
    categoria: null,
    uploadedBy: userId,
    isActive: true,
  });

  // ── 5. Guardar (controlando duplicados por índice único) ───────────
  try {
    await nuevo.save();
  } catch (err) {
    if (err.code === 11000) {
      const e = new Error('Movimiento ya existe');
      e.statusCode = 409;
      throw e;
    }
    throw err;
  }

  // ── 6. Aplicar reglas automáticas ──────────────────────────────────
  let categorizado = false;

  if (bancoValidado) {
    const [catRules, ocultarRules, cambiarEstadoRules] = await Promise.all([
      bankRuleRepo.listByBanco(bancoValidado, { accion: 'categorizar' }),
      bankRuleRepo.listByBanco(bancoValidado, { accion: 'ocultar' }),
      bankRuleRepo.listByBanco(bancoValidado, { accion: 'cambiar_estado' }),
    ]);

    let estadoDestino = null;
    for (const rule of catRules) {
      if (matchRegla(nuevo, rule)) {
        nuevo.categoria = rule.nombre;
        if (rule.estadoDestino) estadoDestino = rule.estadoDestino;
        categorizado = true;
        break;
      }
    }
    for (const rule of ocultarRules) {
      if (matchRegla(nuevo, rule)) { nuevo.oculto = true; break; }
    }
    if (!estadoDestino) {
      for (const rule of cambiarEstadoRules) {
        if (matchRegla(nuevo, rule)) { estadoDestino = rule.estadoDestino; break; }
      }
    }
    const estadoCambiado = !!estadoDestino;
    if (estadoCambiado) nuevo.status = estadoDestino;
    if (categorizado || nuevo.oculto || estadoCambiado) await nuevo.save();
  }

  // ── 7. Emitir evento ───────────────────────────────────────────────
  if (auth0Sub) {
    emitToUser(auth0Sub, 'bank:import:individual', {
      banco: bancoValidado || banco,
      folio,
      categorizado,
    });
  }

  // ── 8. Respuesta ───────────────────────────────────────────────────
  return {
    message: 'Movimiento importado correctamente',
    movimiento: nuevo,
    categorizado,
  };
}

// ERP_TOLERANCE importada de erp-cuadre.util.js (misma constante $1 MXN que
// antes se declaraba acá inline — ver import al inicio del archivo).

// Calcula saldoErp, uuidXML y status a partir de erpLinks Y fichaEfectivoLinks del
// movimiento. Para cada erpLink:
//   - Si saldoActual > 0  → usar saldoActual (pago parcial pendiente en ERP)
//   - Si saldoActual es null o 0 → usar total del comprobante
//     (ERP marcó la CxC como cobrada o no devolvió saldo; se compara contra
//      el importe original para permitir la identificación manual o automática)
// Para cada fichaEfectivoLink (arquitectura-erp-modal-fichas-efectivo, 2026-12-17):
// suma directo su `importe` (snapshot de FichaEfectivo.totales.totalEntregar al vincular,
// ver BankMovement.model.js) — las Fichas de efectivo no tienen saldo parcial como las
// CxC, así que no hay equivalente a saldoActual/saldoPagado que resolver.
//
// CxC y Fichas de efectivo COEXISTEN y SUMAN al mismo saldoErp (decisión explícita del
// usuario) — un depósito puede cubrirse con una combinación de ambas.
//
// Regla de identificación automática:
//   saldoErp >= bankAmount - ERP_TOLERANCE
//   Es decir: CxC + fichas vinculadas cubren o exceden el depósito → identificado.
//   Si la suma es MENOR que el depósito → no_identificado (pago insuficiente).
function aplicarLogicaErp(mov) {
  const links = mov.erpLinks || [];
  const fichaEfectivoLinks = mov.fichaEfectivoLinks || [];
  const tieneVinculos = links.length > 0 || fichaEfectivoLinks.length > 0;
  const saldoErpCxC = links.reduce((sum, l) => {
        // saldoPagadoTotal: monto acumulado cobrado por CUALQUIER forma de pago para este
        // link (ver cobro-panel _buildCobroSaldosErp) — es la fuente de verdad para saldoErp/
        // status: si el depósito bancario cubre la CxC aunque se haya pagado con cheque,
        // efectivo de caja, tarjeta, etc., el movimiento sí debe quedar identificado.
        // (saldoPagado, en cambio, solo cuenta lo bancario — transferencia/depósito en
        // efectivo — y se conserva aparte para el badge "CxC vinculadas" de la tabla.)
        // Si el cobro-panel ya lo calculó explícitamente (no es null, aunque sea 0), ES la
        // fuente de verdad y NO se cae a saldoActual/total. Solo cuando nunca se ha
        // determinado (null — CxC vinculada sin pasar por el cobro-panel, ej. ya estaba
        // pagada en Kore por otro canal) cae al comportamiento legado: saldoActual > 0 o total.
        let ref;
        if (l.saldoPagadoTotal != null) {
          ref = l.saldoPagadoTotal;
        } else if (l.saldoPagado != null) {
          ref = l.saldoPagado;
        } else {
          ref = (l.saldoActual != null && l.saldoActual > 0)
            ? l.saldoActual
            : (l.total ?? 0);
        }
        return sum + ref;
      }, 0);
  const saldoErpFichas = fichaEfectivoLinks.reduce((sum, l) => sum + (l.importe ?? 0), 0);
  const saldoErp   = tieneVinculos ? saldoErpCxC + saldoErpFichas : null;
  const uuidXML    = links.find(l => l.folioFiscal)?.folioFiscal?.toUpperCase() ?? null;
  const bankAmount = Math.abs(mov.deposito ?? mov.retiro ?? 0);
  let status       = (saldoErp !== null && saldoErp >= bankAmount - ERP_TOLERANCE)
    ? 'identificado'
    : 'no_identificado';
  // Si el movimiento ya tiene ficha registrada, siempre queda identificado
  if (mov.ficha && status === 'no_identificado') {
    status = 'identificado';
  }
  return { saldoErp, uuidXML, status };
}

async function updateStatus(id, status, user) {
  if (!STATUS_VALIDOS.includes(status)) {
    throw new BadRequestError(`Status inválido. Debe ser: ${STATUS_VALIDOS.join(', ')}`);
  }
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');
  const isAdmin = user?.role === 'admin';
  // Bloquear si el cuadre ERP determinó automáticamente el status (admin puede forzar).
  // La CxC cubre el depósito (saldoErp >= bankAmount - tolerancia) → bloqueado para no-admin.
  const bankAmount = Math.abs(mov.deposito ?? mov.retiro ?? 0);
  if (!isAdmin && mov.saldoErp !== null && mov.saldoErp >= bankAmount - ERP_TOLERANCE) {
    throw new ConflictError('Movimiento bloqueado: el saldo ERP cuadra con el monto bancario');
  }
  // Bloquear si el movimiento fue identificado por otro usuario (admin puede forzar)
  const idPorEntries = mov.identificadoPor ?? [];
  if (
    !isAdmin &&
    mov.status === 'identificado' &&
    idPorEntries.length > 0 &&
    !idPorEntries.some(e => e.userId === user?._id)
  ) {
    throw new ConflictError('Movimiento bloqueado: fue identificado por otro usuario');
  }
  // Solo admin puede transicionar de 'no_identificado' a 'otros'
  if (status === 'otros' && mov.status === 'no_identificado' && !isAdmin) {
    throw new ForbiddenError('Solo un administrador puede marcar este movimiento como "otros"');
  }
  // Para marcar como identificado siempre se requiere al menos un ID ERP asociado
  if (status === 'identificado' && (!mov.erpIds || mov.erpIds.length === 0)) {
    throw new BadRequestError('Para identificar un movimiento debe tener al menos un ID ERP asociado');
  }
  // Verificar reglas de bloqueo de identificación (los admins pueden forzar)
  if (status === 'identificado' && !isAdmin) {
    const blockRules = await bankRuleRepo.findBlockingRules(mov.banco);
    for (const rule of blockRules) {
      if (matchRegla(mov, rule)) {
        const msg = rule.mensajeBloqueo
          || `La regla "${rule.nombre}" impide identificar este movimiento`;
        throw new ForbiddenError(msg);
      }
    }
  }
  const statusAnterior = mov.status;
  mov.status = status;
  // Marca de "último cambio de status" (2026-10-06, ver ultimoCambioStatusAt en
  // BankMovement.model.js) — este call-site es uno de los 2 caminos que NO dejan rastro en
  // historialVinculacion, necesario para que un corte histórico personalizado pueda detectar
  // que el estatus reconstruido es solo una aproximación.
  if (statusAnterior !== status) mov.ultimoCambioStatusAt = new Date();
  // identificadoPor es gestionado exclusivamente al vincular/desvincular CxCs — no se toca aquí
  const primeraId = resolvePrimeraIdentificacion(
    mov.status,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );
  mov.primeraIdentificacionAt  = primeraId.primeraIdentificacionAt;
  mov.primeraIdentificacionPor = primeraId.primeraIdentificacionPor;
  await mov.save();

  const updated = { _id: mov._id, banco: mov.banco, status: mov.status, identificadoPor: mov.identificadoPor };
  emitToBanco(mov.banco, 'bank:movement:updated', updated);

  return updated;
}

/**
 * Dada una categoría (o null) y el movimiento completo, resuelve el nuevo status y
 * ocultoRoles según la BankRule 'categorizar' vigente con ese nombre.
 *
 * Decisión del usuario 2026-07-30 (3 rondas — revierte el comportamiento anterior):
 * asignar una categoría es una anotación organizacional — el status NUNCA cambia por el solo
 * hecho de categorizar, salvo que la regla vigente de esa categoría traiga su propio
 * `estadoDestino` explícito (mismo criterio que applyRules() en bank-rules.service.js, para
 * no bifurcar la lógica entre el motor automático y la recategorización manual).
 *
 * Un `mov.status === 'identificado'` YA GUARDADO se preserva SIEMPRE, tal cual, sin volver a
 * calcular nada — cubre tanto la conciliación real (erpLinks que cubren el depósito, o
 * `ficha`) como un 'identificado' forzado a mano vía `updateStatus()` sin ningún erpLink real
 * detrás (3er bug real reportado: ese caso se desmarcaba a 'no_identificado'/'por conciliar'
 * al cambiar de categoría, porque una versión anterior de este fix recalculaba SIEMPRE desde
 * `aplicarLogicaErp(mov)` — que solo sabe de erpLinks/ficha, nunca de un status forzado a
 * mano — perdiendo ese caso). Para cualquier OTRO status ('no_identificado'/'otros'/
 * 'reclasificado'), se recalcula desde el status NATURAL — `aplicarLogicaErp(mov)`, que por
 * diseño nunca devuelve 'otros'/'reclasificado' (esos SOLO existen como overlay de una
 * categoría) — en vez de partir de `mov.status`, para no quedar "pegado" al de una categoría
 * anterior (2do bug real reportado: EMBARGO con estadoDestino:'otros' → cambiar después a una
 * categoría sin estadoDestino dejaba el status pegado en 'otros' en vez de volver al natural).
 * Si ese natural ya resulta 'identificado' (erpLinks que ahora sí cubren el depósito),
 * tampoco lo pisa ninguna categoría, ni con estadoDestino explícito.
 * ocultarRoles de la regla vigente se replica igual que hace applyRules(); al limpiar la
 * categoría (o cambiar a una sin ocultarRoles) se libera cualquier ocultamiento heredado.
 */
async function resolveCategoriaEffects(banco, categoriaLimpia, mov) {
  let ocultoRoles = [];
  let catRule     = null;
  if (categoriaLimpia) {
    const catRules = await bankRuleRepo.listByBanco(banco, { accion: 'categorizar' });
    catRule = catRules.find(r => r.nombre === categoriaLimpia) ?? null;
    ocultoRoles = catRule?.ocultarRoles?.length ? catRule.ocultarRoles : [];
  }

  if (mov.status === 'identificado') {
    return { newStatus: 'identificado', ocultoRoles };
  }

  const statusNatural = aplicarLogicaErp(mov).status;
  const newStatus = (statusNatural !== 'identificado' && catRule?.estadoDestino)
    ? catRule.estadoDestino
    : statusNatural;

  return { newStatus, ocultoRoles };
}

async function updateCategoria(id, categoria, user) {
  if (categoria !== undefined && categoria !== null && typeof categoria !== 'string') {
    throw new BadRequestError('categoria debe ser string o null');
  }
  const categoriaLimpia = typeof categoria === 'string' ? (categoria.trim() || null) : null;

  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  const anterior = mov.categoria ?? null;
  if (anterior === categoriaLimpia) {
    return { _id: mov._id, banco: mov.banco, categoria: anterior, status: mov.status };
  }

  const { newStatus, ocultoRoles } = await resolveCategoriaEffects(mov.banco, categoriaLimpia, mov);
  const primeraId = resolvePrimeraIdentificacion(
    newStatus,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );

  await BankMovement.updateOne(
    { _id: id },
    {
      $set:  {
        categoria: categoriaLimpia, status: newStatus, ocultoRoles,
        primeraIdentificacionAt:  primeraId.primeraIdentificacionAt,
        primeraIdentificacionPor: primeraId.primeraIdentificacionPor,
      },
      $push: {
        _changelog: {
          at:         new Date(),
          via:        user ? `manual:${user._id}` : 'manual',
          campo:      'categoria',
          de:         anterior,
          a:          categoriaLimpia,
          importFile: null,
        },
      },
    }
  );

  const result = { _id: mov._id, banco: mov.banco, categoria: categoriaLimpia, status: newStatus, ocultoRoles };
  emitToBanco(mov.banco, 'bank:movement:updated', result);
  return result;
}

// 2026-09-02 (pedido explícito del usuario) — registro de hooks para desvincular un
// erpId: bank.service.js (dominio banks) no conoce ni le importa quién se registra acá.
// El dominio erp (caja-transferencia-revert.service.js) se registra a sí mismo al
// cargarse desde erp.routes.js — evita el require circular que crearía importar ese
// archivo directamente desde acá (caja-transferencia-confirm.service.js YA importa
// setErpIds de este módulo).
const erpUnlinkHooks = [];
function registerErpUnlinkHook(fn) { erpUnlinkHooks.push(fn); }
// Solo para tests: erpUnlinkHooks es module-level y persiste entre test() dentro del
// mismo archivo (Jest solo aísla el require cache POR ARCHIVO, no por test individual)
// — sin esto, un hook registrado en un test queda registrado para todos los siguientes.
function _clearErpUnlinkHooksParaTests() { erpUnlinkHooks.length = 0; }

async function _ejecutarHooksDesvinculacion(erpId, movementId, session, user) {
  for (const hook of erpUnlinkHooks) {
    // eslint-disable-next-line no-await-in-loop
    await hook({ erpId, movementId, session, user });
  }
}

// Guarda un movimiento YA MUTADO en memoria + corre los hooks de desvinculación
// (ej. revertir una CajaTransferencia) en UNA sola transacción Mongo — si un hook
// falla, el save también se revierte, así nunca queda el movimiento desvinculado con
// la transferencia asociada "resuelta" para siempre. Reusa conTransaccion() (banks/
// shared/utils/mongo-tx.js) en vez de reimplementar la detección de topología y el
// fallback a Mongo standalone (sin replica set) — mismo helper que ya usa
// collection-request.service.js#identificar().
async function _guardarConHooksDeDesvinculacion(mov, erpIdsRemovidos, user) {
  await conTransaccion(async (session) => {
    await mov.save(session ? { session } : undefined);
    for (const erpId of erpIdsRemovidos) {
      // eslint-disable-next-line no-await-in-loop
      await _ejecutarHooksDesvinculacion(erpId, mov._id, session, user);
    }
  });
}

async function updateErpIds(id, action, erpId, user) {
  if (action !== 'remove') throw new BadRequestError('Solo se acepta action "remove"');
  if (!erpId || typeof erpId !== 'string' || !erpId.trim()) {
    throw new BadRequestError('erpId inválido o vacío');
  }
  const cleanId = erpId.trim();
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  // Decisión 2026-08-05: esta ruta ya exige 'banks:erp:unlink' vía permit() (ver
  // bank.routes.js) — quien lo tiene puede desvincular CUALQUIER CxC del sistema, sin
  // importar quién identificó el movimiento, mismo comportamiento que ya tenía admin.
  // Antes había acá un candado adicional de "propio usuario" que dejaba sin efecto el
  // permiso para cualquiera que no fuera admin.

  // 2026-09-01 (pedido explícito del usuario): snapshot del link ANTES de filtrarlo —
  // una vez que sale de erpLinks no hay forma de reconstruirlo. Si no estaba vinculada
  // (linkRemovido undefined, ej. reintento sobre algo ya desvinculado) no se registra
  // nada — no hay ninguna acción real que auditar.
  const linkRemovido = (mov.erpLinks || []).find(l => l.erpId === cleanId);

  mov.erpIds          = (mov.erpIds          || []).filter(x => x !== cleanId);
  mov.erpLinks        = (mov.erpLinks        || []).filter(l => l.erpId !== cleanId);
  if (linkRemovido) {
    mov.historialVinculacion = [...(mov.historialVinculacion || []), {
      at: new Date(), accion: 'desvinculado', erpId: cleanId, origen: 'manual',
      userId: user?._id ?? null, userNombre: user?.nombre ?? null, snapshot: linkRemovido,
    }];
  }
  // Eliminar las entradas de identificadoPor correspondientes a la CxC desvinculada.
  // Si ya no quedan CxCs vinculadas, limpiar por completo: cubre entradas sin erpId
  // (erpId: null) almacenadas por el motor automático, que el filtro exacto no elimina.
  if (mov.erpIds.length === 0) {
    mov.identificadoPor = [];
  } else {
    mov.identificadoPor = (mov.identificadoPor || []).filter(e => e.erpId !== cleanId);
  }

  const { saldoErp, uuidXML, status } = aplicarLogicaErp(mov);
  mov.saldoErp = saldoErp;
  mov.uuidXML  = uuidXML;
  mov.status   = status;
  const primeraId = resolvePrimeraIdentificacion(
    mov.status,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );
  mov.primeraIdentificacionAt  = primeraId.primeraIdentificacionAt;
  mov.primeraIdentificacionPor = primeraId.primeraIdentificacionPor;

  // 2026-09-02 (pedido explícito del usuario): solo hay algo que revertir (ej. una
  // CajaTransferencia matcheada con este erpId sintético) cuando de verdad se quitó un
  // link — un reintento sobre algo ya desvinculado (linkRemovido undefined) se guarda
  // igual que siempre, sin abrir transacción de más.
  if (linkRemovido) {
    await _guardarConHooksDeDesvinculacion(mov, [cleanId], user);
  } else {
    await mov.save();
  }

  const updated = {
    _id: mov._id, banco: mov.banco, erpIds: mov.erpIds, erpLinks: mov.erpLinks,
    historialVinculacion: mov.historialVinculacion,
    saldoErp: mov.saldoErp, uuidXML: mov.uuidXML, status: mov.status, identificadoPor: mov.identificadoPor,
    // Punto (b) de las mejoras a Netpay-matching-v2 (pedido explícito del usuario,
    // 2026-09-30): aditivo, no rompe a consumidores existentes (netpay-reporte-panel) que
    // ignoran este campo — permite distinguir "se quitó un vínculo real" de "reintento sobre
    // algo ya desvinculado" (ver comentario 2026-09-01 arriba, linkRemovido undefined) para
    // que el frontend no crea haber revertido algo cuando en realidad no había nada que quitar.
    vinculoRemovido: Boolean(linkRemovido),
  };
  emitToBanco(mov.banco, 'bank:movement:updated', updated);

  return updated;
}

// Vincular UNA sola CxC resuelta por serie+folio (pedido explícito del usuario,
// 2026-12-22: "vincular/desvincular desde Conciliación Manual" sin reusar erp-modal.
// component.ts -- demasiado pesado/riesgoso para esa vista). A propósito NO reusa
// setErpIds: ese endpoint REEMPLAZA erpLinks completo confiando en el arreglo que manda
// el cliente -- funciona en erp-modal porque ahí el cliente tiene el BankMovement
// COMPLETO en memoria, pero la vista de Conciliación Manual solo tiene la proyección de
// solo lectura (conciliacion-real.service.js#obtenerCruceConPolizas), que no trae
// saldoActual/total/tipoPago/desglosePorFormaPago/etc. de las CxC YA vinculadas --
// reconstruir el arreglo completo desde ahí y llamar setErpIds borraría esos campos en
// silencio para las demás CxC del movimiento. Esta función es quirúrgica, igual que
// updateErpIds('remove') ya lo es: relee el movimiento fresco y solo hace un push() de
// UN link nuevo, sin tocar ni un byte de los que ya existían.
// `erpCxc` es el mismo shape que ya devuelve GET /erp/cuenta-por-serie-folio (resuelto en
// vivo contra Kore por el frontend justo antes de confirmar, mismo patrón que erp-modal
// usa para CFDIs) -- acá solo se toman los campos relevantes para un alta simple, sin
// cobro parcial (saldoPagado/desglosePorFormaPago/aporteFuente quedan vacíos a propósito,
// ninguno aplica fuera de un flujo de cobro).
async function vincularCxcPorSerieFolio(id, erpCxc, user) {
  const erpId = String(erpCxc?.erpId || '').trim();
  if (!erpId) throw new BadRequestError('erpId inválido o vacío');

  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  if ((mov.erpLinks || []).some(l => l.erpId === erpId)) {
    throw new ConflictError('Esta CxC ya está vinculada a este movimiento.');
  }

  const nuevoLink = {
    erpId,
    saldoActual:      erpCxc.saldoActual != null ? Number(erpCxc.saldoActual) : null,
    saldoPagado:      null,
    saldoPagadoTotal: null,
    folioFiscal:  erpCxc.folioFiscal ? String(erpCxc.folioFiscal).trim().toUpperCase() : null,
    total:        erpCxc.total != null ? Number(erpCxc.total) : null,
    serie:        erpCxc.serie ? String(erpCxc.serie).trim() : null,
    folioExterno: erpCxc.folioExterno ? String(erpCxc.folioExterno).trim() : null,
    tipoPago:     erpCxc.tipoPago ? String(erpCxc.tipoPago).trim().toUpperCase() : null,
    origen:       erpCxc.origen ? String(erpCxc.origen).trim() : null,
    desglosePorFormaPago: [],
    aporteFuente: null,
    saldoErpAportado: null,
    abonosSeleccionadosKore: [],
  };

  mov.erpLinks = [...(mov.erpLinks || []), nuevoLink];
  mov.erpIds   = [...(mov.erpIds   || []), erpId];
  mov.identificadoPor = [
    ...(mov.identificadoPor || []).filter(e => e.userId !== 'erp-auto'),
    { userId: user?._id ?? null, nombre: user?.nombre || user?.email || null, fechaId: new Date(), erpId },
  ];
  mov.historialVinculacion = [...(mov.historialVinculacion || []), {
    at: new Date(), accion: 'vinculado', erpId, origen: 'manual',
    userId: user?._id ?? null, userNombre: user?.nombre || user?.email || null, snapshot: nuevoLink,
  }];

  const { saldoErp, uuidXML, status } = aplicarLogicaErp(mov);
  mov.saldoErp = saldoErp;
  mov.uuidXML  = uuidXML;
  mov.status   = status;
  const primeraId = resolvePrimeraIdentificacion(
    mov.status,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );
  mov.primeraIdentificacionAt  = primeraId.primeraIdentificacionAt;
  mov.primeraIdentificacionPor = primeraId.primeraIdentificacionPor;

  await mov.save();

  const updated = {
    _id: mov._id, banco: mov.banco, erpIds: mov.erpIds, erpLinks: mov.erpLinks,
    historialVinculacion: mov.historialVinculacion,
    saldoErp: mov.saldoErp, uuidXML: mov.uuidXML, status: mov.status, identificadoPor: mov.identificadoPor,
  };
  emitToBanco(mov.banco, 'bank:movement:updated', updated);

  return updated;
}

// opts.session (multi-bank-movement, D5 — sdd/collection-request-multi-bank-movement):
// cuando el caller (identificar(), N x setErpIds dentro de conTransaccion) pasa una
// sesión Mongo real, el guardado NO es definitivo hasta que la transacción completa
// haga commit — por eso el emitToBanco de este write se DIFIERE, el caller es
// responsable de emitirlo él mismo tras el commit. Sin session (todos los demás
// callers de hoy, ej. PUT /movements/:id/erp-ids), el guardado ya es definitivo
// aquí mismo, así que se emite de inmediato — comportamiento sin cambios.
async function setErpIds(id, erpLinks, user, opts = {}) {
  const { session = null, guardSinVinculos = false } = opts;
  if (!Array.isArray(erpLinks)) throw new BadRequestError('erpLinks debe ser un arreglo');

  const cleanLinks = erpLinks
    .map(l => {
      // conciliacion-manual-cxc-tags-identidad (PR2, Phase 4.1/4.2): saldoErpAportado/
      // abonosSeleccionadosKore llegan client-supplied desde el modal "Vincular CxC" (preview
      // GET /erp/cxc-abonos + confirmación del usuario, ver design.md "Trust of amounts") —
      // SOLO se aceptan cuando aporteFuente es exactamente 'kore-tag' (sugerencia por tag
      // confirmada/editada) o 'seleccion-manual' (selección a mano sin match confiable).
      // Ningún otro caller existente (cobro-panel, Solicitudes de Cobro, Netpay,
      // transferencias de caja) manda aporteFuente — para ellos esto es un no-op exacto
      // (aporteFuente/saldoErpAportado quedan null, abonosSeleccionadosKore vacío), igual que
      // antes de este cambio.
      const aporteFuenteValido = l.aporteFuente === 'kore-tag' || l.aporteFuente === 'seleccion-manual';
      const saldoErpAportadoNum = Number(l.saldoErpAportado);
      return {
        erpId:            String(l.erpId || '').trim(),
        saldoActual:      l.saldoActual != null ? Number(l.saldoActual) : null,
        saldoPagado:      l.saldoPagado != null ? Number(l.saldoPagado) : null,
        saldoPagadoTotal: l.saldoPagadoTotal != null ? Number(l.saldoPagadoTotal) : null,
        folioFiscal:  l.folioFiscal ? String(l.folioFiscal).trim().toUpperCase() : null,
        total:        l.total != null ? Number(l.total) : null,
        serie:        l.serie ? String(l.serie).trim() : null,
        folioExterno: l.folioExterno ? String(l.folioExterno).trim() : null,
        tipoPago:     l.tipoPago ? String(l.tipoPago).trim().toUpperCase() : null,
        origen:       l.origen ? String(l.origen).trim() : null,
        // Bitácora de auditoría por forma de pago — ver BankMovement.model.js. Se acepta
        // tal cual la manda el frontend (ya viene acumulada: lo que traía + lo nuevo de
        // este cobro), solo se sanea el tipo de cada entrada.
        desglosePorFormaPago: Array.isArray(l.desglosePorFormaPago)
          ? l.desglosePorFormaPago.map(d => ({
              formaPagoId:          d?.formaPagoId ? String(d.formaPagoId).trim() : null,
              formaPagoDescripcion: d?.formaPagoDescripcion ? String(d.formaPagoDescripcion).trim() : null,
              monto:                Number(d?.monto) || 0,
              fecha:                d?.fecha ? new Date(d.fecha) : new Date(),
            }))
          : [],
        aporteFuente: aporteFuenteValido ? l.aporteFuente : null,
        saldoErpAportado: (aporteFuenteValido && Number.isFinite(saldoErpAportadoNum) && saldoErpAportadoNum >= 0)
          ? saldoErpAportadoNum
          : null,
        abonosSeleccionadosKore: (aporteFuenteValido && Array.isArray(l.abonosSeleccionadosKore))
          ? l.abonosSeleccionadosKore.map(k => String(k))
          : [],
      };
    })
    .filter(l => l.erpId);

  // Hueco de seguridad cerrado 2026-11-30 (encontrado en revisión del permiso nuevo
  // banks:erp:solo-pendientes): el frontend oculta el selector manual de abonos sin este
  // permiso, pero este endpoint aceptaba igual aporteFuente:'seleccion-manual' (y el
  // saldoErpAportado/abonosSeleccionadosKore que vienen con eso) de cualquiera con
  // banks:erp:link/banks:cobro — bastaba mandar el PUT a mano para fabricar el saldo
  // aportado de una CxC. 'kore-tag' (la sugerencia automática) NO requiere este permiso,
  // sigue disponible para cualquiera con banks:erp:link/banks:cobro, igual que antes.
  if (cleanLinks.some(l => l.aporteFuente === 'seleccion-manual')) {
    const puedeSeleccionManual = await rbacStore.hasPermission(
      user?.role, PERMISSIONS.BANKS_ERP_SOLO_PENDIENTES, user?.extraPermissions,
    );
    if (!puedeSeleccionManual) {
      throw new ForbiddenError('No tienes permiso para usar la selección manual de abonos.');
    }
  }

  // opts.guardSinVinculos (netpay-matching-v2, design.md "Concurrent link guard"): usado
  // SOLO por la evaluación automática de Netpay (netpay-evaluacion.service.js) — dos
  // evaluaciones concurrentes pueden leer el MISMO BankMovement sin erpLinks ("candidato
  // libre") antes de que cualquiera escriba; un check-then-write (leer, comprobar
  // longitud, recién después llamar setErpIds) deja esa ventana abierta. Este modo cierra
  // la ventana con UN solo findOneAndUpdate atómico cuya condición YA exige erpLinks
  // vacío y cuya propia actualización escribe el arreglo final: si dos llamadas
  // concurrentes reclaman el mismo movimiento, Mongo deja pasar UNA sola (la segunda ya
  // no matchea `erpLinks:{$size:0}`, porque la primera ya lo modificó). Ningún otro
  // caller existente pasa este flag — el find-then-save de siempre sigue exactamente
  // igual para todos los demás (transferencias-caja, collection-requests, cobro manual,
  // etc.), cero cambio de comportamiento fuera de este opt-in.
  let mov;
  if (guardSinVinculos) {
    const claimQuery = BankMovement.findOneAndUpdate(
      { _id: id, erpLinks: { $size: 0 } },
      { $set: { erpLinks: cleanLinks, erpIds: cleanLinks.map(l => l.erpId) } },
      { new: true },
    );
    mov = await (session ? claimQuery.session(session) : claimQuery);
    if (!mov) {
      throw new ConflictError(`El movimiento ${id} ya fue vinculado por otro proceso concurrente.`);
    }
  } else {
    const movQuery = BankMovement.findById(id);
    mov = await (session ? movQuery.session(session) : movQuery);
    if (!mov) throw new NotFoundError('Movimiento');
  }

  // Bug real 2026-07-30 (mismo hallazgo que el PATCH .../erp-ids de arriba): este endpoint
  // REEMPLAZA el arreglo completo de erpLinks, así que un solo PUT puede representar un alta
  // (vincular), una baja (desvincular vía el chip "✕" del modal ERP — ver
  // erp-modal.component.ts, ese botón solo edita en memoria, el PUT es la persistencia real),
  // o ambas a la vez. La ruta ya NO trae permit() propio — el alta y la baja se resuelven
  // acá porque solo aquí se conoce el estado ANTERIOR (mov.erpIds) para comparar contra el
  // arreglo entrante y saber qué representa este PUT en concreto.
  // guardSinVinculos ya reescribió mov.erpIds/erpLinks atómicamente arriba (mov acá es el
  // documento POST-escritura, con `new:true`) — el "antes" real para el diff de
  // auditoría/permisos NO puede leerse de mov (ya está actualizado); lo sabemos igual sin
  // leer nada más: la propia condición del findOneAndUpdate (`erpLinks:{$size:0}`) ya
  // probó que estaba vacío antes de que esta llamada lo reclamara.
  const erpIdsAntes = guardSinVinculos ? [] : (mov.erpIds ?? []);
  const erpIdsNuevos = cleanLinks.map(l => l.erpId);
  const seAgregaAlgo = erpIdsNuevos.some(eid => !erpIdsAntes.includes(eid));
  const seQuitaAlgo = erpIdsAntes.some(eid => !erpIdsNuevos.includes(eid));

  const idPorSet = mov.identificadoPor ?? [];
  const puedeDesvincularCualquiera = user?.role === 'admin' ||
    await rbacStore.hasPermission(user?.role, 'banks:erp:unlink', user?.extraPermissions);

  // Decisión 2026-08-05: quien tiene 'banks:erp:unlink' puede desvincular CUALQUIER CxC,
  // sin importar quién identificó el movimiento — mismo comportamiento que ya tenía admin.
  // El candado de "propio usuario" sigue aplicando si el PUT también agrega una CxC nueva
  // (seAgregaAlgo) o si quien lo pide no tiene ese permiso — vincular a un movimiento ajeno
  // no cambió, sigue fuera de alcance de este permiso.
  if (
    user?.role !== 'admin' &&
    mov.status === 'identificado' &&
    idPorSet.length > 0 &&
    !idPorSet.some(e => e.userId === user?._id) &&
    (seAgregaAlgo || !puedeDesvincularCualquiera)
  ) {
    throw new ConflictError('Movimiento bloqueado: fue identificado por otro usuario');
  }

  // Bug real 2026-07-31 (reproducido en vivo por el usuario con un cobranza real: POST
  // /cobros/operacion → 200 en Kore, PUT .../erp-ids → 403 inmediatamente después): el botón
  // "Aplicar Cobro" del modal ERP se muestra con SOLO 'banks:cobro'
  // (erp-modal.component.html:266, independiente de 'banks:erp:link') — la UI asume que poder
  // aplicar un cobro alcanza para persistir su resultado. El backend exigía 'banks:erp:link'
  // sin excepción para CUALQUIER alta, así que cobranza podía aplicar el cobro en Kore
  // (aplicarCobroOperacion(Multiple) no exige este permiso) pero el POST siguiente
  // (confirmErp() → este mismo endpoint) siempre devolvía 403 — 100% reproducible, no depende
  // de red ni de Kore. 'banks:cobro' ahora también habilita el alta, igual que ya prometía la
  // UI.
  if (seAgregaAlgo) {
    const puedeVincular =
      (await rbacStore.hasPermission(user?.role, 'banks:erp:link', user?.extraPermissions)) ||
      (await rbacStore.hasPermission(user?.role, 'banks:cobro', user?.extraPermissions));
    if (!puedeVincular) {
      throw new ForbiddenError('No tienes permiso para vincular una CxC a este movimiento.');
    }
  }
  if (seQuitaAlgo && !puedeDesvincularCualquiera) {
    throw new ForbiddenError('No tienes permiso para desvincular una CxC ya asociada a este movimiento.');
  }

  // 2026-09-01 (pedido explícito del usuario): snapshot de erpLinks ANTES de
  // reemplazarlo — este PUT sobrescribe el arreglo completo (ver comentario arriba,
  // "REEMPLAZA el arreglo completo"), así que sin esto no hay forma de saber qué
  // traía cada CxC dada de baja.
  const erpLinksAntes = guardSinVinculos ? [] : (mov.erpLinks || []);

  mov.erpLinks = cleanLinks;
  mov.erpIds   = cleanLinks.map(l => l.erpId);

  // Actualizar identificadoPor: añadir entradas para CxCs nuevas, quitar las eliminadas.
  // También eliminar entradas de 'erp-auto' (sin erpId): cuando un humano toma posesión
  // manual de los links, el motor ya no es dueño del registro — si quedara la entrada de
  // erp-auto, el Revertir ERP podría borrar los links del humano.
  const prevIds       = new Set((mov.identificadoPor || []).map(e => e.erpId));
  const newIds        = new Set(cleanLinks.map(l => l.erpId));
  const displayName   = user?.nombre || user?.email || null;
  const addedErpIds   = cleanLinks.filter(l => !prevIds.has(l.erpId)).map(l => l.erpId);
  const removedErpIds = [...prevIds].filter(id => !newIds.has(id));

  let updatedIdPor = (mov.identificadoPor || [])
    .filter(e => e.userId !== 'erp-auto')          // ← ceder ownership al humano
    .filter(e => !removedErpIds.includes(e.erpId));
  for (const erpId of addedErpIds) {
    updatedIdPor.push({ userId: user?._id ?? null, nombre: displayName, fechaId: new Date(), erpId });
  }
  mov.identificadoPor = updatedIdPor;

  // 2026-09-01 (pedido explícito del usuario) — mismo historial que updateErpIds():
  // 'vinculado' por cada alta (snapshot = el link nuevo, ya en cleanLinks), 'desvinculado'
  // por cada baja (snapshot = como estaba en erpLinksAntes). addedErpIds/removedErpIds ya
  // estaban calculados arriba para identificadoPor — se reusan tal cual.
  const nuevasEntradasHistorial = [
    ...addedErpIds.map(erpId => ({
      at: new Date(), accion: 'vinculado', erpId, origen: 'manual',
      userId: user?._id ?? null, userNombre: displayName, snapshot: cleanLinks.find(l => l.erpId === erpId) ?? null,
    })),
    ...removedErpIds.map(erpId => ({
      at: new Date(), accion: 'desvinculado', erpId, origen: 'manual',
      userId: user?._id ?? null, userNombre: displayName, snapshot: erpLinksAntes.find(l => l.erpId === erpId) ?? null,
    })),
  ];
  if (nuevasEntradasHistorial.length > 0) {
    mov.historialVinculacion = [...(mov.historialVinculacion || []), ...nuevasEntradasHistorial];
  }

  const { saldoErp, uuidXML, status } = aplicarLogicaErp(mov);
  mov.saldoErp = saldoErp;
  mov.uuidXML  = uuidXML;
  mov.status   = status;
  const primeraId = resolvePrimeraIdentificacion(
    mov.status,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );
  mov.primeraIdentificacionAt  = primeraId.primeraIdentificacionAt;
  mov.primeraIdentificacionPor = primeraId.primeraIdentificacionPor;

  // 2026-09-02 (pedido explícito del usuario): mismo criterio que updateErpIds() —
  // si el caller externo ya trae su propia session (identificar(), N x setErpIds
  // dentro de conTransaccion), se usa esa tal cual, sin tocar su transacción (ni
  // commit ni abort le pertenecen a este código). Sin session externa Y sin ninguna
  // baja real (removedErpIds vacío) el guardado sigue exactamente igual que antes
  // (mov.save(undefined), sin transacción de más — nada que revertir). Solo cuando
  // hay una baja real Y nadie trajo session, este código abre su propia transacción
  // para que guardar el movimiento y correr los hooks de desvinculación (ej. revertir
  // una CajaTransferencia) sea atómico.
  if (session) {
    await mov.save({ session });
    for (const erpId of removedErpIds) {
      // eslint-disable-next-line no-await-in-loop
      await _ejecutarHooksDesvinculacion(erpId, mov._id, session, user);
    }
  } else if (removedErpIds.length > 0) {
    await _guardarConHooksDeDesvinculacion(mov, removedErpIds, user);
  } else {
    await mov.save(undefined);
  }

  // Resuelve sola cualquier línea de póliza que seguía en cuenta puente para
  // los CFDIs que este movimiento acaba de identificar — no bloquea la
  // respuesta ni el guardado de erpLinks si falla (efecto secundario, no
  // crítico para la conciliación bancaria en sí).
  const uuidsRecienLigados = cleanLinks.map(l => l.folioFiscal).filter(Boolean);
  if (uuidsRecienLigados.length > 0) {
    // require perezoso (no al tope del archivo): poliza.service.js requiere a su vez
    // traspasos-internos.service.js, que requiere ESTE archivo (TODOS_MOTORES_HISTORICO)
    // — un require de nivel de módulo acá crea un ciclo bank→poliza→traspasos-internos→bank
    // que, según el orden de carga al arrancar, deja TODOS_MOTORES_HISTORICO en `undefined`
    // (serializado como `null` en Mongo) y rompe revertirTraspasosInternos con
    // "$in requires an array as a second argument, found: null" al cancelar una póliza T.
    require('../polizas/poliza.service').resolverCuentasPorCfdisIdentificados(uuidsRecienLigados, mov.banco)
      .catch(err => logger.warn(`[BankService] resolverCuentasPorCfdisIdentificados falló: ${err.message}`));
  }

  const updated = {
    _id: mov._id, banco: mov.banco, erpIds: mov.erpIds, erpLinks: mov.erpLinks,
    historialVinculacion: mov.historialVinculacion,
    saldoErp: mov.saldoErp, uuidXML: mov.uuidXML, status: mov.status,
    identificadoPor: mov.identificadoPor,
  };
  if (!session) {
    emitToBanco(mov.banco, 'bank:movement:updated', updated);
  }

  return updated;
}

// ── Fichas de efectivo (arquitectura-erp-modal-fichas-efectivo, 2026-12-17) ──────────────
// Mismo rol que updateErpIds/setErpIds (arriba), pero para Fichas de efectivo
// (reportes-por-facturar, feature de Daniel) en vez de CxC. CxC y fichas COEXISTEN y suman
// al mismo saldoErp (decisión explícita del usuario) — por eso ambos pares de funciones
// conviven en el mismo archivo y comparten aplicarLogicaErp/resolvePrimeraIdentificacion/
// historialVinculacion/identificadoPor.
//
// Diferencia deliberada con setErpIds: acá el snapshot (folio/sucursal/importe) se resuelve
// SIEMPRE consultando nuestra propia colección FichaEfectivo — nunca se confía en lo que
// mande el cliente. CxC es distinto (setErpIds confía en saldos que ya vinieron de un
// preview en vivo contra Kore) porque Kore es una fuente externa sin acceso directo a BD
// desde el cliente; FichaEfectivo sí es nuestra, así que no hay razón para no releerla.

// arquitectura-erp-modal-fichas-efectivo (2026-12-17): fichaEfectivoEstado es un eje
// SEPARADO de `status` (mismo criterio que conciliacionReal) — indica que las Fichas de
// efectivo vinculadas, POR SÍ SOLAS, ya cuadran con el depósito. Deliberadamente no se toca
// aplicarLogicaErp() ni sus otros call-sites: esto vive solo acá, en las 2 funciones que
// tocan fichaEfectivoLinks. vinculadoEn es "primera vez que cuadró" (no se pisa en corridas
// posteriores que sigan cuadrando), mismo espíritu que primeraIdentificacionAt.
function _aplicarFichaEfectivoEstado(mov) {
  const saldoFichas = (mov.fichaEfectivoLinks || []).reduce((s, l) => s + (l.importe ?? 0), 0);
  const bankAmount  = Math.abs(mov.deposito ?? mov.retiro ?? 0);
  const vinculado = (mov.fichaEfectivoLinks || []).length > 0 && saldoFichas >= bankAmount - ERP_TOLERANCE;

  if (vinculado) {
    if (mov.fichaEfectivoEstado?.estado !== 'vinculado') {
      mov.fichaEfectivoEstado = { estado: 'vinculado', vinculadoEn: new Date() };
    }
    // ya era 'vinculado': se deja vinculadoEn existente intacto.
  } else {
    mov.fichaEfectivoEstado = null;
  }
}

async function updateFichaEfectivoIds(id, action, fichaEfectivoId, user) {
  if (action !== 'remove') throw new BadRequestError('Solo se acepta action "remove"');
  if (!fichaEfectivoId || typeof fichaEfectivoId !== 'string' || !fichaEfectivoId.trim()) {
    throw new BadRequestError('fichaEfectivoId inválido o vacío');
  }
  const cleanId = fichaEfectivoId.trim();
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  const linkRemovido = (mov.fichaEfectivoLinks || []).find(l => String(l.fichaEfectivoId) === cleanId);

  mov.fichaEfectivoIds   = (mov.fichaEfectivoIds   || []).filter(x => String(x) !== cleanId);
  mov.fichaEfectivoLinks = (mov.fichaEfectivoLinks || []).filter(l => String(l.fichaEfectivoId) !== cleanId);
  if (linkRemovido) {
    mov.historialVinculacion = [...(mov.historialVinculacion || []), {
      at: new Date(), accion: 'desvinculado', fichaEfectivoId: cleanId, origen: 'ficha-efectivo-manual',
      userId: user?._id ?? null, userNombre: user?.nombre ?? null, snapshot: linkRemovido,
    }];
  }
  // Mismo criterio que updateErpIds: si ya no queda NINGÚN vínculo (ni CxC ni ficha), limpiar
  // identificadoPor por completo; si no, solo quitar las entradas de esta ficha puntual.
  if (mov.fichaEfectivoIds.length === 0 && (mov.erpIds || []).length === 0) {
    mov.identificadoPor = [];
  } else {
    mov.identificadoPor = (mov.identificadoPor || []).filter(e => String(e.fichaEfectivoId ?? '') !== cleanId);
  }

  const { saldoErp, uuidXML, status } = aplicarLogicaErp(mov);
  mov.saldoErp = saldoErp;
  mov.uuidXML  = uuidXML;
  mov.status   = status;
  _aplicarFichaEfectivoEstado(mov);
  const primeraId = resolvePrimeraIdentificacion(
    mov.status,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );
  mov.primeraIdentificacionAt  = primeraId.primeraIdentificacionAt;
  mov.primeraIdentificacionPor = primeraId.primeraIdentificacionPor;

  await mov.save();

  const updated = {
    _id: mov._id, banco: mov.banco, fichaEfectivoIds: mov.fichaEfectivoIds, fichaEfectivoLinks: mov.fichaEfectivoLinks,
    historialVinculacion: mov.historialVinculacion,
    saldoErp: mov.saldoErp, uuidXML: mov.uuidXML, status: mov.status, identificadoPor: mov.identificadoPor,
    fichaEfectivoEstado: mov.fichaEfectivoEstado,
    vinculoRemovido: Boolean(linkRemovido),
  };
  emitToBanco(mov.banco, 'bank:movement:updated', updated);
  return updated;
}

// opts.session: mismo propósito que en setErpIds (multi-bank-movement) — si el caller trae
// una transacción Mongo real, el guardado se difiere al commit del caller y el emit también.
async function setFichaEfectivoIds(id, fichaEfectivoIds, user, opts = {}) {
  const { session = null } = opts;
  if (!Array.isArray(fichaEfectivoIds)) throw new BadRequestError('fichaEfectivoIds debe ser un arreglo');
  const nuevosIds = fichaEfectivoIds.map(x => String(x || '').trim()).filter(Boolean);

  const movQuery = BankMovement.findById(id);
  const mov = await (session ? movQuery.session(session) : movQuery);
  if (!mov) throw new NotFoundError('Movimiento');

  const antesIds = (mov.fichaEfectivoIds || []).map(String);
  const seAgregaAlgo = nuevosIds.some(fid => !antesIds.includes(fid));
  const seQuitaAlgo  = antesIds.some(fid => !nuevosIds.includes(fid));

  // Mismo candado de "bloqueado por otro usuario" que setErpIds, generalizado a
  // identificadoPor sin importar si las entradas son de CxC o de ficha.
  const idPorSet = mov.identificadoPor ?? [];
  const puedeDesvincularCualquiera = user?.role === 'admin' ||
    await rbacStore.hasPermission(user?.role, 'banks:erp:unlink', user?.extraPermissions);
  if (
    user?.role !== 'admin' &&
    mov.status === 'identificado' &&
    idPorSet.length > 0 &&
    !idPorSet.some(e => e.userId === user?._id) &&
    (seAgregaAlgo || !puedeDesvincularCualquiera)
  ) {
    throw new ConflictError('Movimiento bloqueado: fue identificado por otro usuario');
  }
  if (seAgregaAlgo) {
    const puedeVincular =
      (await rbacStore.hasPermission(user?.role, 'banks:erp:link', user?.extraPermissions)) ||
      (await rbacStore.hasPermission(user?.role, 'banks:cobro', user?.extraPermissions));
    if (!puedeVincular) {
      throw new ForbiddenError('No tienes permiso para vincular una Ficha de efectivo a este movimiento.');
    }
  }

  // Resolver el snapshot de las fichas NUEVAS desde la DB — solo vigentes. Una ficha ya
  // cancelada DESPUÉS de haber sido vinculada no se desvincula sola acá (eso requeriría un
  // hook propio, análogo a los de transferencia-caja); solo se bloquea agregar una cancelada.
  const fichasNuevasIds = nuevosIds.filter(fid => !antesIds.includes(fid));
  let fichasDoc = [];
  if (fichasNuevasIds.length > 0) {
    fichasDoc = await FichaEfectivo.find({ _id: { $in: fichasNuevasIds }, estado: 'vigente' })
      .select('folio anio sucursal centroCostoId totales.totalEntregar')
      .lean();
    const encontradasIds = new Set(fichasDoc.map(f => String(f._id)));
    const faltantes = fichasNuevasIds.filter(fid => !encontradasIds.has(fid));
    if (faltantes.length > 0) {
      throw new BadRequestError(`Ficha(s) de efectivo no encontrada(s) o no vigente(s): ${faltantes.join(', ')}`);
    }
  }

  const linksConservados = (mov.fichaEfectivoLinks || []).filter(l => nuevosIds.includes(String(l.fichaEfectivoId)));
  const linksNuevos = fichasDoc.map(f => ({
    fichaEfectivoId: f._id, folio: f.folio, anio: f.anio,
    sucursal: f.sucursal, centroCostoId: f.centroCostoId, importe: f.totales?.totalEntregar ?? null,
  }));
  const fichaEfectivoLinksFinal = [...linksConservados, ...linksNuevos];

  const historial = [...(mov.historialVinculacion || [])];
  for (const fid of nuevosIds) {
    if (!antesIds.includes(fid)) {
      const link = fichaEfectivoLinksFinal.find(l => String(l.fichaEfectivoId) === fid);
      historial.push({
        at: new Date(), accion: 'vinculado', fichaEfectivoId: fid, origen: 'ficha-efectivo-manual',
        userId: user?._id ?? null, userNombre: user?.nombre ?? null, snapshot: link ?? null,
      });
    }
  }
  const removidasIds = antesIds.filter(fid => !nuevosIds.includes(fid));
  for (const fid of removidasIds) {
    const linkRemovido = (mov.fichaEfectivoLinks || []).find(l => String(l.fichaEfectivoId) === fid);
    historial.push({
      at: new Date(), accion: 'desvinculado', fichaEfectivoId: fid, origen: 'ficha-efectivo-manual',
      userId: user?._id ?? null, userNombre: user?.nombre ?? null, snapshot: linkRemovido ?? null,
    });
  }

  mov.fichaEfectivoIds   = nuevosIds;
  mov.fichaEfectivoLinks = fichaEfectivoLinksFinal;
  mov.historialVinculacion = historial;

  if (nuevosIds.length === 0 && (mov.erpIds || []).length === 0) {
    mov.identificadoPor = [];
  } else {
    mov.identificadoPor = (mov.identificadoPor || []).filter(e => !e.fichaEfectivoId || nuevosIds.includes(String(e.fichaEfectivoId)));
    for (const fid of fichasNuevasIds) {
      mov.identificadoPor.push({
        userId: user?._id ?? null, nombre: user?.nombre ?? null, fechaId: new Date(),
        fichaEfectivoId: fid, source: null, runId: null,
      });
    }
  }

  const { saldoErp, uuidXML, status } = aplicarLogicaErp(mov);
  mov.saldoErp = saldoErp;
  mov.uuidXML  = uuidXML;
  mov.status   = status;
  _aplicarFichaEfectivoEstado(mov);
  const primeraId = resolvePrimeraIdentificacion(
    mov.status,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );
  mov.primeraIdentificacionAt  = primeraId.primeraIdentificacionAt;
  mov.primeraIdentificacionPor = primeraId.primeraIdentificacionPor;

  await mov.save({ session: session ?? undefined });

  const updated = {
    _id: mov._id, banco: mov.banco, fichaEfectivoIds: mov.fichaEfectivoIds, fichaEfectivoLinks: mov.fichaEfectivoLinks,
    historialVinculacion: mov.historialVinculacion,
    saldoErp: mov.saldoErp, uuidXML: mov.uuidXML, status: mov.status, identificadoPor: mov.identificadoPor,
    fichaEfectivoEstado: mov.fichaEfectivoEstado,
  };
  if (!session) {
    emitToBanco(mov.banco, 'bank:movement:updated', updated);
  }
  return updated;
}

async function getConfig(banco) {
  const cfg = await bankConfigRepo.findByBanco(banco);
  return cfg ?? { banco, cuentaContable: null, numeroCuenta: null };
}

async function saveConfig(banco, data) {
  if (!BANCOS_VALIDOS.includes(banco)) throw new BadRequestError('Banco inválido');
  const fields = {};
  if (data.cuentaContable !== undefined) fields.cuentaContable = data.cuentaContable || null;
  if (data.numeroCuenta   !== undefined) fields.numeroCuenta   = data.numeroCuenta   || null;
  return bankConfigRepo.upsert(banco, fields);
}

async function setSaldoInicial(banco, monto) {
  if (!BANCOS_VALIDOS.includes(banco)) throw new BadRequestError('Banco inválido');
  if (isNaN(monto) || monto < 0) throw new BadRequestError('Monto inválido');
  return bankConfigRepo.setSaldoInicial(banco, monto);
}

async function listIdentificadores(banco) {
  // banco: string opcional con uno o varios bancos separados por coma.
  // Sin banco → consulta en todos los bancos activos.
  const baseMatch = { isActive: true };
  if (banco) {
    const vals = banco.split(',').map(v => v.trim()).filter(Boolean);
    baseMatch.banco = vals.length === 1 ? vals[0] : { $in: vals };
  }

  // Dos fuentes de identificación:
  //   1. Vía CxC/ERP  → array identificadoPor[].userId / .nombre
  //   2. Vía ficha bancaria → campos fichaBy / fichaNombre
  // Ambas se consolidan y deduplicadas por userId antes de devolver.
  const [porErp, porFicha] = await Promise.all([
    BankMovement.aggregate([
      { $match: { ...baseMatch, 'identificadoPor.0': { $exists: true } } },
      { $unwind: '$identificadoPor' },
      { $match: { 'identificadoPor.userId': { $ne: null } } },
      { $group: { _id: '$identificadoPor.userId', nombre: { $first: '$identificadoPor.nombre' } } },
    ]),
    BankMovement.aggregate([
      { $match: { ...baseMatch, fichaBy: { $ne: null } } },
      { $group: { _id: '$fichaBy', nombre: { $first: '$fichaNombre' } } },
    ]),
  ]);

  // Fusionar deduplicando por userId (la primera fuente encontrada gana el nombre)
  const map = new Map();
  for (const d of [...porErp, ...porFicha]) {
    if (d._id && !map.has(d._id)) map.set(d._id, d.nombre);
  }

  return [...map.entries()]
    .map(([userId, nombre]) => ({ userId, nombre: nombre || userId }))
    .sort((a, b) => (a.nombre || '').localeCompare(b.nombre || ''));
}

async function listCategories(banco) {
  // banco: string opcional con uno o varios bancos separados por coma.
  const q = { isActive: true };
  let bancoVals = null;
  if (banco) {
    bancoVals = banco.split(',').map(v => v.trim()).filter(Boolean);
    q.banco = bancoVals.length === 1 ? bancoVals[0] : { $in: bancoVals };
  }
  const [enMovimientos, enReglas] = await Promise.all([
    BankMovement.distinct('categoria', q),
    bankRuleRepo.listNombresCategorizar(bancoVals),
  ]);
  // Unión con las categorías definidas por reglas (bank-rules.service.js), aunque todavía
  // ningún movimiento las tenga asignadas — así el filtro muestra el catálogo completo.
  const values = [...new Set([...enMovimientos, ...enReglas])];
  // Sort: non-null first alphabetically, then null last
  return values.sort((a, b) => {
    if (a === null) return 1;
    if (b === null) return -1;
    return a.localeCompare(b);
  });
}

async function exportMovements(filters) {
  const {
    banco, fechaInicio, fechaFin,
    fechaAplicacionInicio, fechaAplicacionFin,
    fechaImportacionInicio, fechaImportacionFin,
    tipo, search, concepto,
    sortBy = 'fecha', sortDir = 'desc',
    status, categorias, identificadoPor,
    importeMin, importeMax,
    folioFiscal: folioFiscalFilter,
    ficha:       fichaParamFilter,
    columnas, rolActual,
  } = filters;

  // Columnas opcionales activas (default: las 3 más útiles).
  // columnas === '' (string vacío) es DISTINTO de columnas === undefined: el
  // primero significa "el usuario desmarcó todas las columnas a propósito" (0
  // columnas adicionales), el segundo "no se mandó el parámetro" (usar default).
  const colSet = columnas !== undefined
    ? new Set(columnas.split(',').map(v => v.trim()).filter(Boolean))
    : new Set(['saldoErp', 'folioFiscal', 'formaPago']);

  // ── Query ────────────────────────────────────────────────────────────────
  const filter = { isActive: true, oculto: { $ne: true } };
  if (rolActual) filter.ocultoRoles = { $ne: rolActual };

  if (banco) {
    const bancoVals = banco.split(',').map(v => v.trim()).filter(Boolean);
    filter.banco = bancoVals.length === 1 ? bancoVals[0] : { $in: bancoVals };
  }

  if (status) {
    const statusVals = status.split(',').map(v => v.trim()).filter(Boolean);
    if (statusVals.length === 1) filter.status = statusVals[0];
    else if (statusVals.length > 1) filter.status = { $in: statusVals };
  }

  if (identificadoPor) {
    const userIds = identificadoPor.split(',').map(v => v.trim()).filter(Boolean);
    if (userIds.length > 0) {
      const match = userIds.length === 1
        ? { $or: [{ 'identificadoPor.userId': userIds[0] }, { fichaBy: userIds[0] }] }
        : { $or: [{ 'identificadoPor.userId': { $in: userIds } }, { fichaBy: { $in: userIds } }] };
      filter.$and = filter.$and ?? [];
      filter.$and.push(match);
    }
  }

  if (categorias) {
    const vals = categorias.split(',').map(v => v === '__null__' ? null : v);
    filter.categoria = { $in: vals };
  }

  if (tipo) {
    const tipoVals = tipo.split(',').map(v => v.trim()).filter(Boolean);
    if (tipoVals.length === 1) {
      if (tipoVals[0] === 'deposito') filter.deposito = { $gt: 0 };
      if (tipoVals[0] === 'retiro')   filter.retiro   = { $gt: 0 };
    }
  }

  if (concepto) {
    const esc = concepto.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    filter.concepto = new RegExp(esc, 'i');
  }

  if (fechaInicio || fechaFin) {
    filter.fecha = {};
    if (fechaInicio) filter.fecha.$gte = _inicioDiaMx(fechaInicio);
    if (fechaFin)    filter.fecha.$lte = _finDiaMx(fechaFin);
  }

  if (fechaAplicacionInicio || fechaAplicacionFin) {
    const df = {};
    if (fechaAplicacionInicio) df.$gte = _inicioDiaMx(fechaAplicacionInicio);
    if (fechaAplicacionFin)    df.$lte = _finDiaMx(fechaAplicacionFin);
    filter.$and = filter.$and ?? [];
    filter.$and.push({ $or: [
      { fichaAt: df },
      { identificadoPor: { $elemMatch: { fechaId: df } } },
    ]});
  }

  if (fechaImportacionInicio || fechaImportacionFin) {
    filter.createdAt = {};
    if (fechaImportacionInicio) filter.createdAt.$gte = _inicioDiaMx(fechaImportacionInicio);
    if (fechaImportacionFin)    filter.createdAt.$lte = _finDiaMx(fechaImportacionFin);
  }

  if (search) {
    const escaped = search.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const re       = new RegExp(escaped, 'i');
    const orClauses = [
      { concepto: re }, { numeroAutorizacion: re },
      { referenciaNumerica: re }, { folio: re }, { uuidXML: re },
    ];
    const cleanNum = search.replace(/[$,\s]/g, '');
    const num = parseFloat(cleanNum);
    if (!isNaN(num) && num > 0) {
      const decimalPlaces = (cleanNum.split('.')[1] || '').length;
      const tolerance = decimalPlaces === 0 ? 1 : decimalPlaces === 1 ? 0.05 : 0.005;
      const lo = decimalPlaces === 0 ? num : num - tolerance;
      const hi = decimalPlaces === 0 ? num + tolerance : num + tolerance;
      orClauses.push({ deposito: { $gte: lo, $lt: hi } });
      orClauses.push({ retiro:   { $gte: lo, $lt: hi } });
    }
    filter.$or = orClauses;
  }

  // ── Nuevos filtros ───────────────────────────────────────────────────────

  // Rango de importe (aplica sobre deposito o retiro)
  if (importeMin != null || importeMax != null) {
    const min = importeMin != null ? Number(importeMin) : null;
    const max = importeMax != null ? Number(importeMax) : null;
    const rangeFilter = {};
    if (min != null) rangeFilter.$gte = min;
    if (max != null) rangeFilter.$lte = max;
    filter.$and = filter.$and ?? [];
    filter.$and.push({ $or: [{ deposito: rangeFilter }, { retiro: rangeFilter }] });
  }

  // Folio fiscal (con / sin)
  if (folioFiscalFilter === 'con') {
    filter.$and = filter.$and ?? [];
    filter.$and.push({ erpLinks: { $elemMatch: { folioFiscal: { $nin: [null, ''] } } } });
  } else if (folioFiscalFilter === 'sin') {
    filter.$and = filter.$and ?? [];
    filter.$and.push({ $nor: [{ erpLinks: { $elemMatch: { folioFiscal: { $nin: [null, ''] } } } }] });
  }

  // Ficha de conciliación (con / sin)
  if (fichaParamFilter === 'con') {
    filter.ficha = { $nin: [null, ''] };
  } else if (fichaParamFilter === 'sin') {
    filter.$and = filter.$and ?? [];
    filter.$and.push({ $or: [{ ficha: null }, { ficha: { $exists: false } }] });
  }

  // ── Sort + query ─────────────────────────────────────────────────────────
  const SORTABLE  = ['fecha', 'banco', 'deposito', 'retiro', 'saldo', 'saldo-erp', 'diferencia'];
  const rawSortBy = SORTABLE.includes(sortBy) ? sortBy : 'fecha';
  const FIELD_MAP = { 'saldo-erp': 'saldoErp' };
  const sortField = FIELD_MAP[rawSortBy] ?? rawSortBy;
  const sortOrder = sortDir === 'asc' ? 1 : -1;

  let movements;
  if (rawSortBy === 'diferencia') {
    // ERP_DIFERENCIA_AGG_EXPR (erp-cuadre.util.js) — mismo pipeline análogo
    // que el del listado paginado más arriba.
    movements = await BankMovement.aggregate([
      { $match: filter },
      { $addFields: { _diferencia: ERP_DIFERENCIA_AGG_EXPR } },
      { $sort: { _diferencia: sortOrder, _id: 1 } },
    ]);
  } else {
    movements = await BankMovement.find(filter)
      .sort({ [sortField]: sortOrder, _id: 1 })
      .lean();
  }

  // ── Excel ────────────────────────────────────────────────────────────────
  const ExcelJS = require('exceljs');
  const workbook = new ExcelJS.Workbook();
  const sheet = workbook.addWorksheet('Movimientos');

  // Columnas base (siempre presentes)
  const baseCols = [
    { header: 'Fecha',             key: 'fecha',              width: 13 },
    { header: 'Banco',             key: 'banco',              width: 13 },
    { header: 'Aut. NUMO',        key: 'folio',              width: 12 },
    { header: 'Concepto',          key: 'concepto',           width: 48 },
    { header: 'Fecha aplicación',  key: 'fechaAplicacion',    width: 17 },
    { header: 'Depósito',          key: 'deposito',           width: 16 },
    { header: 'Retiro',            key: 'retiro',             width: 16 },
    { header: 'Serie-Folio Venta / Ficha',   key: 'erpIds',   width: 30 },
    { header: 'Saldo ERP',         key: 'saldoErp',           width: 16 },
    { header: 'Diferencia',        key: 'diferencia',         width: 14 },
    { header: 'Estado',            key: 'status',             width: 17 },
    { header: 'Aut. Bancaria',   key: 'numeroAutorizacion', width: 20 },
    { header: 'Categoría',         key: 'categoria',          width: 18 },
    { header: 'Identificado por',  key: 'identificadoPor',    width: 22 },
  ];

  // Columnas opcionales
  const addlColDefs = {
    folioFiscal: { header: 'UUID Venta',  key: 'folioFiscalCol', width: 20 },
    formaPago:   { header: 'Forma de pago', key: 'formaPagoCol',   width: 16 },
    retencion:   { header: 'Retención',     key: 'retencionCol',   width: 12 },
    ficha:       { header: 'N° Ficha',      key: 'fichaCol',       width: 14 },
    regla:       { header: 'Regla aplicada', key: 'reglaCol',      width: 16 },
    fechaImportacion: { header: 'Fecha de importación', key: 'fechaImportacionCol', width: 20 },
  };

  const activeCols = [...baseCols];
  for (const key of ['folioFiscal', 'formaPago', 'retencion', 'ficha', 'regla', 'fechaImportacion']) {
    if (colSet.has(key)) activeCols.push(addlColDefs[key]);
  }
  // 'puntos' activa 2 columnas con un solo checkbox (detalle por CxC + total
  // numérico) — no entra en el loop genérico de arriba porque ese mapea 1
  // key -> 1 columna.
  if (colSet.has('puntos')) {
    activeCols.push(
      { header: 'Puntos usados', key: 'puntosDetalleCol', width: 30 },
      { header: 'Total puntos',  key: 'puntosTotalCol',   width: 14 },
    );
  }
  sheet.columns = activeCols;

  // ── Helpers ──────────────────────────────────────────────────────────────
  const STATUS_LABELS = {
    no_identificado: 'No identificado',
    identificado:    'Identificado',
    otros:           'Otros',
    reclasificado:   'Reclasificado',
  };

  const formatUTCDate = (raw) => {
    if (!raw) return null;
    const d = new Date(raw);
    return `${String(d.getUTCDate()).padStart(2, '0')}/${String(d.getUTCMonth() + 1).padStart(2, '0')}/${d.getUTCFullYear()}`;
  };

  // No existe un helper reusable de fecha+hora en numo-backend/src (verificado
  // por búsqueda). A diferencia de formatUTCDate (fechas "de calendario" sin
  // hora, donde UTC crudo casi nunca se nota), acá SÍ importa la hora real de
  // pared — createdAt es el timestamp exacto de creación en Mongo, y el
  // servidor guarda/opera en UTC. Se convierte a hora de México (mismo
  // criterio ya usado en collection-request-indicadores.service.js#_hoyMxStr,
  // vía Intl/timeZone en vez de un offset fijo -6, para no tener que tocar
  // esto si algún día cambia la política de huso horario) para la columna
  // opcional "Fecha de importación".
  const formatFechaHoraMx = (raw) => {
    if (!raw) return null;
    const d = new Date(raw);
    const partes = new Intl.DateTimeFormat('en-CA', {
      timeZone: 'America/Mexico_City',
      day: '2-digit', month: '2-digit', year: 'numeric',
      hour: '2-digit', minute: '2-digit', hour12: false,
    }).formatToParts(d).reduce((acc, p) => (acc[p.type] = p.value, acc), {});
    return `${partes.day}/${partes.month}/${partes.year} ${partes.hour}:${partes.minute}`;
  };

  // ── Filas ────────────────────────────────────────────────────────────────
  for (const m of movements) {
    // erpDiferencia() (erp-cuadre.util.js) — misma fórmula y gate que el
    // frontend; Math.abs() porque la columna de Excel muestra la magnitud,
    // no el signo (a diferencia del sort por diferencia, que sí lo usa).
    const _dif = erpDiferencia(m);
    const diferencia = _dif == null ? null : Math.abs(_dif);

    const fechasAplicacion = [
      ...(m.identificadoPor || []).map(e => e.fechaId ? new Date(e.fechaId).getTime() : null),
      m.fichaAt ? new Date(m.fichaAt).getTime() : null,
    ].filter(Boolean);
    const fechaAplicacion = fechasAplicacion.length
      ? formatUTCDate(new Date(Math.max(...fechasAplicacion)))
      : null;

    const links   = m.erpLinks || [];
    // Bug real 2026-12-17 (reportado por el usuario): la columna "Serie-Folio Venta / Ficha"
    // nunca consideraba fichaEfectivoLinks (vínculo manual de Ficha de efectivo, ver
    // arquitectura-erp-modal-fichas-efectivo) — un movimiento identificado SOLO por ahí (sin
    // ninguna CxC ni m.ficha) salía en blanco. De paso, un erpLink sintético de modo solo ficha
    // (origen 'transferencia-caja'/'ficha-efectivo-transferencia', sin serie/folioExterno) caía
    // al fallback `|| l.erpId` y mostraba el erpId crudo (ej. "FICHA-6b19d4…") en vez de nada —
    // mismo criterio de exclusión que erpIdsReales()/esTransferenciaCaja() en el frontend.
    const ORIGENES_SOLO_FICHA = new Set(['transferencia-caja', 'ficha-efectivo-transferencia']);
    const erpBase = links
      .filter(l => !l.origen || !ORIGENES_SOLO_FICHA.has(l.origen))
      .map(l => (l.serie && l.folioExterno) ? `${l.serie}-${l.folioExterno}` : (l.folioExterno || l.erpId))
      .join(', ');
    const fichaEfectivoBase = (m.fichaEfectivoLinks || [])
      .map(l => `Ficha ${l.folio ?? '—'}/${l.anio ?? '—'}`)
      .join(', ');
    const erpIdsFicha = [erpBase, fichaEfectivoBase, m.ficha ?? null].filter(Boolean).join(' · ') || null;

    const rowData = {
      fecha:              formatUTCDate(m.fecha),
      banco:              m.banco ?? null,
      folio:              m.status === 'identificado' ? (m.folio ?? null) : null,
      concepto:           m.concepto ?? null,
      deposito:           m.deposito ?? null,
      retiro:             m.retiro   ?? null,
      status:             STATUS_LABELS[m.status] ?? m.status,
      categoria:          m.categoria ?? null,
      erpIds:             erpIdsFicha,
      saldoErp:           m.saldoErp ?? null,
      diferencia,
      fechaAplicacion,
      identificadoPor:    [...new Set([
                            ...(m.identificadoPor || []).map(e => e.nombre || e.userId || '?'),
                            ...(m.fichaNombre ? [m.fichaNombre] : m.fichaBy ? [m.fichaBy] : []),
                          ])].join(', ') || null,
      numeroAutorizacion: m.numeroAutorizacion ?? null,
    };

    if (colSet.has('folioFiscal'))
      rowData.folioFiscalCol = links.map(l => l.folioFiscal).filter(Boolean).join(', ') || null;
    if (colSet.has('formaPago'))
      rowData.formaPagoCol   = [...new Set(links.map(l => l.tipoPago).filter(Boolean))].join(', ') || null;
    if (colSet.has('retencion'))
      rowData.retencionCol   = links.length > 0 ? (links.some(l => l.tieneRetencion) ? 'Sí' : 'No') : null;
    if (colSet.has('ficha'))
      rowData.fichaCol       = m.ficha ?? null;
    if (colSet.has('regla'))
      rowData.reglaCol = m.status === 'reclasificado' ? 'Manual' : (m.categoria ? 'Automática' : null);
    if (colSet.has('fechaImportacion'))
      rowData.fechaImportacionCol = formatFechaHoraMx(m.createdAt);
    if (colSet.has('puntos')) {
      const detalles = [];
      let totalPuntos = 0;
      for (const l of links) {
        const montoPuntos = (l.desglosePorFormaPago || [])
          .filter(d => /puntos/i.test(d.formaPagoDescripcion || ''))
          .reduce((sum, d) => sum + (d.monto || 0), 0);
        if (montoPuntos > 0) {
          const folioLabel = (l.serie && l.folioExterno) ? `${l.serie}-${l.folioExterno}` : (l.folioExterno || l.erpId);
          detalles.push(`${folioLabel}: $${montoPuntos.toLocaleString('es-MX', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`);
          totalPuntos += montoPuntos;
        }
      }
      rowData.puntosDetalleCol = detalles.join(', ') || null;
      rowData.puntosTotalCol   = totalPuntos > 0 ? totalPuntos : null;
    }

    sheet.addRow(rowData);
  }

  // ── Estilos ──────────────────────────────────────────────────────────────
  const numColKeys = new Set(['deposito', 'retiro', 'saldoErp', 'diferencia', 'puntosTotalCol']);
  const numFmt     = '#,##0.00';

  const STATUS_COLORS = {
    'Identificado':    { fgColor: { argb: 'FFD1FAE5' }, fontColor: { argb: 'FF065F46' } },
    'No identificado': { fgColor: { argb: 'FFFEF9C3' }, fontColor: { argb: 'FF713F12' } },
    'Otros':           { fgColor: { argb: 'FFF1F5F9' }, fontColor: { argb: 'FF475569' } },
    'Reclasificado':   { fgColor: { argb: 'FFDBEAFE' }, fontColor: { argb: 'FF1E40AF' } },
  };

  const statusColIdx  = activeCols.findIndex(c => c.key === 'status') + 1;
  const depositColIdx = activeCols.findIndex(c => c.key === 'deposito') + 1;
  const retiroColIdx  = activeCols.findIndex(c => c.key === 'retiro') + 1;

  // Header
  const headerRow = sheet.getRow(1);
  headerRow.height = 22;
  headerRow.font   = { bold: true, color: { argb: 'FFE0E7FF' }, size: 10 };
  headerRow.fill   = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF1E1B4B' } };
  headerRow.alignment = { vertical: 'middle', horizontal: 'center' };
  headerRow.eachCell(cell => {
    cell.border = { bottom: { style: 'medium', color: { argb: 'FF4F46E5' } } };
  });

  // Data rows
  const evenFill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFF8FAFF' } };
  sheet.eachRow((row, rowNumber) => {
    if (rowNumber === 1) return;
    const isEven = rowNumber % 2 === 0;

    for (let col = 1; col <= activeCols.length; col++) {
      const cell   = row.getCell(col);
      const colKey = activeCols[col - 1].key;
      const isNum  = numColKeys.has(colKey);

      if (isEven) cell.fill = evenFill;
      cell.alignment = { vertical: 'middle', horizontal: isNum ? 'right' : 'left' };
      if (isNum && cell.value != null) cell.numFmt = numFmt;
    }

    // Estado: coloreado por valor
    if (statusColIdx > 0) {
      const sc    = row.getCell(statusColIdx);
      const style = STATUS_COLORS[sc.value];
      if (style) {
        sc.fill = { type: 'pattern', pattern: 'solid', fgColor: style.fgColor };
        sc.font = { bold: true, color: style.fontColor, size: 9.5 };
      }
    }

    // Depósito → verde, Retiro → rojo
    if (depositColIdx > 0) {
      const c = row.getCell(depositColIdx);
      if (c.value != null) c.font = { bold: true, color: { argb: 'FF15803D' } };
    }
    if (retiroColIdx > 0) {
      const c = row.getCell(retiroColIdx);
      if (c.value != null) c.font = { bold: true, color: { argb: 'FFB91C1C' } };
    }
  });

  // Encabezado congelado
  sheet.views = [{ state: 'frozen', ySplit: 1 }];

  return workbook.xlsx.writeBuffer();
}

async function deleteMovements(ids) {
  if (!Array.isArray(ids) || ids.length === 0) throw new BadRequestError('Se requiere al menos un ID');
  const result = await BankMovement.deleteMany({ _id: { $in: ids } });
  return { deleted: result.deletedCount };
}

/**
 * Bug real reportado por el usuario (2026-10-15): un movimiento con `ficha` registrada
 * (o con erpLinks que cuadran) ya es una identificación real — status='identificado'. El
 * `updateMany` crudo de antes lo pisaba a 'reclasificado' sin mirar el status actual,
 * destruyendo esa identificación sin dejar rastro. Mismo criterio que ya aplica
 * resolveCategoriaEffects() para los cambios de categoría: un 'identificado' YA GUARDADO
 * se preserva SIEMPRE, nunca se recalcula ni se pisa.
 *
 * Deja de ser uno de los 2 caminos "sin rastro" documentados en ultimoCambioStatusAt
 * (BankMovement.model.js) — ahora también empuja a `_changelog`, a pedido explícito del
 * usuario, para poder auditar quién reclasificó cada movimiento.
 */
async function reclasifyMovements(ids, user) {
  if (!Array.isArray(ids) || ids.length === 0) throw new BadRequestError('Se requiere al menos un ID');

  const movs = await BankMovement.find(
    { _id: { $in: ids }, status: { $ne: 'identificado' } },
    '_id status'
  );
  if (movs.length === 0) return { reclasified: 0, omitidos: ids.length };

  const now = new Date();
  const via = user ? `reclasificacion-masiva:${user._id}` : 'reclasificacion-masiva';

  await BankMovement.bulkWrite(movs.map(mov => ({
    updateOne: {
      filter: { _id: mov._id },
      update: {
        $set:  { status: 'reclasificado', ultimoCambioStatusAt: now },
        $push: { _changelog: { at: now, via, campo: 'status', de: mov.status, a: 'reclasificado', importFile: null } },
      },
    },
  })));

  return { reclasified: movs.length, omitidos: ids.length - movs.length };
}

async function bulkUpdateCategoria(ids, categoria, user) {
  if (!Array.isArray(ids) || ids.length === 0) throw new BadRequestError('Se requiere al menos un ID');
  if (categoria !== undefined && categoria !== null && typeof categoria !== 'string') {
    throw new BadRequestError('categoria debe ser string o null');
  }
  const categoriaLimpia = typeof categoria === 'string' ? (categoria.trim() || null) : null;

  const movs = await BankMovement.find({ _id: { $in: ids } });
  const porBanco = new Map();
  for (const mov of movs) {
    if (!porBanco.has(mov.banco)) porBanco.set(mov.banco, []);
    porBanco.get(mov.banco).push(mov);
  }

  let actualizados = 0;
  for (const [banco, movsBanco] of porBanco) {
    for (const mov of movsBanco) {
      const anterior = mov.categoria ?? null;
      if (anterior === categoriaLimpia) continue;

      const { newStatus, ocultoRoles } = await resolveCategoriaEffects(banco, categoriaLimpia, mov);
      const primeraId = resolvePrimeraIdentificacion(
        newStatus,
        { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
        user,
      );

      await BankMovement.updateOne(
        { _id: mov._id },
        {
          $set:  {
            categoria: categoriaLimpia, status: newStatus, ocultoRoles,
            primeraIdentificacionAt:  primeraId.primeraIdentificacionAt,
            primeraIdentificacionPor: primeraId.primeraIdentificacionPor,
          },
          $push: {
            _changelog: {
              at: new Date(), via: user ? `manual-masivo:${user._id}` : 'manual-masivo',
              campo: 'categoria', de: anterior, a: categoriaLimpia, importFile: null,
            },
          },
        }
      );
      emitToBanco(banco, 'bank:movement:updated', { _id: mov._id, banco, categoria: categoriaLimpia, status: newStatus, ocultoRoles });
      actualizados++;
    }
  }

  return { actualizados };
}

// 2026-09-03 (pedido explícito del usuario): setFicha/deleteFicha aplican a CUALQUIER
// movimiento (cualquiera puede tener ficha), pero el evento 'bank:ficha-pendiente:changed'
// solo le interesa a la bandeja de transferencias entre cajas — se emite SOLO cuando el
// movimiento tiene un erpLink origen:'transferencia-caja' (ver
// caja-transferencia-confirm.service.js), para no disparar refrescos irrelevantes en el
// resto de los casos.
function _calificaParaFichaPendiente(mov) {
  return (mov.erpLinks || []).some(l => l.origen === 'transferencia-caja');
}

async function setFicha(id, ficha, user) {
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  // El permiso banks:ficha ya fue validado en la ruta — solo accede quien corresponde.
  // Solo una ficha por movimiento
  if (mov.ficha != null) {
    throw new ConflictError('Este movimiento ya tiene una ficha registrada');
  }

  const fichaLimpia = (ficha ?? '').toString().trim();
  if (!fichaLimpia) throw new BadRequestError('El número de ficha no puede estar vacío');

  mov.ficha       = fichaLimpia;
  mov.fichaBy     = user._id ?? user.auth0Sub ?? null;
  mov.fichaNombre = user.nombre ?? null;
  mov.fichaAt     = new Date();
  mov.status      = 'identificado';

  const primeraId = resolvePrimeraIdentificacion(
    mov.status,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );
  mov.primeraIdentificacionAt  = primeraId.primeraIdentificacionAt;
  mov.primeraIdentificacionPor = primeraId.primeraIdentificacionPor;

  const updated = await mov.save();

  emitToBanco(mov.banco, 'bank:movement:updated', {
    _id:        updated._id,
    status:     updated.status,
    ficha:      updated.ficha,
    fichaBy:    updated.fichaBy,
    fichaNombre: updated.fichaNombre,
    fichaAt:    updated.fichaAt,
  });
  if (_calificaParaFichaPendiente(updated)) {
    emitToAll('bank:ficha-pendiente:changed', { movementId: updated._id });
  }

  return {
    _id:        updated._id,
    status:     updated.status,
    ficha:      updated.ficha,
    fichaBy:    updated.fichaBy,
    fichaNombre: updated.fichaNombre,
    fichaAt:    updated.fichaAt,
  };
}

// Extensión de respaldo cuando el archivo llega sin una en el nombre original
// (ej. una foto de cámara/celular sin extensión) — mismos 4 tipos que acepta
// el multer dedicado de bank.routes.js (uploadFichaImagen).
const FICHA_IMAGEN_MIME_EXT = {
  'image/jpeg':     '.jpg',
  'image/png':      '.png',
  'image/webp':     '.webp',
  'application/pdf': '.pdf',
};

// Quita caracteres inválidos en un nombre de archivo (Windows es el más estricto:
// \ / : * ? " < > |) — folio y banco son datos cargados/elegidos por un humano,
// nunca deberían traerlos, pero un folio escrito a mano no está garantizado.
function _sanitizarNombreArchivo(texto) {
  return String(texto ?? '').replace(/[\\/:*?"<>|]/g, '').trim();
}

/**
 * Nombre con el que la imagen de respaldo se guarda en Drive — CORRECCIÓN
 * 2026-09-04: usa `mov.folio` (el consecutivo interno de NUMO, asignado por
 * Counter al crear/importar el movimiento — único y estable) en vez de
 * `mov.ficha` (texto libre que el contador escribe a mano, puede variar o
 * repetirse). "folio de NUMO + banco al que se depositó", pedido explícito del
 * usuario, para poder rastrear el movimiento buscando esos 2 datos en Drive.
 * Fallback a `mov._id` para movimientos legacy sin folio asignado (índice
 * sparse — no todos lo tienen). NO usa el nombre original del archivo subido
 * (una foto de celular no dice nada por sí sola).
 */
function _nombreArchivoFichaDrive(mov, imagen) {
  const extension = path.extname(imagen.originalname || '') || FICHA_IMAGEN_MIME_EXT[imagen.mimetype] || '';
  const folio = _sanitizarNombreArchivo(mov.folio || String(mov._id));
  const banco = _sanitizarNombreArchivo(mov.banco);
  return `${folio} - ${banco}${extension}`;
}

/**
 * Adjunta la foto/documento de respaldo del depósito a Drive y guarda la
 * referencia (driveFileId + webViewLink) en el movimiento.
 *
 * CORRECCIÓN 2026-09-04 (pedido explícito del usuario): el documento es
 * INDEPENDIENTE de la ficha (folio físico que el contador tipea a mano) — ya
 * no exige que exista una ficha registrada, y ya no restringe por autoría de
 * ficha (no tendría sentido: puede no haber ningún autor todavía). El permiso
 * de ruta `banks:ficha` ya es el único candado necesario.
 *
 * `imagen` es el shape de req.file de multer: { buffer, mimetype, originalname }.
 */
async function adjuntarImagenFicha(id, imagen) {
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  const nombreArchivo = _nombreArchivoFichaDrive(mov, imagen);
  const { driveFileId, driveWebViewLink } = await subirImagenFicha(imagen.buffer, imagen.mimetype, nombreArchivo);

  mov.fichaDriveFileId      = driveFileId;
  mov.fichaDriveWebViewLink = driveWebViewLink;
  mov.fichaDriveMimeType    = imagen.mimetype;
  await mov.save();

  emitToBanco(mov.banco, 'bank:movement:updated', {
    _id:                   mov._id,
    fichaDriveFileId:      mov.fichaDriveFileId,
    fichaDriveWebViewLink: mov.fichaDriveWebViewLink,
    fichaDriveMimeType:    mov.fichaDriveMimeType,
  });

  return {
    _id:                   mov._id,
    fichaDriveFileId:      mov.fichaDriveFileId,
    fichaDriveWebViewLink: mov.fichaDriveWebViewLink,
    fichaDriveMimeType:    mov.fichaDriveMimeType,
  };
}

/**
 * Descarga el binario de la imagen/PDF de respaldo de una ficha — proxy
 * autenticado para el visor del modal ERP (nunca se expone un link público de
 * Drive). Mismo patrón que collection-request.service.js#getComprobante().
 */
async function obtenerImagenFicha(id) {
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');
  if (!mov.fichaDriveFileId) throw new NotFoundError('Este movimiento no tiene ninguna imagen de ficha adjunta');

  const buffer = await descargarImagenFicha(mov.fichaDriveFileId);
  return { data: buffer, mimetype: mov.fichaDriveMimeType };
}

async function deleteFicha(id, user) {
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  if (!mov.ficha) throw new BadRequestError('Este movimiento no tiene ficha registrada');

  // Admin puede borrar cualquier ficha; el autor puede borrar la suya; el resto no
  const userId = user._id ?? user.auth0Sub ?? null;
  const esAdmin = user?.role === 'admin';
  const esAutor = mov.fichaBy && userId && mov.fichaBy === userId;

  if (!esAdmin && !esAutor) {
    throw new ForbiddenError('Solo el usuario que registró la ficha o un administrador puede eliminarla');
  }

  // CORRECCIÓN 2026-09-04 (pedido explícito del usuario): el documento adjunto
  // ya NO se toca acá. Antes se borraba junto con la ficha porque el nombre en
  // Drive dependía de `ficha` (texto variable/no confiable); ahora el nombre
  // usa `mov.folio` (consecutivo estable de NUMO) y el documento vive
  // independiente del folio físico — borrar/corregir la ficha no debe hacer
  // desaparecer un comprobante ya adjuntado.
  mov.ficha       = null;
  mov.fichaBy     = null;
  mov.fichaNombre = null;
  mov.fichaAt     = null;

  // Recalcular status sin la ficha
  const { saldoErp, uuidXML, status } = aplicarLogicaErp(mov);
  mov.saldoErp = saldoErp;
  mov.uuidXML  = uuidXML;
  mov.status   = status;

  // Normalmente no-op: el status suele volver a 'no_identificado' al quitar la ficha, así
  // que resolvePrimeraIdentificacion no encuentra un nuevo 'identificado' que setear. Se
  // llama igual para respetar la regla de inmutabilidad (si ya había valor, se conserva).
  const primeraId = resolvePrimeraIdentificacion(
    mov.status,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );
  mov.primeraIdentificacionAt  = primeraId.primeraIdentificacionAt;
  mov.primeraIdentificacionPor = primeraId.primeraIdentificacionPor;

  const updated = await mov.save();

  emitToBanco(mov.banco, 'bank:movement:updated', {
    _id:         updated._id,
    status:      updated.status,
    saldoErp:    updated.saldoErp,
    uuidXML:     updated.uuidXML,
    ficha:       null,
    fichaBy:     null,
    fichaNombre: null,
    fichaAt:     null,
  });
  if (_calificaParaFichaPendiente(updated)) {
    emitToAll('bank:ficha-pendiente:changed', { movementId: updated._id });
  }

  return {
    _id:         updated._id,
    status:      updated.status,
    ficha:       null,
    fichaBy:     null,
    fichaNombre: null,
    fichaAt:     null,
  };
}

/**
 * Justificación manual (pedido explícito del usuario, 2026-12-22): nota de auditoría para
 * un RETIRO que Fase A ya clasifica como 'conciliado' automáticamente (ver
 * conciliacion-matching.pure.js, `cand.retiro > 0` nunca mira erpLinks/ficha) pero que no
 * tiene ninguna CxC ni ficha que lo respalde en el ERP — deja constancia de contra qué se
 * identificó al revisarlo contra los registros físicos. A propósito NO toca `status` ni
 * `saldoErp`: es aditiva, nunca cambia la clasificación de Fase A/C.
 *
 * Acotada a retiros sin ningún vínculo (mismo criterio que la UI de Conciliación Manual
 * usa para mostrar "Sin CxC vinculadas"): si el movimiento ya tiene erpLinks/ficha/
 * fichaEfectivoLinks, ya existe el flujo normal (erp-modal) para eso, esto no aplica.
 */
async function setJustificacionManual(id, nota, user) {
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  if (!(mov.retiro > 0)) {
    throw new BadRequestError('La justificación manual solo aplica a retiros');
  }
  if ((mov.erpLinks || []).length || mov.ficha || (mov.fichaEfectivoLinks || []).length) {
    throw new BadRequestError('Este movimiento ya tiene una CxC o ficha vinculada');
  }

  const notaLimpia = (nota ?? '').toString().trim();
  if (!notaLimpia) throw new BadRequestError('La justificación no puede estar vacía');

  mov.justificacionManual       = notaLimpia;
  mov.justificacionManualBy     = user._id ?? user.auth0Sub ?? null;
  mov.justificacionManualNombre = user.nombre ?? null;
  mov.justificacionManualAt     = new Date();

  const updated = await mov.save();

  emitToBanco(mov.banco, 'bank:movement:updated', {
    _id:                       updated._id,
    justificacionManual:       updated.justificacionManual,
    justificacionManualBy:     updated.justificacionManualBy,
    justificacionManualNombre: updated.justificacionManualNombre,
    justificacionManualAt:     updated.justificacionManualAt,
  });

  return {
    _id:                       updated._id,
    justificacionManual:       updated.justificacionManual,
    justificacionManualBy:     updated.justificacionManualBy,
    justificacionManualNombre: updated.justificacionManualNombre,
    justificacionManualAt:     updated.justificacionManualAt,
  };
}

/**
 * Ajuste de centavos (diseño acordado 2026-12-24, Engram #977; retomado
 * 2026-12-29) -- marca un movimiento como ya cubierto por la póliza de ajuste
 * DIARIA que los contadores generan en CONTPAQ para diferencias por centavos
 * que no requieren CxC/ficha. Deliberadamente separado de generar el Excel
 * (conciliacion-ajuste-centavos.service.js#generarAjusteCentavosExcel): ese
 * genera un BORRADOR, esto confirma que ya se contabilizó -- no se marca
 * `aplicado` automáticamente al exportar, para no dar por resuelto algo que el
 * contador todavía puede descartar. Sin ruta HTTP todavía (fuera de alcance:
 * el formato real del Excel/cuentas contables sigue pendiente del usuario).
 */
async function setAjusteCentavos(id, { folioPoliza, monto }, user) {
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  const folioLimpio = (folioPoliza ?? '').toString().trim();
  if (!folioLimpio) throw new BadRequestError('El folio de la póliza no puede estar vacío');

  const montoNum = Number(monto);
  if (!Number.isFinite(montoNum)) throw new BadRequestError('El monto del ajuste debe ser numérico');

  mov.ajusteCentavos = {
    aplicado:    true,
    folioPoliza: folioLimpio,
    monto:       montoNum,
    usuario: {
      userId: user._id ?? user.auth0Sub ?? null,
      nombre: user.nombre ?? null,
    },
    fecha: new Date(),
  };

  const updated = await mov.save();

  emitToBanco(mov.banco, 'bank:movement:updated', {
    _id:            updated._id,
    ajusteCentavos: updated.ajusteCentavos,
  });

  return { _id: updated._id, ajusteCentavos: updated.ajusteCentavos };
}

async function deleteJustificacionManual(id, user) {
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  if (!mov.justificacionManual) throw new BadRequestError('Este movimiento no tiene justificación manual registrada');

  // Mismo criterio de autoría que deleteFicha(): admin o el propio autor.
  const userId = user._id ?? user.auth0Sub ?? null;
  const esAdmin = user?.role === 'admin';
  const esAutor = mov.justificacionManualBy && userId && mov.justificacionManualBy === userId;
  if (!esAdmin && !esAutor) {
    throw new ForbiddenError('Solo el usuario que la registró o un administrador puede eliminarla');
  }

  mov.justificacionManual       = null;
  mov.justificacionManualBy     = null;
  mov.justificacionManualNombre = null;
  mov.justificacionManualAt     = null;

  const updated = await mov.save();

  emitToBanco(mov.banco, 'bank:movement:updated', {
    _id:                       updated._id,
    justificacionManual:       null,
    justificacionManualBy:     null,
    justificacionManualNombre: null,
    justificacionManualAt:     null,
  });

  return {
    _id:                       updated._id,
    justificacionManual:       null,
    justificacionManualBy:     null,
    justificacionManualNombre: null,
    justificacionManualAt:     null,
  };
}

/**
 * Quita el documento de respaldo del depósito, sin tocar el folio/ficha — para
 * corregir un archivo adjuntado por error sin tener que borrar y volver a
 * registrar la ficha entera (pedido explícito del usuario, 2026-09-04).
 *
 * Sin restricción de autoría (a diferencia de deleteFicha()): el documento es
 * independiente de quién registró la ficha — puede no haber ningún autor
 * todavía si se adjuntó antes de registrarla. El permiso de ruta `banks:ficha`
 * ya es el único candado necesario.
 */
async function quitarImagenFicha(id) {
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  if (!mov.fichaDriveFileId) {
    throw new BadRequestError('Este movimiento no tiene ningún documento adjunto para quitar');
  }

  const fichaDriveFileIdPrevio = mov.fichaDriveFileId;

  mov.fichaDriveFileId      = null;
  mov.fichaDriveWebViewLink = null;
  mov.fichaDriveMimeType    = null;
  const updated = await mov.save();

  emitToBanco(mov.banco, 'bank:movement:updated', {
    _id:                   updated._id,
    fichaDriveFileId:      null,
    fichaDriveWebViewLink: null,
    fichaDriveMimeType:    null,
  });

  // Best-effort, mismo criterio que deleteFicha(): el registro en Mongo ya quedó
  // consistente sin el documento, un fallo de Drive acá no debe bloquear nada.
  eliminarImagenFicha(fichaDriveFileIdPrevio).catch((err) => {
    logger.warn(`[banks] quitarImagenFicha: no se pudo eliminar la imagen de Drive (fileId=${fichaDriveFileIdPrevio}): ${err.message}`);
  });

  return {
    _id:                   updated._id,
    fichaDriveFileId:      null,
    fichaDriveWebViewLink: null,
    fichaDriveMimeType:    null,
  };
}

// ── Campos que el usuario puede editar manualmente ───────────────────────────
const CAMPOS_EDITABLES = [
  'concepto', 'fecha', 'deposito', 'retiro', 'saldo',
  'numeroAutorizacion', 'referenciaNumerica', 'status',
];

// Campos incluidos en el hash de deduplicación (banco no cambia en edición) —
// 'status' no forma parte de la identidad del movimiento para dedup, a propósito.
const CAMPOS_QUE_AFECTAN_HASH = new Set(['fecha', 'saldo', 'deposito', 'retiro', 'concepto']);

// 2026-08-05: 'status' se agregó a CAMPOS_EDITABLES (modal "Editar movimiento",
// pedido explícito del usuario, alcance acotado a propósito) — sin la validación
// más fina que ya tiene PATCH /movements/:id/status (updateStatus(), candados de
// cuadre ERP/bloqueo por otro usuario/transiciones), solo se valida que el valor
// pertenezca al enum real del modelo (reusa STATUS_VALIDOS, línea 24).

async function updateMovement(id, data, user) {
  const mov = await BankMovement.findById(id);
  if (!mov) throw new NotFoundError('Movimiento');

  // Bloquear si fue identificado por otro usuario (admin puede forzar)
  const idPorEntries = mov.identificadoPor ?? [];
  if (
    user?.role !== 'admin' &&
    mov.status === 'identificado' &&
    idPorEntries.length > 0 &&
    !idPorEntries.some(e => e.userId === user?._id)
  ) {
    throw new ConflictError('Movimiento bloqueado: fue identificado por otro usuario');
  }

  if ('status' in data && data.status != null && !STATUS_VALIDOS.includes(data.status)) {
    throw new BadRequestError(`status inválido: ${data.status}`);
  }

  // Los montos no son editables si hay CxC vinculadas (protege la conciliación)
  if ((mov.erpLinks ?? []).length > 0 && ('deposito' in data || 'retiro' in data)) {
    throw new ConflictError('No se pueden editar los montos de un movimiento con CxC vinculadas');
  }

  // Aplicar solo los campos permitidos que vengan en el payload
  let recalcularHash = false;
  for (const campo of CAMPOS_EDITABLES) {
    if (campo in data) {
      mov[campo] = data[campo] ?? null;
      if (CAMPOS_QUE_AFECTAN_HASH.has(campo)) recalcularHash = true;
    }
  }

  // Actualizar hash para mantener la integridad de deduplicación futura
  if (recalcularHash) {
    const nuevoHash = makeHash(mov);
    const colision = await BankMovement.findOne({ hash: nuevoHash, _id: { $ne: mov._id } });
    if (colision) {
      throw new ConflictError('Ya existe un movimiento idéntico con esos datos');
    }
    mov.hash = nuevoHash;
  }

  // Se llama siempre, haya venido 'status' en el payload o no: si no vino, se resuelve
  // igual contra mov.status actual (por si el doc ya estaba en 'identificado' por otra
  // vía y aún no tenía primeraIdentificacionAt seteado — improbable pero seguro).
  const primeraId = resolvePrimeraIdentificacion(
    mov.status,
    { primeraIdentificacionAt: mov.primeraIdentificacionAt, primeraIdentificacionPor: mov.primeraIdentificacionPor },
    user,
  );
  mov.primeraIdentificacionAt  = primeraId.primeraIdentificacionAt;
  mov.primeraIdentificacionPor = primeraId.primeraIdentificacionPor;

  await mov.save();

  const payload = CAMPOS_EDITABLES.reduce((acc, campo) => {
    acc[campo] = mov[campo] ?? null;
    return acc;
  }, { _id: mov._id, banco: mov.banco });

  emitToBanco(mov.banco, 'bank:movement:updated', payload);

  return payload;
}

async function generateTemplate() {
  const wb = new ExcelJS.Workbook();
  wb.creator       = 'NUMO';
  wb.lastModifiedBy = 'NUMO';

  // ── Hidden signature sheet ─────────────────────────────────────────────────
  const sigWs = wb.addWorksheet(TEMPLATE_SIGNATURE_SHEET);
  sigWs.state = 'veryHidden';
  sigWs.getCell('A1').value = TEMPLATE_SIGNATURE_VALUE;

  // Shared header style
  const headerFill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF1D4ED8' } };
  const headerFont = { bold: true, color: { argb: 'FFFFFFFF' }, size: 10 };
  const border     = { style: 'thin', color: { argb: 'FFD1D5DB' } };
  const allBorders = { top: border, left: border, bottom: border, right: border };

  function applyHeader(ws, headers, colWidths) {
    const row = ws.addRow(headers);
    row.eachCell(cell => {
      cell.fill   = headerFill;
      cell.font   = headerFont;
      cell.border = allBorders;
      cell.alignment = { vertical: 'middle', horizontal: 'center' };
    });
    row.height = 20;
    ws.views = [{ state: 'frozen', ySplit: 1 }];
    colWidths.forEach((w, i) => { ws.getColumn(i + 1).width = w; });
  }

  // ── BBVA ──────────────────────────────────────────────────────────────────
  const bbva = wb.addWorksheet('BBVA');
  applyHeader(bbva,
    ['FECHA', 'DESCRIPCION', 'RETIROS', 'DEPOSITOS', 'SALDO'],
    [14, 60, 14, 14, 14],
  );
  bbva.getColumn(1).numFmt = 'dd/mm/yyyy';

  // ── BANAMEX ───────────────────────────────────────────────────────────────
  const banamex = wb.addWorksheet('BANAMEX');
  applyHeader(banamex,
    ['FECHA', 'DESCRIPCION', 'DEPOSITOS', 'RETIROS', 'SALDO'],
    [14, 60, 14, 14, 14],
  );
  banamex.getColumn(1).numFmt = 'dd/mm/yyyy';

  // ── SANTANDER ─────────────────────────────────────────────────────────────
  const santander = wb.addWorksheet('SANTANDER');
  applyHeader(santander,
    ['Cuenta', 'Fecha', 'Hora', 'Sucursal', 'Descripcion',
     'Cargo/Abono', 'Importe', 'Saldo', 'Referencia', 'Concepto',
     'Banco Participante', 'Clabe Beneficiario', 'Nombre Beneficiario',
     'Cta Ordenante', 'Nombre Ordenante', 'Codigo Devolucion',
     'Causa Devolucion', 'RFC Beneficiario', 'RFC Ordenante',
     'Clave de Rastreo', 'Descripcion Larga'],
    [16, 12, 10, 8, 36, 12, 12, 14, 12, 36,
     20, 22, 28, 16, 28, 18, 22, 16, 16, 16, 36],
  );
  santander.getColumn(2).numFmt = 'dd/mm/yyyy';

  // ── AZTECA ────────────────────────────────────────────────────────────────
  const azteca = wb.addWorksheet('AZTECA');
  applyHeader(azteca,
    ['NUMERO DE CUENTA', 'FECHA DE OPERACION', 'FECHA DE APLICACION',
     'CONCEPTO', 'IMPORTE', 'SALDO', 'MOVIMIENTO'],
    [20, 18, 18, 50, 14, 14, 16],
  );
  azteca.getColumn(2).numFmt = 'dd/mm/yyyy';
  azteca.getColumn(3).numFmt = 'dd/mm/yyyy';

  return wb.xlsx.writeBuffer();
}

// ── findPotentialDuplicates ───────────────────────────────────────────────────
// Detecta movimientos que, aunque tienen hashes distintos (pasaron la dedup por
// hash), comparten campos clave que los hacen sospechosamente iguales.
//
// Cuatro criterios en orden de prioridad:
//  1. importe_saldo_fecha  — banco + día + monto + saldo (concepto diferente)
//  2. importe_saldo_auth   — banco + monto + saldo + auth (sin restricción de fecha)
//  3. importe_fecha_auth   — banco + día + monto + auth (saldo diferente)
//  4. auth_monto_sin_saldo — banco + día + monto con relación de auth (DEP MIXTO)
async function findPotentialDuplicates() {
  // Campo calculado reutilizado en varias estrategias: normaliza auth numérico
  // para equiparar "00199480" con "199480" (datos históricos vs. nuevos).
  const authNormField = {
    $cond: {
      if:   { $regexMatch: { input: '$numeroAutorizacion', regex: /^\d+$/ } },
      then: { $toString: { $toLong: '$numeroAutorizacion' } },
      else: '$numeroAutorizacion',
    },
  };

  const [
    byImporteSaldoFecha,
    byImporteSaldoAuth,
    byImporteFechaAuth,
    byMontoSinSaldo,
  ] = await Promise.all([

    // 1. importe+saldo+fecha — mismo banco + día + monto + saldo, concepto distinto
    BankMovement.aggregate([
      { $match: { isActive: true } },
      {
        $group: {
          _id: {
            banco:    '$banco',
            dia:      { $dateToString: { format: '%Y-%m-%d', date: '$fecha' } },
            deposito: '$deposito',
            retiro:   '$retiro',
            saldo:    '$saldo',
          },
          count: { $sum: 1 },
          ids:   { $push: '$_id' },
        },
      },
      { $match: { count: { $gte: 2 } } },
      { $sort: { '_id.dia': -1, '_id.banco': 1 } },
    ]),

    // 2. importe+saldo+auth — mismo banco + monto + saldo + auth (sin fecha)
    // Detecta el mismo movimiento importado desde archivos de periodos distintos.
    BankMovement.aggregate([
      { $match: { isActive: true, numeroAutorizacion: { $nin: [null, ''] } } },
      { $addFields: { _authNorm: authNormField } },
      {
        $group: {
          _id: {
            banco:    '$banco',
            deposito: '$deposito',
            retiro:   '$retiro',
            saldo:    '$saldo',
            authKey:  '$_authNorm',
          },
          count: { $sum: 1 },
          ids:   { $push: '$_id' },
        },
      },
      { $match: { count: { $gte: 2 } } },
      { $sort: { '_id.banco': 1 } },
    ]),

    // 3. importe+fecha+auth — mismo banco + día + monto + auth, saldo diferente
    // Captura duplicados donde el balance difiere (registro en distinto orden)
    // pero la transacción es inequívoca: mismo auth + monto + fecha.
    BankMovement.aggregate([
      { $match: { isActive: true, numeroAutorizacion: { $nin: [null, ''] } } },
      { $addFields: { _authNorm: authNormField } },
      {
        $group: {
          _id: {
            banco:    '$banco',
            dia:      { $dateToString: { format: '%Y-%m-%d', date: '$fecha' } },
            deposito: '$deposito',
            retiro:   '$retiro',
            authKey:  '$_authNorm',
          },
          count: { $sum: 1 },
          ids:   { $push: '$_id' },
        },
      },
      { $match: { count: { $gte: 2 } } },
      { $sort: { '_id.dia': -1, '_id.banco': 1 } },
    ]),

    // 4. auth+monto (sin saldo) — mismo banco + día + monto, con relación de auth
    // Patrón DEP MIXTO Banamex: fila A tiene auth, fila B no; mismo monto y día.
    // La validación post-aggregation filtra coincidencias accidentales de monto.
    BankMovement.aggregate([
      { $match: { isActive: true } },
      {
        $group: {
          _id: {
            banco:    '$banco',
            dia:      { $dateToString: { format: '%Y-%m-%d', date: '$fecha' } },
            deposito: '$deposito',
            retiro:   '$retiro',
          },
          count: { $sum: 1 },
          ids:   { $push: '$_id' },
          auths: { $push: '$numeroAutorizacion' },
        },
      },
      { $match: { count: { $gte: 2 } } },
      { $sort: { '_id.dia': -1, '_id.banco': 1 } },
    ]),
  ]);

  // ── Construir mapa de grupos (deduplicando por conjunto de IDs) ───────────
  // El orden de los loops define la prioridad: el primer criterio en ver un
  // conjunto de IDs lo "gana". Los más específicos van primero.
  const seen = new Map();

  for (const g of byImporteSaldoFecha) {
    const key = g.ids.map(id => id.toString()).sort().join('|');
    if (!seen.has(key)) {
      seen.set(key, { ids: g.ids, criterio: 'importe_saldo_fecha', meta: g._id, count: g.count });
    }
  }

  for (const g of byImporteSaldoAuth) {
    const key = g.ids.map(id => id.toString()).sort().join('|');
    if (!seen.has(key)) {
      seen.set(key, { ids: g.ids, criterio: 'importe_saldo_auth', meta: g._id, count: g.count });
    }
  }

  for (const g of byImporteFechaAuth) {
    const key = g.ids.map(id => id.toString()).sort().join('|');
    if (!seen.has(key)) {
      seen.set(key, { ids: g.ids, criterio: 'importe_fecha_auth', meta: g._id, count: g.count });
    }
  }

  for (const g of byMontoSinSaldo) {
    const key = g.ids.map(id => id.toString()).sort().join('|');
    if (seen.has(key)) continue;
    // Dos patrones válidos para evitar falsos positivos por coincidencia de monto:
    //   a) authCompartido — el mismo auth en 2+ docs: mismo mov importado dos veces.
    //   b) authMixto      — al menos un doc con auth y uno sin: patrón DEP MIXTO.
    const authCounts = new Map();
    let docsConAuth = 0;
    for (const a of g.auths) {
      if (!a || a === '' || a === '0') continue;
      docsConAuth++;
      const norm = /^\d+$/.test(a) ? String(parseInt(a, 10)) : a;
      authCounts.set(norm, (authCounts.get(norm) || 0) + 1);
    }
    const authCompartido = [...authCounts.values()].some(c => c >= 2);
    const authMixto      = docsConAuth >= 1 && docsConAuth < g.count;
    if (!authCompartido && !authMixto) continue;
    seen.set(key, { ids: g.ids, criterio: 'auth_monto_sin_saldo', meta: g._id, count: g.count });
  }

  if (seen.size === 0) return { total: 0, grupos: [] };

  // ── Recuperar documentos completos en una sola consulta ───────────────────
  const allIds = [...seen.values()].flatMap(g => g.ids);
  const docs   = await BankMovement.find(
    { _id: { $in: allIds } },
    { hash: 0 }, // nunca exponer el hash al cliente
  ).lean();

  const byId = new Map(docs.map(d => [d._id.toString(), d]));

  // ── Construir y ordenar la respuesta ──────────────────────────────────────
  const grupos = [];
  for (const [, group] of seen) {
    const movimientos = group.ids
      .map(id => byId.get(id.toString()))
      .filter(Boolean);

    if (movimientos.length >= 2) {
      grupos.push({
        criterio:    group.criterio,
        meta:        group.meta,
        count:       movimientos.length,
        movimientos,
      });
    }
  }

  // Fecha descendente; grupos sin día (importe_saldo_auth, cruza fechas) van al final.
  grupos.sort((a, b) => {
    const da = a.meta.dia ?? '';
    const db = b.meta.dia ?? '';
    if (da > db) return -1;
    if (da < db) return  1;
    return (a.meta.banco ?? '').localeCompare(b.meta.banco ?? '');
  });

  // Límite DESPUÉS del merge — un grupo detectado por N estrategias consume 1 slot.
  const gruposFinal = grupos.slice(0, 500);
  return { total: gruposFinal.length, grupos: gruposFinal };
}

// ── identificarAnterioresAMayo ────────────────────────────────────────────────
// Marca como 'identificado' TODOS los movimientos activos con status
// 'no_identificado' y fecha anterior al 1 de mayo.
// • No toca movimientos con status 'identificado' u 'otros'.
// • Registra la autoría en identificadoPor con userId = MOTOR_ID_HISTORICO
//   para que el revert sea selectivo y preciso.
// • La operación es atómica por documento (MongoDB updateMany con pipeline).
const MOTOR_ID_HISTORICO     = 'admin-bulk-anterior';
const MOTOR_NOMBRE_HISTORICO = 'Identificación masiva pre-mayo';
const CORTE_MAYO             = new Date('2026-05-01T00:00:00.000Z');

// Todos los userIds de motores conocidos — para distinguir identificaciones
// automáticas de las hechas manualmente por un usuario humano en el revert.
const TODOS_MOTORES_HISTORICO = [
  'erp-auto', 'aut-match', 'refact-cyc', 'mostrador-cyc', 'pagos-cyc',
  MOTOR_ID_HISTORICO,
];

// NOTA: a propósito, este motor NO setea primeraIdentificacionAt/primeraIdentificacionPor.
// $$NOW aquí es la fecha en que corre este job histórico, no la fecha real de negocio en
// que el movimiento fue identificado (que ni siquiera se conoce para estos registros
// anteriores a mayo) — grabar ese timestamp como "primera identificación" sería un dato
// falso para el indicador de tiempo de identificación del dashboard. No "arreglar" esto
// agregando el campo sin conocer el dato real.
async function identificarAnterioresAMayo() {
  const resultado = await BankMovement.updateMany(
    {
      isActive: true,
      status:   'no_identificado',
      fecha:    { $lt: CORTE_MAYO },
      deposito: { $gt: 0 },
    },
    [
      {
        $set: {
          status: 'identificado',
          identificadoPor: {
            $concatArrays: [
              { $ifNull: ['$identificadoPor', []] },
              [{
                userId:  MOTOR_ID_HISTORICO,
                nombre:  MOTOR_NOMBRE_HISTORICO,
                fechaId: '$$NOW',
                erpId:   null,
              }],
            ],
          },
        },
      },
    ],
  );
  return {
    marcados: resultado.modifiedCount,
    message:  `${resultado.modifiedCount} movimientos anteriores al 1 de mayo marcados como identificados`,
  };
}

// ── revertirAnterioresAMayo ───────────────────────────────────────────────────
// Deshace exclusivamente lo que hizo identificarAnterioresAMayo:
// • Solo actúa sobre movimientos que aún están en status 'identificado'
//   y tienen la entrada admin-bulk-anterior en identificadoPor.
//   Si un humano cambió el status manualmente, no se toca.
// • Elimina la entrada admin-bulk-anterior de identificadoPor.
// • Resetea status a 'no_identificado' ÚNICAMENTE si no quedan entradas de
//   usuarios humanos (userId que no sea de ningún motor).
//   Si un humano también identificó el mismo movimiento, se conserva 'identificado'.
async function revertirAnterioresAMayo() {
  const resultado = await BankMovement.updateMany(
    {
      isActive: true,                              // espejo del filtro de identificarAnterioresAMayo
      'identificadoPor.userId': MOTOR_ID_HISTORICO,
      status: 'identificado',
    },
    [
      {
        $set: {
          // Quitar solo la entrada del motor de identificación masiva
          identificadoPor: {
            $filter: {
              input: { $ifNull: ['$identificadoPor', []] },
              as:    'entry',
              cond:  { $ne: ['$$entry.userId', MOTOR_ID_HISTORICO] },
            },
          },
          // Resetear status solo si en el array ORIGINAL no hay entradas humanas.
          // (Las expresiones en un mismo $set usan el documento de entrada, no el
          //  estado parcialmente mutado — evaluar sobre '$identificadoPor' original
          //  da el mismo resultado que sobre el array ya filtrado porque estamos
          //  preguntando "¿hay humanos?" antes o después de quitar el motor.)
          status: {
            $cond: {
              if: {
                $eq: [
                  {
                    $size: {
                      $filter: {
                        input: { $ifNull: ['$identificadoPor', []] },
                        as:    'e',
                        cond:  { $not: { $in: ['$$e.userId', TODOS_MOTORES_HISTORICO] } },
                      },
                    },
                  },
                  0,
                ],
              },
              then: 'no_identificado',
              else: '$status',
            },
          },
        },
      },
    ],
  );
  return {
    revertidos: resultado.modifiedCount,
    message:    `${resultado.modifiedCount} movimientos revertidos a "no identificado"`,
  };
}

// ── importarConciliacion ──────────────────────────────────────────────────────
// Lee un Excel con columnas fecha_deposito, banco, monto_deposito y marca como
// 'identificado' cada movimiento que coincida con status 'no_identificado'.
// • No toca movimientos ya identificados, en estado 'otros' ni manipulados.
// • Registra la autoría con source: SOURCE_CONCILIACION y un runId único por
//   operación para que el revert sea exactamente selectivo.
const SOURCE_CONCILIACION = 'conciliacion-import';

async function _parseConciliacionExcel(buffer) {
  const workbook = new ExcelJS.Workbook();
  await workbook.xlsx.load(buffer);
  const sheet = workbook.worksheets[0];
  if (!sheet) throw new Error('El archivo no contiene hojas de cálculo');

  const headerMap = {};
  sheet.getRow(1).eachCell({ includeEmpty: false }, (cell, col) => {
    const key = String(cell.value ?? '').trim().toLowerCase().replace(/\s+/g, '_');
    headerMap[col] = key;
  });

  const rows = [];
  sheet.eachRow({ includeEmpty: false }, (_row, rowNum) => {
    if (rowNum === 1) return;
    const obj = {};
    _row.eachCell({ includeEmpty: true }, (cell, col) => {
      const key = headerMap[col];
      if (!key) return;
      const v = cell.value;
      if (v === null || v === undefined) { obj[key] = null; return; }
      if (typeof v === 'object') {
        if ('result'   in v) { obj[key] = v.result; return; }                             // fórmula
        if ('richText' in v) { obj[key] = v.richText.map(t => t.text ?? '').join(''); return; } // texto enriquecido
      }
      obj[key] = v;
    });
    rows.push(obj);
  });

  return rows.map(row => {
    const rawFecha = row['fecha_deposito'];
    const rawBanco = row['banco'];
    const rawMonto = row['monto_deposito'];

    let fecha = null;
    if (rawFecha instanceof Date && !isNaN(rawFecha.getTime())) {
      fecha = rawFecha;
    } else if (typeof rawFecha === 'number' && rawFecha > 25000) {
      // Serial numérico de Excel cuando la celda no está formateada como fecha
      // 25569 = días entre 1900-01-00 (Excel epoch) y 1970-01-01 (Unix epoch)
      const d = new Date((rawFecha - 25569) * 86400000);
      if (!isNaN(d.getTime())) fecha = d;
    } else if (typeof rawFecha === 'string' && rawFecha.trim()) {
      const s = rawFecha.trim();
      let parsed = new Date(s);
      if (isNaN(parsed.getTime())) {
        // Formato DD/MM/YYYY o DD-MM-YYYY (común en México)
        const parts = s.match(/^(\d{1,2})[\/\-](\d{1,2})[\/\-](\d{4})$/);
        if (parts) parsed = new Date(Date.UTC(+parts[3], +parts[2] - 1, +parts[1]));
      }
      if (!isNaN(parsed.getTime())) fecha = parsed;
    }

    const banco = String(rawBanco ?? '').trim();
    const rawNum = typeof rawMonto === 'number'
      ? rawMonto
      : parseFloat(String(rawMonto ?? '0').replace(/,/g, ''));
    const monto = Math.round(rawNum * 100) / 100;

    if (!fecha || !banco || !monto || monto <= 0) return null;
    return { fecha, banco, monto };
  }).filter(Boolean);
}

async function importarConciliacion(buffer, user) {
  const runId = randomUUID();

  let rows;
  try {
    rows = await _parseConciliacionExcel(buffer);
  } catch (err) {
    throw new BadRequestError(`Error al leer el archivo: ${err.message}`);
  }

  if (rows.length === 0) {
    throw new BadRequestError(
      'El archivo no contiene filas válidas (verifica las columnas fecha_deposito, banco, monto_deposito)',
    );
  }

  let identificados = 0;
  const fallidosDetalle = [];

  for (const { fecha, banco, monto } of rows) {
    // Rango del día completo en UTC para cubrir la fecha sin importar la hora guardada
    const dayStart = new Date(Date.UTC(fecha.getUTCFullYear(), fecha.getUTCMonth(), fecha.getUTCDate()));
    const dayEnd   = new Date(Date.UTC(fecha.getUTCFullYear(), fecha.getUTCMonth(), fecha.getUTCDate() + 1));

    // Pipeline update (no $set plano): el filtro exige status:'no_identificado' pero eso
    // no garantiza primeraIdentificacionAt=null — el movimiento pudo haber sido identificado
    // antes y revertido. No hay doc en memoria (findOneAndUpdate directo, sin findById previo)
    // así que la inmutabilidad se expresa con $ifNull en el propio pipeline: conserva el valor
    // existente si ya lo hay, lo setea solo si es null/no existe. Mismo criterio que
    // resolvePrimeraIdentificacion(), pero en Mongo porque no se puede invocar JS dentro de
    // un pipeline. `now` se captura una sola vez para que fechaId y primeraIdentificacionAt
    // (cuando aplique) queden con el mismo instante.
    const now = new Date();
    const updated = await BankMovement.findOneAndUpdate(
      {
        isActive: true,
        status:   'no_identificado',
        fecha:    { $gte: dayStart, $lt: dayEnd },
        banco:    { $regex: new RegExp(`^${banco.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`, 'i') },
        deposito: monto,
      },
      [
        {
          $set: {
            status: 'identificado',
            identificadoPor: {
              $concatArrays: [
                { $ifNull: ['$identificadoPor', []] },
                [{
                  userId:  user._id,
                  nombre:  user.nombre ?? user._id,
                  fechaId: now,
                  erpId:   null,
                  source:  SOURCE_CONCILIACION,
                  runId,
                }],
              ],
            },
            primeraIdentificacionAt: { $ifNull: ['$primeraIdentificacionAt', now] },
            primeraIdentificacionPor: {
              $ifNull: ['$primeraIdentificacionPor', { userId: user._id, nombre: user.nombre ?? user._id }],
            },
          },
        },
      ],
    );

    if (updated) {
      identificados++;
    } else {
      fallidosDetalle.push({ fecha: fecha.toISOString().slice(0, 10), banco, monto });
    }
  }

  return { runId, total: rows.length, identificados, fallidos: fallidosDetalle.length, fallidosDetalle };
}

// ── revertirConciliacion ──────────────────────────────────────────────────────
// Deshace exactamente lo que aplicó importarConciliacion para un runId concreto:
// • Solo actúa sobre movimientos con esa combinación userId + SOURCE + runId.
// • Elimina la entrada del array identificadoPor.
// • Resetea status a 'no_identificado' solo si no quedan entradas de usuarios
//   humanos (userId fuera de TODOS_MOTORES_HISTORICO, excluyendo la entrada
//   que estamos quitando).
// • No toca identificaciones manuales del mismo usuario en otro contexto.
async function revertirConciliacion(runId, userId) {
  const resultado = await BankMovement.updateMany(
    {
      isActive: true,
      status:   'identificado',
      identificadoPor: {
        $elemMatch: { userId, source: SOURCE_CONCILIACION, runId },
      },
    },
    [
      {
        $set: {
          identificadoPor: {
            $filter: {
              input: { $ifNull: ['$identificadoPor', []] },
              as:    'entry',
              cond: {
                $not: {
                  $and: [
                    { $eq: ['$$entry.userId',  userId] },
                    { $eq: ['$$entry.source', SOURCE_CONCILIACION] },
                    { $eq: ['$$entry.runId',  runId] },
                  ],
                },
              },
            },
          },
          // Resetear a no_identificado solo si, quitando esa entrada, no quedan
          // entradas de usuarios humanos. Las expresiones $set del pipeline operan
          // sobre el doc original, así que excluimos explícitamente la entrada
          // que vamos a quitar al contar entradas humanas restantes.
          status: {
            $cond: {
              if: {
                $eq: [
                  {
                    $size: {
                      $filter: {
                        input: { $ifNull: ['$identificadoPor', []] },
                        as:    'e',
                        cond: {
                          $and: [
                            { $not: { $in: ['$$e.userId', TODOS_MOTORES_HISTORICO] } },
                            {
                              $not: {
                                $and: [
                                  { $eq: ['$$e.userId',  userId] },
                                  { $eq: ['$$e.source', SOURCE_CONCILIACION] },
                                  { $eq: ['$$e.runId',  runId] },
                                ],
                              },
                            },
                          ],
                        },
                      },
                    },
                  },
                  0,
                ],
              },
              then: 'no_identificado',
              else: '$status',
            },
          },
        },
      },
    ],
  );

  return {
    revertidos: resultado.modifiedCount,
    message:    `${resultado.modifiedCount} movimiento(s) revertido(s) a "no identificado"`,
  };
}

module.exports = {
  getCards, listMovements, getSummary, getStatusStats, getAvailableYears,
  importFile, updateStatus, updateErpIds, setErpIds, vincularCxcPorSerieFolio,
  updateFichaEfectivoIds, setFichaEfectivoIds,
  setFicha, deleteFicha, adjuntarImagenFicha,
  setJustificacionManual, deleteJustificacionManual, setAjusteCentavos,
  quitarImagenFicha, obtenerImagenFicha,
  registerErpUnlinkHook, _clearErpUnlinkHooksParaTests,
  getConfig, saveConfig, setSaldoInicial, listCategories, listIdentificadores, importIndividual,
  exportMovements, deleteMovements, reclasifyMovements, bulkUpdateCategoria, updateMovement, updateCategoria, generateTemplate,
  findPotentialDuplicates,
  identificarAnterioresAMayo, revertirAnterioresAMayo,
  importarConciliacion, revertirConciliacion,
  ERP_TOLERANCE, aplicarLogicaErp,
  // Exportado para traspasos-internos.service.js: mismo criterio de "quedan
  // identificaciones humanas" que usa revertirConciliacion, replicado ahí para el
  // revert selectivo de traspasos entre cuentas propias.
  TODOS_MOTORES_HISTORICO,
  _rangoAnioMesMexico,
  // Exportado para test de regresión del bug de dedup por auth "COMP" (2026-09-11).
  isBBVAPseudoAuth,
  // Exportados para test de regresión del bug de huso horario en los filtros de
  // fecha de exportMovements (2026-09-11).
  _inicioDiaMx, _finDiaMx,
};
