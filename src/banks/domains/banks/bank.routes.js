'use strict';

const express = require('express');
const multer  = require('multer');
const crypto  = require('crypto');
const { authenticate, permit }     = require('../../shared/middleware/auth.real');
const { asyncHandler }             = require('../../shared/middleware/error-handler');
const rbacStore                    = require('../../../shared/services/rbac-store');
const { PERMISSIONS, MOVEMENT_SCOPE, getMovementScope } = require('../../../shared/config/rbac');
const service                      = require('./bank.service');
const conciliacionRealService       = require('./conciliacion-real.service');
const conciliacionBorradorService   = require('./conciliacion-borrador.service');
const diferenciaUmbralService       = require('./diferencia-umbral.service');
const conciliacionManualPolizaNiService = require('./conciliacion-manual-poliza-ni.service');
const conciliacionManualPolizaMovimientosService = require('./conciliacion-manual-poliza-movimientos.service');
const { parseEstadoCuentaReal }     = require('./estado-cuenta-pdf');
const {
  registrarAuditoriaEstadoCuenta,
  buscarArchivoDuplicado,
} = require('./estado-cuenta-auditoria.service');
const {
  parseAuxiliaryFile,
  applyAuxiliaryMatching,
  resumenAuxiliarClientes,
  listMovimientosAuxiliar,
} = require('./bank-auxiliary.parser');
const rulesService          = require('./bank-rules.service');
const indicadoresService    = require('./bank-indicadores.service');
const { matchAutorizaciones, matchAutorizacionesDesdeErp } = require('./bank-autorizaciones.service');
const clientesCodigoService = require('../clientes-codigo/clientes-codigo.service');
const { parseClientesIdsXlsx } = require('../clientes-codigo/clientes-codigo.parser');
const {
  matchTraspasosInternos,
  revertirTraspasosInternos,
  generarExcelTraspasosInternos,
  generarPolizasContpaqTraspasosPorRango,
} = require('./traspasos-internos.service');
const { emitToUser } = require('../../shared/socket');
const { BadRequestError } = require('../../shared/errors/AppError');
// erp.routes expone _sincronizarConRetry/_rangoDesdeFollo (mismo helper que ya usan los
// scripts de backfill y collection-request.service.js) — sin ciclo: erp.routes.js requiere
// bank.service.js, NUNCA bank.routes.js, así que esta ruta sí puede requerir erp.routes.
const erpRoutes = require('../erp/erp.routes');
const { logger } = require('../../shared/utils/logger');
const CFDI = require('../../../visor/models/CFDI');

const router = express.Router();

/**
 * Aplica restricciones de visibilidad para usuarios sin acceso completo a movimientos.
 * Limita a depósitos; el comportamiento sobre los identificados depende del `scope`
 * declarado en rbac.js para el rol del usuario.
 *
 * Statuses visibles sin filtro explícito (default): no_identificado + reclasificado.
 * Statuses bloqueados para roles restringidos: 'otros'.
 *
 * NOTA DE ESCALA: al agregar un nuevo status, evalúa si debe aparecer en DEFAULT_STATUSES
 * y si requiere un bloque explícito aquí (como 'otros' y 'identificado').
 *
 * @param {object} query               - query params originales
 * @param {string} userId              - auth0 sub del usuario
 * @param {object} [opts]
 * @param {string} [opts.scope]        - MOVEMENT_SCOPE.OWN | ALL (default: OWN)
 * @param {boolean} [opts.forExport]   - en export 'otros' → cae en default en vez de vacío
 * @returns {{ query: object, empty: boolean }}
 */
const RESTRICTED_DEFAULT_STATUSES = 'no_identificado,reclasificado';

/**
 * Ve movimientos ocultos-por-rol (regla 'ocultar' con ocultarRoles) sin necesitar
 * banks:admin completo — banks:ocultar-roles:bypass es angosto a propósito, no
 * habilita ninguna otra operación admin de bancos.
 */
async function hasOcultoRolesBypass(user) {
  const hasAdmin = await rbacStore.hasPermission(user.role, PERMISSIONS.BANKS_ADMIN, user.extraPermissions);
  if (hasAdmin) return true;
  return rbacStore.hasPermission(user.role, PERMISSIONS.BANKS_OCULTAR_ROLES_BYPASS, user.extraPermissions);
}

function applyMovementRestrictions(query, userId, { scope = MOVEMENT_SCOPE.OWN, forExport = false } = {}) {
  const q = { ...query };
  // Normalizar `status` a una lista limpia ANTES de aplicar las reglas: un
  // `status=identificado,otros` o `status=identificado ` (con espacio sobrante)
  // no hacía match exacto y saltaba TANTO el bloqueo de 'otros' COMO el
  // acotamiento de 'identificado' al dueño — luego listMovements lo separaba por
  // coma y lo aplicaba igual (2026-10-19, auditoría).
  const statuses = typeof q.status === 'string'
    ? q.status.split(',').map(s => s.trim()).filter(Boolean)
    : Array.isArray(q.status) ? q.status.map(s => String(s).trim()).filter(Boolean) : [];
  if (statuses.length > 0) {
    const sinOtros = statuses.filter(s => s !== 'otros'); // 'otros' nunca es visible para restringidos
    if (sinOtros.length === 0 && !forExport) return { query: q, empty: true };
    if (sinOtros.includes('identificado') && scope === MOVEMENT_SCOPE.OWN) {
      q.identificadoPorUsuario = userId;
    }
    q.status = sinOtros.length > 0 ? sinOtros.join(',') : undefined; // en export, solo-'otros' cae al default
  }
  if (!q.status) {
    // Bug real (2026-10-09, reportado por el usuario): este default se aplicaba SIEMPRE que
    // no viniera `status` explícito, sin importar `scope` — el buscador global de movimientos
    // (banks.component.ts#_wireGlobalSearch, que busca por importe/concepto en TODOS los
    // bancos y nunca manda `status`) quedaba atado a 'no_identificado,reclasificado' incluso
    // para alguien con scope ALL (banks:cobranza:identificados:all), así que nunca encontraba
    // un depósito ya identificado por importe — había que ir banco por banco, filtrar
    // "Identificados" a mano (ESE camino sí funcionaba: manda status='identificado' explícito,
    // que ya respeta scope arriba) y recién ahí buscar el importe.
    // Acotado a `q.search` (no a cualquier request con scope ALL) para no tocar el default de
    // la bandeja de pendientes cuando no hay una búsqueda activa — ver sin `search`, sigue
    // mostrando solo no_identificado/reclasificado como siempre.
    q.status = (scope === MOVEMENT_SCOPE.ALL && q.search)
      ? `${RESTRICTED_DEFAULT_STATUSES},identificado`
      : RESTRICTED_DEFAULT_STATUSES;
  }
  q.tipo = 'deposito';
  return { query: q, empty: false };
}

const upload = multer({
  storage: multer.memoryStorage(),
  limits:  { fileSize: 50 * 1024 * 1024 },
  fileFilter: (_req, file, cb) => {
    const ok = /\.(xlsx|xls)$/i.test(file.originalname);
    cb(ok ? null : new BadRequestError('Solo se aceptan archivos Excel (.xlsx, .xls)'), ok);
  },
});

// Multer separado, específico para la imagen/PDF de respaldo de una ficha — el `upload`
// de arriba solo acepta .xlsx/.xls, no sirve para este flujo.
const uploadFichaImagen = multer({
  storage: multer.memoryStorage(),
  limits:  { fileSize: 15 * 1024 * 1024 },
  fileFilter: (_req, file, cb) => {
    const ok = /^image\/(jpeg|png|webp)$/.test(file.mimetype) || file.mimetype === 'application/pdf';
    cb(ok ? null : new BadRequestError('Solo se aceptan imágenes (jpg/png/webp) o PDF'), ok);
  },
});

// Multer separado, específico para el PDF del estado de cuenta real (Fase 5,
// design.md sección F / tasks.md 5.1) — el `upload` de arriba solo acepta
// .xlsx/.xls y NO debe reusarse para este flujo. Solo `application/pdf`, mismo
// límite de tamaño que `upload` (50MB).
const uploadEstadoCuenta = multer({
  storage: multer.memoryStorage(),
  limits:  { fileSize: 50 * 1024 * 1024 },
  fileFilter: (_req, file, cb) => {
    const ok = file.mimetype === 'application/pdf';
    cb(ok ? null : new BadRequestError('Solo se aceptan archivos PDF'), ok);
  },
});

// GET /api/banks/cards
router.get('/cards', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const hasFullAccess  = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_CONFIG, req.user.extraPermissions);
  // El dashboard muestra "Identificados" de TODO el equipo (scope ALL) aunque el rol tenga
  // scope OWN en la tabla de movimientos — decisión explícita del usuario, independiente de
  // getMovementScope()/rbac.js; la tabla de abajo sigue restringida a lo propio por defecto.
  // No se calcula/pasa rolActual (2026-07-31): el dashboard ya no excluye por ocultar-por-rol,
  // ver comentario en bank.service.js#getCards().
  const restrictions = hasFullAccess ? null : { scope: MOVEMENT_SCOPE.ALL, userId: req.user._id };
  const { year, month, fechaInicio, fechaFin } = req.query;
  res.json(await service.getCards(restrictions, year, month, fechaInicio, fechaFin));
}));

// Importación deferida (mismo patrón que users/role.service.js#db) para evitar
// dependencia circular durante el bootstrap.
function _postgresModels() {
  return require('../../../shared/models/postgres');
}

// auth0Subs de usuarios con rol 'cobranza' ACTUAL — usado para acotar BANKS_COBRANZA_ALL
// a "mi equipo" (2026-10-09, pedido explícito del usuario: con el permiso tal cual estaba,
// alguien de cobranza veía también las identificaciones de contabilidad, porque el permiso
// nunca tuvo noción de equipo — ver [[project_permisos_metricas_equipo]]).
//
// A propósito usa rol ACTUAL (a diferencia de
// bank-indicadores.service.js#listUsuariosConIdentificaciones, que deliberadamente NO
// filtra por rol actual para no perder trabajo histórico de alguien que cambió de rol):
// acá la pregunta es "quién es mi equipo HOY", no un historial — si alguien se fue de
// cobranza, deja de contar como "mi equipo" de ahora en más, igual que si alguien se suma.
// Mismo patrón de consulta que users/role.service.js#updateRoleDefinition.
async function _cobranzaTeamAuth0Subs() {
  const { User } = _postgresModels();
  const rows = await User.findAll({ where: { role: 'cobranza' }, attributes: ['auth0Sub'], raw: true });
  return rows.map((u) => u.auth0Sub ?? u.auth0_sub).filter(Boolean);
}

// Valor que nunca matchea un auth0Sub real — se usa cuando BANKS_COBRANZA_ALL debe
// restringir a "mi equipo" pero ese equipo (o la intersección con ?userIds= pedido a
// mano) da vacío. CRÍTICO: un array vacío NO sirve para esto — _matchScopeUserId()
// (bank-indicadores.service.js) trata `[]` como "sin filtro" (longitud 0 → undefined),
// o sea que un array vacío abriría la vista a TODOS en vez de a NADIE. Con este sentinel,
// el `$in` de Mongo no matchea ningún documento real, logrando el "nadie" que sí se busca.
const SIN_COINCIDENCIA = '__sin-coincidencia-cobranza-team__';

// Dashboard de Cobranza (2026-09-17): mismo criterio de scope que
// collection-request.routes.js#_resolveScopeUserId (admin ve todo el equipo o acota vía
// ?userIds=, cualquier otro rol queda forzado a lo propio), pero resuelto vía PERMISO
// (BANKS_CONFIG) en vez de comparar `req.user.role === 'admin'` a mano — este archivo YA usa
// exactamente ese permiso para la misma distinción "equipo completo vs. scope propio" en
// /cards, /stats y /years (ver hasFullAccess ahí), así que se reusa el mismo criterio en vez
// de introducir un chequeo de rol literal que no existe en ningún otro lado de este router.
// `String(...)` antes de `.split(',')` neutraliza una posible inyección de objeto de
// Express/qs (`?userIds[a]=x`), mismo cuidado que el helper equivalente de collection-requests.
//
// `hasConfigAccess` = acceso total sin fronteras (admin real, vía BANKS_CONFIG): respeta
// ?userIds= tal cual, sin cruzar contra ningún rol — esto NO cambió.
// `hasCobranzaAllAccess` (sin config) = acotado SIEMPRE a `_cobranzaTeamAuth0Subs()`, incluso
// si ?userIds= pide a alguien fuera de ese equipo (no hay forma de saltarse la frontera
// pidiendo el id a mano).
async function _resolverScopeUserIdBancos(req, hasConfigAccess, hasCobranzaAllAccess) {
  if (!hasConfigAccess && !hasCobranzaAllAccess) return req.user._id;

  const userIds = String(req.query.userIds || '').split(',').map(s => s.trim()).filter(Boolean);

  if (hasConfigAccess) return userIds.length ? userIds : undefined;

  const equipo = await _cobranzaTeamAuth0Subs();
  const scope = userIds.length ? userIds.filter((id) => equipo.includes(id)) : equipo;
  return scope.length ? scope : [SIN_COINCIDENCIA];
}

// GET /api/banks/indicadores — tiempo de identificación (dashboard de Bancos). Acceso
// completo (equipo entero, o acotado a ?userIds= elegidos a mano — dashboard de Cobranza)
// con BANKS_CONFIG O con BANKS_COBRANZA_ALL (2026-09-23, permiso nuevo — pensado para dar
// esta visibilidad puntual, vía extraPermissions, sin desbloquear el resto de lo que
// BANKS_CONFIG permite). Sin ninguno de los dos, forzado al propio usuario — ver
// bank-indicadores.service.js#getIndicadoresIdentificacion para el criterio completo del
// scope y por qué el backlog nunca se acota.
router.get('/indicadores', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, categoria, year, month, fechaInicio, fechaFin } = req.query;
  const hasConfigAccess = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_CONFIG, req.user.extraPermissions);
  const hasCobranzaAllAccess = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_COBRANZA_ALL, req.user.extraPermissions);
  const scopeUserId = await _resolverScopeUserIdBancos(req, hasConfigAccess, hasCobranzaAllAccess);
  res.json(await indicadoresService.getIndicadoresIdentificacion({ banco, categoria, year, month, fechaInicio, fechaFin, scopeUserId }));
}));

// GET /api/banks/cortes — control periódico de conciliación (2026-10-02): rezagados,
// nuevos depósitos del periodo e identificados en el periodo (separados por origen).
// `rezagados`/`nuevos.total`/`pendientes`/`otros` siguen sin scope de usuario (control de
// EQUIPO completo, no de desempeño individual). `periodo` lo decide el FRONTEND según el rol
// (semanal para cobranza, mensual para contabilidad) — mismo criterio ya usado para la
// visibilidad de pestañas del carousel de Bancos: es una decisión de UX, no de permisos, así
// que el backend no la fuerza por rol (cualquiera con BANKS_READ puede pedir cualquier
// periodo explícitamente).
//
// `nuevos.identificado` e `identificadosEnPeriodo` SÍ se acotan por rol (2026-10-09, pedido
// explícito del usuario: el corte de cobranza mezclaba identificaciones de contabilidad y
// viceversa) — `rolEquipo` viaja al service como `req.user.role`, o `null` para BANKS_CONFIG
// (admin ve el total real cruzando todos los roles, mismo criterio que el resto de este
// router). Ver bank-indicadores.service.js#getCorteConciliacion para el detalle completo.
router.get('/cortes', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { periodo, banco, fechaInicio, fechaFin } = req.query;
  const hasConfigAccess = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_CONFIG, req.user.extraPermissions);
  const rolEquipo = hasConfigAccess ? null : req.user.role;
  res.json(await indicadoresService.getCorteConciliacion({ periodo, banco: banco || null, fechaInicio, fechaFin, rolEquipo }));
}));

// GET /api/banks/cortes/periodo-rol — qué periodo ve el usuario autenticado y si puede
// alternar (2026-10-05, configurable desde Configuraciones Globales — ver
// bank-indicadores.service.js#getPeriodoCortePorRol). Mismo permiso que /cortes: esto decide
// la UX del toggle, no un acceso distinto a la data.
router.get('/cortes/periodo-rol', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  res.json(await indicadoresService.getPeriodoCortePorRol(req.user.role));
}));

// GET /api/banks/cortes/resolucion — ledger de resolución del backlog, corte a corte (semanal,
// 2026-10-30, ver JSDoc de getProgresoResolucionPorCorte/_calcularLedgerBacklog): iniciales +
// nuevos − identificados = total por cada corte, total que pasa a ser `iniciales` del siguiente.
// Mismo permiso. `mesOrigen` (YYYY-MM) acota el ledger a lo cargado ese mes (drill-down "cómo
// bajó agosto corte a corte"). Siempre semanal — no pasa por getPeriodoCortePorRol
// (infraestructura de periodo mensual dejada dormida a propósito, este chart nunca dependió de
// ella).
router.get('/cortes/resolucion', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, mesOrigen, desde, hasta, cantidad } = req.query;
  res.json(await indicadoresService.getProgresoResolucionPorCorte({ banco: banco || null, mesOrigen, desde, hasta, cantidad: cantidad ? Number(cantidad) : undefined }));
}));

// GET /api/banks/cortes/ledger-diario — mismo ledger que /cortes/resolucion pero por DÍA en vez
// de por semana (2026-10-30, pedido explícito del usuario: "nuevos" son los depósitos del día; lo
// no resuelto pasa a ser "iniciales" del día siguiente). A diferencia del semanal, el día de HOY
// SÍ se incluye (periodo en curso). Mismo permiso/`mesOrigen`.
router.get('/cortes/ledger-diario', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, mesOrigen, desde, hasta, cantidad } = req.query;
  res.json(await indicadoresService.getLedgerDiario({ banco: banco || null, mesOrigen, desde, hasta, cantidad: cantidad ? Number(cantidad) : undefined }));
}));

// GET /api/banks/cortes/ledger-mensual — mismo ledger que /cortes/resolucion pero por MES en vez
// de por semana (2026-10-30, reemplaza al corte semanal para este dashboard — pedido explícito
// del usuario tras ver un mockup de referencia: la comparativa corte-a-corte que importa es mes a
// mes). El mes EN CURSO SÍ se incluye, en vivo. Mismo permiso/`mesOrigen`.
router.get('/cortes/ledger-mensual', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, mesOrigen, desde, hasta, cantidad } = req.query;
  res.json(await indicadoresService.getLedgerMensual({ banco: banco || null, mesOrigen, desde, hasta, cantidad: cantidad ? Number(cantidad) : undefined }));
}));

// GET /api/banks/cortes/ledger-por-hora — mismo ledger, por HORA, de un día (2026-10-30,
// monitoreo en tiempo real). Sin `fecha`: hoy en vivo. Con `fecha` (YYYY-MM-DD): ese día, cerrado
// — tab "Ayer" del dashboard. Mismo permiso.
router.get('/cortes/ledger-por-hora', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, fecha } = req.query;
  res.json(await indicadoresService.getLedgerPorHora({ banco: banco || null, fecha }));
}));

// GET /api/banks/cortes/ultimos-movimientos — feed de actividad reciente (2026-10-30, "Últimos
// movimientos" del dashboard de Día actual): cargados y identificados más recientes, combinados.
// Mismo permiso.
router.get('/cortes/ultimos-movimientos', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, limit } = req.query;
  res.json(await indicadoresService.getUltimosMovimientos({ banco: banco || null, limit: limit ? Number(limit) : undefined }));
}));

// GET /api/banks/cortes/antiguedad — antigüedad del backlog de depósitos no identificados y
// completamente vacíos (sin ninguna CxC vinculada), en 4 rangos fijos de días desde la fecha del
// depósito hasta un corte (2026-11-06, pedido explícito del usuario tras revisar un mockup de
// referencia). `fecha` (YYYY-MM-DD, opcional, default hoy) pide el corte de UN día puntual;
// `anio` (YYYY) pide los 12 cortes de fin de mes de ese año (segunda ronda, 2026-11-06: el
// usuario pidió poder ver cómo se fueron cerrando los meses/años, no solo el día de hoy) — `anio`
// gana si viene junto con `fecha`. Mismo permiso.
router.get('/cortes/antiguedad', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, fecha, anio } = req.query;
  if (anio) {
    res.json(await indicadoresService.getAntiguedadDepositosPorAnio({ banco: banco || null, anio }));
    return;
  }
  res.json(await indicadoresService.getAntiguedadDepositos({ banco: banco || null, fecha: fecha || null }));
}));

// GET /api/banks/cortes/antiguedad-por-dia — serie diaria de Antigüedad del mes EN CURSO (día 1
// hasta hoy) + cierre del mes anterior, para el gráfico apilado "cómo avanza la distribución día a
// día" (2026-11-12, pedido explícito del usuario). Mismo permiso.
router.get('/cortes/antiguedad-por-dia', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco } = req.query;
  res.json(await indicadoresService.getAntiguedadPorDiaMesActual({ banco: banco || null }));
}));

// GET /api/banks/cortes/tiempo-identificacion — mediana y percentil 90 (en HORAS HÁBILES, ver
// horasHabilesEntre()) del tiempo que tarda un depósito en identificarse. Rescopeado 2026-11-25:
// ya NO es sobre todos los identificados — es solo sobre los depósitos con código de cliente
// detectado (ver BankMovementClienteCodigoMatch), decisión explícita del usuario. Mismo permiso
// que el resto de /cortes, misma firma de respuesta (el rescoping es transparente para el
// frontend). Reescalado de días a horas hábiles el mismo día (ver JSDoc en el servicio) para ser
// comparable contra /cortes/tiempo-identificacion-cobranza de abajo en el mismo modal.
router.get('/cortes/tiempo-identificacion', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco } = req.query;
  res.json(await indicadoresService.getTiempoIdentificacionGlobal(banco || null));
}));

// GET /api/banks/cortes/tiempo-identificacion/periodo — serie mensual o semanal de
// mediana/p90/count en horas hábiles (2026-11-25, tercera métrica del modal de tiempo de
// identificación, misma población restringida que la ruta de arriba). `granularidad`: 'mensual'
// (default) | 'semanal'.
router.get('/cortes/tiempo-identificacion/periodo', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, granularidad } = req.query;
  res.json(await indicadoresService.getTiempoIdentificacionPorPeriodo({
    banco: banco || null,
    granularidad: granularidad === 'semanal' ? 'semanal' : 'mensual',
  }));
}));

// GET /api/banks/cortes/tiempo-identificacion-cobranza — escenario hermano de la ruta de arriba
// (2026-11-25): mismas horas hábiles, pero sobre TODOS los depósitos identificados del banco, sin
// filtro de código de cliente, ancla en `createdAt` (cuándo entró a Numo) — ver JSDoc de
// getTiempoIdentificacionCobranzaGlobal(). Mismo permiso que el resto de /cortes.
router.get('/cortes/tiempo-identificacion-cobranza', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco } = req.query;
  res.json(await indicadoresService.getTiempoIdentificacionCobranzaGlobal(banco || null));
}));

// GET /api/banks/cortes/tiempo-identificacion-cobranza/periodo — serie mensual o semanal del
// escenario Cobranza. `granularidad`: 'mensual' (default) | 'semanal'.
router.get('/cortes/tiempo-identificacion-cobranza/periodo', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, granularidad } = req.query;
  res.json(await indicadoresService.getTiempoIdentificacionCobranzaPorPeriodo({
    banco: banco || null,
    granularidad: granularidad === 'semanal' ? 'semanal' : 'mensual',
  }));
}));

// GET /api/banks/cortes/descargar — Excel de TODO el panel de Cortes (Mensual/Diario/Antigüedad
// en 3 hojas, 2026-11-06, pedido explícito del usuario: un solo botón de exportar, no uno por
// tab). Cada llamada deja un registro en el historial de descargas (ver
// buildReporteCortes/listarDescargasCorte). Mismo permiso.
router.get('/cortes/descargar', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco } = req.query;
  const buffer = await indicadoresService.buildReporteCortes({
    banco: banco || null,
    usuario: { userId: req.user._id, nombre: req.user.nombre },
  });
  const fecha = new Date().toISOString().slice(0, 10);
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="Cortes-${fecha}.xlsx"`);
  res.send(buffer);
}));

// GET /api/banks/cortes/descargas — historial de descargas de Cortes, con el delta de
// "depósitos no identificados" contra la descarga anterior del mismo banco (2026-11-06). Mismo
// permiso.
router.get('/cortes/descargas', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco } = req.query;
  res.json(await indicadoresService.listarDescargasCorte({ banco: banco || null }));
}));

// GET /api/banks/cortes/descargas/:id/descargar — vuelve a bajar el archivo real de una fila del
// historial (2026-11-06, pedido explícito del usuario: el historial solo mostraba el delta de
// backlog, no permitía recuperar el Excel de un punto pasado). 400 si esa descarga en particular
// no se pudo subir a Drive en su momento (ver buildReporteCortes) — no es un error del cliente,
// pero tampoco hay nada que servir. Mismo permiso.
router.get('/cortes/descargas/:id/descargar', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { buffer, filename } = await indicadoresService.descargarReporteCorteHistorico(req.params.id);
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
  res.send(buffer);
}));

// GET /api/banks/cortes/identificados-detalle — drill-down de exportación (2026-12-01, pedido
// explícito del usuario): Excel con el detalle exacto de movimientos detrás de la celda
// "Identificados" de UNA fila puntual de Mensual/Diario (pasada o en curso). Mismo permiso que
// el resto de /cortes/*. No deja registro en CorteDescarga — ese historial es solo del Excel
// completo del panel (buildReporteCortes), este es un drill-down puntual, fuera de ese alcance.
router.get('/cortes/identificados-detalle', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, granularidad, periodo } = req.query;
  const buffer = await indicadoresService.buildReporteIdentificadosDetalle({
    banco: banco || null, granularidad, periodo,
  });
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="Identificados-${granularidad}-${periodo}.xlsx"`);
  res.send(buffer);
}));

// GET /api/banks/cortes/reporte — Excel descargable del corte (2026-10-02), con el detalle
// de movimientos involucrados. Mismo permiso/criterio que /indicadores/reporte: es la MISMA
// data ya visible en pantalla (incluido el scope por rol de /cortes, 2026-10-09), solo en
// formato descargable.
router.get('/cortes/reporte', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { periodo, banco, fechaInicio, fechaFin } = req.query;
  const hasConfigAccess = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_CONFIG, req.user.extraPermissions);
  const rolEquipo = hasConfigAccess ? null : req.user.role;
  const buffer = await indicadoresService.buildReporteCorte({ periodo, banco: banco || null, fechaInicio, fechaFin, rolEquipo });
  const fecha = new Date().toISOString().slice(0, 10);
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="Corte-Conciliacion-${fecha}.xlsx"`);
  res.send(buffer);
}));

// GET /api/banks/indicadores/reporte — Excel descargable del dashboard de Cobranza
// (2026-09-18). Mismo permiso que /indicadores (BANKS_READ), NO BANKS_EXPORT ni un permiso
// nuevo: es la MISMA data que ya se ve en pantalla, respetando el MISMO scope
// (_resolverScopeUserIdBancos, ahora también desbloqueable con BANKS_COBRANZA_ALL además de
// BANKS_CONFIG) — solo en formato descargable, no un dump nuevo de información sensible que
// amerite un permiso más alto.
router.get('/indicadores/reporte', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco, categoria, year, month, fechaInicio, fechaFin } = req.query;
  const hasConfigAccess = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_CONFIG, req.user.extraPermissions);
  const hasCobranzaAllAccess = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_COBRANZA_ALL, req.user.extraPermissions);
  const scopeUserId = await _resolverScopeUserIdBancos(req, hasConfigAccess, hasCobranzaAllAccess);
  const buffer = await indicadoresService.buildReporteIdentificacion({ banco, categoria, year, month, fechaInicio, fechaFin, scopeUserId });
  const fecha = new Date().toISOString().slice(0, 10);
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="Cobranza-Identificacion-${fecha}.xlsx"`);
  res.send(buffer);
}));

// GET /api/banks/indicadores/usuarios-con-identificaciones — auth0Subs de usuarios con
// actividad REAL de identificación (cualquier vía), para poblar el filtro de "elegí a quién
// ver" del dashboard de Cobranza — mismo permiso que /indicadores, no es un dato sensible
// propio de admin.
//
// Con BANKS_CONFIG: lista completa sin filtrar por rol (igual que siempre — admin ve el
// historial real completo, incluyendo gente que cambió de rol, ver
// bank-indicadores.service.js#listUsuariosConIdentificaciones).
// Con BANKS_COBRANZA_ALL sin config (2026-10-09): se cruza contra `_cobranzaTeamAuth0Subs()`
// para que el <select> no ofrezca gente de otros roles que después el scope igual bloquearía
// — si no se cruzara acá, alguien podría elegir manualmente a un usuario de contabilidad en
// el dropdown y ver "0 resultados" sin entender por qué.
router.get('/indicadores/usuarios-con-identificaciones', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const hasConfigAccess = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_CONFIG, req.user.extraPermissions);
  const todos = await indicadoresService.listUsuariosConIdentificaciones();
  if (hasConfigAccess) return res.json({ userIds: todos });

  const hasCobranzaAllAccess = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_COBRANZA_ALL, req.user.extraPermissions);
  if (!hasCobranzaAllAccess) return res.json({ userIds: todos });

  const equipo = await _cobranzaTeamAuth0Subs();
  res.json({ userIds: todos.filter((id) => equipo.includes(id)) });
}));

// GET /api/banks/categories?banco=BBVA  (banco opcional; sin banco → todos)
router.get('/categories', authenticate, asyncHandler(async (req, res) => {
  res.json(await service.listCategories(req.query.banco ?? null));
}));

// GET /api/banks/identificadores?banco=BBVA  (banco opcional; sin banco → todos)
router.get('/identificadores', authenticate, asyncHandler(async (req, res) => {
  res.json(await service.listIdentificadores(req.query.banco ?? null));
}));

// GET /api/banks/movements/export  — descarga Excel respetando filtros activos
router.get('/movements/export', authenticate, permit(PERMISSIONS.BANKS_EXPORT), asyncHandler(async (req, res) => {
  const query = { ...req.query };
  // Reporte de movimientos: todas las opciones (retiros, "otros"/"reclasificado",
  // identificadoPor de cualquier usuario) disponibles sin restricción por rol —
  // a diferencia del listado principal (GET /movements), que sigue restringido.
  // Ocultamiento por rol (regla 'ocultar' con ocultarRoles): independiente de banks:config
  // — solo banks:admin o banks:ocultar-roles:bypass ven movimientos ocultos para otros
  // roles. Se sobreescribe siempre para que el cliente no pueda mandar su propio
  // rolActual y saltarse el filtro.
  const hasAdminAccess = await hasOcultoRolesBypass(req.user);
  query.rolActual = hasAdminAccess ? null : req.user.role;
  const buffer = await service.exportMovements(query);
  const banco  = req.query.banco || 'movimientos';
  const fecha  = new Date().toISOString().slice(0, 10);
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="movimientos-${banco}-${fecha}.xlsx"`);
  res.send(Buffer.from(buffer));
}));

// GET /api/banks/movements
router.get('/movements', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  let query = { ...req.query };
  const hasFullAccess = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_CONFIG, req.user.extraPermissions);
  if (!hasFullAccess) {
    // banks:cobranza:identificados:all (2026-09-30, permiso nuevo, separado de
    // banks:cobranza:all a propósito): sube el scope de identificado a ALL por persona, sin
    // pasar por banks:config completo ni por movementScope del rol (que sigue fijo en rbac.js
    // para retrocompatibilidad de roles que no reciban este permiso).
    const hasIdentificadosAll = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_COBRANZA_IDENTIFICADOS_ALL, req.user.extraPermissions);
    const scope = hasIdentificadosAll ? MOVEMENT_SCOPE.ALL : getMovementScope(req.user.role);
    if (query.movId) {
      // Navegación directa por ID (OCR → depósito): se respeta el scope sin
      // forzar el default de status/tipo, para no ocultar depósitos que aún no
      // se han identificado. 'otros' nunca es visible; con scope OWN, un
      // movimiento identificado solo se ve si es PROPIO (los ajenos quedan
      // fuera). Antes `movId` saltaba TODA restricción — era un IDOR: con el
      // ObjectId se leía cualquier movimiento (2026-10-19, auditoría).
      query.excluirOtros = '1';
      if (scope === MOVEMENT_SCOPE.OWN) query.soloPropioONoIdentificado = req.user._id;
    } else {
      const { query: restricted, empty } = applyMovementRestrictions(query, req.user._id, { scope });
      if (empty) {
        return res.json({ data: [], pagination: { total: 0, page: 1, limit: Number(query.limit) || 50, pages: 0 } });
      }
      query = restricted;
    }
  }
  // Ocultamiento por rol (regla 'ocultar' con ocultarRoles): independiente de banks:config
  // — solo banks:admin o banks:ocultar-roles:bypass ven movimientos ocultos para otros
  // roles. Se sobreescribe siempre para que el cliente no pueda mandar su propio
  // rolActual y saltarse el filtro.
  const hasAdminAccess = await hasOcultoRolesBypass(req.user);
  query.rolActual = hasAdminAccess ? null : req.user.role;
  res.json(await service.listMovements(query));
}));

// GET /api/banks/summary
router.get('/summary', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { fechaInicio, fechaFin } = req.query;
  res.json(await service.getSummary(fechaInicio, fechaFin));
}));

// GET /api/banks/stats — conteos por estado con filtro de año/mes/banco opcional, restringido por rol
router.get('/stats', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { year, month, banco } = req.query;
  const hasFullAccess  = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_CONFIG, req.user.extraPermissions);
  const hasAdminAccess = await hasOcultoRolesBypass(req.user);
  // Mismo criterio que /cards: "Identificados" del dashboard es de todo el equipo, no solo del
  // usuario logueado, aunque su rol tenga scope OWN en la tabla de movimientos.
  const restrictions = hasFullAccess ? null : { scope: MOVEMENT_SCOPE.ALL, userId: req.user._id };
  const rolActual     = hasAdminAccess ? null : req.user.role;
  res.json(await service.getStatusStats(year, month, restrictions, rolActual, banco || null));
}));

// GET /api/banks/years — años con al menos un movimiento, opcionalmente acotado a un banco.
// 2026-07-31: separado de /stats para que el combo de año del dashboard no pague la agregación
// completa de estadísticas solo para descartarla — mismo criterio de restricciones/rol que /stats.
router.get('/years', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { banco } = req.query;
  const hasFullAccess  = await rbacStore.hasPermission(req.user.role, PERMISSIONS.BANKS_CONFIG, req.user.extraPermissions);
  const hasAdminAccess = await hasOcultoRolesBypass(req.user);
  const restrictions = hasFullAccess ? null : { scope: MOVEMENT_SCOPE.ALL, userId: req.user._id };
  const rolActual     = hasAdminAccess ? null : req.user.role;
  res.json({ years: await service.getAvailableYears(banco || null, rolActual, restrictions) });
}));

// POST /api/banks/upload
router.post('/upload',
  authenticate,
  permit('banks:import'),
  upload.single('excelFile'),
  asyncHandler(async (req, res) => {
    if (!req.file) return res.status(400).json({ error: 'No se envió ningún archivo Excel' });
    const result = await service.importFile(req.file.buffer, req.body.banco, req.user._id, { auth0Sub: req.user._id, nombre: req.user.nombre, filename: req.file.originalname });
    res.status(207).json(result);
    // Reportes › Cuentas y clientes (2026-12-14): con depósitos nuevos, su venta sugerida se
    // calcula en segundo plano al momento (sin esperar la vuelta de cada 2 h). No frena la respuesta.
    if (result?.importados > 0) {
      require('../cuentas-clientes/cuentas-clientes.service').calcularTrasCarga(`tras cargar ${req.body.banco || 'estado de cuenta'}`);
    }
  }),
);

// POST /api/banks/import-individual
router.post(
  '/import-individual',
  authenticate,
  permit('banks:import'),
  asyncHandler(async (req, res) => {
    const { movimiento, banco } = req.body;

    if (!movimiento) {
      return res.status(400).json({ error: 'No se envió el movimiento' });
    }

    const result = await service.importIndividual(
      movimiento,
      banco,
      req.user._id,
      { auth0Sub: req.user._id }
    );

    res.status(201).json(result);
  })
);

// PATCH /api/banks/movements/:id/ficha  — requiere permiso banks:ficha (contabilidad y admin)
router.patch('/movements/:id/ficha',
  authenticate,
  permit('banks:ficha'),
  asyncHandler(async (req, res) => {
    res.json(await service.setFicha(req.params.id, req.body.ficha, req.user));
  }),
);

// DELETE /api/banks/movements/:id/ficha  — requiere permiso banks:ficha; el service valida autoría
router.delete('/movements/:id/ficha',
  authenticate,
  permit('banks:ficha'),
  asyncHandler(async (req, res) => {
    res.json(await service.deleteFicha(req.params.id, req.user));
  }),
);

// PATCH /api/banks/movements/:id/justificacion-manual — nota de auditoría para un retiro ya
// 'conciliado' en Fase A sin CxC/ficha que lo respalde (pedido explícito del usuario,
// 2026-12-22). Mismo permiso que ficha (banks:ficha): misma audiencia que ya deja
// constancia manual sobre un movimiento.
router.patch('/movements/:id/justificacion-manual',
  authenticate,
  permit('banks:ficha'),
  asyncHandler(async (req, res) => {
    res.json(await service.setJustificacionManual(req.params.id, req.body.nota, req.user));
  }),
);

// DELETE /api/banks/movements/:id/justificacion-manual — el service valida autoría (admin o autor)
router.delete('/movements/:id/justificacion-manual',
  authenticate,
  permit('banks:ficha'),
  asyncHandler(async (req, res) => {
    res.json(await service.deleteJustificacionManual(req.params.id, req.user));
  }),
);

// POST /api/banks/movements/:id/ficha/imagen — adjunta la foto/documento de respaldo del
// depósito a Drive. CORRECCIÓN 2026-09-04 (pedido explícito del usuario): independiente de
// la ficha — ya no exige que exista una ficha registrada primero (el nombre en Drive usa
// mov.folio, el consecutivo de NUMO, no el campo `ficha`), y ya no restringe por autoría de
// ficha (no tendría sentido sin autor todavía). El permiso de ruta ya es el único candado.
router.post('/movements/:id/ficha/imagen',
  authenticate,
  permit('banks:ficha'),
  uploadFichaImagen.single('imagen'),
  asyncHandler(async (req, res) => {
    if (!req.file) throw new BadRequestError('No se recibió ningún archivo.');
    res.json(await service.adjuntarImagenFicha(req.params.id, req.file));
  }),
);

// DELETE /api/banks/movements/:id/ficha/imagen — quita el documento de respaldo, sin tocar
// el folio/ficha (pedido explícito del usuario, 2026-09-04: corregir un archivo adjuntado
// por error no debería obligar a borrar y volver a registrar la ficha entera).
router.delete('/movements/:id/ficha/imagen',
  authenticate,
  permit('banks:ficha'),
  asyncHandler(async (req, res) => {
    res.json(await service.quitarImagenFicha(req.params.id));
  }),
);

// GET /api/banks/movements/:id/ficha/imagen — imagen/PDF de respaldo de la ficha, proxy
// autenticado (el archivo vive en Drive, nunca se expone un link público). Permiso
// banks:read (no banks:ficha) — mismo criterio de visibilidad que el chip "Ficha X" en sí,
// que ya se muestra a cualquiera que pueda ver el movimiento, tenga o no banks:ficha.
router.get('/movements/:id/ficha/imagen', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  const { data, mimetype } = await service.obtenerImagenFicha(req.params.id);
  res.set('Content-Type', mimetype || 'application/octet-stream');
  res.set('Content-Disposition', 'inline; filename="ficha"');
  res.send(data);
}));

// GET /api/banks/cfdis/buscar — busca CFDIs por serie/folio, SOLO source='ERP'
// (colección `cfdis`, modelo del dominio visor — cross-domain, mismo patrón ya
// usado por cfdi-poliza-generator.service.js). Usada por el input nuevo de la
// sección de ficha del modal ERP (2026-08-07, permiso propio banks:cfdi:read,
// sin asignar a ningún rol todavía). Match exacto case-insensitive: son
// identificadores precisos, no texto libre — ninguno de los 2 params es
// obligatorio por sí solo, pero al menos uno debe venir para no traer la
// colección entera.
//
// CORRECCIÓN 2026-08-12: la primera versión usaba regex `^...$` con flag `i` — Mongo NO
// puede usar un índice B-tree normal para acotar un regex case-insensitive, así que caía
// en un scan completo (confirmado en producción: "operation exceeded time limit" contra
// maxTimeMS). Cambiado a igualdad exacta + `.collation({strength:2})`, respaldado por el
// índice parcial de CFDI.js (serie+folio, solo documentos source='ERP') — con esto Mongo
// SÍ puede resolver la búsqueda con un IXSCAN case-insensitive real.
router.get('/cfdis/buscar',
  authenticate,
  permit(PERMISSIONS.BANKS_CFDI_READ),
  asyncHandler(async (req, res) => {
    const serie = (req.query.serie ?? '').toString().trim();
    const folio = (req.query.folio ?? '').toString().trim();
    if (!serie && !folio) return res.json([]);

    const filter = { source: 'ERP' };
    if (serie) filter.serie = serie;
    if (folio) filter.folio = folio;

    // maxTimeMS se conserva como red de seguridad (evita retener una conexión del pool
    // compartido de Mongo si algo más deja de usar el índice), pero ya no es lo único que
    // sostiene la performance de esta búsqueda — ver índice parcial+collation en CFDI.js.
    const resultados = await CFDI.find(filter)
      .select('uuid serie folio fecha total')
      .collation({ locale: 'en', strength: 2 })
      .sort({ fecha: -1 })
      .limit(20)
      .maxTimeMS(5000)
      .lean();

    res.json(resultados);
  }),
);

// PATCH /api/banks/movements/:id/status
router.patch('/movements/:id/status',
  authenticate,
  permit('banks:update'),
  asyncHandler(async (req, res) => {
    res.json(await service.updateStatus(req.params.id, req.body.status, req.user));
  }),
);

router.patch('/movements/:id/categoria',
  authenticate,
  permit('banks:movement:categoria'),
  asyncHandler(async (req, res) => {
    res.json(await service.updateCategoria(req.params.id, req.body.categoria, req.user));
  })
)

// PATCH /api/banks/movements/categoria/bulk — recategorización manual masiva
router.patch('/movements/categoria/bulk',
  authenticate,
  permit('banks:movement:categoria'),
  asyncHandler(async (req, res) => {
    const { ids, categoria } = req.body;
    if (!Array.isArray(ids) || ids.length === 0) {
      return res.status(400).json({ error: 'Se requiere un array de IDs en body.ids' });
    }
    res.json(await service.bulkUpdateCategoria(ids, categoria ?? null, req.user));
  }),
);

// PATCH /api/banks/movements/:id/erp-ids  (remove individual)
// Bug real 2026-07-30: este endpoint es la ÚNICA acción real de "desvincular" (el botón
// del modal ERP solo edita el arreglo en memoria, ver erp-modal.component.ts) — estaba
// guardado con 'banks:update' en vez de 'banks:erp:unlink', contradiciendo el comentario
// explícito en rbac.js ("Restringido a admin — ningún otro rol puede eliminar una
// vinculación existente"). El frontend ya filtraba el botón por 'banks:erp:unlink'
// correctamente, así que este fix no cambia nada para roles existentes (nunca vieron el
// botón) — solo hace que otorgar el permiso extra realmente funcione, y cierra el hueco de
// que cualquiera con 'banks:update' pudiera desvincular llamando la API directo.
router.patch('/movements/:id/erp-ids',
  authenticate,
  permit('banks:erp:unlink'),
  asyncHandler(async (req, res) => {
    res.json(await service.updateErpIds(req.params.id, req.body.action, req.body.erpId, req.user));
  }),
);

// POST /api/banks/movements/:id/erp-ids/vincular  (alta de UNA sola CxC, quirúrgico)
// Pedido explícito del usuario (2026-12-22): "vincular/desvincular CxC desde Conciliación
// Manual", sin reusar erp-modal.component.ts (demasiado pesado/acoplado para esa vista) ni
// el PUT de arriba (reemplaza erpLinks completo -- inseguro desde una vista que solo tiene
// la proyección trimmed de conciliacion-real.service.js, ver comentario de
// vincularCxcPorSerieFolio en bank.service.js). Mismo criterio de permiso que el alta de
// setErpIds: 'banks:erp:link' O 'banks:cobro' (bug 2026-07-31) habilitan un alta.
router.post('/movements/:id/erp-ids/vincular',
  authenticate,
  asyncHandler(async (req, res) => {
    const puedeVincular =
      (await rbacStore.hasPermission(req.user?.role, 'banks:erp:link', req.user?.extraPermissions)) ||
      (await rbacStore.hasPermission(req.user?.role, 'banks:cobro', req.user?.extraPermissions));
    if (!puedeVincular) {
      return res.status(403).json({ error: 'No tienes permiso para vincular una CxC a este movimiento.' });
    }
    res.json(await service.vincularCxcPorSerieFolio(req.params.id, req.body.erpCxc, req.user));
  }),
);

// PUT /api/banks/movements/:id/erp-ids  (replace full array)
// Sin permit() propio a propósito: este PUT puede representar un alta (vincular —
// 'banks:erp:link' O 'banks:cobro', ver bug 2026-07-31 en setErpIds()) y/o una baja
// ('banks:erp:unlink') — no se puede saber acá en la ruta cuál de los dos es sin leer el
// movimiento actual primero, así que ambos chequeos viven dentro del servicio (mismo
// patrón ya usado en el resto del archivo para lógica condicional de alcance/permiso).
router.put('/movements/:id/erp-ids',
  authenticate,
  asyncHandler(async (req, res) => {
    await _recuperarFolioFiscalFaltante(req.body.erpLinks);
    res.json(await service.setErpIds(req.params.id, req.body.erpLinks, req.user));
  }),
);

// PATCH /api/banks/movements/:id/ficha-efectivo-ids  (remove individual)
// arquitectura-erp-modal-fichas-efectivo (2026-12-17): mismo criterio de permiso que
// PATCH .../erp-ids — 'banks:erp:unlink' es quien puede eliminar una vinculación existente.
router.patch('/movements/:id/ficha-efectivo-ids',
  authenticate,
  permit('banks:erp:unlink'),
  asyncHandler(async (req, res) => {
    res.json(await service.updateFichaEfectivoIds(req.params.id, req.body.action, req.body.fichaEfectivoId, req.user));
  }),
);

// PUT /api/banks/movements/:id/ficha-efectivo-ids  (replace full array)
// Sin permit() propio, mismo motivo que PUT .../erp-ids: el alta ('banks:erp:link' o
// 'banks:cobro') y la baja ('banks:erp:unlink') se resuelven dentro del servicio porque
// depende de comparar contra el estado actual del movimiento.
router.put('/movements/:id/ficha-efectivo-ids',
  authenticate,
  asyncHandler(async (req, res) => {
    res.json(await service.setFichaEfectivoIds(req.params.id, req.body.fichaEfectivoIds, req.user));
  }),
);

// Best-effort 2026-07-31 (mismo bug de fondo que en Solicitudes de Cobro, ver
// collection-request.service.js#identificar paso 2b): el panel de cobros manual
// (cobro-panel.component.ts + erp-modal.component.ts#confirmErp) arma erpLinks con el
// folioFiscal que ya tenía CACHEADO en el navegador desde que se buscó/paginó la CxC — si
// Kore timbra el CFDI entre esa búsqueda y el clic en "Aplicar Cobro"/"Guardar", ese
// folioFiscal llega null y se queda así para siempre (ventana normalmente de segundos/
// minutos, mucho más chica que en Solicitudes de Cobro, pero el mismo hueco). Antes de
// persistir, se reintenta por cada link sin folioFiscal que sí traiga serie+folioExterno.
// Nunca bloquea el guardado: si el ERP no responde o no lo encuentra, sigue sin ese dato.
async function _recuperarFolioFiscalFaltante(erpLinks) {
  if (!Array.isArray(erpLinks)) return;
  for (const link of erpLinks) {
    if (!link || link.folioFiscal || !link.serie || !link.folioExterno) continue;
    const rango = erpRoutes._rangoDesdeFollo(link.folioExterno);
    if (!rango) continue;
    try {
      const { raw } = await erpRoutes._sincronizarConRetry({
        serieExterna: link.serie, folioExterno: String(link.folioExterno),
        fechaDesde: rango.fechaDesde, fechaHasta: rango.fechaHasta,
      });
      const encontrada = raw.find(c =>
        String(c.folioExterno) === String(link.folioExterno) && String(c.serieExterna) === String(link.serie),
      );
      if (encontrada?.folioFiscal) link.folioFiscal = encontrada.folioFiscal;
    } catch (err) {
      logger.warn(`[banks] PUT erp-ids: no se pudo recuperar folioFiscal para erpId=${link.erpId} vía /cuentas-pendientes (se continúa sin él): ${err.message}`);
    }
  }
}

// ── Reglas de categorización ─────────────────────────────────────────────────

// GET /api/banks/rules?banco=BBVA
router.get('/rules', authenticate, asyncHandler(async (req, res) => {
  if (!req.query.banco) return res.status(400).json({ error: 'banco requerido' });
  res.json(await rulesService.listRules(req.query.banco));
}));

// POST /api/banks/rules
router.post('/rules',
  authenticate, permit('banks:rules'),
  asyncHandler(async (req, res) => {
    const { banco, ...data } = req.body;
    if (!banco) return res.status(400).json({ error: 'banco requerido' });
    res.status(201).json(await rulesService.createRule(banco, data));
  }),
);

// PUT /api/banks/rules/reorder
router.put('/rules/reorder',
  authenticate, permit('banks:rules'),
  asyncHandler(async (req, res) => {
    res.json(await rulesService.reorderRules(req.body.ids));
  }),
);

// PUT /api/banks/rules/:id
router.put('/rules/:id',
  authenticate, permit('banks:rules'),
  asyncHandler(async (req, res) => {
    res.json(await rulesService.updateRule(req.params.id, req.body));
  }),
);

// DELETE /api/banks/rules/:id
router.delete('/rules/:id',
  authenticate, permit('banks:rules'),
  asyncHandler(async (req, res) => {
    res.json(await rulesService.deleteRule(req.params.id));
  }),
);

// POST /api/banks/rules/apply
router.post('/rules/apply',
  authenticate, permit('banks:rules'),
  asyncHandler(async (req, res) => {
    const { banco, soloSinCategoria = false } = req.body;
    if (!banco) return res.status(400).json({ error: 'banco requerido' });
    res.json(await rulesService.applyRules(banco, soloSinCategoria));
  }),
);

// POST /api/banks/auxiliar/import
router.post('/auxiliar/import',
  authenticate,
  permit('banks:import'),
  upload.single('excelFile'),
  asyncHandler(async (req, res) => {
    if (!req.file) return res.status(400).json({ error: 'No se envió ningún archivo Excel' });
    const result = await parseAuxiliaryFile(req.file.buffer);
    res.status(207).json(result);
  }),
);

// POST /api/banks/auxiliar/aplicar  — cruza catálogo con movimientos
router.post('/auxiliar/aplicar',
  authenticate,
  permit('banks:update'),
  asyncHandler(async (_req, res) => {
    const result = await applyAuxiliaryMatching();
    res.json(result);
  }),
);

// GET /api/banks/auxiliar/clientes  — resumen agrupado por cliente
router.get('/auxiliar/clientes',
  authenticate,
  permit(PERMISSIONS.BANKS_READ),
  asyncHandler(async (req, res) => {
    const result = await resumenAuxiliarClientes(req.query);
    res.json(result);
  }),
);

// GET /api/banks/auxiliar/movimientos  — lista paginada de movimientos identificados.
// Vista de conciliación contable: cruza TODOS los usuarios a propósito (mismo criterio
// que /stats, ver comentario más abajo) — no se restringe por "solo lo mío", pero sí se
// le aplican los mismos filtros de ocultamiento que /movements (oculto + ocultoRoles),
// calculados siempre del lado del servidor para que el cliente no pueda saltárselos.
router.get('/auxiliar/movimientos',
  authenticate,
  permit(PERMISSIONS.BANKS_READ),
  asyncHandler(async (req, res) => {
    const hasAdminAccess = await hasOcultoRolesBypass(req.user);
    const rolActual = hasAdminAccess ? null : req.user.role;
    const result = await listMovimientosAuxiliar({ ...req.query, rolActual });
    res.json(result);
  }),
);

// GET /api/banks/config/:banco
router.get('/config/:banco', authenticate, permit(PERMISSIONS.BANKS_READ), asyncHandler(async (req, res) => {
  res.json(await service.getConfig(req.params.banco));
}));

// PATCH /api/banks/config/:banco
router.patch('/config/:banco',
  authenticate,
  permit('banks:config'),
  asyncHandler(async (req, res) => {
    res.json(await service.saveConfig(req.params.banco, req.body));
  }),
);

// POST /api/banks/config/:banco/saldo-inicial  — registro único, solo admin
router.post('/config/:banco/saldo-inicial',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    const monto = Number(req.body.monto);
    if (isNaN(monto)) return res.status(400).json({ error: 'monto debe ser un número' });
    const cfg = await service.setSaldoInicial(req.params.banco, monto);
    res.json({
      banco:                 req.params.banco,
      saldoInicial:          Number(cfg.saldoInicial),
      saldoInicialFechaCorte: cfg.saldoInicialFechaCorte,
    });
  }),
);

// Mutex: impide que dos cargas de Excel corran en paralelo y generen escrituras
// duplicadas sobre los mismos movimientos. Comportamiento idéntico al del motor ERP.
let autMatchRunning = false;

// POST /api/banks/autorizaciones/match  — match por número de autorización (vía Excel)
router.post('/autorizaciones/match',
  authenticate,
  permit('banks:import'),
  upload.single('excelFile'),
  asyncHandler(async (req, res) => {
    if (autMatchRunning) {
      return res.status(409).json({ error: 'Ya hay un match de autorizaciones en progreso. Espera a que termine antes de cargar otro archivo.' });
    }
    if (!req.file) return res.status(400).json({ error: 'No se envió ningún archivo Excel' });
    autMatchRunning = true;
    try {
      const result = await matchAutorizaciones(req.file.buffer, {
        userId: req.user._id,
        nombre: req.user.nombre,
      });
      res.json(result);
    } finally {
      autMatchRunning = false;
    }
  }),
);

// POST /api/banks/clientes-codigo/importar — importación periódica (acumulativa, nunca
// reemplaza el catálogo entero) del catálogo de clientes del ERP (Clientes-ids.xlsx), vía el
// panel de Admins → tab "Archivos". Mismo permiso/patrón que /autorizaciones/match (upload de
// Excel admin-only con el `upload` single-field ya declarado arriba). `importarCatalogo()`
// dispara internamente actualizarMatches() — cada importación también persiste los matches
// nuevos que encuentre (depósitos nuevos + códigos nuevos del catálogo), ver
// clientes-codigo.service.js. `matchesNuevos` en la respuesta es cuántos se agregaron ahora.
router.post('/clientes-codigo/importar',
  authenticate,
  permit('banks:import'),
  upload.single('excelFile'),
  asyncHandler(async (req, res) => {
    if (!req.file) return res.status(400).json({ error: 'No se envió ningún archivo Excel' });
    const filas = await parseClientesIdsXlsx(req.file.buffer);
    res.json(await clientesCodigoService.importarCatalogo(filas));
  }),
);

// GET /api/banks/clientes-codigo/reporte-matches — indicador de Cortes "depósitos
// identificados por número de cliente": Excel con los matches YA PERSISTIDOS (ver
// actualizarMatches() — ya no se recalcula al vuelo en cada request), clasificados por
// confianza (alta/media/baja — ver clientes-codigo.service.js). Mismo permiso que el resto de
// reportes de Cortes (BANKS_READ): solo-lectura, misma data que ya es visible, en formato
// descargable.
router.get('/clientes-codigo/reporte-matches',
  authenticate,
  permit(PERMISSIONS.BANKS_READ),
  asyncHandler(async (req, res) => {
    const { fechaInicio, fechaFin, banco } = req.query;
    const matches = await clientesCodigoService.listarMatchesPersistidos({ fechaInicio, fechaFin, banco: banco || null });
    const buffer = await clientesCodigoService.buildReporteMatches(matches);
    const fecha = new Date().toISOString().slice(0, 10);
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="Indicador-Codigos-Cliente-${fecha}.xlsx"`);
    res.send(buffer);
  }),
);

// ── Job store en memoria para match-erp ───────────────────────────────────────
// Guarda estado de cada corrida. Los resultados expiran en 15 min para no
// acumular memoria en procesos de larga ejecución.
const erpMatchJobs   = new Map(); // jobId → { status, auth0Sub, result?, error? }
const ERP_JOB_TTL_MS = 15 * 60 * 1000;
// Mutex: impide que dos corridas corran en paralelo y generen escrituras duplicadas.
let erpMatchRunning  = false;

// POST /api/banks/autorizaciones/match-erp  — inicia job en background, devuelve jobId
// Body opcional: { banco: 'BBVA', fechaDesde: '2026-01-01' }
router.post('/autorizaciones/match-erp',
  authenticate,
  permit('banks:import'),
  asyncHandler(async (req, res) => {
    if (erpMatchRunning) {
      return res.status(409).json({ error: 'Ya hay un match ERP en progreso. Espera a que termine antes de iniciar otro.' });
    }

    const { banco, fechaDesde } = req.body;
    if (fechaDesde != null && fechaDesde !== '' && isNaN(Date.parse(fechaDesde))) {
      return res.status(400).json({ error: 'fechaDesde debe ser una fecha válida (ISO 8601, ej. 2026-01-01)' });
    }

    const jobId    = `erp-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
    const auth0Sub = req.user._id;

    erpMatchRunning = true;
    erpMatchJobs.set(jobId, { status: 'running', auth0Sub });
    res.status(202).json({ jobId });

    // Corre en background: no await, respuesta ya enviada al cliente.
    matchAutorizacionesDesdeErp(
      { banco, fechaDesde },
      {
        onProgress: (progress) => {
          emitToUser(auth0Sub, 'bank:erp:match:progress', { jobId, ...progress });
        },
      },
    )
      .then(result => {
        erpMatchJobs.set(jobId, { status: 'done', auth0Sub, result });
        emitToUser(auth0Sub, 'bank:erp:match:done', { jobId, ...result });
        setTimeout(() => erpMatchJobs.delete(jobId), ERP_JOB_TTL_MS);
      })
      .catch(err => {
        const error = err?.message || 'Error desconocido en el motor ERP';
        erpMatchJobs.set(jobId, { status: 'error', auth0Sub, error });
        emitToUser(auth0Sub, 'bank:erp:match:error', { jobId, error });
        setTimeout(() => erpMatchJobs.delete(jobId), ERP_JOB_TTL_MS);
      })
      .finally(() => { erpMatchRunning = false; });
  }),
);

// GET /api/banks/autorizaciones/match-erp/job/:jobId  — polling de estado (fallback socket)
router.get('/autorizaciones/match-erp/job/:jobId',
  authenticate,
  asyncHandler(async (req, res) => {
    const job = erpMatchJobs.get(req.params.jobId);
    if (!job) return res.status(404).json({ error: 'Job no encontrado o expirado' });
    if (job.auth0Sub !== req.user._id) return res.status(403).json({ error: 'No autorizado' });
    const { auth0Sub: _, ...jobResponse } = job;
    res.json(jobResponse);
  }),
);

// PATCH /api/banks/movements/reclasify — reclasificación manual masiva (admin y contabilidad)
router.patch('/movements/reclasify',
  authenticate,
  permit('banks:config'),
  asyncHandler(async (req, res) => {
    const ids = req.body.ids;
    if (!Array.isArray(ids) || ids.length === 0) {
      return res.status(400).json({ error: 'Se requiere un array de IDs en body.ids' });
    }
    res.json(await service.reclasifyMovements(ids, req.user));
  }),
);

// PATCH /api/banks/movements/:id  — edición de campos del movimiento
router.patch('/movements/:id',
  authenticate,
  permit('banks:movement:edit'),
  asyncHandler(async (req, res) => {
    res.json(await service.updateMovement(req.params.id, req.body, req.user));
  }),
);

// POST /api/banks/admin/identificar-anteriores
// Marca como 'identificado' todos los movimientos con status 'no_identificado'
// y fecha anterior al 1 de mayo. Solo admin. Idempotente: no toca 'otros' ni
// movimientos ya identificados.
router.post('/admin/identificar-anteriores',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (_req, res) => {
    res.json(await service.identificarAnterioresAMayo());
  }),
);

// POST /api/banks/admin/revertir-anteriores
// Deshace exclusivamente lo aplicado por identificar-anteriores.
// Preserva identificaciones manuales de usuarios humanos.
router.post('/admin/revertir-anteriores',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (_req, res) => {
    res.json(await service.revertirAnterioresAMayo());
  }),
);

// POST /api/banks/admin/importar-conciliacion
// Recibe un Excel (fecha_deposito, banco, monto_deposito) y marca como
// 'identificado' cada movimiento que coincida con status 'no_identificado'.
// No toca movimientos ya identificados ni manipulados por humanos.
// Devuelve runId para el revert selectivo.
router.post('/admin/importar-conciliacion',
  authenticate,
  permit('banks:admin'),
  upload.single('excelFile'),
  asyncHandler(async (req, res) => {
    if (!req.file) return res.status(400).json({ error: 'Se requiere un archivo Excel (.xlsx / .xls)' });
    res.json(await service.importarConciliacion(req.file.buffer, req.user));
  }),
);

// POST /api/banks/admin/revertir-conciliacion
// Deshace exactamente lo aplicado por importar-conciliacion para el runId dado.
// Preserva identificaciones manuales del mismo usuario y de otros motores.
router.post('/admin/revertir-conciliacion',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    const { runId } = req.body;
    if (!runId) return res.status(400).json({ error: 'Se requiere el runId de la importación' });
    res.json(await service.revertirConciliacion(runId, req.user._id));
  }),
);

// POST /api/banks/admin/traspasos-internos
// Motor de detección de traspasos entre cuentas propias (BBVA depósito categorizado por
// el usuario ↔ retiro real en el banco contraparte, mismo día UTC + mismo monto,
// exactamente 1 candidato de cada lado). El banco contraparte NO es fijo — se determina
// por movimiento a partir del concepto del depósito BBVA (ver
// traspasos-internos.service.js#_extraerBancoContraparte); si no se puede determinar,
// el movimiento se reporta aparte en `sinBancoDetectado`, nunca se asume un banco al azar.
// body: { categoriaBbva, dryRun }. dryRun=true (default): solo devuelve la clasificación,
// sin escribir en Mongo.
router.post('/admin/traspasos-internos',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    const { categoriaBbva, dryRun } = req.body;
    if (!categoriaBbva) return res.status(400).json({ error: 'Se requiere categoriaBbva' });
    res.json(await matchTraspasosInternos({ categoriaBbva, dryRun }, req.user));
  }),
);

// POST /api/banks/admin/traspasos-internos/revertir
// Deshace exactamente lo aplicado por traspasos-internos para el runId dado.
// Preserva identificaciones manuales humanas posteriores del mismo movimiento.
router.post('/admin/traspasos-internos/revertir',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    const { runId } = req.body;
    if (!runId) return res.status(400).json({ error: 'Se requiere el runId de la operación' });
    res.json(await revertirTraspasosInternos(runId, req.user._id));
  }),
);

// GET /api/banks/admin/traspasos-internos/reporte?categoriaBbva=...
// Corre el mismo motor en dry-run y devuelve el Excel directo como descarga —
// operación síncrona corta, sin persistir jobId (mismo criterio que /movements/export).
router.get('/admin/traspasos-internos/reporte',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    const { categoriaBbva } = req.query;
    if (!categoriaBbva) return res.status(400).json({ error: 'Se requiere categoriaBbva' });
    const resultado = await matchTraspasosInternos({ categoriaBbva, dryRun: true }, req.user);
    const buffer    = await generarExcelTraspasosInternos(resultado);
    const fecha     = new Date().toISOString().slice(0, 10);
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="traspasos-internos-${fecha}.xlsx"`);
    res.send(Buffer.from(buffer));
  }),
);

// GET /api/banks/admin/traspasos-internos/poliza-contpaq?fechaInicio=&fechaFin=
// La clasificación corre en dry-run, pero esta llamada SÍ persiste: cada par que entra en
// la póliza generada queda relacionado 1-1 (traspasoInterno + identificado, con el usuario
// que generó la póliza) — ver el docstring de generarPolizasContpaqTraspasosPorRango para el
// detalle completo. Arma un ZIP con una póliza CONTPAQ (formato de importación P/M1) por
// cada día del rango que tenga al menos un par relacionado — mismo criterio síncrono/sin
// jobId que /traspasos-internos/reporte, pero en formato importable en vez de reporte
// informativo. Ya NO recibe categoriaBbva — generarPolizasContpaqTraspasosPorRango siempre
// busca sobre la categoría de traspaso entre cuentas propias (confirmado con el usuario
// 2026-08-18), único input real: el rango.
// El runId de la relación persistida viaja en el header X-Traspasos-Run-Id (el body es el
// ZIP binario, no hay dónde más mandarlo) — el frontend lo usa para ofrecer "Revertir
// relación" reusando el endpoint /admin/traspasos-internos/revertir ya existente.
router.get('/admin/traspasos-internos/poliza-contpaq',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    const { fechaInicio, fechaFin } = req.query;
    if (!fechaInicio || !fechaFin) return res.status(400).json({ error: 'Se requiere fechaInicio y fechaFin' });
    const { buffer, nombreZip, runId } = await generarPolizasContpaqTraspasosPorRango(
      { fechaInicio, fechaFin }, req.user,
    );
    res.setHeader('Content-Type', 'application/zip');
    res.setHeader('Content-Disposition', `attachment; filename="${nombreZip}"`);
    res.setHeader('X-Traspasos-Run-Id', runId);
    res.setHeader('Access-Control-Expose-Headers', 'X-Traspasos-Run-Id');
    res.send(buffer);
  }),
);

// GET /api/banks/duplicates  — análisis de movimientos potencialmente duplicados (solo admin)
// Detecta grupos de movimientos que comparten importe+saldo+fecha o número de
// autorización, lo que sugiere que la misma transacción fue importada más de una
// vez con conceptos ligeramente diferentes (distinto hash → pasaron la dedup).
router.get('/duplicates',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (_req, res) => {
    res.json(await service.findPotentialDuplicates());
  }),
);

// DELETE /api/banks/movements  — eliminación masiva, solo admin
router.delete('/movements',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    const ids = req.body.ids;
    if (!Array.isArray(ids) || ids.length === 0) {
      return res.status(400).json({ error: 'Se requiere un array de IDs en body.ids' });
    }
    res.json(await service.deleteMovements(ids));
  }),
);

// GET /api/banks/template  — descarga la plantilla Excel oficial
router.get('/template', authenticate, asyncHandler(async (_req, res) => {
  const buffer = await service.generateTemplate();
  const fecha  = new Date().toISOString().slice(0, 10);
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="plantilla-bancos-${fecha}.xlsx"`);
  res.send(Buffer.from(buffer));
}));

// ── Conciliación contra el estado de cuenta real (Fase 5) ────────────────────
// design.md sección F / tasks.md 5.1 — topic sdd/conciliacion-bancaria-estado-cuenta-real.

// POST /api/banks/conciliacion-real/correr  (multipart: pdf, banco, year, month)
// Parsea el PDF real (Fase 3, estado-cuenta-pdf/index.js#parseEstadoCuentaReal) y corre
// la conciliación de ese mes (Fase 4, conciliacion-real.service.js#correrConciliacion).
// Los errores del parser (BANCO_NO_SOPORTADO/FORMATO_NO_SOPORTADO/PDF_ILEGIBLE/
// PDF_SIN_TEXTO/LAYOUT_NO_RECONOCIDO/ESTADO_CUENTA_INCONSISTENTE) ya llegan como
// BadRequestError/UnprocessableError con su `statusCode` (400/422) y su `code` de
// negocio propios (ver AppError.js) — el errorHandler centralizado los traduce sin
// mapeo manual acá, mismo patrón que el resto de este módulo (y que ocr-engine.js).
router.post('/conciliacion-real/correr',
  authenticate,
  permit('banks:import', PERMISSIONS.BANKS_CONCILIACION_REAL),
  uploadEstadoCuenta.single('pdf'),
  asyncHandler(async (req, res) => {
    if (!req.file) return res.status(400).json({ error: 'No se envió ningún archivo PDF' });
    const { banco, year, month } = req.body;
    const { lineas } = await parseEstadoCuentaReal(req.file.buffer, banco);
    const archivo = {
      nombre: req.file.originalname,
      sha256: crypto.createHash('sha256').update(req.file.buffer).digest('hex'),
    };
    const usuarioSnapshot = { _id: req.user._id, nombre: req.user.nombre };

    // Auditoría (best-effort, nunca lanza): registra el snapshot crudo del
    // archivo ANTES de correrConciliacion, para que sobreviva aunque la
    // corrida de negocio después falle o sea rechazada (409 por carrera,
    // ConflictError, etc.) — ver estado-cuenta-auditoria.service.js.
    await registrarAuditoriaEstadoCuenta(banco, year, month, lineas, usuarioSnapshot, archivo);

    // Solo advertencia, no bloquea (decisión explícita del usuario): si este
    // mismo archivo ya se subió antes, se informa en la respuesta pero la
    // conciliación corre igual.
    const archivoDuplicado = await buscarArchivoDuplicado(archivo.sha256);

    // CRITICAL de riesgo (revisión 4R) — mismo patrón que el resto del módulo
    // (hasOcultoRolesBypass/rolActual): solo banks:admin o
    // banks:ocultar-roles:bypass ven candidatos ocultos-por-rol para otros roles.
    const hasAdminAccess = await hasOcultoRolesBypass(req.user);
    const rolActual = hasAdminAccess ? null : req.user.role;
    const result = await conciliacionRealService.correrConciliacion(
      banco, year, month, lineas,
      usuarioSnapshot,
      archivo,
      rolActual,
    );
    res.json({ ...result, archivoDuplicado });
  }),
);

// GET /api/banks/conciliacion-real/corridas?banco=&year=&month=  — historial de corridas
// `String(...)` en cada query param neutraliza una posible inyección de objeto de
// Express/qs (`?banco[$ne]=x`), mismo cuidado que `_resolverScopeUserIdBancos` con `userIds`.
router.get('/conciliacion-real/corridas',
  authenticate,
  permit(PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    const banco = req.query.banco !== undefined ? String(req.query.banco) : undefined;
    const year = req.query.year !== undefined ? String(req.query.year) : undefined;
    const month = req.query.month !== undefined ? String(req.query.month) : undefined;
    res.json(await conciliacionRealService.listarCorridas({ banco, year, month }));
  }),
);

// GET /api/banks/conciliacion-real/cruce-sin-estado-cuenta?banco=&year=&month=  —
// Conciliación Manual SIN estado de cuenta cargado (decisión de sesión 2026-12-24,
// "Opción B"): proyección de solo lectura, EN VIVO, sobre los BankMovement del
// banco+mes, sin pasar por ConciliacionRealRun -- no hay corrida: sin el extracto
// bancario real no hay Capa A posible. Mismo permiso que el resto de "Conciliación
// contra el estado de cuenta real", es otra vista de lectura del mismo dominio.
// Ruta FIJA antes de '/conciliacion-real/corridas/:runId' más abajo a propósito
// (si fuera después, Express no la confundiría de todos modos por el segmento
// distinto, pero se agrupa junto a /corridas por legibilidad, mismo criterio que
// el resto de este bloque).
router.get('/conciliacion-real/cruce-sin-estado-cuenta',
  authenticate,
  permit(PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    const banco = req.query.banco !== undefined ? String(req.query.banco) : undefined;
    const year = req.query.year !== undefined ? String(req.query.year) : undefined;
    const month = req.query.month !== undefined ? String(req.query.month) : undefined;
    // CRITICAL de riesgo (mismo criterio que POST /conciliacion-real/correr, más
    // arriba): solo banks:admin o banks:ocultar-roles:bypass ven candidatos
    // ocultos-por-rol para otros roles.
    const hasAdminAccess = await hasOcultoRolesBypass(req.user);
    const rolActual = hasAdminAccess ? null : req.user.role;
    res.json(await conciliacionRealService.obtenerCruceSinEstadoCuenta(banco, year, month, rolActual));
  }),
);

// GET /api/banks/conciliacion-real/snapshot-borrador?banco=&year=&month= — historial
// liviano (sin `lineas`) de snapshots DIARIOS de "Conciliación Manual sin estado de
// cuenta" (conciliacion-bancaria-persistencia-sin-estado-cuenta, sesión 2026-12-29):
// el cron (conciliacionBorradorCron.js) y el botón manual de abajo los van
// congelando día a día para que el trabajo hecho antes de cargar el estado de
// cuenta real no se pierda. Mismo permiso que cruce-sin-estado-cuenta: es otra
// vista de lectura del mismo dominio.
router.get('/conciliacion-real/snapshot-borrador',
  authenticate,
  permit(PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    const banco = req.query.banco !== undefined ? String(req.query.banco) : undefined;
    const year = req.query.year !== undefined ? String(req.query.year) : undefined;
    const month = req.query.month !== undefined ? String(req.query.month) : undefined;
    res.json(await conciliacionBorradorService.listarSnapshotsBorrador(banco, year, month));
  }),
);

// POST /api/banks/conciliacion-real/snapshot-borrador  — botón "guardar progreso"
// manual (decisión explícita del usuario, los usuarios lo necesitan YA): toma el
// snapshot de HOY de "Conciliación Manual sin estado de cuenta" para un banco+mes,
// fuera del horario del cron (8PM México). Mismo permiso que el GET de arriba —
// upsert sobre el día de hoy, nunca crea 2 snapshots el mismo día (ver
// conciliacion-borrador.service.js#tomarSnapshotBorrador).
router.post('/conciliacion-real/snapshot-borrador',
  authenticate,
  permit(PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    const { banco, year, month } = req.body;
    // CRITICAL de riesgo (mismo criterio que GET /conciliacion-real/cruce-sin-
    // estado-cuenta, un poco más arriba): sin esto, el snapshot persistiría en
    // ConciliacionBorrador (resumen.total incluido, expuesto por el GET de
    // listado de arriba) conteos que incluyen movimientos ocultos-por-regla para
    // el rol de quien dispara el botón manual.
    const hasAdminAccess = await hasOcultoRolesBypass(req.user);
    const rolActual = hasAdminAccess ? null : req.user.role;
    res.json(await conciliacionBorradorService.tomarSnapshotBorrador(banco, year, month, req.user, 'manual', rolActual));
  }),
);

// GET /api/banks/diferencia-umbrales — umbrales configurables de la pestaña
// Diferencia de Conciliación Manual (Central de configuración › Bancos, sesión
// 2026-12-29, Tarea 4). Lectura normal (BANKS_READ): cualquiera que vea Bancos
// necesita los umbrales para que la UI clasifique igual que el resto del equipo.
router.get('/diferencia-umbrales',
  authenticate,
  permit(PERMISSIONS.BANKS_READ),
  asyncHandler(async (_req, res) => {
    res.json(await diferenciaUmbralService.listarUmbrales());
  }),
);

// POST/PUT/DELETE /api/banks/diferencia-umbrales — CRUD, solo banks:admin (mismo
// permiso que el resto de la administración de Bancos en este archivo).
router.post('/diferencia-umbrales',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    res.status(201).json(await diferenciaUmbralService.crearUmbral(req.body, req.user));
  }),
);

router.put('/diferencia-umbrales/:id',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    res.json(await diferenciaUmbralService.actualizarUmbral(req.params.id, req.body));
  }),
);

router.delete('/diferencia-umbrales/:id',
  authenticate,
  permit('banks:admin'),
  asyncHandler(async (req, res) => {
    res.json(await diferenciaUmbralService.eliminarUmbral(req.params.id));
  }),
);

// GET /api/banks/conciliacion-real/corridas/:runId  — detalle de una corrida puntual
router.get('/conciliacion-real/corridas/:runId',
  authenticate,
  permit(PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    res.json(await conciliacionRealService.obtenerCorrida(req.params.runId));
  }),
);

// GET /api/banks/conciliacion-real/corridas/:runId/cruce-polizas  — change
// conciliacion-manual-fase-c (2026-12-16): vista de SOLO LECTURA que cruza el
// resultado de Fase A (ya persistido en `lineas[].resultado`) con el resultado REAL
// de Fase B (poliza-busqueda-por-cxc.repository.js, sin modificar) por cada CxC de
// los BankMovement de esta corrida. Mismo permiso que GET /corridas/:runId — una
// vista de lectura más sobre la misma corrida.
router.get('/conciliacion-real/corridas/:runId/cruce-polizas',
  authenticate,
  permit(PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    res.json(await conciliacionRealService.obtenerCruceConPolizas(req.params.runId));
  }),
);

// GET /api/banks/conciliacion-real/corridas/:runId/export-poliza-ni?folio=123 — Excel de
// Póliza NI (Depósitos No Identificados) de esta corrida: formato CONTPAQ con IVA
// desglosado + 2 pestañas de detalle (Conciliados/Sin conciliar), pedido explícito del
// usuario 2026-12-22. Deliberadamente separado de /polizas/dni/* (polizas-dni.service.js)
// -- ver cabecera de conciliacion-manual-poliza-ni.service.js. Sin estado: no persiste
// nada, el folio se manda por querystring (capturado a mano en el frontend). Mismo
// permiso que cruce-polizas: es otra vista de lectura sobre la misma corrida.
router.get('/conciliacion-real/corridas/:runId/export-poliza-ni',
  authenticate,
  permit(PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    const { buffer, nombre } = await conciliacionManualPolizaNiService.generarPolizaNiExcel({
      runId: req.params.runId, folioInicial: req.query.folio,
    });
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="${nombre}"`);
    res.send(buffer);
  }),
);

// GET /api/banks/conciliacion-real/polizas/:polizaId/movimientos?serie=&folioExterno=
// — Conciliación Manual (2026-12-30, pedido explícito del usuario): vista de solo
// lectura de las líneas reales (poliza_movimientos) de una póliza ya encontrada por el
// cruce de Fase C, con la línea que corresponde a `serie`/`folioExterno` marcada
// (`esLaLineaBuscada`). Mismo permiso que cruce-polizas: vive en Bancos, no en Pólizas,
// a propósito (ver cabecera de conciliacion-manual-poliza-movimientos.service.js).
router.get('/conciliacion-real/polizas/:polizaId/movimientos',
  authenticate,
  permit(PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    const { serie, folioExterno } = req.query;
    res.json(await conciliacionManualPolizaMovimientosService.getMovimientosPorPoliza(
      req.params.polizaId, { serie: serie || null, folioExterno: folioExterno || null },
    ));
  }),
);

// POST /api/banks/conciliacion-real/corridas/:runId/revertir  — solo admin (design.md:
// "Permissions are banks:import to run and banks:admin to revert")
router.post('/conciliacion-real/corridas/:runId/revertir',
  authenticate,
  permit('banks:admin', PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    res.json(await conciliacionRealService.revertirCorrida(req.params.runId, req.user));
  }),
);

// GET /api/banks/conciliacion-real/corridas/:runId/export  — Excel de las líneas
// NO matcheadas de esta corrida puntual (Solo banco / Ambiguos / Solo Numo).
// Solo lectura (no sube ni corre nada) — mismo criterio de permiso que
// /indicadores/reporte: BANKS_READ, NO 'banks:import' (eso es para subir/correr).
router.get('/conciliacion-real/corridas/:runId/export',
  authenticate,
  permit(PERMISSIONS.BANKS_READ, PERMISSIONS.BANKS_CONCILIACION_REAL),
  asyncHandler(async (req, res) => {
    // WARNING de resiliencia/legibilidad (revisión 4R): `run` se obtiene UNA sola
    // vez acá y se pasa completo a exportarNoConciliados() — antes esa función
    // volvía a buscar el mismo documento (lineas[] puede tener miles de filas)
    // solo para leerlo de nuevo, duplicando el fetch pesado en cada export.
    const run = await conciliacionRealService.obtenerCorrida(req.params.runId);
    // CRITICAL de riesgo (revisión 4R) — mismo patrón que /correr arriba.
    const hasAdminAccess = await hasOcultoRolesBypass(req.user);
    const rolActual = hasAdminAccess ? null : req.user.role;
    const buffer = await conciliacionRealService.exportarNoConciliados(run, rolActual);
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="Conciliacion-${run.banco}-${run.year}-${run.month}-NoMatcheados.xlsx"`);
    res.send(Buffer.from(buffer));
  }),
);

module.exports = router;
