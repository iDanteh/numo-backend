'use strict';

// Reporte "Por facturar" (Reportes, 2026-10-22) — ver reportes-por-facturar.service.js.
const express = require('express');
const { authenticate, permit } = require('../../shared/middleware/auth.real');
const { asyncHandler }         = require('../../shared/middleware/error-handler');
const service                  = require('./reportes-por-facturar.service');
const estadistica              = require('./reportes-por-facturar.estadistica');
const fichas                   = require('./reportes-por-facturar.fichas');
const fichasGuardadas          = require('./reportes-por-facturar.fichas-guardadas');
const rbacStore                = require('../../../shared/services/rbac-store');
const { BadRequestError, ForbiddenError, NotFoundError } = require('../../../shared/errors/AppError');

const router = express.Router();

// Permiso propio del reporte (ver rbac.js REPORTES_POR_FACTURAR) — `visor:reports`
// ya no basta (2026-10-23, pedido del usuario).
const PERM = 'reportes:por-facturar';

// GET /api/reportes-por-facturar?rfc=&page=&limit= — historial paginado (sin los datos)
router.get('/', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { rfc, page, limit } = req.query;
  res.json(await service.listar({ rfc, page, limit }));
}));

// POST /api/reportes-por-facturar { rfc, centroCostoId?, fechaInicio, fechaFin? }
// → el reporte guardado con estado 'calculando'; se completa en segundo plano (2026-10-29).
router.post('/', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { rfc, centroCostoId, fechaInicio, fechaFin } = req.body ?? {};
  res.status(202).json(await service.generar({ rfc, centroCostoId, fechaInicio, fechaFin }, req.user));
}));

// ── Estadística por facturar (2026-10-29) — antes de /:id ────────────────────
// POST /api/reportes-por-facturar/estadistica { rfc, centroCostoId?, fechaInicio, fechaFin? } → { id } (corre en segundo plano)
router.post('/estadistica', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { rfc, centroCostoId, fechaInicio, fechaFin } = req.body ?? {};
  estadistica.validar({ rfc, fechaInicio, fechaFin });
  res.status(202).json(await estadistica.iniciar({ rfc, centroCostoId, fechaInicio, fechaFin }, req.user));
}));

// Mes en curso ya calculado (2026-10-30): se ve al instante al entrar.
// GET /api/reportes-por-facturar/estadistica/mes-en-curso?rfc=&centroCostoId= → { resultado, calculadoEn, calculando, avance, error }
router.get('/estadistica/mes-en-curso', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await estadistica.fotoActual(req.query.rfc, req.query.centroCostoId));
}));

// POST /api/reportes-por-facturar/estadistica/mes-en-curso/actualizar { rfc, centroCostoId? } — recalcular ya
router.post('/estadistica/mes-en-curso/actualizar', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { rfc, centroCostoId } = req.body ?? {};
  estadistica.recalcularFoto(rfc, centroCostoId);
  res.status(202).json(await estadistica.fotoActual(rfc, centroCostoId));
}));

// GET /api/reportes-por-facturar/estadistica/mes-en-curso/excel?rfc=&centroCostoId=
router.get('/estadistica/mes-en-curso/excel', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { buffer, filename } = await estadistica.excelFoto(req.query.rfc, req.query.centroCostoId);
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
  res.send(Buffer.from(buffer));
}));

// GET /api/reportes-por-facturar/estadistica/:id — avance o resultado
router.get('/estadistica/:id', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await estadistica.estado(req.params.id));
}));

// GET /api/reportes-por-facturar/estadistica/:id/excel
router.get('/estadistica/:id/excel', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { buffer, filename } = await estadistica.excel(req.params.id);
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
  res.send(Buffer.from(buffer));
}));

// ── Fichas de efectivo (2026-11-04) — antes de /:id ──────────────────────────
// Permiso propio que solo un administrador puede asignar (rbac.js REPORTES_FICHAS_EFECTIVO).
const PERM_FICHAS = 'reportes:fichas-efectivo';
// Anexo (detalle de cada venta): solo administrador ('*') o este permiso (2026-11-05).
const PERM_ANEXO = 'reportes:fichas-efectivo:anexo';
const _puedeAnexo = req => rbacStore.hasPermission(req.user?.role, PERM_ANEXO, req.user?.extraPermissions);
// Botón "Ventas" (2026-12-17, pedido del usuario): permiso propio para quitar / agregar ventas.
const PERM_VENTAS = 'reportes:fichas-efectivo:ventas';
const _puedeVentas = req => rbacStore.hasPermission(req.user?.role, PERM_VENTAS, req.user?.extraPermissions);
// Mover ventas de categoría (2026-12-22, pedido del usuario): permiso propio.
const PERM_MOVER = 'reportes:fichas-efectivo:mover';
const _puedeMover = req => rbacStore.hasPermission(req.user?.role, PERM_MOVER, req.user?.extraPermissions);
// Fuera de plazo (2026-12-17, pedido del usuario): ver y autorizar ventas retiradas que vencieron el plazo.
const PERM_FUERA_PLAZO = 'reportes:fichas-efectivo:fuera-plazo';
const _puedeFueraPlazo = req => rbacStore.hasPermission(req.user?.role, PERM_FUERA_PLAZO, req.user?.extraPermissions);
const fueraPlazo = require('./reportes-por-facturar.fichas-fuera-plazo');
const PERM_DEPOSITOS = 'reportes:fichas-efectivo:depositos';
const _puedeDepositos = req => rbacStore.hasPermission(req.user?.role, PERM_DEPOSITOS, req.user?.extraPermissions);
// Mover ventas de una ficha guardada a otra (2026-12-28, pedido del usuario): permiso propio.
const PERM_MOVER_FICHA = 'reportes:fichas-efectivo:mover-ficha';
const fichasMover = require('./reportes-por-facturar.fichas-mover');
/** 403 sin el permiso; 404 si la ficha no es de sus sucursales. */
async function _exigirMoverFicha(req, rfc) {
  if (!(await rbacStore.hasPermission(req.user?.role, PERM_MOVER_FICHA, req.user?.extraPermissions))) throw new ForbiddenError('No tienes permiso para mover ventas a otra ficha');
  const ficha = await fichasGuardadas.obtener({ rfc, id: req.params.id });
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.has(Number(ficha.centroCostoId))) throw new NotFoundError('Ficha no encontrada');
}
const fichasDepositos = require('./reportes-por-facturar.fichas-depositos');
// Conciliar a mano el faltante de una ficha (2026-12-30, pedido del usuario): permiso propio.
const PERM_CONCILIAR = 'reportes:fichas-efectivo:conciliar';
/** 403 sin el permiso; 404 si la ficha no es de sus sucursales. Devuelve la ficha. */
async function _fichaParaConciliar(req) {
  if (!(await rbacStore.hasPermission(req.user?.role, PERM_CONCILIAR, req.user?.extraPermissions))) throw new ForbiddenError('No tienes permiso para conciliar fichas manualmente');
  const ficha = await fichasGuardadas.obtener({ rfc: req.body?.rfc, id: req.params.id });
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.has(Number(ficha.centroCostoId))) throw new NotFoundError('Ficha no encontrada');
  return ficha;
}
/**
 * Sucursales que puede consultar el usuario en Fichas de efectivo (2026-11-05):
 * null = todas (casilla "Todas"); si no, Set de ids — vacío = NINGUNA (2026-11-06,
 * pedido del usuario). Aplica también al administrador.
 */
async function _sucursalesPermitidas(req) {
  if (req.user?.todasSucursales === true) return null;
  return new Set((req.user?.sucursalIds ?? []).map(Number).filter(Number.isInteger));
}
/** 403 si la sucursal pedida no es de las suyas. */
async function _exigirSucursal(req, centroCostoId) {
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.size) throw new ForbiddenError('No tienes sucursales asignadas; pide al administrador que te asigne');
  if (permitidas && !permitidas.has(Number(centroCostoId))) {
    throw new ForbiddenError('No tienes acceso a esa sucursal');
  }
  return permitidas;
}

/** Quita el anexo (detalle / coincidencias) si el usuario no puede verlo. */
async function _sinAnexoSiNoPuede(req, data) {
  // Quien usa el botón "Ventas" necesita las ventas de la ficha (la pantalla no le muestra el anexo).
  if (await _puedeAnexo(req) || await _puedeVentas(req) || await _puedeMover(req)) return data;
  // Sin el detalle, la pantalla no puede separar lo cobrado en días anteriores (2026-12-30): va ya sumado.
  const quitar = d => (d && typeof d === 'object') ? (({ detalle, coincidencias, movidas, ...resto }) => (
    { ...resto, ...(detalle ? { diasAnteriores: fichas.diasAnteriores(detalle) } : {}) }))(d) : d;
  return Array.isArray(data) ? data.map(quitar) : quitar(data);
}

// GET /api/reportes-por-facturar/fichas/globales?rfc=&centroCostoId=&fechaInicio=&fechaFin= → facturas globales del periodo
router.get('/fichas/globales', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const { rfc, centroCostoId, fechaInicio, fechaFin } = req.query;
  await _exigirSucursal(req, centroCostoId);
  res.json(await fichas.listarGlobales({ rfc, centroCostoId: centroCostoId || null, fechaInicio, fechaFin }));
}));

// GET /api/reportes-por-facturar/fichas/bancos → bancos dados de alta en Bancos (con número de cuenta)
router.get('/fichas/bancos', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  res.json(await fichas.listarBancos());
}));

// POST /api/reportes-por-facturar/fichas { rfc, centroCostoId, fechaInicio, fechaFin } → efectivo de la caja de la sucursal en cada día del rango y la suma
router.post('/fichas', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const { rfc, centroCostoId, fechaInicio, fechaFin } = req.body ?? {};
  await _exigirSucursal(req, centroCostoId);
  // Fuera de plazo (2026-12-17): con ventas retiradas vencidas sin autorizar no se genera la ficha.
  await fueraPlazo.exigirSinBloqueo({ rfc, centroCostoId });
  const ficha = await fichas.calcularFicha({ rfc, centroCostoId, fechaInicio, fechaFin });
  // Autorizadas fuera de plazo: van obligatorias en esta ficha (la pantalla las agrega al guardar).
  ficha.fueraPlazoAutorizadas = await fueraPlazo.autorizadasPendientes({ rfc, centroCostoId });
  // 2026-12-17: el cálculo se guarda 10 min para que "Guardar e imprimir" no vuelva a pedir todo a Kore.
  const calculoId = await require('./reportes-por-facturar.fichas-calculo').guardarCalculo({ rfc, ficha, user: req.user });
  res.json(await _sinAnexoSiNoPuede(req, { ...ficha, calculoId }));
}));

// ── Fichas guardadas (2026-11-05): rastro venta → factura / global → ficha ──
// POST /api/reportes-por-facturar/fichas/guardar { rfc, centroCostoId, fechaInicio, fechaFin } (todos los bancos, sin denominación — 2026-11-17)
router.post('/fichas/guardar', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  await _exigirSucursal(req, req.body?.centroCostoId);
  // Quitar / agregar ventas (botón "Ventas", 2026-12-17): solo con el permiso reportes:fichas-efectivo:ventas.
  // Las fuera de plazo autorizadas se agregan solas: no piden el permiso de Ventas (2026-12-17).
  const obligatorias = new Set((await fueraPlazo.autorizadasPendientes({ rfc: req.body?.rfc, centroCostoId: req.body?.centroCostoId })).map(v => v.id));
  const agregarNormales = (Array.isArray(req.body?.agregar) ? req.body.agregar : []).filter(id => !obligatorias.has(String(id)));
  if (((req.body?.quitar ?? []).length || agregarNormales.length) && !(await _puedeVentas(req))) {
    throw new ForbiddenError('No tienes acceso para retirar o agregar ventas de la ficha');
  }
  if ((req.body?.mover ?? []).length && !(await _puedeMover(req))) throw new ForbiddenError('No tienes permiso para mover ventas de categoría');
  res.status(201).json(await _sinAnexoSiNoPuede(req, await fichasGuardadas.guardar(req.body ?? {}, req.user)));
}));

// GET /api/reportes-por-facturar/fichas/ventas-quitadas?rfc=&centroCostoId= — ventas quitadas de fichas, pendientes de
// agregar (botón "Ventas", 2026-12-17). Solo con el permiso reportes:fichas-efectivo:ventas.
router.get('/fichas/ventas-quitadas', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeVentas(req))) throw new ForbiddenError('No tienes permiso para retirar o agregar ventas de la ficha');
  const { rfc, centroCostoId } = req.query;
  await _exigirSucursal(req, centroCostoId);
  res.json(await fichasGuardadas.ventasQuitadas({ rfc, centroCostoId }));
}));

// GET /fichas/fuera-plazo?rfc= — ventas retiradas fuera de plazo de las sucursales del usuario (2026-12-17).
router.get('/fichas/fuera-plazo', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeFueraPlazo(req))) throw new ForbiddenError('No tienes permiso para ver las ventas fuera de plazo');
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.size) throw new ForbiddenError('No tienes sucursales asignadas; pide al administrador que te asigne');
  res.json(await fueraPlazo.listar({ rfc: req.query.rfc, centroCostoIds: permitidas }));
}));
// POST /fichas/fuera-plazo/autorizar { rfc, ids, motivo } — desbloquea: van obligatorias en la siguiente ficha.
router.post('/fichas/fuera-plazo/autorizar', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeFueraPlazo(req))) throw new ForbiddenError('No tienes permiso para autorizar ventas fuera de plazo');
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.size) throw new ForbiddenError('No tienes sucursales asignadas; pide al administrador que te asigne');
  const { rfc, ids, motivo } = req.body ?? {};
  res.json(await fueraPlazo.autorizar({ rfc, ids, motivo, centroCostoIds: permitidas }, req.user));
}));

// Liberar sin agregar (2026-12-17): número de la siguiente autorización y guardado del formato.
router.get('/fichas/fuera-plazo/liberar/siguiente', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeFueraPlazo(req))) throw new ForbiddenError('No tienes permiso para liberar ventas fuera de plazo');
  res.json(await fueraPlazo.siguienteNumeroLiberacion());
}));
// POST /fichas/fuera-plazo/liberar { rfc, ids, motivo, formato } — desbloquea SIN agregar las ventas.
router.post('/fichas/fuera-plazo/liberar', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeFueraPlazo(req))) throw new ForbiddenError('No tienes permiso para liberar ventas fuera de plazo');
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.size) throw new ForbiddenError('No tienes sucursales asignadas; pide al administrador que te asigne');
  const { rfc, ids, motivo, formato } = req.body ?? {};
  res.json(await fueraPlazo.liberar({ rfc, ids, motivo, formato, centroCostoIds: permitidas }, req.user));
}));

// POST /fichas/fuera-plazo/liberar/revertir { rfc, numero, motivo } (2026-12-18): anula una autorización de
// liberación; sus ventas vuelven a "Por autorizar" y la sucursal se vuelve a bloquear si siguen fuera de plazo.
router.post('/fichas/fuera-plazo/liberar/revertir', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeFueraPlazo(req))) throw new ForbiddenError('No tienes permiso para revertir autorizaciones de fuera de plazo');
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.size) throw new ForbiddenError('No tienes sucursales asignadas; pide al administrador que te asigne');
  const { rfc, numero, motivo } = req.body ?? {};
  res.json(await fueraPlazo.revertirLiberacion({ rfc, numero, motivo, centroCostoIds: permitidas }, req.user));
}));

// GET /fichas/ventas-historial?rfc=&ventaId=|q= (2026-12-23): movimientos de una venta retirada (o de las que
// coincidan con la remisión, factura o cobro). Con el permiso de Fuera de plazo o el de Ventas.
router.get('/fichas/ventas-historial', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeFueraPlazo(req)) && !(await _puedeVentas(req))) throw new ForbiddenError('No tienes permiso para ver el historial de las ventas retiradas');
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.size) throw new ForbiddenError('No tienes sucursales asignadas; pide al administrador que te asigne');
  const { rfc, ventaId, q } = req.query;
  res.json(await require('./reportes-por-facturar.fichas-historial').consultar({ rfc, ventaId, q, centroCostoIds: permitidas }));
}));

// Alertas de efectivo (2026-12-17): configuración que solo el administrador ve y cambia (Central de
// configuración): días de las ventas en "Agregar", correos (Brevo) y avisos de quitar / agregar.
const fichasAlertas = require('./reportes-por-facturar.fichas-alertas');
const _exigirAdmin = async req => {
  if (!(await require('../users/permisos-solo-admin').esAdmin(req.user))) throw new ForbiddenError('Solo un administrador puede ver las alertas de efectivo');
};
router.get('/fichas/alertas-config', authenticate, asyncHandler(async (req, res) => {
  await _exigirAdmin(req);
  res.json(await fichasAlertas.obtenerConfig());
}));
router.put('/fichas/alertas-config', authenticate, asyncHandler(async (req, res) => {
  res.json(await fichasAlertas.guardarConfig(req.body ?? {}, req.user));
}));
router.post('/fichas/alertas-config/prueba', authenticate, asyncHandler(async (req, res) => {
  res.json(await fichasAlertas.enviarPrueba(req.body ?? {}, req.user));
}));
// Vista previa del correo con el formato que se está editando (no envía nada).
router.post('/fichas/alertas-config/vista-previa', authenticate, asyncHandler(async (req, res) => {
  res.json(await fichasAlertas.vistaPrevia(req.body ?? {}, req.user));
}));

// GET /api/reportes-por-facturar/fichas/guardadas?rfc=&centroCostoId=&q= (q = folio de ficha, remisión o factura / global)
router.get('/fichas/guardadas', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const { rfc, centroCostoId, q, estado, pagina, porPagina } = req.query;
  const permitidas = centroCostoId ? await _exigirSucursal(req, centroCostoId) : await _sucursalesPermitidas(req);
  const centroCostoIds = permitidas ? [...permitidas] : null;
  const r = await fichasGuardadas.listar({ rfc, centroCostoId, centroCostoIds, q, estado, pagina, porPagina });
  res.json(Array.isArray(r) ? await _sinAnexoSiNoPuede(req, r) : { ...r, items: await _sinAnexoSiNoPuede(req, r.items) });
}));

// GET /fichas/depositos?rfc=&centroCostoId=&q=&estado=&relacion=con|sin|todas&cuadre=&pagina=&porPagina= (2026-12-18):
// fichas guardadas con los movimientos de Bancos relacionados (folio en el campo Ficha o ligados). Solo lectura.
router.get('/fichas/depositos', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeDepositos(req))) throw new ForbiddenError('No tienes permiso para ver los depósitos de las fichas');
  const { rfc, centroCostoId, q, estado, relacion, cuadre, pagina, porPagina } = req.query;
  const permitidas = centroCostoId ? await _exigirSucursal(req, centroCostoId) : await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.size) throw new ForbiddenError('No tienes sucursales asignadas; pide al administrador que te asigne');
  res.json(await fichasDepositos.listar({ rfc, centroCostoId, centroCostoIds: permitidas ? [...permitidas] : null, q, estado: estado || null, relacion: relacion || 'con', cuadre: cuadre || null, pagina, porPagina }));
}));

// GET /api/reportes-por-facturar/fichas/guardadas/:id?rfc=
router.get('/fichas/guardadas/:id', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const ficha = await fichasGuardadas.obtener({ rfc: req.query.rfc, id: req.params.id });
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.has(Number(ficha.centroCostoId))) throw new NotFoundError('Ficha no encontrada');
  res.json(await _sinAnexoSiNoPuede(req, ficha));
}));

// GET /fichas/guardadas/:id/depositos?rfc= (2026-12-29, pedido del usuario): movimientos de Bancos de esa
// ficha, para que salgan en su tabla de bancos al darle Ver. Solo lectura, mismo permiso que la pestaña Depósitos.
router.get('/fichas/guardadas/:id/depositos', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeDepositos(req))) throw new ForbiddenError('No tienes permiso para ver los depósitos de las fichas');
  const ficha = await fichasGuardadas.obtener({ rfc: req.query.rfc, id: req.params.id });
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.has(Number(ficha.centroCostoId))) throw new NotFoundError('Ficha no encontrada');
  res.json(await fichasDepositos.deFicha(ficha));
}));

// Conciliación manual del faltante (2026-12-30, pedido del usuario): queda quién, cuándo y por qué.
// POST /fichas/guardadas/:id/conciliar { rfc, motivo, diferencia } — acepta la diferencia contra los depósitos
router.post('/fichas/guardadas/:id/conciliar', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const ficha = await _fichaParaConciliar(req);
  const { motivo, diferencia } = req.body ?? {};
  res.json(await fichasDepositos.conciliar({ ficha, motivo, diferencia }, req.user));
}));
// POST /fichas/guardadas/:id/conciliar/deshacer { rfc, motivo }
router.post('/fichas/guardadas/:id/conciliar/deshacer', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const ficha = await _fichaParaConciliar(req);
  res.json(await fichasDepositos.deshacerConciliacion({ ficha, motivo: req.body?.motivo }, req.user));
}));

// GET /fichas/guardadas/:id/ventas-deposito?rfc= (2026-12-17): solo las ventas que suman a lo que se
// deposita (para que Bancos asocie la ficha con el depósito).
router.get('/fichas/guardadas/:id/ventas-deposito', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const r = await fichasGuardadas.obtenerVentasDeposito({ rfc: req.query.rfc, id: req.params.id });
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.has(Number(r.centroCostoId))) throw new NotFoundError('Ficha no encontrada');
  res.json(r);
}));

// Anexo › Actualizar (2026-11-06): ¿las ventas sin factura ya se facturaron? Solo quien ve el anexo.
// POST /api/reportes-por-facturar/fichas/anexo/actualizar { rfc, centroCostoId, detalle } — ficha generada sin guardar
router.post('/fichas/anexo/actualizar', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeAnexo(req))) throw new ForbiddenError('No tienes acceso al anexo');
  const { rfc, centroCostoId, detalle } = req.body ?? {};
  await _exigirSucursal(req, centroCostoId);
  if (!Array.isArray(detalle) || detalle.length > 20000) throw new BadRequestError('Detalle inválido');
  res.json(await fichas.actualizarFacturasDetalle({ rfc, detalle }));
}));

// POST /api/reportes-por-facturar/fichas/guardadas/:id/actualizar-anexo { rfc } — ficha guardada (se guarda la factura nueva)
router.post('/fichas/guardadas/:id/actualizar-anexo', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  if (!(await _puedeAnexo(req))) throw new ForbiddenError('No tienes acceso al anexo');
  const ficha = await fichasGuardadas.obtener({ rfc: req.body?.rfc, id: req.params.id });
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.has(Number(ficha.centroCostoId))) throw new NotFoundError('Ficha no encontrada');
  res.json(await fichasGuardadas.actualizarAnexo({ rfc: req.body?.rfc, id: req.params.id }));
}));

// POST /api/reportes-por-facturar/fichas/guardadas/:id/actualizar { rfc } — solo administrador (2026-12-10):
// recalcula la ficha con los datos actuales, mismo folio, y guarda quién la actualizó.
router.post('/fichas/guardadas/:id/actualizar', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const rfc = req.body?.rfc;
  const ficha = await fichasGuardadas.obtener({ rfc, id: req.params.id });
  const permitidas = await _sucursalesPermitidas(req);
  if (permitidas && !permitidas.has(Number(ficha.centroCostoId))) throw new NotFoundError('Ficha no encontrada');
  res.json(await _sinAnexoSiNoPuede(req, await fichasGuardadas.actualizar({ rfc, id: req.params.id }, req.user)));
}));

// POST /api/reportes-por-facturar/fichas/guardadas/:id/cancelar { rfc, motivo } — solo administrador
router.post('/fichas/guardadas/:id/cancelar', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const { rfc, motivo } = req.body ?? {};
  res.json(await _sinAnexoSiNoPuede(req, await fichasGuardadas.cancelar({ rfc, id: req.params.id, motivo }, req.user)));
}));

// Mover ventas a otra ficha guardada de la misma sucursal (2026-12-28):
// GET  /fichas/guardadas/:id/mover?rfc= — ventas que se pueden mover y fichas a las que pueden ir
router.get('/fichas/guardadas/:id/mover', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  await _exigirMoverFicha(req, req.query.rfc);
  res.json(await fichasMover.opciones({ rfc: req.query.rfc, id: req.params.id }));
}));
// POST /fichas/guardadas/:id/mover/vista-previa { rfc, destinoId, ventas } — cómo quedan las dos fichas; no guarda
router.post('/fichas/guardadas/:id/mover/vista-previa', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const { rfc, destinoId, ventas } = req.body ?? {};
  await _exigirMoverFicha(req, rfc);
  res.json(await fichasMover.vistaPrevia({ rfc, id: req.params.id, destinoId, ventas }));
}));
// POST /fichas/guardadas/:id/mover { rfc, destinoId, ventas, motivo }
router.post('/fichas/guardadas/:id/mover', authenticate, permit(PERM_FICHAS), asyncHandler(async (req, res) => {
  const { rfc, destinoId, ventas, motivo } = req.body ?? {};
  await _exigirMoverFicha(req, rfc);
  res.json(await fichasMover.mover({ rfc, id: req.params.id, destinoId, ventas, motivo }, req.user));
}));

// GET /api/reportes-por-facturar/:id — reporte con sus tablas
router.get('/:id', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.obtener(req.params.id));
}));

// POST /api/reportes-por-facturar/:id/actualizar — recalcula el mismo reporte (misma sucursal y fechas)
router.post('/:id/actualizar', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.actualizar(req.params.id, req.user));
}));

// DELETE /api/reportes-por-facturar/:id — borrado lógico (guarda quién lo eliminó)
router.delete('/:id', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.eliminar(req.params.id, req.user));
}));

// GET /api/reportes-por-facturar/:id/excel?seccion= — una pestaña (mostrador, ref, especiales, ficha, efectivo) o todas
router.get('/:id/excel', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { buffer, filename } = await service.excel(req.params.id, req.query.seccion || undefined);
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
  res.send(Buffer.from(buffer));
}));

module.exports = router;
