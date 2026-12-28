'use strict';

/**
 * loyalty/loyalty.routes.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — router de STAFF, montado en `/api/loyalty` (PR4/8). Cada
 * ruta usa `authenticate, permit(PERMISSIONS.LOYALTY_X), asyncHandler`, mismo
 * patrón que `system-monitor.routes.js`/`bank.routes.js:117`. El lookup público
 * (anónimo) vive en un router aparte (`loyalty-public.routes.js`) — JAMÁS se
 * monta acá, y este router nunca importa `authenticate`/`permit` de forma
 * condicional: es staff-only de punta a punta (D9, ver design.md).
 *
 * La lógica de negocio vive por completo en los servicios de dominio
 * (PR2/PR3): este archivo solo valida permisos y hace el mapeo HTTP↔servicio.
 */
const express = require('express');
const multer  = require('multer');
const { authenticate, permit } = require('../shared/middleware/auth');
const { asyncHandler } = require('../shared/middleware/error-handler');
const { BadRequestError, ForbiddenError } = require('../shared/errors/AppError');
const { PERMISSIONS } = require('../shared/config/rbac');
const rbacStore = require('../shared/services/rbac-store');
const cardService = require('./domains/cards/loyalty-card.service');
const cardAuditService = require('./domains/cards/loyalty-card-audit.service');
const ledgerService = require('./domains/ledger/loyalty-ledger.service');
const configService = require('./domains/config/loyalty-config.service');
const securityEventService = require('./domains/security/loyalty-security-event.service');
const congelamientoAuditoriaService = require('./domains/ledger/loyalty-kore-congelamiento-auditoria.service');
const anomaliasService = require('./domains/reportes/loyalty-anomalias.service');

const router = express.Router();

/**
 * Ajustes de Lealtad (ids de LoyaltyAdjustmentReason, categoria='ajuste') que puede APLICAR este
 * usuario (2026-12-28/29) — restricción acotada EXPRESAMENTE al selector de "Registrar ajuste"
 * (movimiento-modal), nunca al catálogo de administración (Configuración de Tuberos) ni a la
 * lectura de historial/reportes, que necesitan ver el catálogo completo para poder MOSTRAR el
 * nombre de un ajuste ya aplicado en el pasado sin importar lo que el usuario actual puede elegir
 * hoy. Por eso el filtro solo se activa cuando el caller lo pide a propósito (`?soloVisibles=true`,
 * ver GET /reasons más abajo) — nunca de forma implícita por tener `categoria` en la query, porque
 * `lealtad-reportes-panel` también pide `categoria=ajuste` para resolver un id sin hardcodear, y
 * ese caso NO debe filtrarse.
 *
 * Combina DOS niveles, de forma ADITIVA (mismo criterio que extraPermissions — nunca se revoca,
 * solo se amplía):
 *   1. Role.ajustesVisiblesIds/todosLosAjustes (rbac-store.js#getAjustesVisibles) — la base que
 *      da el ROL (ej. "contabilidad" = todos, "cobranza" = solo algunos).
 *   2. User.ajustesVisiblesIds/todosLosAjustes — lo que un admin amplía POR PERSONA, además de lo
 *      que ya da su rol.
 * Default false/[] en ambos niveles (2026-12-29, pedido explícito del usuario): nadie ve nada
 * hasta que se configure a mano, ni por rol ni por persona.
 *
 * Solo cubre categoria='ajuste' por ahora. Bonificaciones (categoria='bonificacion') no tiene
 * columna de visibilidad propia todavía — se deja pasar sin filtrar hasta que se pida replicar
 * esto mismo ahí (mismo patrón: un par `bonificacionesVisiblesIds`/`todasLasBonificaciones` nuevo,
 * una rama más acá, sin tocar lo de ajuste).
 */
async function _ajustesPermitidos(req, categoria) {
  if (categoria !== 'ajuste') return null;
  const delRol = await rbacStore.getAjustesVisibles(req.user?.role);
  if (delRol.todos || req.user?.todosLosAjustes === true) return null;
  const ids = [...delRol.ids, ...(req.user?.ajustesVisiblesIds ?? [])].map(Number).filter(Number.isInteger);
  return new Set(ids);
}

// Multer dedicado a la foto del cliente — mismo patrón que uploadFichaImagen en
// bank.routes.js, sin el tipo application/pdf (acá siempre es una foto tomada con cámara).
const uploadFotoCliente = multer({
  storage: multer.memoryStorage(),
  limits:  { fileSize: 15 * 1024 * 1024 },
  fileFilter: (_req, file, cb) => {
    const ok = /^image\/(jpeg|png|webp)$/.test(file.mimetype);
    cb(ok ? null : new Error('Solo se aceptan imágenes (jpg/png/webp)'), ok);
  },
});

// ── Tarjetas ──────────────────────────────────────────────────────────────────
// `exportar=true` reusa esta MISMA ruta para los reportes "Tarjetas"/"Saldos totales"/"Clientes
// con saldo 0" (trae TODAS las tarjetas sin paginar) — eso es GENERAR UN REPORTE, no simple
// listado, así que requiere también loyalty:reportes (2026-12-29, separación de
// responsabilidades). Chequeo en el HANDLER (no un segundo permit() de router, que correría
// SIEMPRE): `permit(LOYALTY_READ)` ya es la base para listar, acá solo se exige el extra cuando
// de verdad se pide exportar.
router.get('/cards', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  const { search, nivel, activa, origen, page, limit, sort, sortDir, fechaAltaInicio, fechaAltaFin } = req.query;
  const exportar = req.query.exportar === 'true';
  if (exportar && !(await rbacStore.hasPermission(req.user.role, PERMISSIONS.LOYALTY_REPORTES, req.user.extraPermissions))) {
    throw new ForbiddenError('No tenés permiso para generar reportes de Lealtad.');
  }
  const revisionPendiente = req.query.revisionPendiente === 'true'
    ? true
    : (req.query.revisionPendiente === 'false' ? false : undefined);
  res.json(await cardService.listar({
    search, nivel, activa, origen, page, limit, sort, sortDir,
    exportar, fechaAltaInicio, fechaAltaFin, revisionPendiente,
  }));
}));

router.post('/cards', authenticate, permit(PERMISSIONS.LOYALTY_TARJETAS_CREAR), asyncHandler(async (req, res) => {
  const {
    telefono, nombre, nivel,
    apellidos, apodo, sexo, fechaNacimiento, especialidades, sucursal, calle,
    numExterior, numInterior, colonia, municipio, estado, cp, comentarios,
  } = req.body ?? {};
  const resultado = await cardService.crearTarjeta({
    telefono, nombre, nivel,
    apellidos, apodo, sexo, fechaNacimiento, especialidades, sucursal, calle,
    numExterior, numInterior, colonia, municipio, estado, cp, comentarios,
  }, req.user);
  res.status(201).json(resultado);
}));

// ── Rutas estáticas ANTES que /:id para no colisionar con el parámetro ───────
// Pendientes de revisión Kore (2026-10-29) — altas creadas por el webhook de catálogo de clientes
// (`_procesarAlta` en loyalty-kore-cliente.service.js), marcadas `revisionPendiente: true`. Ruta
// estática antes de 'GET /cards/:id' por el mismo criterio que movimientos/niveles/editar abajo.
router.get('/cards/pendientes-revision-kore', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  const { page, limit, search } = req.query;
  res.json(await cardService.listarPendientesRevisionKore({ page, limit, search }));
}));

// Ver el historial de movimientos de UNA tarjeta (2026-12-29, separación de responsabilidades) —
// permiso PROPIO, ya no loyalty:read. Antes cualquiera con loyalty:read (solo "listar tarjetas"
// de ahora en más) también veía esto.
router.get('/cards/:id/movimientos', authenticate, permit(PERMISSIONS.LOYALTY_MOVIMIENTOS_VER), asyncHandler(async (req, res) => {
  const { page, limit } = req.query;
  res.json(await ledgerService.listarMovimientos(req.params.id, { page, limit }));
}));

router.get('/cards/:id/niveles', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await ledgerService.listarNiveles(req.params.id));
}));

// Historial de cambios de catálogo (teléfono, nombre, activa, tarjetaLegada, koreClienteId,
// koreMonedero) — ver loyalty-card-audit.service.js. Mismo permiso que /niveles (lectura).
router.get('/cards/:id/historial', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await cardAuditService.listarHistorialCambios(req.params.id));
}));

// Reporte "Movimientos" (2026-10-29) — ledger completo del programa (todas las tarjetas), sin
// paginar, para exportar/auditar. También alimenta "Transacciones por tarjeta" y "Puntos que se
// vencieron" (agregan/filtran en memoria del lado del cliente sobre esta misma respuesta). Permiso
// loyalty:reportes (2026-12-29, separación de responsabilidades: antes loyalty:read) — NUNCA
// centroCostoId acá: ese filtro es exclusivo de GET /reportes/movimientos-por-centro, abajo, que
// tiene su propio permiso más acotado. Ruta estática, agrupada junto al resto de rutas de
// /cards/:id/* de este dominio.
router.get('/ledger/export', authenticate, permit(PERMISSIONS.LOYALTY_REPORTES), asyncHandler(async (req, res) => {
  const {
    fechaInicio, fechaFin, tipo, nivelAplicado, origen, reasonId, usuarioNombre, puntosMin, puntosMax, telefono,
  } = req.query;
  const movimientos = await ledgerService.listarMovimientosGlobal({
    fechaInicio, fechaFin, tipo, nivelAplicado, origen, reasonId, usuarioNombre, puntosMin, puntosMax, telefono,
  });
  res.json({ movimientos });
}));

// Reporte "Movimientos por centro" (2026-11-20, mejorado 2026-12-29 con selector de centro +
// secciones por categoría) — RUTA PROPIA y permiso PROPIO (loyalty:reportes:por-centro), separado
// a propósito de GET /ledger/export de arriba: un gerente de sucursal puede necesitar generar este
// reporte sin que eso implique acceso a los reportes de toda la empresa (mismo criterio que
// GET /reportes/anomalias, su propia ruta/permiso). Llama al MISMO listarMovimientosGlobal — el
// dato es idéntico, lo único que cambia es qué permiso lo habilita.
router.get('/reportes/movimientos-por-centro', authenticate, permit(PERMISSIONS.LOYALTY_REPORTES_POR_CENTRO), asyncHandler(async (req, res) => {
  const {
    fechaInicio, fechaFin, tipo, nivelAplicado, origen, reasonId, usuarioNombre, puntosMin, puntosMax, telefono,
    centroCostoId,
  } = req.query;
  const movimientos = await ledgerService.listarMovimientosGlobal({
    fechaInicio, fechaFin, tipo, nivelAplicado, origen, reasonId, usuarioNombre, puntosMin, puntosMax, telefono,
    centroCostoId,
  });
  res.json({ movimientos });
}));

// Precarga del formulario de edición (2026-10-23) — trae los campos PII que `GET /cards/:id`
// excluye por defaultScope. Gateada por loyalty:tarjetas:editar (el mismo permiso que ya hace
// falta para el PATCH de abajo), no loyalty:read — ruta estática antes de '/:id' por el mismo
// criterio que movimientos/niveles arriba.
router.get('/cards/:id/editar', authenticate, permit(PERMISSIONS.LOYALTY_TARJETAS_EDITAR), asyncHandler(async (req, res) => {
  res.json(await cardService.obtenerParaEditar(req.params.id));
}));

router.get('/cards/:id', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await cardService.obtener(req.params.id));
}));

router.patch('/cards/:id', authenticate, permit(PERMISSIONS.LOYALTY_TARJETAS_EDITAR), asyncHandler(async (req, res) => {
  const {
    nombre, telefono, activa,
    apellidos, apodo, sexo, fechaNacimiento, especialidades, sucursal, calle,
    numExterior, numInterior, colonia, municipio, estado, cp, comentarios,
  } = req.body ?? {};
  res.json(await cardService.editarTarjeta(req.params.id, {
    nombre, telefono, activa,
    apellidos, apodo, sexo, fechaNacimiento, especialidades, sucursal, calle,
    numExterior, numInterior, colonia, municipio, estado, cp, comentarios,
  }, req.user));
}));

router.post('/cards/:id/nip', authenticate, permit(PERMISSIONS.LOYALTY_TARJETAS_EDITAR), asyncHandler(async (req, res) => {
  res.json(await cardService.cambiarNip(req.params.id, req.user));
}));

// Foto del cliente (2026-10-29) — tomada con la cámara del dispositivo del staff, 100% capturada
// en Numo (nunca viene de Kore). Mismo permiso que el PATCH de arriba (loyalty:tarjetas:editar).
router.post('/cards/:id/foto', authenticate, permit(PERMISSIONS.LOYALTY_TARJETAS_EDITAR),
  uploadFotoCliente.single('foto'),
  asyncHandler(async (req, res) => {
    if (!req.file) throw new BadRequestError('No se recibió ningún archivo.');
    res.json(await cardService.subirFoto(req.params.id, req.file, req.user));
  }),
);

// GET /cards/:id/foto (2026-10-29) — binario autenticado de la foto del cliente, proxy hacia
// Drive (bug real corregido: `fotoUrl` es el webViewLink de la página visor, nunca embebible en
// un <img src>). Permiso loyalty:read (no loyalty:tarjetas:editar): ver la foto es lectura, mismo
// criterio que GET /movements/:id/ficha/imagen en bank.routes.js (banks:read, no banks:ficha).
router.get('/cards/:id/foto', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  const { data, mimetype } = await cardService.obtenerFoto(req.params.id);
  res.set('Content-Type', mimetype || 'application/octet-stream');
  res.set('Content-Disposition', 'inline; filename="foto"');
  res.send(data);
}));

// Marcar como revisada (2026-10-29) — contraparte de GET /cards/pendientes-revision-kore de
// arriba. Mismo permiso que el resto de edición de tarjeta (loyalty:tarjetas:editar).
router.patch('/cards/:id/marcar-revisada', authenticate, permit(PERMISSIONS.LOYALTY_TARJETAS_EDITAR), asyncHandler(async (req, res) => {
  res.json(await cardService.marcarRevisada(req.params.id, req.user));
}));

router.put('/cards/:id/nivel', authenticate, permit(PERMISSIONS.LOYALTY_TARJETAS_NIVEL), asyncHandler(async (req, res) => {
  const { nivel, motivo } = req.body ?? {};
  res.json(await cardService.cambiarNivel(req.params.id, nivel, { motivo }, req.user));
}));

// ── Movimientos ───────────────────────────────────────────────────────────────
router.post('/cards/:id/acumulaciones', authenticate, permit(PERMISSIONS.LOYALTY_MOVIMIENTOS), asyncHandler(async (req, res) => {
  const { serieFolio } = req.body ?? {};
  const resultado = await ledgerService.registrarAcumulacion({ cardId: req.params.id, serieFolio }, req.user);
  res.status(201).json(resultado);
}));

router.post('/cards/:id/canjes', authenticate, permit(PERMISSIONS.LOYALTY_MOVIMIENTOS), asyncHandler(async (req, res) => {
  const { puntos, serieFolio } = req.body ?? {};
  const resultado = await ledgerService.registrarCanje({ cardId: req.params.id, puntos, serieFolio }, req.user);
  res.status(201).json(resultado);
}));

// AJUSTES: permiso independiente de LOYALTY_TARJETAS_NIVEL (specs/loyalty-permissions
// "Ajustes and Tarjetas:Nivel Do Not Imply Each Other") — ninguno de los dos
// sustituye al otro, cada uno gatea exclusivamente su propia ruta.
router.post('/cards/:id/ajustes', authenticate, permit(PERMISSIONS.LOYALTY_AJUSTES), asyncHandler(async (req, res) => {
  const { puntos, reasonId, justificacion } = req.body ?? {};
  const resultado = await ledgerService.registrarAjuste({ cardId: req.params.id, puntos, reasonId, justificacion }, req.user);
  res.status(201).json(resultado);
}));

// Pago de comisiones (2026-12-03, pedido explícito del usuario): 2% bonificación de puntos + 8%
// comisión en efectivo sobre el subtotal de una venta real en Kore. Permiso propio
// (loyalty:comisiones, nunca loyalty:ajustes) — ver rbac.js, mezcla dos riesgos a la vez.
// GET /preview es de solo lectura (no escribe nada, divergencia deliberada del patrón
// ACUMULACION/CANJE — ver docstring de previewPagoComisiones): permite mostrar el monto ANTES de
// confirmar. El POST nunca confía en lo que el preview mostró — recalcula todo desde cero.
router.get('/cards/:id/comisiones/preview', authenticate, permit(PERMISSIONS.LOYALTY_COMISIONES), asyncHandler(async (req, res) => {
  const { serieFolio, opcionBonificacion } = req.query ?? {};
  res.json(await ledgerService.previewPagoComisiones({ serieFolio, opcionBonificacion }));
}));

router.post('/cards/:id/comisiones', authenticate, permit(PERMISSIONS.LOYALTY_COMISIONES), asyncHandler(async (req, res) => {
  // `elabora`/`autoriza` (2026-12-03) YA NO se aceptan del cliente — se resuelven server-side
  // desde Configuración de Tuberos (ver registrarPagoComisiones), por eso ni se desestructuran acá.
  const { serieFolio, opcionBonificacion, justificacionEfectivo, agente, recibe } = req.body ?? {};
  const resultado = await ledgerService.registrarPagoComisiones(
    { cardId: req.params.id, serieFolio, opcionBonificacion, justificacionEfectivo, agente, recibe }, req.user,
  );
  res.status(201).json(resultado);
}));

// Comprobante PDF (2026-12-03, pedido explícito del usuario) — mismo permiso que el resto del
// flujo. El de preview es de solo lectura (no escribe nada, ver generarComprobantePreview); el
// oficial lee una fila YA persistida (su `id` es el folio real, nunca huérfano de una operación
// no confirmada). `inline` (no `attachment`): el frontend decide cómo mostrarlo/descargarlo —
// preview se abre en una pestaña nueva, el oficial se fuerza a disco ahí mismo con un <a download>.
router.get('/cards/:id/comisiones/preview/comprobante', authenticate, permit(PERMISSIONS.LOYALTY_COMISIONES), asyncHandler(async (req, res) => {
  const { serieFolio, opcionBonificacion, agente, recibe } = req.query ?? {};
  const pdf = await ledgerService.generarComprobantePreview(
    { cardId: req.params.id, serieFolio, opcionBonificacion, agente, recibe }, req.user,
  );
  res.set('Content-Type', 'application/pdf');
  res.set('Content-Disposition', 'inline; filename="pago-comision-vista-previa.pdf"');
  res.send(pdf);
}));

router.get('/cards/:id/comisiones/:movimientoId/comprobante', authenticate, permit(PERMISSIONS.LOYALTY_COMISIONES), asyncHandler(async (req, res) => {
  const pdf = await ledgerService.generarComprobanteOficial({ cardId: req.params.id, movimientoId: req.params.movimientoId });
  res.set('Content-Type', 'application/pdf');
  res.set('Content-Disposition', `inline; filename="pago-comision-${req.params.movimientoId}.pdf"`);
  res.send(pdf);
}));

// Reimpresión MANUAL (2026-12-04, pedido explícito del usuario) — ruta propia, distinta de la de
// arriba: esta SÍ escribe (deja rastro de auditoría de quién/cuándo + contador, ver
// loyalty-card-audit.service.js#registrarReimpresionComprobante), por eso POST y no GET. La
// descarga automática al confirmar el pago sigue pegándole a la ruta de arriba — nunca a esta.
router.post('/cards/:id/comisiones/:movimientoId/comprobante/reimprimir', authenticate, permit(PERMISSIONS.LOYALTY_COMISIONES), asyncHandler(async (req, res) => {
  const pdf = await ledgerService.reimprimirComprobante({ cardId: req.params.id, movimientoId: req.params.movimientoId }, req.user);
  res.set('Content-Type', 'application/pdf');
  res.set('Content-Disposition', `inline; filename="pago-comision-${req.params.movimientoId}.pdf"`);
  res.send(pdf);
}));

// ── Configuración ─────────────────────────────────────────────────────────────
// NOTA (D10): esto es LOYALTY_CONFIG/LOYALTY_READ, nunca el genérico
// config:manage — ese es admin-only y expone todas las secciones de
// Configuraciones Globales, no solo 'lealtad'.
router.get('/config', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.obtenerPorcentajes());
}));

router.put('/config/porcentajes', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.guardarPorcentajes(req.body, req.user));
}));

// Límite mensual de consultas con código (2026-11-09) — tope de ciclos de código completos
// ("solicitar" + "confirmar" exitoso) por tarjeta por mes calendario, en la consulta pública de
// puntos. Mismo criterio de permisos/contrato que CONGELAMIENTO arriba. `{ max: number | null }` —
// null = sin límite (sin configurar o en 0, ver loyalty-config.service.js).
router.get('/config/consulta-codigo-max-mes', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json({ max: await configService.obtenerConsultaCodigoMaxMes() });
}));

router.put('/config/consulta-codigo-max-mes', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json({ max: await configService.guardarConsultaCodigoMaxMes(req.body?.max, req.user) });
}));

// Límite de consultas SIN código (2026-11-20) — vistas extra dentro de la sesión corta que abre
// confirmarCodigoConsulta (ver loyalty-recovery.service.js#verConsultaSesion), sin pedir un código
// nuevo. Mismo criterio de permisos que arriba. `{ max: number }` — a diferencia de
// CONSULTA_CODIGO_MAX_MES, acá NUNCA es null: default 3 si nunca se configuró, 0 deshabilita de
// verdad las vistas extra (nunca "sin límite", ver loyalty-config.service.js).
router.get('/config/sesion-consulta-usos-max', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json({ max: await configService.obtenerSesionConsultaUsosMax() });
}));

router.put('/config/sesion-consulta-usos-max', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json({ max: await configService.guardarSesionConsultaUsosMax(req.body?.max, req.user) });
}));

// Backoff de regeneración del código OTP (2026-12-02, pedido explícito del usuario — hacerlo
// configurable). Mismo criterio de permisos que el resto. Los 5 campos SIEMPRE viajan juntos (ver
// docstring de guardarBackoffRegeneracionConfig en el backend) — no hay patch parcial acá.
router.get('/config/backoff-regeneracion', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.obtenerBackoffRegeneracionConfig());
}));

router.put('/config/backoff-regeneracion', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.guardarBackoffRegeneracionConfig(req.body, req.user));
}));

// Vigencia del código de autorización de canje (2026-11-13) — minutos que dura vigente el código
// de un solo uso que Numo manda al cliente para autorizar un canje de puntos en una venta de Kore
// (ver loyalty-kore-canje.service.js). Mismo criterio de permisos que arriba. A diferencia de
// CONGELAMIENTO/CONSULTA_CODIGO_MAX_MES, 0/vacío NO es válido acá (siempre hace falta una
// vigencia real) — default 5 si nunca se configuró.
router.get('/config/canje-codigo-vigencia', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json({ minutos: await configService.obtenerCanjeCodigoVigenciaMin() });
}));

router.put('/config/canje-codigo-vigencia', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json({ minutos: await configService.guardarCanjeCodigoVigenciaMin(req.body?.minutos, req.user) });
}));

// Permitir saldo negativo en canje de puntos en venta (2026-11-20, PROVISIONAL, pedido explícito
// del usuario) — decisión consumida por loyalty-kore-venta.service.js#_procesarUnAbonoNuevo.
// Mismo criterio de permisos que el resto. `{ habilitado: boolean }`, default false (bloquea saldo
// negativo, comportamiento de siempre) si nunca se configuró.
router.get('/config/permitir-saldo-negativo-canje', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json({ habilitado: await configService.obtenerPermitirSaldoNegativoCanje() });
}));

router.put('/config/permitir-saldo-negativo-canje', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json({ habilitado: await configService.guardarPermitirSaldoNegativoCanje(req.body?.habilitado, req.user) });
}));

// Envío de código OTP (2026-11-23, pedido explícito del usuario) — config-driven del canal de
// envío consumido por `loyalty/shared/otp-envio.adapter.js` (ver loyalty-config.service.js para el
// detalle completo). Mismo criterio de permisos/contrato que el resto de esta pantalla
// (LOYALTY_READ/LOYALTY_CONFIG). `modo`/`proveedor` son 2 claves independientes (no un grupo) —
// mismo criterio que CONGELAMIENTO/CONSULTA_CODIGO_MAX_MES arriba: cada una vive en su propia
// ruta porque el servicio ya las expone como 2 pares obtener/guardar separados.
router.get('/config/otp-envio-modo', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json({ modo: await configService.obtenerOtpEnvioModo() });
}));

router.put('/config/otp-envio-modo', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json({ modo: await configService.guardarOtpEnvioModo(req.body?.modo, req.user) });
}));

router.get('/config/otp-envio-proveedor', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json({ proveedor: await configService.obtenerOtpEnvioProveedor() });
}));

router.put('/config/otp-envio-proveedor', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json({ proveedor: await configService.guardarOtpEnvioProveedor(req.body?.proveedor, req.user) });
}));

// Credenciales/ajustes de WhatsApp Business Cloud API — acá SÍ es un único endpoint de grupo (a
// diferencia de modo/proveedor arriba): el servicio ya las expone como UN solo par
// obtener/guardar (`obtenerOtpWhatsappConfig`/`guardarOtpWhatsappConfig`, patch parcial — ver
// loyalty-config.service.js), así que replicar eso con 6 rutas individuales sería inventar una
// convención nueva en vez de seguir la que ya existe. `token`/`appSecret` son `esSecreto:true`
// (nunca se descifran para esta pantalla): se enmascaran acá con el MISMO placeholder fijo que ya
// usa el enmascarado genérico de Configuraciones Globales para cualquier config esSecreto (ver
// `global-config.service.js#listConfigsBySection`) — nunca el valor real, ni en el GET ni en la
// confirmación del PUT.
const _OTP_WHATSAPP_SECRET_MASK = '••••••••';
function _enmascararOtpWhatsapp(config) {
  return {
    ...config,
    token:              config.token ? _OTP_WHATSAPP_SECRET_MASK : null,
    appSecret:          config.appSecret ? _OTP_WHATSAPP_SECRET_MASK : null,
    // webhookVerifyToken (2026-11-30) — mismo criterio de enmascarado que token/appSecret.
    webhookVerifyToken: config.webhookVerifyToken ? _OTP_WHATSAPP_SECRET_MASK : null,
  };
}

router.get('/config/otp-whatsapp', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(_enmascararOtpWhatsapp(await configService.obtenerOtpWhatsappConfig()));
}));

router.put('/config/otp-whatsapp', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  const { phoneNumberId, wabaId, token, appSecret, templateNombre, templateIdioma, webhookVerifyToken } = req.body ?? {};
  const config = await configService.guardarOtpWhatsappConfig(
    { phoneNumberId, wabaId, token, appSecret, templateNombre, templateIdioma, webhookVerifyToken }, req.user,
  );
  res.json(_enmascararOtpWhatsapp(config));
}));

// Auditoría de eventos OTP (2026-11-13, pedido explícito del usuario) — quién pidió/validó un
// código, cuándo y con qué resultado, para la consulta pública Y el canje con Kore (mismo tabla,
// `tipo` distingue el flujo). Permiso dedicado LOYALTY_AUDITORIA (pedido explícito del usuario,
// reemplaza el LOYALTY_CONFIG original de esta misma sesión): expone teléfonos completos y
// patrones de intentos fallidos, más sensible que el resto de la configuración de Lealtad. NUNCA
// expone el código en sí — ver docstring de loyalty-security-event.service.js, decisión confirmada
// con el usuario de no revertir "nunca se persiste el código".
router.get('/auditoria/eventos-seguridad', authenticate, permit(PERMISSIONS.LOYALTY_AUDITORIA), asyncHandler(async (req, res) => {
  const { telefono, tipo, resultado, desde, hasta, limit, offset } = req.query ?? {};
  res.json(await securityEventService.listarEventosSeguridad({ telefono, tipo, resultado, desde, hasta, limit, offset }));
}));

// Auditoría del webhook de congelamiento por inactividad de Kore (2026-12-22, Opción C de la
// investigación cerrada con el usuario) — combina, SIN migración ni modelo nuevo, lo que
// `desactivacion_tarjeta` (LoyaltyCardAuditLog) y `cancelacion_puntos` (LoyaltyPointsLedger) ya
// persisten (ver loyalty-kore-congelamiento-auditoria.service.js). Mismo permiso LOYALTY_AUDITORIA
// que el resto de esta pantalla — igual de sensible (expone cardId/puntos movidos por tarjeta).
router.get('/auditoria/congelamiento-kore', authenticate, permit(PERMISSIONS.LOYALTY_AUDITORIA), asyncHandler(async (req, res) => {
  const { desde, hasta, limit, offset, search } = req.query ?? {};
  res.json(await congelamientoAuditoriaService.listarAuditoriaCongelamientoKore({ desde, hasta, limit, offset, search }));
}));

// Reporte "Anomalías" (2026-12-21, pedido explícito del usuario) — a diferencia del resto de
// Reportes de Tuberos (agregan en memoria sobre /ledger/export y /cards/export), este corre su
// propia detección server-side (ver loyalty-anomalias.service.js). desde/hasta OBLIGATORIOS.
// Permiso propio, nunca loyalty:read — ver rbac.js#LOYALTY_REPORTES_ANOMALIAS.
router.get('/reportes/anomalias', authenticate, permit(PERMISSIONS.LOYALTY_REPORTES_ANOMALIAS), asyncHandler(async (req, res) => {
  const { desde, hasta } = req.query ?? {};
  res.json(await anomaliasService.generarReporteAnomalias({ desde, hasta }));
}));

// Especialidades (2026-10-23) — catálogo de referencia, mismo criterio de permisos que arriba:
// LOYALTY_READ para leer, LOYALTY_CONFIG para editar. Fusionado acá (en vez del config:manage
// genérico) para que toda la configuración de Lealtad viva en una sola pantalla.
router.get('/config/especialidades', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.obtenerEspecialidades());
}));

router.put('/config/especialidades', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.guardarEspecialidades(req.body?.especialidades, req.user));
}));

// Foto de clientes (2026-10-29) — Folder ID de Drive consumido por drive-loyalty-foto.service.js,
// gestionado desde acá por el mismo motivo que Especialidades arriba (sección 'lealtad' oculta del
// riel genérico de Configuraciones Globales).
router.get('/config/foto-folder', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json({ folderId: await configService.obtenerFotoFolderId() });
}));

router.put('/config/foto-folder', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json({ folderId: await configService.guardarFotoFolderId(req.body?.folderId, req.user) });
}));

// Comprobante de Pago de comisiones (2026-12-03, pedido explícito del usuario: "hazlo
// configurable") — RFC/teléfono/fax/correo de la empresa + defaults de los 3 firmantes impresos.
// Mismo permiso loyalty:config que el resto de esta pantalla (nunca config:manage genérico).
router.get('/config/comprobante-comisiones', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.obtenerComprobanteComisionesConfig());
}));

router.put('/config/comprobante-comisiones', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.guardarComprobanteComisionesConfig(req.body, req.user));
}));

// Bonificación de Pago de comisiones (2026-12-24, pedido explícito del usuario: "hazlo
// completamente configurable") — Opción A/B de % efectivo+puntos, mismo permiso que el resto.
router.get('/config/comision-bonificacion', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.obtenerComisionBonificacionConfig());
}));

router.put('/config/comision-bonificacion', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.guardarComisionBonificacionConfig(req.body, req.user));
}));

// Historial de un valor de configuración de Lealtad (2026-10-29) — el audit log YA se escribe en
// cada guardado (ver global-config.service.js#setValue), esto solo expone la UI para verlo desde
// Lealtad sin pedirle config:manage al staff. Mismo permiso que YA gatea guardar estos valores
// (LOYALTY_CONFIG), nunca el config:manage genérico de GET /api/config/:configId/audit.
router.get('/config/historial/:clave', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.obtenerHistorial(req.params.clave));
}));

// `categoria` (split 2026-11-03): filtra entre "Motivos de ajuste" y "Catálogo de
// bonificaciones" — ver loyalty-config.service.js#listarReasons. Query param opcional, sin él
// trae ambas categorías (ej. el selector de un AJUSTE nuevo en movimiento-modal).
router.get('/reasons', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  const reasons = await configService.listarReasons({
    soloActivos: req.query.soloActivos === 'true',
    categoria:   req.query.categoria,
  });
  // `soloVisibles=true` (2026-12-28, ver User.js): SOLO lo manda el selector de "Registrar
  // ajuste"/"Registrar bonificación" (movimiento-modal) — el catálogo de administración
  // (Configuración de Tuberos) y las lecturas de historial/reportes nunca lo mandan, a propósito:
  // necesitan ver el catálogo completo para no perder la etiqueta de un ajuste ya aplicado antes.
  if (req.query.soloVisibles === 'true') {
    const permitidos = await _ajustesPermitidos(req, req.query.categoria);
    if (permitidos) return res.json(reasons.filter(r => permitidos.has(r.id)));
  }
  res.json(reasons);
}));

router.post('/reasons', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.status(201).json(await configService.crearReason(req.body ?? {}));
}));

router.patch('/reasons/:id', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.editarReason(req.params.id, req.body ?? {}));
}));

router.get('/sucursales', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.listarSucursales());
}));

router.patch('/sucursales/:id', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.actualizarSucursal(req.params.id, req.body ?? {}));
}));

// Promociones (bono extra sobre acumulación, por periodo — ej. "Buen Fin").
router.get('/promociones', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.listarPromociones({ soloActivas: req.query.soloActivas === 'true' }));
}));

router.post('/promociones', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.status(201).json(await configService.crearPromocion(req.body ?? {}));
}));

router.patch('/promociones/:id', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.editarPromocion(req.params.id, req.body ?? {}));
}));

// Catálogos de Kore (conceptos/formas de pago) espejados para configurar qué
// ventas acumulan puntos (2026-10-26) — `acumulaPuntos`/`esPuntos` son
// SIEMPRE manuales, un sync nunca los pisa (ver loyalty-config.service.js).
router.get('/config/conceptos-kore', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.listarConceptosKore({ soloActivos: req.query.soloActivos === 'true' }));
}));

router.post('/config/conceptos-kore/sync', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.sincronizarConceptosKore());
}));

router.patch('/config/conceptos-kore/:id', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.actualizarConceptoKore(req.params.id, req.body ?? {}));
}));

router.get('/config/formas-pago-kore', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.listarFormasPagoKore({ soloActivos: req.query.soloActivos === 'true' }));
}));

router.post('/config/formas-pago-kore/sync', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.sincronizarFormasPagoKore());
}));

router.patch('/config/formas-pago-kore/:id', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.actualizarFormaPagoKore(req.params.id, req.body ?? {}));
}));

// Catálogo de niveles de Kore (2026-11-06) — a diferencia de conceptos/formas de pago, acá
// `porcentaje` SÍ viene autoritativo de Kore (Numo ya no configura % propio). `esInicial` es el
// ÚNICO campo editable por Numo (qué nivel le toca a una tarjeta nueva).
router.get('/config/niveles-kore', authenticate, permit(PERMISSIONS.LOYALTY_READ), asyncHandler(async (req, res) => {
  res.json(await configService.listarNivelesKore({ soloActivos: req.query.soloActivos === 'true' }));
}));

router.post('/config/niveles-kore/sync', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.sincronizarNivelesKore());
}));

router.patch('/config/niveles-kore/:id', authenticate, permit(PERMISSIONS.LOYALTY_CONFIG), asyncHandler(async (req, res) => {
  res.json(await configService.actualizarNivelKore(req.params.id, req.body ?? {}));
}));

module.exports = router;
