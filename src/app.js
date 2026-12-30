require('dotenv').config();
const config = require('./config/env');
const http        = require('http');
const express     = require('express');
const helmet      = require('helmet');
const cors        = require('cors');
const morgan      = require('morgan');
const compression = require('compression');
const rateLimit   = require('express-rate-limit');
const { RedisStore } = require('rate-limit-redis');
const redisClient = require('./shared/utils/redis-client');
const socketMgr   = require('./banks/shared/socket');
const { trafficTracker } = require('./system-monitor/traffic-tracker.middleware');
const { guardarUltimoShutdown } = require('./system-monitor/system-monitor-historial.service');

// Bajo cluster nativo (src/cluster.js), este proceso es un worker — solo el
// primero (id===1) corre tareas de arranque "una sola vez" (cron jobs, seed,
// housekeeping). Sin cluster (node src/app.js directo, como en dev local),
// cluster.isWorker es false y esta condición es simplemente true siempre —
// cero regresión para quien no usa cluster.js todavía.
const { esWorkerPrimario } = require('./shared/utils/cluster-primario');
const ES_WORKER_PRIMARIO = esWorkerPrimario();

const { connectDB, disconnectDB } = require('./config/database');
const { checkMongoOk, checkPostgresOk } = require('./shared/utils/db-health');
const seed             = require('./banks/scripts/seed');
const { logger }   = require('./shared/utils/logger');
const errorHandler = require('./shared/middleware/error-handler');

// Registrado ACÁ (antes de `new RedisStore(...)` más abajo, tanto el del limiter
// global de este archivo como los 4 de loyalty-public.routes.js) y no dentro de
// `startServer()` como el resto de los handlers de proceso (ver el comentario
// junto a 'uncaughtException', más abajo, que explica el motivo): sin Redis
// levantado, `RedisStore` (rate-limit-redis) dispara sus llamadas SCRIPT LOAD de
// forma async-sin-await al CONSTRUIRSE — mucho antes de que `startServer()`
// llegara a registrar este mismo handler. Esa promesa rechaza, y sin un handler
// YA puesto en ese momento el proceso moría con un crash crudo (reproducido
// corriendo el proceso real sin Redis), pasando por encima del criterio de este
// proyecto de "un fallo de infra no fatal se loguea y sigue".
process.on('unhandledRejection', (reason) => {
  // Antes se interpolaba `reason` directo en el string, perdiendo el .stack — el
  // logger sí lo soporta (mismo mecanismo que ya usa error-handler.js) si se lo
  // pasamos como meta en vez de stringificarlo de entrada.
  logger.error(`[unhandledRejection] ${reason?.message || reason}`, { stack: reason?.stack });
});

// Domain routers — Banks module
const bankRoutes              = require('./banks/domains/banks/bank.routes');
const accountPlanRoutes       = require('./banks/domains/account-plan/account-plan.routes');
const centrosCostoRoutes      = require('./banks/domains/centros-costo/centros-costo.routes');
const reportesPorFacturarRoutes = require('./banks/domains/reportes-por-facturar/reportes-por-facturar.routes');
const cuentasClientesRoutes = require('./banks/domains/cuentas-clientes/cuentas-clientes.routes');
const terminalesRoutes        = require('./banks/domains/terminales/terminales.routes');
const clientesRoutes          = require('./banks/domains/clientes/clientes.routes');
const collectionRequestRoutes = require('./banks/domains/collection-requests/collection-request.routes');
// solicitud-cobro-numo-shopify (PR2, Phase 3.4): bandeja de ventas Shopify Payments
// registradas DESDE Numo — dominio nuevo, nunca importa CollectionRequest ni Kore (ver
// design.md "Technical Approach"). Montado como cualquier otro router de bancos, SIN gate de
// worker (las rutas HTTP deben responder en TODOS los workers; solo el cron recurrente de
// numoShopifyMatchCron.js se gatea, ver más abajo).
const numoCollectionRequestRoutes = require('./banks/domains/numo-collection-requests/numo-collection-request.routes');
const bankErpRoutes           = require('./banks/domains/erp/erp.routes');
const erpReversionRoutes      = require('./banks/domains/erp/erp-reversion.routes');
const userRoutes              = require('./banks/domains/users/user.routes');
const polizaRoutes            = require('./banks/domains/polizas/poliza.routes');
const polizaAuditRoutes       = require('./banks/domains/polizas/poliza-audit.routes');
const cfdiMappingRoutes       = require('./banks/domains/cfdi-mapping/cfdi-mapping.routes');
const notificacionRoutes      = require('./banks/domains/notificaciones/notificacion.routes');
const configRoutes            = require('./shared/routes/config.routes');
const systemMonitorRoutes     = require('./system-monitor/system-monitor.routes');
const espaciosRoutes          = require('./shared/routes/espacios.routes');

// Domain routers — Loyalty module (Sistema de Lealtad, PR4/8 sistema-lealtad)
const loyaltyPublicRoutes     = require('./loyalty/loyalty-public.routes');
const loyaltyWhatsappWebhookRoutes = require('./loyalty/domains/public/loyalty-whatsapp-webhook.routes');
const loyaltyRoutes           = require('./loyalty/loyalty.routes');
const loyaltyImportRoutes     = require('./loyalty/domains/import/loyalty-import.routes');
const loyaltyKoreVentaRoutes  = require('./loyalty/domains/ledger/loyalty-kore-venta.routes');
const loyaltyKoreClienteRoutes = require('./loyalty/domains/kore-match/loyalty-kore-cliente.routes');
const loyaltyKoreNivelRoutes  = require('./loyalty/domains/kore-match/loyalty-kore-nivel.routes');
const loyaltyKoreCongelamientoRoutes = require('./loyalty/domains/ledger/loyalty-kore-congelamiento.routes');

// Domain routers — Visor module
const authRoutes             = require('./visor/routes/auth');
const cfdiRoutes             = require('./visor/routes/cfdis');
const comparisonRoutes       = require('./visor/routes/comparisons');
const discrepancyRoutes      = require('./visor/routes/discrepancies');
const reportRoutes           = require('./visor/routes/reports');
const satRoutes              = require('./visor/routes/sat');
const entityRoutes           = require('./visor/routes/entities');
const driveRoutes            = require('./visor/routes/drive');
const periodosFiscalesRoutes = require('./visor/routes/periodos-fiscales');
const visorErpRoutes         = require('./visor/routes/erp');
const scheduleRoutes         = require('./visor/routes/schedule');

const app = express();

// Confiar en el proxy inverso (nginx) para leer X-Forwarded-For correctamente.
// Sin esto, express-rate-limit lanza ERR_ERL_UNEXPECTED_X_FORWARDED_FOR.
app.set('trust proxy', 1);

// Tracker de tráfico (panel de Tráfico del Sistema, admin-only) — montado ANTES que
// helmet/cors/rate-limit a propósito: así también cuenta las requests que el
// rate-limiter corta con 429, que son justo la señal más importante en un pico de
// problemas. No depende de body parsing, así que puede ir primero sin riesgo.
app.use(trafficTracker);

// ── Security ──────────────────────────────────────────────────────────────────
app.use(helmet());
app.use(cors({
  origin:      process.env.CORS_ORIGIN || 'http://localhost:4200',
  credentials: true,
}));

// Rate limiting — global: 600 req / 15 min (40/min promedio). Store en Redis
// (RedisStore de rate-limit-redis) para que el límite sea real cross-worker
// bajo cluster nativo (src/cluster.js) — sin esto, cada worker llevaría su
// propia cuenta en memoria y el límite efectivo sería `max * workers`.
// `prefix` propio ('rl:global:') para no compartir keys de Redis con los
// limiters dedicados de loyalty-public.routes.js (mismo redisClient, mismo
// IP como key por default — sin prefijos distintos, dos limiters distintos
// pisarían el mismo contador).
const limiter = rateLimit({
  windowMs: config.rateLimit.windowMs,
  max:      config.rateLimit.max,
  standardHeaders: true,
  legacyHeaders:   false,
  // `passOnStoreError: true` (hallazgo real 2026-11-11, bloqueaba TODO el tráfico
  // en dev local sin Redis levantado): sin esto, un error del store (Redis caído,
  // o el cliente en estado 'closed' tras agotar el reconnectStrategy acotado de
  // redis-client.js) hace que express-rate-limit llame `next(error)` — el error
  // termina frenando la request entera en vez de solo perder el rate limit
  // distribuido. Con esto, un fallo de Redis degrada a "sin límite" (logueado por
  // la propia librería), nunca tumba el tráfico — mismo criterio de "Redis caído
  // nunca debe bloquear nada" ya aplicado al adapter de sockets.
  passOnStoreError: true,
  store: new RedisStore({
    prefix:      'rl:global:',
    sendCommand: (...args) => redisClient.sendCommand(args),
  }),
  handler: (req, res) => {
    const resetMs = req.rateLimit.resetTime instanceof Date
      ? req.rateLimit.resetTime.getTime()
      : (req.rateLimit.resetTime || Date.now() + 60000);
    const retryAfter = Math.max(1, Math.ceil((resetMs - Date.now()) / 1000));
    res.status(429).json({
      success:    false,
      error:      'Demasiadas solicitudes, intenta más tarde.',
      code:       'RATE_LIMIT_EXCEEDED',
      retryAfter,
    });
  },
});
app.use('/api/', limiter);

// ── Body parsing & compression ────────────────────────────────────────────────
// `verify` (2026-11-30, webhook de estado de entrega de Meta): guarda el body CRUDO en
// `req.rawBody` para poder recalcular el HMAC-SHA256 de `X-Hub-Signature-256` — ver
// loyalty-whatsapp-webhook.routes.js/.service.js. No afecta a ninguna otra ruta (`req.body` ya
// parseado sigue funcionando exactamente igual para todas), solo agrega esta referencia extra.
app.use(express.json({ limit: '10mb', verify: (req, res, buf) => { req.rawBody = buf; } }));
app.use(express.urlencoded({ extended: true, limit: '10mb' }));
app.use(compression());

// ── Logging ───────────────────────────────────────────────────────────────────
app.use(morgan('combined', {
  stream: { write: (msg) => logger.info(msg.trim()) },
}));

// ── Health check ──────────────────────────────────────────────────────────────
// Verifica el estado real de las conexiones a MongoDB y PostgreSQL.
// Docker usa este endpoint para marcar el contenedor como healthy/unhealthy.
app.get('/health', async (_req, res) => {
  const mongoOk = checkMongoOk();
  const pgOk    = await checkPostgresOk();

  const allOk  = mongoOk && pgOk;
  const status = allOk ? 'ok' : 'degraded';

  res.status(allOk ? 200 : 503).json({
    status,
    timestamp: new Date().toISOString(),
    version:   '3.0.0',
    databases: {
      mongo:    mongoOk ? 'connected' : 'disconnected',
      postgres: pgOk    ? 'connected' : 'disconnected',
    },
  });
});

// ── API routes ────────────────────────────────────────────────────────────────
// Banks module
app.use('/api/banks',                bankRoutes);
app.use('/api/account-plan',         accountPlanRoutes);
app.use('/api/centros-costo',        centrosCostoRoutes);
app.use('/api/reportes-por-facturar', reportesPorFacturarRoutes);
app.use('/api/cuentas-clientes', cuentasClientesRoutes);
app.use('/api/terminales',           terminalesRoutes);
app.use('/api/clientes',             clientesRoutes);
app.use('/api/collection-requests',  collectionRequestRoutes);
app.use('/api/numo-collection-requests', numoCollectionRequestRoutes);
// Registra en bank.service.js el hook que revierte una NumoCollectionRequest 'conciliada' a
// 'buscando' cuando se desvincula su erpId (numo-collection-request.service.js#init, escrito
// en PR1 — needs this wiring to activate). Ungated a propósito (como el resto de los init()
// de hooks de este archivo, ver caja-transferencia-revert.service.js#init() dentro de
// erp.routes.js) — el hook debe estar registrado en TODOS los workers, no solo el primario,
// porque la desvinculación puede llegar a cualquiera de ellos.
require('./banks/domains/numo-collection-requests/numo-collection-request.service').init();
// Rutas ERP del módulo de bancos: CxC, cobros Kore, CYC, formas de pago.
// Comparte prefijo /api/erp con visorErpRoutes (abajo); no hay colisión de paths.
// Express evalúa este router primero y hace fall-through al siguiente si no hay match.
app.use('/api/erp',                  bankErpRoutes);
// Webhook de Kore (reversión/cancelación de CxC vinculada) + bandeja de auditoría. Prefijo
// propio bajo /api/erp: erp.routes.js NO aplica authenticate a nivel de router (lo aplica
// ruta por ruta), así que este montaje comparte el mismo comportamiento — el POST raíz de
// erp-reversion.routes.js sigue autenticándose solo con X-Api-Key (verifyKoreApiKey), nunca
// con Auth0, sin que ningún app.use() de nivel superior pueda interponerse por accidente.
app.use('/api/erp/cxc-reversiones',  erpReversionRoutes);
app.use('/api/users',                userRoutes);
app.use('/api/polizas',              polizaRoutes);
app.use('/api/polizas-auditoria',    polizaAuditRoutes);
app.use('/api/cfdi-mapping',         cfdiMappingRoutes);
app.use('/api/notificaciones',       notificacionRoutes);
app.use('/api/config',               configRoutes);
app.use('/api/system-monitor',       systemMonitorRoutes);
app.use('/api/espacios',             espaciosRoutes);

// Visor module
app.use('/api/auth',              authRoutes);
app.use('/api/cfdis',             cfdiRoutes);
app.use('/api/comparisons',       comparisonRoutes);
app.use('/api/discrepancies',     discrepancyRoutes);
app.use('/api/reports',           reportRoutes);
app.use('/api/sat',               satRoutes);
app.use('/api/entities',          entityRoutes);
app.use('/api/drive',             driveRoutes);
app.use('/api/periodos-fiscales', periodosFiscalesRoutes);
// Rutas ERP del módulo visor: carga/previsualización de facturas y enriquecimiento de pagos.
app.use('/api/erp',               visorErpRoutes);
app.use('/api/schedule',          scheduleRoutes);

// Loyalty module (Sistema de Lealtad) — la rama pública va SIEMPRE antes que la
// de staff (D9, design.md): ningún middleware de autenticación puede quedar
// interpuesto por accidente delante del lookup anónimo. Ambas comparten el
// limiter global `/api/` ya montado arriba; el router público además apila su
// propio `express-rate-limit` dedicado (ver loyalty-public.routes.js).
app.use('/api/loyalty/public',    loyaltyPublicRoutes);
// Webhook de estado de entrega de WhatsApp (Meta, 2026-11-30) — router separado en el MISMO
// prefijo (mismo patrón que los webhooks de Kore en '/api/loyalty/kore'), a propósito fuera del
// rate limiter dedicado de loyaltyPublicRoutes (pensado para tráfico anónimo, no para Meta).
app.use('/api/loyalty/public',    loyaltyWhatsappWebhookRoutes);
// Más específica que '/api/loyalty' — se monta antes para no depender del
// fallthrough del router genérico (que no conoce esta subruta de todos modos).
app.use('/api/loyalty/import',    loyaltyImportRoutes);
// Webhook Kore→Numo de venta (acumulación/devengación de puntos, 2026-10-26) — API key
// server-to-server, no sesión Numo. Más específica que '/api/loyalty', se monta antes.
app.use('/api/loyalty/kore',      loyaltyKoreVentaRoutes);
// Webhook Kore→Numo de catálogo de clientes (altas/bajas/actualizaciones, 2026-10-27) — mismo
// prefijo que loyaltyKoreVentaRoutes, router separado por dominio (venta vs. catálogo).
app.use('/api/loyalty/kore',      loyaltyKoreClienteRoutes);
// Webhook Kore→Numo de catálogo de niveles (altas/ajustes/bajas, 2026-11-06) — mismo prefijo,
// router separado por dominio (venta vs. catálogo de clientes vs. catálogo de niveles).
app.use('/api/loyalty/kore',      loyaltyKoreNivelRoutes);
// Webhook Kore→Numo de congelamiento por inactividad (cancelación de puntos/desactivación de
// tarjeta, 2026-11-26) — reemplaza el cron diario que vivía en loyalty/jobs/: Kore ahora controla
// la cadencia de ambos eventos, Numo solo los recibe y aplica. Router propio (domains/ledger/),
// mismo prefijo que el resto de webhooks de Kore.
app.use('/api/loyalty/kore',      loyaltyKoreCongelamientoRoutes);
app.use('/api/loyalty',           loyaltyRoutes);

// Dev-only: emite tokens de prueba (HS256) sin pasar por Auth0. Nunca se
// registra en producción, ni siquiera si TEST_AUTH_SECRET quedó puesta por error.
if (process.env.NODE_ENV !== 'production' && process.env.TEST_AUTH_SECRET) {
  const devAuthRoutes = require('./shared/routes/dev-auth.routes');
  app.use('/api/dev/test-token', devAuthRoutes);
  logger.warn('[dev] POST /api/dev/test-token habilitado — SOLO usar en desarrollo/pruebas, nunca en producción');
}

// ── 404 ───────────────────────────────────────────────────────────────────────
app.use((_req, res) => {
  res.status(404).json({ error: 'Ruta no encontrada' });
});

// ── Error handler (must be last) ──────────────────────────────────────────────
app.use(errorHandler);

// ── Start server ──────────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3000;

const startServer = async () => {
  await connectDB();

  // Cron jobs, seed y housekeeping de arranque corren UNA SOLA VEZ — bajo cluster
  // nativo (src/cluster.js) con N workers, si este bloque corriera en todos, los
  // 9 cron jobs se registrarían N veces (puntos de Lealtad descontados N veces,
  // alertas mandadas N veces, etc.) y N workers competirían sembrando el catálogo
  // en paralelo. `connectDB()` (arriba) y el server HTTP (abajo) quedan FUERA del
  // gate: toda instancia de Node, sea primario standalone o cada worker, necesita
  // su propia conexión a BD y debe levantar su propio servidor para atender requests.
  if (ES_WORKER_PRIMARIO) {
    // Limpiar sesiones de comparación que quedaron en 'running' por un reinicio anterior.
    // Si el proceso fue interrumpido (deploy, OOM, SIGKILL) mientras corría un batch,
    // la sesión nunca llegó a marcarse 'completed' o 'failed' → queda en 'running' para siempre.
    try {
      const ComparisonSession = require('./visor/models/ComparisonSession');
      const { modifiedCount } = await ComparisonSession.updateMany(
        { status: 'running' },
        { $set: { status: 'failed', completedAt: new Date(), failureReason: 'Servidor reiniciado mientras el proceso estaba en curso' } },
      );
      if (modifiedCount > 0) {
        logger.warn(`[startup] ${modifiedCount} sesión(es) de comparación quedaron en 'running' — marcadas como 'failed'`);
      }
    } catch (err) {
      logger.error('[startup] No se pudieron limpiar sesiones zombie:', err.message);
    }

    require('./visor/jobs/satSyncJob');
    require('./banks/jobs/erpSyncCron');
    require('./banks/jobs/estadisticaPorFacturarCron');
    require('./banks/jobs/cuentasClientesCron');
    require('./banks/jobs/fichasPrecalculoCron');
    require('./banks/jobs/cajaTransferenciaSyncCron');
    require('./banks/jobs/anticipoGeneradoReconciliacionCron');
    require('./banks/jobs/conciliacionRealHuerfanaCron');
    require('./banks/jobs/conciliacionBorradorCron');
    // solicitud-cobro-numo-shopify (PR2, Phase 3.4) — este require-site gateado es REDUNDANTE
    // con el gate interno de numoShopifyMatchCron.js (el módulo ya se requiere, sin gate,
    // desde numo-collection-request.routes.js para /:id/buscar) — se deja de todos modos por
    // consistencia con el resto de los cron jobs de este bloque; Node cachea el módulo, así
    // que cron.schedule(...) solo se ejecuta una vez sin importar cuál require llegue primero.
    require('./banks/jobs/numoShopifyMatchCron');
    require('./visor/jobs/credencialesAlertJob');
    require('./visor/jobs/cfdiCanceladoNotificacionJob');
    require('./system-monitor/system-monitor.cron');
    require('./visor/jobs/cfdisNoRecuperadosAlertJob');
    await require('./visor/sat/credenciales').asegurarTtlIndice();
    await require('./visor/jobs/satSyncJob').liberarVerificandoHuerfanos();
    await require('./visor/jobs/backendCaidoAlertJob').revisarCaidaAlArrancar();
    await require('./banks/jobs/conciliacionRealHuerfanaCron').recuperarCorridasHuerfanas();
    try {
      await seed();
    } catch (err) {
      logger.error('[seed] Error en seed (no fatal):', err.message);
    }
  }
  const server = http.createServer(app);
  await socketMgr.init(server);
  server.listen(PORT, () => {
    logger.info(`Servidor corriendo en puerto ${PORT} [${process.env.NODE_ENV || 'development'}]`);
  });

  // ── Graceful shutdown ────────────────────────────────────────────────────────
  // Docker envía SIGTERM antes de matar el contenedor. Tenemos ~10 s para:
  //  1. Dejar de aceptar conexiones nuevas.
  //  2. Eliminar credenciales e.firma de jobs SAT activos (seguridad).
  //  3. Cerrar conexiones a BD para evitar conexiones huérfanas.
  // Si no terminamos en SHUTDOWN_TIMEOUT_MS, process.exit(1) fuerza el cierre.
  const SHUTDOWN_TIMEOUT_MS = 9_000;

  const shutdown = async (signal) => {
    logger.warn(`[Shutdown] ${signal} recibido — iniciando graceful shutdown...`);

    // Timeout de seguridad: si algo se cuelga, matar igual
    const forceExit = setTimeout(() => {
      logger.error('[Shutdown] Timeout — forzando process.exit(1)');
      process.exit(1);
    }, SHUTDOWN_TIMEOUT_MS);
    forceExit.unref(); // no impedir que el event loop cierre si termina antes

    // 0. Registrar la razón de ESTE shutdown — a diferencia de toda otra
    // persistencia fire-and-forget de este archivo, esta SÍ se espera: el proceso
    // está por salir, no hay un "después" para que corra en segundo plano. Permite
    // distinguir al arrancar entre un despliegue (SIGTERM/SIGINT, este log) y una
    // caída silenciosa real (SIGKILL/OOM — nunca llega a correr este código, ver
    // construirDiagnosticoReinicio() en system-monitor.service.js).
    try {
      await guardarUltimoShutdown({ ts: new Date(), razon: signal });
    } catch (shutdownLogErr) {
      logger.error(`[Shutdown] Error registrando la razón del shutdown: ${shutdownLogErr.message}`);
    }

    // 1. Dejar de aceptar nuevas conexiones HTTP
    server.close();

    // 2. Limpiar credenciales SAT de jobs activos en memoria
    try {
      const { cleanupActiveJobs } = require('./visor/controllers/sat.controller');
      await cleanupActiveJobs();
      logger.info('[Shutdown] Credenciales SAT activas eliminadas');
    } catch (cleanErr) {
      logger.error(`[Shutdown] Error limpiando credenciales SAT: ${cleanErr.message}`);
    }

    // 3. Cerrar conexiones a bases de datos
    try {
      await disconnectDB();
      logger.info('[Shutdown] Bases de datos desconectadas');
    } catch (dbErr) {
      logger.error(`[Shutdown] Error cerrando DBs: ${dbErr.message}`);
    }

    // 4. Cerrar conexiones Redis (cliente de rate limiters + adapter de sockets)
    try {
      await redisClient.quit();
      await socketMgr.closeRedisAdapter();
      logger.info('[Shutdown] Conexiones Redis cerradas');
    } catch (redisErr) {
      logger.error(`[Shutdown] Error cerrando Redis: ${redisErr.message}`);
    }

    clearTimeout(forceExit);
    logger.info('[Shutdown] Completado — saliendo con código 0');
    process.exit(0);
  };

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT',  () => shutdown('SIGINT'));

  // Capturar excepciones no manejadas para logearlas antes de morir
  process.on('uncaughtException', (err) => {
    logger.error(`[uncaughtException] ${err.message}`, err);
    shutdown('uncaughtException');
  });
  // El handler de 'unhandledRejection' vive al TOPE del archivo (ver arriba, cerca de
  // `require('./shared/utils/logger')`) — no acá. Motivo (hallado corriendo el proceso
  // real sin Redis levantado, 2026-11-11): `RedisStore` (rate-limit-redis) dispara sus
  // llamadas SCRIPT LOAD de forma async-sin-await al construirse (`new RedisStore(...)`,
  // en `const limiter = ...` más arriba Y en loyalty-public.routes.js), ANTES de que
  // `startServer()` llegara a esta línea. Sin Redis disponible, esa promesa rechaza, y
  // sin un handler YA registrado en ese momento el proceso moría con un crash sin pasar
  // por el logger — justo lo que esta sección decía evitar ("un fallo de infra no fatal
  // se loguea y sigue"), así que el registro se adelantó al require de este módulo.
};

startServer().catch((err) => {
  logger.error('Error iniciando servidor:', err);
  process.exit(1);
});

module.exports = app;

