'use strict';

/**
 * shared/models/postgres/index.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Punto de entrada para todos los modelos Sequelize.
 * Define asociaciones y expone `syncModels` para el bootstrap de la app.
 *
 * Orden de sincronización:
 *   1. Tablas sin dependencias externas (User, BankConfig, Entity)
 *   2. Tablas con auto-referencia (AccountPlan → parent_id)
 *   3. Tablas con FK a otras tablas ya creadas (PeriodoFiscal → users)
 */

const User              = require('./User');
const BankConfig        = require('./BankConfig');
const BankRule          = require('./BankRule');
const AccountPlan       = require('./AccountPlan');
const Entity            = require('./Entity');
const PeriodoFiscal     = require('./PeriodoFiscal');
const CierreMesHistorico = require('./CierreMesHistorico');
const ReportePorFacturar = require('./ReportePorFacturar');
const Permission        = require('./Permission');
const Role              = require('./Role');
const Poliza            = require('./Poliza');
const PolizaMovimiento  = require('./PolizaMovimiento');
const CfdiMappingRule   = require('./CfdiMappingRule');
const CentroCosto       = require('./CentroCosto');
const Terminal          = require('./Terminal');
const ClienteCatalogo   = require('./ClienteCatalogo');
const CobroSucursalPendiente = require('./CobroSucursalPendiente');
const CobroSucursalPendienteCobranza = require('./CobroSucursalPendienteCobranza');
const Notificacion      = require('./Notificacion');
const ConfigSection     = require('./ConfigSection');
const GlobalConfig      = require('./GlobalConfig');
const ConfigAuditLog    = require('./ConfigAuditLog');
const LoyaltyCard             = require('./LoyaltyCard');
const LoyaltyPointsLedger     = require('./LoyaltyPointsLedger');
const LoyaltyTierHistory      = require('./LoyaltyTierHistory');
const LoyaltyCardAuditLog     = require('./LoyaltyCardAuditLog');
const LoyaltyAdjustmentReason = require('./LoyaltyAdjustmentReason');
const LoyaltyPendingEnrollment = require('./LoyaltyPendingEnrollment');
const LoyaltyPromotion        = require('./LoyaltyPromotion');
const LoyaltySecurityEvent    = require('./LoyaltySecurityEvent');
const LoyaltyKoreConcepto     = require('./LoyaltyKoreConcepto');
const LoyaltyKoreFormaPago    = require('./LoyaltyKoreFormaPago');
const LoyaltyKoreNivel        = require('./LoyaltyKoreNivel');
const LoyaltyKoreVentaFallida = require('./LoyaltyKoreVentaFallida');
const LoyaltyKoreVentaLog     = require('./LoyaltyKoreVentaLog');
const LoyaltyWhatsappDeliveryStatus = require('./LoyaltyWhatsappDeliveryStatus');
const PolizaAuditLog    = require('./PolizaAuditLog');

// ── Asociaciones ──────────────────────────────────────────────────────────────

/** Árbol de cuentas contables */
AccountPlan.belongsTo(AccountPlan, { foreignKey: 'parentId', as: 'parent'   });
AccountPlan.hasMany  (AccountPlan, { foreignKey: 'parentId', as: 'children' });

/** Períodos fiscales creados por usuarios */
PeriodoFiscal.belongsTo(User, { foreignKey: 'createdBy', as: 'creator' });
User.hasMany(PeriodoFiscal,  { foreignKey: 'createdBy', as: 'periodos' });

/** Historial de cierres de mes (uno por cada vez que se cierra un período) */
CierreMesHistorico.belongsTo(PeriodoFiscal, { foreignKey: 'periodoFiscalId', as: 'periodoFiscal' });
PeriodoFiscal.hasMany(CierreMesHistorico,   { foreignKey: 'periodoFiscalId', as: 'cierres' });
CierreMesHistorico.belongsTo(User, { foreignKey: 'cerradoPorId', as: 'cerradoPor' });
User.hasMany(CierreMesHistorico,   { foreignKey: 'cerradoPorId', as: 'cierresMesRealizados' });
CierreMesHistorico.belongsTo(User, { foreignKey: 'revertidoPorId', as: 'revertidoPor' });
User.hasMany(CierreMesHistorico,   { foreignKey: 'revertidoPorId', as: 'cierresMesRevertidos' });
ReportePorFacturar.belongsTo(User, { foreignKey: 'creadoPorId', as: 'creadoPor' });
ReportePorFacturar.belongsTo(User, { foreignKey: 'eliminadoPorId', as: 'eliminadoPor' });
ReportePorFacturar.belongsTo(User, { foreignKey: 'actualizadoPorId', as: 'actualizadoPor' });

/** Pólizas contables */
Poliza.hasMany        (PolizaMovimiento, { foreignKey: 'polizaId', as: 'movimientos', onDelete: 'CASCADE' });
PolizaMovimiento.belongsTo(Poliza,       { foreignKey: 'polizaId', as: 'poliza' });
PolizaMovimiento.belongsTo(AccountPlan,  { foreignKey: 'cuentaId', as: 'cuenta' });
AccountPlan.hasMany   (PolizaMovimiento, { foreignKey: 'cuentaId', as: 'movimientos' });

/** Notificaciones (bandeja) */
Notificacion.belongsTo(Poliza, { foreignKey: 'polizaId', as: 'poliza' });
Poliza.hasMany(Notificacion,   { foreignKey: 'polizaId', as: 'notificaciones' });

/** Centros de costo */
PolizaMovimiento.belongsTo(CentroCosto, { foreignKey: 'centroCostoId', as: 'centroCostoObj' });
CentroCosto.hasMany(PolizaMovimiento,   { foreignKey: 'centroCostoId', as: 'movimientos' });

/** Terminales — cada terminal pertenece a una sucursal (centro de costo) */
Terminal.belongsTo(CentroCosto, { foreignKey: 'centroCostoId', as: 'centroCosto' });
CentroCosto.hasMany(Terminal,   { foreignKey: 'centroCostoId', as: 'terminales' });

/** Regla de mapeo CFDI usada al generar el movimiento */
PolizaMovimiento.belongsTo(CfdiMappingRule, { foreignKey: 'reglaId', as: 'regla' });
CfdiMappingRule.hasMany(PolizaMovimiento,   { foreignKey: 'reglaId', as: 'movimientosGenerados' });

/** Configuraciones Globales — catálogo relacional estricto + auditoría */
ConfigSection.hasMany(GlobalConfig,     { foreignKey: 'sectionId', as: 'configs', onDelete: 'CASCADE' });
GlobalConfig.belongsTo(ConfigSection,   { foreignKey: 'sectionId', as: 'section' });
GlobalConfig.hasMany(ConfigAuditLog,    { foreignKey: 'configId', as: 'auditLog', onDelete: 'CASCADE' });
ConfigAuditLog.belongsTo(GlobalConfig,  { foreignKey: 'configId', as: 'config' });

// Asociaciones — Lealtad (RESTRICT: el ledger/historial nunca se borra en cascada)
LoyaltyCard.hasMany(LoyaltyPointsLedger,   { foreignKey: 'cardId', as: 'movimientos', onDelete: 'RESTRICT' });
LoyaltyPointsLedger.belongsTo(LoyaltyCard, { foreignKey: 'cardId', as: 'card' });
LoyaltyCard.hasMany(LoyaltyTierHistory,    { foreignKey: 'cardId', as: 'historialNiveles', onDelete: 'RESTRICT' });
LoyaltyTierHistory.belongsTo(LoyaltyCard,  { foreignKey: 'cardId', as: 'card' });
LoyaltyCard.hasMany(LoyaltyCardAuditLog,   { foreignKey: 'cardId', as: 'historialCambios', onDelete: 'RESTRICT' });
LoyaltyCardAuditLog.belongsTo(LoyaltyCard, { foreignKey: 'cardId', as: 'card' });
LoyaltyPointsLedger.belongsTo(CentroCosto, { foreignKey: 'centroCostoId', as: 'centroCosto' });
CentroCosto.hasMany(LoyaltyPointsLedger,   { foreignKey: 'centroCostoId', as: 'movimientosLealtad' });
LoyaltyPointsLedger.belongsTo(LoyaltyAdjustmentReason, { foreignKey: 'reasonId', as: 'reason' });
// Registros en espera (clientes legados sin teléfono, ver LoyaltyPendingEnrollment.js) —
// se resuelven en una LoyaltyCard real al completar el registro (SET NULL si esa
// tarjeta se llegara a borrar, nunca arrastra el pendiente consigo).
LoyaltyPendingEnrollment.belongsTo(LoyaltyCard, { foreignKey: 'cardIdResultante', as: 'card' });

// ── Sincronización ────────────────────────────────────────────────────────────

/**
 * Crea (o actualiza) las tablas en PostgreSQL.
 *
 * En desarrollo: `alter: true` ajusta columnas sin borrar datos.
 * En producción: `alter: false` — los cambios de schema deben hacerse
 *                mediante migraciones Sequelize CLI.
 */
async function syncModels() {
  const isProd = process.env.NODE_ENV === 'production';

  // Tablas sin FK externas primero. Se sincronizan una por una (no en
  // Promise.all): varios ALTER TABLE concurrentes contra el mismo Postgres
  // agotan la memoria compartida de locks/catálogo (error "memoria compartida
  // agotada" / "out of shared memory", típico con max_locks_per_transaction
  // bajo en instancias de desarrollo).
  // Try-catch: en dev, `alter:true` puede fallar si pg tiene max_locks bajo;
  // la tabla ya existe → el servidor arranca igualmente.
  const syncAlter = async (model) => {
    try { await model.sync({ alter: !isProd }); }
    catch (e) { console.warn(`[syncModels] ${model.name}.sync alter falló (tabla ya existe): ${e.message}`); }
  };
  await syncAlter(User);
  await syncAlter(BankConfig);
  await syncAlter(BankRule);
  await syncAlter(Entity);
  await syncAlter(Permission);
  await syncAlter(Role);

  // Columna intercompañía en entidades (idempotente)
  await Poliza.sequelize.query(`
    ALTER TABLE entities
      ADD COLUMN IF NOT EXISTS es_intercompania BOOLEAN NOT NULL DEFAULT FALSE
  `).catch(e => console.warn('[syncModels] ADD COLUMN es_intercompania:', e.message));

  // CentroCosto/ClienteCatalogo: force:false para evitar conflictos con alter en primera ejecución.
  // La columna centro_costo_id en poliza_movimientos se agrega vía raw SQL más abajo.
  await CentroCosto.sync({ force: false });
  await ClienteCatalogo.sync({ force: false });

  // Terminal: force:false, misma razón. Depende de CentroCosto (FK centro_costo_id),
  // por eso se sincroniza justo después.
  await Terminal.sync({ force: false });

  // Cola de cobros cruzados de sucursal (ver CobroSucursalPendiente.js) —
  // tabla nueva, force:false para solo crearla si no existe.
  await CobroSucursalPendiente.sync({ force: false });

  // Misma idea, exclusiva de Cobranza (ver CobroSucursalPendienteCobranza.js,
  // 2026-09-01) — tabla independiente de la de Ingreso a propósito.
  await CobroSucursalPendienteCobranza.sync({ force: false });

  // AccountPlan se auto-referencia → debe existir antes de crear la FK
  await syncAlter(AccountPlan);

  // PeriodoFiscal depende de users
  await syncAlter(PeriodoFiscal);

  // Cierre de mes (idempotente, ver PeriodoFiscal.js)
  await Poliza.sequelize.query(`
    ALTER TABLE periodos_fiscales
      ADD COLUMN IF NOT EXISTS cerrado          BOOLEAN NOT NULL DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS cerrado_por_id    INTEGER REFERENCES users(id) ON DELETE SET NULL,
      ADD COLUMN IF NOT EXISTS cerrado_en        TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS revertido_por_id  INTEGER REFERENCES users(id) ON DELETE SET NULL,
      ADD COLUMN IF NOT EXISTS revertido_en      TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN cierre de mes (periodos_fiscales):', e.message));

  // Historial de cierres de mes — tabla nueva, depende de periodos_fiscales y users.
  await CierreMesHistorico.sync({ force: false });

  // Historial del reporte "Por facturar" (Reportes, 2026-10-22) — tabla nueva, depende de users.
  await ReportePorFacturar.sync({ force: false });
  // Borrado lógico (2026-10-22) — la tabla ya puede existir: sync no la altera.
  await ReportePorFacturar.sequelize.query(`
    ALTER TABLE reportes_por_facturar
      ADD COLUMN IF NOT EXISTS eliminado_por_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
      ADD COLUMN IF NOT EXISTS eliminado_en     TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN eliminado (reportes_por_facturar):', e.message));
  // Botón "Actualizar" (2026-10-23) — quién y cuándo se recalculó.
  await ReportePorFacturar.sequelize.query(`
    ALTER TABLE reportes_por_facturar
      ADD COLUMN IF NOT EXISTS actualizado_por_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
      ADD COLUMN IF NOT EXISTS actualizado_en     TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN actualizado (reportes_por_facturar):', e.message));
  // Cálculo en segundo plano (2026-10-29): estado / avance / error y `datos`
  // vacío mientras se calcula por primera vez.
  await ReportePorFacturar.sequelize.query(`
    ALTER TABLE reportes_por_facturar
      ADD COLUMN IF NOT EXISTS estado VARCHAR(20) NOT NULL DEFAULT 'listo',
      ADD COLUMN IF NOT EXISTS avance TEXT,
      ADD COLUMN IF NOT EXISTS error  TEXT,
      ALTER COLUMN datos DROP NOT NULL
  `).catch(e => console.warn('[syncModels] ADD COLUMN estado (reportes_por_facturar):', e.message));
  // Tiempo del cálculo (2026-11-24): inicio / fin, no se pierde al eliminar.
  await ReportePorFacturar.sequelize.query(`
    ALTER TABLE reportes_por_facturar
      ADD COLUMN IF NOT EXISTS calculo_inicio TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS calculo_fin    TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN calculo_inicio/fin (reportes_por_facturar):', e.message));
  // Un cálculo que quedó a medias por un reinicio ya no va a terminar.
  await ReportePorFacturar.sequelize.query(`
    UPDATE reportes_por_facturar
       SET estado = 'error', avance = NULL,
           error  = 'Se reinició el servidor mientras se calculaba — vuelve a actualizarlo.'
     WHERE estado = 'calculando'
  `).catch(e => console.warn('[syncModels] reportes_por_facturar calculando → error:', e.message));

  // Columna "Revertido por" (2026-09-21, pedido explícito del usuario) — mismo
  // patrón idempotente que arriba: `sync({force:false})` NO altera una tabla
  // que ya existe, así que la columna nueva necesita su propio ALTER TABLE
  // explícito (mismo bug ya visto con pendientes_por_facturar en Poliza).
  await CierreMesHistorico.sequelize.query(`
    ALTER TABLE cierres_mes_historico
      ADD COLUMN IF NOT EXISTS revertido_por_id  INTEGER REFERENCES users(id) ON DELETE SET NULL,
      ADD COLUMN IF NOT EXISTS revertido_en      TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN revertido_por_id/revertido_en (cierres_mes_historico):', e.message));

  // Reglas de mapeo CFDI deben existir antes de poliza_movimientos (FK regla_id)
  await syncAlter(CfdiMappingRule);

  // Pólizas: force:false para no tocar ENUMs ni datos existentes.
  await Poliza.sync({ force: false });
  await PolizaMovimiento.sync({ force: false });

  // Bandeja de notificaciones (ver Notificacion.js) — tabla nueva, force:false
  // para solo crearla si no existe; depende de `polizas`, por eso va después.
  // Ojo: si la tabla ya existe SIN alguna columna del modelo (ej. `resuelta`,
  // agregada después), `.sync({force:false})` falla al intentar crear el
  // índice de esa columna — por eso el ALTER de columnas nuevas va ANTES del
  // único `.sync()`, nunca después.
  await Notificacion.sequelize.query(`
    ALTER TABLE notificaciones
      ADD COLUMN IF NOT EXISTS resuelta     BOOLEAN NOT NULL DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS resuelta_por VARCHAR(150),
      ADD COLUMN IF NOT EXISTS resuelta_at  TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN resuelta en notificaciones:', e.message));
  await Notificacion.sync({ force: false });

  // Agregar columnas de auditoría si no existen (seguro correrlo múltiples veces)
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS contabilizado_por  VARCHAR(150),
      ADD COLUMN IF NOT EXISTS contabilizada_at   TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS cancelado_por      VARCHAR(150),
      ADD COLUMN IF NOT EXISTS cancelada_at       TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS revertido_por      VARCHAR(150),
      ADD COLUMN IF NOT EXISTS revertida_at       TIMESTAMPTZ
  `).catch(() => {});

  await Poliza.sequelize.query(`
    ALTER TABLE poliza_movimientos
      ADD COLUMN IF NOT EXISTS rfc_tercero VARCHAR(13)
  `).catch(() => {});

  // Centro de costo FK en movimientos (idempotente)
  await Poliza.sequelize.query(`
    ALTER TABLE poliza_movimientos
      ADD COLUMN IF NOT EXISTS centro_costo_id INTEGER REFERENCES centros_costo(id)
  `).catch(e => console.warn('[syncModels] ADD COLUMN centro_costo_id:', e.message));

  // Permitir cuentaId nulo (movimientos con cuenta faltante en catálogo)
  await Poliza.sequelize.query(
    `ALTER TABLE poliza_movimientos ALTER COLUMN cuenta_id DROP NOT NULL`
  ).catch(e => console.warn('[syncModels] DROP NOT NULL cuenta_id:', e.message));

  // Cuenta antes del cruce banco-real/reemplazo manual — se restaura al
  // revertir la póliza a borrador (ver `revertir`/`restaurarCuentasAnteriores`).
  await Poliza.sequelize.query(`
    ALTER TABLE poliza_movimientos
      ADD COLUMN IF NOT EXISTS cuenta_anterior_id INTEGER REFERENCES account_plans(id)
  `).catch(e => console.warn('[syncModels] ADD COLUMN cuenta_anterior_id:', e.message));

  await Poliza.sequelize.query(
    `ALTER TABLE poliza_movimientos ADD COLUMN IF NOT EXISTS cuenta_faltante BOOLEAN NOT NULL DEFAULT FALSE`
  ).catch(e => console.warn('[syncModels] ADD COLUMN cuenta_faltante:', e.message));

  // Ticket real de cajas (serieVenta/folioVenta) por línea de Tarjeta —
  // permite resolver la autorización bancaria real POR TICKET al exportar
  // (ver PolizaMovimiento.js / construirAutorizacionTarjetaPorTicket en
  // poliza.service.js), sin mezclar tickets de una misma Factura Global.
  await Poliza.sequelize.query(`
    ALTER TABLE poliza_movimientos
      ADD COLUMN IF NOT EXISTS serie_venta_ticket VARCHAR(25),
      ADD COLUMN IF NOT EXISTS folio_venta_ticket VARCHAR(40)
  `).catch(e => console.warn('[syncModels] ADD COLUMN serie_venta_ticket/folio_venta_ticket:', e.message));

  // Trazabilidad de regla de mapeo en movimientos
  await Poliza.sequelize.query(`
    ALTER TABLE poliza_movimientos
      ADD COLUMN IF NOT EXISTS regla_id     INTEGER REFERENCES cfdi_mapping_rules(id) ON DELETE SET NULL,
      ADD COLUMN IF NOT EXISTS regla_nombre VARCHAR(200)
  `).catch(e => console.warn('[syncModels] ADD COLUMN regla_id/regla_nombre:', e.message));

  // Campos SAT del CFDI en movimientos (tipoComprobante, metodoPago, formaPago, folio, rfcEmisor, rfcReceptor)
  await Poliza.sequelize.query(`
    ALTER TABLE poliza_movimientos
      ADD COLUMN IF NOT EXISTS tipo_comprobante VARCHAR(1),
      ADD COLUMN IF NOT EXISTS metodo_pago      VARCHAR(3),
      ADD COLUMN IF NOT EXISTS forma_pago       VARCHAR(3),
      ADD COLUMN IF NOT EXISTS folio            VARCHAR(40),
      ADD COLUMN IF NOT EXISTS rfc_emisor       VARCHAR(13),
      ADD COLUMN IF NOT EXISTS rfc_receptor     VARCHAR(13)
  `).catch(e => console.warn('[syncModels] ADD COLUMN SAT fields:', e.message));

  // Clasificación de negocio en movimientos y reglas de mapeo
  await Poliza.sequelize.query(`
    ALTER TABLE poliza_movimientos
      ADD COLUMN IF NOT EXISTS tipo_origen VARCHAR(100)
  `).catch(e => console.warn('[syncModels] ADD COLUMN tipo_origen (movimientos):', e.message));

  // uuid real de la factura que un Pago (Cobranza) liquida — distinto del
  // uuid del Pago (cfdi_uuid). Ver PolizaMovimiento.js / diag-bancario-pago.js.
  await Poliza.sequelize.query(`
    ALTER TABLE poliza_movimientos
      ADD COLUMN IF NOT EXISTS factura_uuid VARCHAR(36)
  `).catch(e => console.warn('[syncModels] ADD COLUMN factura_uuid:', e.message));

  await Poliza.sequelize.query(`
    ALTER TABLE cfdi_mapping_rules
      ADD COLUMN IF NOT EXISTS tipo_origen VARCHAR(100)
  `).catch(e => console.warn('[syncModels] ADD COLUMN tipo_origen (reglas):', e.message));

  await Poliza.sequelize.query(`
    ALTER TABLE cfdi_mapping_rules
      ADD COLUMN IF NOT EXISTS cuenta_iva_abono VARCHAR(20)
  `).catch(e => console.warn('[syncModels] ADD COLUMN cuenta_iva_abono (reglas):', e.message));

  await Poliza.sequelize.query(`
    ALTER TABLE cfdi_mapping_rules
      ADD COLUMN IF NOT EXISTS cuenta_cargo_mixto0 VARCHAR(20)
  `).catch(e => console.warn('[syncModels] ADD COLUMN cuenta_cargo_mixto0 (reglas):', e.message));

  await Poliza.sequelize.query(`
    ALTER TABLE cfdi_mapping_rules
      ADD COLUMN IF NOT EXISTS cuenta_iva_ppd  VARCHAR(20),
      ADD COLUMN IF NOT EXISTS cuenta_abono2   VARCHAR(20)
  `).catch(e => console.warn('[syncModels] ADD COLUMN cuenta_iva_ppd/cuenta_abono2 (reglas):', e.message));

  await Poliza.sequelize.query(`
    ALTER TABLE cfdi_mapping_rules
      ADD COLUMN IF NOT EXISTS veces_usada INTEGER NOT NULL DEFAULT 0
  `).catch(e => console.warn('[syncModels] ADD COLUMN veces_usada (reglas):', e.message));

  await BankRule.sequelize.query(`
    ALTER TABLE bank_rules ADD COLUMN IF NOT EXISTS estado_destino VARCHAR(30)
  `).catch(e => console.warn('[syncModels] ADD COLUMN estado_destino (bank_rules):', e.message));

  await BankRule.sequelize.query(`
    ALTER TABLE bank_rules ADD COLUMN IF NOT EXISTS ocultar_roles JSONB DEFAULT '[]'::jsonb
  `).catch(e => console.warn('[syncModels] ADD COLUMN ocultar_roles (bank_rules):', e.message));

  // Motivo de cancelación/reversión + tipo Cheque (idempotente)
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS motivo_cancelacion VARCHAR(500),
      ADD COLUMN IF NOT EXISTS motivo_reversion   VARCHAR(500)
  `).catch(() => {});

  await Poliza.sequelize.query(`
    DO $$
    BEGIN
      IF NOT EXISTS (
        SELECT 1 FROM pg_enum e JOIN pg_type t ON e.enumtypid = t.oid
        WHERE t.typname = 'enum_polizas_tipo' AND e.enumlabel = 'C'
      ) THEN ALTER TYPE "enum_polizas_tipo" ADD VALUE 'C'; END IF;
      IF NOT EXISTS (
        SELECT 1 FROM pg_enum e JOIN pg_type t ON e.enumtypid = t.oid
        WHERE t.typname = 'enum_polizas_tipo' AND e.enumlabel = 'A'
      ) THEN ALTER TYPE "enum_polizas_tipo" ADD VALUE 'A'; END IF;
    END$$;
  `).catch(() => {});

  // T = Traspasos entre cuentas propias (Pólizas Traspasos C.P., 2026-08-25) — mismo
  // patrón idempotente que C/A arriba.
  await Poliza.sequelize.query(`
    DO $$
    BEGIN
      IF NOT EXISTS (
        SELECT 1 FROM pg_enum e JOIN pg_type t ON e.enumtypid = t.oid
        WHERE t.typname = 'enum_polizas_tipo' AND e.enumlabel = 'T'
      ) THEN ALTER TYPE "enum_polizas_tipo" ADD VALUE 'T'; END IF;
    END$$;
  `).catch(() => {});

  // Snapshot de pares BBVA/contraparte para poder reconstruir el Excel CONTPAQ de una
  // póliza de Traspasos ya persistida (ver Poliza.js#traspasosPares) — idempotente.
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS traspasos_pares JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN traspasos_pares:', e.message));

  // B/G = Compensaciones Bancarias / Intereses Ganados (Pólizas Compensaciones e
  // Intereses C.P., 2026-08-27) — mismo patrón idempotente que T arriba.
  await Poliza.sequelize.query(`
    DO $$
    BEGIN
      IF NOT EXISTS (
        SELECT 1 FROM pg_enum e JOIN pg_type t ON e.enumtypid = t.oid
        WHERE t.typname = 'enum_polizas_tipo' AND e.enumlabel = 'B'
      ) THEN ALTER TYPE "enum_polizas_tipo" ADD VALUE 'B'; END IF;
      IF NOT EXISTS (
        SELECT 1 FROM pg_enum e JOIN pg_type t ON e.enumtypid = t.oid
        WHERE t.typname = 'enum_polizas_tipo' AND e.enumlabel = 'G'
      ) THEN ALTER TYPE "enum_polizas_tipo" ADD VALUE 'G'; END IF;
    END$$;
  `).catch(() => {});

  // Snapshot de líneas de banco para reconstruir el Excel CONTPAQ de una póliza de
  // Compensaciones/Intereses ya persistida (ver Poliza.js#compensacionesInteresesLineas).
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS compensaciones_intereses_lineas JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN compensaciones_intereses_lineas:', e.message));

  // Folio real asociado en CONTPAQi tras importar el export (idempotente)
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS contpaq_folio_contado INTEGER,
      ADD COLUMN IF NOT EXISTS contpaq_folio_credito INTEGER,
      ADD COLUMN IF NOT EXISTS contpaq_asociado_por  VARCHAR(150),
      ADD COLUMN IF NOT EXISTS contpaq_asociado_en   TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN contpaq_*:', e.message));

  // Correos de alerta por entidad (vencimiento de credenciales SAT)
  await Entity.sequelize.query(`
    ALTER TABLE entities
      ADD COLUMN IF NOT EXISTS emails_alerta TEXT[] DEFAULT '{}'
  `).catch(e => console.warn('[syncModels] ADD COLUMN emails_alerta:', e.message));

  // CFDIs sustitutos (tipoRelacion='04') excluidos automáticamente al generar
  // la póliza por riesgo de doble conteo (idempotente)
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS sustitutos_excluidos JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN sustitutos_excluidos:', e.message));

  // NC de aplicación de anticipo ya aplicadas en la póliza de su factura (2026-11-25, idempotente)
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS ncs_anticipo_ya_aplicadas JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN ncs_anticipo_ya_aplicadas:', e.message));

  // Tickets de cajas con cobro real pero sin factura ligada, detectados al
  // generar la póliza (idempotente)
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS pendientes_por_facturar JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN pendientes_por_facturar:', e.message));

  // Saldo a favor aplicado a una venta consumidora que sigue PPD/POR
  // FACTURAR en Kore, detectado al generar la póliza — informativo, nunca
  // se contabiliza (idempotente, mismo patrón que pendientes_por_facturar).
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS movimientos_ppd_por_facturar JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN movimientos_ppd_por_facturar:', e.message));

  // Hoja "MOSTRADOR" de la póliza de Ingreso (2026-10-21) — ver mostrador.service.js.
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS movimientos_mostrador JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN movimientos_mostrador:', e.message));
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS depositos_pendientes_factura JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN depositos_pendientes_factura:', e.message));

  // "DEPOSITO EN EFECTIVO" sin conciliar, detectado al generar la póliza —
  // informativo, nunca se contabiliza (idempotente). BUG REAL 2026-09-10:
  // se agregó el campo al modelo Poliza.js sin este ALTER — Poliza no está
  // en la lista de `syncAlter` de arriba (solo User/BankConfig/BankRule/
  // Entity/Permission/Role), así que cualquier columna nueva de Poliza
  // necesita su propio ALTER explícito aquí o la tabla real nunca la
  // recibe — causó un 500 en TODOS los listados de pólizas (`Poliza.findAll`
  // referenciando una columna inexistente) hasta este fix.
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS depositos_efectivo_no_conciliados JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN depositos_efectivo_no_conciliados:', e.message));

  // "↻ Actualizar" (2026-11-09) — ver Poliza.actualizadaPor.
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS actualizada_por VARCHAR(150),
      ADD COLUMN IF NOT EXISTS actualizada_at  TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS actualizada_de  INTEGER
  `).catch(e => console.warn('[syncModels] ADD COLUMN actualizada_*:', e.message));

  // Folios CONTPAQi de las NC de CEDIS (201–299) — ver Poliza.contpaqFoliosNc.
  await Poliza.sequelize.query(`
    ALTER TABLE polizas
      ADD COLUMN IF NOT EXISTS contpaq_folios_nc JSONB
  `).catch(e => console.warn('[syncModels] ADD COLUMN contpaq_folios_nc:', e.message));

  // El índice único (tipo, numero, rfc, ejercicio, periodo) bloqueaba para
  // siempre el folio de una póliza cancelada (la fila sigue existiendo,
  // solo con estado='cancelada') — impedía reutilizar ese folio en una
  // futura generación aunque el rango por sucursal ya lo diera por libre.
  // Se reemplaza por un índice PARCIAL (solo cubre filas no canceladas) para
  // que cancelar una póliza libere su folio de verdad (confirmado con el
  // usuario 2026-07-27). Sequelize no migra este cambio solo con la
  // definición del modelo — DROP + CREATE explícito, idempotente.
  await Poliza.sequelize.query(`
    DROP INDEX IF EXISTS polizas_tipo_numero_rfc_ejercicio_periodo
  `).catch(e => console.warn('[syncModels] DROP INDEX polizas_tipo_numero_rfc_ejercicio_periodo:', e.message));

  await Poliza.sequelize.query(`
    CREATE UNIQUE INDEX IF NOT EXISTS polizas_tipo_numero_rfc_ejercicio_periodo
      ON polizas (tipo, numero, rfc, ejercicio, periodo)
      WHERE estado != 'cancelada'
  `).catch(e => console.warn('[syncModels] CREATE INDEX parcial polizas_tipo_numero_rfc_ejercicio_periodo:', e.message));

  // Empresas fijas por usuario individual (idempotente) — ver User.js. Se
  // asignan desde la pantalla de Roles (selección múltiple de usuarios +
  // empresa) — no hay default por rol. Un usuario puede tener varias, por
  // eso es ARRAY y no una sola columna VARCHAR (confirmado con el usuario
  // 2026-07-28, corrigiendo el diseño de un solo RFC del mismo día).
  await User.sequelize.query(`
    ALTER TABLE users
      DROP COLUMN IF EXISTS empresa_rfc
  `).catch(e => console.warn('[syncModels] DROP COLUMN empresa_rfc (users):', e.message));

  await User.sequelize.query(`
    ALTER TABLE users
      ADD COLUMN IF NOT EXISTS empresa_rfcs VARCHAR(20)[] NOT NULL DEFAULT '{}'
  `).catch(e => console.warn('[syncModels] ADD COLUMN empresa_rfcs (users):', e.message));

  // Permisos extra por usuario individual (idempotente) — ver User.js. Puramente
  // aditivo sobre los permisos que ya da el rol (sin mecanismo de revocación).
  // TEXT[] y no VARCHAR(20)[] como empresa_rfcs: las claves de permiso
  // 'modulo:accion' pueden superar los 20 caracteres (confirmado con el
  // usuario 2026-07-29).
  await User.sequelize.query(`
    ALTER TABLE users
      ADD COLUMN IF NOT EXISTS extra_permissions TEXT[] NOT NULL DEFAULT '{}'
  `).catch(e => console.warn('[syncModels] ADD COLUMN extra_permissions (users):', e.message));

  // Sucursales permitidas por usuario (2026-11-05) — por ahora solo Fichas de efectivo. Ver User.js.
  await User.sequelize.query(`
    ALTER TABLE users
      ADD COLUMN IF NOT EXISTS sucursal_ids INTEGER[] NOT NULL DEFAULT '{}'
  `).catch(e => console.warn('[syncModels] ADD COLUMN sucursal_ids (users):', e.message));
  // Casilla "Todas" (2026-11-06): sin sucursales y sin esta bandera = no ve ninguna.
  await User.sequelize.query(`
    ALTER TABLE users
      ADD COLUMN IF NOT EXISTS todas_sucursales BOOLEAN NOT NULL DEFAULT false
  `).catch(e => console.warn('[syncModels] ADD COLUMN todas_sucursales (users):', e.message));

  // Ajustes de Lealtad visibles por usuario (2026-12-28) — ver User.js.
  await User.sequelize.query(`
    ALTER TABLE users
      ADD COLUMN IF NOT EXISTS ajustes_visibles_ids INTEGER[] NOT NULL DEFAULT '{}'
  `).catch(e => console.warn('[syncModels] ADD COLUMN ajustes_visibles_ids (users):', e.message));
  await User.sequelize.query(`
    ALTER TABLE users
      ADD COLUMN IF NOT EXISTS todos_los_ajustes BOOLEAN NOT NULL DEFAULT false
  `).catch(e => console.warn('[syncModels] ADD COLUMN todos_los_ajustes (users):', e.message));
  // Si la columna de arriba ya existía (desplegada el 2026-12-28 con default TRUE), el ADD COLUMN
  // IF NOT EXISTS de arriba fue un no-op y las filas existentes se quedaron en TRUE heredado del
  // default viejo. 2026-12-29 (pedido explícito del usuario): nadie debe arrancar con "Todos los
  // ajustes" marcado — eso ahora se asigna a mano, por rol (Role.todosLosAjustes, ver abajo) o por
  // persona. Reseteo UNA SOLA VEZ, igual que la migración de loyalty_cards.id más abajo: se detecta
  // si las columnas nuevas de `roles` (creadas en el mismo cambio) ya existían ANTES de este boot —
  // si ya existían, este bloque entero ya corrió en un boot anterior y es un no-op seguro de dejar
  // para siempre; si es la primera vez, ambas cosas (columnas de roles + reseteo de users) nacen
  // juntas, así que el reseteo nunca se repite después de ese primer boot.
  const [rolesAjustesColRows] = await Role.sequelize.query(`
    SELECT 1 FROM information_schema.columns
    WHERE table_name = 'roles' AND column_name = 'todos_los_ajustes'
  `);
  const rolesAjustesColumnYaExistia = rolesAjustesColRows.length > 0;
  await Role.sequelize.query(`
    ALTER TABLE roles
      ADD COLUMN IF NOT EXISTS ajustes_visibles_ids INTEGER[] NOT NULL DEFAULT '{}'
  `).catch(e => console.warn('[syncModels] ADD COLUMN ajustes_visibles_ids (roles):', e.message));
  await Role.sequelize.query(`
    ALTER TABLE roles
      ADD COLUMN IF NOT EXISTS todos_los_ajustes BOOLEAN NOT NULL DEFAULT false
  `).catch(e => console.warn('[syncModels] ADD COLUMN todos_los_ajustes (roles):', e.message));
  if (!rolesAjustesColumnYaExistia) {
    await User.sequelize.query(`UPDATE users SET todos_los_ajustes = false WHERE todos_los_ajustes = true`)
      .then(() => console.warn('[syncModels] Reseteo único de todos_los_ajustes (users) a false — ver User.js/Role.js (2026-12-29).'))
      .catch(e => console.warn('[syncModels] Reseteo único todos_los_ajustes (users):', e.message));
  }

  // Configuraciones Globales (ver ConfigSection/GlobalConfig/ConfigAuditLog) — tablas
  // nuevas, force:false para solo crearlas si no existen. Orden: ConfigSection primero
  // (GlobalConfig tiene FK a ella), GlobalConfig antes que ConfigAuditLog (FK a GlobalConfig).
  await ConfigSection.sync({ force: false });
  await GlobalConfig.sync({ force: false });
  await ConfigAuditLog.sync({ force: false });

  // Bitácora de pólizas (ver PolizaAuditLog.js) — tabla nueva, sin FK a polizas.
  await PolizaAuditLog.sync({ force: false });

  // Carga inicial ÚNICA (solo con la tabla vacía): reconstruye lo que ya existe en
  // las columnas *Por de `polizas` como origen='historico'. Ojo: esas columnas
  // solo guardan el último actor, así que el histórico previo es parcial; lo de
  // aquí en adelante sí queda completo (una fila por acción).
  await Poliza.sequelize.query(`
    INSERT INTO poliza_audit_logs
      (poliza_id, accion, usuario_nombre, rfc, poliza_tipo, poliza_numero, poliza_fecha,
       poliza_concepto, ejercicio, periodo, estado_nuevo, motivo, origen, fecha)
    SELECT h.* FROM (
      SELECT id, 'creada', creado_por, rfc, tipo::text, numero, fecha, LEFT(concepto, 500),
             ejercicio, periodo, 'borrador', NULL::text, 'historico', created_at
        FROM polizas WHERE created_at IS NOT NULL
      UNION ALL
      SELECT id, 'contabilizada', contabilizado_por, rfc, tipo::text, numero, fecha, LEFT(concepto, 500),
             ejercicio, periodo, 'contabilizada', NULL::text, 'historico', contabilizada_at
        FROM polizas WHERE contabilizada_at IS NOT NULL
      UNION ALL
      SELECT id, 'revertida', revertido_por, rfc, tipo::text, numero, fecha, LEFT(concepto, 500),
             ejercicio, periodo, 'borrador', motivo_reversion, 'historico', revertida_at
        FROM polizas WHERE revertida_at IS NOT NULL
      UNION ALL
      SELECT id, 'cancelada', cancelado_por, rfc, tipo::text, numero, fecha, LEFT(concepto, 500),
             ejercicio, periodo, 'cancelada', motivo_cancelacion, 'historico', cancelada_at
        FROM polizas WHERE cancelada_at IS NOT NULL
      UNION ALL
      SELECT id, 'folio_contpaq', contpaq_asociado_por, rfc, tipo::text, numero, fecha, LEFT(concepto, 500),
             ejercicio, periodo, NULL, NULL::text, 'historico', contpaq_asociado_en
        FROM polizas WHERE contpaq_asociado_en IS NOT NULL
    ) h
    WHERE NOT EXISTS (SELECT 1 FROM poliza_audit_logs)
  `).catch(e => console.warn('[syncModels] carga inicial poliza_audit_logs:', e.message));

  // Sistema de Lealtad — columnas aditivas en centros_costo (idempotente, ver
  // CentroCosto.js). Independientes entre sí: una sucursal puede acumular sin
  // permitir canje, o viceversa.
  await CentroCosto.sequelize.query(`
    ALTER TABLE centros_costo
      ADD COLUMN IF NOT EXISTS participa_lealtad     BOOLEAN NOT NULL DEFAULT TRUE,
      ADD COLUMN IF NOT EXISTS permite_canje_lealtad BOOLEAN NOT NULL DEFAULT TRUE
  `).catch(e => console.warn('[syncModels] ADD COLUMN participa_lealtad/permite_canje_lealtad:', e.message));

  // UUID para loyalty_cards.id (2026-10-29, pedido explícito del usuario — confirmado SIN datos
  // reales todavía en NINGÚN ambiente, local/test/producción). `loyalty_cards.id` tiene 3 FKs
  // entrantes (loyalty_points_ledger.card_id, loyalty_tier_history.card_id,
  // loyalty_pending_enrollments.card_id_resultante) — un ALTER COLUMN TYPE integer→uuid con FKs
  // vivas es frágil (hay que tumbar/recrear 3 constraints + la secuencia); con las tablas
  // confirmadas vacías es más simple y seguro recrearlas desde cero y dejar que los
  // `.sync({force:false})` de abajo las vuelvan a crear ya con el tipo nuevo. DOBLE candado antes
  // de tocar nada: 1) solo corre si `loyalty_cards.id` TODAVÍA es integer (ya migrado → no-op,
  // seguro de dejar corriendo para siempre en cada boot); 2) aborta sin tocar nada si encuentra
  // UNA SOLA fila real en cualquiera de las 4 tablas (red de seguridad real, no solo confiar de
  // palabra en que están vacías).
  //
  // Restaurado 2026-11-04: se perdió silenciosamente en el merge de "Por facturar" del 2026-10-27
  // (ffd9270, Lenin→develop) — causó que el import de clientes reviente en test con un error de
  // Postgres sin mensaje legible (ver fix de error-handler.js en el mismo commit).
  try {
    const [idColRows] = await LoyaltyCard.sequelize.query(`
      SELECT data_type FROM information_schema.columns
      WHERE table_name = 'loyalty_cards' AND column_name = 'id'
    `);
    const idColInfo = idColRows[0];
    if (idColInfo && idColInfo.data_type !== 'uuid') {
      const [totalRows] = await LoyaltyCard.sequelize.query(`
        SELECT
          (SELECT COUNT(*) FROM loyalty_cards) +
          (SELECT COUNT(*) FROM loyalty_points_ledger) +
          (SELECT COUNT(*) FROM loyalty_tier_history) +
          (SELECT COUNT(*) FROM loyalty_pending_enrollments) AS total
      `);
      const total = Number(totalRows[0]?.total ?? 0);
      if (total > 0) {
        console.warn(`[syncModels] loyalty_cards.id sigue siendo INTEGER pero hay ${total} fila(s) reales en las tablas relacionadas — NO se migra solo a UUID, requiere una migración manual con preservación de datos.`);
      } else {
        await LoyaltyCard.sequelize.query(`
          DROP TABLE IF EXISTS loyalty_pending_enrollments CASCADE;
          DROP TABLE IF EXISTS loyalty_tier_history CASCADE;
          DROP TABLE IF EXISTS loyalty_points_ledger CASCADE;
          DROP TABLE IF EXISTS loyalty_cards CASCADE;
        `);
        console.warn('[syncModels] loyalty_cards.id migrado a UUID: tablas relacionadas (confirmadas vacías) recreadas desde cero — loyalty_cards/loyalty_points_ledger/loyalty_tier_history/loyalty_pending_enrollments.');
      }
    }
  } catch (e) {
    console.warn('[syncModels] chequeo de migración UUID de loyalty_cards.id:', e.message);
  }

  // Sistema de Lealtad — tablas nuevas (ver LoyaltyCard/LoyaltyPointsLedger/
  // LoyaltyTierHistory/LoyaltyAdjustmentReason.js), force:false para solo
  // crearlas si no existen. Orden por FK: cards y reasons antes que
  // ledger/historial (ambos referencian loyalty_cards; ledger también
  // referencia loyalty_adjustment_reasons y centros_costo).
  await LoyaltyCard.sync({ force: false });
  await LoyaltyAdjustmentReason.sync({ force: false });
  await LoyaltyPointsLedger.sync({ force: false });
  await LoyaltyTierHistory.sync({ force: false });
  // Historial de cambios de catálogo de tarjeta (ver LoyaltyCardAuditLog.js) — tabla nueva,
  // mismo criterio que LoyaltyTierHistory (FK a loyalty_cards, ya creada arriba).
  await LoyaltyCardAuditLog.sync({ force: false });
  // Catálogo de promociones (bono extra por periodo) — tabla nueva sin FKs,
  // no importa el orden respecto a las demás de Lealtad.
  await LoyaltyPromotion.sync({ force: false });

  // Auditoría append-only del flujo OTP de la ruta pública de consulta
  // (2026-10-26, ver LoyaltySecurityEvent.js) — tabla nueva sin FKs.
  await LoyaltySecurityEvent.sync({ force: false });
  // Columna `wamid` (2026-11-30, webhook de estado de entrega de Meta) — `sync({force:false})`
  // NUNCA altera una tabla que ya existe, mismo patrón idempotente que el resto de este archivo.
  await LoyaltySecurityEvent.sequelize.query(`
    ALTER TABLE loyalty_security_events
      ADD COLUMN IF NOT EXISTS wamid VARCHAR(100)
  `).catch(e => console.warn('[syncModels] ADD COLUMN wamid (loyalty_security_events):', e.message));
  // Estado de entrega real de WhatsApp (2026-11-30, ver LoyaltyWhatsappDeliveryStatus.js) — tabla
  // nueva sin FKs, se actualiza (a diferencia de LoyaltySecurityEvent).
  await LoyaltyWhatsappDeliveryStatus.sync({ force: false });

  // Catálogos de Kore (conceptos/formas de pago) espejados para configurar qué
  // ventas acumulan puntos (2026-10-26, ver LoyaltyKoreConcepto/
  // LoyaltyKoreFormaPago.js) — tablas nuevas sin FKs.
  await LoyaltyKoreConcepto.sync({ force: false });
  await LoyaltyKoreFormaPago.sync({ force: false });
  // Catálogo de niveles gestionado por Kore (2026-11-06, ver LoyaltyKoreNivel.js) — tabla nueva
  // sin FKs. Las 3 filas transicionales (Bronce/Plata/Oro, koreId:null) se siembran aparte vía
  // `npm run seed:lealtad` (mismo criterio que LoyaltyAdjustmentReason), no acá.
  await LoyaltyKoreNivel.sync({ force: false });
  // Columna `color` (2026-11-17, pedido explícito del usuario — hex real de Kore para los chips de
  // nivel): `sync({force:false})` de arriba NUNCA altera una tabla que ya existe, así que una
  // columna nueva en el modelo necesita su propio ALTER TABLE explícito acá (mismo bug ya visto
  // repetidas veces en este archivo con otras tablas — ver comentarios de arriba).
  await LoyaltyKoreNivel.sequelize.query(`
    ALTER TABLE loyalty_kore_niveles
      ADD COLUMN IF NOT EXISTS color VARCHAR(20)
  `).catch(e => console.warn('[syncModels] ADD COLUMN color (loyalty_kore_niveles):', e.message));
  // Registro de procesos fallidos del webhook Kore→Numo de venta (2026-10-26, ver
  // LoyaltyKoreVentaFallida.js) — tabla nueva sin FKs.
  await LoyaltyKoreVentaFallida.sync({ force: false });
  // Auditoría append-only de CADA request de Kore a /venta y /ventas (2026-11-17, ver
  // LoyaltyKoreVentaLog.js) — tabla nueva sin FKs.
  await LoyaltyKoreVentaLog.sync({ force: false });

  // REDISEÑO 2026-10-23 (pedido explícito del usuario): `signoPermitido`/`porcentaje` se
  // eliminan por completo (verificado antes del cambio: 0 motivos reales con `porcentaje`
  // seteado, 0 entradas de `loyalty_points_ledger` con `porcentajeAplicado` — ningún dato real
  // se pierde), reemplazados por `puntosFijos` (ver LoyaltyAdjustmentReason.js). `.sync({force:
  // false})` nunca borra/altera columnas existentes, por eso el DROP/ADD explícito acá —
  // idempotente, igual patrón que el resto de este archivo.
  await LoyaltyAdjustmentReason.sequelize.query(`
    ALTER TABLE loyalty_adjustment_reasons
      DROP COLUMN IF EXISTS signo_permitido,
      DROP COLUMN IF EXISTS porcentaje,
      ADD COLUMN IF NOT EXISTS puntos_fijos INTEGER
  `).catch(e => console.warn('[syncModels] ALTER COLUMN motivos de ajuste → puntos_fijos (loyalty_adjustment_reasons):', e.message));

  // SPLIT DE CATÁLOGO (2026-11-03, pedido explícito del usuario): separa visualmente "Motivos de
  // ajuste" de "Catálogo de bonificaciones" sin tabla nueva — ver LoyaltyAdjustmentReason.js.
  // Columna nullable primero (no se puede agregar NOT NULL sin default sobre una tabla con filas),
  // backfill explícito, DEFAULT para altas futuras, y recién al final el NOT NULL — mismo patrón
  // idempotente de 3 pasos que ya usa este archivo en otras columnas aditivas sobre tablas con datos
  // reales (ver kore_cliente_id/participa_lealtad arriba).
  await LoyaltyAdjustmentReason.sequelize.query(`
    ALTER TABLE loyalty_adjustment_reasons
      ADD COLUMN IF NOT EXISTS categoria VARCHAR(20)
  `).catch(e => console.warn('[syncModels] ADD COLUMN categoria (loyalty_adjustment_reasons):', e.message));
  // Backfill (regla confirmada contra el seed real, ver seed-lealtad.js): los 3 motivos
  // originales son manuales (puntosFijos null) — 'bono'/'regalo' son conceptualmente
  // bonificaciones aunque hoy no tengan puntosFijos fijo configurado, 'correccion' es un ajuste.
  // Cualquier motivo FUTURO sin categoria (creado antes de este deploy) cae a la regla general:
  // con puntosFijos → 'bonificacion' (un valor fijo es la forma típica de un bono/regalo), sin
  // puntosFijos → 'ajuste' (modo manual, típico de una corrección).
  await LoyaltyAdjustmentReason.sequelize.query(`
    UPDATE loyalty_adjustment_reasons
       SET categoria = 'bonificacion'
     WHERE categoria IS NULL
       AND (puntos_fijos IS NOT NULL OR clave IN ('bono', 'regalo'))
  `).catch(e => console.warn('[syncModels] backfill categoria=bonificacion (loyalty_adjustment_reasons):', e.message));
  await LoyaltyAdjustmentReason.sequelize.query(`
    UPDATE loyalty_adjustment_reasons SET categoria = 'ajuste' WHERE categoria IS NULL
  `).catch(e => console.warn('[syncModels] backfill categoria=ajuste (loyalty_adjustment_reasons):', e.message));
  await LoyaltyAdjustmentReason.sequelize.query(`
    ALTER TABLE loyalty_adjustment_reasons
      ALTER COLUMN categoria SET DEFAULT 'ajuste',
      ALTER COLUMN categoria SET NOT NULL
  `).catch(e => console.warn('[syncModels] ALTER COLUMN categoria NOT NULL (loyalty_adjustment_reasons):', e.message));

  // Snapshot de la promoción aplicada en cada acumulación (2026-10-20) —
  // columnas nuevas sobre loyalty_points_ledger, que YA existía: idempotente.
  await LoyaltyPointsLedger.sequelize.query(`
    ALTER TABLE loyalty_points_ledger
      ADD COLUMN IF NOT EXISTS promocion_nombre     VARCHAR(150),
      ADD COLUMN IF NOT EXISTS promocion_porcentaje  DECIMAL(5,2)
  `).catch(e => console.warn('[syncModels] ADD COLUMN promocion_nombre/promocion_porcentaje (loyalty_points_ledger):', e.message));

  // Total de la venta en Kore, con impuesto (2026-10-21) — columna nueva sobre
  // loyalty_points_ledger, que YA existía con datos reales: idempotente, solo
  // auditoría (nunca se muestra en UI, el cálculo de puntos sigue usando
  // monto_venta = subtotal).
  await LoyaltyPointsLedger.sequelize.query(`
    ALTER TABLE loyalty_points_ledger
      ADD COLUMN IF NOT EXISTS monto_venta_total DECIMAL(14,2)
  `).catch(e => console.warn('[syncModels] ADD COLUMN monto_venta_total (loyalty_points_ledger):', e.message));

  // Monto exacto usado en el cálculo de puntos (2026-10-27, pedido explícito del usuario: desglose
  // transaccional específico en el detalle de movimientos) — columna nueva sobre loyalty_points_ledger,
  // que YA existía: idempotente.
  await LoyaltyPointsLedger.sequelize.query(`
    ALTER TABLE loyalty_points_ledger
      ADD COLUMN IF NOT EXISTS monto_base_calculo DECIMAL(14,2)
  `).catch(e => console.warn('[syncModels] ADD COLUMN monto_base_calculo (loyalty_points_ledger):', e.message));

  // Pago de comisiones (8% en efectivo, ver loyalty-ledger.service.js#registrarPagoComisiones) —
  // columna nueva sobre loyalty_points_ledger, que YA existía con datos reales: idempotente, igual
  // criterio que monto_venta_total/monto_base_calculo arriba.
  await LoyaltyPointsLedger.sequelize.query(`
    ALTER TABLE loyalty_points_ledger
      ADD COLUMN IF NOT EXISTS monto_asociado DECIMAL(14,2)
  `).catch(e => console.warn('[syncModels] ADD COLUMN monto_asociado (loyalty_points_ledger):', e.message));

  // Agente del Pago de comisiones (2026-12-03, pedido explícito del usuario, input manual por
  // ahora) — columna nueva sobre loyalty_points_ledger, que YA existía: idempotente, mismo
  // criterio que monto_asociado arriba.
  await LoyaltyPointsLedger.sequelize.query(`
    ALTER TABLE loyalty_points_ledger
      ADD COLUMN IF NOT EXISTS agente VARCHAR(200)
  `).catch(e => console.warn('[syncModels] ADD COLUMN agente (loyalty_points_ledger):', e.message));

  // Firmantes del comprobante de Pago de comisiones (2026-12-03, pedido explícito del usuario) —
  // snapshot de RECIBO/ELABORÓ/AUTORIZA al momento de confirmar, mismo criterio idempotente que
  // agente/monto_asociado arriba.
  await LoyaltyPointsLedger.sequelize.query(`
    ALTER TABLE loyalty_points_ledger
      ADD COLUMN IF NOT EXISTS recibe VARCHAR(200),
      ADD COLUMN IF NOT EXISTS elabora VARCHAR(200),
      ADD COLUMN IF NOT EXISTS autoriza VARCHAR(200)
  `).catch(e => console.warn('[syncModels] ADD COLUMN recibe/elabora/autoriza (loyalty_points_ledger):', e.message));

  // Folio propio y dedicado de "Pago de comisiones" (2026-12-03, pedido explícito del usuario:
  // "contador propio... arrancando con el folio 0001") — secuencia nativa de Postgres (atómica por
  // definición vía nextval(), sin lockear ninguna fila a mano) + columna que la guarda como
  // snapshot en la fila COMISION_EFECTIVO. `CREATE SEQUENCE IF NOT EXISTS` + `ADD COLUMN IF NOT
  // EXISTS`: mismo criterio idempotente que el resto de este archivo.
  await LoyaltyPointsLedger.sequelize.query(`
    CREATE SEQUENCE IF NOT EXISTS pago_comisiones_folio_seq START WITH 1
  `).catch(e => console.warn('[syncModels] CREATE SEQUENCE pago_comisiones_folio_seq:', e.message));
  await LoyaltyPointsLedger.sequelize.query(`
    ALTER TABLE loyalty_points_ledger
      ADD COLUMN IF NOT EXISTS folio_comprobante INTEGER
  `).catch(e => console.warn('[syncModels] ADD COLUMN folio_comprobante (loyalty_points_ledger):', e.message));

  // Centro donde se cobró la venta (2026-12-31, pedido explícito del usuario) — columna nueva
  // sobre loyalty_points_ledger, que YA existía: idempotente, mismo criterio que agente/
  // monto_asociado arriba. Dato libre (ver LoyaltyPointsLedger.js), nunca valida contra
  // centros_costo.
  await LoyaltyPointsLedger.sequelize.query(`
    ALTER TABLE loyalty_points_ledger
      ADD COLUMN IF NOT EXISTS centro_cobrado VARCHAR(50)
  `).catch(e => console.warn('[syncModels] ADD COLUMN centro_cobrado (loyalty_points_ledger):', e.message));

  // Columnas nuevas sobre loyalty_cards, que YA existía con datos reales
  // (2026-10-20, recuperación de NIP en 2 pasos) — mismo motivo que el bloque
  // de loyalty_pending_enrollments de abajo: .sync({force:false}) nunca altera
  // una tabla existente.
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS recuperacion_codigo_hash        VARCHAR(100),
      ADD COLUMN IF NOT EXISTS recuperacion_expira_en          TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS recuperacion_intentos_fallidos  INTEGER NOT NULL DEFAULT 0,
      ADD COLUMN IF NOT EXISTS recuperacion_bloqueada_hasta    TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN recuperacion_* (loyalty_cards):', e.message));

  // Registros en espera de clientes legados sin teléfono (ver
  // LoyaltyPendingEnrollment.js) — tabla nueva, force:false. Tiene FK a
  // loyalty_cards (cardIdResultante), así que debe sincronizarse después de
  // que esa tabla ya exista.
  await LoyaltyPendingEnrollment.sync({ force: false });

  // Columnas nuevas sobre una tabla que YA existía (2026-10-19, rechazo de pendientes) —
  // .sync({force:false}) nunca altera una tabla existente, mismo patrón idempotente que el
  // resto de este archivo (ver comentario de depositos_efectivo_no_conciliados más arriba).
  await LoyaltyPendingEnrollment.sequelize.query(`
    ALTER TABLE loyalty_pending_enrollments
      ADD COLUMN IF NOT EXISTS resuelto_por_id     VARCHAR(200),
      ADD COLUMN IF NOT EXISTS resuelto_por_nombre VARCHAR(200),
      ADD COLUMN IF NOT EXISTS resuelto_at         TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN resuelto_por_id/resuelto_por_nombre/resuelto_at (loyalty_pending_enrollments):', e.message));

  // Columnas nuevas sobre una tabla que YA existía (2026-10-23, pendientes por teléfono
  // duplicado entre 2+ tarjetas legadas, ver LoyaltyPendingEnrollment.js) — mismo patrón
  // idempotente que el bloque de arriba.
  await LoyaltyPendingEnrollment.sequelize.query(`
    ALTER TABLE loyalty_pending_enrollments
      ADD COLUMN IF NOT EXISTS motivo              VARCHAR(20) NOT NULL DEFAULT 'sin_telefono',
      ADD COLUMN IF NOT EXISTS grupo_id            VARCHAR(20),
      ADD COLUMN IF NOT EXISTS telefono_candidato  VARCHAR(20)
  `).catch(e => console.warn('[syncModels] ADD COLUMN motivo/grupo_id/telefono_candidato (loyalty_pending_enrollments):', e.message));

  // Constraint D4 (saldo_puntos >= 0) eliminado a propósito: ahora el saldo negativo
  // es una decisión de negocio configurable (PERMITIR_SALDO_NEGATIVO_CANJE), controlada
  // 100% a nivel app en loyalty-kore-venta.service.js. Drop idempotente.
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards DROP CONSTRAINT IF EXISTS loyalty_cards_saldo_no_negativo;
  `).catch(e => console.warn('[syncModels] DROP CHECK loyalty_cards_saldo_no_negativo:', e.message));

  // Match de clientes con Kore (monedero externo) — columnas nuevas sobre loyalty_cards, que YA
  // existía con datos reales: idempotente, mismo patrón que el resto de este archivo. Ver
  // LoyaltyCard.js y kore-match/ (loyalty/domains/kore-match).
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS tarjeta_legada   VARCHAR(50),
      ADD COLUMN IF NOT EXISTS kore_cliente_id  VARCHAR(50),
      ADD COLUMN IF NOT EXISTS kore_monedero    VARCHAR(50)
  `).catch(e => console.warn('[syncModels] ADD COLUMN tarjeta_legada/kore_cliente_id/kore_monedero (loyalty_cards):', e.message));
  // Ensancha una base que ya corrió el ADD COLUMN de arriba con el tamaño viejo (VARCHAR(20)) —
  // ALTER COLUMN TYPE a un VARCHAR más ancho es metadata-only en Postgres (sin reescritura de
  // tabla), idempotente: no-op si ya está en el tamaño nuevo. Ver incidente real 2026-10-23 junto
  // a num_exterior/num_interior más abajo.
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ALTER COLUMN tarjeta_legada TYPE VARCHAR(50),
      ALTER COLUMN kore_monedero  TYPE VARCHAR(50)
  `).catch(e => console.warn('[syncModels] ALTER COLUMN tarjeta_legada/kore_monedero a VARCHAR(50):', e.message));

  await LoyaltyCard.sequelize.query(`
    CREATE INDEX IF NOT EXISTS loyalty_cards_tarjeta_legada_idx ON loyalty_cards (tarjeta_legada)
  `).catch(e => console.warn('[syncModels] CREATE INDEX loyalty_cards_tarjeta_legada_idx:', e.message));
  await LoyaltyCard.sequelize.query(`
    CREATE INDEX IF NOT EXISTS loyalty_cards_kore_cliente_id_idx ON loyalty_cards (kore_cliente_id)
  `).catch(e => console.warn('[syncModels] CREATE INDEX loyalty_cards_kore_cliente_id_idx:', e.message));

  // Enriquecimiento del import de clientes.csv (2026-10-23) — columnas nuevas sobre loyalty_cards,
  // que YA existía con datos reales: idempotente, mismo patrón que el resto de este archivo. Solo
  // registro histórico, nunca usado para lógica de negocio (ver LoyaltyCard.js).
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS apellidos         VARCHAR(200)
  `).catch(e => console.warn('[syncModels] ADD COLUMN apellidos (loyalty_cards):', e.message));

  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS apodo             VARCHAR(200),
      ADD COLUMN IF NOT EXISTS sexo              VARCHAR(50),
      ADD COLUMN IF NOT EXISTS fecha_nacimiento  VARCHAR(50),
      ADD COLUMN IF NOT EXISTS especialidades    VARCHAR(300),
      ADD COLUMN IF NOT EXISTS sucursal          VARCHAR(100),
      ADD COLUMN IF NOT EXISTS calle             VARCHAR(200),
      ADD COLUMN IF NOT EXISTS num_exterior      VARCHAR(100),
      ADD COLUMN IF NOT EXISTS num_interior      VARCHAR(100),
      ADD COLUMN IF NOT EXISTS colonia           VARCHAR(150),
      ADD COLUMN IF NOT EXISTS municipio         VARCHAR(150),
      ADD COLUMN IF NOT EXISTS estado            VARCHAR(100),
      ADD COLUMN IF NOT EXISTS cp                VARCHAR(10),
      ADD COLUMN IF NOT EXISTS comentarios       TEXT
  `).catch(e => console.warn('[syncModels] ADD COLUMN enriquecimiento clientes.csv (loyalty_cards):', e.message));
  // INCIDENTE REAL 2026-10-23: un cliente con Num exterior "CASA 13 CONDOMINIO 26" (21
  // caracteres) reventó el import con VARCHAR(20) original. Ensancha una base que ya corrió el
  // ADD COLUMN de arriba con los tamaños viejos — metadata-only, idempotente (ver nota de
  // tarjeta_legada/kore_monedero más arriba).
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ALTER COLUMN sexo             TYPE VARCHAR(50),
      ALTER COLUMN fecha_nacimiento TYPE VARCHAR(50),
      ALTER COLUMN num_exterior     TYPE VARCHAR(100),
      ALTER COLUMN num_interior     TYPE VARCHAR(100)
  `).catch(e => console.warn('[syncModels] ALTER COLUMN enriquecimiento clientes.csv a tamaños más anchos:', e.message));

  // Foto del cliente (2026-10-29) — columna nueva sobre loyalty_cards, que YA existía con datos
  // reales: idempotente, mismo patrón que el resto de este archivo. Ver LoyaltyCard.js y
  // drive-loyalty-foto.service.js (el binario vive en Drive, acá solo el link devuelto). Incluye
  // también la revisión pendiente de altas creadas por el webhook de catálogo de clientes de Kore
  // (ver loyalty-kore-cliente.service.js#_procesarAlta y loyalty-card.service.js#marcarRevisada).
  //
  // Restaurado 2026-11-04 (ver nota de la migración UUID más arriba, mismo merge que lo perdió).
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS foto_url             VARCHAR(255),
      ADD COLUMN IF NOT EXISTS revision_pendiente    BOOLEAN DEFAULT false,
      ADD COLUMN IF NOT EXISTS revisado_por_id       VARCHAR(200),
      ADD COLUMN IF NOT EXISTS revisado_por_nombre   VARCHAR(200),
      ADD COLUMN IF NOT EXISTS revisado_at           TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN foto_url (loyalty_cards):', e.message));

  // Foto del cliente, render autenticado (2026-10-29, bug real corregido) — `foto_url` es el
  // webViewLink de Drive (página visor, nunca embebible en un <img>); estas dos columnas permiten
  // descargar el binario real y servirlo con su Content-Type correcto. Ver LoyaltyCard.js y
  // loyalty-card.service.js#obtenerFoto.
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS foto_drive_file_id VARCHAR(255),
      ADD COLUMN IF NOT EXISTS foto_mime_type      VARCHAR(100)
  `).catch(e => console.warn('[syncModels] ADD COLUMN foto_drive_file_id/foto_mime_type (loyalty_cards):', e.message));

  // Sesión corta post-código + email de contacto + contadores (2026-11-09, consulta pública) —
  // columnas nuevas sobre loyalty_cards, que YA existía con datos reales: idempotente, mismo
  // patrón que el resto de este archivo. Ver LoyaltyCard.js y loyalty-recovery.service.js.
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS consulta_sesion_token_hash     VARCHAR(100),
      ADD COLUMN IF NOT EXISTS consulta_sesion_usos_restantes INTEGER,
      ADD COLUMN IF NOT EXISTS consulta_sesion_expira_en      TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS email_contacto                 VARCHAR(200),
      ADD COLUMN IF NOT EXISTS ultima_consulta_at             TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS total_consultas                INTEGER NOT NULL DEFAULT 0
  `).catch(e => console.warn('[syncModels] ADD COLUMN consulta_sesion_*/email_contacto/ultima_consulta_at/total_consultas (loyalty_cards):', e.message));

  // Fecha de nacimiento certificada por el cliente (2026-11-23, consulta pública) — columna
  // nueva sobre loyalty_cards, que YA existía con datos reales: idempotente, mismo patrón que el
  // resto de este archivo. Ver LoyaltyCard.js (deliberadamente separada de fecha_nacimiento,
  // legado) y loyalty-recovery.service.js#guardarFechaNacimientoConsulta.
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS fecha_nacimiento_cliente DATE
  `).catch(e => console.warn('[syncModels] ADD COLUMN fecha_nacimiento_cliente (loyalty_cards):', e.message));

  // Límite mensual de consultas CON CÓDIGO (2026-11-09, consulta pública) — ver LoyaltyCard.js y
  // loyalty-recovery.service.js. Mismo patrón idempotente que el bloque anterior.
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS consulta_codigo_mes_periodo  VARCHAR(7),
      ADD COLUMN IF NOT EXISTS consulta_codigo_mes_contador INTEGER NOT NULL DEFAULT 0
  `).catch(e => console.warn('[syncModels] ADD COLUMN consulta_codigo_mes_periodo/consulta_codigo_mes_contador (loyalty_cards):', e.message));

  // Código de autorización de canje de puntos en venta (2026-11-13, webhook Kore) — columnas
  // PROPIAS, separadas de recuperacion_codigo_hash/consulta_sesion_* (ver LoyaltyCard.js y
  // loyalty-kore-canje.service.js). Mismo patrón idempotente que los bloques anteriores.
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS canje_codigo_hash        VARCHAR(100),
      ADD COLUMN IF NOT EXISTS canje_codigo_expira_en   TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS canje_intentos_fallidos  INTEGER NOT NULL DEFAULT 0,
      ADD COLUMN IF NOT EXISTS canje_bloqueada_hasta    TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN canje_codigo_* (loyalty_cards):', e.message));

  // Backoff incremental al regenerar el código OTP (2026-12-02, consulta pública) — columnas
  // nuevas sobre loyalty_cards, que YA existía con datos reales: idempotente, mismo patrón que
  // el resto de este archivo. Ver LoyaltyCard.js y loyalty-recovery.service.js#solicitarCodigo.
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS recuperacion_solicitudes_contador INTEGER NOT NULL DEFAULT 0,
      ADD COLUMN IF NOT EXISTS recuperacion_ultima_solicitud_en  TIMESTAMPTZ
  `).catch(e => console.warn('[syncModels] ADD COLUMN recuperacion_solicitudes_contador/recuperacion_ultima_solicitud_en (loyalty_cards):', e.message));

  // Vendedor asociado al cliente (2026-12-04, pedido explícito del usuario) — columnas nuevas
  // sobre loyalty_cards, que YA existía con datos reales: idempotente, mismo patrón que el resto
  // de este archivo. Ver LoyaltyCard.js, loyalty-kore-cliente.service.js (webhook, campo opcional
  // `vendedor: {id, nombre}`) y loyalty-import.parser.js (columna "Vendedor" del Excel, solo nombre).
  await LoyaltyCard.sequelize.query(`
    ALTER TABLE loyalty_cards
      ADD COLUMN IF NOT EXISTS vendedor_id      VARCHAR(50),
      ADD COLUMN IF NOT EXISTS vendedor_nombre  VARCHAR(200)
  `).catch(e => console.warn('[syncModels] ADD COLUMN vendedor_id/vendedor_nombre (loyalty_cards):', e.message));
}

module.exports = { User, BankConfig, BankRule, AccountPlan, Entity, PeriodoFiscal, CierreMesHistorico, ReportePorFacturar, Permission, Role, Poliza, PolizaMovimiento, CfdiMappingRule, CentroCosto, Terminal, ClienteCatalogo, CobroSucursalPendiente, CobroSucursalPendienteCobranza, Notificacion, ConfigSection, GlobalConfig, ConfigAuditLog, PolizaAuditLog, LoyaltyCard, LoyaltyPointsLedger, LoyaltyTierHistory, LoyaltyCardAuditLog, LoyaltyAdjustmentReason, LoyaltyPendingEnrollment, LoyaltyPromotion, LoyaltySecurityEvent, LoyaltyKoreConcepto, LoyaltyKoreFormaPago, LoyaltyKoreNivel, LoyaltyKoreVentaFallida, LoyaltyKoreVentaLog, LoyaltyWhatsappDeliveryStatus, syncModels };
