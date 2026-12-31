'use strict';

/**
 * shared/models/postgres/LoyaltyPointsLedger.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — historial append-only de movimientos de puntos.
 * Única escritura: el servicio de ledger (_aplicarMovimiento, PR2). No hay
 * update ni delete en ningún servicio. `onDelete: 'RESTRICT'`: el historial
 * nunca desaparece aunque la tarjeta se intente borrar.
 *
 * El índice único es PARCIAL sobre (origen, referencia_externa), no sobre la
 * referencia sola: dos orígenes externos distintos pueden reusar el mismo
 * espacio de IDs (ver design.md "Data Model").
 */

const { DataTypes, Op } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');

const LoyaltyPointsLedger = sequelize.define('LoyaltyPointsLedger', {
  id: {
    type:          DataTypes.INTEGER,
    primaryKey:    true,
    autoIncrement: true,
  },
  cardId: {
    // UUID (2026-10-29) — coincide con el tipo de loyalty_cards.id, ver LoyaltyCard.js.
    type:       DataTypes.UUID,
    allowNull:  false,
    references: { model: 'loyalty_cards', key: 'id' },
    onDelete:   'RESTRICT',
    comment:    'Tarjeta (RESTRICT: el historial nunca desaparece)',
  },
  tipo: {
    type:      DataTypes.STRING(20),
    allowNull: false,
    // 'COMISION_EFECTIVO' (Pago de comisiones, ver loyalty-ledger.service.js#registrarPagoComisiones)
    // — STRING+validate, no ENUM nativo de Postgres (mismo criterio ya documentado arriba para
    // `categoria` en LoyaltyAdjustmentReason): agregar un valor nuevo acá no exige ALTER TYPE.
    validate:  { isIn: [['ACUMULACION', 'CANJE', 'AJUSTE', 'MIGRACION', 'COMISION_EFECTIVO']] },
  },
  puntos: {
    type:      DataTypes.DECIMAL(10, 2),
    allowNull: false,
    comment:   'Con signo: + abona, - descuenta. COMISION_EFECTIVO siempre 0 (no es puntos, ver montoAsociado).',
  },
  montoAsociado: {
    // Pago de comisiones (8% en efectivo): el único movimiento del ledger que mueve PESOS reales
    // sin tocar el saldo de puntos. `puntos` queda en 0 para este tipo; el monto pagado vive acá,
    // en una columna propia (nunca solo en `justificacion` texto libre) para que un reporte pueda
    // sumarlo sin parsear texto.
    type:      DataTypes.DECIMAL(14, 2),
    allowNull: true,
    comment:   'Monto en pesos del movimiento cuando no es puntos (ej. COMISION_EFECTIVO). Null en el resto de los tipos.',
  },
  saldoResultante: {
    type:      DataTypes.DECIMAL(12, 2),
    allowNull: false,
  },
  montoVenta: {
    type:      DataTypes.DECIMAL(14, 2),
    allowNull: true,
    comment:   'Solo ACUMULACION — subtotal (antes de impuesto) de la venta en Kore, usado para calcular puntos',
  },
  montoBaseCalculo: {
    type:      DataTypes.DECIMAL(14, 2),
    allowNull: true,
    comment:   'Solo ACUMULACION (2026-10-27) — monto EXACTO que se multiplicó por porcentajeAplicado para '
      + 'dar puntos. Casi siempre igual a montoVenta, salvo en el webhook con formas de pago mixtas, donde '
      + 'el cálculo real corre sobre el monto prorrateado (solo la porción pagada con formas que acumulan), '
      + 'no sobre el subtotal completo. Filas previas a este campo lo tienen null — la UI usa montoVenta '
      + 'como fallback para esas.',
  },
  montoVentaTotal: {
    type:      DataTypes.DECIMAL(14, 2),
    allowNull: true,
    comment:   'Solo ACUMULACION — total de la venta en Kore (con impuesto), solo auditoría, nunca se muestra en la UI',
  },
  porcentajeAplicado: {
    type:      DataTypes.DECIMAL(5, 2),
    allowNull: true,
    comment:   'Snapshot del % del nivel al acumular',
  },
  nivelAplicado: {
    type:      DataTypes.STRING(10),
    allowNull: true,
    comment:   'Snapshot del nivel al acumular',
  },
  promocionNombre: {
    type:      DataTypes.STRING(150),
    allowNull: true,
    comment:   'Snapshot del nombre de la promoción vigente al acumular (null si no hubo)',
  },
  promocionPorcentaje: {
    type:      DataTypes.DECIMAL(5, 2),
    allowNull: true,
    comment:   'Snapshot del % de bono de la promoción vigente al acumular (null si no hubo)',
  },
  centroCostoId: {
    type:       DataTypes.INTEGER,
    allowNull:  true,
    references: { model: 'centros_costo', key: 'id' },
    comment:    'Obligatorio para ACUMULACION/CANJE (validado en servicio); null en AJUSTE/MIGRACION',
  },
  reasonId: {
    type:       DataTypes.INTEGER,
    allowNull:  true,
    references: { model: 'loyalty_adjustment_reasons', key: 'id' },
  },
  justificacion: {
    type:      DataTypes.TEXT,
    allowNull: true,
  },
  agente: {
    // Pago de comisiones (2026-12-03, pedido explícito del usuario): por ahora un input de texto
    // manual (no hay vendedor/agente asociado a un cliente en el sistema todavía) — columna propia,
    // no enterrada en `justificacion`, para que el comprobante y un futuro reporte puedan leerlo
    // como dato estructurado. Solo se usa en COMISION_EFECTIVO; null en el resto de los tipos.
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  recibe: {
    // Pago de comisiones (2026-12-03, pedido explícito del usuario): firmante "RECIBO" del
    // comprobante impreso. SNAPSHOT al momento de confirmar (mismo criterio que
    // porcentajeAplicado/nivelAplicado arriba). BLOQUEADO (2026-12-04, pedido explícito del
    // usuario): el modal ya no lo deja editar ni lo precarga desde ningún default de config —
    // siempre es el nombre real de la tarjeta elegida en esa operación. Se sigue guardando como
    // columna propia (snapshot) por el mismo motivo de siempre: que un cambio futuro no altere un
    // comprobante ya emitido. Solo COMISION_EFECTIVO.
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  elabora: {
    // Pago de comisiones (2026-12-03): firmante "ELABORÓ". Mismo criterio de snapshot que
    // `recibe` — ya NO se autocompleta con el usuario logueado (ese dato sigue vivo aparte en
    // usuarioId/usuarioNombre, para auditoría interna); ahora es el campo editable del modal,
    // precargado con el default configurado. Solo COMISION_EFECTIVO.
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  autoriza: {
    // Pago de comisiones (2026-12-03): firmante "AUTORIZA". Mismo criterio de snapshot que
    // `recibe`/`elabora` — no hay ningún dato de "aprobador" real en el sistema, por eso es
    // editable y opcional (puede quedar en blanco, igual que ya era antes de esta columna). Solo
    // COMISION_EFECTIVO.
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  folioComprobante: {
    // Pago de comisiones (2026-12-03, pedido explícito del usuario: "contador propio... arrancando
    // con el folio 0001") — folio IMPRESO, poblado con `nextval('pago_comisiones_folio_seq')`
    // (secuencia Postgres dedicada, ver migración en shared/models/postgres/index.js) dentro de la
    // MISMA transacción que inserta esta fila (registrarPagoComisiones). Deliberadamente DISTINTO
    // de `id` (autoincremental de esta tabla, compartido por TODOS los movimientos de lealtad de
    // TODAS las tarjetas — tendría huecos grandes entre comisión y comisión, nunca 0001/0002/...).
    // Null en el resto de los tipos.
    type:      DataTypes.INTEGER,
    allowNull: true,
  },
  origen: {
    type:         DataTypes.STRING(20),
    allowNull:    false,
    defaultValue: 'manual',
    comment:      "'manual' | 'migracion' | 'kore' (futuro)",
  },
  referenciaExterna: {
    type:      DataTypes.STRING(100),
    allowNull: true,
    comment:   'Llave de idempotencia futura (Kore)',
  },
  usuarioId: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  usuarioNombre: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  centroCobrado: {
    // Webhook de venta Kore (2026-12-31, pedido explícito del usuario): el centro de costo
    // donde se COBRÓ la venta, cuando no coincide con el centro de la venta (centroCostoId,
    // arriba) — ej. venta hecha desde el centro B0 pero cobrada por un usuario con centro
    // relacionado I0. Dato LIBRE, tal cual lo manda Kore (mismo criterio que usuarioAplicaId):
    // no se valida contra el catálogo de CentroCosto, nunca bloquea el webhook si no matchea.
    // Solo auditoría/informativo, igual que montoVentaTotal.
    type:      DataTypes.STRING(50),
    allowNull: true,
  },
}, {
  tableName:   'loyalty_points_ledger',
  underscored: true,
  updatedAt:   false,
  indexes: [
    { name: 'loyalty_ledger_card_created', fields: ['card_id', 'created_at'] },
    {
      name:   'loyalty_ledger_origen_ref_uq',
      unique: true,
      fields: ['origen', 'referencia_externa'],
      where:  { referencia_externa: { [Op.ne]: null } },
    },
  ],
});

module.exports = LoyaltyPointsLedger;
