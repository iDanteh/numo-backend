'use strict';

/**
 * shared/models/postgres/LoyaltyWhatsappDeliveryStatus.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — estado de entrega real de un mensaje OTP de WhatsApp
 * (Meta Cloud API), identificado por `wamid` (el `message id` que Meta devuelve
 * al aceptar el POST /messages — ver otp-envio.adapter.js). A diferencia de
 * `LoyaltySecurityEvent` (append-only a propósito), ESTA tabla SÍ se actualiza:
 * un mismo `wamid` recibe varios eventos de estado a lo largo del tiempo
 * (`enviado` → `sent`/`delivered`/`read`, o `failed` con `codigoError`), vía el
 * webhook de estado de Meta (ver loyalty-whatsapp-webhook.routes.js/.service.js).
 * `estado` inicial `enviado` lo setea el propio flujo de envío (antes de que
 * cualquier webhook de Meta llegue) — el resto de los estados posibles
 * (`sent`/`delivered`/`read`/`failed`) vienen exclusivamente del webhook.
 */
const { DataTypes } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');

const LoyaltyWhatsappDeliveryStatus = sequelize.define('LoyaltyWhatsappDeliveryStatus', {
  id: {
    type:          DataTypes.INTEGER,
    primaryKey:    true,
    autoIncrement: true,
  },
  wamid: {
    type:      DataTypes.STRING(100),
    allowNull: false,
    unique:    true,
  },
  estado: {
    type:      DataTypes.STRING(20), // 'enviado' | 'sent' | 'delivered' | 'read' | 'failed'
    allowNull: false,
  },
  codigoError: {
    type:      DataTypes.STRING(20),
    allowNull: true,
    comment:   'Código de error de Meta (campo errors[0].code del webhook) cuando estado=failed.',
  },
  telefono: {
    type:      DataTypes.STRING(15), // '52' + 10 dígitos
    allowNull: true,
  },
  ultimoTimestampMeta: {
    type:      DataTypes.BIGINT,
    allowNull: true,
    comment:   'statuses[].timestamp (epoch segundos) del último evento aplicado — evita que un '
             + 'webhook fuera de orden retroceda `estado` a uno más viejo (ver _aplicarEstado).',
  },
}, {
  tableName:   'loyalty_whatsapp_delivery_status',
  underscored: true,
  indexes: [
    { name: 'loyalty_whatsapp_delivery_status_wamid', unique: true, fields: ['wamid'] },
  ],
});

module.exports = LoyaltyWhatsappDeliveryStatus;
