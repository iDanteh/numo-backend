'use strict';

const { DataTypes } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');

/**
 * Role — roles del sistema gestionables desde la API.
 *
 * permissions: JSONB — array de claves de permiso o ['*'] para acceso total.
 * isSystem:    true  — los roles sembrados desde rbac.js no se pueden eliminar,
 *                      pero sí se pueden editar sus permisos.
 */
const Role = sequelize.define('Role', {
  value:       { type: DataTypes.STRING(50),  primaryKey: true },
  label:       { type: DataTypes.STRING(100), allowNull: false },
  permissions: { type: DataTypes.JSONB,       allowNull: false, defaultValue: [] },
  isSystem:    { type: DataTypes.BOOLEAN,     allowNull: false, defaultValue: false },
  // Ajustes de Lealtad (ids de LoyaltyAdjustmentReason, categoria='ajuste') que ve cualquier
  // usuario con este rol en el selector de "Registrar ajuste" (2026-12-28, ver
  // loyalty.routes.js#_ajustesPermitidos, rbac-store.js#getAjustesVisibles). Se combina con
  // User.ajustesVisiblesIds/todosLosAjustes de forma ADITIVA — mismo criterio que
  // extraPermissions: el rol da la base, lo del usuario solo AMPLÍA, nunca revoca. Default false/[]
  // a propósito: nadie ve nada hasta que un admin lo configure, ni por rol ni por persona.
  ajustesVisiblesIds: {
    type:         DataTypes.ARRAY(DataTypes.INTEGER),
    allowNull:    false,
    defaultValue: [],
  },
  todosLosAjustes: {
    type:         DataTypes.BOOLEAN,
    allowNull:    false,
    defaultValue: false,
  },
}, {
  tableName:  'roles',
  timestamps: false,
});

module.exports = Role;
