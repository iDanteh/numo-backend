'use strict';

/**
 * shared/services/rbac-store.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Cache en memoria de roles/permisos cargados desde PostgreSQL.
 *
 * Reemplaza las llamadas síncronas a rbac.js en permit(), de modo que los
 * roles se pueden gestionar en caliente desde la API sin reiniciar el servidor.
 *
 * TTL: 5 minutos.  Se invalida manualmente con invalidate() tras cada cambio.
 */

let _cache  = null;
let _expiry = 0;
const TTL   = 5 * 60 * 1000;

async function _load() {
  // Importación deferida: Role no está disponible en el momento que este
  // módulo se evalúa por primera vez (bootstrap circular con sequelize).
  const Role = require('../models/postgres/Role');
  const rows = await Role.findAll({ raw: true });
  return new Map(rows.map(r => [r.value, {
    label: r.label, permissions: r.permissions,
    // Ajustes de Lealtad visibles por rol (2026-12-29, ver Role.js) — base aditiva que se combina
    // con los de User (extraPermissions-style): el rol da el piso, el usuario solo amplía.
    ajustesVisiblesIds: r.ajustesVisiblesIds ?? [],
    todosLosAjustes:    r.todosLosAjustes === true,
  }]));
}

async function _get() {
  if (_cache && Date.now() < _expiry) return _cache;
  _cache  = await _load();
  _expiry = Date.now() + TTL;
  return _cache;
}

/**
 * @param {string} role
 * @param {string} permission
 * @param {string[]} [extraPerms] - Permisos extra concedidos directo al usuario
 *   (además de los del rol) — ver User.js/extraPermissions. Puramente aditivo:
 *   solo puede AMPLIAR el acceso, nunca lo restringe. Default [] para que
 *   ningún call site existente (que solo pasa 2 args) cambie de comportamiento.
 */
async function hasPermission(role, permission, extraPerms = []) {
  const map    = await _get();
  const config = map.get(role);
  const rolePermissions = config?.permissions ?? [];
  if (rolePermissions.includes('*')) return true;
  return rolePermissions.includes(permission) || extraPerms.includes(permission);
}

async function hasAllPermissions(role, perms, extraPerms = []) {
  const checks = await Promise.all(perms.map(p => hasPermission(role, p, extraPerms)));
  return checks.every(Boolean);
}

/** Invalida el cache — llamar después de crear/editar/eliminar roles. */
function invalidate() {
  _cache  = null;
  _expiry = 0;
}

/** Returns the permission array for a role from DB cache. */
async function getPermissions(role) {
  const map = await _get();
  return map.get(role)?.permissions ?? [];
}

/** Returns true if the role exists in the DB (including custom roles). */
async function roleExists(role) {
  const map = await _get();
  return map.has(role);
}

/**
 * Ajustes de Lealtad (categoria='ajuste') que ve cualquier usuario con `role` en el selector de
 * "Registrar ajuste" (2026-12-29, ver Role.js/User.js). `todos: true` = sin filtro (ve todo);
 * si no, `ids` es la base que el llamador debe combinar (unión) con lo propio del usuario.
 */
async function getAjustesVisibles(role) {
  const map    = await _get();
  const config = map.get(role);
  return { ids: config?.ajustesVisiblesIds ?? [], todos: config?.todosLosAjustes === true };
}

module.exports = { hasPermission, hasAllPermissions, invalidate, getPermissions, roleExists, getAjustesVisibles };
