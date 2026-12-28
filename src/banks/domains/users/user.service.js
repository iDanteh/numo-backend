'use strict';

/**
 * users/user.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Lógica de negocio para gestión de usuarios.
 * Delegada a PostgreSQL mediante user.repository.js.
 *
 * Flujo findOrCreate (Auth0):
 *   1. Buscar por auth0Sub → actualizar lastLogin si existe.
 *   2. Si no existe, intentar reclamar un registro pre-sembrado (seed:<email>).
 *   3. Si tampoco, crear de forma atómica con findOrCreate de Sequelize.
 */

const userRepo  = require('./repositories/user.repository');
const { NotFoundError, BadRequestError } = require('../../../shared/errors/AppError');
const { getIo }    = require('../../shared/socket');
const rbacStore    = require('../../../shared/services/rbac-store');

/**
 * Resuelve (o crea) el usuario a partir de los claims del JWT de Auth0.
 * Maneja race conditions mediante la restricción UNIQUE de auth0_sub en Postgres.
 */
async function findOrCreate({ auth0Sub, nombre, email }) {
  // 1. Búsqueda rápida por sub
  let user = await userRepo.findByAuth0Sub(auth0Sub);

  if (user) {
    return userRepo.touchLogin(user.id, nombre);
  }

  // 2. Intentar reclamar un usuario pre-sembrado con ese email
  if (email) {
    const claimed = await userRepo.claimSeedUser(email, auth0Sub, nombre);
    if (claimed) return claimed;
  }

  // 3. Crear nuevo de forma atómica (UNIQUE sobre auth0Sub absorbe la race condition)
  const { user: newUser } = await userRepo.findOrCreate({ auth0Sub, nombre, email });
  return newUser;
}

/**
 * Busca un usuario por su auth0Sub de SOLO LECTURA — a diferencia de findOrCreate(), nunca crea un
 * registro nuevo si no existe. Usado por integraciones server-to-server (ej. el webhook de venta de
 * Kore en Lealtad) que reciben un sub de Auth0 de un sistema externo y solo quieren mostrar un nombre
 * legible SI ese sub ya tiene un usuario real en Numo — crear uno fantasma ahí sería incorrecto.
 */
async function findByAuth0Sub(auth0Sub) {
  return userRepo.findByAuth0Sub(auth0Sub);
}

async function listUsers() {
  return userRepo.findAll();
}

async function updateRole(id, role) {
  if (!(await rbacStore.roleExists(role))) {
    throw new BadRequestError(`Rol inválido: '${role}'`);
  }
  const user = await userRepo.updateRole(id, role);
  if (!user) throw new NotFoundError('Usuario');

  // Notificar al usuario por socket con el nuevo rol Y sus permisos,
  // para evitar un round-trip HTTP adicional en el cliente.
  const io = getIo();
  if (io && user.auth0Sub) {
    // Use DB permissions (rbac-store) so custom role edits are reflected correctly
    const permissions = await rbacStore.getPermissions(user.role);
    io.to(`user:${user.auth0Sub}`).emit('role:updated', { role: user.role, permissions });
  }

  return user;
}

async function toggleActive(id) {
  const user = await userRepo.findById(id);
  if (!user) throw new NotFoundError('Usuario');
  const updated = await userRepo.updateActive(id, !user.isActive);
  return updated;
}

// Reemplaza la lista COMPLETA de empresas fijas del usuario (no es
// add/remove incremental — el caller manda el array final deseado).
async function updateEmpresas(id, empresaRfcs) {
  const { Entity } = require('../../../shared/models/postgres');
  const rfcs = [...new Set((empresaRfcs ?? []).map(r => String(r).toUpperCase().trim()).filter(Boolean))];

  let empresas = [];
  if (rfcs.length) {
    const { Op } = require('sequelize');
    const rows = await Entity.findAll({ where: { rfc: { [Op.in]: rfcs } }, attributes: ['rfc', 'nombre'], raw: true });
    const faltantes = rfcs.filter(rfc => !rows.some(r => r.rfc === rfc));
    if (faltantes.length) throw new BadRequestError(`No existe ninguna empresa con RFC: ${faltantes.join(', ')}.`);
    empresas = rows.map(r => ({ rfc: r.rfc, nombre: r.nombre }));
  }

  const user = await userRepo.updateEmpresas(id, rfcs);
  if (!user) throw new NotFoundError('Usuario');

  // Notifica al usuario en sesión con sus empresas asignadas — mismo evento
  // que usa updateRole() para que el frontend no necesite dos listeners.
  const io = getIo();
  if (io && user.auth0Sub) {
    const permissions = await rbacStore.getPermissions(user.role);
    io.to(`user:${user.auth0Sub}`).emit('role:updated', { role: user.role, permissions, empresas });
  }

  return user;
}

// Reemplaza la lista COMPLETA de permisos extra del usuario (no es add/remove
// incremental — el caller manda el array final deseado), igual que
// updateEmpresas(). Puramente ADITIVO: se une con los permisos del rol al
// calcular el merge, nunca resta lo que el rol ya concede (confirmado con el
// usuario 2026-07-29, sin mecanismo de revocación).
async function updateExtraPermissions(id, extraPermissions) {
  const { Permission } = require('../../../shared/models/postgres');
  const keys = [...new Set((extraPermissions ?? []).map(k => String(k).trim()).filter(Boolean))];

  if (keys.length) {
    const { Op } = require('sequelize');
    const rows = await Permission.findAll({ where: { key: { [Op.in]: keys } }, attributes: ['key'], raw: true });
    const faltantes = keys.filter(k => !rows.some(r => r.key === k));
    if (faltantes.length) throw new BadRequestError(`No existe ningún permiso con clave: ${faltantes.join(', ')}.`);
  }

  const user = await userRepo.updateExtraPermissions(id, keys);
  if (!user) throw new NotFoundError('Usuario');

  // Notifica al usuario en sesión con sus permisos ya fusionados (rol + extra)
  // — mismo evento 'role:updated' que updateRole()/updateEmpresas(), así el
  // listener del frontend no necesita cambios.
  const io = getIo();
  if (io && user.auth0Sub) {
    const rolePermissions = await rbacStore.getPermissions(user.role);
    const mergedPermissions = [...new Set([...rolePermissions, ...keys])];
    io.to(`user:${user.auth0Sub}`).emit('role:updated', { role: user.role, permissions: mergedPermissions });
  }

  return user;
}

/**
 * Reemplaza la lista COMPLETA de sucursales (ids de centros de costo) que puede
 * consultar el usuario (2026-11-05, por ahora solo Fichas de efectivo).
 * todas=true → todas las sucursales (se limpia la lista); [] sin todas → ninguna (2026-11-06).
 */
async function updateSucursales(id, sucursalIds, todas = false) {
  if (todas) {
    const u = await userRepo.updateSucursales(id, [], true);
    if (!u) throw new NotFoundError('Usuario');
    return u;
  }
  const { CentroCosto } = require('../../../shared/models/postgres');
  const { Op } = require('sequelize');
  const ids = [...new Set((Array.isArray(sucursalIds) ? sucursalIds : []).map(Number))];
  if (ids.some(n => !Number.isInteger(n) || n <= 0)) throw new BadRequestError('Sucursal no válida');
  if (ids.length) {
    const rows = await CentroCosto.findAll({ where: { id: { [Op.in]: ids } }, attributes: ['id'], raw: true });
    const faltan = ids.filter(n => !rows.some(r => Number(r.id) === n));
    if (faltan.length) throw new BadRequestError(`No existe la sucursal: ${faltan.join(', ')}`);
  }
  const user = await userRepo.updateSucursales(id, ids.sort((a, b) => a - b), false);
  if (!user) throw new NotFoundError('Usuario');
  return user;
}

/**
 * Reemplaza la lista COMPLETA de ajustes de Lealtad (ids de LoyaltyAdjustmentReason) que puede VER
 * este usuario (2026-12-28) — en Configuración de Tuberos y en el selector de motivo al aplicar un
 * AJUSTE (mismo endpoint, ver loyalty.routes.js). Mismo criterio que updateSucursales: el caller
 * manda la lista final deseada, no es add/remove incremental.
 * todos=true → ve el catálogo completo (se limpia la lista); si no, solo ve los ids indicados.
 */
async function updateAjustesVisibles(id, ajustesVisiblesIds, todos = false) {
  if (todos) {
    const u = await userRepo.updateAjustesVisibles(id, [], true);
    if (!u) throw new NotFoundError('Usuario');
    return u;
  }
  const { LoyaltyAdjustmentReason } = require('../../../shared/models/postgres');
  const { Op } = require('sequelize');
  const ids = [...new Set((Array.isArray(ajustesVisiblesIds) ? ajustesVisiblesIds : []).map(Number))];
  if (ids.some(n => !Number.isInteger(n) || n <= 0)) throw new BadRequestError('Ajuste no válido');
  if (ids.length) {
    const rows = await LoyaltyAdjustmentReason.findAll({ where: { id: { [Op.in]: ids } }, attributes: ['id'], raw: true });
    const faltan = ids.filter(n => !rows.some(r => Number(r.id) === n));
    if (faltan.length) throw new BadRequestError(`No existe el ajuste: ${faltan.join(', ')}`);
  }
  const user = await userRepo.updateAjustesVisibles(id, ids.sort((a, b) => a - b), false);
  if (!user) throw new NotFoundError('Usuario');
  return user;
}

module.exports = {
  findOrCreate, findByAuth0Sub, listUsers, updateRole, toggleActive, updateEmpresas, updateExtraPermissions,
  updateSucursales, updateAjustesVisibles,
};
