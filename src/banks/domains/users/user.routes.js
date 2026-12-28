'use strict';

const express = require('express');
const { authenticate, permit } = require('../../shared/middleware/auth.real');
const { asyncHandler }         = require('../../shared/middleware/error-handler');
const userSvc = require('./user.service');
const roleSvc = require('./role.service');
const userRepo = require('./repositories/user.repository');
const rbacStore = require('../../../shared/services/rbac-store');
// Permisos que solo un administrador puede dar o quitar (2026-11-04, "Fichas de efectivo").
const { exigirAdminSiCambia, esAdmin } = require('./permisos-solo-admin');
const { ForbiddenError } = require('../../../shared/errors/AppError');

const router = express.Router();

// ── Roles CRUD — /api/users/roles ─────────────────────────────────────────────

// Catálogo de roles con permisos (cualquier usuario autenticado)
router.get('/roles', authenticate,
  asyncHandler(async (_req, res) => {
    res.json(await roleSvc.listRoles());
  }),
);

router.post('/roles', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    await exigirAdminSiCambia(req.user, [], req.body?.permissions);
    res.status(201).json(await roleSvc.createRole(req.body));
  }),
);

router.patch('/roles/:value', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    if (req.body?.permissions !== undefined) {
      await exigirAdminSiCambia(req.user, await rbacStore.getPermissions(req.params.value), req.body.permissions);
    }
    // Ajustes de Lealtad visibles por rol (2026-12-29) — mismo nivel de sensibilidad que
    // /:id/ajustes-visibles por persona: solo administrador, aunque users:manage alcance para
    // editar label/permissions de un rol.
    if (req.body?.ajustesVisiblesIds !== undefined || req.body?.todosLosAjustes !== undefined) {
      if (!(await esAdmin(req.user))) throw new ForbiddenError('Solo un administrador puede asignar ajustes visibles al rol');
    }
    res.json(await roleSvc.updateRole(req.params.value, req.body));
  }),
);

router.delete('/roles/:value', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    await roleSvc.deleteRole(req.params.value);
    res.json({ message: 'Rol eliminado correctamente.' });
  }),
);

// ── Permisos CRUD — /api/users/permissions ────────────────────────────────────

// Catálogo de permisos (cualquier usuario autenticado)
router.get('/permissions', authenticate,
  asyncHandler(async (_req, res) => {
    res.json(await roleSvc.listPermissions());
  }),
);

router.post('/permissions', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    res.status(201).json(await roleSvc.createPermission(req.body));
  }),
);

// :key contiene ":" (ej: banks:read) — Express lo maneja correctamente
router.delete('/permissions/:key', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    await exigirAdminSiCambia(req.user, [req.params.key], []);
    await roleSvc.deletePermission(req.params.key);
    res.json({ message: 'Permiso eliminado correctamente.' });
  }),
);

// ── Usuario actual ────────────────────────────────────────────────────────────

router.get('/me', authenticate,
  asyncHandler(async (req, res) => {
    const role = await roleSvc.getRoleByValue(req.user.role);
    const empresaRfcs = req.user.empresaRfcs ?? [];
    let empresas = [];
    if (empresaRfcs.length) {
      const { Entity } = require('../../../shared/models/postgres');
      const { Op } = require('sequelize');
      const rows = await Entity.findAll({ where: { rfc: { [Op.in]: empresaRfcs } }, attributes: ['rfc', 'nombre'], raw: true });
      empresas = rows.map(r => ({ rfc: r.rfc, nombre: r.nombre }));
    }
    // Permisos efectivos = permisos del rol UNIÓN permisos extra del usuario
    // (aditivo — nunca resta lo que el rol ya concede). Ver rbac-store.js.
    const permissions = [...new Set([...(role?.permissions ?? []), ...(req.user.extraPermissions ?? [])])];
    res.json({
      dbId:   req.user.dbId,
      nombre: req.user.nombre,
      role:   req.user.role,
      permissions,
      empresas,
      // Sucursales permitidas (ids) — por ahora solo Fichas de efectivo. todasSucursales = todas; [] sin ella = ninguna.
      sucursalIds: req.user.sucursalIds ?? [],
      todasSucursales: req.user.todasSucursales === true,
      // Ajustes de Lealtad visibles por persona (ids) — ADITIVO sobre lo que da el rol, ver
      // User.js/Role.js/loyalty.routes.js. Default false: nadie ve nada hasta configurarlo.
      ajustesVisiblesIds: req.user.ajustesVisiblesIds ?? [],
      todosLosAjustes: req.user.todosLosAjustes === true,
    });
  }),
);

// ── Gestión de usuarios ───────────────────────────────────────────────────────

router.get('/', authenticate, permit('users:manage'),
  asyncHandler(async (_req, res) => {
    res.json(await userSvc.listUsers());
  }),
);

router.patch('/:id/role', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    // Cambiar a / desde un rol que trae un permiso exclusivo de admin también lo da / quita.
    const actual = await userRepo.findById(req.params.id);
    if (actual) {
      await exigirAdminSiCambia(req.user, await rbacStore.getPermissions(actual.role), await rbacStore.getPermissions(req.body?.role));
    }
    res.json(await userSvc.updateRole(req.params.id, req.body.role));
  }),
);

// Empresas fijas asignadas directo a este usuario (puede tener varias).
// Body: { empresaRfcs: string[] } — reemplaza la lista completa ([] = sin restricción).
router.patch('/:id/empresas', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    res.json(await userSvc.updateEmpresas(req.params.id, req.body.empresaRfcs));
  }),
);

// Permisos extra asignados directo a este usuario, ADEMÁS de los que ya le da
// su rol (nunca los sustituye ni los revoca — puramente aditivo).
// Body: { extraPermissions: string[] } — reemplaza la lista completa ([] = ninguno extra).
router.patch('/:id/permissions', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    const actual = await userRepo.findById(req.params.id);
    if (actual) await exigirAdminSiCambia(req.user, actual.extraPermissions ?? [], req.body?.extraPermissions ?? []);
    res.json(await userSvc.updateExtraPermissions(req.params.id, req.body.extraPermissions));
  }),
);

// Sucursales que puede consultar el usuario (2026-11-05) — por ahora solo Fichas de
// efectivo. Body: { sucursalIds: number[], todas?: boolean } — reemplaza la lista; todas=true = todas
// las sucursales; [] sin todas = ninguna (2026-11-06). Solo administrador.
router.patch('/:id/sucursales', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    if (!(await esAdmin(req.user))) throw new ForbiddenError('Solo un administrador puede asignar sucursales');
    res.json(await userSvc.updateSucursales(req.params.id, req.body?.sucursalIds, req.body?.todas === true));
  }),
);

// Ajustes de Lealtad que puede VER el usuario (2026-12-28) — en Configuración de Tuberos y en el
// selector de motivo al aplicar un AJUSTE (mismo endpoint GET /loyalty/reasons, ver
// loyalty.routes.js). Body: { ajustesVisiblesIds: number[], todos?: boolean } — reemplaza la
// lista; todos=true = ve el catálogo completo; [] sin todos = ninguno. Solo administrador, mismo
// criterio que /sucursales.
router.patch('/:id/ajustes-visibles', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    if (!(await esAdmin(req.user))) throw new ForbiddenError('Solo un administrador puede asignar ajustes visibles');
    res.json(await userSvc.updateAjustesVisibles(req.params.id, req.body?.ajustesVisiblesIds, req.body?.todos === true));
  }),
);

router.patch('/:id/toggle', authenticate, permit('users:manage'),
  asyncHandler(async (req, res) => {
    res.json(await userSvc.toggleActive(req.params.id));
  }),
);

module.exports = router;
