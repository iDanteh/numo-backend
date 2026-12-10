'use strict';

// Reportes › Cuentas y clientes (2026-12-10) — ver cuentas-clientes.service.js.
const express = require('express');
const { authenticate, permit } = require('../../shared/middleware/auth.real');
const { asyncHandler }         = require('../../shared/middleware/error-handler');
const service                  = require('./cuentas-clientes.service');

const router = express.Router();
const PERM = 'reportes:cuentas-clientes';

// GET /api/cuentas-clientes/cuentas?q=&tipo= — cuentas / CLABEs / emisores y sus clientes
router.get('/cuentas', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { q, tipo, limite } = req.query;
  res.json(await service.listar({ q, tipo, limite }));
}));

// GET /api/cuentas-clientes/sugerencias?banco= — no identificados con cliente probable
router.get('/sugerencias', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.sugerencias({ banco: req.query.banco || null }));
}));

// GET /api/cuentas-clientes/pendientes?nombre= — cuentas por cobrar con saldo en Kore del cliente
router.get('/pendientes', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.pendientesCliente({ nombre: req.query.nombre }));
}));

// POST /api/cuentas-clientes/reconstruir — vuelve a armar el rastro ahora (también corre cada noche)
router.post('/reconstruir', authenticate, permit(PERM), asyncHandler(async (_req, res) => {
  res.json(await service.reconstruir());
}));

module.exports = router;
