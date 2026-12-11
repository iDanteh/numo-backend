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
  res.json(await service.sugerencias({ banco: req.query.banco || null, todos: req.query.todos === '1' }));
}));

// POST /api/cuentas-clientes/sugerencias/:id/recalcular — venta sugerida en vivo de un depósito (al abrirlo)
router.post('/sugerencias/:id/recalcular', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.recalcularVentaDeposito(req.params.id) ?? { ventaSugerida: null, liquidacion: null });
}));

// GET /api/cuentas-clientes/pendientes?nombre= — cuentas por cobrar con saldo en Kore del cliente
router.get('/pendientes', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.pendientesCliente({ nombre: req.query.nombre, guardado: req.query.guardado === '1' }));
}));

// GET /api/cuentas-clientes/historial?clave= — todos los depósitos de esa cuenta (ligados o no)
router.get('/historial', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.historial({ clave: req.query.clave }));
}));

// GET /api/cuentas-clientes/excel?q=&tipo=&banco=
router.get('/excel', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { buffer, filename } = await service.excel({ q: req.query.q, tipo: req.query.tipo, banco: req.query.banco });
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
  res.send(Buffer.from(buffer));
}));

// POST /api/cuentas-clientes/reconstruir — vuelve a armar el rastro ahora (también corre cada noche)
router.post('/reconstruir', authenticate, permit(PERM), asyncHandler(async (_req, res) => {
  const r = await service.reconstruir();
  // La venta sugerida consulta Kore por cliente: solo los depósitos nuevos, en segundo plano.
  service.calcularVentasSugeridas({ soloNuevos: true }).catch(err => console.error(`[CuentasClientes] ventas sugeridas: ${err.message}`));
  res.json(r);
}));

module.exports = router;
