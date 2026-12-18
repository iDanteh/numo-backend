'use strict';

// Reportes › Cuentas y clientes (2026-12-10) — ver cuentas-clientes.service.js.
const express = require('express');
const { authenticate, permit } = require('../../shared/middleware/auth.real');
const { asyncHandler }         = require('../../shared/middleware/error-handler');
const multer                   = require('multer');
const service                  = require('./cuentas-clientes.service');
const catalogo                 = require('./catalogo-clientes.service');

const upload = multer({
  storage: multer.memoryStorage(),
  limits:  { fileSize: 40 * 1024 * 1024 },
  fileFilter: (_req, file, cb) => {
    const ok = /\.xlsx$/i.test(file.originalname);
    cb(ok ? null : new Error('Solo se acepta Excel .xlsx'), ok);
  },
});

const router = express.Router();
const PERM = 'reportes:cuentas-clientes';

// GET /api/cuentas-clientes/cuentas?q=&tipo=&pagina=&limite= — cuentas / CLABEs / emisores y sus clientes
router.get('/cuentas', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const { q, tipo, limite, pagina } = req.query;
  res.json(await service.listar({ q, tipo, limite, pagina }));
}));

// GET /api/cuentas-clientes/sugerencias?banco= — no identificados con cliente probable
router.get('/sugerencias', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.sugerencias({ banco: req.query.banco || null, todos: req.query.todos === '1', estatus: req.query.estatus || 'no_identificados' }));
}));

// POST /api/cuentas-clientes/sugerencias/:id/recalcular — venta sugerida en vivo de un depósito (al abrirlo)
router.post('/sugerencias/:id/recalcular', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.recalcularVentaDeposito(req.params.id) ?? { ventaSugerida: null, liquidacion: null });
}));

// GET /api/cuentas-clientes/sugerencias/:id/plataforma — ventas en línea de Kore (Shopify/Stripe) de los días previos
router.get('/sugerencias/:id/plataforma', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.ventasPlataforma(req.params.id));
}));

// GET /api/cuentas-clientes/pendientes?nombre=&rfc= — cuentas por cobrar con saldo en Kore del cliente
router.get('/pendientes', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await service.pendientesCliente({ nombre: req.query.nombre, rfc: req.query.rfc || null, guardado: req.query.guardado === '1' }));
}));

// GET /api/cuentas-clientes/catalogo — cuántos clientes tiene el catálogo y cuándo se cargó
// GET /api/cuentas-clientes/posibles-proveedores?refrescar=1 — depósitos que cuadran con notas de crédito de
// proveedores (CFDI recibidos tipo E): reembolsos / bonificaciones, no cobros a clientes (2026-12-16).
router.get('/posibles-proveedores', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await require('./posibles-proveedores.service').posiblesProveedores({ refrescar: req.query.refrescar === '1' }));
}));

// GET /api/cuentas-clientes/estado-cuenta/faltantes?banco=&todos=1 — depósitos de los estados de cuenta
// subidos a Bancos › Conciliación real que NO están en Bancos, con quién pagó y cliente probable (2026-12-18).
// Antes de responder copia lo nuevo de las corridas (barato si no hay cambios).
router.get('/estado-cuenta/faltantes', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const sync = require('./estado-cuenta-real.sync');
  await sync.sincronizar();
  res.json(await sync.faltantes({ banco: req.query.banco || null, todos: req.query.todos === '1' }));
}));

// GET /api/cuentas-clientes/cfdi/:uuid — detalle de una nota de crédito o factura (ventana flotante, 2026-12-16).
router.get('/cfdi/:uuid', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  const d = await require('./posibles-proveedores.service').detalleCfdi(req.params.uuid);
  if (!d) return res.status(404).json({ message: 'CFDI no encontrado' });
  res.json(d);
}));

router.get('/catalogo', authenticate, permit(PERM), asyncHandler(async (_req, res) => {
  res.json(await catalogo.estado());
}));

// GET /api/cuentas-clientes/catalogo/clientes?q=&pagina= — buscador del catálogo
router.get('/catalogo/clientes', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await catalogo.buscar({ q: req.query.q, pagina: req.query.pagina, limite: req.query.limite }));
}));

// GET /api/cuentas-clientes/catalogo/ficha?kid=&rfc=&nombre= — información de un cliente
router.get('/catalogo/ficha', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await catalogo.fichaCliente({ kid: req.query.kid, rfc: req.query.rfc, nombre: req.query.nombre }));
}));

// GET /api/cuentas-clientes/catalogo/duplicados/resumen — cuántos posibles duplicados de cada tipo
router.get('/catalogo/duplicados/resumen', authenticate, permit(PERM), asyncHandler(async (_req, res) => {
  res.json(await catalogo.resumenDuplicados());
}));

// GET /api/cuentas-clientes/catalogo/duplicados/excel — todos los posibles duplicados en Excel
router.get('/catalogo/duplicados/excel', authenticate, permit(PERM), asyncHandler(async (_req, res) => {
  const { buffer, filename } = await catalogo.excelDuplicados();
  res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
  res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
  res.send(Buffer.from(buffer));
}));

// GET /api/cuentas-clientes/catalogo/duplicados?tipo=rfc|nombre|rfc_distinto|invalidos&q=&pagina=
router.get('/catalogo/duplicados', authenticate, permit(PERM), asyncHandler(async (req, res) => {
  res.json(await catalogo.duplicados({ tipo: req.query.tipo, q: req.query.q, pagina: req.query.pagina, limite: req.query.limite }));
}));

// POST /api/cuentas-clientes/catalogo (archivo) — reemplaza el catálogo con el Excel de clientes de Kore
router.post('/catalogo', authenticate, permit(PERM), upload.single('archivo'), asyncHandler(async (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'No se envió el Excel' });
  res.json(await catalogo.cargarExcel(req.file.buffer, { por: req.user?.nombre ?? null, archivo: req.file.originalname }));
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
