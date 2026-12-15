'use strict';

// numo-collection-request.routes.js — solicitud-cobro-numo-shopify (PR2, Phase 3.2). Expone
// los 8 endpoints de design.md "Routes" bajo /api/numo-collection-requests (montaje en
// app.js). Todas las rutas requieren sesión Numo (authenticate) — a diferencia de
// collection-request.routes.js, acá NUNCA entra Kore (ni API key): spec.md "Purpose" — "Lets
// an authenticated Numo session user register a Shopify Payments sale ... independent of
// Kore".

const express = require('express');
const multer = require('multer');
const { authenticate, permit, permitAny } = require('../../shared/middleware/auth.real');
const { asyncHandler } = require('../../shared/middleware/error-handler');
const { PERMISSIONS } = require('../../../shared/config/rbac');
const rbacStore = require('../../../shared/services/rbac-store');
const { BadRequestError, NotFoundError } = require('../../shared/errors/AppError');
const service = require('./numo-collection-request.service');
const NumoCollectionRequest = require('./NumoCollectionRequest.model');
const { evaluarPendientes } = require('../../jobs/numoShopifyMatchCron');

const router = express.Router();

// El comprobante de la venta se sube a Google Drive (drive-comprobantes.service.js, reusado
// de Solicitudes de Cobro) — nunca a Mongo. Un solo archivo por solicitud (spec.md "exactly
// one receipt photo"), a diferencia de collection-request.routes.js que acepta varios.
const upload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 15 * 1024 * 1024 },
  fileFilter(_req, file, cb) {
    const allowed = ['image/jpeg', 'image/jpg', 'image/png', 'image/webp', 'image/gif', 'application/pdf'];
    if (allowed.includes(file.mimetype)) return cb(null, true);
    // RESIL-002 (ronda de corrección post-review): un Error plano acá caía al branch
    // genérico de error-handler.js (solo reconoce err.name === 'MulterError') -> HTTP 500 +
    // mensaje enmascarado en producción. BadRequestError (ya usada en el resto de este
    // archivo/servicio) lo convierte en un 400 real con el mensaje real.
    cb(new BadRequestError(`Tipo no soportado: ${file.mimetype}. Usa JPG, JPEG, PNG, WEBP o PDF.`));
  },
});

// permitAny: varias rutas de este router deben aceptar CUALQUIERA de los 2 permisos del
// feature (design.md "RBAC": collections:shopify:write propio O collections:shopify:confirm
// todo) — permit() (auth.js) solo exige TODOS los permisos listados (AND). Extraído
// (addendum solicitud-cobro-numo-shopify, 2026-12-11) de un helper que vivía local acá mismo
// a shared/middleware/auth.js, re-exportado vía auth.real — GET /erp/cuenta-por-serie-folio
// ahora lo usa también, mismo mecanismo que _resolverAccesoSolicitud en
// collection-request.routes.js.

// El body llega multipart/form-data — "cxcs" viaja como JSON stringificado (mismo patrón que
// collection-request.routes.js#POST / con "cxcs"/"formasPago").
function _parseCxcs(raw) {
  if (Array.isArray(raw)) return raw;
  if (typeof raw !== 'string' || !raw.trim()) {
    throw new BadRequestError('Se requiere el campo "cxcs" (arreglo JSON de CxC)');
  }
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch (_err) {
    throw new BadRequestError('El campo "cxcs" debe ser un arreglo JSON válido');
  }
  if (!Array.isArray(parsed)) throw new BadRequestError('El campo "cxcs" debe ser un arreglo JSON válido');
  return parsed;
}

// POST / — spec.md "Creation": requiere collections:shopify:write.
router.post('/',
  authenticate,
  permit(PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE),
  upload.single('comprobante'),
  asyncHandler(async (req, res) => {
    const input = {
      cxcs: _parseCxcs(req.body.cxcs),
      fechaVenta: req.body.fechaVenta,
      comprobante: req.file
        ? { buffer: req.file.buffer, mimetype: req.file.mimetype, originalName: req.file.originalname }
        : undefined,
    };
    res.status(201).json(await service.create(input, req.user));
  }),
);

// GET / — bandeja completa. design.md "RBAC": collections:shopify:confirm ("view ALL
// requests") — un usuario con solo collections:shopify:write NUNCA entra por acá, su única
// vía a su propia bandeja es /mias.
router.get('/', authenticate, permit(PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM), asyncHandler(async (req, res) => {
  res.json(await service.list(req.query));
}));

// GET /mias — solicitudes del usuario autenticado. Debe ir antes de cualquier ruta con :id.
router.get('/mias',
  authenticate,
  permitAny(PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM),
  asyncHandler(async (req, res) => {
    res.json(await service.listMine(req.user._id));
  }),
);

// GET /stats — conteos por status, para las tarjetas de la bandeja. Debe ir antes de :id.
router.get('/stats',
  authenticate,
  permitAny(PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM),
  asyncHandler(async (req, res) => {
    res.json(await service.stats());
  }),
);

// POST /:id/buscar — botón "Buscar ahora" (design.md "Cron frequency": "Also a ... manual
// 'Buscar ahora' button"). Reusa evaluarPendientes() del cron (numoShopifyMatchCron.js)
// acotado a esta sola solicitud vía soloIds — MISMA lógica de matching exacta que la corrida
// batch, sin duplicar código; ignora el throttle de ventana expirada (acción humana puntual).
//
// RISK-001 (ronda de corrección post-review, hallazgo determinístico): permitAny(write,
// confirm) por sí solo NO acota a las solicitudes propias — un actor con SOLO
// collections:shopify:write podía leer/accionar sobre CUALQUIER solicitud ajena. Mismo
// criterio de ownership que cancel() (service.assertPuedeAccederSolicitud, ver service.js):
// un actor con collections:shopify:confirm sigue pudiendo actuar sobre cualquiera
// (intencional, spec.md).
router.post('/:id/buscar',
  authenticate,
  permitAny(PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM),
  asyncHandler(async (req, res) => {
    const puedeConfirmar = await rbacStore.hasPermission(
      req.user.role, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM, req.user.extraPermissions,
    );
    await service.assertPuedeAccederSolicitud(req.params.id, req.user, puedeConfirmar);
    await evaluarPendientes({ soloIds: [req.params.id] });
    const actualizada = await NumoCollectionRequest.findById(req.params.id);
    if (!actualizada) throw new NotFoundError('Solicitud de cobro Numo-Shopify');
    res.json(actualizada);
  }),
);

// PATCH /:id/cxcs — agrega CxC(s) nuevas a una solicitud existente ("faltó añadir una
// tercera"). Body JSON normal (no multipart, no hay archivo nuevo que subir). Mismo esquema de
// ownership que POST /:id/buscar: permitAny(write, confirm) + assertPuedeAccederSolicitud
// resuelto con puedeConfirmar ANTES de delegar en el service.
router.patch('/:id/cxcs',
  authenticate,
  permitAny(PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM),
  asyncHandler(async (req, res) => {
    const puedeConfirmar = await rbacStore.hasPermission(
      req.user.role, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM, req.user.extraPermissions,
    );
    await service.assertPuedeAccederSolicitud(req.params.id, req.user, puedeConfirmar);
    res.json(await service.agregarCxcs(req.params.id, req.body.cxcs, req.user));
  }),
);

// POST /:id/confirmar — spec.md "Manual confirmation only": SIEMPRE collections:shopify:confirm,
// sin excepción (ni con 1 solo candidato).
router.post('/:id/confirmar',
  authenticate,
  permit(PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM),
  asyncHandler(async (req, res) => {
    res.json(await service.confirm(req.params.id, req.body.movementId, req.user));
  }),
);

// POST /:id/cancelar — ownership (propia vs. cualquiera) se resuelve DENTRO del service
// (puedeCancelarCualquiera), ver spec.md "Creator cancels own pending request".
router.post('/:id/cancelar',
  authenticate,
  permitAny(PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM),
  asyncHandler(async (req, res) => {
    const puedeCancelarCualquiera = await rbacStore.hasPermission(
      req.user.role, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM, req.user.extraPermissions,
    );
    res.json(await service.cancel(req.params.id, req.user, { puedeCancelarCualquiera }));
  }),
);

// PATCH /:id/revision-manual — spec.md "Store role can set but not clear the flag": prender
// libre, apagar (activo:false) requiere collections:shopify:confirm — resuelto DENTRO del
// service (puedeConfirmar).
router.patch('/:id/revision-manual',
  authenticate,
  permitAny(PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM),
  asyncHandler(async (req, res) => {
    const puedeConfirmar = await rbacStore.hasPermission(
      req.user.role, PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM, req.user.extraPermissions,
    );
    res.json(await service.setRevisionManual(req.params.id, req.body, req.user, { puedeConfirmar }));
  }),
);

module.exports = router;
