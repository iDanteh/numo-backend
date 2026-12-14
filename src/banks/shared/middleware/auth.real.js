'use strict';
// Re-exporta el middleware de autenticación/autorización compartido.
// 'authorize' se mantiene como alias de 'permit' para compatibilidad.
// permitAny (OR, addendum solicitud-cobro-numo-shopify) se re-exporta igual que permit/
// authenticate — un solo punto de verdad en shared/middleware/auth.js.
const { authenticate, permit, permitAny } = require('../../../shared/middleware/auth');

module.exports = { authenticate, authorize: permit, permit, permitAny };
