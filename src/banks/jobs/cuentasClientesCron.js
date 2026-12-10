'use strict';

// Reportes › Cuentas y clientes (2026-12-10): el rastro cuenta → cliente se
// vuelve a armar cada noche con los depósitos ligados del día (upsert, nunca
// borra). Si la colección está vacía (primer arranque) se arma un minuto después
// de levantar. Registrado como side-effect desde app.js (solo worker primario).
const cron = require('node-cron');
const service = require('../domains/cuentas-clientes/cuentas-clientes.service');
const OrdenanteCliente = require('../domains/cuentas-clientes/OrdenanteCliente.model');

async function _correr(origen) {
  try {
    const r = await service.reconstruir();
    console.log(`[CronCuentasClientes] ${origen}: ${r.relaciones} relaciones de ${r.huellas} cuentas (${r.segundos}s)`);
  } catch (err) {
    console.error(`[CronCuentasClientes] Error: ${err.message}`);
  }
}

cron.schedule('40 2 * * *', () => _correr('nocturno'), { timezone: 'America/Mexico_City' });

setTimeout(async () => {
  try {
    if (!(await OrdenanteCliente.estimatedDocumentCount())) await _correr('arranque');
  } catch (err) {
    console.error(`[CronCuentasClientes] Error al revisar: ${err.message}`);
  }
}, 60 * 1000).unref?.();
