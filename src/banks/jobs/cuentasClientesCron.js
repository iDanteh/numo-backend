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

cron.schedule('40 2 * * *', async () => { await _correr('nocturno'); await _ventas('nocturno'); }, { timezone: 'America/Mexico_City' });

// Venta sugerida de los no identificados (consulta Kore por cliente): cada 2 h en horario de oficina.
async function _ventas(origen) {
  try {
    const r = await service.calcularVentasSugeridas();
    console.log(`[CronCuentasClientes] ventas sugeridas ${origen}: ${r.conVenta} de ${r.depositos} depósitos (${r.clientes} clientes, ${r.segundos}s)`);
  } catch (err) {
    console.error(`[CronCuentasClientes] Error en ventas sugeridas: ${err.message}`);
  }
}
cron.schedule('15 8-20/2 * * 1-6', () => _ventas('cada 2 h'), { timezone: 'America/Mexico_City' });

setTimeout(async () => {
  try {
    if (!(await OrdenanteCliente.estimatedDocumentCount())) await _correr('arranque');
    const VentaSugerida = require('../domains/cuentas-clientes/VentaSugerida.model');
    if (!(await VentaSugerida.estimatedDocumentCount())) await _ventas('arranque');
  } catch (err) {
    console.error(`[CronCuentasClientes] Error al revisar: ${err.message}`);
  }
}, 60 * 1000).unref?.();
