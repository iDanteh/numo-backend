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

// Venta sugerida de los no identificados (consulta Kore por cliente): de noche, todos.
async function _ventas(origen, soloNuevos = false) {
  try {
    const r = await service.calcularVentasSugeridas({ soloNuevos });
    console.log(`[CronCuentasClientes] ventas sugeridas ${origen}: ${r.conVenta} de ${r.depositos} depósitos (${r.clientes} clientes, ${r.segundos}s)`);
  } catch (err) {
    console.error(`[CronCuentasClientes] Error en ventas sugeridas: ${err.message}`);
  }
}
// 2026-12-11 se dejó solo de noche; 2026-12-14 (pedido del usuario): de día, cada 2 h, se
// calculan SOLO los depósitos que aún no tienen venta sugerida (los que entraron después de
// la corrida nocturna) para que no haya que abrirlos. Pocas consultas a Kore: solo clientes
// de depósitos nuevos. El recálculo completo sigue siendo de noche; al abrir un depósito se
// recalcula ese al momento.
cron.schedule('10 8-20/2 * * 1-6', () => _ventas('de día (nuevos)', true), { timezone: 'America/Mexico_City' });

// Estados de cuenta de Bancos › Conciliación real (2026-12-18): cada 10 min se copia quién pagó cada
// depósito y los que faltan en Bancos (estado-cuenta-real.sync.js). Si cambió algo, se rearma el rastro
// (aprende las CLABEs de los ya ligados) y se calcula la venta sugerida de los depósitos que ahora tienen
// cliente probable (sin consultar a Kore los que ya tenían cálculo).
let _ultimoEstadoCuenta = Promise.resolve();
async function _estadoCuenta() {
  try {
    const r = await require('../domains/cuentas-clientes/estado-cuenta-real.sync').sincronizar();
    if (!r.cambios) return;
    console.log(`[CronCuentasClientes] conciliación real: ${r.aplicadas} corrida(s) copiada(s), ${r.quitadas} quitada(s), ${r.ordenantes} depósitos con quién pagó, ${r.faltantes} faltan en Bancos`);
    await _correr('tras conciliación real');
    await service.calcularTrasCarga('tras conciliación real');
  } catch (err) {
    console.error(`[CronCuentasClientes] Error al copiar la conciliación real: ${err.message}`);
  }
}
cron.schedule('*/10 * * * *', () => { _ultimoEstadoCuenta = _ultimoEstadoCuenta.then(_estadoCuenta); }, { timezone: 'America/Mexico_City' });

setTimeout(async () => {
  try {
    if (!(await OrdenanteCliente.estimatedDocumentCount())) await _correr('arranque');
    const VentaSugerida = require('../domains/cuentas-clientes/VentaSugerida.model');
    if (!(await VentaSugerida.estimatedDocumentCount())) await _ventas('arranque');
  } catch (err) {
    console.error(`[CronCuentasClientes] Error al revisar: ${err.message}`);
  }
}, 60 * 1000).unref?.();
