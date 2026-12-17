'use strict';

// Fichas de efectivo (2026-12-17, pedido del usuario: "¿al generarse la ficha no se puede
// optimizar?"). Generar la ficha tardaba ~110 s en CEDIS porque se pregunta a Kore, remisión
// por remisión, por los movimientos de las globales (BN / devoluciones) y en horario de oficina
// Kore contesta 429. De madrugada se calcula la ficha de AYER de cada sucursal que ha guardado
// fichas en los últimos 30 días: lo que se consulta queda en la memoria `kore_remisiones` y, ya
// consultado después del timbrado de la global, la ficha de la mañana no lo vuelve a pedir.
// No guarda ninguna ficha. Registrado como side-effect desde app.js (solo worker primario).
const cron = require('node-cron');

const _hoyMx = () => new Date(Date.now() - 6 * 3600000).toISOString().slice(0, 10);
const _ayerMx = () => new Date(new Date(`${_hoyMx()}T00:00:00Z`).getTime() - 86400000).toISOString().slice(0, 10);

async function precalcularFichasDeAyer({ dia = _ayerMx() } = {}) {
  const FichaEfectivo = require('../domains/reportes-por-facturar/FichaEfectivo.model');
  const { calcularFicha } = require('../domains/reportes-por-facturar/reportes-por-facturar.fichas');
  const desde = new Date(Date.now() - 30 * 86400000);
  const pares = await FichaEfectivo.aggregate([
    { $match: { createdAt: { $gte: desde } } },
    { $group: { _id: { rfc: '$rfc', centroCostoId: '$centroCostoId' }, sucursal: { $first: '$sucursal' } } },
  ]);
  const resultado = [];
  for (const { _id: { rfc, centroCostoId }, sucursal } of pares) {
    if (!rfc || centroCostoId == null) continue;
    const t = Date.now();
    try {
      const f = await calcularFicha({ rfc, centroCostoId, fechaInicio: dia, fechaFin: dia });
      resultado.push({ sucursal, segundos: Math.round((Date.now() - t) / 1000), incompleta: !!f.incompleta });
    } catch (err) {
      resultado.push({ sucursal, error: err.message });
    }
  }
  return { dia, sucursales: resultado };
}

cron.schedule('30 4 * * *', async () => {
  // Fuera de plazo (2026-12-17): de madrugada se avisan por correo las sucursales que se bloquearon.
  try {
    const n = await require('../domains/reportes-por-facturar/reportes-por-facturar.fichas-fuera-plazo').avisarBloqueosNuevos();
    if (n) console.log(`[CronFichasPrecalculo] Avisos de bloqueo (fuera de plazo): ${n}`);
  } catch (err) {
    console.error(`[CronFichasPrecalculo] Aviso de bloqueo: ${err.message}`);
  }
  try {
    const r = await precalcularFichasDeAyer();
    console.log(`[CronFichasPrecalculo] ${r.dia}: ${r.sucursales.map(s => `${s.sucursal} ${s.error ? `error (${s.error})` : `${s.segundos}s`}`).join(', ')}`);
  } catch (err) {
    console.error(`[CronFichasPrecalculo] Error: ${err.message}`);
  }
}, { timezone: 'America/Mexico_City' });

module.exports = { precalcularFichasDeAyer };
