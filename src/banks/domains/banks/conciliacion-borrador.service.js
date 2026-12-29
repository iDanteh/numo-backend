'use strict';

// conciliacion-borrador.service.js — conciliacion-bancaria-persistencia-sin-estado-
// cuenta (sesión 2026-12-29, batch 2 del plan). Persiste snapshots DIARIOS de
// obtenerCruceSinEstadoCuenta() (proyección de solo lectura, EN VIVO, que nunca
// guarda nada por sí sola) en ConciliacionBorrador -- ver el comentario de cabecera
// de ese modelo para el "porqué" completo.

const ConciliacionBorrador = require('./ConciliacionBorrador.model');
const { obtenerCruceSinEstadoCuenta } = require('./conciliacion-real.service');
const { BadRequestError } = require('../../shared/errors/AppError');

// Ancla "hoy" al día calendario en México (mismo desplazamiento fijo de -6h que
// netpay-match.service.js#_diaMx -- no intenta modelar DST con precisión, mismo
// nivel de aproximación ya aceptado por ese helper existente) y lo fija a las
// 12:00:00.000 UTC de ese día -- MISMO criterio que BankMovement.fecha
// (estado-cuenta-pdf/bbva.estado-cuenta.js, `Date.UTC(anio, mes-1, dia, 12)`), para
// que `ConciliacionBorrador.dia` sea directamente comparable contra `fecha` sin
// conversiones.
function _hoyAncladoMexico(ahora = new Date()) {
  const instanteMx = new Date(ahora.getTime() - 6 * 60 * 60 * 1000);
  return new Date(Date.UTC(instanteMx.getUTCFullYear(), instanteMx.getUTCMonth(), instanteMx.getUTCDate(), 12));
}

/**
 * Toma (o reemplaza, si ya existe uno del mismo día) el snapshot de HOY de
 * "Conciliación Manual sin estado de cuenta" para un banco+mes -- UPSERT sobre
 * {banco,year,month,dia}, nunca insert ("como mucho un snapshot por día", decisión
 * explícita del usuario). Reusa la validación de banco/year/month de
 * obtenerCruceSinEstadoCuenta() (conciliacion-real.service.js) en vez de
 * reinventarla -- si banco/year/month son inválidos, esa llamada ya lanza
 * BadRequestError antes de tocar ConciliacionBorrador.
 *
 * @param {string} banco
 * @param {number|string} year
 * @param {number|string} month - 1-12
 * @param {{_id:?string, userId:?string, auth0Sub:?string, nombre:?string}} usuario
 * @param {'cron'|'manual'} origen
 * @param {string|null} [rolActual] - CRITICAL de riesgo (mismo patrón ya corregido
 *   2 veces en conciliacion-real.service.js: "solo banks:admin o
 *   banks:ocultar-roles:bypass ven candidatos ocultos-por-rol para otros roles"):
 *   se reenvía TAL CUAL a obtenerCruceSinEstadoCuenta() -- sin esto, el filtro de
 *   `ocultoRoles` queda desactivado por completo (esa función solo filtra si
 *   `rolActual` es truthy) y el snapshot persistiría conteos/líneas que incluyen
 *   movimientos ocultos-por-regla para el rol que lo disparó. El caller decide el
 *   valor: `null` para un snapshot de sistema que ve todo (cron), el rol real del
 *   usuario para un disparo manual (bank.routes.js).
 */
async function tomarSnapshotBorrador(banco, year, month, usuario, origen, rolActual = null) {
  const cruce = await obtenerCruceSinEstadoCuenta(banco, year, month, rolActual);

  // En esta vista SOLO existen 'registrado'/'diferencia' (ver comentario de
  // ConciliacionBorrador.model.js#resumen) -- cualquier otro valor (que hoy no
  // puede ocurrir) simplemente no se cuenta en el resumen, sin romper el
  // snapshot completo: `lineas` sigue guardando el detalle crudo tal cual.
  const resumen = { registrado: 0, diferencia: 0, total: cruce.lineas.length };
  for (const linea of cruce.lineas) {
    if (linea.resultado === 'registrado') resumen.registrado += 1;
    else if (linea.resultado === 'diferencia') resumen.diferencia += 1;
  }

  const dia = _hoyAncladoMexico();

  return ConciliacionBorrador.findOneAndUpdate(
    { banco: cruce.banco, year: cruce.year, month: cruce.month, dia },
    {
      $set: {
        origen,
        usuario: {
          userId: usuario?.userId ?? usuario?._id ?? usuario?.auth0Sub ?? null,
          nombre: usuario?.nombre ?? null,
        },
        resumen,
        lineas: cruce.lineas,
      },
    },
    { upsert: true, new: true },
  );
}

/**
 * Historial liviano de snapshots de un banco+mes -- SIN `lineas` a propósito (el
 * detalle línea por línea queda fuera de alcance por ahora, ver plan de sesión).
 * Mismo patrón de validación/coerción que listarCorridas() (conciliacion-real.service.js):
 * `year`/`month` llegan como string desde el querystring, y son Number en el
 * schema -- sin parseInt(), Mongo real (no in-memory) nunca matchea por tipo.
 *
 * @param {string} banco
 * @param {number|string} year
 * @param {number|string} month
 */
async function listarSnapshotsBorrador(banco, year, month) {
  if (!banco || !year || !month) {
    throw new BadRequestError('banco, year y month son requeridos');
  }
  return ConciliacionBorrador.find(
    { banco, year: parseInt(year, 10), month: parseInt(month, 10) },
    'dia origen usuario resumen',
  ).sort({ dia: 1 }).lean();
}

module.exports = {
  tomarSnapshotBorrador,
  listarSnapshotsBorrador,
  _hoyAncladoMexico,
};
