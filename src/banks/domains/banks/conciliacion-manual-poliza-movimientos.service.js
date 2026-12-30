'use strict';

// Conciliación Manual — "ver movimientos de la póliza" (2026-12-30, pedido explícito
// del usuario): vista de SOLO LECTURA que, dado el `polizaId` que ya devuelve el cruce
// de Fase C (poliza-busqueda-por-cxc.repository.js), lista las líneas reales de esa
// póliza (poliza_movimientos) y marca cuál de ellas es la que corresponde a la CxC que
// el usuario estaba viendo — mismo criterio de match que ya usa
// poliza-busqueda-por-cxc.repository.js: serieVentaTicket + '-' + folioVentaTicket,
// NUNCA `.serie` (bug real documentado ahí, .serie es la serie-folio de la FACTURA, no
// de la venta de origen).
//
// Deliberadamente separado de poliza.service.js (7000+ líneas, dominio completo de
// Pólizas con escritura/cancelación/export CONTPAQ) — esta función es de solo lectura,
// vive en el namespace de Bancos (igual que conciliacion-manual-poliza-ni.service.js)
// para poder exponerse con el mismo permiso que el resto de Conciliación Manual
// (BANKS_READ/BANKS_CONCILIACION_REAL) sin exigir `polizas:read`, permiso de otro
// módulo que un usuario de Conciliación Manual puede no tener.
//
// Usa repo.findByIdLight (no repo.findById): esta última hace además una consulta a
// Mongo por cada cfdi_uuid distinto de la póliza para enriquecer con satStatus/erpStatus
// (ver poliza.repository.js) -- dato que esta vista no necesita y que la haría más lenta
// sin ningún beneficio real.

const repo = require('../polizas/repositories/poliza.repository');
const { construirSerieFolio } = require('../polizas/poliza-busqueda-por-cxc.pure');
const { NotFoundError } = require('../../shared/errors/AppError');

/**
 * @param {number|string} polizaId
 * @param {{serie?: string|null, folioExterno?: string|null}} cxc - la CxC cuya línea se
 *   quiere resaltar dentro de la póliza; si no matchea ninguna (o no se pasa), ninguna
 *   línea sale marcada -- nunca se asume la primera.
 */
async function getMovimientosPorPoliza(polizaId, cxc = {}) {
  const poliza = await repo.findByIdLight(polizaId);
  if (!poliza) throw new NotFoundError('Póliza');

  const serieFolioBuscado = construirSerieFolio(cxc);

  const movimientos = poliza.movimientos
    .slice()
    .sort((a, b) => a.orden - b.orden)
    .map((m) => {
      const serieFolioLinea = [m.serieVentaTicket, m.folioVentaTicket].filter(Boolean).join('-') || null;
      return {
        id: m.id,
        orden: m.orden,
        cuenta: m.cuenta ? { codigo: m.cuenta.codigo, nombre: m.cuenta.nombre } : null,
        concepto: m.concepto,
        debe: Number(m.debe),
        haber: Number(m.haber),
        centroCosto: m.centroCostoObj
          ? { clave: m.centroCostoObj.clave, sucursal: m.centroCostoObj.sucursal }
          : (m.centroCosto ?? null),
        serieVentaTicket: m.serieVentaTicket,
        folioVentaTicket: m.folioVentaTicket,
        facturaUuid: m.facturaUuid,
        // null cuando no hay nada que buscar (CxC sin serie/folioExterno) -- distinto
        // de "se buscó y no matcheó ninguna línea", que también da `false` en cada fila
        // pero sí tuvo una clave real contra la que comparar.
        esLaLineaBuscada: serieFolioBuscado != null && serieFolioLinea === serieFolioBuscado,
      };
    });

  return {
    polizaId: poliza.id,
    polizaNumero: poliza.numero,
    tipo: poliza.tipo,
    fecha: poliza.fecha,
    estado: poliza.estado,
    movimientos,
  };
}

module.exports = { getMovimientosPorPoliza };
