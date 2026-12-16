'use strict';

// poliza-busqueda-por-cxc.repository.js — I/O del cruce simplificado por
// Serie-Folio (2026-12-16, reemplaza para este caso de uso el cruce por
// cfdi_uuid/factura_uuid de poliza-auditoria.*, que resultó inviable de
// resolver limpiamente por factura global + duplicados reales). Dado el
// Serie-Folio de una CxC, busca en qué póliza (no cancelada) está
// contabilizada y su folio de CONTPAQ. Alcance explícito: solo movimientos
// que tienen cfdi_uuid (confirmado con el usuario -- "los movimientos que sí
// cuentan con un UUID y la CxC").
//
// El Serie-Folio se matchea contra poliza_movimientos.serie_venta_ticket +
// '-' + .folio_venta_ticket -- NO contra .serie (bug real encontrado el
// 2026-12-16, ver comentario en _buscarPorSeries: .serie guarda el serie+folio
// de la FACTURA, no de la venta de origen).

const { QueryTypes } = require('sequelize');
const { sequelize }  = require('../../../config/database.postgres');
const { construirSerieFolio, elegirFolioContpaq } = require('./poliza-busqueda-por-cxc.pure');

// Mismo cap que poliza.repository.js / poliza-auditoria.repository.js.
const MAX_SERIES_POR_TANDA = 400;
const ESTADO_EXCLUIDO = 'cancelada';

async function _buscarPorSeries(series) {
  // DISTINCT: una misma CxC puede generar varias LINEAS de poliza_movimientos
  // dentro de la misma poliza (debe/haber, desglose de IVA, etc.) -- sin esto,
  // la misma poliza sale repetida tantas veces como lineas tenga (bug real
  // encontrado en smoke test contra numo_fase_b_test: poliza 348 salia 3 veces).
  //
  // pm.serie NO es el Serie-Folio de la venta de origen -- bug real encontrado el
  // 2026-12-16 contra la copia local de producción: para un CxC real "A0-260905175"
  // (con cfdi_uuid X), pm.serie guardaba "A0-260918464" (serie+folio de la FACTURA,
  // no de la venta). De 506,349 filas con ambas columnas de ticket pobladas, pm.serie
  // solo coincidía con serie_venta_ticket+folio_venta_ticket en 374 -- la columna
  // pm.serie es, en la práctica, inútil para este cruce. La clave correcta es
  // serie_venta_ticket + '-' + folio_venta_ticket (con `||`, no CONCAT(): CONCAT()
  // trata NULL como '', lo que produciría falsos matches tipo "A0-" cuando falta
  // uno de los dos valores).
  return sequelize.query(
    `SELECT DISTINCT (pm.serie_venta_ticket || '-' || pm.folio_venta_ticket) AS "serieFolio",
            p.id AS "polizaId", p.numero AS "polizaNumero",
            p.contpaq_folio_contado AS "contpaqFolioContado", p.contpaq_folio_credito AS "contpaqFolioCredito"
     FROM poliza_movimientos pm
     JOIN polizas p ON p.id = pm.poliza_id
     WHERE (pm.serie_venta_ticket || '-' || pm.folio_venta_ticket) IN (:series)
       AND pm.cfdi_uuid IS NOT NULL
       AND p.estado <> :estadoExcluido`,
    { replacements: { series, estadoExcluido: ESTADO_EXCLUIDO }, type: QueryTypes.SELECT },
  );
}

/**
 * Busca en qué póliza(s) está contabilizada cada CxC, por Serie-Folio.
 * No resuelve ambigüedad: si una Serie-Folio matchea más de una póliza no
 * cancelada, se devuelven todas tal cual (decisión explícita del usuario de
 * no complicar esto por ahora).
 *
 * @param {{serie?: string|null, folioExterno?: string|null}[]} cxcs
 * @returns {Promise<Map<string, {polizaId: number, polizaNumero: number, folioContpaq: {folio: number, tipo: 'contado'|'credito'}|null}[]>>}
 *   Map keyada por el Serie-Folio de ENTRADA (tal cual se construyó), con un
 *   array vacío si no se encontró póliza.
 */
async function buscarPolizaPorCxcs(cxcs) {
  const serieFolioPorCxc = cxcs.map((cxc) => construirSerieFolio(cxc));
  const seriesUnicas = [...new Set(serieFolioPorCxc.filter(Boolean))];

  const filas = [];
  for (let i = 0; i < seriesUnicas.length; i += MAX_SERIES_POR_TANDA) {
    const tanda = seriesUnicas.slice(i, i + MAX_SERIES_POR_TANDA);
    filas.push(...await _buscarPorSeries(tanda));
  }

  const porSerieFolio = new Map();
  for (const fila of filas) {
    if (!porSerieFolio.has(fila.serieFolio)) porSerieFolio.set(fila.serieFolio, []);
    porSerieFolio.get(fila.serieFolio).push({
      polizaId: fila.polizaId,
      polizaNumero: fila.polizaNumero,
      folioContpaq: elegirFolioContpaq({
        contpaqFolioContado: fila.contpaqFolioContado,
        contpaqFolioCredito: fila.contpaqFolioCredito,
      }),
    });
  }

  const resultado = new Map();
  for (const serieFolio of serieFolioPorCxc) {
    resultado.set(serieFolio, serieFolio ? (porSerieFolio.get(serieFolio) ?? []) : []);
  }
  return resultado;
}

module.exports = { buscarPolizaPorCxcs };
