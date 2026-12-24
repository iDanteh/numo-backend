'use strict';

const ExcelJS = require('exceljs');
const repo = require('./repositories/poliza.repository');
// Bitácora del monitor de pólizas (solo admin) — `registrar` nunca lanza.
const audit = require('./poliza-audit.service');
const { NotFoundError, BadRequestError: ValidationError, ForbiddenError } = require('../../shared/errors/AppError');
const { AccountPlan, CfdiMappingRule, PolizaMovimiento, Poliza, CentroCosto, Terminal } = require('../../../shared/models/postgres');
const { Op, QueryTypes } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');
const BankMovement = require('../banks/BankMovement.model');
const CFDI = require('../../../visor/models/CFDI');
const { esConceptoMarcadorAjuste } = require('../cfdi-mapping/cfdi-mapping.service');
const { agregarHojaMostrador } = require('../cfdi-mapping/mostrador-hoja');
// Pólizas Traspasos C.P. (2026-08-25) — reusa el motor de detección/relación 1-1 de
// traspasos entre cuentas propias. El require va en ESTE sentido (poliza.service.js →
// traspasos-internos.service.js) y nunca al revés, a propósito: evita un require
// circular (traspasos-internos.service.js no conoce ni necesita conocer poliza.service.js).
const traspasosInternosService = require('../banks/traspasos-internos.service');
const compensacionesInteresesService = require('../banks/compensaciones-intereses.service');
const { ejecutarBulkConTransaccion } = require('../banks/bank-autorizaciones.service');
const { obtenerDesglosesSalidasCajaPorAlmacen } = require('../erp/erp-sync.service');
const { consultarTransaccionesNetpay } = require('../erp/netpay-transacciones.service');
const NetpayReporte = require('../erp/NetpayReporte.model');

// Categorías de bank_movements que representan una transferencia electrónica
// real. Incluye "DEPOSITO" (2026-08-31, confirmado con el usuario, caso real
// GAS MILENIUM SA DE CV, ticket M0-260801312, Factura Global 06A72D7F):
// categoria del banco "DEPOSITO EN EFECTIVO" (dinero depositado directo en
// sucursal bancaria, no en la caja de la tienda) — el propio ERP (Kore) ya
// trae esta misma línea clasificada como `formaPagoDescripcion:"TRANSFERENCIA"`
// con su propio número de autorización real ("Aut"), así que para efectos
// contables SÍ cuenta como transferencia identificada, aunque el banco la
// etiquete genéricamente como "depósito" en vez de "SPEI"/"TRASPASO".
const CATEGORIAS_TRANSFERENCIA_BANCO = ['SPEI', 'TRASPASO', 'DEPOSITO'];

// `BankMovement.banco` (enum de conciliación) → código de cuenta bancaria
// real del catálogo — confirmado con el usuario 2026-08-04. BBVA usa la
// cuenta general (0109031014) para depósitos/transferencias de clientes; las
// otras 3 variantes BBVA (Nómina, Tarjeta Versátil, Tarjeta Periférica) son
// para otros flujos, no para cobros de venta. Bancos sin cuenta dedicada en
// el catálogo (HSBC, Inbursa, BanBajío, Afirme, Intercam, Nu, Spin, Hey
// Banco, Albo) quedan fuera del mapa a propósito — sin entrada, se usa la
// cuenta genérica ("Bancos por identificar") que ya traía la línea.
const BANCO_A_CODIGO_CUENTA = {
  'Banamex':    '1102012001',
  'BBVA':       '1102011001',
  'Santander':  '1102013001',
  'Banorte':    '1102014001',
  'Scotiabank': '1102015001',
  'Azteca':     '1102016001',
};

// Cuentas fijas de la plantilla de comisión NetPay (ver `construirNetpayInfo`/
// `_lineasNetpay` más abajo) — confirmadas con el usuario 2026-09-14. El
// depósito neto (línea 1 de la plantilla) usa `cuentaDepositosReal`
// (1102011001), la misma cuenta que ya usa todo el consolidado de Tarjeta —
// no una cuenta nueva por terminal.
const CUENTA_NETPAY_GASTO_COMISION      = '5201030001'; // Gasto de comisión bancaria
const CUENTA_NETPAY_IVA_POR_ACREDITAR   = '1108010001'; // IVA por acreditar de la factura de comisión
const CUENTA_NETPAY_PROVEEDOR           = '2102010001'; // Proveedor (NetPay SAPI de CV) — se reconoce y liquida en el mismo asiento
const CUENTA_NETPAY_IVA_ACREDITABLE     = '1107010001'; // IVA ya acreditado/pagado (contrapartida de la línea de arriba)
const CUENTA_NETPAY_AMEX                = '1101010001'; // Renglón "NETPAY AE" (ventas AMEX, sin comisión) — 2026-09-29

/**
 * Cruza los CFDIs de la póliza contra sus movimientos bancarios reales
 * (bank_movements.erpLinks.folioFiscal) para saber, con el dato real del
 * banco, si el cobro fue transferencia o no — más confiable que el
 * `formaPago` que el CFDI declara, que a veces no coincide con lo que
 * realmente pasó en el banco (ej. CFDI dice "03-Transferencia" pero el banco
 * registró un depósito en efectivo).
 *
 * Antes cruzaba por `uuidXML` (campo legado, solo 13% de cobertura en
 * bank_movements). Se cambió a `erpLinks.folioFiscal` — el mismo campo que ya
 * usan los reportes de Pagos Asociados / Depósitos Ingresos, con ~59% de
 * cobertura. erpLinks.folioFiscal tiene case inconsistente en los datos
 * (confirmado al corregir el mismo problema en report.controller.js) — se
 * busca con regex case-insensitive, no igualdad exacta.
 *
 * También trae la referencia bancaria real (numeroAutorizacion o, si no hay,
 * referenciaNumerica) — usada como "serie" de las líneas de cargo por
 * Transferencia (siempre desglosadas) y de Tarjeta cuando SÍ tienen un
 * depósito ligado en Bancos (ver `consolidarCargos`) — confirmado con el
 * usuario. No filtra por `categoria` (puede venir null en movimientos de
 * tarjeta ligados): lo que importa aquí es si HAY un depósito ligado, no de
 * qué categoría es.
 *
 * Fallback por serie+folioExterno (2026-08-07): `erpLinks.folioFiscal` solo
 * cubre ~59% de los movimientos (ver arriba) — el resto tiene
 * `folioFiscal: null` aunque SÍ traiga `erpLinks.serie`/`erpLinks.folioExterno`
 * correctos (caso real confirmado: transferencia BBVA folio Numo "034135",
 * $7,193.06, ligada a B0-260702455 vía serie+folioExterno pero con
 * folioFiscal null — nunca aparecía en la póliza). Mismo criterio que ya usa
 * `bancoPorVenta` en cobros-sucursal-puente.service.js para el caso cruzado.
 *
 * Segundo fallback vía ERP (2026-08-07): el `erpLinks.serie`+`folioExterno`
 * de BankMovement es el folioVENTA (referencia interna del ticket en cajas),
 * NO el folioFACTURA del CFDI — pueden ser números completamente distintos
 * (facturación diferida: el ticket se cobró un día, la factura se emitió
 * después con su propio folio). El primer fallback (arriba, comparar
 * directo contra `m.serie` del CFDI) solo cubre el caso en que ambos
 * folios coinciden. Para el resto, se consulta `/desgloses-cobro/almacen`
 * con el folioVenta (eso SÍ lo acepta el endpoint) para obtener el
 * `folioFactura` real y healthcheck contra nuestros CFDIs conocidos — casos
 * reales confirmados: transferencias BBVA folio Numo "034135" ($7,193.06,
 * folioVenta 260702455 → folioFactura 260701106) y "034315" ($5,462.21,
 * folioVenta 260702612 → folioFactura 260701171).
 *
 * Desambiguación por fecha (2026-09-15, caso real CEDIS 12-sep, ticket
 * A0-260704683): el fallback por `serie+folioExterno` matchea por TICKET, y
 * una venta PPD pagada en varias parcialidades de Transferencia puede tener
 * 2+ `BankMovement` distintos ligados al mismo ticket en fechas muy
 * distintas (ahí, $500 el 31-ago y $500 el 3-sep, para un ticket cuyo cierre
 * real fue hasta el 12-sep). Antes se quedaba con el PRIMERO que Mongo
 * regresara (sin orden garantizado) y ya nunca lo soltaba — podía pegar el
 * depósito de OTRO día/abono al día que se está exportando. Con
 * `fechaReferencia` (la fecha de la póliza) disponible, se prefiere el
 * candidato cuya `BankMovement.fecha` quede más cerca de esa fecha. Sin
 * `fechaReferencia` (callers que no la pasan), se conserva el criterio
 * anterior — sin regresión.
 *
 * @param {{cfdiUuid: string, serie: string}[]} movimientos
 * @param {string} rfc
 * @param {Date|string|null} [fechaReferencia] - Fecha de la póliza que se está
 *   generando/exportando — usada para elegir, entre varios depósitos reales
 *   ligados al mismo ticket, el más cercano a ese día.
 * @returns {Promise<Map<string, {esTransferencia: boolean, referencia: string|null, cuentaBanco: {id:number,codigo:string,nombre:string}|null}>>}
 *   uuid (mayúsculas) → info bancaria. `cuentaBanco`: cuenta real del banco
 *   donde cayó el depósito (ver `BANCO_A_CODIGO_CUENTA`) — null cuando el
 *   banco no tiene cuenta dedicada en el catálogo, o no se pudo determinar.
 */
async function construirVerdadBancaria(movimientos, rfc, fechaReferencia = null, { fallbackSoloSinFolioFiscal = false } = {}) {
  const mapa = new Map();
  const fechaRefMs = fechaReferencia ? new Date(fechaReferencia).getTime() : null;
  const uuidsUnicos = [...new Set(movimientos.map(m => m.cfdiUuid).filter(Boolean).map(u => u.toUpperCase()))];
  if (uuidsUnicos.length === 0) return mapa;

  const uuidsSet = new Set(uuidsUnicos);

  // serie-folio propio del CFDI (ej. "B0-260702455") → uuid — para el
  // fallback por erpLinks.serie+folioExterno cuando folioFiscal viene null.
  const uuidPorSerieFolio = new Map();
  const paresSerieFolio = [];
  for (const m of movimientos) {
    if (!m.cfdiUuid || !m.serie) continue;
    const match = /^(.+)-(\d+)$/.exec(m.serie);
    if (!match) continue;
    const [, serie, folio] = match;
    const key = `${serie}|${folio}`;
    if (!uuidPorSerieFolio.has(key)) {
      uuidPorSerieFolio.set(key, m.cfdiUuid.toUpperCase());
      paresSerieFolio.push({ serie, folio });
    }
  }

  // Batching de las condiciones serie+folioExterno (una póliza grande puede
  // tener cientos) — mismo LOTE que `bancoPorVenta`, para no armar un $or
  // gigantesco en un solo query.
  const LOTE = 150;
  const movs = [];
  const condicionFolioFiscal = { 'erpLinks.folioFiscal': { $in: uuidsUnicos.map(u => new RegExp(`^${u}$`, 'i')) } };
  movs.push(...await BankMovement.find(
    condicionFolioFiscal,
    { erpLinks: 1, categoria: 1, folio: 1, banco: 1, numeroAutorizacion: 1, deposito: 1, fecha: 1 },
  ).lean());
  for (let i = 0; i < paresSerieFolio.length; i += LOTE) {
    const lote = paresSerieFolio.slice(i, i + LOTE);
    movs.push(...await BankMovement.find(
      { $or: lote.map(p => ({ 'erpLinks.serie': p.serie, 'erpLinks.folioExterno': p.folio })) },
      { erpLinks: 1, categoria: 1, folio: 1, banco: 1, numeroAutorizacion: 1, deposito: 1, fecha: 1 },
    ).lean());
  }

  // Cuentas reales de banco (ver BANCO_A_CODIGO_CUENTA) — un solo query para
  // las 6, reutilizado por todos los movimientos de esta llamada.
  const codigosBanco = Object.values(BANCO_A_CODIGO_CUENTA);
  const cuentasBancoRows = await AccountPlan.findAll({
    where:      { codigo: { [Op.in]: codigosBanco } },
    attributes: ['id', 'codigo', 'nombre'],
    raw:        true,
  });
  const cuentaPorCodigo = new Map(cuentasBancoRows.map(r => [r.codigo, { id: r.id, codigo: r.codigo, nombre: r.nombre }]));

  // Todos los depósitos ligados a cada uuid (no solo el elegido) — Cobranza los
  // reparte por monto cuando una misma factura se pagó con 2+ transferencias
  // (ver `_depositoPorMonto` en anotarCargosPorFacturaSinAgrupar).
  const todosPorUuid = new Map();

  for (const m of movs) {
    const cat = (m.categoria || '').toUpperCase();
    const esTransferencia = CATEGORIAS_TRANSFERENCIA_BANCO.some(c => cat.includes(c));
    // Folio propio de Numo (ej. "034186") — NO `numeroAutorizacion`/
    // `referenciaNumerica` (esos son del banco, no coinciden con la
    // referencia esperada en columna C, mismo criterio ya aplicado en
    // `bancoPorVenta` de cobros-sucursal-puente.service.js — confirmado con
    // el usuario 2026-08-04 que esta función, al resolver por `folioFiscal`,
    // seguía devolviendo el número de autorización del banco y pisaba el
    // folio correcto que ya había resuelto la puente para cobros cruzados).
    const referencia = m.folio || null;
    // La mayoría de los movimientos ligados NO traen `categoria` (viene null)
    // — confirmado contra datos reales: ~18,000 de ~18,650 movimientos con
    // erpLinks no tienen categoria. Sin esto, `esTransferencia` (abajo)
    // siempre da `false` para ellos, y el caller (consolidarCargos) lo
    // tomaba como "confirmado que NO es transferencia", perdiendo el
    // subcódigo 21 en transferencias reales solo por falta de categoría.
    const categoriaConocida = m.categoria != null;
    // Cuenta real del banco al que llegó el depósito — null si el banco no
    // tiene cuenta dedicada en el catálogo (queda en la genérica que ya
    // traía la línea, ver armarBloqueContado) — confirmado con el usuario
    // 2026-08-04.
    const codigoCuentaBanco = BANCO_A_CODIGO_CUENTA[m.banco];
    const cuentaBanco = codigoCuentaBanco ? (cuentaPorCodigo.get(codigoCuentaBanco) ?? null) : null;
    // Número de autorización REAL de la tarjeta (del banco, ej. terminal
    // punto de venta) — a diferencia de `referencia` (folio propio de Numo,
    // usado para Transferencia/Cheque porque ahí representa el depósito
    // bancario), este es un concepto distinto: identifica el lote/swipe de
    // la TARJETA, para agrupar ventas que comparten la misma autorización
    // (confirmado con el usuario 2026-08-07).
    const numeroAutorizacion = m.numeroAutorizacion || null;
    // Monto REAL depositado en el banco para este movimiento (2026-08-26,
    // confirmado con el usuario) — usado SOLO para Transferencia (ver
    // `consolidarCargos`) en vez de la suma de cobros de caja/ERP atribuidos
    // a esa referencia, que puede no coincidir exacto con lo que el banco
    // realmente recibió. Se acepta que el asiento exportado quede
    // desbalanceado contra el Abono/IVA en ese caso (mismo criterio que
    // otros "ruido" de reclasificación ya tolerados en el export).
    const montoBancoReal = typeof m.deposito === 'number' ? m.deposito : null;
    // Distancia (en días) entre el depósito real y el día de la póliza que se
    // está generando — ver docstring de la función. `null` cuando no hay
    // `fechaReferencia` (comportamiento previo) o el movimiento no trae fecha.
    const distanciaDias = (fechaRefMs != null && m.fecha)
      ? Math.abs(new Date(m.fecha).getTime() - fechaRefMs) / 86400000
      : null;

    for (const link of (m.erpLinks ?? [])) {
      const folioFiscalUpper = (link.folioFiscal || '').toUpperCase();
      // Resuelve el uuid por folioFiscal si es válido; si no (null o no es
      // uno de los que buscamos), cae al fallback por serie+folioExterno —
      // ver docstring de la función.
      // Cobranza (`fallbackSoloSinFolioFiscal`): la serie del renglón es el
      // folio de la FACTURA y folioExterno es el folio interno de la cuenta en
      // Kore — misma serie, contadores distintos, así que un folioFiscal de
      // OTRA factura nunca entra al fallback (2026-10-27, Cobranza 1426 del
      // 26-oct: la factura A0-260900821 de BERLI JEANETH DESALES tomaba el
      // depósito Azteca 047168 de la cuenta A0-260900821 de JESUS JAIME CRUZ
      // MIJANGOS). Ingreso conserva el fallback tal cual.
      const usarFallback = !(fallbackSoloSinFolioFiscal && folioFiscalUpper);
      const uuidResuelto = uuidsSet.has(folioFiscalUpper)
        ? folioFiscalUpper
        : (usarFallback && link.serie && link.folioExterno ? uuidPorSerieFolio.get(`${link.serie}|${link.folioExterno}`) : null);
      if (!uuidResuelto) continue;
      // Kore registró este cobro como "DEPOSITO EN EFECTIVO" en este mismo
      // depósito: efectivo que el cliente depositó directo al banco (ver
      // `anotarCargosPorFacturaSinAgrupar`). Solo por folioFiscal, nunca por
      // serie-folio (el folio del Pago puede coincidir con otra factura).
      const esDepositoEfectivoKore = uuidsSet.has(folioFiscalUpper) && (link.desglosePorFormaPago ?? [])
        .some(d => /DEPOSITO.*EFECTIVO/.test(String(d.formaPagoDescripcion ?? '').normalize('NFD').replace(/[̀-ͯ]/g, '').toUpperCase()));
      const candidato = {
        esTransferencia, referencia, categoriaConocida, cuentaBanco, numeroAutorizacion, montoBancoReal, esDepositoEfectivoKore,
        _distanciaDias: distanciaDias,
        _idDeposito: String(m._id ?? ''),
        // Facturas que paga este depósito (ligas ERP) — Cobranza solo ajusta
        // centavos contra el depósito cuando paga una sola.
        _facturasDeposito: (m.erpLinks ?? []).length,
        // Lo que este depósito aplicó a ESTA factura (CxC vinculada) — una
        // factura pagada con porciones de varios depósitos se reparte por aquí.
        _montoAplicado: typeof link.saldoPagado === 'number' ? link.saldoPagado : null,
        // Depósito − lo que aplicó a TODAS sus cuentas: desde 2026-11-01 ese
        // sobrante va como saldo a favor (SF-COBRANZA) en la póliza de Cobranza.
        _sobranteDeposito: montoBancoReal != null
          ? Math.round((montoBancoReal - (m.erpLinks ?? []).reduce((s, l) => s + (typeof l.saldoPagado === 'number' ? l.saldoPagado : Number(l.total) || 0), 0)) * 100) / 100
          : null,
      };
      // Tickets (serie-folioExterno) de este depósito ligados a este uuid — en
      // una Global el uuid es de decenas de tickets (ver `_bancarioDelTicketCruce`).
      if (!todosPorUuid.has(uuidResuelto)) todosPorUuid.set(uuidResuelto, new Map());
      const ticketLink = link.serie && link.folioExterno
        ? `${String(link.serie).trim().toUpperCase()}-${String(link.folioExterno).trim()}` : null;
      const prevDeposito = todosPorUuid.get(uuidResuelto).get(candidato._idDeposito);
      candidato._tickets = [...new Set([...(prevDeposito?._tickets ?? []), ...(ticketLink ? [ticketLink] : [])])];
      const actualMismoDeposito = mapa.get(uuidResuelto);
      if (actualMismoDeposito && actualMismoDeposito._idDeposito === candidato._idDeposito) {
        actualMismoDeposito._tickets = candidato._tickets;
      }
      todosPorUuid.get(uuidResuelto).set(candidato._idDeposito, { ...candidato });
      const actual = mapa.get(uuidResuelto);
      if (!actual) {
        mapa.set(uuidResuelto, candidato);
        continue;
      }
      // Con `fechaReferencia`: entre 2+ depósitos ligados al mismo ticket
      // (venta PPD pagada en varias parcialidades en fechas distintas), gana
      // el más cercano al día de la póliza — nunca el primero que haya
      // regresado Mongo. Transferencia confirmada sigue pesando más que la
      // cercanía de fecha (un candidato que SÍ confirma transferencia gana
      // sobre uno que no, sin importar la fecha).
      if (distanciaDias != null) {
        if (esTransferencia && !actual.esTransferencia) {
          mapa.set(uuidResuelto, candidato);
        } else if (esTransferencia === actual.esTransferencia
          && (actual._distanciaDias == null || distanciaDias < actual._distanciaDias)) {
          mapa.set(uuidResuelto, candidato);
        }
        continue;
      }
      // Sin `fechaReferencia` (caller que no la pasa): criterio original — un
      // mismo CFDI puede tener varios movimientos ligados (varias
      // parcialidades) — si alguno confirma transferencia, esa gana.
      if (!actual.esTransferencia && esTransferencia) {
        mapa.set(uuidResuelto, candidato);
      }
    }
  }
  // Copias planas (sin `_candidatos` propio) para no crear una referencia circular.
  for (const [uuid, elegido] of mapa) {
    const todos = [...(todosPorUuid.get(uuid)?.values() ?? [])];
    if (todos.length > 1) elegido._candidatos = todos;
  }
  return mapa;
}

// Categorías de bank_movements que representan una transferencia electrónica
// real — mismo criterio que `construirVerdadBancaria` (CATEGORIAS_TRANSFERENCIA_BANCO,
// ver comentario ahí sobre "DEPOSITO").
const _CATEGORIAS_TRANSFERENCIA = ['SPEI', 'TRASPASO', 'DEPOSITO'];

// Nombres de forma de pago de Kore (`desglosePorFormaPago[].formaPagoDescripcion`)
// que representan dinero bancario real — mismo criterio que `_esFormaPagoBancariaKore`
// en erp.routes.js (no se importa de ahí para no acoplar un módulo de pólizas a un
// archivo de rutas; es la misma regla de negocio, duplicada a propósito).
function _esFormaPagoDescripcionBancaria(nombre) {
  const norm = String(nombre ?? '')
    .normalize('NFD').replace(/[̀-ͯ]/g, '')
    .trim().toUpperCase();
  return norm === 'TRANSFERENCIA' || norm === 'CHEQUE' || /DEPOSITO.*EFECTIVO/.test(norm);
}

/**
 * Resuelve el depósito bancario REAL cruzando bank_movements por TICKET
 * individual (`erpLinks.serie`+`erpLinks.folioExterno`, el mismo criterio ya
 * usado por `bancoPorVenta` en cobros-sucursal-puente.service.js para el caso
 * cruzado) — a propósito NO usa `cfdiUuid`/`folioFiscal` como
 * `construirVerdadBancaria`: ese match es por CFDI COMPLETO, y en una Factura
 * Global (un solo CFDI que agrupa decenas de tickets) mezclaría el depósito
 * de un ticket cualquiera con el resto de la factura — confirmado con datos
 * reales dos veces (2026-08-18): Tarjeta (bug original, Hidalgo
 * B0-260701074, 2026-08-14) Y Transferencia (Factura Global O0-260800164,
 * 41 documentos relacionados, 6 `BankMovement` distintos cada uno ligado a
 * un ticket específico — un ticket pagado por Banamex quedaba con la cuenta
 * de BBVA de OTRO ticket de la misma factura). Usado tanto para Tarjeta
 * (agrupar por `numeroAutorizacion`) como para Transferencia/Cheque
 * (resolver el banco/referencia real en vez del de `construirVerdadBancaria`
 * cuando hay dato por ticket disponible).
 *
 * @param {{serieVentaTicket: string, folioVentaTicket: string}[]} movimientos
 * @returns {Promise<Map<string, {esTransferencia: boolean, categoriaConocida: boolean, referencia: string|null, numeroAutorizacion: string|null, banco: string|null, cuentaBanco: object|null, montoBancoReal: number|null}[]>>}
 *   `serieVentaTicket|folioVentaTicket` → arreglo de depósitos bancarios reales
 *   ligados a ese ticket (normalmente uno solo; puede haber más de uno cuando
 *   el ticket se pagó en VARIAS parcialidades de Transferencia — ver
 *   `_elegirBancoRealPorMonto`, que elige la entrada correcta por monto).
 *   `referencia`: folio propio de Numo (para Transferencia/Cheque).
 *   `numeroAutorizacion`: número de autorización real de terminal (para Tarjeta).
 */
async function construirBancoRealPorTicket(movimientos) {
  const mapa = new Map();
  const pares = [...new Map(
    movimientos
      .filter(m => m.serieVentaTicket && m.folioVentaTicket)
      .map(m => [`${m.serieVentaTicket}|${m.folioVentaTicket}`, { serie: m.serieVentaTicket, folio: m.folioVentaTicket }]),
  ).values()];
  if (!pares.length) return mapa;

  const codigosBanco = Object.values(BANCO_A_CODIGO_CUENTA);
  const cuentasBancoRows = await AccountPlan.findAll({
    where:      { codigo: { [Op.in]: codigosBanco } },
    attributes: ['id', 'codigo', 'nombre'],
    raw:        true,
  });
  const cuentaPorCodigo = new Map(cuentasBancoRows.map(r => [r.codigo, { id: r.id, codigo: r.codigo, nombre: r.nombre }]));
  const paresSet = new Set(pares.map(p => `${p.serie}|${p.folio}`));

  const LOTE = 150;
  for (let i = 0; i < pares.length; i += LOTE) {
    const lote = pares.slice(i, i + LOTE);
    const movs = await BankMovement.find(
      { $or: lote.map(p => ({ 'erpLinks.serie': p.serie, 'erpLinks.folioExterno': p.folio })) },
      { erpLinks: 1, banco: 1, categoria: 1, folio: 1, numeroAutorizacion: 1, referenciaNumerica: 1, deposito: 1, status: 1 },
      // `desglosePorFormaPago` viene DENTRO de cada `erpLinks[i]` — el `find`
      // de arriba ya trae erpLinks completo (`erpLinks: 1`), así que no hace
      // falta proyectarlo aparte.
    ).lean();
    for (const m of movs) {
      const codigoCuentaBanco = BANCO_A_CODIGO_CUENTA[m.banco];
      const cuentaBanco = codigoCuentaBanco ? (cuentaPorCodigo.get(codigoCuentaBanco) ?? null) : null;
      const cat = (m.categoria || '').toUpperCase();
      const esTransferencia = _CATEGORIAS_TRANSFERENCIA.some(c => cat.includes(c));
      // Igual que en `construirVerdadBancaria`: la mayoría de los movimientos
      // no traen `categoria` — sin esto, `esTransferencia` (arriba) daría
      // `false` para casi todos y el gate de `consolidarCargos` los tomaría
      // como "confirmado que NO es transferencia" en vez de "no se sabe".
      const categoriaConocida = m.categoria != null;
      // Folio propio de Numo — referencia para Transferencia/Cheque (mismo
      // criterio que `construirVerdadBancaria`, ver comentario ahí).
      const referencia = m.folio || null;
      const numeroAutorizacion = m.numeroAutorizacion || m.referenciaNumerica || null;
      if (!referencia && !numeroAutorizacion) continue;
      // Depósito ligado a UN SOLO ticket: el importe del renglón es el
      // depósito real de Bancos (`m.deposito`), no lo que Kore aplicó al
      // ticket — confirmado con el usuario 2026-09-24 (caso real 044377:
      // depósito $7,628.00, Kore aplicó $7,627.29 = importe del CFDI). Mismo
      // criterio que ya usaba el caso CFDI/`bancario` (26-ago). Con 2+ ligas
      // (depósito repartido entre tickets, o parte a un anticipo OPA) se
      // sigue usando la porción de cada ticket (`montoBancoReal`) para no
      // contar el mismo depósito dos veces. Solo cambia el importe; el match
      // por monto (`_elegirBancoRealPorMonto`) sigue usando `montoBancoReal`.
      // Solo con status 'identificado': en 'no_identificado' el resto del
      // depósito todavía no se liga a nadie y se podría contar dos veces
      // cuando se ligue (caso real 048075: depósito $5,386.97, ligado solo
      // $4,404.97).
      const ligasValidas = (m.erpLinks ?? []).filter(l => l.serie && l.folioExterno);
      const montoDeposito = ligasValidas.length === 1 && m.status === 'identificado' && typeof m.deposito === 'number'
        ? m.deposito : null;
      for (const link of (m.erpLinks ?? [])) {
        if (!link.serie || !link.folioExterno) continue;
        const key = `${link.serie}|${link.folioExterno}`;
        if (!paresSet.has(key)) continue;
        // Un mismo ticket puede tener MÁS de un depósito bancario real
        // (parcialidades de Transferencia — confirmado con el usuario
        // 2026-08-31, caso real Santa Rosa/M0 27-ago: factura M0-260800752,
        // ticket M0-260802850, pagada en 2 transferencias BBVA distintas,
        // folios 043291 $227.86 y 043294 $23,127.65). Antes solo se guardaba
        // la PRIMERA encontrada por ticket (`if (!mapa.has(key))`) — la
        // segunda se perdía por completo, y como ambas líneas de la factura
        // compartían la misma referencia resuelta, se fusionaban en una sola
        // línea del export con el monto FIJO del banco (`_debeFijoBanco` en
        // `consolidarCargos`) igual al del primer depósito, descartando el
        // segundo sin dejar rastro visible en la póliza (solo quedaba en el
        // detalle de la hoja "Desglose Consolidado"). Ahora se acumulan TODAS
        // las entradas por ticket — `_elegirBancoRealPorMonto` elige la que
        // corresponde a cada línea por su monto exacto.
        //
        // BUG CORREGIDO 2026-09-15 (caso real CEDIS 12-sep, ticket
        // A0-260704683 $492.87 vs A0-260704334 $1,007.13, ambos repartidos
        // del MISMO depósito BBVA $1,500 del 7-sep, folio 045330): el monto
        // usado para el match por `_elegirBancoRealPorMonto` era
        // `BankMovement.deposito` — el BRUTO de TODO el depósito — en vez de
        // `link.saldoPagadoTotal` — la porción EXACTA que ese depósito le
        // aportó a ESTE ticket. Cuando un mismo depósito se reparte entre 2+
        // tickets (como aquí: $1,007.13 + $492.87 = $1,500.00), ningún ticket
        // calzaba nunca contra el bruto ($1,500), así que `_elegirBancoRealPorMonto`
        // siempre caía al primer candidato por default — atribuyendo a veces
        // un depósito de una fecha totalmente distinta (aquí, uno del 31-ago,
        // 12 días antes del cierre real del 12-sep). `saldoPagadoTotal` por
        // link YA trae el monto exacto por ticket — usarlo hace que el match
        // por monto funcione como estaba pensado, sin tocar el caso de un
        // solo candidato (ahí `saldoPagadoTotal` == `deposito`, sin cambio).
        //
        // BUG CORREGIDO 2026-09-17 (casos reales Ferrocarril F0-260900334 y
        // F0-260900236, 3-sep): `saldoPagadoTotal` puede venir inflado por 2
        // bugs distintos del motor de sync ERP↔Banco (uno ya corregido en
        // erp.routes.js, otro pendiente por su riesgo de regresión —
        // "cobro mixto banco+Saldo a Favor" cuenta el total combinado en vez
        // de solo la porción bancaria). En vez de confiar en ese campo ya
        // calculado, se prefiere reconstruir el monto bancario REAL sumando
        // solo las entradas bancarias de `desglosePorFormaPago` (bitácora
        // cruda de Kore, nunca tocada por esos bugs) — sin modificar ningún
        // dato en Mongo, solo cómo se lee al exportar. Se cae a
        // `saldoPagadoTotal`/`deposito` cuando el link no trae desglose
        // (links viejos, anteriores a que este campo existiera).
        const desgloseBancario = Array.isArray(link.desglosePorFormaPago)
          ? link.desglosePorFormaPago.filter(d => _esFormaPagoDescripcionBancaria(d.formaPagoDescripcion))
          : [];
        const montoBancoReal = desgloseBancario.length
          ? desgloseBancario.reduce((s, d) => s + (Number(d.monto) || 0), 0)
          : (typeof link.saldoPagadoTotal === 'number'
            ? link.saldoPagadoTotal
            : (typeof m.deposito === 'number' ? m.deposito : null));
        if (!mapa.has(key)) mapa.set(key, []);
        mapa.get(key).push({ esTransferencia, categoriaConocida, referencia, numeroAutorizacion, banco: m.banco ?? null, cuentaBanco, montoBancoReal, montoDeposito });
      }
    }
  }
  return mapa;
}

// NetPay (2026-09-14, confirmado con el usuario, caso real Santa Rosa
// 4-sep): cuando un cobro de Tarjeta se procesó por una terminal NetPay
// conocida (catálogo `Terminal`), el depósito real al banco NO es el bruto
// de la venta — NetPay descuenta su comisión+IVA antes de depositar. Esas
// líneas se sacan del consolidado genérico de Tarjeta (`consolidarCargos`)
// y se reemplazan por el depósito neto real + su desglose de comisión
// (plantilla fija de 7 líneas, ver `_lineasNetpay`).
//
// Match por MONTO contra las transacciones que reporta Kore
// (`/transactions/search`, ver `netpay-transacciones.service.js`) para el
// mismo día+centro — el ERP no liga terminal a nivel de ticket
// (`formasPago[]` no lo trae), así que no existe una llave más confiable.
// El catálogo de Terminales filtra qué `terminalID` son válidos/conocidos
// para ese centro (evita atribuir a NetPay algo de una terminal no
// registrada o de otra sucursal). Cualquier venta Tarjeta que no matchee
// (terminal no registrada, sin transacción NetPay del monto exacto ese
// día, o el endpoint de Kore falla) sigue su camino normal sin cambios —
// nunca bloquea ni altera el resto de la póliza.
// Busca un subconjunto de `indices` (índices sobre `disponibles`) cuya suma
// de `debe` explique `monto` dentro de tolerancia — generalización del
// fallback de "2 tickets" a "hasta N tickets" (2026-09-21, pedido explícito
// del usuario: casos reales con 3+ tickets de la misma Factura Global
// pagados con una sola pasada de tarjeta). Prueba tamaños de combinación en
// orden CRECIENTE (2, 3, 4...) para preferir siempre la explicación más
// chica/conservadora si hay varias posibles — con montos reales a 2
// decimales, una coincidencia ambigua entre combinaciones de tamaño
// distinto es prácticamente imposible.
// `maxTickets` acota el tamaño del grupo para evitar explosión combinatoria
// (2^n combinaciones) si una sola factura tuviera un número absurdo de
// tickets Tarjeta ese día — nunca debería pasar en la práctica, pero es
// un resguardo defensivo, no una limitación real del caso de negocio.
const MAX_TICKETS_COMBINACION_NETPAY = 8;

function _buscarCombinacionQueSuma(indices, disponibles, monto) {
  const n = indices.length;
  if (n > MAX_TICKETS_COMBINACION_NETPAY) return null;
  const combo = [];
  for (let k = 2; k <= n; k++) {
    const encontrada = (function rec(start, sumaAcumulada) {
      if (combo.length === k) {
        return Math.abs(sumaAcumulada - monto) < 0.02 ? [...combo] : null;
      }
      for (let i = start; i < n; i++) {
        combo.push(indices[i]);
        const r = rec(i + 1, sumaAcumulada + Number(disponibles[indices[i]].debe));
        combo.pop();
        if (r) return r;
      }
      return null;
    })(0, 0);
    if (encontrada) return encontrada;
  }
  return null;
}

const _esTransaccionAmex = t => (t.cardTypeName ?? '').trim().toUpperCase() === 'AMEX';

// `commission` de NetPay YA incluye el IVA (ej. $133.26 = $114.88 + $18.38 en
// una venta de $7,225.26). Se desglosa por transacción igual que el reporte
// "Detalle de Depósitos" de NetPay: comisión = commission/1.16 truncada a 2
// decimales, IVA = 16% de esa comisión redondeado (2026-09-30, Construcasa
// 29-sep: cuadra exacto $1,691.57 + $270.71 = neto $99,184.84; antes se le
// sumaba OTRO 16% y el neto salía $314.15 abajo).
function _desglosarComisionNetpay(commission) {
  const total = Number(commission) || 0;
  const base = Math.floor(total / 1.16 * 100 + 1e-6) / 100;
  const iva  = Math.round(base * 0.16 * 100 + 1e-9) / 100;
  return { base, iva };
}

// Comisión REAL de NetPay por venta (2026-10-09, pedido del usuario): antes de
// usar `commission` de Kore (tasa fija débito 1.59%/crédito 1.77%) se busca la
// venta en `netpay_reportes` (reporte "Detalle de Depósitos" cargado por los
// contadores, tasa negociada por almacén — ej. Oaxaca D0 6-oct: 0.75%, Kore
// $1,229.81 vs reporte $830.27). Liga por `referencia` del reporte = `folio`
// de la transacción de Kore (F20261006-00393). Total = `comisionMasIva`, IVA =
// `ivaComision`, comisión = total − IVA: en meses sin intereses el reporte trae
// un cargo extra que solo aparece en el total (F20261006-00092: 16.67 + 68.45
// pero total 496.28 → comisión 427.83 + IVA 68.45, confirmado con el usuario).
// Solo depósitos con fecha >= día de la venta (NetPay nunca deposita antes) y
// sin reportes eliminados. Mapa referencia → { base, iva, total }.
async function _cargarComisionesReporteNetpay(referencias, dia) {
  const mapa = new Map();
  if (!referencias.length) return mapa;
  const docs = await NetpayReporte.aggregate([
    { $match: { eliminado: { $ne: true }, fechaMovimiento: { $gte: new Date(`${dia}T00:00:00.000Z`) }, 'folios.referencia': { $in: referencias } } },
    { $unwind: '$folios' },
    { $match: { 'folios.referencia': { $in: referencias } } },
    { $sort: { fechaMovimiento: 1, _id: 1 } },
    { $project: { _id: 0, referencia: '$folios.referencia', comisionMasIva: '$folios.comisionMasIva', ivaComision: '$folios.ivaComision' } },
  ]);
  for (const d of docs) {
    if (mapa.has(d.referencia) || d.comisionMasIva == null || d.ivaComision == null) continue;
    const total = Math.round(Number(d.comisionMasIva) * 100) / 100;
    const iva   = Math.round(Number(d.ivaComision) * 100) / 100;
    mapa.set(d.referencia, { base: Math.round((total - iva) * 100) / 100, iva, total });
  }
  return mapa;
}

async function construirNetpayInfo(movimientos, fechaFinal) {
  const vacio = { matchedIds: new Set(), porCentro: new Map(), cuentasComision: null };

  const esTarjetaConCentro = m => LABEL_FORMA_PAGO_CONSOLIDADO[m.formaPago] === 'TARJETA'
    && m.centroCostoObj?.serieFacturacion && m.centroCostoObj?.id;
  const ventasTarjeta = (movimientos ?? []).filter(m =>
    m.tipoOrigen === 'Venta' && Number(m.debe) > 0 && !(Number(m.haber) > 0) && esTarjetaConCentro(m));
  // Tarjeta de una venta de OTRA sucursal cobrada en la terminal de ESTA
  // (lado cobrador del "Cobro de otra sucursal": Abono con `haber>0`, mismo
  // criterio que `filasTarjetaCobroSucursal` en `_extraerCobrosSucursal`) —
  // el dinero sí pasó por la terminal NetPay de esta sucursal (confirmado con
  // el usuario 2026-09-24, caso real Ferrocarril 18-sep: B0-260904776
  // $16,869.05 + C0-260903510 $8,023.99 quedaban fuera, NetPay solo ligaba
  // $9,000.25 de $33,893.29). Se excluye el Abono pareado con un Cargo
  // 'Venta' (`_ventaCargoKeys` en `_extraerCobrosSucursal`) porque ese Cargo
  // ya es candidato arriba. Se normaliza a un Cargo (`debe` = monto) solo
  // para el match; `id` se conserva para `matchedIds`.
  const ventaCargoKeys = new Set(ventasTarjeta.map(m => `${m.concepto || ''}|${Number(m.debe).toFixed(2)}`));
  const cobrosOtraSucursalTarjeta = (movimientos ?? [])
    .filter(m => m.tipoOrigen === 'Cobro Sucursal' && Number(m.haber) > 0 && !(Number(m.debe) > 0)
      && esTarjetaConCentro(m)
      && !ventaCargoKeys.has(`${(m.concepto || '').replace(/ \(cruce sucursal\)$/, '')}|${Number(m.haber).toFixed(2)}`))
    .map(m => ({ ...(m.get ? m.get({ plain: true }) : m), id: m.id, debe: Number(m.haber), haber: 0, _cobroOtraSucursal: true }));
  const candidatos = [...ventasTarjeta, ...cobrosOtraSucursalTarjeta];
  if (!candidatos.length) return vacio;

  const porCentroClave = new Map(); // serieFacturacion ("M0") -> { centroCostoObj, filas: [...] }
  for (const m of candidatos) {
    const clave = m.centroCostoObj.serieFacturacion;
    if (!porCentroClave.has(clave)) porCentroClave.set(clave, { centroCostoObj: m.centroCostoObj, filas: [] });
    porCentroClave.get(clave).filas.push(m);
  }

  const codigosComision = [
    CUENTA_NETPAY_GASTO_COMISION, CUENTA_NETPAY_IVA_POR_ACREDITAR,
    CUENTA_NETPAY_PROVEEDOR, CUENTA_NETPAY_IVA_ACREDITABLE,
  ];
  const cuentasComisionRows = await AccountPlan.findAll({
    where: { codigo: { [Op.in]: codigosComision } }, attributes: ['id', 'codigo', 'nombre'], raw: true,
  });
  const cuentasComisionPorCodigo = new Map(cuentasComisionRows.map(r => [r.codigo, r]));
  // Cuenta del renglón "NETPAY AE" (ventas AMEX, ver `ligar` abajo). Si no
  // existe en el catálogo, AMEX se queda en el consolidado de Tarjeta.
  const cuentaAmex = await AccountPlan.findOne({ where: { codigo: CUENTA_NETPAY_AMEX }, attributes: ['id', 'codigo', 'nombre'], raw: true });
  const cuentasComision = {
    gastoComision:    cuentasComisionPorCodigo.get(CUENTA_NETPAY_GASTO_COMISION)    ?? null,
    ivaPorAcreditar:  cuentasComisionPorCodigo.get(CUENTA_NETPAY_IVA_POR_ACREDITAR) ?? null,
    proveedor:        cuentasComisionPorCodigo.get(CUENTA_NETPAY_PROVEEDOR)         ?? null,
    ivaAcreditable:   cuentasComisionPorCodigo.get(CUENTA_NETPAY_IVA_ACREDITABLE)   ?? null,
  };
  // Si falta alguna cuenta de la plantilla en el catálogo, no se puede armar
  // el asiento de comisión de forma segura — se omite todo NetPay para esta
  // generación (Tarjeta sigue en el consolidado genérico) en vez de generar
  // una póliza con una cuenta faltante/0.
  if (Object.values(cuentasComision).some(c => !c)) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn('[Poliza] Falta alguna cuenta de la plantilla de comisión NetPay en el catálogo — se omite NetPay en esta generación.');
    return vacio;
  }

  const centroCostoIds = [...porCentroClave.values()].map(v => v.centroCostoObj.id);
  const terminalesRows = await Terminal.findAll({
    where: { isActive: true, centroCostoId: { [Op.in]: centroCostoIds } },
    attributes: ['numeroSerie', 'centroCostoId'],
    raw: true,
  });
  const terminalesPorCentro = new Map(); // centroCostoId -> Set(numeroSerie)
  for (const t of terminalesRows) {
    if (!terminalesPorCentro.has(t.centroCostoId)) terminalesPorCentro.set(t.centroCostoId, new Set());
    terminalesPorCentro.get(t.centroCostoId).add(t.numeroSerie);
  }

  // dateFrom/dateTo van PELADOS (YYYY-MM-DD) — consultarTransaccionesNetpay()
  // (netpay-transacciones.service.js) arma el instante UTC real de inicio/fin
  // de día en hora MX internamente (_medianocheMx/_finDiaMx, fix 2026-09-22 de
  // Daniel en netpay-transacciones.service.js). Antes de ese fix compartido,
  // esta función armaba su propio ISO con offset a mano — bug real confirmado
  // 2026-09-22 (Puerto Escondido/O0: 2 tickets de las 18:09/18:34 hora local
  // del 19-sep aparecían en Kore como 2026-09-20T00:09/00:34Z y quedaban fuera
  // de la ventana UTC pura del día). Ahora se delega al contrato compartido en
  // vez de duplicar el cálculo del offset acá.
  const dia = fechaFinal.toISOString().slice(0, 10);
  const dateFrom = dia;
  const dateTo   = dia;

  const matchedIds = new Set();
  const porCentro  = new Map();

  await Promise.all([...porCentroClave.entries()].map(async ([clave, { centroCostoObj, filas }]) => {
    const terminalesValidas = terminalesPorCentro.get(centroCostoObj.id);
    if (!terminalesValidas || !terminalesValidas.size) return; // sin terminales NetPay registradas en este centro

    let resultado;
    try {
      resultado = await consultarTransaccionesNetpay({ responseCode: '00', almacenes: clave, dateFrom, dateTo, withAccountInfo: true });
    } catch (err) {
      // 2026-12-15 (pedido del usuario, ATZOMPA 14-dic): antes se omitía NetPay en silencio y la póliza
      // salía sin el asiento de comisiones; ahora (ya con reintentos por 429) se detiene la descarga.
      const { logger } = require('../../../shared/utils/logger');
      logger.warn(`[Poliza] NetPay no disponible para ${clave} ${dia}, se detiene la descarga: ${err.message}`);
      throw new ValidationError(`Kore no respondió las ventas con tarjeta (NetPay) de ${centroCostoObj.sucursal || clave} del ${dia} `
        + `(${/too many requests/i.test(err.message) ? 'demasiadas consultas' : err.message}). Vuelve a descargar la póliza en un par de minutos `
        + 'para que salga con el asiento de comisiones.');
    }

    // Se consumen conforme matchean — nunca se usa el mismo ticket dos veces
    // aunque 2 transacciones NetPay compartan monto ese día (mismo criterio
    // que `_elegirBancoRealPorMonto`: primer match disponible gana).
    const disponibles = [...filas];
    // Detalle venta-por-venta (2026-09-21, pedido explícito del usuario) —
    // alimenta la sección "NETPAY" de la hoja "Desglose Consolidado" en
    // `_construirWorkbookPoliza`, para poder ver qué ticket exacto se cobró
    // por esta terminal y cuánto se llevó NetPay de comisión en ESA venta
    // (no solo el total del día/centro que ya traía `gross`/`comision`).
    const detalle = [];
    // Solo transacciones con status='completed' (confirmado por el usuario
    // 2026-09-18) — responseCode='00' del query a Kore no garantiza por sí
    // solo que la transacción siga vigente (podría estar revertida/anulada
    // después con el mismo responseCode original).
    // AMEX fuera del asiento NetPay (2026-09-28, pedido explícito del usuario):
    // ni su monto ni su comisión (ni el IVA de esa comisión) entran al asiento
    // de 7 líneas. Desde 2026-09-29 (pedido del usuario) sus ventas tampoco se
    // quedan en "Depósitos consolidados (Tarjeta)": se ligan igual que NetPay
    // (segunda pasada, después de todas las demás) y salen en UN renglón
    // "NETPAY AE" por centro, sin comisión — ver `_lineaNetpayAmex`.
    const esTransaccionValida = t => terminalesValidas.has(t.terminalID) && t.status === 'completed' && (Number(t.amount) || 0) > 0;
    const transaccionesValidas = (resultado.transacciones ?? []).filter(t => esTransaccionValida(t) && !_esTransaccionAmex(t));
    const transaccionesAmex = cuentaAmex
      ? (resultado.transacciones ?? []).filter(t => esTransaccionValida(t) && _esTransaccionAmex(t))
      : [];
    // Comisión real del reporte de NetPay (ver `_cargarComisionesReporteNetpay`);
    // la venta que no esté en un reporte cargado usa `commission` de Kore y
    // queda como PROVISIONAL. Si Mongo falla, todo el día queda provisional.
    // AMEX también se busca: no lleva comisión en la póliza, pero si su venta
    // aún no está en un reporte se avisa de revisar su depósito (ver `_lineaNetpayAmex`).
    let comisionesReporte = new Map();
    try {
      comisionesReporte = await _cargarComisionesReporteNetpay([...transaccionesValidas, ...transaccionesAmex].map(t => t.folio).filter(Boolean), dia);
    } catch (err) {
      const { logger } = require('../../../shared/utils/logger');
      logger.warn(`[Poliza] No se pudo leer netpay_reportes para ${clave} ${dia}, comisiones de Kore (provisionales): ${err.message}`);
    }
    const comisionDe = (t) => {
      const delReporte = comisionesReporte.get(t.folio);
      if (delReporte) return { ...delReporte, provisional: false };
      const total = Number(t.commission) || 0;
      return { ..._desglosarComisionNetpay(total), total, provisional: true };
    };
    // Dos pasadas (2026-09-23, confirmado con el usuario, caso real
    // Ferrocarril 21-sep, póliza 888: una pasada de $1,026.90 =
    // F0-260902052 $11.44 + F0-260902050 $1,015.46 de la Global
    // F0-260900313, que tenía 18 tickets Tarjeta ese día). Antes cada
    // transacción intentaba su match exacto Y su combinación en el mismo
    // recorrido: cuando le tocaba a la de $1,026.90 todavía quedaban 11
    // tickets de esa Global sin ligar (> MAX_TICKETS_COMBINACION_NETPAY) y
    // la combinación ni se intentaba. Ahora primero se ligan TODOS los
    // matches exactos 1-a-1 y solo después se buscan combinaciones sobre lo
    // que sobra — el grupo queda chico y una combinación nunca se lleva un
    // ticket que era el match exacto de otra transacción.
    //
    // Liga EXACTA por ticket (2026-09-24, confirmado con el usuario): con
    // `withAccountInfo=true` cada transacción trae `cuentas[]` con los tickets
    // que cubre (`SerieExterna`/`FolioExterno`) — ej. Ferrocarril 21-sep,
    // F20260921-00190 $1,026.90 → F0-260902050 + F0-260902052. Se ligan TODAS
    // las líneas Tarjeta de esos tickets (sin adivinar por monto ni límite de
    // combinaciones). El monto de cada ticket es el de NUESTRA línea (un ticket
    // pudo pagarse en parte con efectivo; `Total` de Kore es el del ticket
    // completo). Un ticket pagado con 2+ pasadas: su línea ya trae el total de
    // tarjeta, así que la 2a pasada solo suma su comisión. Transacciones sin
    // `cuentas` o cuyos tickets no están en esta póliza caen al match por monto
    // de abajo (exacto → combinación), igual que antes.
    const claveTicketDe = (f) => {
      if (f.serieVentaTicket && f.folioVentaTicket) return `${f.serieVentaTicket}-${f.folioVentaTicket}`;
      const enConcepto = String(f.concepto || '').match(/([A-Z]\d)-(\d{6,})/g);
      if (f._cobroOtraSucursal && enConcepto?.length) return enConcepto[enConcepto.length - 1];
      return null;
    };
    const filasPorTicket = new Map(); // ticket → filas
    for (const f of disponibles) {
      const k = claveTicketDe(f);
      if (!k) continue;
      if (!filasPorTicket.has(k)) filasPorTicket.set(k, []);
      filasPorTicket.get(k).push(f);
    }
    const ticketsYaLigados = new Set();
    // Liga un grupo de transacciones contra las líneas Tarjeta que quedan
    // (`disponibles`/`filasPorTicket` compartidos: una línea ligada por NetPay
    // ya no la toma AMEX). `esAmex`: solo junta el monto, sin comisión.
    const ligar = (transacciones, esAmex) => {
      let gross = 0, comision = 0, ivaComision = 0;
      let conReporte = 0, provisionales = 0;
      const sumarComision = (c) => { comision += c.base; ivaComision += c.iva; if (c.provisional) provisionales++; else conReporte++; };
      const detalle = [];
      const pendientesPorMonto = [];
      for (const t of transacciones) {
        const monto = Number(t.amount) || 0;
        const com = comisionDe(t);
        const comisionTransaccion = com.total;
        const tickets = [...new Set((t.cuentas ?? [])
          .filter(c => c.SerieExterna && c.FolioExterno)
          .map(c => `${c.SerieExterna}-${c.FolioExterno}`))];
        const ticketsEnPoliza = tickets.filter(k => filasPorTicket.has(k) || ticketsYaLigados.has(k));
        if (!ticketsEnPoliza.length) { pendientesPorMonto.push(t); continue; }
        const filasTx = [];
        for (const k of ticketsEnPoliza) {
          if (!filasPorTicket.has(k)) continue; // ya ligado por otra pasada (mismo ticket)
          filasTx.push(...filasPorTicket.get(k));
          filasPorTicket.delete(k);
          ticketsYaLigados.add(k);
        }
        if (!filasTx.length) {
          // Segunda pasada de un ticket ya ligado: su monto ya está en la línea.
          // AMEX no lleva comisión, así que no hay nada que sumar.
          if (esAmex) continue;
          sumarComision(com);
          detalle.push({ fila: { concepto: ticketsEnPoliza.join(', '), serie: ticketsEnPoliza[0] }, terminalID: t.terminalID, monto: 0,
            comision: comisionTransaccion, provisional: com.provisional, nota: `pasada adicional (${t.folio}, $${monto.toFixed(2)}) de ticket ya ligado` });
          continue;
        }
        sumarComision(com);
        const suma = filasTx.reduce((acc, f) => acc + Number(f.debe), 0);
        gross += suma;
        const diferencia = Math.round((suma - monto) * 100) / 100;
        for (const fila of filasTx) {
          const idxD = disponibles.indexOf(fila);
          if (idxD !== -1) disponibles.splice(idxD, 1);
          matchedIds.add(fila.id);
          const comisionFila = suma > 0 ? Math.round(comisionTransaccion * (Number(fila.debe) / suma) * 100) / 100 : 0;
          detalle.push({ fila, terminalID: t.terminalID, monto: Number(fila.debe), comision: comisionFila, provisional: com.provisional,
            nota: Math.abs(diferencia) > 1 ? `pasada ${t.folio} $${monto.toFixed(2)} vs líneas $${suma.toFixed(2)} (dif ${diferencia.toFixed(2)})` : null });
        }
      }

      const sinMatchExacto = [];
      for (const t of pendientesPorMonto) {
        const monto = Number(t.amount) || 0;
        const com = comisionDe(t);
        const comisionTransaccion = com.total;
        const idx = disponibles.findIndex(f => Math.abs(Number(f.debe) - monto) < 0.02);
        if (idx === -1) { sinMatchExacto.push(t); continue; }
        const fila = disponibles.splice(idx, 1)[0];
        matchedIds.add(fila.id);
        gross += Number(fila.debe);
        sumarComision(com);
        detalle.push({ fila, terminalID: t.terminalID, monto: Number(fila.debe), comision: comisionTransaccion, provisional: com.provisional });
      }
      for (const t of sinMatchExacto) {
        const monto = Number(t.amount) || 0;
        const com = comisionDe(t);
        const comisionTransaccion = com.total;
        // Fallback: 2+ tickets de la MISMA factura (Factura Global dividida en
        // varios tickets) que EN CONJUNTO explican el monto — caso real
        // confirmado 2026-09-21 (Hidalgo/B0, $7,914.13 = suma de 2 tickets de
        // una misma Global; generalizado el mismo día a "hasta N tickets" por
        // otro caso real con 3+). Acotado a la MISMA factura (nunca combina
        // tickets sin relación solo porque su suma coincida por casualidad) —
        // mismo principio que `_elegirBancoRealMultiple` ya usa para
        // Transferencia/Cheque. Ver `_buscarCombinacionQueSuma`.
        const gruposPorFactura = new Map(); // cfdiUuid -> [índices sobre `disponibles`]
        disponibles.forEach((f, i) => {
          if (!f.cfdiUuid) return;
          if (!gruposPorFactura.has(f.cfdiUuid)) gruposPorFactura.set(f.cfdiUuid, []);
          gruposPorFactura.get(f.cfdiUuid).push(i);
        });
        let combinacion = null;
        for (const indicesGrupo of gruposPorFactura.values()) {
          if (indicesGrupo.length < 2) continue;
          combinacion = _buscarCombinacionQueSuma(indicesGrupo, disponibles, monto);
          if (combinacion) break;
        }
        if (!combinacion) continue; // sin ticket ni combinación de la misma factura que expliquen el monto -- se ignora
        // Splice de mayor a menor índice para no invalidar los índices restantes.
        const filasCombinadas = [...combinacion].sort((a, b) => b - a).map(i => disponibles.splice(i, 1)[0]);
        const sumaCombinada = filasCombinadas.reduce((s, f) => s + Number(f.debe), 0);
        gross += sumaCombinada;
        sumarComision(com);
        for (const fila of filasCombinadas) {
          matchedIds.add(fila.id);
          // Comisión repartida proporcional al monto de cada ticket, solo para
          // que el desglose informativo sea legible por línea — el total que sí
          // importa contablemente (`comision` de arriba) ya suma la comisión
          // completa de la transacción una sola vez, sin importar este reparto.
          const comisionFila = Math.round(comisionTransaccion * (Number(fila.debe) / sumaCombinada) * 100) / 100;
          detalle.push({ fila, terminalID: t.terminalID, monto: Number(fila.debe), comision: comisionFila, provisional: com.provisional });
        }
      }
      return { gross, comision, ivaComision, detalle, conReporte, provisionales };
    };
    const netpay = ligar(transaccionesValidas, false);
    const amex   = ligar(transaccionesAmex, true);
    if (netpay.gross > 0 || amex.gross > 0) {
      porCentro.set(centroCostoObj.id, {
        gross: Math.round(netpay.gross * 100) / 100,
        comision: Math.round(netpay.comision * 100) / 100,
        ivaComision: Math.round(netpay.ivaComision * 100) / 100,
        centroCostoObj,
        detalle: netpay.detalle,
        grossAmex: Math.round(amex.gross * 100) / 100,
        // Ventas NetPay cuya comisión salió del reporte vs de Kore (provisional).
        // Con UNA sola provisional el asiento lleva la leyenda (pedido del usuario
        // 2026-10-09: también con reporte parcial) — ver `_lineasNetpay`.
        comisionesConReporte: netpay.conReporte,
        comisionesProvisionales: netpay.provisionales,
        // Ventas AMEX ligadas que todavía no aparecen en un reporte NetPay.
        amexSinReporte: amex.provisionales,
      });
    }
  }));

  return { matchedIds, porCentro, cuentasComision, cuentaAmex };
}

// Leyendas de comisión provisional (2026-10-09, pedido del usuario): si alguna
// venta del día/centro no está en `netpay_reportes`, su comisión es la de Kore
// y el asiento lo avisa. "REPORTE INCOMPLETO" = parte del reporte y parte de
// Kore; "KORE" = ninguna venta en el reporte. Al cargar el reporte y
// re-exportar, la comisión pasa a la real y la leyenda desaparece.
const LEYENDA_COMISION_REPORTE_INCOMPLETO = 'COMISIONES PROVISIONALES REPORTE INCOMPLETO';
const LEYENDA_COMISION_SOLO_KORE          = 'COMISIONES PROVISIONALES KORE';
// AMEX (sin comisión, ver `_lineaNetpayAmex`): sí viene en el reporte NetPay,
// pero su depósito llega 1–5 días después que el resto (datos reales oct-2026).
// Mientras alguna venta AMEX del día no esté en un reporte se avisa de revisar
// su depósito (pedido del usuario 2026-10-09).
const LEYENDA_AMEX_REVISAR_DEPOSITO = 'REVISAR QUE EL DEPOSITO AMEX CAIGA EN LAS PROXIMAS 72 HRS';

function _leyendaComisionNetpay({ comisionesConReporte = 0, comisionesProvisionales = 0 }) {
  if (!(comisionesProvisionales > 0)) return null;
  return comisionesConReporte > 0 ? LEYENDA_COMISION_REPORTE_INCOMPLETO : LEYENDA_COMISION_SOLO_KORE;
}

// Plantilla fija de 7 líneas para el depósito neto + comisión de NetPay de
// un día/centro (ver `construirNetpayInfo`) — confirmada con el usuario
// 2026-09-14. `gross`/`comision` ya vienen redondeados a centavos.
function _lineasNetpay(infoCentro, cuentaDepositosReal, cuentasComision) {
  const { gross, comision, ivaComision, centroCostoObj } = infoCentro;
  const totalFactura  = Math.round((comision + ivaComision) * 100) / 100;
  const neto          = Math.round((gross - totalFactura) * 100) / 100;
  const centroCosto   = centroCostoObj.clave;
  const conceptoDeposito = `VENTAS SUC.${centroCostoObj.sucursal}`;
  const leyenda          = _leyendaComisionNetpay(infoCentro);
  const conceptoComision = leyenda ? `NETPAY SAPI DE CV - ${leyenda}` : 'NETPAY SAPI DE CV';

  return [
    // 1. Depósito neto real (lo que de verdad cae al banco).
    { cuenta: cuentaDepositosReal, serie: 'NETPAY', concepto: conceptoDeposito, centroCosto, debe: neto, haber: 0, cfdiUuid: null, _subcodigo: 21, _categoria: null },
    // 2. Gasto de comisión.
    { cuenta: cuentasComision.gastoComision, serie: 'COMISION', concepto: conceptoComision, centroCosto, debe: comision, haber: 0, cfdiUuid: null, _subcodigo: 0, _categoria: null },
    // 3. IVA por acreditar de la factura de comisión.
    { cuenta: cuentasComision.ivaPorAcreditar, serie: 'COMISION', concepto: conceptoComision, centroCosto, debe: ivaComision, haber: 0, cfdiUuid: null, _subcodigo: 0, _categoria: null },
    // 4. Se reconoce el pasivo con el proveedor (comisión + IVA)...
    { cuenta: cuentasComision.proveedor, serie: 'COMISION', concepto: conceptoComision, centroCosto, debe: 0, haber: totalFactura, cfdiUuid: null, _subcodigo: 0, _categoria: null },
    // 5. ...y se liquida en el mismo asiento (NetPay ya lo descontó del depósito, no queda pago pendiente real).
    { cuenta: cuentasComision.proveedor, serie: 'COMISION', concepto: conceptoComision, centroCosto, debe: totalFactura, haber: 0, cfdiUuid: null, _subcodigo: 0, _categoria: null },
    // 6. El IVA pasa de "por acreditar" a acreditado/pagado...
    { cuenta: cuentasComision.ivaAcreditable, serie: 'COMISION', concepto: conceptoComision, centroCosto, debe: ivaComision, haber: 0, cfdiUuid: null, _subcodigo: 0, _categoria: null },
    // 7. ...cerrando el saldo pendiente que abrió la línea 3.
    { cuenta: cuentasComision.ivaPorAcreditar, serie: 'COMISION', concepto: conceptoComision, centroCosto, debe: 0, haber: ivaComision, cfdiUuid: null, _subcodigo: 0, _categoria: null },
  ];
}

// Ventas AMEX por terminal NetPay (2026-09-29, pedido del usuario): UN solo
// renglón por centro, tal cual, sin comisión ni IVA — ej.
// "M1 1101010001 NETPAY AE 0 1,394.22 0 0 VENTAS SUC. SANTA ROSA 117".
function _lineaNetpayAmex({ grossAmex, centroCostoObj, amexSinReporte = 0 }, cuentaAmex) {
  const concepto = `VENTAS SUC. ${centroCostoObj.sucursal}${amexSinReporte > 0 ? ` - ${LEYENDA_AMEX_REVISAR_DEPOSITO}` : ''}`;
  return { cuenta: cuentaAmex, serie: 'NETPAY AE', concepto, centroCosto: centroCostoObj.clave,
    debe: grossAmex, haber: 0, cfdiUuid: null, _subcodigo: 0, _categoria: null };
}

// ── VENTAS SHOPIFY (2026-11-05, pedido del usuario) ─────────────────────────
// La Tarjeta de las ventas en línea (clientes de Kore "MOSTRADOR ECOMMERCE
// CLIENTE", "CLIENTE MOSTRADOR SHOPIFY", "CLIENTE MOSTRADOR ROTOPLAS") sale del
// total de Tarjeta (consolidado y NetPay) y va en UN renglón "VENTAS SHOPIFY"
// por almacén de la póliza, a 1102011001, SIN desglose de comisión (por ahora).
// En un pago mixto solo entra la parte de Tarjeta (la línea de la póliza ya es
// solo el monto de esa forma de pago).
// El cliente no viene en la póliza (la Global dice PUBLICO EN GENERAL): se pide
// a Kore /cuentas-pendientes, que filtra por palabra del nombre (una palabra por
// consulta; probado 2026-11-05, 'SHOPIFY' → solo sus cuentas en ~3 s).
// 2026-11-06 (pedido del usuario): se parte en DOS renglones por almacén, uno
// por cliente — "CLIENTE MOSTRADOR SHOPIFY" con STRIPE y "MOSTRADOR ECOMMERCE
// CLIENTE" con SHOPIFY PAYMENTS en la columna donde va TARJETA / NETPAY, y el
// nombre del cliente como concepto. ROTOPLAS queda FUERA (su tarjeta vuelve al
// total normal de Tarjeta / NetPay).
const PALABRAS_CLIENTES_SHOPIFY = ['ECOMMERCE', 'SHOPIFY'];
// Nombres EXACTOS: la búsqueda por palabra también trae otros clientes (ej.
// "DANIEL LOPEZ GARCIA ECOMMERCE", que NO es venta en línea).
const PROCESADOR_CLIENTE_SHOPIFY = new Map([
  ['CLIENTE MOSTRADOR SHOPIFY', 'STRIPE'],
  ['MOSTRADOR ECOMMERCE CLIENTE', 'SHOPIFY PAYMENTS'],
]);
const _normNombreCliente = nombre => String(nombre || '').trim().replace(/\s+/g, ' ').toUpperCase();
const _esClienteShopify = nombre => PROCESADOR_CLIENTE_SHOPIFY.has(_normNombreCliente(nombre));
// Orden de los renglones / apartados en la póliza y en Desglose Consolidado.
const PROCESADORES_SHOPIFY = ['STRIPE', 'SHOPIFY PAYMENTS'];
const DIAS_ATRAS_TICKETS_SHOPIFY = 3; // ventas de medianoche / cobradas un día después
const _cacheTicketsShopify = new Map(); // día → { en, tickets: Map(ticket → cliente de Kore) }

async function _ticketsClientesShopify(dia) {
  const hoy = new Date().toISOString().slice(0, 10);
  const c = _cacheTicketsShopify.get(dia);
  const ttl = dia >= hoy ? 10 * 60 * 1000 : 6 * 60 * 60 * 1000;
  if (c && Date.now() - c.en < ttl) return c.tickets;
  const { sincronizarCuentasPendientes } = require('../erp/erp-sync.service');
  const desde = new Date(Date.parse(`${dia}T00:00:00Z`) - DIAS_ATRAS_TICKETS_SHOPIFY * 86400000).toISOString().slice(0, 10);
  const respuestas = await Promise.all(PALABRAS_CLIENTES_SHOPIFY.map(nombrePersona =>
    sincronizarCuentasPendientes({ fechaDesde: `${desde}T00:00:00-06:00`, fechaHasta: `${dia}T23:59:59-06:00`, nombrePersona })));
  const tickets = new Map();
  for (const { raw } of respuestas) {
    for (const cta of raw ?? []) {
      if (!_esClienteShopify(cta?.nombrePersona)) continue;
      const serie = cta.serieExterna || cta.serie;
      const folio = cta.folioExterno || cta.folio;
      if (serie && folio) tickets.set(`${serie}-${folio}`, _normNombreCliente(cta.nombrePersona));
    }
  }
  _cacheTicketsShopify.set(dia, { en: Date.now(), tickets });
  return tickets;
}

/**
 * Líneas de Tarjeta (ventas del día) de clientes Shopify/ecommerce, por centro.
 * Si Kore falla, regresa vacío: la Tarjeta se queda en el total como antes.
 * `obtenerTickets` es inyectable para pruebas.
 */
async function construirVentasShopifyInfo(movimientos, fechaFinal, obtenerTickets = _ticketsClientesShopify) {
  const vacio = { ids: new Set(), porCentro: new Map() };
  // Solo Contado (PUE): es el único bloque que consolida la Tarjeta y respeta
  // `matchedIds`; una venta PPD va en Crédito y no debe contarse dos veces.
  const tarjeta = (movimientos ?? []).filter(m => m.tipoOrigen === 'Venta' && m.metodoPago !== 'PPD' && Number(m.debe) > 0 && !(Number(m.haber) > 0)
    && LABEL_FORMA_PAGO_CONSOLIDADO[m.formaPago] === 'TARJETA' && m.serieVentaTicket && m.folioVentaTicket && m.centroCostoObj?.id);
  if (!tarjeta.length) return vacio;
  let tickets;
  try {
    tickets = await obtenerTickets(fechaFinal.toISOString().slice(0, 10));
  } catch (err) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn(`[Poliza] No se pudo consultar en Kore los clientes Shopify, la Tarjeta queda en el total: ${err.message}`);
    return vacio;
  }
  if (!tickets?.size) return vacio;
  const ids = new Set();
  const porCentro = new Map();
  for (const m of tarjeta) {
    const ticket = `${m.serieVentaTicket}-${m.folioVentaTicket}`;
    const cliente = _normNombreCliente(tickets.get(ticket));
    const procesador = PROCESADOR_CLIENTE_SHOPIFY.get(cliente);
    if (!procesador) continue;
    ids.add(m.id);
    const cc = m.centroCostoObj;
    // Un renglón por almacén Y por cliente (2026-11-06).
    const clave = `${cc.id}|${procesador}`;
    if (!porCentro.has(clave)) porCentro.set(clave, { gross: 0, centroCostoObj: cc, procesador, cliente, detalle: [] });
    const p = porCentro.get(clave);
    p.gross = Math.round((p.gross + Number(m.debe)) * 100) / 100;
    p.detalle.push({ fila: m, ticket, cliente, monto: Number(m.debe) });
  }
  return { ids, porCentro };
}

function _lineaVentasShopify({ gross, centroCostoObj, procesador, cliente }, cuentaDepositosReal) {
  return { cuenta: cuentaDepositosReal, serie: procesador, concepto: cliente, centroCosto: centroCostoObj.clave,
    debe: gross, haber: 0, cfdiUuid: null, _subcodigo: 0, _categoria: null };
}

// Elige, de las entradas bancarias reales ligadas a un ticket (ver
// `construirBancoRealPorTicket`), la que corresponde a una línea puntual por
// su MONTO — normalmente hay una sola entrada y no hace falta elegir; cuando
// hay varias (parcialidades), se prefiere la que calza exacto (±$0.01) con el
// monto de esta línea, mismo criterio de match por monto que ya usa
// `_resolverReferenciaOpaPorMonto` (cfdi-poliza-generator.service.js). Si
// ninguna calza exacto (ruido de reclasificación, remanente repartido, etc.),
// cae a la primera como antes — nunca peor que el comportamiento previo.
function _elegirBancoRealPorMonto(candidatos, monto) {
  if (!candidatos || candidatos.length === 0) return null;
  if (candidatos.length === 1) {
    const unico = candidatos[0];
    // Si el único candidato SÍ trae su propio depósito real (`montoBancoReal`)
    // y claramente NO corresponde al monto de esta línea, se rechaza en vez
    // de usarlo a ciegas (2026-08-31, caso real Global 06A72D7F/M0-260801419,
    // centro Santa Rosa: un ticket con Transferencia $5,805.27 + Tarjeta
    // $10,000, pero solo se sincronizó UN BankMovement — el de la
    // Transferencia — cuyo `numeroAutorizacion` terminaba prestándose para
    // la línea de Tarjeta, monto completamente distinto). Mejor sin
    // referencia (cae al bucket genérico de esa forma de pago) que con una
    // referencia que en realidad pertenece a otro cargo del mismo ticket.
    // Cuando `montoBancoReal` es null (dato no disponible, no se puede
    // validar) se mantiene el comportamiento permisivo de siempre.
    //
    // Tolerancia GENEROSA a propósito (no ±$0.01, corregido el mismo
    // 2026-08-31 al probar este fix): el depósito bancario real casi
    // siempre difiere un poco del monto declarado en el CFDI (comisiones,
    // redondeo) — caso real de la misma Global: ticket 260801312, CFDI
    // $2,345.82 vs depósito real $2,346.00 (diferencia $0.18) — con ±$0.01
    // se rechazaban TODOS los tickets legítimos de esa factura, no solo el
    // caso realmente equivocado ($10,000 vs $5,805.27, diferencia ~$4,195).
    // Umbral: más de $10 O más del 5% del monto (lo que sea mayor) — cubre
    // holgado el margen de comisiones/redondeo sin dejar de detectar un
    // monto de una forma de pago completamente distinta.
    const diferenciaTolerable = Math.max(10, monto * 0.05);
    if (unico.montoBancoReal != null && Math.abs(unico.montoBancoReal - monto) > diferenciaTolerable) return null;
    return unico;
  }
  const exacto = candidatos.find(c => c.montoBancoReal != null && Math.abs(c.montoBancoReal - monto) < 0.01);
  return exacto ?? candidatos[0];
}

// Complemento a `_elegirBancoRealPorMonto`: detecta cuando NINGÚN candidato
// calza solo con el monto de la línea, pero la SUMA de TODOS los candidatos
// del ticket sí lo hace — un mismo pago (Transferencia/Cheque) cubierto por
// 2+ depósitos bancarios reales distintos (caso real 2026-09-11, Ferrocarril
// F0-260900334/SD SOLUTIONS: transferencia $1,563.26 pagada con 2 depósitos
// SPEI del mismo remitente, $1,483.32 + $79.94 — cada uno es un `BankMovement`
// separado con su propio `numeroAutorizacion`).
//
// Sin esto, `_elegirBancoRealPorMonto` caía a `candidatos[0]` y el llamador
// fijaba `debe` de la línea al depósito de ESE candidato solamente
// (`_debeFijoBanco`) — el otro depósito se perdía sin dejar rastro en la
// línea real de la póliza (seguía en Bancos/conciliación, solo no aquí).
//
// Requiere que TODOS los candidatos traigan `montoBancoReal` (si falta en
// alguno no se puede repartir con confianza) y que la suma calce dentro de la
// misma tolerancia generosa que `_elegirBancoRealPorMonto` (comisiones/
// redondeo). Si ya hay un match único exacto, no aplica (ese caso lo resuelve
// `_elegirBancoRealPorMonto` normalmente).
function _elegirBancoRealMultiple(candidatos, monto) {
  if (!candidatos || candidatos.length < 2) return null;
  if (candidatos.some(c => c.montoBancoReal == null)) return null;
  if (candidatos.some(c => Math.abs(c.montoBancoReal - monto) < 0.01)) return null;
  const suma = candidatos.reduce((s, c) => s + c.montoBancoReal, 0);
  const tolerancia = Math.max(10, monto * 0.05);
  if (Math.abs(suma - monto) > tolerancia) return null;
  return candidatos;
}

// Poliza.tipo interno (A,I,E,D,N,C,P) → TipoPol de CONTPAQi (1=Ingreso 2=Egreso 3=Diario)
const TIPO_POL_MAP = { I: '1', E: '2' };
const tipoPolContpaq = (tipo) => TIPO_POL_MAP[tipo] ?? '3';

// Póliza de Cobranza (tipo 'D' interno, concepto de `_construirConceptoCobranza`):
// en CONTPAQi va como Ingreso (columna C = 1) y su folio es el contador propio
// 01–99 (confirmado con el usuario 2026-10-13). Otras 'D' (Cierre IVA) siguen
// como Diario.
const esPolizaCobranza = (poliza) => poliza?.tipo === 'D' && /^Ingresos por Cobranza/.test(poliza.concepto || '');
const tipoPolExport = (poliza) => (esPolizaCobranza(poliza) ? '1' : tipoPolContpaq(poliza.tipo));

function userLabel(user) {
  return user?.nombre || user?.email || String(user?.dbId ?? 'sistema');
}

function validateBalance(movimientos) {
  if (!movimientos || movimientos.length === 0) return;
  let debe  = 0;
  let haber = 0;
  for (const m of movimientos) {
    debe  = Math.round((debe  + (Number(m.debe)  || 0)) * 100) / 100;
    haber = Math.round((haber + (Number(m.haber) || 0)) * 100) / 100;
  }
  if (debe === 0 && haber === 0) {
    throw new ValidationError('La póliza debe tener importes mayores a cero');
  }
  const diff = Math.abs(debe - haber);
  if (diff > 0.01) {
    throw new ValidationError(`La póliza no está balanceada. Debe: ${debe.toFixed(2)}, Haber: ${haber.toFixed(2)}, Diferencia: ${diff.toFixed(2)}`);
  }
}

async function list(filters) {
  return repo.findAll(filters);
}

async function getById(id) {
  const poliza = await repo.findById(id);
  if (!poliza) throw new NotFoundError('Póliza');
  return poliza;
}

async function create(data, user) {
  if (!data.tipo)      throw new ValidationError('El tipo de póliza es requerido (A, I, E, D, N, C, P)');
  if (!data.fecha)     throw new ValidationError('La fecha es requerida');
  if (!data.concepto)  throw new ValidationError('El concepto es requerido');
  if (!data.ejercicio) throw new ValidationError('El ejercicio es requerido');
  if (!data.periodo)   throw new ValidationError('El periodo es requerido');
  if (!data.rfc)       throw new ValidationError('El RFC es requerido');

  const d = new Date(data.fecha);
  if (d.getFullYear() !== Number(data.ejercicio) || d.getMonth() + 1 !== Number(data.periodo)) {
    throw new ValidationError(
      `La fecha ${data.fecha} no corresponde al ejercicio ${data.ejercicio} periodo ${data.periodo}`,
    );
  }

  validateBalance(data.movimientos);

  try {
    return await repo.create({ ...data, creadoPor: userLabel(user) });
  } catch (e) {
    if (e.name === 'SequelizeUniqueConstraintError') {
      throw new ValidationError('Ya existe una póliza con ese número para este tipo/período. Intenta de nuevo.');
    }
    throw e;
  }
}

async function update(id, data, user) {
  // La validación de estado ocurre DENTRO de la transacción (con lock) en el repo
  // para evitar race condition TOCTOU. Aquí solo validamos la lógica de negocio.
  const poliza = await repo.findById(id);
  if (!poliza) throw new NotFoundError('Póliza');
  if (poliza.estado !== 'borrador') throw new ValidationError('Solo se pueden editar pólizas en estado borrador');

  if (data.movimientos !== undefined) validateBalance(data.movimientos);

  const fechaCheck = data.fecha ?? poliza.fecha;
  const ejCheck    = data.ejercicio ?? poliza.ejercicio;
  const perCheck   = data.periodo   ?? poliza.periodo;
  if (fechaCheck && ejCheck && perCheck) {
    const d = new Date(fechaCheck);
    if (d.getFullYear() !== Number(ejCheck) || d.getMonth() + 1 !== Number(perCheck)) {
      throw new ValidationError(
        `La fecha ${fechaCheck} no corresponde al ejercicio ${ejCheck} periodo ${perCheck}`,
      );
    }
  }

  const updated = await repo.update(id, data);
  if (!updated) throw new NotFoundError('Póliza');
  await audit.registrar('editada', poliza, user, {
    detalle: { campos: Object.keys(data || {}), movimientos: Array.isArray(data?.movimientos) ? data.movimientos.length : undefined },
  });
  return updated;
}

async function cancel(id, user, motivo) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza)                        throw new NotFoundError('Póliza');
  if (poliza.estado === 'cancelada')  throw new ValidationError('La póliza ya está cancelada');
  if (poliza.estado === 'contabilizada' && user?.role !== 'admin') {
    throw new ForbiddenError('Solo un administrador puede cancelar pólizas contabilizadas');
  }
  // Traspasos C.P.: cancelar una contabilizada desvincula automáticamente los
  // BankMovement reales (bloque más abajo) — a diferencia de I/E/P, ese efecto
  // es sobre conciliación bancaria ya cerrada, no solo sobre el registro contable.
  // Se exige pasar primero por "Revertir a borrador" (mismo botón que ya usan I/E/P)
  // en vez de permitir el atajo admin de cancelar directo desde contabilizada.
  if (poliza.tipo === 'T' && poliza.estado === 'contabilizada') {
    throw new ValidationError(
      'Esta póliza de Traspasos ya está contabilizada. Revertí a borrador primero y después cancelá.',
    );
  }
  if ((poliza.tipo === 'B' || poliza.tipo === 'G') && poliza.estado === 'contabilizada') {
    throw new ValidationError(
      'Esta póliza ya está contabilizada. Revertí a borrador primero y después cancelá.',
    );
  }

  const result = await repo.cancel(id, {
    canceladoPor:       userLabel(user),
    canceladaAt:        new Date(),
    motivoCancelacion:  motivo || null,
  });
  if (!result) throw new NotFoundError('Póliza');
  await audit.registrar('cancelada', poliza, user, {
    estadoAnterior: poliza.estado, estadoNuevo: 'cancelada', motivo: motivo || null,
  });

  // Advertir si la póliza tenía movimientos de IVA PPD (IVA por cobrar/pagar).
  // Cancelar la póliza deja saldo fantasma en esa cuenta — se requiere asiento de reversa.
  let advertenciaIvaPpd = null;
  if (poliza.estado === 'contabilizada' && poliza.movimientos?.length > 0) {
    try {
      const reglasConPpd = await CfdiMappingRule.findAll({
        where: { cuentaIvaPPD: { [Op.ne]: null } },
        attributes: ['cuentaIvaPPD'],
        raw: true,
      });
      const codigosPpd = [...new Set(reglasConPpd.map(r => r.cuentaIvaPPD).filter(Boolean))];
      if (codigosPpd.length > 0) {
        const cuentasPpdRows = await AccountPlan.findAll({
          where: { codigo: { [Op.in]: codigosPpd } },
          attributes: ['id'],
          raw: true,
        });
        const idsPpd = new Set(cuentasPpdRows.map(c => c.id));
        const tieneIvaPpd = poliza.movimientos.some(m => idsPpd.has(m.cuentaId));
        if (tieneIvaPpd) {
          advertenciaIvaPpd =
            'Esta póliza contenía movimientos de IVA PPD (IVA por cobrar/pagar pendiente de reconocer). ' +
            'Debes crear un asiento de reversa manual para limpiar el saldo de esa cuenta y evitar ' +
            'diferencias en la DIOT y la balanza de comprobación.';
        }
      }
    } catch (_) { /* no bloquear la cancelación por error en advertencia */ }
  }

  // Traspasos C.P. (2026-08-25): cancelar la póliza también desvincula los
  // BankMovement que había relacionado 1-1 al generarla — mismo efecto que ya
  // tenía el botón "Revertir relación" del panel de Admin, ahora automático al
  // cancelar. NO afecta el flujo de cancelación de I/E/P (bloque acotado al final,
  // después de que el soft-delete ya se aplicó con éxito).
  let traspasosRevertidos = null;
  if (poliza.tipo === 'T') {
    const runIdPoliza = String(id);
    // revertirTraspasosInternos exige el MISMO userId que generó la relación (queda
    // en identificadoPor[].userId, ver _buildIdentificarOp) — no necesariamente el
    // usuario que está cancelando ahora. Se resuelve leyendo un movimiento cualquiera
    // ya relacionado con este runId, en vez de asumir que el canceller es el generador.
    const movRelacionado = await BankMovement.findOne(
      { 'traspasoInterno.runId': runIdPoliza },
      { identificadoPor: 1 },
    ).lean();
    const entradaGeneradora = movRelacionado?.identificadoPor
      ?.find(e => e.source === 'traspaso-interno' && e.runId === runIdPoliza);
    if (entradaGeneradora) {
      traspasosRevertidos = await traspasosInternosService.revertirTraspasosInternos(runIdPoliza, entradaGeneradora.userId);
    }
  }

  // Compensaciones Bancarias / Intereses Ganados (2026-08-27): mismo criterio que
  // Traspasos arriba — cancelar la póliza desvincula los BankMovement que
  // identificó al generarla. Sin campo puntero como `traspasoInterno.runId` (acá no
  // hay contraparte 1-1): se busca directo dentro de `identificadoPor` por source+runId.
  let compensacionesInteresesRevertidos = null;
  if (poliza.tipo === 'B' || poliza.tipo === 'G') {
    const runIdPoliza = String(id);
    const movRelacionado = await BankMovement.findOne(
      { identificadoPor: { $elemMatch: { source: 'compensacion-interes-bancario', runId: runIdPoliza } } },
      { identificadoPor: 1 },
    ).lean();
    const entradaGeneradora = movRelacionado?.identificadoPor
      ?.find(e => e.source === 'compensacion-interes-bancario' && e.runId === runIdPoliza);
    if (entradaGeneradora) {
      compensacionesInteresesRevertidos = await compensacionesInteresesService.revertirCompensacionesIntereses(runIdPoliza, entradaGeneradora.userId);
    }
  }

  const resultPlain = typeof result?.toJSON === 'function' ? result.toJSON() : result;
  return { ...resultPlain, advertenciaIvaPpd, traspasosRevertidos, compensacionesInteresesRevertidos };
}

/**
 * Lista TODAS las pólizas en borrador del rfc/ejercicio/periodo — sin el tope
 * de 100 que aplica `list()` (paginado, para la tabla) — para alimentar el
 * modal de selección de "Cancelar todas". Mismo alcance/where que usa
 * `cancelarTodas` para poder cancelar exactamente lo que aquí se muestra.
 *
 * `soloCobranza` separa estrictamente Ingreso de Cobranza (a diferencia del
 * filtro homónimo de `list()`, que solo incluye cuando es true y no excluye
 * nada cuando es false/undefined): true = solo pólizas con algún movimiento
 * de Pago (tipo_comprobante='P'); false = solo pólizas SIN ninguno (para que
 * el modal de "Cancelar todas" en Pólizas de Ingreso no se mezcle con las de
 * Cobranza, y viceversa); undefined = sin filtro (todas).
 */
async function listBorradorCandidatas({ rfc, ejercicio, periodo, soloCobranza }) {
  if (!rfc)       throw new ValidationError('RFC requerido');
  if (!ejercicio) throw new ValidationError('Ejercicio requerido');
  if (!periodo)   throw new ValidationError('Periodo requerido');

  const where = { rfc, ejercicio: Number(ejercicio), periodo: Number(periodo), estado: 'borrador' };
  const SUBQUERY_POLIZAS_PAGO = `(SELECT DISTINCT poliza_id FROM poliza_movimientos WHERE tipo_comprobante = 'P')`;
  if (soloCobranza === true || soloCobranza === 'true') {
    where.id = { [Op.in]: sequelize.literal(SUBQUERY_POLIZAS_PAGO) };
  } else if (soloCobranza === false || soloCobranza === 'false') {
    where.id = { [Op.notIn]: sequelize.literal(SUBQUERY_POLIZAS_PAGO) };
    // Mismo criterio que list() en poliza.repository.js: las de tipo T
    // (Traspaso) ni B/G (Compensaciones/Intereses Ganados, 2026-08-27)
    // pertenecen a Ingreso ni a Cobranza.
    where.tipo = { [Op.notIn]: ['T', 'B', 'G'] };
  }

  const polizas = await Poliza.findAll({
    where,
    attributes: ['id', 'tipo', 'numero', 'concepto', 'fecha'],
    order: [['fecha', 'DESC'], ['tipo', 'ASC'], ['numero', 'DESC']],
  });
  return polizas;
}

/**
 * Cancela las pólizas en estado 'borrador' del rfc/ejercicio/periodo indicado
 * (mismo alcance que usa el resto de la pantalla de Pólizas para
 * generar/exportar). Deliberadamente excluye 'contabilizada' y 'cancelada' —
 * las contabilizadas requieren el permiso de admin y se cancelan una por una
 * desde su propio modal, no en bulk.
 *
 * Si polizaIds viene con elementos, solo cancela esas (selección manual desde
 * el modal de "Cancelar todas"); si no, cancela todas las de borrador del
 * periodo (comportamiento previo).
 *
 * Reutiliza `cancel()` por cada póliza (misma validación, mismo aviso de IVA
 * PPD) en vez de duplicar la lógica — un error en una póliza no detiene las
 * demás.
 *
 * Devuelve: { canceladas: number, errores: [{ polizaId, numero, tipo, error }] }
 */
async function cancelarTodas({ rfc, ejercicio, periodo, polizaIds }, user, motivo) {
  if (!rfc)       throw new ValidationError('RFC requerido');
  if (!ejercicio) throw new ValidationError('Ejercicio requerido');
  if (!periodo)   throw new ValidationError('Periodo requerido');

  const where = { rfc, ejercicio: Number(ejercicio), periodo: Number(periodo), estado: 'borrador' };
  // Selección manual desde el modal — si no viene, se cancelan todas las de borrador.
  if (Array.isArray(polizaIds) && polizaIds.length) {
    where.id = polizaIds;
  }

  const polizas = await Poliza.findAll({
    where,
    attributes: ['id', 'numero', 'tipo'],
  });

  let canceladas = 0;
  const errores = [];
  for (const p of polizas) {
    try {
      await cancel(p.id, user, motivo);
      canceladas++;
    } catch (err) {
      errores.push({ polizaId: p.id, numero: p.numero, tipo: p.tipo, error: err.message });
    }
  }

  return { canceladas, errores, total: polizas.length };
}

// Códigos de cuenta bancaria real (destino del reemplazo) — un movimiento que
// YA quedó en una de estas cuentas no se vuelve a tocar.
const CODIGOS_CUENTA_BANCO_REAL = new Set(Object.values(BANCO_A_CODIGO_CUENTA));

// Cuentas genéricas/placeholder (ver seed-account-plan.js) — un movimiento que
// siga en alguna de estas después del cruce automático se reporta como
// "pendiente" para que el usuario lo resuelva a mano (ver `resolverCuentasBanco`).
const CODIGOS_CUENTA_PUENTE = new Set(['1101010003', '1102010004', '1102011005']);

// "Bancos por identificar" — la cuenta puente específica para transferencias
// (nunca Caja), usada como fallback en Traspasos C.P. cuando el banco no
// tiene cuenta dedicada en BANCO_A_CODIGO_CUENTA (ver generarYGuardarTraspasos).
const CODIGO_CUENTA_PUENTE_BANCOS = '1102011005';

// Cobros de otra sucursal sin depósito real ligado: Efectivo (y lo demás) a
// Caja por identificar; TARJETA a Caja (2026-11-10, pedido del usuario).
const CODIGO_CUENTA_CAJA_POR_IDENTIFICAR = '1101010003';
const CODIGO_CUENTA_CAJA_TARJETA_COS     = '1101010001';

/**
 * Reemplaza, en los movimientos de la póliza, la cuenta genérica ("Bancos por
 * identificar") por la cuenta bancaria real — usando el mismo cruce
 * (`construirVerdadBancaria`) que ya usa el export CONTPAQ, pero persistido
 * en `poliza_movimientos.cuenta_id` en vez de calculado solo al exportar.
 * Cobertura parcial (~59%, ver docstring de `construirVerdadBancaria`): los
 * movimientos sin cruce posible (sin `cfdiUuid`, o sin `erpLinks` en su
 * `BankMovement`) se quedan con la cuenta que ya tenían — no es un error,
 * quedan disponibles para el reemplazo manual (`reemplazarCuenta`).
 */
async function _resolverCuentasBancoReal(poliza) {
  const verdadBancaria = await construirVerdadBancaria(
    poliza.movimientos.map(m => ({ cfdiUuid: m.cfdiUuid, serie: m.serie })),
    poliza.rfc,
    poliza.fecha,
  );
  if (verdadBancaria.size === 0) return [];

  const actualizaciones = [];
  for (const m of poliza.movimientos) {
    if (!m.cfdiUuid) continue;
    if (CODIGOS_CUENTA_BANCO_REAL.has(m.cuenta?.codigo)) continue; // ya es cuenta real
    // Solo debe tocar cuentas GENÉRICAS/puente ("Bancos por identificar" y
    // similares, ver docstring arriba) — sin este guard, cualquier movimiento
    // con el mismo cfdiUuid que SÍ tuviera un depósito ligado se reasignaba,
    // incluyendo Clientes/IVA-PPD/Ingresos de la Venta a Crédito original
    // (comparten cfdiUuid con el Pago que la liquida después). Caso real
    // confirmado 2026-08-17: Puerto Escondido, PAZCUAL HERNANDEZ CORTES
    // O0-260800130 (Reg 6 — Venta PPD) — sus 3 líneas (Cargo Clientes, Abono
    // IVA-PPD, Abono Ingresos) terminaron las 3 en la cuenta de BBVA Bancomer
    // solo porque esa factura eventualmente se cobró por transferencia.
    if (!CODIGOS_CUENTA_PUENTE.has(m.cuenta?.codigo)) continue;
    // Refuerzo explícito (2026-08-17, a petición del usuario): las líneas de
    // Crédito (PPD) NUNCA deben pasar por este cruce — la Venta a Crédito se
    // liquida con un Pago (P) aparte más adelante, que es el que de verdad
    // tiene el depósito bancario; la Venta original no debe tocarse aunque
    // comparta cfdiUuid con ese Pago.
    if (m.metodoPago === 'PPD') continue;
    // Efectivo (01) y Tarjeta (04/28) NUNCA se reasignan al banco real —
    // una Factura Global agrupa ~150 tickets con formas de pago mixtas bajo
    // un solo cfdiUuid; si la Transferencia de esa FG está ligada a Banamex,
    // sin este filtro todos los movimientos (Efectivo y Tarjeta incluidos)
    // se irían a Banamex en lugar de quedar en CAJA/BANCOS genérico.
    if (['01', '04', '28'].includes(m.formaPago)) continue;
    const info = verdadBancaria.get(m.cfdiUuid.toUpperCase());
    if (info?.cuentaBanco?.id) {
      actualizaciones.push({ movimientoId: m.id, cuentaId: info.cuentaBanco.id });
    }
  }
  return actualizaciones;
}

/**
 * Corre el cruce automático de cuentas de banco (`_resolverCuentasBancoReal`)
 * y lo persiste, sin cambiar el estado de la póliza. Pensado como paso previo
 * a `contabilizar` desde el frontend: primero resuelve lo que se puede
 * automáticamente, y devuelve agrupado lo que quedó en cuenta puente para que
 * el usuario decida manualmente (modal) antes de confirmar la contabilización.
 */
/**
 * Corre `_resolverCuentasBancoReal` y persiste — compartido por
 * `resolverCuentasBanco` (modal al contabilizar) y `exportContpaqXlsx`
 * (para que el Excel y lo guardado en la póliza siempre coincidan). No
 * revalida estado — quien llama decide si aplica (cualquier estado excepto
 * 'cancelada' es seguro: cambiar la cuenta no altera debe/haber).
 */
async function _resolverYPersistirCuentasBanco(poliza) {
  const actualizacionesCuenta = await _resolverCuentasBancoReal(poliza);
  if (actualizacionesCuenta.length === 0) return { poliza, actualizados: 0 };
  await repo.actualizarCuentasMovimientos(poliza.id, actualizacionesCuenta);
  return { poliza: await repo.findByIdLight(poliza.id), actualizados: actualizacionesCuenta.length };
}

async function resolverCuentasBanco(id) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza)                      throw new NotFoundError('Póliza');
  if (poliza.estado !== 'borrador') throw new ValidationError('Solo se pueden resolver cuentas en pólizas en borrador');

  const { poliza: actualizada, actualizados } = await _resolverYPersistirCuentasBanco(poliza);

  const pendientesMap = new Map();
  for (const m of actualizada.movimientos) {
    const codigo = m.cuenta?.codigo;
    if (!codigo || !CODIGOS_CUENTA_PUENTE.has(codigo)) continue;
    const prev = pendientesMap.get(m.cuentaId) ?? {
      cuentaId: m.cuentaId, codigo, nombre: m.cuenta.nombre, cantidadLineas: 0, monto: 0,
    };
    prev.cantidadLineas += 1;
    prev.monto = parseFloat((prev.monto + Number(m.debe || 0) + Number(m.haber || 0)).toFixed(2));
    pendientesMap.set(m.cuentaId, prev);
  }

  return { actualizados, pendientes: [...pendientesMap.values()] };
}

/**
 * Resuelve, para los CFDIs cuyo movimiento bancario se acaba de identificar
 * (ver `setErpIds` en bank.service.js), cualquier línea de póliza que siga en
 * cuenta puente para ese mismo `cfdiUuid` — sin importar si la póliza ya está
 * en borrador o contabilizada (cambiar la cuenta no altera el cuadre, solo
 * corrige la clasificación). No toca pólizas canceladas.
 *
 * Llamado desde el módulo de bancos justo después de guardar `erpLinks`, para
 * que la cuenta puente se resuelva sola en el momento en que se concilia el
 * banco, sin que el usuario tenga que volver a la póliza.
 *
 * @param {string[]} uuids       — folioFiscal de los CFDIs recién vinculados
 * @param {string}   bancoNombre — `BankMovement.banco` (ver BANCO_A_CODIGO_CUENTA)
 * @returns {Promise<number>} cantidad de líneas actualizadas
 */
async function resolverCuentasPorCfdisIdentificados(uuids, bancoNombre) {
  const codigoCuentaBanco = BANCO_A_CODIGO_CUENTA[bancoNombre];
  if (!codigoCuentaBanco || !uuids?.length) return 0;

  const cuentaBanco = await AccountPlan.findOne({ where: { codigo: codigoCuentaBanco }, attributes: ['id'] });
  if (!cuentaBanco) return 0;

  const uuidsUpper = [...new Set(uuids.filter(Boolean).map(u => u.toUpperCase()))];
  if (uuidsUpper.length === 0) return 0;

  const movimientos = await PolizaMovimiento.findAll({
    where: { cfdiUuid: { [Op.in]: uuidsUpper } },
    include: [
      { model: AccountPlan, as: 'cuenta', attributes: ['codigo'] },
      { model: Poliza, as: 'poliza', attributes: ['id', 'estado'] },
    ],
  });

  const porPoliza = new Map();
  for (const m of movimientos) {
    if (m.poliza?.estado === 'cancelada') continue;
    if (!CODIGOS_CUENTA_PUENTE.has(m.cuenta?.codigo)) continue;
    // Efectivo (01) y Tarjeta (04/28) no se remapean al banco real — igual
    // que se quitó el override de verdadBancaria en el export (2026-08-14).
    // Una FG agrupa ~150 tickets con formas de pago mixtas bajo un solo UUID;
    // remapear por UUID completo pierde esa distinción y manda Efectivo a
    // Bancos y Tarjeta al banco específico cuando deben quedar en CAJA/BANCOS
    // genérico. Solo Transferencias (y formas de pago sin código específico)
    // se remapean al banco real confirmado (confirmado con el usuario 2026-08-15).
    if (['01', '04', '28'].includes(m.formaPago)) continue;
    if (!porPoliza.has(m.polizaId)) porPoliza.set(m.polizaId, []);
    porPoliza.get(m.polizaId).push({ movimientoId: m.id, cuentaId: cuentaBanco.id });
  }

  let total = 0;
  for (const [polizaId, actualizaciones] of porPoliza) {
    await repo.actualizarCuentasMovimientos(polizaId, actualizaciones);
    total += actualizaciones.length;
  }
  return total;
}

async function contabilizar(id, user) {
  // findByIdLight: sólo PostgreSQL, sin consulta cruzada a MongoDB
  const poliza = await repo.findByIdLight(id);
  if (!poliza)                      throw new NotFoundError('Póliza');
  if (poliza.estado !== 'borrador') throw new ValidationError('Solo se pueden contabilizar pólizas en borrador');
  if (!poliza.movimientos?.length)  throw new ValidationError('La póliza no tiene movimientos');

  const _cuentasFaltantes = poliza.movimientos.filter(m => m.cuentaFaltante || m.cuentaId == null).length;
  if (_cuentasFaltantes > 0) {
    throw new ValidationError(
      `No se puede contabilizar: ${_cuentasFaltantes} movimiento(s) sin cuenta contable asignada. ` +
      `Edita la póliza y asigna las cuentas faltantes antes de contabilizar.`,
    );
  }

  validateBalance(poliza.movimientos.map(m => ({ debe: m.debe, haber: m.haber })));

  // Antes de contabilizar: reemplazar cuenta genérica de banco por la cuenta
  // real donde se identificó el depósito (ver `_resolverCuentasBancoReal`).
  // No afecta el cuadre (mismo movimiento, solo cambia la cuenta) — se hace
  // antes de `validateBalance` conceptualmente, pero como no altera debe/haber
  // no hace falta revalidar.
  const actualizacionesCuenta = await _resolverCuentasBancoReal(poliza);
  if (actualizacionesCuenta.length > 0) {
    await repo.actualizarCuentasMovimientos(id, actualizacionesCuenta);
  }

  const updated = await repo.setEstado(id, 'contabilizada', {
    contabilizadoPor: userLabel(user),
    contabilizadaAt:  new Date(),
  });
  await audit.registrar('contabilizada', poliza, user, {
    estadoAnterior: 'borrador', estadoNuevo: 'contabilizada',
    detalle: actualizacionesCuenta.length ? { cuentasBancoResueltas: actualizacionesCuenta.length } : null,
  });
  return updated;
}

/**
 * Reemplazo manual: cambia todas las líneas de la póliza que usan
 * `cuentaPuenteId` por `cuentaDestinoId`. Pensado para resolver a mano el
 * resto de los casos que `_resolverCuentasBancoReal` no pudo cruzar
 * automáticamente al contabilizar.
 */
async function reemplazarCuenta(id, { cuentaPuenteId, cuentaDestinoId }, user) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza) throw new NotFoundError('Póliza');
  if (poliza.estado === 'cancelada') throw new ValidationError('No se puede modificar una póliza cancelada');
  if (!cuentaPuenteId || !cuentaDestinoId) {
    throw new ValidationError('cuentaPuenteId y cuentaDestinoId son requeridos');
  }
  if (Number(cuentaPuenteId) === Number(cuentaDestinoId)) {
    throw new ValidationError('La cuenta destino debe ser distinta de la cuenta puente');
  }

  const destino = await AccountPlan.findByPk(cuentaDestinoId);
  if (!destino) throw new ValidationError('Cuenta destino no encontrada en el catálogo');

  const afectados = await repo.reemplazarCuentaEnPoliza(id, cuentaPuenteId, cuentaDestinoId);
  await audit.registrar('cuenta_reemplazada', poliza, user, {
    detalle: { cuentaPuenteId: Number(cuentaPuenteId), cuentaDestinoId: Number(cuentaDestinoId), cuentaDestino: destino.codigo, afectados },
  });
  return { afectados, poliza: await repo.findByIdLight(id) };
}

async function revertir(id, user, motivo, revertirCuentas = true) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza)                           throw new NotFoundError('Póliza');
  if (poliza.estado !== 'contabilizada') throw new ValidationError('Solo se pueden revertir pólizas contabilizadas');

  // Deshace el cruce banco-real (automático o manual) que se hizo al
  // contabilizar — la póliza vuelve a quedar exactamente como estaba antes.
  // Opcional (default true): el usuario puede optar por conservar el cruce
  // ya resuelto si solo revierte para corregir algo distinto.
  if (revertirCuentas) {
    await repo.restaurarCuentasAnteriores(id);
  }

  const updated = await repo.setEstado(id, 'borrador', {
    revertidoPor:    userLabel(user),
    revertidaAt:     new Date(),
    motivoReversion: motivo || null,
  });
  await audit.registrar('revertida', poliza, user, {
    estadoAnterior: 'contabilizada', estadoNuevo: 'borrador', motivo: motivo || null,
    detalle: { revertirCuentas },
  });
  return updated;
}

async function reporteDescuadradas(filters) {
  if (!filters.rfc) throw new ValidationError('RFC requerido');
  return repo.findDescuadradas(filters);
}

/**
 * Genera el XML de Pólizas para el SAT (PolizasPeriodo_v1_3.xsd).
 * Solo incluye pólizas con estado 'contabilizada'.
 */
async function generarXmlSat({ rfc, ejercicio, periodo, tipoSolicitud = 'AF', numOrden, numTramite }) {
  if (!rfc)       throw new ValidationError('RFC requerido');
  if (!ejercicio) throw new ValidationError('Ejercicio requerido');
  if (!periodo)   throw new ValidationError('Periodo requerido');

  const polizas = await repo.findAllContabilizadas({ rfc, ejercicio: Number(ejercicio), periodo: Number(periodo) });

  const mes = String(Number(periodo)).padStart(2, '0');

  const esc = (s) => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const fmt2 = (n) => Number(n || 0).toFixed(2);

  const polizasXml = polizas.map(p => {
    const transacciones = (p.movimientos || []).map(m => {
      const numCta = m.cuenta?.codigo ?? String(m.cuentaId ?? '');
      const desCta = m.cuenta?.nombre ?? '';
      let transpXml = `      <BCE:Transaccion NumCta="${esc(numCta)}" DesCta="${esc(desCta)}" Concepto="${esc(m.concepto)}" Debe="${fmt2(m.debe)}" Haber="${fmt2(m.haber)}">`;
      if (m.cfdiUuid && m.rfcTercero) {
        transpXml += `\n        <BCE:CompNal UUID_CFDI="${esc(m.cfdiUuid)}" RFC="${esc(m.rfcTercero)}" MontoTotal="${fmt2(Number(m.debe) || Number(m.haber))}" Moneda="MXN"/>`;
        transpXml += '\n      </BCE:Transaccion>';
      } else {
        transpXml += '</BCE:Transaccion>';
      }
      return transpXml;
    }).join('\n');

    const numPol  = p.folio || String(p.numero);
    // El SAT solo acepta I,E,D,N,C (PolizasPeriodo_v1_3.xsd) — los tipos internos
    // sin equivalente directo (A=Apertura, T=Traspasos, B=Compensaciones,
    // G=Intereses Ganados) se mapean a D (Diario). Bug preexistente arreglado
    // 2026-08-27: T nunca se mapeaba, así que una póliza de Traspasos ya
    // contabilizada generaba un XML con Tipo="T" inválido para el SAT.
    const TIPOS_SAT_VALIDOS = new Set(['I', 'E', 'D', 'N', 'C']);
    const tipoSat = TIPOS_SAT_VALIDOS.has(p.tipo) ? p.tipo : 'D';
    return `    <BCE:Poliza NumUnIdenPol="${esc(numPol)}" Fecha="${p.fecha}" Concepto="${esc(p.concepto)}" Tipo="${esc(tipoSat)}">\n${transacciones}\n    </BCE:Poliza>`;
  }).join('\n');

  const attrs = [
    `xmlns:BCE="http://www.sat.gob.mx/esquemas/ContabilidadE/1_3/PolizasPeriodo"`,
    `xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"`,
    `xsi:schemaLocation="http://www.sat.gob.mx/esquemas/ContabilidadE/1_3/PolizasPeriodo http://www.sat.gob.mx/esquemas/ContabilidadE/1_3/PolizasPeriodo/PolizasPeriodo_1_3.xsd"`,
    `Version="1.3"`,
    `TipoSolicitud="${esc(tipoSolicitud)}"`,
    ...(numOrden  ? [`NumOrden="${esc(numOrden)}"`]  : []),
    ...(numTramite ? [`NumTramite="${esc(numTramite)}"`] : []),
    `Mes="${mes}"`,
    `Anio="${Number(ejercicio)}"`,
    `RFC="${esc(rfc)}"`,
  ].join(' ');

  return `<?xml version="1.0" encoding="UTF-8"?>\n<BCE:Polizas ${attrs}>\n${polizasXml}\n</BCE:Polizas>`;
}

/**
 * Genera y contabiliza la póliza de cierre de IVA Trasladado para el período.
 * Mueve el saldo acreedor neto de 2104010001 (IVA Trasladado) a 2106020001 (IVA Por Pagar).
 */
async function generarCierreIVA({ rfc, ejercicio, periodo, user }) {
  if (!rfc)       throw new ValidationError('RFC requerido');
  if (!ejercicio) throw new ValidationError('Ejercicio requerido');
  if (!periodo)   throw new ValidationError('Periodo requerido');

  const ej = Number(ejercicio);
  const pe = Number(periodo);

  // Verificar que no exista ya una póliza de cierre IVA para el período
  const existente = await Poliza.findOne({
    where: { rfc, ejercicio: ej, periodo: pe, tipo: 'D', concepto: { [Op.like]: '%Cierre IVA%' } },
  });
  if (existente) {
    throw new ValidationError(`Ya existe una póliza de cierre IVA para este período (ID: ${existente.id}). Reviértela antes de generar una nueva.`);
  }

  // Cuentas contables requeridas
  const [ctaIVA, ctaPagar] = await Promise.all([
    AccountPlan.findOne({ where: { codigo: '2104010001' }, attributes: ['id'], raw: true }),
    AccountPlan.findOne({ where: { codigo: '2106020001' }, attributes: ['id'], raw: true }),
  ]);
  if (!ctaIVA)    throw new ValidationError('Cuenta 2104010001 (IVA Trasladado) no encontrada en el catálogo');
  if (!ctaPagar)  throw new ValidationError('Cuenta 2106020001 (IVA Por Pagar) no encontrada en el catálogo');

  // Sumar movimientos de IVA Trasladado de todas las pólizas contabilizadas del período
  const polizasPeriodo = await Poliza.findAll({
    where: { rfc, ejercicio: ej, periodo: pe, estado: 'contabilizada' },
    attributes: ['id'],
    raw: true,
  });
  if (!polizasPeriodo.length) {
    throw new ValidationError('No hay pólizas contabilizadas en el período — contabiliza primero los asientos del período');
  }

  const ids = polizasPeriodo.map(p => p.id);
  const movs = await PolizaMovimiento.findAll({
    where:      { polizaId: { [Op.in]: ids }, cuentaId: ctaIVA.id },
    attributes: ['debe', 'haber'],
    raw:        true,
  });

  const totalDebe  = movs.reduce((s, m) => Math.round((s + Number(m.debe  || 0)) * 100) / 100, 0);
  const totalHaber = movs.reduce((s, m) => Math.round((s + Number(m.haber || 0)) * 100) / 100, 0);
  const netIVA     = Math.round((totalHaber - totalDebe) * 100) / 100;

  if (Math.abs(netIVA) <= 0.01) {
    throw new ValidationError(
      `IVA Trasladado con saldo cero (${netIVA.toFixed(2)}) — no hay cierre que generar. ` +
      `(Debe: ${totalDebe.toFixed(2)}, Haber: ${totalHaber.toFixed(2)})`,
    );
  }
  if (netIVA < 0) {
    throw new ValidationError(
      `IVA Trasladado con saldo DEUDOR (${netIVA.toFixed(2)}): hay más cancelaciones/débitos ` +
      `que IVA trasladado cobrado en el período. Revisa los movimientos de la cuenta 2104010001 ` +
      `antes de generar el cierre. (Debe: ${totalDebe.toFixed(2)}, Haber: ${totalHaber.toFixed(2)})`,
    );
  }

  // Último día del período como fecha de la póliza
  const lastDay = new Date(ej, pe, 0).toISOString().slice(0, 10);
  const mesStr  = String(pe).padStart(2, '0');

  const poliza = await create({
    tipo:      'D',
    fecha:     lastDay,
    concepto:  `Cierre IVA Trasladado ${ej}-${mesStr}`,
    ejercicio: ej,
    periodo:   pe,
    rfc,
    movimientos: [
      { orden: 1, cuentaId: ctaIVA.id,   concepto: `Cierre IVA Trasladado ${ej}-${mesStr}`, debe: netIVA,  haber: 0       },
      { orden: 2, cuentaId: ctaPagar.id, concepto: `IVA Por Pagar ${ej}-${mesStr}`,         debe: 0,       haber: netIVA  },
    ],
  }, user);

  // Contabilizar automáticamente
  await contabilizar(poliza.id, user);
  const polizaFinal = await repo.findById(poliza.id);

  return { poliza: polizaFinal, netIVA, totalDebe, totalHaber };
}

// c_FormaPago del SAT que corresponde a "Transferencia electrónica de fondos".
// Es el caso del subcódigo CONTPAQi 21 (COBROS DE VENTAS PUE CON FORMA DE PAGO
// TRANSFERENCIA) — el resto de formas de pago (efectivo, cheque, tarjeta) usan
// la MISMA cuenta de Bancos (1102011005) pero no llevan ese subcódigo, por eso
// la agrupación también separa por formaPago y no solo por cuenta.
const FORMA_PAGO_TRANSFERENCIA = '03';
// c_FormaPago SAT para "Cheque nominativo" — igual que Transferencia, se
// desglosa siempre por CFDI y solo se agrupa cuando comparte el mismo número
// de autorización/referencia real ligado en Bancos (confirmado con el usuario
// 2026-07-24; ver bloque de detalle en `consolidarCargos`).
const FORMA_PAGO_CHEQUE = '02';

// c_FormaPago SAT → etiqueta para las líneas consolidadas de Efectivo/Tarjeta
// (Transferencia y Cheque nunca llegan aquí — se desglosan individual, ver
// `consolidarCargos`). formaPago sin mapear (distinto de estos cuatro) cae al
// bucket genérico de siempre (sin etiqueta), confirmado con el usuario contra
// un export real donde Efectivo y Tarjeta salen en cuentas/líneas separadas.
// 'SF'/'PTS': sentinels cortos (no un claveSat SAT real, esos son siempre
// numéricos de 2 dígitos) que cfdi-mapping.service.js pone en `formaPago`
// cuando el split del Cargo por forma de pago real (2026-08-06) detecta que
// una porción del cobro es Saldo a Favor o Puntos/Club Tuberos — sin esto,
// esa línea (que ya va a su cuenta dedicada, 2103090001/2103090002, nunca a
// Caja/Bancos) se etiquetaría con el formaPago ORIGINAL del CFDI completo,
// mostrando p.ej. "Depósitos consolidados (Efectivo)" en una cuenta que en
// realidad es de Saldo a Favor.
const LABEL_FORMA_PAGO_CONSOLIDADO = { '01': 'EFECTIVO', '04': 'TARJETA', '28': 'TARJETA', 'SF': 'SF', 'PTS': 'PUNTOS' };

// Cuentas cuyo abono en una Devolución/Cancelación SÍ debe mostrarse — a
// diferencia de un reembolso real en efectivo/banco (que se oculta, ver
// `esAjusteContadoMov`/`bloquesAjustesContado`), estas dos representan algo
// que el cliente sigue "debiendo o teniendo a favor", no dinero que salió:
//   - Saldo a favor (Anticipos Otros / monedero Club Tuberos) o su IVA
//     diferido — se crea un pasivo que el cliente puede usar después.
//   - Clientes (CxC) — la NC en realidad ajusta una venta A CRÉDITO (nunca
//     cobrada): el "abono" es la reducción de esa cuenta por cobrar, no un
//     reembolso — confirmado con el usuario: "cuando sean DEV a crédito debe
//     estar el asiento completo no solo los cargos".
const CUENTAS_SALDO_FAVOR = new Set(['2103090001', '2103090002', '2104010002']);
const CUENTAS_CLIENTES    = new Set(['1103010001', '1103010002']);
// Caja por identificar (1101010003): cuenta puente para NCs "CANCELACION-
// refacturación" (Serie=CANCELACION en documentosRelacionados) — no es un
// reembolso real en efectivo/banco, es una cancelación de facturación sin
// movimiento de dinero real. Confirmado con el usuario 2026-07-17: su abono
// SÍ debe mostrarse (a diferencia de un reembolso real, que se oculta).
// NOTA 2026-07-17: Caja por identificar (1101010003, cuenta puente de las NCs
// "CANCELACION-refacturación") se probó primero incluida aquí para que su
// abono SÍ se mostrara — el usuario revirtió esa decisión: en el reporte
// CONTPAQ, una CANCELACION debe mostrar SIEMPRE solo sus 2 cargos
// (Devoluciones+IVA), nunca su abono, sin importar si tiene o no una
// refacturación pareja. Por eso NO se agrega 1101010003 a este set.
const esAbonoSaldoFavor = (m) => CUENTAS_SALDO_FAVOR.has(m.cuenta?.codigo) || CUENTAS_CLIENTES.has(m.cuenta?.codigo);

// "OPA" = anticipo (confirmado por el usuario). Aplica a CUALQUIER regla de
// anticipo — recepción (Reg 22, 22A, 22-0, 22C-DESC, "Recepción Anticipo por
// Descripción", etc.) y también aplicación/cierre ("Factura Final Anticipo",
// Reg 22C/22C-0 con formaPago 30) — el usuario confirmó que el 22 va en todo
// movimiento de anticipo aunque ya se haya aplicado/usado, no solo al recibirlo.
// BUG CORREGIDO 2026-09-07 (caso real CONSTRUCASA): "Reg TO-EGR-16/-0 — NC
// Egreso ERP ... (cancela CxC)" es la MISMA familia de ajuste que Reg 23
// (Aplicación de Anticipo, cancela Anticipos vs Clientes) — mismo `_fetchNotasCreditoParaFusion`
// que ahora sí las trae al lote — pero su nombre dice "Egreso", no
// "Anticipo", así que `esReglaAnticipo` no las reconocía y caían al bucket
// genérico "Depósitos consolidados" en vez de su propia línea individual
// (perdiendo la trazabilidad de a qué venta/anticipo pertenecen).
const esReglaAnticipo = (reglaNombre) => /anticipo/i.test(reglaNombre || '') || /^reg to-egr/i.test(reglaNombre || '');

// Distingue "Recepción" (aún no se ha usado — Reg 22, 22A, 22-0, 22C-DESC,
// "Recepción Anticipo por Descripción") de "Factura Final"/aplicación/cierre
// (Reg 22B, 22C, 22C-0 — el anticipo ya se ocupó). Confirmado con el usuario:
// solo los de Recepción deben salir individuales al final; los ya aplicados
// siguen consolidados como cualquier otro cargo normal.
const esRecepcionAnticipo = (reglaNombre) => /recepci[oó]n/i.test(reglaNombre || '');

// Ventas con descuento (Reg 14/14A/15/15A/16/16A/6B/6C/6D, etc.) — únicas
// reglas de Ingreso donde "descuento" aparece en el nombre; su cargo usa la
// MISMA cuenta de Caja/Bancos que una venta normal, así que hoy se mezclan
// indistinguibles dentro de "Depósitos consolidados".
// Excluye las reglas "CC-CAN-D-*" (ej. "NC Cancelación Descuento 16%
// Efectivo") -- son Notas de Crédito de Cancelación cuyo nombre también
// menciona "descuento" (describe la tasa/mecánica fiscal, no el tipo de
// ajuste), y sin esta exclusión ganaban la prioridad sobre Devolución/
// Cancelación, cayendo siempre en la categoría "descuento" genérica y
// perdiendo el sufijo CANCELACION-REFACTURACION/CANCELACION-DEV/CAC
// (encontrado 2026-07-23 al validar el export real de una CC-CAN-D-16-EF).
const esVentaConDescuento = (reglaNombre) => /descuento/i.test(reglaNombre || '') && !/cancelaci[oó]n/i.test(reglaNombre || '');

// Club Tuberos identificado por texto literal en la descripción/concepto del
// CFDI (confirmado por el usuario) — independiente de la detección por
// `documentosRelacionados.Serie==='BCT'` que alimenta `tipoOrigen` (esa nunca
// ha disparado en Ingresos hasta ahora; esta es la señal que sí aplica aquí).
const esClubTuberosPorDescripcion = (concepto) => /club\s*tuberos/i.test(concepto || '');

// Devolución (incluye "Cancelación" — el seed ya trata cancelación de precio
// como devolución, confirmado con el usuario) y Bonificación genérica (no
// Club Tuberos) — señal por `tipoOrigen` (más confiable) o por el concepto
// del CFDI, mismo patrón que `esClubTuberosPorDescripcion`.
const esDevolucionOCancelacion = (m) =>
  /devoluci[oó]n|cancelaci[oó]n/i.test(m.tipoOrigen || '') || /devoluci[oó]n/i.test(m.concepto || '');
const esBonificacionGenerica = (m) =>
  /bonificaci[oó]n/i.test(m.tipoOrigen || '') || /bonificaci[oó]n/i.test(m.concepto || '');

// Categoría por el marcador del ajuste en el concepto de una NC (tipo E):
// "BCT", "BON-314117", "IVA - DEV-058354"… Desde 2026-10-13 una NC SAT
// completa lleva en el concepto el marcador del ERP (ver
// `documentosRelacionadosConcepto` en cfdi-mapping.service.js) en vez de la
// descripción del producto, y sin `tipoOrigen` propio — sin esto el export ya
// no la reconocía como Club Tuberos/Bonificación/Devolución (casos reales 12-oct
// Puerto O0-261000319 y Ferrocarril F0-261000208: sus Cargos Bonificación+IVA
// desaparecían del Excel). Solo NC: las líneas de SF usado también llevan
// "DEV-…"/"CAC-…" como origen y no son un ajuste.
const MARCADORES_CATEGORIA_NC = {
  BCT: 'clubTuberos',
  BON: 'bonificacion', BEP: 'bonificacion', BXC: 'bonificacion', BN: 'bonificacion',
  DEV: 'devolucion', DVE: 'devolucion', CAC: 'devolucion', CANCELACION: 'devolucion', ANN: 'devolucion', CES: 'devolucion',
};
function categoriaPorMarcadorNC(m) {
  if (m.tipoComprobante !== 'E') return null;
  const nucleo = String(m.concepto || '').replace(/^IVA[^-]*-\s*/i, '').trim();
  const serie = /^([A-Z]+)(?:-\d*)?(?:\s*\(0%\))?$/i.exec(nucleo)?.[1]?.toUpperCase();
  return (serie && MARCADORES_CATEGORIA_NC[serie]) || null;
}

// Colores fijos por categoría en el export a CONTPAQi (confirmado con el
// usuario) — reemplazan el alternado blanco/gris por factura para que cada
// bloque (Devolución, Descuento, Bonificación, Club Tuberos, Anticipo) se
// pueda distinguir a simple vista. ARGB de ExcelJS.
const COLOR_CATEGORIA = {
  devolucion:   'FFD9E8FB', // azul claro
  descuento:    'FFD9F2D9', // verde claro
  bonificacion: 'FFFCE4D6', // naranja claro
  clubTuberos:  'FFE8D9F2', // morado claro
  anticipo:     'FFFFF2CC', // amarillo claro (ya existía para "Anticipo sin aplicar")
};
const ETIQUETA_CATEGORIA = {
  clubTuberos:  'Bonificación Club Tuberos',
  descuento:    'Venta con Descuento',
  devolucion:   'Devolución',
  bonificacion: 'Bonificación',
};

/**
 * Clasifica un movimiento de cargo (Contado) en una de las 4 categorías de
 * ajuste — orden de prioridad confirmado con el usuario cuando una señal
 * podría matchear más de una: Club Tuberos > Descuento > Devolución
 * (incluye Cancelación) > Bonificación genérica. `null` = cargo normal
 * (venta de contado real), se consolida como siempre.
 */
function categorizarAjusteContado(m) {
  const porMarcador = categoriaPorMarcadorNC(m);
  if (m.tipoOrigen === TIPO_ORIGEN_BCT || esClubTuberosPorDescripcion(m.concepto) || porMarcador === 'clubTuberos') return 'clubTuberos';
  if (esVentaConDescuento(m.reglaNombre)) return 'descuento';
  if (esDevolucionOCancelacion(m) || porMarcador === 'devolucion') return 'devolucion';
  if (esBonificacionGenerica(m) || porMarcador === 'bonificacion') return 'bonificacion';
  // OPA (ver `REGLAS_MEZCLADAS_CON_VENTAS`): mismo tratamiento de categoría
  // que `esReglaAnticipo` (se mezcla con Ventas normales por folio), pero con
  // `reglaNombre` propio en vez del nombre de la regla, para poder distinguir
  // el orden cargo/abono (ver `bloquesAjustesContado`/`moverAjustesAlFinal`)
  // sin afectar el mecanismo estándar de anticipo (Reg 22C/23 con NC).
  if (REGLAS_MEZCLADAS_CON_VENTAS.has(m.reglaNombre)) return 'anticipo';
  return null;
}

/**
 * Consolida los movimientos de cargo (debe > 0) de ventas normales de
 * Contado, agrupados por cuenta + centro de costo + forma de pago SAT en una
 * sola línea — replica el depósito real de caja/banco del periodo.
 *
 * Los CFDI de ajuste (Devolución, Descuento, Bonificación, Bonificación Club
 * Tuberos, Anticipo) ya se excluyen del `movs` de entrada por `armarBloqueContado`
 * — se arman aparte en `armarAjustesContado` (cargo+abono juntos por CFDI,
 * coloreados, agrupados por categoría) para no separar el cargo de su abono.
 *
 * El subcódigo CONTPAQi (columna F) sale de esa forma de pago (`subcodigoTransferencia`
 * cuando es `03`), salvo que sea un anticipo (OPA, solo aplica a Ingresos), que
 * siempre lleva 22 sin importar cómo se cobró.
 *
 * @param {number} subcodigoTransferencia — 21 para cobros PUE (Ingresos-Contado),
 *   20 para cobros PPD (Pagos) — misma cuenta de banco, distinto subcódigo según
 *   si la venta que se está cobrando era de contado o de crédito.
 * @param {boolean} [detectarAnticipo=false] — solo aplica en Ingresos; los
 *   movimientos de Pago nunca son "Recepción de Anticipo".
 * @param {Map<string, {esTransferencia: boolean, referencia: string|null}>} [verdadBancaria]
 *   uuid CFDI → info bancaria real (ver `construirVerdadBancaria`). Cuando el
 *   CFDI está en el mapa, su dato manda sobre el `formaPago` autodeclarado.
 *
 * Efectivo y Tarjeta se consolidan CADA UNO en su propia línea/cuenta
 * ("Depósitos consolidados (Efectivo/Tarjeta)") — pero SOLO cuando NO tienen
 * un depósito bancario real identificado.
 *
 * En cuanto un movimiento de Efectivo o Tarjeta SÍ tiene un número de
 * autorización/referencia real ligado en Bancos (`verdadBancaria`), se SACA
 * del consolidado y se muestra como línea individual con esa referencia como
 * serie — confirmado con el usuario con un ejemplo concreto: 3 CFDIs de
 * Tarjeta por $1,000, dos sin match bancario y uno con match, deben verse
 * como "Tarjeta" consolidada ($2,000) + 1 línea individual ($1,000) con su
 * número de autorización, no los 3 juntos. Esta línea individual ("Depósito
 * identificado") se devuelve aparte para que el caller la coloque al final
 * del export.
 *
 * Transferencia y Cheque NUNCA se consolidan en un bucket genérico (a
 * diferencia de Efectivo/Tarjeta): cada una se muestra en su propia línea con
 * su serie-folio real, salvo que dos o más (del mismo tipo) compartan el
 * MISMO número de autorización/referencia real ligado en Bancos — en ese
 * caso sí se juntan en una sola línea, porque es literalmente el mismo
 * depósito bancario aplicado a varias facturas (confirmado con el usuario
 * 2026-07-24). Estas líneas también se devuelven en `depositosIdentificados`,
 * junto con Tarjeta/Depósito identificado.
 *
 * @returns {{
 *   porCategoria: { devolucion: object[], descuento: object[], bonificacion: object[], clubTuberos: object[] },
 *   anticipos: object[], consolidados: object[], depositosIdentificados: object[],
 * }} — cada arreglo ya viene ordenado por serie/folio (salvo `consolidados`,
 *   ordenado Efectivo → Tarjeta). El caller decide en qué secuencia los
 *   concatena (ver `aplanarCargosConsolidados` y `armarBloqueContado`).
 */
/**
 * Variante de `consolidarCargos` para la póliza de Cobranza (Pagos) — anota
 * cada Cargo (debe>0) con su cuenta bancaria real y subcódigo (transferencia
 * o no), y conserva una línea de salida por cada línea de entrada, EXCEPTO
 * cuando dos o más comparten el mismo depósito bancario real ya identificado
 * (misma cuenta + misma referencia/folio verificado en Bancos) — ahí se
 * fusionan en una sola línea con el monto sumado y los folios de factura
 * concatenados en el concepto (2026-09-01, ver ejemplo real "23 (1).xls").
 *
 * A diferencia de Contado/Crédito, aquí NUNCA se agrupa por `cfdiUuid`:
 * `cfdiToMovimientos` (cfdi-mapping.service.js, `esSplitPagoPorFactura`) ya
 * arma Cargo+IVA+Abono agrupados por factura liquidada dentro de un mismo
 * Pago, y todas esas líneas comparten el `cfdiUuid` del Pago aunque
 * correspondan a depósitos DISTINTOS — agrupar por ese campo (como hacía
 * `consolidarCargos` cuando no había referencia bancaria) mezclaba facturas
 * de depósitos diferentes (confirmado con el usuario 2026-08-11). La fusión
 * de aquí solo ocurre con una referencia bancaria real verificada como
 * llave — nunca por cfdiUuid ni por cliente. Sin esa referencia (efectivo o
 * depósito sin identificar), cada línea se deja tal cual, en su posición
 * original. Los Abono (haber>0) y la reclasificación de IVA de cada factura
 * tampoco se tocan — se dejan intercalados como ya vienen.
 */
/**
 * Cobranza — cobros de meses anteriores (NI): junta en un solo subtotal
 * (2103030001) y un solo IVA (2104010002) todas las ventas pagadas con el
 * MISMO depósito, como en la póliza manual de Kore (2026-10-13, caso real
 * MINI ABASTOS dep 046486: B0-260803365 $491.35 + B0-260803238 $573.64 +
 * B0-260803492 $6,345.52 salían en 3 pares de líneas). Concepto "Cliente /
 * venta / venta…". Lo que no es NI o no tiene depósito identificado se deja igual.
 */
function agruparNoIdentificadosPorDeposito(lineas) {
  const salida = [];
  const grupos = new Map();
  for (const m of lineas) {
    if (m.reglaNombre !== REGLA_COBRANZA_NO_IDENTIFICADO || !m._depositoNI) {
      if ('_depositoNI' in m) {
        const { _depositoNI, ...resto } = m;
        salida.push(resto);
      } else {
        salida.push(m);
      }
      continue;
    }
    const key = `${m._depositoNI}|${m.cuenta?.codigo}|${m.centroCosto}`;
    const existente = grupos.get(key);
    const [cliente, ...ventas] = (m.concepto || '').split(' / ');
    if (!existente) {
      const { _depositoNI, ...resto } = m;
      const grupo = { ...resto, _cliente: cliente, _ventas: [...ventas] };
      grupos.set(key, grupo);
      salida.push(grupo);
    } else {
      existente.debe = Math.round((Number(existente.debe) + Number(m.debe)) * 100) / 100;
      existente.haber = Math.round((Number(existente.haber) + Number(m.haber)) * 100) / 100;
      existente.cfdiUuid = null;
      for (const v of ventas) if (v && !existente._ventas.includes(v)) existente._ventas.push(v);
    }
  }
  return salida.map(m => {
    if (!('_ventas' in m)) return m;
    const { _cliente, _ventas, ...resto } = m;
    return { ...resto, concepto: [_cliente, ..._ventas].filter(Boolean).join(' / ') };
  });
}

// Opciones de `construirVerdadBancaria` al exportar: solo Cobranza (Pagos)
// descarta el fallback serie+folioExterno cuando la liga trae folioFiscal de
// otra factura — Ingreso nunca: ahí el fallback se queda igual (2026-10-27).
function opcionesVerdadBancariaExport(poliza, movimientos) {
  return { fallbackSoloSinFolioFiscal: poliza.tipo !== 'I' && movimientos.some(m => m.tipoComprobante === 'P') };
}

// Diferencia máxima entre el depósito y el cobro que se trata como "centavos"
// (redondeo del complemento) en Cobranza — más que esto es otro depósito.
const TOLERANCIA_CENTAVOS_DEPOSITO = 0.10;

// Saldo a favor del sobrante de un depósito en Cobranza (2026-11-17, ver
// cobranza-poliza-generator `_movimientosSfSobranteDeCobranza`).
const REGLA_SF_COBRANZA = 'SF-COBRANZA';
const SF_SOBRANTE_DESDE = '2026-11-01';
// Con $1.00 o menos de sobrante (centavos) sigue el ajuste al depósito del 27-oct
// (decisión del usuario 2026-11-17); mismo valor en opa-cobranza.service.js.
const MINIMO_SOBRANTE_SF = 1;

// Depósito ligado a la factura que es de OTRO abono (2026-12-01, EUSTORGIO MAYA
// FIGUEROA A0-261003290: los cobros en efectivo del 23-nov $3,707.02 y del
// 30-nov $5,839.43 tomaban el depósito BBVA 054314 del 22-oct, $5,000 del abono
// del 21-oct, porque era el único ligado a la factura): lejos del día de la
// póliza y sin cuadrar con el cobro → no es su depósito.
// Efectivo cobrado en la caja propia (forma 01, no EFECTIVO-COS/PXA/DEP.): solo
// toma un depósito ligado si ese depósito aplicó a la factura lo mismo que este
// cobro (±$1, como el ajuste de centavos), sin importar la fecha — el efectivo
// de caja va al efectivo del día; solo un "depósito en efectivo" que el cliente
// hizo al banco por ese mismo monto es su depósito.
const DIAS_MAX_DEPOSITO_AJENO = 7;
const TOLERANCIA_EFECTIVO_DEPOSITO = 1;
function _esEfectivoCajaPropia(m) {
  const serie = String(m?.serie ?? '');
  return m?.formaPago === '01' && serie !== 'EFECTIVO-COS' && serie !== 'PXA' && !serie.startsWith('DEP. ');
}
function _esDepositoDeOtroAbono(dep, monto, { efectivoCajaPropia = false } = {}) {
  if (!dep) return false;
  const capacidad = dep._montoAplicado ?? (dep._facturasDeposito === 1 ? dep.montoBancoReal : null);
  if (capacidad == null) return false;
  if (efectivoCajaPropia) return Math.abs(Number(monto) - capacidad) > TOLERANCIA_EFECTIVO_DEPOSITO;
  if (dep._distanciaDias == null || dep._distanciaDias <= DIAS_MAX_DEPOSITO_AJENO) return false;
  return Math.abs(Number(monto) - capacidad) > TOLERANCIA_CENTAVOS_DEPOSITO;
}

function anotarCargosPorFacturaSinAgrupar(movs, subcodigoTransferencia, verdadBancaria, nombresClientes = null, { fechaPoliza = null } = {}) {
  // Desde el corte, el sobrante de un depósito va como saldo a favor: el cobro
  // ya no se "estira" al monto del depósito (ver ajuste de centavos abajo).
  const sfSobranteActivo = !!fechaPoliza && new Date(fechaPoliza).toISOString().slice(0, 10) >= SF_SOBRANTE_DESDE;
  // Factura pagada con 2+ depósitos (caso real HERRAMIENTAS CANANEA
  // A0-260907729, 7-oct: $4,062.26 dep 51168 + $4,000 dep 5416): cada Cargo
  // toma el depósito de SU monto, sin repetir — antes ambos tomaban el único
  // depósito guardado por factura y se fusionaban en un solo banco de $8,062.26.
  // Sin depósito de ese monto se queda el de siempre.
  // Primero por lo que cada depósito aplicó a la factura (CxC vinculada en
  // Bancos): caso real 8-oct ALDARA ITZEL SANTIAGO JARQUIN A0-260900892,
  // $1,123.28 en dep 051243 y $739.64 en dep 050674 — ambos cobros tomaban
  // 051243 ($7,764.94 en vez de $7,025.30) y 050674 quedaba en $3,210.36 en
  // vez de $3,950. Mismo caso AIRAM CECILIA FERNANDEZ VASQUEZ (050310, 051427,
  // 051633). Luego por el monto total del depósito.
  const depositosUsados = new Set();
  // Factura con UN solo depósito ligado y 2+ cobros bancarios que suman más de
  // lo que ese depósito aplicó a la factura (2026-11-17, ANCELMA ESPINO AQUINO
  // A0-261101647: complementos $17,916.28 y $935.03, depósito BBVA 058628 de
  // $17,916.28 — el de $935.03 se aplicó por error del depósito 058627 de otra
  // factura y Kore lo reversó a bonificación, pero su complemento sigue
  // vigente): antes los dos tomaban 058628 y el banco salía en $18,851.31.
  // Ahora el depósito solo se lo lleva el cobro de su monto; los demás se
  // quedan sin depósito (su cuenta genérica, Bancos por identificar).
  const cobrosSinDepositoUnico = new Set();
  {
    const porLlave = new Map();
    movs.forEach((m, i) => {
      if (!(Number(m.debe) > 0) || m.tipoOrigen === TIPO_ORIGEN_CARGO_ESPECIAL) return;
      if (!/^110[12]/.test(m.cuenta?.codigo || '') || m.reglaNombre === REGLA_COBRANZA_NO_IDENTIFICADO) return;
      if (m.reglaNombre === REGLA_SF_COBRANZA) return;
      const llave = (m.facturaUuid || m.cfdiUuid || '').toUpperCase();
      const base = verdadBancaria?.get(llave);
      if (!base || base._candidatos) return;
      if (!porLlave.has(llave)) porLlave.set(llave, { base, cobros: [] });
      porLlave.get(llave).cobros.push({ i, monto: Number(m.debe) });
    });
    for (const { base, cobros } of porLlave.values()) {
      if (cobros.length < 2) continue;
      const capacidad = base._montoAplicado ?? (base._facturasDeposito === 1 ? base.montoBancoReal : null);
      if (capacidad == null) continue;
      const total = cobros.reduce((s, c) => s + c.monto, 0);
      if (total - capacidad <= TOLERANCIA_CENTAVOS_DEPOSITO) continue;
      const suyo = cobros.find(c => Math.abs(c.monto - capacidad) < 0.005)
        ?? cobros.find(c => Math.abs(c.monto - capacidad) <= TOLERANCIA_CENTAVOS_DEPOSITO);
      if (!suyo) continue;
      for (const c of cobros) if (c !== suyo) cobrosSinDepositoUnico.add(c.i);
    }
  }
  const _depositoPorMonto = (base, llave, monto) => {
    if (!base?._candidatos) return base;
    const libresTodos = base._candidatos.filter(c => !depositosUsados.has(`${llave}|${c._idDeposito}`));
    const porAplicado = libresTodos.find(c => c._montoAplicado != null && Math.abs(c._montoAplicado - monto) < 0.005);
    if (porAplicado) {
      depositosUsados.add(`${llave}|${porAplicado._idDeposito}`);
      return porAplicado;
    }
    const libres = libresTodos.filter(c => c.montoBancoReal != null);
    const elegido = libres.find(c => Math.abs(c.montoBancoReal - monto) < 0.005)
      ?? libres
        .filter(c => Math.abs(c.montoBancoReal - monto) <= TOLERANCIA_CENTAVOS_DEPOSITO)
        .sort((a, b) => Math.abs(a.montoBancoReal - monto) - Math.abs(b.montoBancoReal - monto))[0];
    if (!elegido) return base;
    depositosUsados.add(`${llave}|${elegido._idDeposito}`);
    return elegido;
  };
  // Cargo bancario llevado al monto exacto del depósito (centavos) → su Abono a
  // Clientes se ajusta igual para que la factura cuadre (ver abajo).
  const ajustesCentavos = [];

  // Cobro NI (mes anterior) de una factura pagada con 2+ transferencias: cada
  // complemento toma el depósito de SU monto (subtotal + IVA NI), igual que los
  // bancos de arriba (2026-10-14, caso real AUTOOBRA A0-260904617, Cobranza
  // 13-oct: $429.99 dep 048657 + $195.37 dep 050112 — ambos tomaban 050112 y
  // se juntaban en un solo NI de $625.36). Subtotal e IVA del mismo cobro
  // comparten el depósito elegido.
  const llaveCobroNI = m => `${(m.facturaUuid || m.cfdiUuid || '').toUpperCase()}|${(m.cfdiUuid || '').toUpperCase()}`;
  const totalNIPorCobro = new Map();
  for (const m of movs) {
    if (m.reglaNombre !== REGLA_COBRANZA_NO_IDENTIFICADO || !(Number(m.debe) > 0)) continue;
    const k = llaveCobroNI(m);
    totalNIPorCobro.set(k, Math.round(((totalNIPorCobro.get(k) ?? 0) + Number(m.debe)) * 100) / 100);
  }
  const depositoNIPorCobro = new Map();

  const anotados = movs.map((m, idx) => {
    if (!(Number(m.debe) > 0)) return m;
    // Las líneas de Saldo a Favor (Anticipos Otros) de una factura pagada con
    // SF no representan un depósito bancario — no se les debe cambiar la
    // cuenta a un banco real ni asignarles el subcódigo de transferencia
    // (confirmado con el usuario 2026-08-11). Se dejan pasar tal cual, solo
    // con subcódigo 0.
    if (m.tipoOrigen === TIPO_ORIGEN_CARGO_ESPECIAL) {
      return {
        cuenta: m.cuenta, cuentaId: m.cuentaId, serie: m.serie, concepto: m.concepto,
        centroCosto: m.centroCosto, centroCostoObj: m.centroCostoObj,
        debe: Number(m.debe), haber: Number(m.haber), cfdiUuid: m.cfdiUuid,
        rfcTercero: m.rfcTercero, formaPago: m.formaPago, reglaNombre: m.reglaNombre,
        tipoOrigen: m.tipoOrigen, _subcodigo: 0,
        _grupoCobro: m.reglaNombre === ETIQUETA_PUNTOS ? ORDEN_COBRO.PUNTOS : ORDEN_COBRO.SF,
      };
    }
    // Mismo criterio que al construir `verdadBancaria` arriba: `facturaUuid`
    // (uuid real de la factura) tiene prioridad sobre `cfdiUuid` (uuid del
    // Pago) — ver comentario en el caller.
    const llaveBancaria = (m.facturaUuid || m.cfdiUuid || '').toUpperCase();
    const bancarioBase = cobrosSinDepositoUnico.has(idx) ? null : verdadBancaria?.get(llaveBancaria);
    const esCargoCajaBanco = /^110[12]/.test(m.cuenta?.codigo || '') && m.reglaNombre !== REGLA_COBRANZA_NO_IDENTIFICADO;
    // Saldo a favor del sobrante: siempre SU depósito (serie = folio de Numo),
    // sin gastar un depósito de los cobros.
    const bancarioElegido = m.reglaNombre === REGLA_SF_COBRANZA
      ? ([...(bancarioBase?._candidatos ?? []), ...(bancarioBase ? [bancarioBase] : [])].find(c => c.referencia && c.referencia === m.serie) ?? null)
      : (esCargoCajaBanco ? _depositoPorMonto(bancarioBase, llaveBancaria, Number(m.debe)) : bancarioBase);
    const bancario = (esCargoCajaBanco && m.reglaNombre !== REGLA_SF_COBRANZA
      && _esDepositoDeOtroAbono(bancarioElegido, m.debe, { efectivoCajaPropia: _esEfectivoCajaPropia(m) }))
      ? null : bancarioElegido;
    // Cheque con depósito real ligado en Bancos ("Depósito S.B.C.", "DEP
    // CHEQUE BNM") va igual que una transferencia: banco real, folio de Numo
    // en columna C, subcódigo 20 (2026-10-06, pólizas manuales: 29-sep
    // "49685" ALEJANDRO HIDALGO, 10-jul "034324" FERRETERIAS MEDINA). Sin
    // depósito ligado se queda como estaba.
    const esChequeConDeposito = m.formaPago === FORMA_PAGO_CHEQUE && !!bancario;
    // Efectivo que el cliente depositó directo al banco ("Depósito de
    // efectivo"/"DEPOSITO EN EFECTIVO" ligado en Bancos a la factura, nunca
    // una ficha de caja): mismo trato que el cheque (2026-10-06, pólizas
    // manuales: 25-sep "46217" TERESA MINERVA, 29-sep "49263" CAROLINA DIAZ).
    // Los cobros en otra caja (EFECTIVO-COS/DEP. PTO) y PXA no entran.
    // Desde 2026-10-14 el efectivo de Cobranza ya llega en BBVA 1102011001 (ver
    // cobranza-poliza-generator, paso 7c), no en Caja — se aceptan ambas.
    const esEfectivoDepositadoPorCliente = m.formaPago === '01' && !!bancario?.esDepositoEfectivoKore
      && /^110[12]/.test(m.cuenta?.codigo || '')
      && !(m.serie === 'EFECTIVO-COS' || m.serie === 'PXA' || String(m.serie ?? '').startsWith('DEP. '));
    const esTransferenciaVerificada = esChequeConDeposito || esEfectivoDepositadoPorCliente || (bancario?.categoriaConocida
      ? bancario.esTransferencia
      : (m.formaPago === FORMA_PAGO_TRANSFERENCIA));
    // El concepto por-factura que arma `cfdiToMovimientos` ("cliente /
    // serie-folio") ya viene completo — se deja tal cual. Si no lo tiene
    // (caso viejo/`tasaIva==='mixto'` sin split), se enriquece aquí con el
    // nombre del cliente, mismo criterio que antes hacía `consolidarCargos`.
    const nombre = nombresClientes?.get((m.cfdiUuid || '').toUpperCase()) || '';
    const yaEnriquecido = !nombre || m.concepto?.includes(nombre);
    // Referencia bancaria real (folio/número de autorización, ver
    // `construirVerdadBancaria`) — mismo criterio que `consolidarCargos`
    // (Contado): cuando el depósito quedó identificado, la columna C debe
    // mostrar ese folio real (para poder conciliar contra el estado de
    // cuenta), no la serie-folio propia del CFDI de Pago. Guardada aparte
    // (`_referenciaBancoReal`) para poder fusionar más abajo las líneas que
    // comparten el mismo depósito real.
    // Solo una cuenta de Caja (1101...) o Bancos (1102...) representa un
    // depósito real que tiene sentido resolver a un banco verificado — CUALQUIER
    // otra cuenta con debe>0 (ej. 2105010001, Cargo IVA por trasladar al
    // reclasificar el IVA cobrado de una factura PPD) es una reclasificación
    // contable, nunca un depósito: nunca se le cambia la cuenta, nunca se le
    // pone subcódigo de transferencia, y nunca entra a la fusión/bucket de
    // depósitos de más abajo (se deja tal cual, junto a su factura). Sin este
    // resguardo, un Pago con transferencia verificada le cambiaba la cuenta
    // de IVA por trasladar al banco real y esa línea terminaba fusionándose
    // con el depósito real, perdiendo el Cargo IVA por completo (bug real
    // 2026-09-01, caso real "039246": $21,041.66 = Clientes + IVA fusionados
    // en una sola línea "banco" en vez de dos líneas separadas).
    // Cobro de un mes anterior (reglaNombre 'NI', ver cobranza-poliza-generator):
    // va al bloque de cobros; el subtotal (Depósitos No Identificados) lleva en
    // columna C la autorización real del depósito si Bancos la tiene, y el
    // IVA siempre "NI" (2026-09-29, ejemplo real del usuario "9 (4).xls").
    // Formato "AUT. <numeroAutorizacion>" del banco, no el folio de Numo
    // (2026-09-30, ERIK WILVER: ejemplo "AUT. 3547888", Numo ponía "032147");
    // sin autorización cae al folio de Numo.
    // 2026-10-13 (PDF "incidencias cobranza 2da parte", como Kore): columna C
    // con el folio de Numo del depósito (ej. "041498"), no "AUT. 29" — con el
    // folio se encuentra directo en Numo Bancos. Las líneas NI de un mismo
    // depósito se juntan en un solo subtotal + un solo IVA (ver abajo).
    if (m.reglaNombre === REGLA_COBRANZA_NO_IDENTIFICADO) {
      const kNI = llaveCobroNI(m);
      if (!depositoNIPorCobro.has(kNI)) {
        depositoNIPorCobro.set(kNI, _depositoPorMonto(bancarioBase, llaveBancaria, totalNIPorCobro.get(kNI) ?? Number(m.debe)));
      }
      const bancarioNI = depositoNIPorCobro.get(kNI);
      const esSubtotalNI = m.cuenta?.codigo === CUENTA_DEPOSITOS_NO_IDENTIFICADOS;
      const referenciaNI = bancarioNI?.referencia ?? (bancarioNI?.numeroAutorizacion ? `AUT. ${bancarioNI.numeroAutorizacion}` : null);
      return {
        cuenta: m.cuenta, cuentaId: m.cuentaId, serie: (esSubtotalNI && referenciaNI) || REGLA_COBRANZA_NO_IDENTIFICADO,
        concepto: m.concepto, centroCosto: m.centroCosto, centroCostoObj: m.centroCostoObj,
        debe: Number(m.debe), haber: Number(m.haber), cfdiUuid: m.cfdiUuid,
        rfcTercero: m.rfcTercero, formaPago: m.formaPago, reglaNombre: m.reglaNombre,
        tipoOrigen: m.tipoOrigen, _subcodigo: 0, _grupoCobro: ORDEN_COBRO.NO_IDENTIFICADO,
        _depositoNI: bancarioNI?.referencia ?? null,
      };
    }
    if (!/^110[12]/.test(m.cuenta?.codigo || '')) {
      return {
        cuenta: m.cuenta, cuentaId: m.cuentaId, serie: m.serie, concepto: m.concepto,
        centroCosto: m.centroCosto, centroCostoObj: m.centroCostoObj,
        debe: Number(m.debe), haber: Number(m.haber), cfdiUuid: m.cfdiUuid,
        rfcTercero: m.rfcTercero, formaPago: m.formaPago, reglaNombre: m.reglaNombre,
        tipoOrigen: m.tipoOrigen, _subcodigo: 0,
        // Cargo a la cuenta puente de un cobro hecho en otra sucursal: va con
        // los cobros (al final), no junto a la factura.
        ...(m.tipoOrigen === 'Cobro Sucursal' ? { _grupoCobro: ORDEN_COBRO.COBRO_OTRA_SUCURSAL } : {}),
      };
    }
    const referenciaBancoReal = esTransferenciaVerificada ? (bancario?.referencia ?? null) : null;
    // Columna C en Cobranza: el folio de Numo del depósito (2026-10-05,
    // confirmado con el usuario con sus pólizas de 19 a 29-sep: "47487",
    // "49703"…). El 30-sep se había cambiado a "AUT.<numeroAutorizacion>" por
    // el ejemplo "9 (4).xls" del 10-jul; el "AUT." se queda solo en NI y en el
    // EFECTIVO de una ficha Banamex.
    const serieBancoReal = referenciaBancoReal;
    // Efectivo cobrado en la caja de Puerto y depositado a BBVA ("EFECTIVO-COS"
    // en 1102011001, ver cobranza-poliza-generator `_cargoCobroOtraCaja`): las
    // pólizas manuales 19-29/sep lo llevan con subcódigo 20, como un depósito.
    const esEfectivoCosDepositado = m.serie === 'EFECTIVO-COS' && /^1102/.test(m.cuenta?.codigo || '');
    // Depósito que paga solo esta factura y difiere del complemento: el banco
    // va por el monto exacto del depósito (2026-10-13, caso real JAVIER DIAZ
    // RODRIGUEZ dep 051726: complemento $1,602.92, banco $1,602.93 — "pon el
    // monto tal cual esté en el depósito"). Sin límite de diferencia desde
    // 2026-10-27 (OSCAR JIMENEZ LOPEZ dep 054959: complemento $3,033.75,
    // depósito $3,034.00 — "siempre se toma el monto del depósito"), siempre
    // que el depósito sea de ESTE cobro: lo que aplicó a la factura en Bancos
    // es el monto del complemento. Sin ese dato se queda el límite anterior.
    let debeCargo = Number(m.debe);
    const sobranteVaASaldoFavor = sfSobranteActivo && (bancario?._sobranteDeposito ?? 0) > MINIMO_SOBRANTE_SF;
    if (esTransferenciaVerificada && bancario?.montoBancoReal != null && bancario._facturasDeposito === 1
      && m.reglaNombre !== REGLA_SF_COBRANZA && !sobranteVaASaldoFavor) {
      const diferencia = Math.round((bancario.montoBancoReal - debeCargo) * 100) / 100;
      const depositoDeEsteCobro = bancario._montoAplicado != null
        ? Math.abs(bancario._montoAplicado - debeCargo) < 0.005
        : Math.abs(diferencia) <= TOLERANCIA_CENTAVOS_DEPOSITO;
      if (diferencia !== 0 && depositoDeEsteCobro) {
        ajustesCentavos.push({ facturaUuid: m.facturaUuid ?? null, cfdiUuid: m.cfdiUuid ?? null, antes: debeCargo, despues: bancario.montoBancoReal });
        debeCargo = bancario.montoBancoReal;
      }
    }
    // NUNCA copiar `m` con spread (`{...m}`) — `m` es una instancia de
    // Sequelize y el spread no copia bien `debe`/`haber` (salían NaN en el
    // Excel, confirmado con datos reales 2026-08-11). Por eso, igual que
    // `armarIndividual` en `consolidarCargos`, se listan los campos a mano.
    return {
      // Solo se reemplaza por el banco real cuando SÍ hay transferencia
      // verificada (2026-09-01, bug real de Cobranza) — antes se sobrescribía
      // sin importar el resultado del gate: un Pago identificado como
      // Efectivo real (`_formaPagoReal`/'01') podía coincidir por casualidad
      // con OTRO movimiento bancario ligado al mismo `cfdiUuid` (folioFiscal
      // del Pago completo, no de esta línea específica) y terminaba mostrando
      // un banco real (BBVA/Banamex) en vez de Caja, con el concepto
      // "EFECTIVO" — mezclando cuentas distintas bajo la misma etiqueta y
      // evitando que el bucket de Efectivo (más abajo) las agrupara.
      cuenta:         esTransferenciaVerificada ? (bancario?.cuentaBanco ?? m.cuenta) : m.cuenta,
      cuentaId:       m.cuentaId,
      serie:          serieBancoReal ?? m.serie,
      concepto:       yaEnriquecido ? m.concepto : [nombre, m.serie || ''].filter(Boolean).join(' / '),
      centroCosto:    m.centroCosto,
      centroCostoObj: m.centroCostoObj,
      debe:           debeCargo,
      haber:          Number(m.haber),
      cfdiUuid:       m.cfdiUuid,
      rfcTercero:     m.rfcTercero,
      formaPago:      m.formaPago,
      reglaNombre:    m.reglaNombre,
      tipoOrigen:     m.tipoOrigen,
      _subcodigo:     (esTransferenciaVerificada || esEfectivoCosDepositado) ? subcodigoTransferencia : 0,
      _referenciaBancoReal: referenciaBancoReal,
    };
  });

  // Abono a Clientes de la misma factura/Pago por el mismo monto que tenía su
  // Cargo → al monto del depósito, para que la factura siga cuadrando.
  for (const aj of ajustesCentavos) {
    const i = anotados.findIndex(x => /^1103/.test(x.cuenta?.codigo || '')
      && (x.facturaUuid ?? null) === aj.facturaUuid && (x.cfdiUuid ?? null) === aj.cfdiUuid
      && Math.abs(Number(x.haber) - aj.antes) < 0.005);
    if (i === -1) continue;
    const x = anotados[i];
    const plano = x.get ? x.get({ plain: true }) : x;
    anotados[i] = { ...plano, haber: aj.despues };
  }

  // Separa el Cargo bancario (dinero recibido — Cargo real, ni SF ni Abono/
  // IVA) del resto: en la póliza de Cobranza el Cargo va TODO junto al final,
  // después de las líneas de Abono a Clientes/IVA reclasificado de cada
  // factura (confirmado con el usuario 2026-09-01, ver ejemplo real
  // "23 (1).xls" — bloque de asientos por factura primero, bloque de
  // depósitos consolidados al final). Las de Saldo a Favor
  // (`TIPO_ORIGEN_CARGO_ESPECIAL`) se quedan en su posición original junto a
  // su factura — no son un depósito bancario real, no tiene sentido moverlas.
  const otrasLineas = [];
  const cargoLineas = [];
  const cobrosNoBancarios = []; // SF / Puntos / NI / cobro de otra sucursal (Cargo) — ver `_grupoCobro`
  for (const m of anotados) {
    // Solo las líneas que pasaron por la rama de Caja/Bancos de arriba traen
    // `_referenciaBancoReal` (aunque sea null) — es la misma señal que ya usa
    // el cleanup final para saber qué es un objeto plano de Cargo bancario.
    if ('_referenciaBancoReal' in m) { cargoLineas.push(m); continue; }
    if (m._grupoCobro != null && Number(m.debe) > 0) { cobrosNoBancarios.push(m); continue; }
    otrasLineas.push(m);
  }

  // Fusiona el Cargo (dinero recibido) cuando dos o más facturas — del mismo
  // Complemento de Pago o de Pagos distintos — comparten el MISMO depósito
  // bancario real (misma cuenta + misma referencia/folio verificado): es
  // literalmente el mismo depósito, mostrarlo repetido duplicaría la lectura
  // del banco (caso real confirmado con este mismo tipo de póliza: un cliente
  // paga 2-3 facturas con una sola transferencia). Nunca se agrupa por
  // `cfdiUuid` compartido del Pago (ese fue el bug real corregido 2026-08-11
  // — ver docstring de arriba) ni cuando no hay referencia real verificada
  // (efectivo/depósito sin identificar): esas líneas se dejan tal cual, en su
  // posición original. El Abono a Clientes y la reclasificación de IVA de
  // cada factura NO se tocan — solo el Cargo bancario.
  const grupos = new Map();
  const conReferenciaFusionada = [];
  for (const m of cargoLineas) {
    if (!m._referenciaBancoReal) {
      conReferenciaFusionada.push(m);
      continue;
    }
    const key = `${m.cuenta?.codigo}|${m.centroCosto}|${m._referenciaBancoReal}`;
    const existente = grupos.get(key);
    // `_detalle` (2026-09-21, pedido explícito del usuario) — mismo mecanismo
    // que ya usa `consolidarCargos` (Ingreso) para que la hoja "Desglose
    // Consolidado" pueda rastrear qué facturas componen cada depósito
    // fusionado, en vez de perder la trazabilidad al fusionar 2+ líneas.
    if (!existente) {
      const [nombreCliente, ...tickets] = (m.concepto || '').split(' / ');
      const grupo = {
        ...m, _nombreCliente: nombreCliente || '', _tickets: tickets, _esTransferencia: true,
        _detalle: [{ cfdiUuid: m.cfdiUuid, serie: m.serie, formaPago: m.formaPago, monto: Number(m.debe) }],
      };
      grupos.set(key, grupo);
      conReferenciaFusionada.push(grupo);
    } else {
      existente.debe = parseFloat((Number(existente.debe) + Number(m.debe)).toFixed(2));
      existente.cfdiUuid = null; // ya no representa un solo CFDI/factura
      const [, ...tickets] = (m.concepto || '').split(' / ');
      for (const t of tickets) if (t && !existente._tickets.includes(t)) existente._tickets.push(t);
      existente._detalle.push({ cfdiUuid: m.cfdiUuid, serie: m.serie, formaPago: m.formaPago, monto: Number(m.debe) });
    }
  }

  // Consolida el Efectivo real (ver `_formaPagoReal`/'01' en
  // cfdi-mapping.service.js, `esSplitPagoPorFactura`) en un solo bucket por
  // cuenta+sucursal — mismo criterio visual que usa Contado con su bucket de
  // Efectivo (`consolidarCargos`): el detalle por factura/cliente no aporta
  // nada útil para conciliar caja y multiplicaría el número de líneas sin
  // necesidad. Solo aplica a Cargo sin referencia bancaria real (si la
  // tuviera, ya se fusionó arriba) y con `formaPago==='01'` (Efectivo real
  // confirmado por `/desgloses-cobro/almacen`, nunca el `formaPago` genérico
  // que declara el CFDI de Pago). Sin ese desglose (Efectivo no confirmado,
  // u otra forma de pago sin match bancario) la línea se deja tal cual.
  const bucketsEfectivo = new Map();
  const consolidado = [];
  for (const m of conReferenciaFusionada) {
    // Los cobros en la caja de otra sucursal ("DEP. PTO", "EFECTIVO-COS", ver
    // cobranza-poliza-generator.service.js) van un renglón por factura, como
    // en las pólizas manuales — no se juntan en el bucket.
    const esEfectivoRealSinReferencia = !m._referenciaBancoReal && m.formaPago === '01'
      && !(m.serie === 'EFECTIVO-COS' || String(m.serie ?? '').startsWith('DEP. '));
    if (!esEfectivoRealSinReferencia) {
      consolidado.push(m);
      continue;
    }
    const claveCentro = m.centroCostoObj?.clave ?? m.centroCosto ?? '';
    const key = `${m.cuenta?.codigo}|${claveCentro}`;
    const existente = bucketsEfectivo.get(key);
    if (!existente) {
      // `serie` (columna C) se vacía a propósito: este renglón puede sumar
      // Pagos DISTINTOS de la misma sucursal (bug real 2026-09-01— dejaba la
      // referencia del PRIMER Pago que armaba el bucket, ej. "A0-260800101",
      // como si todo el monto viniera de ahí, cuando en realidad mezclaba
      // varios Pagos). Sin una referencia única que mostrar, se deja en
      // blanco — mismo criterio que usa Contado para "Depósitos consolidados".
      const bucket = {
        ...m, serie: '', concepto: `EFECTIVO ${claveCentro}`.trim(), cfdiUuid: null, _tickets: null,
        _detalle: [{ cfdiUuid: m.cfdiUuid, serie: m.serie, formaPago: m.formaPago, monto: Number(m.debe) }],
      };
      bucketsEfectivo.set(key, bucket);
      consolidado.push(bucket);
    } else {
      existente.debe = parseFloat((Number(existente.debe) + Number(m.debe)).toFixed(2));
      existente._detalle.push({ cfdiUuid: m.cfdiUuid, serie: m.serie, formaPago: m.formaPago, monto: Number(m.debe) });
    }
  }

  const cargoFinal = consolidado.map(m => {
    // Objetos armados a mano en el primer `.map()` de arriba (Cargo, debe>0)
    // — siempre traen `_referenciaBancoReal` (aunque sea null), así que esto
    // nunca debería ejecutarse para nada dentro de `cargoLineas`; se deja
    // como resguardo defensivo. NUNCA destructurar/spread una instancia de
    // Sequelize (`{...m}` o `{...resto} = m`): no copia bien
    // `debe`/`haber`/`concepto` (confirmado con datos reales 2026-08-11, y
    // de nuevo 2026-09-01 con Cobranza — salían en $0.00 y concepto vacío en
    // el Excel).
    if (!('_referenciaBancoReal' in m)) return m;
    if (!('_tickets' in m) || m._tickets == null) {
      const { _referenciaBancoReal, ...resto } = m;
      return resto;
    }
    const { _nombreCliente, _tickets, _referenciaBancoReal, ...resto } = m;
    return { ...resto, concepto: [_nombreCliente, ..._tickets].filter(Boolean).join(' / ') };
  });

  // Bloque de Abono/IVA (orden original, por factura) primero, bloque de
  // cobros al final — ver comentario arriba. Los cobros van en el mismo orden
  // que en Ingreso (2026-09-29, pedido del usuario, ver `ORDEN_COBRO`):
  // Puntos → Efectivo → Tarjeta → transferencias/cheques → NI → SF → cobros
  // de otra sucursal. Orden estable dentro de cada grupo.
  const grupoDeCargo = m => (m.formaPago === '01' ? ORDEN_COBRO.EFECTIVO
    : (m.formaPago === '04' || m.formaPago === '28') ? ORDEN_COBRO.TARJETA
    : ORDEN_COBRO.TRANSFERENCIA);
  const cobros = [
    ...cargoFinal.map(m => ({ m, g: grupoDeCargo(m) })),
    ...agruparNoIdentificadosPorDeposito(cobrosNoBancarios).map(({ _grupoCobro, ...m }) => ({ m, g: _grupoCobro })),
  ].map((x, i) => ({ ...x, i }))
    .sort((a, b) => a.g - b.g || a.i - b.i)
    .map(x => x.m);
  // `otrasLineas` puede traer instancias de Sequelize: nunca spread/destructuring aquí.
  return [...otrasLineas, ...cobros];
}

// Mismo literal que usa `_inyectarSaldoFavorGenerado` (cfdi-poliza-generator.
// service.js) para el caso "mismo folio" (confirmado con el usuario
// 2026-08-13): una Devolución cuyo saldo a favor generado se consumió por
// completo contra la MISMA venta que lo generó — no es un pasivo real, es
// caja que salió y volvió a entrar. Esa línea llega como un Cargo NEGATIVO a
// Caja/Bancos; `consolidarCargos` necesita dejarla pasar su filtro inicial
// (que de otro modo descarta cualquier `debe` que no sea > 0) para que reste
// del total en vez de perderse — sin crear una fila propia en el export
// (confirmado: "solo restarlo", sin desglose).
const TIPO_ORIGEN_AJUSTE_CONSOLIDADO_SF = 'Ajuste Consolidado SF';

// Movimientos de cobro real sin CFDI "normal" detrás — inyectados directo al
// consolidado de Efectivo/Tarjeta por cfdi-poliza-generator.service.js (ver
// `_cfdisCanceladasSinCompensar`/`_cobrosSinFacturaPorCentro`) — marcados por
// `reglaNombre` para poder anotarlos en la hoja "Desglose Consolidado".
const NOTA_AJUSTE_SIN_CFDI = {
  'FACTURA-CANCELADA-COBRO-REAL': 'CANCELADA (cobro real, sin efecto fiscal)',
  'COBRO-SIN-FACTURA':            'SIN FACTURA (cobro real, sin CFDI asociado)',
};

// Orden de los renglones de cobro en la póliza de Ingreso (2026-09-29,
// confirmado con el usuario): Puntos (PAGO) → Efectivo → Tarjeta →
// transferencias/cheques → NetPay → comisiones NetPay → SF → cobros de otra
// sucursal → cobros sin factura → Otros Ingresos. Cada renglón de cobro lleva
// su grupo en `_ordenCobro`; `_ordenarCobrosIngreso` los ordena al final.
const ORDEN_COBRO = {
  PUNTOS: 1, EFECTIVO: 2, TARJETA: 3, TRANSFERENCIA: 4, NO_IDENTIFICADO: 4.5, NETPAY: 5, COMISION_NETPAY: 6, NETPAY_AMEX: 6.5, VENTAS_SHOPIFY: 6.7, SHOPIFY_PAYMENTS: 6.8, SF: 7,
  COBRO_OTRA_SUCURSAL: 8, COBRO_SIN_FACTURA: 9, OTRO: 9.5, OTROS_INGRESOS: 10,
};
// Cobranza: cobro de un mes anterior al complemento (ver cobranza-poliza-generator.service.js).
const REGLA_COBRANZA_NO_IDENTIFICADO     = 'NI';
const CUENTA_DEPOSITOS_NO_IDENTIFICADOS  = '2103030001';
const ORDEN_COBRO_POR_LABEL_CONSOLIDADO = { EFECTIVO: ORDEN_COBRO.EFECTIVO, TARJETA: ORDEN_COBRO.TARJETA, SF: ORDEN_COBRO.SF, PUNTOS: ORDEN_COBRO.PUNTOS };

// Cobro de otra sucursal (Cargo 'Venta' sin serieVentaTicket, concepto
// "<cliente> / <serieVenta-folioVenta>", ver cfdi-poliza-generator): su uuid
// suele ser la Global de la sucursal vendedora, así que `verdadBancaria` (por
// uuid) puede traer el depósito de OTRO ticket de esa Global. Solo vale un
// depósito ligado a ESE ticket (2026-12-21, Símbolos 18-dic póliza 615:
// B0-261205543 tarjeta $2,789.32 salía como el depósito en efectivo Azteca
// 066372 de $2,253.00 de B0-261205519, de Hidalgo, misma Global B0-261202358).
function _bancarioDelTicketCruce(m, bancario) {
  if (!bancario || (m.serieVentaTicket && m.folioVentaTicket) || m.tipoOrigen !== 'Venta') return bancario;
  const ticket = /\/\s*([A-Z0-9]+-\d+)\s*$/i.exec(String(m.concepto ?? ''))?.[1]?.toUpperCase();
  if (!ticket || ticket === String(m.serie ?? '').trim().toUpperCase()) return bancario;
  const suyos = (bancario._candidatos ?? [bancario]).filter(c => (c._tickets ?? []).includes(ticket));
  if (!suyos.length) return null;
  const { _candidatos, ...elegido } = suyos[0];
  return suyos.length > 1 ? { ...elegido, _candidatos: suyos } : elegido;
}

function consolidarCargos(movs, subcodigoTransferencia, detectarAnticipo = false, verdadBancaria = null, nombresClientes = null, bancoRealPorTicket = null, cuentaDepositosReal = null, netpayInfo = null) {
  const grupos = new Map();
  const gruposDetallados = new Map(); // Transferencia y Cheque: agrupan SOLO por mismo número de autorización real
  const porCategoria = { devolucion: [], descuento: [], bonificacion: [], clubTuberos: [] };
  const anticipos = [];              // Recepción Y Aplicación
  const depositosIdentificados = []; // forma de pago sin mapear + depósito real ligado en Bancos — va al final

  for (const m of movs) {
    // NetPay (ver `construirNetpayInfo`): esta línea ya se cuenta aparte, en
    // el bloque de depósito neto + comisión que se agrega al final — no debe
    // ADEMÁS sumar al consolidado genérico de Tarjeta.
    if (netpayInfo?.matchedIds?.has(m.id)) continue;
    const esAjusteConsolidadoSF = m.tipoOrigen === TIPO_ORIGEN_AJUSTE_CONSOLIDADO_SF;
    if (!(Number(m.debe) > 0) && !esAjusteConsolidadoSF) continue;
    // Refacturación (factura que reemplaza una venta cancelada, ver
    // `esRefacturacion` en cfdi-poliza-generator.service.js): su cargo
    // (dinero en banco/caja) ya quedó contabilizado en el asiento de la
    // CANCELACION original — mostrarlo aquí (individual o consolidado)
    // duplicaría el depósito. Se omite por completo; su abono (Ingreso+IVA)
    // sigue su camino normal (bloquesAbonosNormales), sin tocar.
    if (/refacturaci[oó]n/i.test(m.tipoOrigen || '')) continue;
    // Ajustes de cobro real sin CFDI "normal" detrás (factura cancelada sin
    // NC/sustituto, o cobro sin ninguna factura — ver `_cfdisCanceladasSinCompensar`/
    // `_cobrosSinFacturaPorCentro` en cfdi-poliza-generator.service.js): se
    // funden en el mismo consolidado de Efectivo/Tarjeta, pero deben quedar
    // marcados en la hoja "Desglose Consolidado" (confirmado con el usuario
    // 2026-08-20, casos reales B0-260801159 y B0 11-ago $759.59 sin factura).
    const notaAjusteSinCfdi = NOTA_AJUSTE_SIN_CFDI[m.reglaNombre] ?? null;
    const centroCosto = m.centroCostoObj?.clave ?? m.centroCosto ?? '';
    // Ticket real (serieVentaTicket/folioVentaTicket) en vez de `m.serie`
    // (la Factura, que en una Global es la misma para decenas de tickets) —
    // usado para el detalle de la hoja "Desglose Consolidado" más abajo.
    const serieParaDetalle = (m.serieVentaTicket && m.folioVentaTicket)
      ? `${m.serieVentaTicket}-${m.folioVentaTicket}`
      : (m.serie || '');
    // Serie-folio del ticket dentro de la leyenda misma (confirmado con el
    // usuario 2026-09-10, caso real Ferrocarril F0-260900757) — SOLO en el
    // texto de la nota. La columna aparte "CFDI (Serie-Folio)" es para CFDIs
    // reales; un ticket "sin factura"/cancelado no tiene ninguno, así que esa
    // columna se queda vacía para estas líneas (aclarado por el usuario:
    // "el serie y folio solo debe aparecer con la leyenda").
    const notaConSerie = (notaAjusteSinCfdi && serieParaDetalle)
      ? `${notaAjusteSinCfdi} - ${serieParaDetalle}`
      : notaAjusteSinCfdi;
    const serieColumnaDetalle = notaAjusteSinCfdi ? '' : serieParaDetalle;
    const bancario    = _bancarioDelTicketCruce(m, verdadBancaria?.get((m.cfdiUuid || '').toUpperCase()));
    // Dato POR TICKET (bancoRealPorTicket) — se calcula ANTES del gate y se
    // reutiliza más abajo (ya no se recalcula dentro del bloque de detalle).
    // Tiene prioridad sobre `bancario` (CFDI completo) para decidir si ESTA
    // línea es Transferencia: en una Factura Global, `bancario` resuelve por
    // `folioFiscal` (toda la factura junta), así que la categoría de UN
    // ticket cualquiera (ej. "DEPOSITO EN EFECTIVO") apagaba
    // `esTransferenciaVerificada` para TODOS los demás tickets de la misma
    // factura, aunque cada uno tuviera su propio depósito real perfectamente
    // identificado (bug real 2026-08-31, caso real Global 06A72D7F: 5 líneas
    // de Transferencia genuina, cada una con su propio BankMovement, caían al
    // bucket genérico "Depósitos consolidados" solo por la categoría de un
    // SEXTO ticket ajeno de la misma factura). Mismo patrón que ya se usaba
    // para resolver referencia/monto — solo faltaba aplicarlo también al gate.
    const infoTicketTransfCheque = (m.serieVentaTicket && m.folioVentaTicket)
      ? _elegirBancoRealPorMonto(bancoRealPorTicket?.get(`${m.serieVentaTicket}|${m.folioVentaTicket}`), Number(m.debe))
      : null;
    // Ver `_elegirBancoRealMultiple` — caso 2+ depósitos reales que en
    // conjunto (no uno solo) explican el monto de esta línea.
    const multipleTicketTransfCheque = (m.serieVentaTicket && m.folioVentaTicket)
      ? _elegirBancoRealMultiple(bancoRealPorTicket?.get(`${m.serieVentaTicket}|${m.folioVentaTicket}`), Number(m.debe))
      : null;
    // Solo se confía en `esTransferencia` cuando el movimiento bancario SÍ
    // trae `categoria` (SPEI/TRASPASO/otra) — si el match existe pero la
    // categoría nunca se llenó (`categoriaConocida: false`, el caso más
    // común), no hay evidencia real de que NO sea transferencia, así que se
    // usa el formaPago que el propio CFDI declaró. Confirmado con el
    // usuario: sin esto se perdía el subcódigo 21 en transferencias reales
    // solo por falta de categoría en bank_movements.
    //
    // IMPORTANTE (2026-08-31): en cuanto la línea pertenezca a un ticket
    // propio (`serieVentaTicket`/`folioVentaTicket` — Factura Global o split
    // por forma de pago real), NUNCA se consulta `bancario` (CFDI completo)
    // — ni cuando ESE ticket no tiene ningún BankMovement ligado. `bancario`
    // puede venir de OTRO ticket cualquiera de la misma Factura Global
    // (mismo `folioFiscal`); usar ese dato para un ticket sin match propio
    // reintroduce el mismo problema que se está corrigiendo, en cualquier
    // dirección (tanto ocultando una transferencia real como, al revés,
    // "prestándole" a una línea de Tarjeta sin match propio la confirmación
    // de transferencia de un ticket ajeno — caso real 2026-08-31, ticket
    // M0-260801437 formaPago Tarjeta sin BankMovement propio, agrupado por
    // error con la transferencia real de OTRO ticket de la misma Global).
    // Sin ticket propio (venta normal, un solo ticket = un solo CFDI),
    // `bancario` sigue siendo correcto y es el único dato disponible.
    const esTransferenciaVerificada = infoTicketTransfCheque
      ? (infoTicketTransfCheque.categoriaConocida ? infoTicketTransfCheque.esTransferencia : (m.formaPago === FORMA_PAGO_TRANSFERENCIA))
      : (m.serieVentaTicket && m.folioVentaTicket)
        ? (m.formaPago === FORMA_PAGO_TRANSFERENCIA)
        : (bancario?.categoriaConocida
          ? bancario.esTransferencia
          : (m.formaPago === FORMA_PAGO_TRANSFERENCIA));
    const esAnticipo        = detectarAnticipo && esReglaAnticipo(m.reglaNombre);
    const esAnticipoSinUsar = esAnticipo && esRecepcionAnticipo(m.reglaNombre);

    const armarIndividual = (etiqueta, subcodigo, categoria, serieOverride, cuentaOverride) => {
      const nombre = nombresClientes?.get((m.cfdiUuid || '').toUpperCase()) || '';
      // Devolución (no Cancelación): el concepto debe terminar en "DEV" —
      // mismo criterio que `enriquecerConceptoConCliente`, confirmado con el
      // usuario 2026-07-22.
      const esCancelacionAqui = categoria === 'devolucion' && /cancelaci[oó]n/i.test(m.tipoOrigen || '');
      // Anticipo (Reg 22C/23 cobrado con Saldo a Favor): el concepto (columna
      // H) debe mostrar el ticket real de cajas (`serieParaDetalle`), no la
      // serie-folio de la factura propia (esa ya va en columna C) — confirmado
      // con el usuario 2026-08-26, caso real E0-260800126/E0-260801137. Las
      // demás categorías (Devolución/Descuento/Bonificación/Club Tuberos)
      // siguen usando `m.serie` sin cambios.
      const serieSufijo = (categoria === 'devolucion' && !esCancelacionAqui && m.serie)
        ? `${m.serie} DEV`
        : (categoria === 'anticipo' ? (serieParaDetalle || m.serie) : m.serie);
      const concepto = [nombre, serieSufijo].filter(Boolean).join(' / ') || etiqueta;
      return {
        // Cuenta real del banco donde cayó el depósito (ver
        // `BANCO_A_CODIGO_CUENTA`) cuando aplica — si no, la de la línea.
        cuenta: cuentaOverride ?? m.cuenta, serie: serieOverride ?? (m.serie || ''), concepto, centroCosto,
        debe: Number(m.debe), haber: 0, cfdiUuid: m.cfdiUuid, _subcodigo: subcodigo,
        _categoria: categoria,
      };
    };

    // Cualquier anticipo (Recepción sin usar O Factura Final ya aplicada) —
    // nunca se suma al total agregado, siempre línea individual por CFDI con
    // su serie real, igual que las otras 4 categorías de ajuste. Subcódigo
    // 0 (2026-09-15, confirmado con el usuario: ningún anticipo debe llevar
    // el 22 — antes se usaba fijo sin importar cómo se cobró).
    if (esAnticipo) {
      anticipos.push(armarIndividual(esAnticipoSinUsar ? 'Anticipo sin aplicar' : 'Anticipo Aplicado', 0, 'anticipo'));
      continue;
    }

    // Devolución, Descuento, Bonificación y Bonificación Club Tuberos — no se
    // meten al total agregado, quedan como su propia línea (con su serie
    // real), después de los abonos de la venta pero antes de los anticipos.
    const categoria = categorizarAjusteContado(m);
    if (categoria) {
      porCategoria[categoria].push(
        armarIndividual(ETIQUETA_CATEGORIA[categoria], esTransferenciaVerificada ? subcodigoTransferencia : 0, categoria),
      );
      continue;
    }

    // Transferencia y Cheque: SIEMPRE se detallan (nunca caen al bucket
    // genérico de "Depósitos consolidados") — solo se agrupan entre sí las
    // que comparten el MISMO número de autorización/referencia real
    // (bancario.referencia), porque eso significa que son literalmente el
    // mismo depósito bancario aplicado a varias facturas. Sin ese match, cada
    // una queda en su propia línea (con su serie-folio propio), nunca
    // mezclada con otra solo por compartir forma de pago (corregido
    // 2026-07-24: antes, cualquier transferencia sin depósito bancario ligado
    // caía al bucket genérico junto con otras transferencias no relacionadas
    // entre sí, perdiendo el detalle por CFDI; extendido a Cheque el mismo
    // día, mismo criterio).
    const esChequeDeclarado = m.formaPago === FORMA_PAGO_CHEQUE;
    // Remanentes menores a $10 (ej. sobrante de $0.01-$9.99 cuando SF/Puntos
    // cubre casi toda la factura y no se encontró desglose real completo,
    // ver `esCasoAjusteSFPuntos` en cfdi-mapping.service.js): no vale la pena
    // mostrarlos como su propia línea de Transferencia/Cheque/Tarjeta — caen
    // al bucket genérico de abajo en vez de individualizarse (confirmado con
    // el usuario 2026-08-20).
    const esRemanenteMenor = Number(m.debe) < 10;
    if ((esTransferenciaVerificada || esChequeDeclarado) && !esRemanenteMenor) {
      const tipoDetalle = esTransferenciaVerificada ? 'TRANSFERENCIA' : 'CHEQUE';
      const subcodigoDetalle = esTransferenciaVerificada ? subcodigoTransferencia : 0;

      // 2+ depósitos bancarios reales que en conjunto explican el monto de
      // esta línea (ver `_elegirBancoRealMultiple`) — una línea (grupo) por
      // cada depósito, cada uno con su propio monto real, en vez de fijar el
      // debe completo al primero y perder el resto (caso real 2026-09-11,
      // Ferrocarril F0-260900334/SD SOLUTIONS: $1,483.32 + $79.94 = $1,563.26).
      // El último absorbe el residuo de redondeo para que la suma cuadre
      // exacto con `m.debe`, mismo criterio ya usado en otros repartos del
      // export (formasPago, bancoPorVenta en cobros-sucursal-puente.service.js).
      if (multipleTicketTransfCheque) {
        let acumuladoMultiple = 0;
        multipleTicketTransfCheque.forEach((cand, idx) => {
          const esUltimoCand = idx === multipleTicketTransfCheque.length - 1;
          const montoCand = esUltimoCand
            ? Math.round((Number(m.debe) - acumuladoMultiple) * 100) / 100
            : Math.round(cand.montoBancoReal * 100) / 100;
          acumuladoMultiple += montoCand;
          if (montoCand <= 0) return;
          const cuentaLineaCand = cand.cuentaBanco ?? m.cuenta;
          const referenciaCand  = cand.referencia ?? null;
          const sufijoCand      = referenciaCand ?? `${m.serieVentaTicket}|${m.folioVentaTicket}|${idx}`;
          const keyCand = `${cuentaLineaCand?.codigo}|${centroCosto}|${tipoDetalle}|${sufijoCand}`;
          if (!gruposDetallados.has(keyCand)) {
            gruposDetallados.set(keyCand, {
              cuenta: cuentaLineaCand, centroCosto, referencia: referenciaCand, tipoDetalle, subcodigo: subcodigoDetalle,
              debe: 0, detalle: [], primerMov: m, _debeFijoBanco: true,
            });
          }
          const gtCand = gruposDetallados.get(keyCand);
          gtCand.debe += montoCand;
          gtCand.detalle.push({ cfdiUuid: m.cfdiUuid, serie: serieColumnaDetalle, monto: montoCand, formaPago: tipoDetalle, nota: notaConSerie });
        });
        continue;
      }

      // `infoTicketTransfCheque` ya se calculó arriba (lo usa también el
      // gate `esTransferenciaVerificada`) — info por TICKET tiene prioridad
      // sobre `bancario` (CFDI completo): en una Factura Global, `bancario`
      // puede traer el depósito de OTRO ticket de la misma factura —
      // confirmado con datos reales 2026-08-18 (Global O0-260800164, ticket
      // 260800269 pagado por Banamex quedaba con la cuenta BBVA de otro
      // ticket de la misma factura). Sin dato por ticket (venta normal, no
      // partida), `bancario` sigue siendo correcto (un solo ticket por CFDI,
      // ambos coinciden).
      //
      // BUG CORREGIDO 2026-09-07 (caso real Reforma, Global 498068DC,
      // tickets D0-260900390/D0-260900368 sin depósito bancario propio
      // conciliado, pero D0-260900224 de la MISMA Global sí lo tenía,
      // folio 044368/$8,220.93): el comentario de arriba ya explicaba que
      // `bancario` no debe usarse cuando la línea pertenece a un ticket
      // propio, pero el `??` de abajo SÍ lo usaba igual cuando
      // `infoTicketTransfCheque` resultaba `null` (ticket sin match propio,
      // NO "sin dato por ticket" — son casos distintos: este bloque solo
      // debe caer a `bancario` cuando el CFDI NO es una venta partida en
      // tickets en absoluto). El resultado: los 2 tickets sin depósito
      // propio heredaban la referencia/monto del tercero, se agrupaban con
      // él bajo la MISMA clave, y como `_debeFijoBanco` fija el total al
      // depósito real en cuanto se conoce, sus $895.80+$1,864.96 quedaban
      // fuera del `debe` de la póliza — visibles solo en "Desglose
      // Consolidado", nunca en la línea real. `esTicketPropio` marca
      // exactamente el mismo caso que ya usa el gate de arriba.
      const esTicketPropio = !!(m.serieVentaTicket && m.folioVentaTicket);
      const referencia = infoTicketTransfCheque?.referencia ?? (esTicketPropio ? null : bancario?.referencia) ?? null;
      // Cuenta real del banco donde cayó el depósito (ver
      // `BANCO_A_CODIGO_CUENTA`/`construirVerdadBancaria`) en vez de la
      // genérica "Bancos por identificar" que ya traía la línea — solo
      // cuando el banco tiene cuenta dedicada en el catálogo.
      const cuentaLinea = infoTicketTransfCheque?.cuentaBanco ?? (esTicketPropio ? null : bancario?.cuentaBanco) ?? m.cuenta;
      // Sin referencia real: cada ticket propio queda en su propia línea por
      // `serieVentaTicket|folioVentaTicket` (único por ticket) — usar
      // `m.cfdiUuid` aquí (el de la Global completa, compartido por TODOS
      // sus tickets) volvería a mezclarlos entre sí, solo que ahora sin
      // ninguna referencia real, en vez de cada uno en su propia línea.
      const sufijoSinReferencia = esTicketPropio ? `${m.serieVentaTicket}|${m.folioVentaTicket}` : `__cfdi_${m.cfdiUuid}`;
      const key = `${cuentaLinea?.codigo}|${centroCosto}|${tipoDetalle}|${referencia ?? sufijoSinReferencia}`;
      // Monto real depositado en el banco para esta Transferencia (2026-08-26,
      // confirmado con el usuario) — SOLO Transferencia, nunca Cheque/Tarjeta:
      // reemplaza la suma de cobros de caja/ERP atribuidos a esta referencia
      // por el depósito real (`BankMovement.deposito`), que es la fuente
      // autoritativa de cuánto entró realmente al banco. Se acepta que el
      // renglón quede desbalanceado contra el Abono/IVA de la factura en caso
      // de diferencia (mismo criterio que otro "ruido" ya tolerado en el
      // export) — el `debe` de este grupo queda FIJO en cuanto se conoce el
      // depósito real, no se sigue acumulando por cada CFDI que comparte la
      // misma referencia.
      const montoBancoReal = esTransferenciaVerificada
        ? (infoTicketTransfCheque?.montoBancoReal ?? (esTicketPropio ? null : bancario?.montoBancoReal) ?? null)
        : null;
      // BUG CORREGIDO 2026-09-15 (caso real CEDIS 12-sep, depósito BBVA
      // $1,500 folio 045330 repartido $492.87/A0-260704683 + $1,007.13/
      // A0-260704334): `montoBancoReal` para tickets propios YA es la
      // porción EXACTA que le tocó a ESTE ticket (`link.saldoPagadoTotal`,
      // ver `construirBancoRealPorTicket`), no el bruto del depósito
      // completo — a diferencia del caso `bancario`/CFDI (que sigue usando
      // `BankMovement.deposito`, el bruto, porque ahí SÍ es un solo depósito
      // real sin repartir). "Fijar" el `debe` del grupo al primer ticket que
      // llega (comportamiento de siempre para el caso CFDI) perdía por
      // completo la porción de cualquier OTRO ticket que comparta la misma
      // referencia — su parte nunca se sumaba al total real de la póliza,
      // solo quedaba visible en "Desglose Consolidado". Para tickets propios,
      // cada porción exacta se ACUMULA (suman al depósito real completo); el
      // caso CFDI/`bancario` sigue fijo como antes.
      const _debeFijoBanco = montoBancoReal != null && !esTicketPropio;
      if (!gruposDetallados.has(key)) {
        gruposDetallados.set(key, {
          cuenta: cuentaLinea, centroCosto, referencia, tipoDetalle, subcodigo: subcodigoDetalle,
          debe: 0, detalle: [], primerMov: m, _debeFijoBanco,
        });
      }
      const gt = gruposDetallados.get(key);
      if (gt._debeFijoBanco) {
        gt.debe = montoBancoReal;
      } else if (esTicketPropio && montoBancoReal != null) {
        // Depósito de un solo ticket: su importe real de Bancos, una sola vez
        // por grupo aunque el ticket traiga 2+ líneas (ver `montoDeposito` en
        // `construirBancoRealPorTicket`).
        const montoDeposito = infoTicketTransfCheque?.montoDeposito ?? null;
        if (montoDeposito == null) {
          gt.debe += montoBancoReal;
        } else if (!gt._depositoUnicoSumado) {
          gt.debe += montoDeposito;
          gt._depositoUnicoSumado = true;
        }
      } else {
        gt.debe += Number(m.debe);
      }
      // `ticketRef` (solo tickets propios): serie-folio del TICKET real, para
      // poder listar en el concepto todos los tickets que comparten una
      // misma referencia bancaria cuando se agrupan (ver más abajo, armado
      // del concepto de `depositosIdentificados`) — antes, agrupar 2+
      // tickets distintos bajo la misma referencia mostraba solo la etiqueta
      // genérica ("TRANSFERENCIA"), perdiendo de vista a cuáles tickets
      // pertenecía el depósito.
      gt.detalle.push({ cfdiUuid: m.cfdiUuid, serie: serieColumnaDetalle, monto: Number(m.debe), formaPago: tipoDetalle, nota: notaConSerie, ticketRef: esTicketPropio ? `${m.serieVentaTicket}-${m.folioVentaTicket}` : null });
      continue;
    }

    // Tarjeta/Efectivo NUNCA se sacan del consolidado por un match de
    // `verdadBancaria` (quitado 2026-08-14, confirmado con el usuario —
    // caso real Hidalgo B0-260701074): `construirVerdadBancaria` resuelve el
    // banco real POR CFDI completo (una sola entrada por `cfdiUuid`), no por
    // línea individual. Una Factura Global agrupa ~150 tickets, cada uno con
    // su propio posible depósito — un solo match parcial (ej. un lote de
    // tarjeta de $1,720.93 de un ticket cualquiera) hacía que las 175 líneas
    // completas de la factura ($201,995.71) se sacaran del consolidado hacia
    // esa cuenta bancaria, ocultando casi todo el Efectivo/Tarjeta real del
    // día. `verdadBancaria` sigue siendo confiable para Transferencia (única
    // forma de pago que ya se maneja arriba antes de llegar aquí, vía
    // `esTransferenciaVerificada`) — para Tarjeta/Efectivo/cualquier otra,
    // siempre se consolida por forma de pago declarada, sin importar si hay
    // match bancario.

    // Tarjeta con número de autorización REAL por TICKET (`bancoRealPorTicket`
    // — ver `construirBancoRealPorTicket`, cruza bank_movements por
    // `erpLinks.serie`+`folioExterno` del ticket real de cajas, NUNCA por
    // `cfdiUuid`/CFDI completo como `verdadBancaria` — no repite el problema
    // de Facturas Globales de arriba, porque el match es por ticket
    // individual, nunca por la factura completa que los agrupa): mismo
    // criterio que Transferencia/Cheque, se agrupan SOLO las que comparten el
    // mismo número de autorización (mismo depósito/lote real de terminal);
    // sin ese dato, cae al bucket genérico de abajo, sin cambios (confirmado
    // con el usuario 2026-08-18, caso real Puerto Escondido — $41,572.15 de
    // Tarjeta consolidados a ciegas cuando en realidad correspondían a
    // depósitos con autorización distinta, ej. Factura Global O0-260800164).
    const esTarjetaDeclarada = LABEL_FORMA_PAGO_CONSOLIDADO[m.formaPago] === 'TARJETA';
    const infoTarjetaTicket = (esTarjetaDeclarada && m.serieVentaTicket && m.folioVentaTicket)
      ? _elegirBancoRealPorMonto(bancoRealPorTicket?.get(`${m.serieVentaTicket}|${m.folioVentaTicket}`), Number(m.debe))
      : null;
    if (esTarjetaDeclarada && infoTarjetaTicket?.numeroAutorizacion && !esRemanenteMenor) {
      const cuentaLineaTarjeta = infoTarjetaTicket.cuentaBanco ?? m.cuenta;
      const key = `${cuentaLineaTarjeta?.codigo}|${centroCosto}|TARJETA|${infoTarjetaTicket.numeroAutorizacion}`;
      if (!gruposDetallados.has(key)) {
        gruposDetallados.set(key, {
          cuenta: cuentaLineaTarjeta, centroCosto, referencia: infoTarjetaTicket.numeroAutorizacion, tipoDetalle: 'TARJETA', subcodigo: 0,
          debe: 0, detalle: [], primerMov: m,
        });
      }
      const gt = gruposDetallados.get(key);
      gt.debe += Number(m.debe);
      gt.detalle.push({ cfdiUuid: m.cfdiUuid, serie: serieColumnaDetalle, monto: Number(m.debe), formaPago: 'TARJETA', nota: notaConSerie });
      continue;
    }

    // Sin depósito real que mostrar: se consolida por la forma de pago
    // declarada (Efectivo o Tarjeta — cada una en su propia línea/cuenta;
    // Transferencia y Cheque ya se manejaron arriba, nunca llegan aquí).
    const label = LABEL_FORMA_PAGO_CONSOLIDADO[m.formaPago] === 'TARJETA' ? 'TARJETA'
      : LABEL_FORMA_PAGO_CONSOLIDADO[m.formaPago] ?? null;

    const key = `${m.cuenta?.codigo}|${centroCosto}|${label ?? ''}`;
    if (!grupos.has(key)) {
      grupos.set(key, { cuenta: m.cuenta, centroCosto, label, debe: 0, detalle: [] });
    }
    const g = grupos.get(key);
    g.debe += Number(m.debe);
    // Se guarda qué CFDI aportó cada monto — no va en la póliza de CONTPAQ
    // (esa línea sigue sin serie/folio, sigue siendo un total agregado), pero
    // permite armar la hoja de desglose para poder rastrear el detalle.
    g.detalle.push({ cfdiUuid: m.cfdiUuid, serie: serieColumnaDetalle, monto: Number(m.debe), formaPago: label ?? m.formaPago ?? null, nota: notaConSerie });
  }

  // Efectivo → Tarjeta → resto, siempre en ese orden dentro de los cargos
  // consolidados (confirmado con el usuario). Transferencia y Cheque nunca
  // llegan a este bucket (ver arriba) — se arman aparte más abajo, dentro de
  // `depositosIdentificados` (bucle sobre `gruposDetallados`).
  const ORDEN_LABEL_CONSOLIDADO = { EFECTIVO: 0, TARJETA: 1 };
  // Residuo sin etiqueta (2026-08-27, confirmado con el usuario, caso real
  // B0-260801134 $0.01): cuando `g.label` es null (formaPago sin mapear en
  // `LABEL_FORMA_PAGO_CONSOLIDADO`, ej. Transferencia '03' cayendo al bucket
  // genérico en vez de a `gruposDetallados`) y el monto es un residuo chico,
  // el resultado es una línea "Depósitos consolidados" sin ninguna etiqueta
  // útil — se oculta, mismo criterio que otros residuos de redondeo ya
  // establecidos en el export (umbral $10).
  const UMBRAL_RESIDUO_CONSOLIDADO_SIN_ETIQUETA = 10;
  const consolidados = [...grupos.values()]
    .filter(g => !(g.label == null && Math.abs(g.debe) < UMBRAL_RESIDUO_CONSOLIDADO_SIN_ETIQUETA))
    .map(g => {
      // Bucket que neta en NEGATIVO (ej. ajustes SF-MISMO-FOLIO restando más
      // de lo que hay cargos en el mismo bucket, ver
      // `_inyectarSaldoFavorGenerado`): `esCargo = debe > 0` más abajo
      // (`_construirWorkbookPoliza`) da falso, y como `haber` aquí siempre
      // era 0, la celda de monto mostraba literalmente "0.00" -- el ajuste
      // real quedaba fuera del total que lee CONTPAQ (ni como cargo ni como
      // abono). Se voltea a Abono con el valor absoluto para que el importe
      // sí llegue al archivo (confirmado con el usuario 2026-09-03).
      // Redondeado a centavos: la suma de muchas líneas deja residuos de punto flotante (ej. 3243.7799999999997).
      const neto = Math.round((Number(g.debe) || 0) * 100) / 100;
      // Confirmado con el usuario 2026-09-10: "Depósitos consolidados
      // (Efectivo)"/"(Tarjeta)" van SIEMPRE a la cuenta bancaria real
      // (1102011001, BBVA), para todas las sucursales — default fijo por
      // etiqueta, no depende de cfdiUuid ni de `verdadBancaria`. El resto de
      // los buckets (SF, Puntos, sin etiqueta) conservan su cuenta genérica.
      const cuentaFinal = (g.label === 'EFECTIVO' || g.label === 'TARJETA') && cuentaDepositosReal
        ? cuentaDepositosReal
        : g.cuenta;
      return {
        cuenta:      cuentaFinal,
        serie:       g.label ?? '',
        concepto:    g.label === 'EFECTIVO' ? 'Depósitos consolidados (Efectivo)'
                   : g.label === 'TARJETA'  ? 'Depósitos consolidados (Tarjeta)'
                   : g.label === 'SF'       ? 'Depósitos consolidados (SF)'
                   : g.label === 'PUNTOS'   ? 'Depósitos consolidados (Puntos)'
                   : 'Depósitos consolidados',
        centroCosto: g.centroCosto,
        debe:        neto > 0 ? neto : 0,
        haber:       neto < 0 ? Math.abs(neto) : 0,
        cfdiUuid:    null,
        // Efectivo lleva el subcódigo de Contado (21, columna F) — confirmado
        // con el usuario 2026-09-24. Los demás consolidados siguen en 0.
        _subcodigo:  g.label === 'EFECTIVO' ? subcodigoTransferencia : 0,
        _detalle:    g.detalle,
        _esTransferencia: false,
        _esResto:    true,
        _ordenCobro: ORDEN_COBRO_POR_LABEL_CONSOLIDADO[g.label] ?? ORDEN_COBRO.TRANSFERENCIA,
      };
    })
    .sort((a, b) => (ORDEN_LABEL_CONSOLIDADO[a.serie] ?? 2) - (ORDEN_LABEL_CONSOLIDADO[b.serie] ?? 2));

  // Transferencia y Cheque detallados: una línea por CFDI, salvo cuando dos o
  // más comparten el mismo número de autorización/referencia real
  // (bancario.referencia) — en ese caso sí se consolidan en una sola línea,
  // porque es literalmente el mismo depósito bancario aplicado a varias
  // facturas. Se agregan a `depositosIdentificados` para conservar el mismo
  // lugar en el export (al final, junto con Tarjeta/Depósito identificado)
  // que ya tenían las transferencias con match bancario antes de este cambio.
  // Individual: "Cliente / Serie-Folio Transferencia" (o "Cheque") — mismo
  // patrón que Devolución, que agrega "DEV" al final de la serie (confirmado
  // con el usuario 2026-07-24). Agrupada (mismo número de autorización real
  // en 2+ CFDIs): sin cliente único que mostrar, solo la etiqueta.
  const ETIQUETA_TIPO_DETALLE = { TRANSFERENCIA: 'TRANSFERENCIA', CHEQUE: 'CHEQUE', TARJETA: 'TARJETA' };
  for (const gt of gruposDetallados.values()) {
    const m = gt.primerMov;
    const etiqueta = ETIQUETA_TIPO_DETALLE[gt.tipoDetalle];
    const esGrupo = gt.detalle.length > 1;
    const nombre = nombresClientes?.get((m.cfdiUuid || '').toUpperCase()) || '';
    // Individual (un solo CFDI): columna C (serie) muestra el número de
    // autorización/referencia bancaria REAL cuando existe (gt.referencia,
    // ej. "034135") — solo cae al tipo genérico ("Transferencia"/"Cheque")
    // si no hay depósito bancario real ligado. Columna H (concepto) SIEMPRE
    // usa el serie-folio INTERNO real, nunca la referencia bancaria —
    // invertido 2026-08-06 (antes: columna C mostraba el tipo genérico y
    // columna H la referencia, confirmado 2026-07-28; el usuario pidió el
    // orden contrario para poder conciliar la referencia bancaria directo
    // desde la columna C). Agrupada (mismo número de autorización real en
    // 2+ CFDIs): sin cambios — la columna C sigue mostrando la referencia
    // bancaria real (gt.referencia), que siempre existe en este caso (ver
    // `key` más arriba, agrupar solo ocurre cuando hay referencia).
    //
    // El "serie-folio interno real" es el TICKET (serieVentaTicket/
    // folioVentaTicket), no `m.serie` (la Factura, que en una Global es la
    // misma para decenas de tickets distintos) — sin esto, todas las líneas
    // resueltas por ticket de una misma Global mostraban el folio de la
    // factura repetido en vez del ticket real (confirmado con el usuario
    // 2026-08-18, caso real Factura Global O0-260800164).
    const serFolReal = (m.serieVentaTicket && m.folioVentaTicket)
      ? `${m.serieVentaTicket}-${m.folioVentaTicket}`
      : (m.serie || '');
    const serieFinal = gt.referencia ?? serFolReal;
    // Agrupada por TICKETS propios (2+ tickets distintos que comparten un
    // mismo depósito real, ej. una Transferencia partida entre 2 facturas —
    // ver acumulación de `debe` arriba): a diferencia del caso CFDI/Global
    // (mismo ticket con varias líneas), aquí SÍ hay algo útil que mostrar —
    // los tickets reales detrás del depósito, no solo la etiqueta genérica
    // (confirmado con el usuario 2026-09-15, caso real depósito 045330:
    // A0-260704683 + A0-260704334).
    const ticketRefsGrupo = esGrupo ? [...new Set(gt.detalle.map(d => d.ticketRef).filter(Boolean))] : [];
    const concepto = esGrupo
      ? (ticketRefsGrupo.length ? ticketRefsGrupo.join(', ') : etiqueta)
      : ([nombre, serFolReal].filter(Boolean).join(' / ') || etiqueta);
    const serieColumnaC = esGrupo ? serieFinal : (gt.referencia ?? etiqueta);
    depositosIdentificados.push({
      cuenta: gt.cuenta, serie: serieColumnaC, concepto,
      centroCosto: gt.centroCosto, debe: gt.debe, haber: 0,
      cfdiUuid: esGrupo ? null : m.cfdiUuid, _subcodigo: gt.subcodigo,
      _categoria: null,
      // Sin número de autorización/referencia bancaria real ligado (columna C
      // cayó al tipo genérico "TRANSFERENCIA"/"CHEQUE" en vez de mostrar el
      // dato real) — se marca para pintar la fila de rojo en el export
      // (`_construirWorkbookPoliza`, confirmado con el usuario 2026-09-14).
      // Agrupada (esGrupo) nunca aplica: agrupar exige tener referencia real.
      _sinAutorizacion: !esGrupo && !gt.referencia,
      _ordenCobro: gt.tipoDetalle === 'TARJETA' ? ORDEN_COBRO.TARJETA : ORDEN_COBRO.TRANSFERENCIA,
      ...(esGrupo ? { _detalle: gt.detalle, _esTransferencia: gt.tipoDetalle === 'TRANSFERENCIA', _esResto: true } : {}),
    });
  }

  // NetPay: depósito neto + comisión por cada centro con ventas Tarjeta
  // matcheadas (ver `construirNetpayInfo`/`_lineasNetpay`) — un bloque de 7
  // líneas fijas por centro, agregado al final del consolidado. Va APARTE de
  // `depositosIdentificados` y sin pasar por `porSerieFolio`: ese orden por
  // columna C ponía las 6 líneas "COMISION" antes de la de "NETPAY" (orden
  // alfabético) — el depósito NetPay va primero y después sus comisiones, tal
  // cual la plantilla de `_lineasNetpay` (confirmado con el usuario 2026-09-24).
  const lineasNetpay = [];
  if (netpayInfo?.porCentro?.size) {
    for (const infoCentro of netpayInfo.porCentro.values()) {
      if (infoCentro.gross > 0) {
        lineasNetpay.push(..._lineasNetpay(infoCentro, cuentaDepositosReal, netpayInfo.cuentasComision)
          .map(l => ({ ...l, _ordenCobro: l.serie === 'NETPAY' ? ORDEN_COBRO.NETPAY : ORDEN_COBRO.COMISION_NETPAY })));
      }
    }
    // NETPAY AE (AMEX) después de las comisiones de NetPay.
    for (const infoCentro of netpayInfo.porCentro.values()) {
      if (infoCentro.grossAmex > 0 && netpayInfo.cuentaAmex) {
        lineasNetpay.push({ ..._lineaNetpayAmex(infoCentro, netpayInfo.cuentaAmex), _ordenCobro: ORDEN_COBRO.NETPAY_AMEX });
      }
    }
  }
  // VENTAS SHOPIFY (2026-11-05): sin comisión. 2026-11-06: un renglón por
  // almacén y cliente — STRIPE primero, luego SHOPIFY PAYMENTS.
  if (netpayInfo?.shopifyPorCentro?.size && cuentaDepositosReal) {
    for (const infoCentro of netpayInfo.shopifyPorCentro.values()) {
      if (infoCentro.gross > 0) lineasNetpay.push({ ..._lineaVentasShopify(infoCentro, cuentaDepositosReal),
        _ordenCobro: infoCentro.procesador === 'STRIPE' ? ORDEN_COBRO.VENTAS_SHOPIFY : ORDEN_COBRO.SHOPIFY_PAYMENTS });
    }
  }

  // Cada arreglo se ordena internamente por serie/folio ascendente — antes
  // quedaban en el orden en que llegaron los CFDIs de entrada (arbitrario).
  const porSerieFolio = (arr) => [...arr].sort(compararSerieFolio);

  return {
    porCategoria: {
      devolucion:   porSerieFolio(porCategoria.devolucion),
      descuento:    porSerieFolio(porCategoria.descuento),
      bonificacion: porSerieFolio(porCategoria.bonificacion),
      clubTuberos:  porSerieFolio(porCategoria.clubTuberos),
    },
    anticipos: porSerieFolio(anticipos),
    consolidados,
    depositosIdentificados: [...porSerieFolio(depositosIdentificados), ...lineasNetpay],
  };
}

/**
 * Aplana el resultado de `consolidarCargos` en el orden legado (usado por el
 * bloque de Pagos/PPD, que no tiene el reordenamiento especial de Contado):
 * Devolución, Descuento, Bonificación, Club Tuberos, Anticipos, cargos
 * consolidados (Efectivo/Tarjeta) y, al final, Transferencia/Depósito
 * identificado.
 */
function aplanarCargosConsolidados(resultado) {
  return [
    ...resultado.porCategoria.devolucion, ...resultado.porCategoria.descuento, ...resultado.porCategoria.bonificacion,
    ...resultado.porCategoria.clubTuberos, ...resultado.anticipos, ...resultado.consolidados, ...resultado.depositosIdentificados,
  ];
}

/**
 * Nombre del receptor por CFDI — para identificar a qué cliente pertenece cada
 * factura en el bloque de Ventas de Crédito, donde no se consolida por CFDI
 * (a diferencia de Contado) y por eso el concepto necesita decir de quién es.
 *
 * @param {string[]} cfdiUuids
 * @returns {Promise<Map<string, string>>} uuid (mayúsculas) → nombre del receptor
 */
async function construirNombresClientes(cfdiUuids) {
  const mapa = new Map();
  const uuidsUnicos = [...new Set(cfdiUuids.filter(Boolean).map(u => u.toUpperCase()))];
  if (uuidsUnicos.length === 0) return mapa;

  const cfdis = await CFDI.find(
    { uuid: { $in: uuidsUnicos } },
    { uuid: 1, 'receptor.nombre': 1 },
  ).lean();

  for (const c of cfdis) {
    if (c.receptor?.nombre) mapa.set(c.uuid.toUpperCase(), c.receptor.nombre);
  }
  return mapa;
}

// Marca que `cfdi-poliza-generator.service.js` pone en `tipoOrigen` cuando
// detecta un documento relacionado con Serie='BCT' — se copia a cada
// PolizaMovimiento vía satMeta en cfdiToMovimientos.
const TIPO_ORIGEN_BCT = 'Bonificación Club Tuberos';

/**
 * Empareja cada grupo (CFDI) con cierre OPA (`reglaNombre='OPA'`) con el grupo
 * del Egreso que lo revierte (`reglaNombre='OPA-REVERSION'`, misma `serie`),
 * SIN depender del orden en que lleguen los grupos. Antes el emparejamiento
 * se hacía dentro del mismo recorrido y solo funcionaba si la venta llegaba
 * ANTES que su Egreso — cuando el Egreso llegaba primero se mostraba completo
 * y la venta salía "cierre OPA → Ingreso" (bug real 2026-09-24, póliza 880
 * CONSTRUCASA 22-sep: C0-260901280/282 y
 * C0-260901305/310; en la misma póliza C0-260901253/255 sí salía bien porque
 * su venta llegaba antes).
 *
 * @param {object[]} grupos — cada uno con `key`
 * @param {(g: object) => object[]} cargosDe — los cargos del grupo donde buscar OPA/OPA-REVERSION
 * @returns {{ egresosOcultos: Set, cierresConReversion: Set }} — keys de grupos
 */
function emparejarCierreOpaConReversion(grupos, cargosDe) {
  const egresosOcultos      = new Set();
  const cierresConReversion = new Set();
  for (const g of grupos) {
    const cierreOPA = cargosDe(g).find(m => m.reglaNombre === 'OPA');
    if (!cierreOPA) continue;
    const grupoEgreso = grupos.find(o => o.key !== g.key && !egresosOcultos.has(o.key)
      && cargosDe(o).some(m => m.reglaNombre === 'OPA-REVERSION' && m.serie === cierreOPA.serie));
    if (!grupoEgreso) continue;
    egresosOcultos.add(grupoEgreso.key);
    cierresConReversion.add(g.key);
  }
  return { egresosOcultos, cierresConReversion };
}

/**
 * Reordena las líneas de cada CFDI para que los cargos (debe > 0) queden
 * antes que los abonos (haber > 0) — usado en pólizas de Egreso (NC), donde
 * `movimientos` llega tal cual se guardó (sin pasar por `consolidarCargos`).
 * Algunas NCs viejas (ej. Bonificación Club Tuberos) se generaron con una
 * versión del motor que empujaba el abono antes que el cargo; esto corrige
 * el orden de despliegue en el export sin tocar el `orden` guardado en BD.
 *
 * Excepción (confirmada con el usuario 2026-09-08, caso real RAYMUNDO
 * CUELLAR MENDOZA): cuando el grupo es el cierre OPA de una venta
 * (`reglaNombre='OPA'`) y esa venta fue luego revertida por un Egreso real
 * (`_redirigirEgresoAnticipoSaldado`, `reglaNombre='OPA-REVERSION'`), el
 * orden correcto de las 3 partes del mismo evento es Ingreso → Devolución/
 * Egreso → cierre OPA — NO "cargo antes que abono" dentro del CFDI de la
 * venta, y el grupo del Egreso (otro CFDI) se intercala en medio en vez de
 * aparecer aparte más adelante. Se enlazan por `serie` (el folio del Egreso
 * real queda guardado en las líneas de cierre OPA vía `serieCierreProp` —
 * ver `_redirigirEgresoAnticipoSaldado`/`cfdi-poliza-generator.service.js`
 * — y coincide exacto con el folio propio de las líneas del grupo Egreso).
 * Fuera de este caso, sigue reordenando SOLO dentro de cada CFDI.
 */
function ordenarCargoAntesDeAbono(movs) {
  const porCfdi   = new Map();
  const ordenCfdi = [];
  for (const m of movs) {
    const key = m.cfdiUuid ?? Symbol('sin-cfdi');
    if (!porCfdi.has(key)) { porCfdi.set(key, []); ordenCfdi.push(key); }
    porCfdi.get(key).push(m);
  }

  const grupos = ordenCfdi.map(key => {
    const grupo  = porCfdi.get(key);
    const cargos = grupo.filter(m => Number(m.debe) > 0);
    const abonos = grupo.filter(m => !(Number(m.debe) > 0));
    return { key, cargos, abonos };
  });

  const { egresosOcultos, cierresConReversion } = emparejarCierreOpaConReversion(grupos, g => g.cargos);
  const resultado = [];
  for (const g of grupos) {
    // OPA-REVERSION se oculta del export por completo — ver comentario
    // equivalente en `bloquesAjustesContado` (confirmado con el usuario
    // 2026-09-15, caso real Puerto Escondido INMOBILIARIA ACROTY
    // O0-260900344). Sigue persistido en Postgres, solo deja de mostrarse.
    if (egresosOcultos.has(g.key)) continue;
    if (cierresConReversion.has(g.key)) {
      resultado.push(...g.abonos, ...g.cargos);
      continue;
    }
    resultado.push(...g.cargos, ...g.abonos);
  }
  return resultado;
}

// Detecta si un movimiento de Contado pertenece a un CFDI de ajuste
// (Devolución, Descuento, Bonificación, Club Tuberos o Anticipo) — mismo
// criterio que usa `consolidarCargos` para el lado del cargo, aplicado aquí
// a cualquier lado (cargo o abono) para poder separar el CFDI completo.
function esAjusteContadoMov(m) {
  const plano = m.get ? m.get({ plain: true }) : m;
  return !!(esReglaAnticipo(plano.reglaNombre) || categorizarAjusteContado(plano));
}

// Identifica la línea de IVA/ISR dentro de un grupo de movimientos de un
// mismo CFDI por el NOMBRE de la cuenta (no por código: evita hardcodear
// catálogos distintos entre clientes) — usado para que, dentro del mismo
// lado (cargo o abono), la cuenta de negocio (Ingresos/Devoluciones) quede
// SIEMPRE antes que la de impuestos, confirmado con el usuario contra un
// export real donde aparecían al revés.
const esCuentaImpuesto = (m) => /iva|isr/i.test(m.cuenta?.nombre || '');
const conImpuestoAlFinal = (arr) => [...arr].sort((a, b) => (esCuentaImpuesto(a) ? 1 : 0) - (esCuentaImpuesto(b) ? 1 : 0));

// Serie+folio ("E0-260500003") → { prefijo, folio } para poder ordenar por
// folio NUMÉRICO (no lexicográfico: "9" debe ir antes que "10").
function parseSerieFolio(serie) {
  const m = /^(.*)-(\d+)$/.exec(serie || '');
  return m ? { prefijo: m[1], folio: Number(m[2]) } : { prefijo: serie || '', folio: 0 };
}
function compararSerieFolio(a, b) {
  const pa = parseSerieFolio(a.serie), pb = parseSerieFolio(b.serie);
  if (pa.prefijo !== pb.prefijo) return pa.prefijo < pb.prefijo ? -1 : 1;
  return pa.folio - pb.folio;
}

// Cobros de sucursal (Caja/Bancos por identificar, ver
// cobros-sucursal-puente.service.js): cada uno ya trae su concepto
// completo armado ("Nombre cliente / Serie-Folio") — NUNCA deben pasar por
// consolidarCargos/armarBloqueContado (se perderían dentro de "Depósitos
// consolidados" o del bucket de Transferencia/Cheque, sin cliente ni
// serie/folio visibles). Se sacan del pipeline normal ANTES de procesar y se
// reinyectan después, ya armados, como línea individual — mismo principio que
// Devolución/Descuento/Bonificación/Anticipo (nunca se consolidan).
// Formato "FORMADEPAGO-COS" (ej. "EFECTIVO-COS") — confirmado con el usuario
// 2026-09-03, invierte el orden usado desde el 2026-08-07 ("COS-FORMADEPAGO"),
// que a su vez reemplazó el formato original "Cobro de otra sucursal - X".
const ETIQUETA_COBRO_SUCURSAL = 'COS';
// Mismo texto que ETIQUETA_SALDO_FAVOR en cobros-sucursal-puente.service.js.
const ETIQUETA_SALDO_FAVOR = 'SF';
// Mismo texto que ETIQUETA_SALDO_FAVOR_OCULTO en cobros-sucursal-puente.service.js
// — par generación+uso de saldo a favor generado y consumido por completo el
// mismo día en el mismo almacén: se omite del export (queda en BD intacto)
// confirmado con el usuario 2026-08-04.
const ETIQUETA_SALDO_FAVOR_OCULTO = 'SF-OCULTO';
// Mismo texto que ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR en
// cfdi-poliza-generator.service.js — saldo a favor generado, sin ningún uso
// todavía, menor a $50 (2026-09-15, confirmado con el usuario): a diferencia
// de SF-OCULTO (se omite del export por completo), este SÍ se muestra, pero
// en "Otros Ingresos" en vez de mezclado con "Saldos a favor usados".
const ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR = 'SF-MENOR-SIN-USAR';
// Mismo texto que ETIQUETA_COBRO_YA_CONTABILIZADO en cfdi-mapping.service.js
// (2026-08-25) — Cargo de Efectivo/Tarjeta de una factura cuyo cobro real ya
// se contabilizó otro día vía "Cobros sin factura" (facturación diferida
// fuera de tolerancia, ver `yaContabilizadoOtroDia`): se oculta del export
// igual que SF-OCULTO, para no duplicar el dinero entre los dos días.
const ETIQUETA_COBRO_YA_CONTABILIZADO = 'COBRO-DIA-REAL';
// Mismo texto que ETIQUETA_COBRO_PENDIENTE_FACTURA en cfdi-poliza-generator.service.js
// (2026-11-11): cobro de una venta que aún no se factura — se contabiliza el día
// que se timbre su factura; aquí solo va a la hoja informativa "Cobros
// pendientes de facturar", nunca a la póliza.
const ETIQUETA_COBRO_PENDIENTE_FACTURA = 'COBRO-PENDIENTE-FACTURA';
// Mismo texto que ETIQUETA_PUNTOS en cobros-sucursal-puente.service.js —
// monedero electrónico Club Tuberos aplicado como forma de pago, columna C =
// "PAGO" sin prefijo, mismo criterio que SF (confirmado con el usuario
// 2026-08-06).
const ETIQUETA_PUNTOS = 'PAGO';
// Mismo texto que TIPO_ORIGEN_PENDIENTE_PROPIO en
// cobros-sucursal-puente.service.js — tickets sin factura de la PROPIA
// sucursal (sin cruce real): necesitan el mismo tratamiento especial que
// 'Cobro Sucursal' (nunca se consolidan, concepto propio) pero la columna C
// NUNCA lleva el prefijo "Cobro de otra sucursal -" (no es un cruce real).
const TIPO_ORIGEN_PENDIENTE_PROPIO = 'Pendiente Propio';
// Mismo texto que TIPO_ORIGEN_CARGO_ESPECIAL en cfdi-mapping.service.js —
// porciones de Saldo a Favor/Puntos dentro del split del Cargo de una
// factura NORMAL (2026-08-06): a diferencia de Efectivo/Tarjeta (que sí se
// consolidan en un total anónimo), estas deben verse desglosadas por
// cliente/factura — mismo tratamiento de display que 'Cobro Sucursal'
// (nunca se consolidan, columna C sin prefijo para SF/PAGO), pero con un
// tipoOrigen DISTINTO para no confundirse con un cruce real de sucursal en
// `_uuidsConCargoCubiertoEnBD` (cfdi-poliza-generator.service.js).
const TIPO_ORIGEN_CARGO_ESPECIAL = 'Cargo Especial';
// Etiqueta para `tipoOrigen: 'Venta Sin Cobro'` (excedente de una factura sin
// forma de pago real que lo respalde, ver `esCasoAjusteSFPuntos`/
// `esCasoNormalParaSplit` en cfdi-mapping.service.js) — bug encontrado
// 2026-08-20 (caso real Hidalgo/B0, factura E48070D3, $618.81): esta línea se
// trataba igual que 'Cobro Sucursal' y salía con el prefijo "COS-" (Cobro de
// OTRA sucursal), una etiqueta falsa — no hay cruce de sucursal aquí, solo un
// cobro real que el desglose de cajas no pudo emparejar dentro de su ventana
// de búsqueda (puede ser de días anteriores en la MISMA sucursal, o
// directamente sin ticket real detrás, ver comentario en cfdi-mapping.service.js).
// Se mantiene aparte del consolidado (mismo tratamiento que COS), pero con
// etiqueta propia — confirmado con el usuario 2026-08-21, opción (b) de las
// 3 presentadas.
const ETIQUETA_VENTA_SIN_COBRO = 'SIN-COBRO';

// Reglas ('Cargo Especial') que se mezclan con Ventas normales por su propio
// serie/folio en vez de ir a una sección aparte — OPA (anticipo sin NC,
// 2026-08-19): es una línea complementaria de una factura normal, no un
// cruce de sucursal ni un ajuste de venta real.
// 'OPA-REVERSION' (2026-09-07): Cargo Devoluciones+IVA de un Egreso que
// revierte una venta ya saldada 100% con Anticipo (ver
// `_redirigirEgresoAnticipoSaldado` en cfdi-poliza-generator.service.js) —
// misma necesidad de visibilidad que 'OPA', pero es una reversión, no la
// recepción/aplicación original, por eso un valor distinto.
const REGLAS_MEZCLADAS_CON_VENTAS = new Set(['OPA', 'OPA-REVERSION']);

// Orden fijo del bloque de "Cobro de otra sucursal": Efectivo, Transferencia,
// Saldo a favor, Cheque, Tarjeta (confirmado con el usuario 2026-08-05).
// Las líneas con depósito bancario real identificado (`_referenciaBancoReal`
// — muestran el folio del banco en vez de "TRANSFERENCIA"/"TARJETA", ver
// `_extraerCobrosSucursal` más abajo) se tratan como Transferencia: en la
// práctica casi nunca hay match 1 a 1 de Tarjeta contra un depósito bancario
// real (las liquidaciones de terminal llegan en lote, no por venta),
// confirmado con el usuario.
function _categoriaCobroSucursal(f) {
  // 'Venta Sin Cobro' NO trae una forma de pago real en `_formaPagoLabel`
  // (hereda el nombre completo de la regla fiscal, ej. "Reg 1C — Venta PUE
  // Cheque 16%") — sin este corte temprano, el `.includes('CHEQUE')` de abajo
  // hace match por accidente contra ese texto y la ordena como si fuera un
  // cobro real en Cheque. Va siempre al final, categoría propia.
  if (f._esVentaSinCobro) return 6;
  if (f._referenciaBancoReal) return 1;
  const label = (f._formaPagoLabel ?? '').toUpperCase();
  if (label === ETIQUETA_SALDO_FAVOR)   return 2;
  if (label.includes('EFECTIVO'))       return 0;
  if (label.includes('TRANSFERENCIA'))  return 1;
  if (label.includes('CHEQUE'))         return 3;
  if (label.includes('TARJETA'))        return 4;
  return 5;
}

function _extraerCobrosSucursal(movimientos, cuentaCajaCobroSucursal = null, netpayMatchedIds = null, cuentaTarjetaCobroSucursal = null) {
  const resto = [];
  const filas = [];
  // SF-OCULTO: generados y usados el mismo día en la misma sucursal — no van
  // a la póliza principal, pero SÍ deben aparecer en "Otros Ingresos" (SF
  // <$50) o en "Movimientos de Saldos a Favor" (COBRO-DIA-REAL, ver abajo).
  const filasOtrosIngresosOcultos = [];
  // COBRO-DIA-REAL oculto (2026-09-17): se une a `filasSaldoFavorUsado` más
  // abajo para aparecer en "Movimientos de Saldos a Favor" en vez de
  // "Otros Ingresos" — ver comentario junto al `if` que lo llena.
  const filasCobroDiaRealOcultas = [];
  // Cobros de ventas aún sin factura (2026-11-11): hoja informativa aparte.
  const filasCobroPendienteFactura = [];
  // Pre-calcular los cfdiUuids de las entradas 'Cobro Sucursal' HABER para
  // poder identificar y también extraer el DEBE correspondiente ('Venta') del
  // mismo par. Sin esto, el DEBE queda en `resto` → `consolidarCargos` →
  // "Depósitos consolidados", inflando el total con montos que se cancelan
  // contra el haber del cobro-sucursal (el par neto es 0 en CAJA, pero solo
  // el haber se extraía, dejando el debe suelto en el consolidado).
  // Se usa cfdiUuid (no concepto) para identificar el par: más robusto que
  // texto y no puede colisionar con entradas de otras facturas.
  // IMPORTANTE: solo HABER (no DEBE) — las HABER de la cola cobrador tienen
  // cfdiUuid del vendedor; las DEBE del camino vendedor también tienen cfdiUuid
  // pero corresponden a cobros parciales cuyo 'Venta' DEBE restante SÍ debe
  // quedarse en consolidado (el monto fue cobrado aquí) — usarlas extraería
  // incorrectamente entradas que deben estar en "Depósitos consolidados"
  // (bug real: $127k de EFECTIVO/TARJETA removidos de más, 2026-08-15).
  //
  // Mapea a un Set de cuentas (no un booleano) — 2026-09-04, confirmado con
  // el usuario: un ticket puede tener porción Efectivo (Abono a la MISMA
  // cuenta que su Cargo, ver más abajo) Y porción Tarjeta/Transferencia
  // (Abono a la cuenta PUENTE, distinta de la cuenta del banco real) bajo el
  // MISMO cfdiUuid. Antes, `cfdiUuid-poliza-generator.service.js` evitaba a
  // propósito este cruce quitándole el cfdiUuid al Cargo de Tarjeta/
  // Transferencia (para que el emparejamiento por uuid de abajo no lo
  // arrastrara junto con la porción Efectivo) — pero eso también le quitaba
  // la única llave que `consolidarCargos` necesita para resolver el depósito
  // bancario real (número de autorización/referencia) de esa línea, dejándola
  // anónima dentro de "Depósitos consolidados". Al exigir aquí MISMA cuenta
  // (no solo mismo uuid), el cfdiUuid se puede restaurar sin riesgo: la
  // cuenta puente del Abono de Tarjeta/Transferencia nunca coincide con la
  // cuenta de banco real de su propio Cargo, así que nunca calificará para
  // este emparejamiento (solo Efectivo, que sí comparte cuenta a propósito).
  const _cuentasCobradasPorSucursalPorUuid = new Map();
  for (const m of movimientos) {
    if (m.tipoOrigen === 'Cobro Sucursal' && Number(m.haber) > 0 && !(Number(m.debe) > 0) && m.cfdiUuid != null) {
      const set = _cuentasCobradasPorSucursalPorUuid.get(m.cfdiUuid) ?? new Set();
      set.add(m.cuenta?.codigo);
      _cuentasCobradasPorSucursalPorUuid.set(m.cfdiUuid, set);
    }
  }
  // Fallback SOLO para pares sin cfdiUuid: un ticket "pendiente por facturar"
  // (sin factura todavía) cobrado en otra sucursal llega con AMBAS líneas del
  // par (Venta debe / Cobro Sucursal haber) con cfdiUuid null — ver
  // `cobrosCobradoraDirecta` en cfdi-poliza-generator.service.js. El
  // emparejamiento por uuid de arriba nunca las conecta, así que el DEBE
  // quedaba suelto en "Depósitos consolidados" duplicando el monto contra el
  // HABER que sí se extrae al bloque "Cobro de otra sucursal" (confirmado con
  // el usuario 2026-08-18, caso real A0-260800476, $5,308.69 sumándose de más
  // a Efectivo). Se empareja por concepto+monto SOLO cuando cfdiUuid es null
  // en ambos lados — nunca puede colisionar con el caso de cobro PARCIAL de
  // una factura real (ese siempre trae uuid, ver comentario de más arriba).
  const _conceptosCobradosPorSucursalSinUuid = new Set(
    movimientos
      .filter(m => m.tipoOrigen === 'Cobro Sucursal' && Number(m.haber) > 0 && !(Number(m.debe) > 0)
                && m.cfdiUuid == null)
      .map(m => `${m.concepto || ''}|${Number(m.haber).toFixed(2)}`),
  );
  // Par Cargo+Abono, AMBOS tipoOrigen='Cobro Sucursal' (2026-08-27, caso real
  // Ferrocarril B0-260802776 $2,307.32 Tarjeta con depósito bancario
  // identificado): a diferencia del par 'Venta'+'Cobro Sucursal' de arriba,
  // este ocurre cuando cobros-sucursal-puente.service.js arma el Cargo
  // (banco real) Y el Abono (cuenta puente) ambos con este mismo tipoOrigen —
  // mismo criterio "solo Abono" que Anticipo (`bloquesAjustesContado`,
  // confirmado con el usuario): el Cargo se omite aquí, sobrevive el Abono.
  const _cobroSucursalHaberKeys = new Set(
    movimientos
      .filter(m => m.tipoOrigen === 'Cobro Sucursal' && Number(m.haber) > 0 && !(Number(m.debe) > 0))
      .map(m => m.cfdiUuid ? `uuid:${m.cfdiUuid}` : `ck:${m.concepto || ''}|${Number(m.haber).toFixed(2)}`),
  );
  // Cargos tipoOrigen='Venta' (cobrosCobradoraDirecta, cfdi-poliza-generator.service.js)
  // — bug real 2026-09-14, caso real Santa Rosa C0-260902014 $12,050.22
  // Tarjeta: a diferencia del par 'Cobro Sucursal'+'Cobro Sucursal' de arriba
  // (Ferrocarril, Cargo se omite por completo), aquí el Cargo 'Venta' SÍ
  // sigue su camino normal hacia `resto`/`consolidarCargos` cuando su cuenta
  // no coincide con la del Abono (Tarjeta/Transferencia — ver
  // `_cuentasCobradasPorSucursalPorUuid` arriba, que solo empareja/extrae
  // Efectivo). Sin esto, `filasTarjetaCobroSucursal` (más abajo) no puede
  // distinguir ambos casos y suma el mismo monto dos veces al consolidado de
  // Tarjeta: una vez natural (el Cargo nunca se extrajo) y otra vez por la
  // inyección manual de `_inyectarCobrosSucursal` (pensada solo para el
  // caso Ferrocarril, donde el Cargo sí se descarta).
  // NO se puede emparejar por cfdiUuid (el Abono de Tarjeta/Transferencia
  // siempre lo trae null a propósito — ver comentario en
  // cfdi-poliza-generator.service.js) — se empareja por concepto+monto: el
  // Abono reusa el MISMO concepto del Cargo con el sufijo " (cruce sucursal)"
  // agregado (ambos generadores, `generarPropuesta`/guardado, lo hacen igual).
  const _ventaCargoKeys = new Set(
    movimientos
      .filter(m => m.tipoOrigen === 'Venta' && Number(m.debe) > 0 && !(Number(m.haber) > 0))
      .map(m => `${m.concepto || ''}|${Number(m.debe).toFixed(2)}`),
  );
  // Par 'Venta' Cargo + 'Cobro Sucursal' Abono a la MISMA cuenta (caso
  // M0-260900018, 2026-09-03): en `cobrosCobradoraDirecta`
  // (cfdi-poliza-generator.service.js), el Efectivo cruzado de sucursal usa
  // la MISMA cuenta para el Cargo y su Abono (a propósito, porque el
  // efectivo SÍ puede moverse físicamente) — el par neta $0 en esa cuenta.
  // REVERTIDO 2026-09-14 (caso real Ferrocarril→Atzompa 12-sep, $8,618.55):
  // antes se ocultaban AMBAS líneas asumiendo que era ruido visual sin
  // efecto real — pero esa suposición solo es cierta cuando la sucursal
  // VENDEDORA ya generó su propia póliza (ahí sí queda registrado el
  // "derecho de cobro" en otro lado). `cobrosCobradoraDirecta` es
  // justamente el camino de RESPALDO que se usa cuando la vendedora NO ha
  // generado todavía — en ese caso, ocultar este par deja la transacción
  // completamente invisible en todo el sistema (confirmado con el usuario:
  // no debe depender de que la otra sucursal ya haya generado). Mostrar
  // ambas líneas siempre es más seguro que arriesgar dinero invisible,
  // aunque a veces se vea "redundante" si la vendedora ya las tenía.
  for (const m of movimientos) {
    // Las líneas de Saldo a Favor de un Pago (tipoComprobante='P',
    // `esSplitPagoPorFactura` en cfdi-mapping.service.js) también llevan
    // `tipoOrigen: 'Cargo Especial'` para reusar la misma etiqueta 'SF' —
    // pero a diferencia del caso de Ingreso (SF/Puntos en una venta normal,
    // donde SÍ deben salir a este bloque aparte), aquí deben quedarse en su
    // lugar dentro de `movimientos`, junto a las otras 3 líneas de su misma
    // factura (confirmado con el usuario 2026-08-11 — si se extraen, se ven
    // sueltas en vez de agrupadas por factura).
    const esCargoEspecialDePago = m.tipoOrigen === TIPO_ORIGEN_CARGO_ESPECIAL && m.tipoComprobante === 'P';
    if (esCargoEspecialDePago) { resto.push(m); continue; }
    // OPA (ver `REGLAS_MEZCLADAS_CON_VENTAS`, cfdi-mapping.service.js
    // 2026-08-19): también usa `tipoOrigen: 'Cargo Especial'` (mismo patrón
    // que SF/Puntos), pero a diferencia de esos, aquí NO hay "otra sucursal"
    // ni forma de pago que mostrar — es una línea complementaria de ESA
    // factura normal. Debe quedarse junto a sus líneas hermanas, no
    // desglosarse en el bloque de "Cobro de otra sucursal" (confirmado con el
    // usuario: aparecía como "COS-Anticipo" separado de su factura).
    if (m.tipoOrigen === TIPO_ORIGEN_CARGO_ESPECIAL && REGLAS_MEZCLADAS_CON_VENTAS.has(m.reglaNombre)) { resto.push(m); continue; }
    // El DEBE del par cobro-sucursal (tipoOrigen='Venta') se descarta aquí
    // por completo (sin mostrarse, ni siquiera en "Cobro de otra sucursal")
    // — no debe llegar a consolidarCargos (no infla "Depósitos consolidados")
    // NI mostrarse como línea individual. Usa cfdiUuid + MISMA CUENTA para
    // identificar el par de forma determinista: el mismo UUID que tiene la
    // entrada 'Cobro Sucursal' DEBE de cobros-sucursal-puente identifica sin
    // ambigüedad la 'Venta' DEBE de cfdiToMovimientos, pero exigir también la
    // cuenta evita arrastrar la porción Tarjeta/Transferencia de un ticket
    // mixto solo porque comparte uuid con su porción Efectivo (ver comentario
    // en `_cuentasCobradasPorSucursalPorUuid` arriba).
    //
    // REVERTIDO 2026-09-14 (caso real Ferrocarril→Atzompa 12-sep, $8,618.55):
    // este Cargo representa efectivo físicamente recibido en la sucursal
    // COBRADORA (Atzompa), pero conceptualmente pertenece a la sucursal
    // VENDEDORA (Ferrocarril, donde se hizo la venta) — confirmado con el
    // usuario: el Cargo debe verse en la póliza de la vendedora (junto a su
    // propio Abono de Ingresos+IVA), nunca en la de la cobradora. Solo el
    // Abono (más abajo) se muestra aquí, en "Cobro de otra sucursal" — se
    // acepta que esa línea quede desbalanceada dentro de ESTA póliza mientras
    // la vendedora no haya generado la suya (mismo criterio que 'Venta Sin
    // Cobro' un poco más abajo).
    if (m.tipoOrigen === 'Venta' && Number(m.debe) > 0 && !(Number(m.haber) > 0)
        && (
          (m.cfdiUuid != null && _cuentasCobradasPorSucursalPorUuid.get(m.cfdiUuid)?.has(m.cuenta?.codigo))
          || (m.cfdiUuid == null && _conceptosCobradosPorSucursalSinUuid.has(`${m.concepto || ''}|${Number(m.debe).toFixed(2)}`))
        )) {
      continue;
    }
    // 'Venta Sin Cobro' (2026-08-27, confirmado con el usuario): se quita por
    // completo del export, sin dejar rastro en ningún lado (ni póliza
    // principal ni "Otros Ingresos") — revierte la decisión previa de
    // mostrarlo con la etiqueta corregida. Se acepta que el asiento quede
    // desbalanceado contra el Abono de Ingresos/IVA de esa misma factura
    // (mismo criterio que otros residuos ya ocultados hoy).
    if (m.tipoOrigen === 'Venta Sin Cobro') continue;
    if (m.reglaNombre === ETIQUETA_COBRO_PENDIENTE_FACTURA) {
      filasCobroPendienteFactura.push({
        cuenta:      m.cuenta,
        centroCosto: m.centroCostoObj?.clave ?? m.centroCosto ?? '',
        ticket:      m.serieVentaTicket && m.folioVentaTicket ? `${m.serieVentaTicket}-${m.folioVentaTicket}` : (m.concepto || ''),
        formaPago:   m.formaPago ?? '',
        fechaCobro:  m.ventaFecha ?? '',
        monto:       Number(m.debe) || 0,
      });
      continue;
    }
    if (m.tipoOrigen !== 'Cobro Sucursal' && m.tipoOrigen !== TIPO_ORIGEN_PENDIENTE_PROPIO && m.tipoOrigen !== TIPO_ORIGEN_CARGO_ESPECIAL) { resto.push(m); continue; }
    // Ver `_cobroSucursalHaberKeys` arriba — el Cargo del par se omite cuando
    // ya existe su Abono correspondiente.
    if (m.tipoOrigen === 'Cobro Sucursal' && Number(m.debe) > 0 && !(Number(m.haber) > 0)) {
      const _keyCargoPar = m.cfdiUuid ? `uuid:${m.cfdiUuid}` : `ck:${m.concepto || ''}|${Number(m.debe).toFixed(2)}`;
      if (_cobroSucursalHaberKeys.has(_keyCargoPar)) continue;
    }
    // SF-OCULTO (2026-09-15, confirmado con el usuario): YA NO se oculta en
    // "Otros Ingresos" — sigue siendo Saldo a Favor USADO (aunque el mismo
    // día/almacén), así que debe verse en "Movimientos de Saldos a Favor"
    // como cualquier otro SF usado. "Otros Ingresos" queda reservada
    // SOLO para SF vivo/sin usar <$50 (`ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR`).
    //
    // COBRO-DIA-REAL (2026-09-17, confirmado con el usuario): YA NO va a
    // "Otros Ingresos" — aunque no es técnicamente un Saldo a Favor (es un
    // cobro real ya contabilizado el día en que realmente entró el dinero,
    // via "Cobros sin factura"), se pidió mostrarlo junto con los demás
    // movimientos ocultos en "Movimientos de Saldos a Favor" en vez de
    // mezclarlo con los SF chicos de "Otros Ingresos".
    if (m.reglaNombre === ETIQUETA_COBRO_YA_CONTABILIZADO) {
      filasCobroDiaRealOcultas.push({
        cuenta:      m.cuenta,
        centroCosto: m.centroCostoObj?.clave ?? m.centroCosto ?? '',
        concepto:    m.concepto || '',
        debe:        Number(m.debe),
        haber:       Number(m.haber),
        motivo:      'Oculto — cobro real ya contabilizado el día real del cobro',
      });
      continue;
    }
    if (m.reglaNombre === ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR) {
      filasOtrosIngresosOcultos.push({
        cuenta:      m.cuenta,
        centroCosto: m.centroCostoObj?.clave ?? m.centroCosto ?? '',
        concepto:    m.concepto || '',
        debe:        Number(m.debe),
        haber:       Number(m.haber),
        motivo:      'Saldo a favor generado, sin usar, menor a $50',
      });
      continue;
    }
    // OJO: NO usar `verdadBancaria`/`construirVerdadBancaria` aquí (busca por
    // `cfdiUuid`, sin distinguir vendedor/cobrador) — para una factura PPD,
    // el lado VENDEDOR (Abono Clientes + Cargo a la cuenta puente) comparte
    // el mismo `cfdiUuid` que el lado COBRADOR (Cargo Bancos real + Abono
    // puente), así que `verdadBancaria` pisaba TAMBIÉN la cuenta de Clientes
    // y la cuenta puente del lado vendedor con la cuenta de banco real,
    // creando un Cargo+Abono ficticio en la misma cuenta de banco dentro de
    // ESTA póliza (confirmado con el usuario 2026-08-04, JONATAN I0-260700186/
    // 185: aparecían 4 líneas en "1102011001" en vez de 2). El depósito
    // bancario real ya se resuelve correctamente en generación — solo en el
    // lado cobrador — vía `bancoPorVenta` en cobros-sucursal-puente.service.js
    // (más preciso: matchea por `erpLinks.serie+folioExterno`, no por
    // `folioFiscal`), así que la cuenta y el `reglaNombre` de estas líneas ya
    // vienen correctos desde ahí — solo hace falta detectarlo por el código
    // de cuenta (mismo mapeo que `BANCO_A_CODIGO_CUENTA`) para no mostrarlo
    // con el prefijo "Cobro de otra sucursal -".
    // REVERTIDO 2026-08-20: se intentó sumar "Cobro Sucursal" en Efectivo al
    // consolidado, pero al cruzar contra el Reporte de Movimientos en Cajas
    // real (Hidalgo/B0 11-ago) no aparece NINGÚN cobro de otra sucursal ese
    // día (columna "Serie y Folio" siempre B0) — sin respaldo real, se revierte
    // al tratamiento original: línea individual en "Cobro de otra sucursal",
    // fuera del consolidado, sin importar la forma de pago.
    const esBancoReal = Object.values(BANCO_A_CODIGO_CUENTA).includes(m.cuenta?.codigo);
    filas.push({
      cuenta:      m.cuenta,
      serie:       m.serie || '', // serie-folio real de la factura — solo para ordenar, se sobreescribe abajo
      concepto:    m.concepto || '',
      centroCosto: m.centroCostoObj?.clave ?? m.centroCosto ?? '',
      debe:        Number(m.debe),
      haber:       Number(m.haber),
      // UUID real de la factura cobrada -- antes iba fijo en null y el export
      // CONTPAQ nunca generaba su línea 'AD' (caso real 2026-09-23:
      // Promotoría/21-sep, 10 de 16 facturas sin 'AD' por venir como
      // EFECTIVO-COS/TRANSFERENCIA-COS). Estas filas se inyectan ya armadas
      // en los bloques (`_inyectarCobrosSucursal`), así que el uuid solo
      // afecta la línea 'AD' y el color alternado por factura.
      cfdiUuid:    m.cfdiUuid ?? null,
      // Discrimina PPD (bloque Crédito) de PUE (bloque Contado) en
      // _inyectarCobrosSucursal — ver `metodoPago` en cobros-sucursal-puente.service.js.
      metodoPago:  m.metodoPago ?? null,
      _subcodigo:  0,
      _categoria:  null,
      // Nombre(s) de forma de pago ya armado por cobros-sucursal-puente.service.js
      // (viene en reglaNombre, no en formaPago — ese es varchar(3) y no cabe
      // un nombre combinado como "EFECTIVO/TRANSFERENCIA"). Solo para la
      // etiqueta de la columna C, no se exporta tal cual.
      _formaPagoLabel: m.reglaNombre || null,
      _referenciaBancoReal: esBancoReal ? (m.reglaNombre || null) : null,
      _esPendientePropio: m.tipoOrigen === TIPO_ORIGEN_PENDIENTE_PROPIO,
      // Ver `_ventaCargoKeys` arriba — cuando el Abono está pareado con un
      // Cargo 'Venta' (no 'Cobro Sucursal'), ese Cargo ya sigue su camino
      // normal hacia el consolidado; `filasTarjetaCobroSucursal` no debe
      // sumarlo otra vez. El Abono lleva el concepto del Cargo + sufijo
      // " (cruce sucursal)" — se quita para poder comparar.
      _cargoVentaYaEnConsolidado: m.tipoOrigen === 'Cobro Sucursal' && Number(m.haber) > 0 && !(Number(m.debe) > 0)
        && _ventaCargoKeys.has(`${(m.concepto || '').replace(/ \(cruce sucursal\)$/, '')}|${Number(m.haber).toFixed(2)}`),
      // Ver `ETIQUETA_VENTA_SIN_COBRO` — no es un cruce de sucursal, así que
      // NUNCA debe llevar el prefijo "COS-" ni mostrar `reglaNombre` (que en
      // este caso es el nombre completo de la regla fiscal, no una forma de
      // pago, ej. "Reg 1C — Venta PUE Cheque 16%" — mostrarlo confundiría más).
      _esVentaSinCobro: m.tipoOrigen === 'Venta Sin Cobro',
      // Ya ligado a una transacción NetPay (ver `cobrosOtraSucursalTarjeta` en
      // `construirNetpayInfo`): su dinero ya va en la línea NETPAY, no debe
      // sumarse también a "Depósitos consolidados (Tarjeta)".
      _netpayLigado: !!(netpayMatchedIds && m.id != null && netpayMatchedIds.has(m.id)),
    });
  }
  // Primero por categoría de forma de pago (Efectivo → Transferencia → SF →
  // Cheque → Tarjeta), y dentro de cada categoría por serie-folio — antes
  // solo ordenaba por serie-folio, mezclando todos los tipos de cobro en el
  // orden en que llegaban los tickets (confirmado con el usuario 2026-08-05).
  filas.sort((a, b) => _categoriaCobroSucursal(a) - _categoriaCobroSucursal(b) || compararSerieFolio(a, b));

  // SF-OCULTO: generado y usado el mismo día/almacén — sale de "Cobro de otra
  // sucursal" y va a la pestaña "Movimientos de Saldos a Favor" (2026-09-15).
  // El SF usado normal (ETIQUETA_SALDO_FAVOR) se queda en `filas` y aparece
  // en la póliza principal como siempre (columna C = "SF", sin prefijo COS-).
  // Un SF de subtotal + IVA son 2 filas (2103090001 + 2104010002) con el
  // MISMO `concepto` (cliente/serie-folio).
  const filasSaldoFavorUsado = filas.filter(f => f._formaPagoLabel === ETIQUETA_SALDO_FAVOR_OCULTO);
  if (filasSaldoFavorUsado.length) {
    const idsSaldoFavorUsado = new Set(filasSaldoFavorUsado);
    for (let i = filas.length - 1; i >= 0; i--) {
      if (idsSaldoFavorUsado.has(filas[i])) filas.splice(i, 1);
    }
  }
  // Generación oculta con sobrante < $50: en esta hoja se muestra COMPLETA
  // (lo usado + el sobrante), tal cual lo generó Kore (confirmado con el
  // usuario 2026-09-24, caso real Puerto Escondido DEV-057750: $6,715.84 +
  // $1,074.53 = $7,790.37). Solo es presentación: el sobrante sigue yendo a
  // "Otros Ingresos" (SF-MENOR-SIN-USAR) y la póliza no cambia. Se empareja
  // por concepto + cuenta (mismo renglón de generación partido en dos).
  // Igual con el sobrante de un uso parcial el mismo día (2026-09-29,
  // `ocultoParcialMismoDia` en cfdi-poliza-generator): ese sobrante SÍ se
  // queda en la póliza como SF visible, aquí solo se suma a la generación.
  const filasSobranteSFVisible = filasSaldoFavorUsado.length
    ? filas.filter(f => f._formaPagoLabel === ETIQUETA_SALDO_FAVOR && Number(f.haber) > 0)
    : [];
  for (const menor of [...filasOtrosIngresosOcultos, ...filasSobranteSFVisible]) {
    if (!(Number(menor.haber) > 0)) continue;
    const gen = filasSaldoFavorUsado.find(f => Number(f.haber) > 0 && f.concepto === menor.concepto
      && f.cuenta?.codigo === menor.cuenta?.codigo);
    if (gen) gen.haber = Math.round((Number(gen.haber) + Number(menor.haber)) * 100) / 100;
  }
  // COBRO-DIA-REAL (2026-09-17): se une aquí, no viene de `filas` (nunca pasó
  // por ahí, se desvió arriba antes del `filas.push`), así que no necesita
  // limpieza de `filas` como el SF-OCULTO de arriba.
  if (filasCobroDiaRealOcultas.length) filasSaldoFavorUsado.push(...filasCobroDiaRealOcultas);
  // "Otros Ingresos" recibe SOLO SF-MENOR-SIN-USAR — se deja declarada vacía
  // aquí; se llena más abajo vía `filasOtrosIngresosOcultos`.
  const filasOtrosIngresos = [];

  // Columna C debe decir "Cobro de otra sucursal" en vez del serie-folio —
  // mismo patrón que Transferencia/Cheque individual (línea ~825): el
  // serie-folio real se conserva en el concepto (columna H) junto al
  // cliente, la columna C pasa a mostrar la etiqueta, con la forma de pago
  // al final cuando aplica (ej. "Cobro de otra sucursal - TRANSFERENCIA").
  // Excepción: "saldo a favor" (cobros-sucursal-puente.service.js le pone
  // reglaNombre="SF" literal) muestra solo "SF" en columna C, sin el prefijo
  // — confirmado con el usuario 2026-08-03. Excepción 2: con depósito real
  // identificado, columna C es la referencia bancaria real, no la etiqueta.
  // Excepción 3: "PUNTOS" (monedero Club Tuberos, reglaNombre="PAGO") mismo
  // criterio que SF, sin prefijo. Excepción 4: cualquier línea de
  // 'Pendiente Propio' (ticket sin factura de la PROPIA sucursal, sin cruce)
  // tampoco lleva el prefijo — confirmado con el usuario 2026-08-06, no es un
  // cruce real, decirlo sería una etiqueta falsa.
  // Tarjeta de otra sucursal TAMBIÉN debe sumar al consolidado de Tarjeta de
  // ESTA sucursal (2026-08-27, confirmado con el usuario, caso real
  // Ferrocarril 11-ago B0-260802776 $2,307.32) — el dinero entró físicamente
  // por la terminal de tarjeta de ESTA sucursal ese día, aunque pertenezca a
  // la factura de otra. A diferencia de Efectivo (revertido 2026-08-20 por
  // falta de respaldo: el reporte oficial de Hidalgo/B0 11-ago no distinguía
  // ningún cobro de otra sucursal ese día), este caso SÍ se confirmó contra
  // el monto exacto faltante. Se calcula ANTES de borrar los campos `_` de
  // abajo — la línea individual en "Cobro de otra sucursal" se sigue
  // mostrando aparte, sin cambios, esto solo ajusta el TOTAL consolidado
  // (ver `_inyectarCobrosSucursal`).
  //
  // NO usar `_categoriaCobroSucursal` (esa función prioriza
  // `_referenciaBancoReal` sobre el texto real de la forma de pago — cuando
  // SÍ hay un depósito bancario identificado para una Tarjeta, la categoriza
  // como "Transferencia" para efectos de ORDEN visual, aunque siga siendo
  // Tarjeta en la realidad). Aquí se necesita saber si es Tarjeta DE VERDAD,
  // sin importar si además tiene depósito bancario identificado — se revisa
  // el texto crudo de `_formaPagoLabel`.
  // Corrección 2026-08-27 (caso real B0-260801256/Ferrocarril): comparado
  // contra datos reales, la póliza VENDEDORA (B0) trae una fila SOLA de Cargo
  // (`haber=0` — reconoce el derecho de cobro contra la sucursal cobradora,
  // sin Abono en ESTA póliza) mientras que la póliza COBRADORA real (F0) trae
  // el PAR completo Cargo+Abono, reducido por el fix de "solo Abono" de
  // arriba (`_cobroSucursalHaberKeys`) a una sola fila con `haber>0`. Exigir
  // `haber>0` aquí es lo que distingue "cobrado físicamente en ESTA
  // sucursal" (cuenta) de "venta de ESTA sucursal, cobrada en otra" (no
  // cuenta) — también excluye de paso al par 'Venta'+'Cobro Sucursal' de
  // arriba (esa fila siempre trae `haber: 0` hardcodeado).
  const filasTarjetaCobroSucursal = filas
    .filter(f => !f._esVentaSinCobro && !f._cargoVentaYaEnConsolidado && !f._netpayLigado && Number(f.haber) > 0 && (f._formaPagoLabel ?? '').toUpperCase().includes('TARJETA'))
    .map(f => ({ concepto: f.concepto, monto: Number(f.haber) }));

  // `_referenciaBancoReal` a veces NO es un folio bancario real distinguible
  // (2026-08-27, caso real B0-260802776 Tarjeta): cuando `bancoReal.referencia`
  // viene vacío pero SÍ se identificó la cuenta del banco, cobros-sucursal-
  // puente.service.js cae a `fp.nombre` (ej. "TARJETA DE DEBITO" — el mismo
  // texto genérico de la forma de pago, no una referencia real) — mostrarlo
  // tal cual en columna C pierde el prefijo "COS-" sin aportar ningún dato
  // nuevo. Un folio real de Numo es puramente numérico (ej. "034287") — si
  // trae letras, es el nombre genérico, se trata como el caso normal (con
  // prefijo COS-) en vez de como referencia bancaria real.
  const _esReferenciaBancoRealGenuina = (ref) => !!ref && /^\d+$/.test(ref.trim());
  // Cobros de otra sucursal SIN depósito bancario real ligado (Tarjeta en
  // "Bancos por identificar" 1102011005 y la cuenta puente 2103040001) van a
  // Caja por identificar (1101010003), igual que Efectivo — confirmado con el
  // usuario 2026-09-24. Los que SÍ traen folio/autorización de un depósito
  // real conservan su cuenta de banco (BBVA/Banamex). SF/Puntos no se tocan.
  const CUENTAS_COS_A_CAJA = new Set(['1102011005', '2103040001']);
  // 2026-11-10 (pedido del usuario: "solo tarjetas en cobros de otra sucursal
  // se vaya 1101010001"): la TARJETA de otra sucursal sin depósito real ligado
  // va a Caja (1101010001) en vez de Caja por identificar — el Efectivo y lo
  // demás siguen en 1101010003. También la que ya venía en 1101010003.
  const CUENTAS_COS_TARJETA_A_CAJA = new Set([...CUENTAS_COS_A_CAJA, CODIGO_CUENTA_CAJA_POR_IDENTIFICAR]);
  const _esTarjetaCos = f => (f._formaPagoLabel ?? '').toUpperCase().includes('TARJETA');
  for (const f of filas) {
    const sinBancoReal = !_esReferenciaBancoRealGenuina(f._referenciaBancoReal);
    if (cuentaTarjetaCobroSucursal && _esTarjetaCos(f) && sinBancoReal && CUENTAS_COS_TARJETA_A_CAJA.has(f.cuenta?.codigo)) {
      f.cuenta = cuentaTarjetaCobroSucursal;
    } else if (cuentaCajaCobroSucursal && CUENTAS_COS_A_CAJA.has(f.cuenta?.codigo) && sinBancoReal) {
      f.cuenta = cuentaCajaCobroSucursal;
    }
    f.serie = f._esVentaSinCobro
      ? ETIQUETA_VENTA_SIN_COBRO
      : _esReferenciaBancoRealGenuina(f._referenciaBancoReal)
        ? f._referenciaBancoReal
        : (f._formaPagoLabel === ETIQUETA_SALDO_FAVOR || f._formaPagoLabel === ETIQUETA_PUNTOS || f._esPendientePropio)
          ? (f._formaPagoLabel || ETIQUETA_COBRO_SUCURSAL)
          : (f._formaPagoLabel ? `${f._formaPagoLabel}-${ETIQUETA_COBRO_SUCURSAL}` : ETIQUETA_COBRO_SUCURSAL);
    f._ordenCobro = f._formaPagoLabel === ETIQUETA_SALDO_FAVOR ? ORDEN_COBRO.SF
      : f._formaPagoLabel === ETIQUETA_PUNTOS ? ORDEN_COBRO.PUNTOS
      : f._esPendientePropio ? ORDEN_COBRO.COBRO_SIN_FACTURA
      : ORDEN_COBRO.COBRO_OTRA_SUCURSAL;
    delete f._formaPagoLabel;
    delete f._referenciaBancoReal;
    delete f._esPendientePropio;
    delete f._esVentaSinCobro;
    delete f._cargoVentaYaEnConsolidado;
    delete f._netpayLigado;
  }
  // Agregar los SF-OCULTO (mismo día + misma sucursal) a la hoja "Otros Ingresos" —
  // nunca suman a depósitos consolidados de efectivo/tarjeta.
  if (filasOtrosIngresosOcultos.length) filasOtrosIngresos.push(...filasOtrosIngresosOcultos);

  // Limpieza de campos internos para `filasSaldoFavorUsado` — mismo criterio
  // que el loop de `filas` de arriba, pero separado porque estas filas ya
  // salieron de `filas` antes de que ese loop corriera.
  //
  // BUG CORREGIDO (2026-09-17): el `motivo` de la hoja "Movimientos de
  // Saldos a Favor" se calculaba en el momento de ESCRIBIR el Excel
  // comparando `f._formaPagoLabel === ETIQUETA_SALDO_FAVOR_OCULTO` — pero
  // ese campo se borraba aquí, ANTES de llegar ahí, así que el motivo
  // nunca se mostraba (siempre salía en blanco). Se calcula el `motivo`
  // aquí mismo, antes del `delete`, y la hoja ya solo lee `f.motivo`. Las
  // filas de COBRO-DIA-REAL (ver arriba) ya traen su propio `motivo` —
  // no se pisa si ya viene definido.
  for (const f of filasSaldoFavorUsado) {
    if (f.motivo == null) {
      f.motivo = f._formaPagoLabel === ETIQUETA_SALDO_FAVOR_OCULTO
        ? 'Generado y usado el mismo día/almacén'
        : '';
    }
    f.serie = ETIQUETA_SALDO_FAVOR;
    delete f._formaPagoLabel;
    delete f._referenciaBancoReal;
    delete f._esPendientePropio;
    delete f._esVentaSinCobro;
    delete f._cargoVentaYaEnConsolidado;
  }

  return { resto, filas, filasOtrosIngresos, filasSaldoFavorUsado, filasTarjetaCobroSucursal, filasCobroPendienteFactura };
}

// Inyecta las filas de cobro-sucursal en el bloque correspondiente — PUE en
// Contado (Contado > sin tipoVenta > Crédito, orden de preferencia), PPD en
// Crédito (Crédito > sin tipoVenta > Contado) — confirmado con el usuario
// 2026-08-03: una factura PPD cobrada en otra sucursal debe quedar en el
// apartado de Crédito (AL FINAL de ese apartado, tanto el Cargo a la cuenta
// puente como el Abono a Clientes), no mezclada en Contado ni junto a sus
// líneas hermanas por serie-folio. Nunca en Bonificaciones/Descuentos/
// Devoluciones, que son categorías ajenas. Muta `bloques` in-place después de
// que ya se calcularon todos sus `movs`.
function _inyectarCobrosSucursal(bloques, filas, filasTarjetaCobroSucursal = []) {
  if (!filas.length || !bloques.length) return;
  const esBonificacionODescuento = (t) => /^(Bonificaciones|Descuentos y Devoluciones|Cancelaciones y Devoluciones) de/.test(t || '');
  // Discrimina por metodoPago (no por cuenta): el Cargo a la cuenta puente
  // (2103040001) Y el Abono a Clientes (misma cuenta que la venta) ambos
  // llevan metodoPago='PPD' cuando la factura original es de Crédito.
  const esPPD = (f) => f.metodoPago === 'PPD';

  const filasPPD = filas.filter(esPPD);
  const filasPUE = filas.filter(f => !esPPD(f));

  if (filasPUE.length) {
    const candidatoContado =
      bloques.find(b => b.tipoVenta === 'Contado') ??
      bloques.find(b => b.tipoVenta == null) ??
      bloques.find(b => b.tipoVenta === 'Credito') ??
      bloques.find(b => !esBonificacionODescuento(b.tipoVenta)) ??
      bloques[0];
    candidatoContado.movs.push(...filasPUE);
    // Ver comentario en `_extraerCobrosSucursal` sobre `filasTarjetaCobroSucursal`
    // — solo Tarjeta, ajusta el TOTAL de "Depósitos consolidados (Tarjeta)" sin
    // tocar la línea individual que ya se agregó arriba. También se agrega a
    // `_detalle` para que la hoja "Desglose Consolidado" muestre de dónde
    // salió el ajuste — sin esto, el total subía pero el desglose no
    // explicaba por qué.
    if (filasTarjetaCobroSucursal.length) {
      const sumaTarjeta = Math.round(filasTarjetaCobroSucursal.reduce((s, f) => s + f.monto, 0) * 100) / 100;
      const lineaConsolidadoTarjeta = candidatoContado.movs.find(m => m.concepto === 'Depósitos consolidados (Tarjeta)');
      if (lineaConsolidadoTarjeta && sumaTarjeta > 0) {
        lineaConsolidadoTarjeta.debe = Math.round((Number(lineaConsolidadoTarjeta.debe) + sumaTarjeta) * 100) / 100;
        if (!Array.isArray(lineaConsolidadoTarjeta._detalle)) lineaConsolidadoTarjeta._detalle = [];
        for (const f of filasTarjetaCobroSucursal) {
          lineaConsolidadoTarjeta._detalle.push({
            cfdiUuid: null, serie: f.concepto, monto: f.monto, formaPago: 'TARJETA',
            nota: 'Cobro de otra sucursal (también se muestra aparte)',
          });
        }
      }
    }
  }

  if (filasPPD.length) {
    const candidatoCredito =
      bloques.find(b => b.tipoVenta === 'Credito') ??
      bloques.find(b => b.tipoVenta == null) ??
      bloques.find(b => b.tipoVenta === 'Contado') ??
      bloques.find(b => !esBonificacionODescuento(b.tipoVenta)) ??
      bloques[0];
    candidatoCredito.movs.push(...filasPPD);
  }
}

// Total de la pestaña "Otros Ingresos" como renglón consolidado de la póliza
// (2026-09-28, confirmado con el usuario): un Abono por sucursal a la cuenta
// "Otros Ingresos" (subtotal + IVA juntos), igual que "Depósitos consolidados
// (Efectivo/Tarjeta)", con el detalle de cada renglón de la pestaña en
// "Desglose Consolidado". La pestaña se sigue generando igual.
const CUENTA_OTROS_INGRESOS_CONSOLIDADO = '5204990001';

function _inyectarOtrosIngresos(bloques, filasOtrosIngresos, cuentaOtrosIngresos) {
  if (!filasOtrosIngresos.length || !bloques.length || !cuentaOtrosIngresos) return;
  const porCentro = new Map(); // centroCosto -> { total, detalle }
  for (const f of filasOtrosIngresos) {
    const monto = Math.round(((Number(f.haber) || 0) - (Number(f.debe) || 0)) * 100) / 100;
    if (Math.abs(monto) < 0.005) continue;
    const centro = f.centroCosto ?? '';
    if (!porCentro.has(centro)) porCentro.set(centro, { total: 0, detalle: [] });
    const g = porCentro.get(centro);
    g.total += monto;
    g.detalle.push({
      cfdiUuid: null, serie: f.concepto || '', monto, formaPago: 'OTROS INGRESOS',
      nota: [f.motivo, f.cuenta?.codigo ? `cuenta ${f.cuenta.codigo}` : null].filter(Boolean).join(' — '),
    });
  }
  if (!porCentro.size) return;
  const esBonificacionODescuento = (t) => /^(Bonificaciones|Descuentos y Devoluciones|Cancelaciones y Devoluciones) de/.test(t || '');
  const candidatoContado =
    bloques.find(b => b.tipoVenta === 'Contado') ??
    bloques.find(b => b.tipoVenta == null) ??
    bloques.find(b => !esBonificacionODescuento(b.tipoVenta)) ??
    bloques[0];
  for (const [centroCosto, g] of porCentro) {
    const neto = Math.round(g.total * 100) / 100;
    candidatoContado.movs.push({
      cuenta:      cuentaOtrosIngresos,
      serie:       'OTROS INGRESOS',
      concepto:    'Otros Ingresos',
      centroCosto,
      debe:        neto < 0 ? Math.abs(neto) : 0,
      haber:       neto > 0 ? neto : 0,
      cfdiUuid:    null,
      _subcodigo:  0,
      _detalle:    g.detalle,
      _tipoDesglose: 'Otros Ingresos',
      _esTransferencia: false,
      _esResto:    true,
      _ordenCobro: ORDEN_COBRO.OTROS_INGRESOS,
    });
  }
}

// Ver `ORDEN_COBRO`. Orden estable: las ventas (sin `_ordenCobro`, antes del
// primer cobro) se quedan arriba tal cual; dentro de cada grupo se conserva
// el orden previo. Un renglón sin grupo que ya venía entre los cobros queda
// antes de Otros Ingresos (`ORDEN_COBRO.OTRO`).
function _ordenarCobrosIngreso(bloques) {
  for (const bloque of bloques) {
    const primerCobro = bloque.movs.findIndex(m => m._ordenCobro != null);
    if (primerCobro < 0) continue;
    const rango = (m, i) => m._ordenCobro ?? (i < primerCobro ? 0 : ORDEN_COBRO.OTRO);
    bloque.movs = bloque.movs
      .map((m, i) => ({ m, r: rango(m, i), i }))
      .sort((a, b) => a.r - b.r || a.i - b.i)
      .map(x => x.m);
  }
}

/**
 * Bloques (uno por CFDI) de los abonos normales de venta (Ingreso+IVA,
 * Contado) — dentro de cada bloque, Ingresos antes de IVA
 * (`conImpuestoAlFinal`). No ordena entre bloques: eso lo hace el caller
 * junto con los bloques de ajuste, para una sola secuencia por serie/folio.
 */
function bloquesAbonosNormales(movs) {
  const porCfdi   = new Map();
  const ordenCfdi = [];
  for (const m of movs) {
    const key = m.cfdiUuid ?? Symbol('sin-cfdi');
    if (!porCfdi.has(key)) { porCfdi.set(key, []); ordenCfdi.push(key); }
    porCfdi.get(key).push(m);
  }
  return ordenCfdi.map(key => conImpuestoAlFinal(porCfdi.get(key)));
}

/**
 * Bloques (uno por CFDI) de ajuste de Contado (Devolución/Cancelación,
 * Descuento, Bonificación, Club Tuberos, Anticipo) — cargo primero, y dentro
 * del mismo lado la cuenta de Ingresos/Devoluciones antes que la de IVA
 * (`conImpuestoAlFinal`). Devolución/Cancelación normalmente NO muestra su
 * abono (reembolso a Clientes/Bancos) — confirmado con el usuario: solo debe
 * verse el cargo (la reversión de Ingresos+IVA). EXCEPCIÓN: cuando el abono
 * es la CREACIÓN de un saldo a favor del cliente (`esAbonoSaldoFavor` —
 * Anticipos Otros / monedero Club Tuberos / su IVA diferido) sí se muestra,
 * porque no es un reembolso sino un nuevo pasivo que el cliente puede usar
 * después — confirmado con el usuario contra un export real.
 *
 * No ordena entre bloques: el caller (`armarBloqueContado`) agrupa cada
 * categoría en su sección correspondiente del export y ordena por
 * serie/folio DENTRO de cada sección (ver esa función para el orden completo).
 *
 * Reemplaza el esquema anterior donde el cargo de un ajuste vivía en el
 * bloque de "Depósitos consolidados" y su abono en el bloque de abonos
 * normales — lejos uno del otro en el archivo (confirmado contra un export
 * real: el cargo y el abono de una misma NC de Club Tuberos aparecían a
 * miles de filas de distancia).
 *
 * @returns {{categoria: string, bloque: object[]}[]} — bloque = movimientos
 *   (cargo+abono) de un mismo CFDI, `categoria` para que el caller decida en
 *   qué sección va (devolucion/descuento/bonificacion → ventas normales;
 *   clubTuberos → su propia sección; anticipo → Anticipos y saldo a favor).
 */
function bloquesAjustesContado(movs) {
  const porCfdi   = new Map();
  const ordenCfdi = [];

  for (const m of movs) {
    const plano     = m.get ? m.get({ plain: true }) : m;
    const categoria = esReglaAnticipo(plano.reglaNombre) ? 'anticipo' : categorizarAjusteContado(plano);
    if (!categoria) continue;
    const key = plano.cfdiUuid ?? Symbol('sin-cfdi');
    if (!porCfdi.has(key)) { porCfdi.set(key, { categoria, movs: [] }); ordenCfdi.push(key); }
    porCfdi.get(key).movs.push(plano);
  }

  const grupos = ordenCfdi.map(key => {
    const { categoria, movs: grupo } = porCfdi.get(key);
    // Anticipo: ningún anticipo debe llevar el subcódigo 22 (2026-09-15,
    // confirmado con el usuario — quitado por completo, ni recepción ni
    // aplicación/cierre).
    const extra = {};
    const cargos = conImpuestoAlFinal(grupo.filter(m => Number(m.debe) > 0)).map(m => ({ ...m, _categoria: categoria, ...extra }));
    // Bonificación (genérica, no Club Tuberos): SIEMPRE solo sus Cargos
    // (Bonificación+IVA), nunca su Abono — mismo criterio que ya existía
    // para Cancelación dentro de 'devolucion' (confirmado con el usuario
    // 2026-09-03, caso real BON-314117/118/119: el Abono no debe mostrarse
    // sin importar a qué cuenta apunte la regla, Clientes o Saldo a Favor).
    const abonosCandidatos = categoria === 'devolucion'
      ? grupo.filter(m => !(Number(m.debe) > 0) && esAbonoSaldoFavor(m))
      : categoria === 'bonificacion'
        ? []
        : grupo.filter(m => !(Number(m.debe) > 0));
    const abonos = conImpuestoAlFinal(abonosCandidatos).map(m => ({ ...m, _categoria: categoria, ...extra }));
    // Anticipo ESTÁNDAR (Reg 22C/23, con NC del SAT): el Cargo NUNCA se
    // muestra en este bloque — solo el Abono (Ingresos+IVA, o el SF liberado)
    // — confirmado con el usuario 2026-08-27 (caso real
    // E0-260800110/E0-260801021). OPA (aplicación de anticipo SIN NC,
    // `REGLAS_MEZCLADAS_CON_VENTAS`) es la EXCEPCIÓN: sus 2 líneas de Cargo
    // (Anticipos/IVA-anticipo) SÍ deben verse — es la única evidencia visible
    // de que el anticipo se aplicó, distinta del Cargo estándar (que
    // duplicaría visualmente la venta, por eso se oculta). Sin esta
    // excepción, la regla de 2026-08-27 se comía también las líneas OPA sin
    // querer (bug real 2026-08-28, caso MONSAN B0-260801098: las 2 líneas
    // Cargo Anticipos/IVA-Anticipo desaparecían del export aunque estaban
    // correctamente marcadas como visibles en `_extraerCobrosSucursal`).
    const cargosOPA = cargos.filter(m => REGLAS_MEZCLADAS_CON_VENTAS.has(m.reglaNombre));
    return { key, categoria, cargos, abonos, cargosOPA };
  });

  // Orden Ingreso → Devolución/Egreso → cierre OPA (confirmado con el
  // usuario 2026-09-08, caso real RAYMUNDO CUELLAR MENDOZA): cuando la
  // venta que aplicó el anticipo (cargosOPA con reglaNombre='OPA') fue
  // luego revertida por un Egreso real (`_redirigirEgresoAnticipoSaldado`,
  // reglaNombre='OPA-REVERSION' — ver `REGLAS_MEZCLADAS_CON_VENTAS`), el
  // grupo del Egreso se intercala ENTRE el Abono de Ingreso de la venta y
  // el Cargo de cierre OPA, en vez de aparecer como bloque aparte después.
  // Antes el orden salía "cierre OPA, Ingreso, Egreso" (cada grupo se arma
  // con cargosOPA primero por el `bloque` de abajo, y los grupos van en el
  // orden en que aparece su primer movimiento) — sin relación visible entre
  // las 3 partes de un mismo evento. Se enlazan por `serie` (el folio del
  // Egreso real, guardado en `cargosOPA[].serie` vía `serieCierreProp` —
  // ver `_redirigirEgresoAnticipoSaldado`/`cfdi-poliza-generator.service.js`
  // — coincide exacto con el folio propio de las líneas del grupo Egreso).
  // El emparejamiento se hace ANTES de recorrer (ver
  // `emparejarCierreOpaConReversion`) para no depender de si la venta o su
  // Egreso llega primero.
  const { egresosOcultos, cierresConReversion } = emparejarCierreOpaConReversion(
    grupos, g => g.cargosOPA);
  const resultado = [];
  for (const g of grupos) {
    // OPA-REVERSION (Cargo Devoluciones+IVA del Egreso + Abono Anticipos+
    // IVA-anticipo reinstalados) se OCULTA del export por completo
    // (confirmado con el usuario 2026-09-15, caso real Puerto Escondido
    // INMOBILIARIA ACROTY O0-260900344) — sigue persistido igual en
    // Postgres (esta función solo arma el Excel), solo deja de mostrarse.
    if (egresosOcultos.has(g.key)) continue;
    if (g.categoria === 'anticipo') {
      if (cierresConReversion.has(g.key)) {
        resultado.push({ categoria: g.categoria, bloque: [...g.abonos, ...g.cargosOPA] });
        continue;
      }
      resultado.push({ categoria: g.categoria, bloque: [...g.cargosOPA, ...g.abonos] });
      continue;
    }
    resultado.push({ categoria: g.categoria, bloque: [...g.cargos, ...g.abonos] });
  }
  return resultado;
}

/**
 * Arma el bloque completo de Contado en 5 secciones, en este orden fijo
 * (confirmado con el usuario):
 *   1. Ventas normales — incluye Devolución/Cancelación y Bonificación
 *      genérica (Descuento igual) — una sola secuencia por serie/folio.
 *   2. Bonificación Club Tuberos — su propia sección, por serie/folio.
 *   3. Cargo consolidado por forma de pago: Efectivo, Tarjeta.
 *   4. Saldo a favor (Recepción y Aplicación), por serie/folio — Anticipo
 *      (estándar con NC del SAT, y OPA sin NC) ya NO va aquí, se mezcla con
 *      Ventas normales (punto 1), ordenado por su propio serie/folio
 *      (confirmado con el usuario 2026-08-19).
 *   5. Transferencia (siempre detallada por CFDI, o agrupada cuando comparte
 *      número de autorización real) y Depósito identificado (forma de pago
 *      sin mapear con depósito bancario real ligado) — al final del export.
 */
// `separarCategorias` (usado solo para la sucursal CEDIS — ver exportContpaqXlsx):
// cuando es `true`, Bonificación (genérica + Club Tuberos) y Descuento/Devolución
// (incluye Cancelación) NO se meten a `ventas` — se devuelven aparte para que el
// caller las arme como sus propias pólizas. Anticipos y depósitos identificados
// no cambian, siguen dentro de `ventas` igual que siempre.
function armarBloqueContado(contado, verdadBancaria, nombresClientes, { separarCategorias = false, bancoRealPorTicket = null, cuentaDepositosReal = null, netpayInfo = null, ticketsPorFactura = null } = {}) {
  // REVERTIDO 2026-08-20: se intentó sumar Cancelación/Devolución en Efectivo
  // al consolidado, pero al cruzar contra el "Reporte de Movimientos en
  // Cajas" real (Hidalgo/B0 11-ago) se confirmó que NO hay ningún movimiento
  // de caja real detrás de esos montos (~$24,136.86 netos) — el reporte solo
  // trae UN retiro real por cancelación ($132.59, ya cubierto por
  // SF-RETIRO-EFECTIVO). "TO-CAN-16"/"TO-DEV-16-EF" son reclasificaciones
  // contables de CFDI cancelado, no efectivo físico — sumarlas inflaba el
  // consolidado sin respaldo real. Cancelación/Devolución vuelven a su
  // tratamiento original: línea individual, fuera del consolidado, sin
  // importar la forma de pago.
  const contadoAjuste = contado.filter(esAjusteContadoMov);
  const contadoNormal = contado.filter(m => !esAjusteContadoMov(m));

  const ajustes = bloquesAjustesContado(contadoAjuste);
  const bloquesDeCategorias = (...categorias) =>
    ajustes.filter(a => categorias.includes(a.categoria)).map(a => a.bloque);

  // Anticipo (estándar con NC del SAT, y OPA sin NC): a diferencia de Saldo a
  // Favor (que sigue en su propio flujo/sección, sin tocar), el Anticipo ya
  // NO va en una sección aparte después de Efectivo/Tarjeta — se mezcla con
  // Ventas normales, ordenado por su propio serie/folio (confirmado con el
  // usuario 2026-08-19: aplica a ambos mecanismos, no solo a OPA).
  const bloquesAnticipoTodos = bloquesDeCategorias('anticipo');

  const bloquesVentas = [
    ...bloquesAbonosNormales(contadoNormal.filter(m => Number(m.haber) > 0)),
    ...(separarCategorias ? [] : bloquesDeCategorias('devolucion', 'descuento', 'bonificacion')),
    // Anticipo siempre va en `bloquesVentas` sin importar `separarCategorias`
    // — a diferencia de devolucion/descuento/bonificacion, no tiene una salida
    // aparte en el modo CEDIS, así que excluirlo aquí lo perdería por completo.
    ...bloquesAnticipoTodos,
  ];
  bloquesVentas.sort((b1, b2) => compararSerieFolio(b1[0], b2[0]));

  const bloquesClubTuberos = separarCategorias ? [] : bloquesDeCategorias('clubTuberos');
  bloquesClubTuberos.sort((b1, b2) => compararSerieFolio(b1[0], b2[0]));

  // Ya no queda ningún bloque de anticipo aparte — todos se mezclaron arriba.
  const bloquesAnticipos = [];

  const { consolidados, depositosIdentificados } =
    consolidarCargos(contadoNormal, 21, false, verdadBancaria, nombresClientes, bancoRealPorTicket, cuentaDepositosReal, netpayInfo);

  const ventasYClubTuberos = enriquecerConceptoConCliente(
    [...bloquesVentas.flat(), ...bloquesClubTuberos.flat()],
    nombresClientes,
    ticketsPorFactura,
  );
  const anticiposEnriquecidos = enriquecerConceptoConCliente(bloquesAnticipos.flat(), nombresClientes);

  const ventas = [...ventasYClubTuberos, ...consolidados, ...anticiposEnriquecidos, ...depositosIdentificados];

  if (!separarCategorias) return ventas;

  const bloquesBonificaciones = [...bloquesDeCategorias('bonificacion'), ...bloquesDeCategorias('clubTuberos')];
  bloquesBonificaciones.sort((b1, b2) => compararSerieFolio(b1[0], b2[0]));

  const bloquesDescuentoDevolucion = [...bloquesDeCategorias('descuento'), ...bloquesDeCategorias('devolucion')];
  bloquesDescuentoDevolucion.sort((b1, b2) => compararSerieFolio(b1[0], b2[0]));

  return {
    ventas,
    bonificaciones:         enriquecerConceptoConCliente(bloquesBonificaciones.flat(), nombresClientes),
    descuentosDevoluciones: enriquecerConceptoConCliente(bloquesDescuentoDevolucion.flat(), nombresClientes),
  };
}

// Igual que `categorizarAjusteContado`, pero también reconoce Anticipo — en
// Crédito no hay bloque de cargo consolidado aparte donde detectarlo, así que
// se agrega aquí como quinta categoría (confirmado con el usuario: mismas 5
// categorías y mismo orden que en Contado).
function categoriaDeGrupoCredito(movs) {
  if (movs.some(m => m.tipoOrigen === TIPO_ORIGEN_BCT || esClubTuberosPorDescripcion(m.concepto) || categoriaPorMarcadorNC(m) === 'clubTuberos')) return 'clubTuberos';
  if (movs.some(m => esVentaConDescuento(m.reglaNombre))) return 'descuento';
  if (movs.some(m => esDevolucionOCancelacion(m) || categoriaPorMarcadorNC(m) === 'devolucion')) return 'devolucion';
  if (movs.some(m => esBonificacionGenerica(m) || categoriaPorMarcadorNC(m) === 'bonificacion')) return 'bonificacion';
  if (movs.some(m => esReglaAnticipo(m.reglaNombre) || REGLAS_MEZCLADAS_CON_VENTAS.has(m.reglaNombre))) return 'anticipo';
  return null;
}

/**
 * Para Crédito (donde cada CFDI conserva sus movimientos completos, sin
 * consolidar): agrupa por CFDI y arma UNA sola secuencia continua por serie/
 * folio ascendente, mezclando ventas normales y ajustes (Devolución,
 * Descuento, Bonificación, Bonificación Club Tuberos, Anticipo) — mismo
 * criterio que `armarBloqueContado` para Contado, confirmado con el usuario:
 * ya no van agrupados por categoría al final, cada CFDI aparece en su
 * posición de folio (el color de fila sigue distinguiendo cada categoría).
 * Reemplaza a `moverBCTAlFinal` para los bloques de Crédito.
 */
// `separarCategorias` (usado solo para la sucursal CEDIS — ver exportContpaqXlsx):
// mismo criterio que `armarBloqueContado` — Bonificación (genérica + Club
// Tuberos) y Descuento/Devolución (incluye Cancelación) se devuelven aparte en
// vez de mezclarse en la secuencia normal. Anticipo (y venta normal, categoría
// `null`) se quedan en `ventas`, igual que siempre.
function moverAjustesAlFinal(movs, { separarCategorias = false } = {}) {
  // Aplanar primero (mismo motivo que `enriquecerConceptoConCliente`): `m`
  // puede ser una instancia de Sequelize, y un spread directo más adelante
  // perdería todos sus campos reales.
  const planos = movs.map(m => (m.get ? m.get({ plain: true }) : m));

  const porCfdi = new Map();
  const ordenCfdi = [];
  for (const m of planos) {
    const key = m.cfdiUuid ?? Symbol('sin-cfdi');
    if (!porCfdi.has(key)) { porCfdi.set(key, []); ordenCfdi.push(key); }
    porCfdi.get(key).push(m);
  }

  const bloques = []; // { categoria: string|null, bloque: object[] }
  for (const key of ordenCfdi) {
    const grupo    = porCfdi.get(key);
    const categoria = categoriaDeGrupoCredito(grupo);
    if (!categoria) {
      // Venta normal a Crédito (sin categoría de ajuste): los Abonos
      // (Ingresos, luego IVA-PPD) van ANTES que el Cargo a Clientes —
      // orden invertido respecto a Devolución/Descuento/Bonificación/
      // Anticipo (esos SÍ van cargo-primero, confirmado 2026-07-23, ver
      // abajo) — confirmado con el usuario 2026-08-18, caso real PAZCUAL
      // HERNANDEZ CORTES/O0-260800214.
      const cargosVenta  = grupo.filter(m => Number(m.debe) > 0);
      const abonosVenta   = conImpuestoAlFinal(grupo.filter(m => !(Number(m.debe) > 0)));
      bloques.push({ categoria: null, bloque: [...abonosVenta, ...cargosVenta] });
      continue;
    }
    // A diferencia de Contado, en Crédito SIEMPRE se muestran los 3 registros
    // de una Devolución/Cancelación (los 2 cargos + su abono, sea reembolso
    // real en banco o saldo a favor) — confirmado con el usuario 2026-07-23.
    // Dentro de cada lado, la cuenta de Ingresos/Devoluciones va antes que la
    // de IVA (`conImpuestoAlFinal`).
    // Anticipo: ningún anticipo debe llevar el subcódigo 22 (2026-09-15,
    // confirmado con el usuario — mismo fix que en `bloquesAjustesContado`).
    const extra = {};
    const cargos = conImpuestoAlFinal(grupo.filter(m => Number(m.debe) > 0)).map(m => ({ ...m, _categoria: categoria, ...extra }));
    const abonosCandidatos = grupo.filter(m => !(Number(m.debe) > 0));
    const abonos = conImpuestoAlFinal(abonosCandidatos).map(m => ({ ...m, _categoria: categoria, ...extra }));
    // Anticipo ESTÁNDAR: el Cargo NUNCA se muestra — ver comentario
    // equivalente en `bloquesAjustesContado` (mismo fix, 2026-08-27, mismo
    // criterio para Contado y Crédito). OPA es la excepción — ver comentario
    // equivalente en `bloquesAjustesContado` (fix 2026-08-28).
    const cargosOPA = cargos.filter(m => REGLAS_MEZCLADAS_CON_VENTAS.has(m.reglaNombre));
    // OPA-REVERSION se oculta del export por completo — ver comentario
    // equivalente en `bloquesAjustesContado` (confirmado con el usuario
    // 2026-09-15). Un grupo cuyo único cargo-anticipo es la reversión (sin
    // ningún 'OPA' de cierre en el mismo grupo) es exactamente el Egreso que
    // revierte la venta; sigue persistido en Postgres, solo deja de mostrarse.
    if (categoria === 'anticipo' && cargosOPA.length > 0 && cargosOPA.every(m => m.reglaNombre === 'OPA-REVERSION')) {
      continue;
    }
    const bloque = categoria === 'anticipo' ? [...cargosOPA, ...abonos] : [...cargos, ...abonos];
    bloques.push({ categoria, bloque });
  }

  bloques.sort((b1, b2) => compararSerieFolio(b1.bloque[0], b2.bloque[0]));

  if (!separarCategorias) return bloques.map(b => b.bloque).flat();

  const deCategorias = (...categorias) =>
    bloques.filter(b => categorias.includes(b.categoria)).map(b => b.bloque).flat();

  return {
    ventas:                 deCategorias(null, 'anticipo'),
    bonificaciones:         deCategorias('bonificacion', 'clubTuberos'),
    descuentosDevoluciones: deCategorias('descuento', 'devolucion'),
  };
}

/**
 * Para las líneas que quedan una por CFDI (el abono de Contado y toda la
 * venta de Crédito — no aplica a los renglones ya consolidados de cargo/
 * depósito): reemplaza el concepto original (descripción de productos, a
 * veces muy larga) por "Nombre del cliente / Serie-Folio".
 *
 * Para movimientos de ajuste (Club Tuberos/Bonificación/Devolución/
 * Cancelación en cualquiera de sus variantes: BON, BEP, BXC, BN, DEV, DVE,
 * CANCELACION, CAC, ANN, CES...), `plano.serie` es la serie-folio de la
 * factura/CFDI (columna C, nunca el marcador -- corregido 2026-07-24) y
 * `plano.concepto` YA trae el marcador del ajuste (ej. "DEV-054861"), puesto
 * por cfdi-mapping.service.js (`_serieMarcadorAjuste`, ver `cfdiToMovimientos`)
 * al momento de generar la póliza -- aquí se detecta con
 * `esConceptoMarcadorAjuste` y se preserva en vez de usar la serie-folio de
 * la factura, para que la columna H siga mostrando el marcador del ajuste.
 */
/**
 * CEDIS (2026-11-27, pedido del usuario; DEV-059842 NC A0-261113595 → OPA-01516 anticipo
 * A0-261113669, DIEGO ANTONIO AQUINO 275.62): una devolución que Kore deja como saldo a favor
 * genera la NC (Cargo Devoluciones + IVA / Abono Clientes, Bancos o Caja por identificar) y un
 * CFDI de anticipo "sin cobro" (Reg 22C: Cargo Bancos por identificar / Abono Anticipos + IVA
 * anticipos) del mismo cliente e importe. No entró dinero: la NC debe salir en DEV junto con la
 * creación de su OPA (Cargo Devoluciones + IVA / Abono Anticipos + IVA anticipos), sin el abono de
 * la NC (el cargo 'Venta Sin Cobro' del anticipo ya no sale en el export), y el anticipo ya no sale
 * en Ventas.
 * Empareja por RFC del receptor e importe (±0.02), una NC con un anticipo.
 * @returns {{ contado: object[], credito: object[], pares: { serieNc: string, abonosOpa: object[] }[] }}
 */
function _juntarDevolucionConSuOpa(contado, credito) {
  const todos = [...contado, ...credito];
  const porSerie = new Map();
  for (const m of todos) {
    if (!porSerie.has(m.serie)) porSerie.set(m.serie, []);
    porSerie.get(m.serie).push(m);
  }
  const ncs = [];
  const anticipos = [];
  for (const [serie, movs] of porSerie) {
    const esNc = movs.every(m => m.tipoComprobante === 'E' && /^devoluci/i.test(m.tipoOrigen || ''));
    if (esNc) {
      const abonos = movs.filter(m => Number(m.haber) > 0 && !(Number(m.debe) > 0));
      if (abonos.length === 1) ncs.push({ serie, rfc: movs[0].rfcReceptor, total: Number(abonos[0].haber), abono: abonos[0] });
      continue;
    }
    // Su Cargo 'Venta Sin Cobro' ya no llega aquí (`_extraerCobrosSucursal` lo quita del export):
    // queda solo el Abono Anticipos + IVA. Con Cargo real (sí hubo cobro) no se toca.
    if (!movs.every(m => /^Reg 22C/i.test(m.reglaNombre || '') && Number(m.haber) > 0 && !(Number(m.debe) > 0))) continue;
    const total = Math.round(movs.reduce((s, m) => s + Number(m.haber), 0) * 100) / 100;
    anticipos.push({ serie, rfc: movs[0].rfcReceptor, total, abonos: movs });
  }
  const fuera = new Set();
  const pares = [];
  for (const nc of ncs) {
    if (!nc.rfc) continue;
    const a = anticipos.find(x => !x.usado && x.rfc === nc.rfc && Math.abs(x.total - nc.total) < 0.02);
    if (!a) continue;
    a.usado = true;
    fuera.add(nc.abono);
    for (const m of a.abonos) fuera.add(m);
    // Anticipo antes que su IVA (mayor importe primero), como el ejemplo del usuario.
    pares.push({ serieNc: nc.serie, abonosOpa: [...a.abonos].sort((x, y) => Number(y.haber) - Number(x.haber)) });
  }
  return { contado: contado.filter(m => !fuera.has(m)), credito: credito.filter(m => !fuera.has(m)), pares };
}

function enriquecerConceptoConCliente(movs, nombresClientes, ticketsPorFactura = null) {
  return movs.map(m => {
    // `m` es una instancia de Sequelize — sus campos reales viven detrás de
    // getters, no como propiedades propias. Un spread directo ({...m}) los
    // pierde todos (quedan `undefined`, y luego `Number(undefined)` = NaN al
    // escribir la celda, lo que corrompe el .xlsx). Hay que aplanar primero.
    const plano  = m.get ? m.get({ plain: true }) : m;
    const nombre = nombresClientes.get((plano.cfdiUuid || '').toUpperCase()) || '';
    const esMarcador = esConceptoMarcadorAjuste(plano.concepto);
    const tickets = ticketsPorFactura && !esMarcador ? _ticketsDeVentaIngreso(plano, ticketsPorFactura) : [];
    const refSerieOMarcador = esMarcador ? plano.concepto : plano.serie;
    const partes = [nombre, ...(tickets.length ? tickets : [refSerieOMarcador])].filter(Boolean);
    return { ...plano, concepto: partes.join(' / ') };
  });
}

// Más tickets que esto (factura que junta muchas ventas sin desglose por
// renglón) deja la factura en la columna H en vez de una lista enorme.
const MAX_TICKETS_CONCEPTO_INGRESO = 3;

/**
 * Ingreso, columna H de un renglón de VENTA: "cliente / venta" en vez de
 * "cliente / factura" (2026-10-14, pedido del usuario, caso real Puerto
 * 12-oct póliza 1242: factura O0-261000076 de la venta O0-261000087 del
 * 3-oct). La columna C sigue con la factura. Ticket del renglón
 * (`serieVentaTicket`/`folioVentaTicket`) o, si no lo trae, los de
 * `documentosRelacionados` de la factura en el ERP. Ajustes (`_categoria`),
 * anticipos/OPA, saldos a favor y Egresos se quedan como estaban.
 */
function _ticketsDeVentaIngreso(plano, ticketsPorFactura) {
  if (plano._categoria || plano.tipoComprobante === 'E' || plano.tipoOrigen === TIPO_ORIGEN_CARGO_ESPECIAL) return [];
  if (esReglaAnticipo(plano.reglaNombre) || REGLAS_MEZCLADAS_CON_VENTAS.has(plano.reglaNombre)) return [];
  if (plano.serieVentaTicket && plano.folioVentaTicket) return [`${plano.serieVentaTicket}-${plano.folioVentaTicket}`];
  const tickets = ticketsPorFactura.get((plano.cfdiUuid || '').toUpperCase()) ?? [];
  return tickets.length <= MAX_TICKETS_CONCEPTO_INGRESO ? tickets : [];
}

/**
 * Ventas (tickets) de cada factura según su copia del ERP
 * (`documentosRelacionados`, serie de almacén A0/B0/G1… — nunca las marcas de
 * ajuste BON/DEV/CANCELACION…), mismo criterio que Cobranza
 * (`_prefetchDoctosPago`). uuid (mayúsculas) → ['O0-261000087', …].
 */
async function construirTicketsPorFactura(cfdiUuids) {
  const mapa = new Map();
  const uuidsUnicos = [...new Set(cfdiUuids.filter(Boolean).map(u => u.toUpperCase()))];
  if (uuidsUnicos.length === 0) return mapa;
  const facturas = await CFDI.find(
    { uuid: { $in: uuidsUnicos.flatMap(u => [u, u.toLowerCase()]) }, source: 'ERP' },
    { uuid: 1, documentosRelacionados: 1 },
  ).lean();
  for (const f of facturas) {
    const tickets = (f.documentosRelacionados ?? [])
      .filter(r => /^[A-Z]\d$/.test(String(r.Serie ?? '').toUpperCase()) && r.Folio)
      .map(r => `${String(r.Serie).toUpperCase()}-${r.Folio}`);
    if (tickets.length) mapa.set(String(f.uuid).toUpperCase(), [...new Set(tickets)]);
  }
  return mapa;
}

/**
 * Genera el archivo .xlsx en el layout de importación de pólizas de CONTPAQi
 * (filas P=encabezado, M1=movimiento, AD=UUID de CFDI asociado), calcado de
 * un archivo real ya importado con éxito por el cliente.
 *
 * @param {object} [overrides] — valores editables desde el formulario previo al
 *   export (todo opcional, cae al cálculo por default si no viene):
 *   { fecha, folioContado, folioCredito, conceptoContado, conceptoCredito }
 */
// Hoja "Tickets cobrados otro día" (2026-12-08, pedido del usuario): tickets
// timbrados en ESTA póliza (Factura Global o factura propia) cuyo cobro fue
// otro día — la contraparte de "Cobros pendientes de facturar". Sale solo de
// lo guardado en poliza_movimientos (sin consultar Kore): el día del cobro es
// la póliza donde el ticket quedó como COBRO-PENDIENTE-FACTURA, o la que trae
// su Cargo cuando aquí quedó oculto (COBRO-DIA-REAL). Marca con ⚠ los dos
// casos que no deberían pasar: Cargo aquí Y en otro día, u oculto aquí sin
// Cargo en ningún otro día.
const _claveTicketOtroDia = (serie, folio) => (serie && folio ? `${String(serie).trim().toUpperCase()}|${String(folio).trim()}` : null);
const _fechaDMA = (iso) => {
  const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(iso ?? ''));
  return m ? `${m[3]}/${m[2]}/${m[1]}` : '';
};

// Tickets de esta póliza que pueden venir de otro día: Cargo real, Cargo
// oculto COBRO-DIA-REAL y "DEPOSITO EN EFECTIVO" no conciliado (informativo).
function _ticketsPropiosOtroDia(poliza, movimientos) {
  const porClave = new Map();
  const agregar = (clave, datos) => {
    if (!clave) return;
    const k = `${clave}|${datos.tipo}`;
    const prev = porClave.get(k);
    if (prev) { prev.monto = Math.round((prev.monto + datos.monto) * 100) / 100; return; }
    porClave.set(k, { clave, ...datos, monto: Math.round(datos.monto * 100) / 100 });
  };
  const facturaPorUuid = new Map();
  for (const m of movimientos) {
    if (m.cfdiUuid && m.serie && !facturaPorUuid.has(m.cfdiUuid)) facturaPorUuid.set(m.cfdiUuid, m.serie);
    if (!(Number(m.debe) > 0)) continue;
    if (m.tipoComprobante === 'E' || m.metodoPago === 'PPD') continue;
    if (m.tipoOrigen === 'Venta Sin Cobro') continue;
    const regla = m.reglaNombre ?? '';
    if (regla === ETIQUETA_COBRO_PENDIENTE_FACTURA || regla.startsWith('SF')) continue;
    const oculto = regla === ETIQUETA_COBRO_YA_CONTABILIZADO;
    if (!oculto && m.tipoOrigen === 'Cobro Sucursal') continue; // cobro de otra sucursal, no timbrado aquí
    agregar(_claveTicketOtroDia(m.serieVentaTicket, m.folioVentaTicket), {
      tipo: oculto ? 'oculto' : 'cargo',
      ticket: `${m.serieVentaTicket}-${m.folioVentaTicket}`,
      factura: m.serie ?? '',
      formaPago: m.formaPago ?? '',
      monto: Number(m.debe) || 0,
    });
  }
  for (const d of poliza.depositosEfectivoNoConciliados ?? []) {
    const [serie, ...resto] = String(d.serie ?? '').split('-');
    const folio = resto.join('-');
    agregar(_claveTicketOtroDia(serie, folio), {
      tipo: 'deposito',
      ticket: d.serie,
      factura: facturaPorUuid.get(d.cfdiUuid) ?? '',
      formaPago: 'DEP. EFECTIVO',
      monto: Number(d.monto) || 0,
    });
  }
  return [...porClave.values()];
}

// Arma las filas a partir de los tickets propios y de sus renglones en OTRAS
// pólizas de Ingreso vigentes (`otras`: { clave, polizaNumero, fecha,
// ventaFecha, reglaNombre }). Solo salen tickets con evidencia de otro día.
function _armarFilasTicketsOtroDia({ fechaPoliza, propios, otras }) {
  const dia = String(fechaPoliza ?? '').slice(0, 10);
  const otrasPorClave = new Map();
  for (const o of otras) {
    if (!o.clave || String(o.fecha).slice(0, 10) === dia) continue;
    const arr = otrasPorClave.get(o.clave) ?? [];
    arr.push(o);
    otrasPorClave.set(o.clave, arr);
  }
  const ordenFecha = (a, b) => String(a.fecha).localeCompare(String(b.fecha));
  const filas = [];
  for (const p of propios) {
    const lista = (otrasPorClave.get(p.clave) ?? []).sort(ordenFecha);
    const pendientes = lista.filter(o => o.reglaNombre === ETIQUETA_COBRO_PENDIENTE_FACTURA);
    const cargos = lista.filter(o => o.reglaNombre !== ETIQUETA_COBRO_PENDIENTE_FACTURA && o.reglaNombre !== ETIQUETA_COBRO_YA_CONTABILIZADO);
    const pend = pendientes[0];
    const fechaPend = pend ? (pend.ventaFecha || pend.fecha) : null;
    const ref = (o) => `póliza ${o.polizaNumero} del ${_fechaDMA(o.fecha)}`;
    let fila = null;
    if (p.tipo === 'oculto') {
      fila = cargos.length
        ? { fechaCobro: cargos[0].fecha, polizaCobro: cargos[0].polizaNumero, estado: `Oculto aquí: su cargo está en la ${ref(cargos[0])}` }
        : { fechaCobro: fechaPend, polizaCobro: pend?.polizaNumero ?? '', estado: '⚠ Oculto aquí y sin cargo en ninguna otra póliza' };
    } else if (p.tipo === 'cargo') {
      if (cargos.length) {
        fila = { fechaCobro: fechaPend ?? cargos[0].fecha, polizaCobro: pend?.polizaNumero ?? cargos[0].polizaNumero, estado: `⚠ Cargo aquí y también en la ${ref(cargos[0])}` };
      } else if (pend) {
        fila = { fechaCobro: fechaPend, polizaCobro: pend.polizaNumero, estado: `Cargo en esta póliza (pendiente de facturar en la ${ref(pend)})` };
      }
    } else if (p.tipo === 'deposito' && pend) {
      fila = { fechaCobro: fechaPend, polizaCobro: pend.polizaNumero, estado: 'Depósito en efectivo no conciliado: informativo, sin cargo' };
    }
    if (!fila) continue;
    filas.push({
      ticket: p.ticket, factura: p.factura, formaPago: p.formaPago, monto: p.monto,
      fechaCobro: _fechaDMA(fila.fechaCobro), polizaCobro: fila.polizaCobro ?? '', estado: fila.estado,
      _orden: String(fila.fechaCobro ?? ''),
    });
  }
  filas.sort((a, b) => a._orden.localeCompare(b._orden) || String(a.ticket).localeCompare(String(b.ticket)));
  return filas.map(({ _orden, ...f }) => f);
}

async function _ticketsCobradosOtroDia(poliza, movimientos) {
  if (poliza.tipo !== 'I') return [];
  const propios = _ticketsPropiosOtroDia(poliza, movimientos);
  if (!propios.length) return [];
  const pares = [...new Set(propios.map(p => p.clave))].map(k => k.split('|'));
  const rows = await sequelize.query(
    `SELECT UPPER(m.serie_venta_ticket) AS serie, m.folio_venta_ticket AS folio,
            p.numero AS "polizaNumero", TO_CHAR(p.fecha, 'YYYY-MM-DD') AS fecha,
            TO_CHAR(m.venta_fecha, 'YYYY-MM-DD') AS "ventaFecha", m.regla_nombre AS "reglaNombre"
       FROM poliza_movimientos m
       JOIN polizas p ON p.id = m.poliza_id
      WHERE p.tipo = 'I'
        AND p.estado <> 'cancelada'
        AND p.id <> :id
        AND p.rfc = :rfc
        AND p.fecha BETWEEN (CAST(:fecha AS date) - 120) AND (CAST(:fecha AS date) + 120)
        AND m.debe > 0
        AND COALESCE(m.tipo_comprobante, '') <> 'E'
        AND COALESCE(m.tipo_origen, '') NOT IN ('Venta Sin Cobro', 'Cobro Sucursal')
        AND COALESCE(m.regla_nombre, '') NOT LIKE 'SF%'
        AND (UPPER(m.serie_venta_ticket), m.folio_venta_ticket) IN (:pares)`,
    { replacements: { id: poliza.id, rfc: poliza.rfc, fecha: String(poliza.fecha).slice(0, 10), pares }, type: QueryTypes.SELECT },
  );
  const otras = rows.map(r => ({ ...r, clave: _claveTicketOtroDia(r.serie, r.folio) }));
  return _armarFilasTicketsOtroDia({ fechaPoliza: poliza.fecha, propios, otras });
}

async function exportContpaqXlsx(id, overrides = {}) {
  let poliza = await repo.findByIdLight(id);
  if (!poliza) throw new NotFoundError('Póliza');

  // Persistir cualquier cruce banco-real pendiente ANTES de armar el Excel —
  // así lo que se exporta y lo que queda guardado en poliza_movimientos
  // siempre coinciden, en vez de que el export lo calcule aparte cada vez
  // (ver `_resolverYPersistirCuentasBanco`). Cambiar la cuenta no altera
  // debe/haber, así que es seguro para cualquier estado excepto 'cancelada'.
  if (poliza.estado !== 'cancelada') {
    ({ poliza } = await _resolverYPersistirCuentasBanco(poliza));
  }

  let movimientos = poliza.movimientos ?? [];

  // Hoja "Tickets cobrados otro día" (ver `_ticketsCobradosOtroDia`): con la
  // póliza completa. Si la consulta falla, el Excel sale sin esa hoja.
  let filasTicketsOtroDia = [];
  if (poliza.tipo === 'I') {
    try {
      filasTicketsOtroDia = await _ticketsCobradosOtroDia(poliza, movimientos);
    } catch (err) {
      const { logger } = require('../../../shared/utils/logger');
      logger.warn(`[exportContpaqXlsx] tickets cobrados otro día no disponible para póliza ${poliza.id}: ${err.message}`);
    }
  }

  // Folio CONTPAQi de Ingreso: nunca fuera del rango de la sucursal (ver
  // RANGOS_FOLIO_CONTPAQ_INGRESO). Con la póliza completa, antes del filtro
  // por sucursal de abajo.
  const rangoContpaq = _rangoFolioContpaqIngreso(poliza);
  if (rangoContpaq) {
    _validarFolioEnRango(overrides.folioContado ?? null, rangoContpaq, 'de Contado');
    _validarFolioEnRango(overrides.folioCredito ?? null, rangoContpaq, 'de Crédito');
  }

  // Filtro opcional por sucursal (centro de costo). Cuando `centroCostoIds` viene
  // definido, sólo se exportan los movimientos de esas sucursales; de lo contrario
  // se exporta la póliza completa (todas las sucursales) como siempre.
  if (overrides.centroCostoIds != null && overrides.centroCostoIds.length > 0) {
    const ids = overrides.centroCostoIds.map(Number);
    movimientos = movimientos.filter(m => ids.includes(Number(m.centroCostoId)));
    if (movimientos.length === 0) {
      throw new ValidationError('Las sucursales seleccionadas no tienen movimientos en esta póliza.');
    }
  }

  // CEDIS es la única sucursal donde, además de Contado/Crédito, se piden
  // Bonificaciones y Descuentos/Devoluciones/Cancelaciones como pólizas propias
  // (ver rama `esCedis` más abajo) — el resto de sucursales sigue igual.
  // Basta con que la MAYORÍA de renglones sea de CEDIS (2026-10-01, póliza
  // 1058 CEDIS 2-sep): un solo renglón con centro de otra sucursal
  // (C0-260900073 "factura cancelada, cobro real", centro CONSTRUCASA) hacía
  // que los 11,710 renglones salieran en un solo archivo, sin separar
  // Bonificaciones ni Descuentos y Devoluciones.
  // Solo aplica a Ingreso (2026-10-27, póliza 1427 Cobranza CEDIS 25-oct):
  // Cobranza/Egreso arman un único bloque con tipoVenta null, así que si todos
  // sus renglones eran de CEDIS el reparto Ventas/Bonificaciones/Descuentos
  // tronaba con "Cannot read properties of undefined (reading 'push')".
  // Antes de quitar cobros de sucursal/consolidar: centro de costo de los
  // depósitos en efectivo ligados a factura (ver `_renglonesDepositoEfectivoFactura`).
  const movimientosOriginales = movimientos;
  const esMovCedis = m => (m.centroCostoObj?.sucursal || '').trim().toUpperCase() === 'CEDIS';
  const esCedis = poliza.tipo === 'I' && movimientos.length > 0
    && movimientos.filter(esMovCedis).length * 2 > movimientos.length;

  const sinCuenta = movimientos.filter(m => m.cuentaFaltante || m.cuentaId == null);
  if (sinCuenta.length > 0) {
    throw new ValidationError(
      `Hay ${sinCuenta.length} movimiento(s) con cuenta faltante en el catálogo — asígnalas antes de exportar a CONTPAQ.`,
    );
  }

  const fechaFinal = overrides.fecha ? new Date(overrides.fecha) : new Date(poliza.fecha);

  // Sin 'AD' para facturas de otra sucursal (2026-11-12, pedido del usuario,
  // caso Global HIDALGO B0-261100739 / CE43C1DB… saliendo en CEDIS, ATZOMPA,
  // REFORMA y SIMBOLOS del 7-nov): ver `_uuidsSoloCobroOtraSucursal`.
  const uuidsSinAD = poliza.tipo === 'I' ? _uuidsSoloCobroOtraSucursal(movimientos) : null;

  // Verdad bancaria: para saber si un cobro fue realmente por transferencia,
  // se prefiere el movimiento bancario real (bank_movements) sobre el
  // `formaPago` que el CFDI declara — ver `construirVerdadBancaria`. Solo
  // para el flujo NORMAL (misma sucursal, vía `consolidarCargos`/
  // `armarBloqueContado`) — los "Cobro Sucursal" (`_extraerCobrosSucursal`)
  // ya resuelven su propio depósito real en generación (`bancoPorVenta` en
  // cobros-sucursal-puente.service.js, más preciso: por `erpLinks.serie`+
  // `folioExterno`, no por `folioFiscal`). Usar `construirVerdadBancaria`
  // (por `folioFiscal`) para esas filas también pisaba la cuenta del lado
  // VENDEDOR de una factura PPD (Clientes/cuenta puente), que comparte el
  // mismo `cfdiUuid` que el lado cobrador — confirmado con el usuario
  // 2026-08-04.
  // En líneas de Cobranza partidas por factura, `facturaUuid` (uuid real de
  // la factura liquidada) tiene prioridad sobre `cfdiUuid` (uuid del Pago) —
  // bank_movements.erpLinks.folioFiscal se liga al uuid de la factura
  // original, no al del Pago que la liquida (confirmado con datos reales
  // 2026-09-01, ver diag-bancario-pago.js). Para Ingreso `facturaUuid` nunca
  // se llena, así que este cambio no afecta ese flujo.
  // `fechaFinal` (el día de esta póliza) se pasa para desambiguar cuando el
  // mismo ticket/factura tiene 2+ depósitos reales ligados en fechas
  // distintas (ver docstring de `construirVerdadBancaria`, caso real CEDIS
  // 12-sep).
  const verdadBancaria = await construirVerdadBancaria(
    movimientos.map(m => ({ cfdiUuid: m.facturaUuid || m.cfdiUuid, serie: m.serie })), undefined, fechaFinal,
    opcionesVerdadBancariaExport(poliza, movimientos),
  );
  // "Depósitos consolidados (Efectivo)"/"(Tarjeta)" — confirmado con el
  // usuario 2026-09-10: para TODAS las sucursales, ambos van a la cuenta
  // bancaria real 1102011001 (BBVA) en vez de las genéricas Caja/Bancos por
  // identificar. Distinto de `verdadBancaria` (que resuelve por cfdiUuid,
  // caso a caso): este es un default FIJO por etiqueta de consolidado, sin
  // importar la factura — no toca "Cobro de otra sucursal" (`_extraerCobrosSucursal`
  // ya lo saca de este pipeline antes de llegar a `consolidarCargos`).
  const cuentaDepositosReal = await AccountPlan.findOne({
    where: { codigo: '1102011001' }, attributes: ['id', 'codigo', 'nombre'], raw: true,
  });
  // NetPay: depósito neto real + comisión para las ventas Tarjeta cobradas
  // por una terminal NetPay conocida (ver `construirNetpayInfo`) — sobre
  // `movimientos` ya filtrado por `overrides.centroCostoIds` (arriba), así
  // que respeta el mismo alcance de sucursales que el resto del export.
  // Solo aplica a pólizas de Ingreso (tipo 'I') — Cobranza/Pago nunca trae
  // movimientos con tipoOrigen='Venta' (el único candidato que acepta
  // `construirNetpayInfo`), así que esta consulta nunca aportaba nada ahí;
  // se condiciona para no pagar el costo de las queries a AccountPlan/Terminal
  // en cada export de Cobranza (2026-09-21, pedido explícito del usuario).
  // VENTAS SHOPIFY (2026-11-05): su Tarjeta sale antes de NetPay y del
  // consolidado (ver `construirVentasShopifyInfo`).
  const shopifyInfo = poliza.tipo === 'I' && cuentaDepositosReal
    ? await construirVentasShopifyInfo(movimientos, fechaFinal)
    : { ids: new Set(), porCentro: new Map() };
  const netpayInfo = poliza.tipo === 'I'
    ? await construirNetpayInfo(shopifyInfo.ids.size ? movimientos.filter(m => !shopifyInfo.ids.has(m.id)) : movimientos, fechaFinal)
    : { matchedIds: new Set(), porCentro: new Map(), cuentasComision: null };
  // Mismo camino que una línea ligada a NetPay: fuera del consolidado de Tarjeta.
  for (const id of shopifyInfo.ids) netpayInfo.matchedIds.add(id);
  netpayInfo.shopifyPorCentro = shopifyInfo.porCentro;
  // Autorización real de Tarjeta por TICKET (no por CFDI completo, ver
  // `construirBancoRealPorTicket`) — solo las líneas partidas por
  // el desglose real de cobro traen `serieVentaTicket`/`folioVentaTicket`.
  const bancoRealPorTicket = await construirBancoRealPorTicket(
    movimientos.map(m => ({ serieVentaTicket: m.serieVentaTicket, folioVentaTicket: m.folioVentaTicket })),
  );

  // Recepciones de anticipo 'Venta Sin Cobro' con depósito propio en Bancos
  // (ver `_renglonesDepositoAnticipos`) — antes de que `_extraerCobrosSucursal`
  // quite su Cargo.
  const cargosAnticipoSinCobro = poliza.tipo === 'I' ? movimientos.filter(_esCargoAnticipoSinCobro) : [];

  // Cobros de sucursal: se sacan ANTES del pipeline de Contado/Crédito (nunca
  // deben pasar por consolidarCargos) y se reinyectan ya armados una vez que
  // `bloques` está listo (ver _inyectarCobrosSucursal más abajo).
  const { resto: movimientosSinCobroSucursal, filas: filasCobroSucursal, filasOtrosIngresos, filasSaldoFavorUsado, filasTarjetaCobroSucursal, filasCobroPendienteFactura } = _extraerCobrosSucursal(
    movimientos,
    await AccountPlan.findOne({ where: { codigo: CODIGO_CUENTA_CAJA_POR_IDENTIFICAR }, attributes: ['id', 'codigo', 'nombre'], raw: true }),
    netpayInfo.matchedIds,
    // Tarjeta de otra sucursal → Caja (2026-11-10).
    await AccountPlan.findOne({ where: { codigo: CODIGO_CUENTA_CAJA_TARJETA_COS }, attributes: ['id', 'codigo', 'nombre'], raw: true }),
  );
  movimientos = movimientosSinCobroSucursal;

  // MEDIDA TEMPORAL (2026-08-25, pedida por el usuario, caso real ELECTRICA
  // MEXICANA DE ANTEQUERA B0-260801134) — QUITADA 2026-08-26 (confirmado con
  // el usuario, caso real Hidalgo 11-ago: comparando contra el Reporte de
  // Movimientos en Cajas oficial del ERP, estos residuos < $10 SÍ son dinero
  // real cobrado físicamente ese día — ocultarlos del consolidado hacía que
  // "Depósitos consolidados (Efectivo)" quedara $82.94 por debajo del total
  // oficial). Los residuos de Venta, sin importar el monto, ya NO se ocultan
  // a "Otros Ingresos" — se quedan en el consolidado normal, igual que
  // cualquier otra venta.

  // Nombres de cliente — para el bloque de Crédito (cada CFDI es su propia
  // línea) y también para la hoja de desglose de los consolidados de Contado
  // (ahí cada CFDI se resume en un total, pero el desglose sí lista cada uno).
  const nombresClientes = await construirNombresClientes(movimientos.map(m => m.cfdiUuid));
  // Ingreso: columna H de las ventas con el ticket, no la factura (ver `_ticketsDeVentaIngreso`).
  const ticketsPorFactura = poliza.tipo === 'I' ? await construirTicketsPorFactura(movimientos.map(m => m.cfdiUuid)) : null;

  // Las pólizas de Ingresos con movimientos de Contado y de Crédito mezclados se
  // exportan como DOS pólizas de CONTPAQi (folios consecutivos) dentro del mismo
  // archivo/hoja — Numo por dentro sigue manejando una sola póliza combinada.
  // `metodoPago` ya viene poblado desde cfdiToMovimientos → satMeta (cfdi-mapping.service.js).
  //
  // poliza.concepto es la única fuente de la fecha/sucursal (ver
  // _construirConceptoIngresoBase en cfdi-poliza-generator.service.js) — aquí
  // solo se le inserta el calificativo Contado/Credito para columna G del
  // Excel, nunca se recalcula la fecha para evitar que se desincronice del
  // encabezado (columna B, `fechaFinal`). Pólizas viejas (concepto formato
  // "CFDIs MM/YYYY...") conservan su comportamiento anterior.
  const _conceptoConTipoVenta = (tipoVenta, sufijoLegacy) => poliza.concepto?.startsWith('Ingresos por Ventas ')
    ? poliza.concepto.replace('Ingresos por Ventas ', `Ingresos por Ventas de ${tipoVenta} `)
    : sufijoLegacy;

  let bloques;
  if (poliza.tipo === 'I') {
    const contado = movimientos.filter(m => m.metodoPago !== 'PPD');
    const credito = movimientos.filter(m => m.metodoPago === 'PPD');

    if (esCedis) {
      // Devolución que quedó como saldo a favor (2026-11-27, pedido del usuario: CEDIS 26-nov
      // DEV-059842 / OPA-01516): la NC sale en DEV junto con la creación de su OPA, y el anticipo
      // ya no sale en Ventas (ver `_juntarDevolucionConSuOpa`).
      const juntas = _juntarDevolucionConSuOpa(contado, credito);
      contado.splice(0, contado.length, ...juntas.contado);
      credito.splice(0, credito.length, ...juntas.credito);
      // CEDIS: hasta 6 pólizas — Contado, Crédito, Bonificaciones de Contado,
      // Bonificaciones de Crédito, Descuentos/Devoluciones/Cancelaciones de
      // Contado y de Crédito. Solo se genera la que tenga movimientos —
      // mismo principio que ya usa el resto de sucursales cuando falta
      // Contado o Crédito (folios consecutivos, sin huecos).
      const cSplit = contado.length > 0
        ? armarBloqueContado(contado, verdadBancaria, nombresClientes, { separarCategorias: true, bancoRealPorTicket, cuentaDepositosReal, netpayInfo, ticketsPorFactura })
        : { ventas: [], bonificaciones: [], descuentosDevoluciones: [] };
      const rSplit = credito.length > 0
        ? moverAjustesAlFinal(credito, { separarCategorias: true })
        : { ventas: [], bonificaciones: [], descuentosDevoluciones: [] };

      // La creación de la OPA va justo después de su NC, en el bloque DEV donde quedó la NC.
      // Si la NC no quedó en DEV (no debería), la OPA va al final del DEV de Crédito para no descuadrar.
      // El DEV de Crédito se enriquece al armar el bloque (`push` de abajo); el de Contado ya viene
      // enriquecido, así que ahí la OPA se enriquece aquí (dos veces perdería el "OPA-xxxxx").
      for (const { serieNc, abonosOpa } of juntas.pares) {
        const dev = [rSplit.descuentosDevoluciones, cSplit.descuentosDevoluciones]
          .find(d => d.some(m => m.serie === serieNc)) ?? rSplit.descuentosDevoluciones;
        const opa = dev === cSplit.descuentosDevoluciones ? enriquecerConceptoConCliente(abonosOpa, nombresClientes) : abonosOpa;
        let i = dev.length - 1;
        dev.forEach((m, k) => { if (m.serie === serieNc) i = k; });
        dev.splice(i + 1, 0, ...opa);
      }

      let folio = overrides.folioContado ?? poliza.numero;
      bloques = [];
      const push = (tipoVenta, movs, folioOverride) => {
        if (!movs.length) return;
        bloques.push({
          tipoVenta,
          movs,
          folio:    folioOverride ?? folio++,
          concepto: _conceptoConTipoVenta(tipoVenta, `${poliza.concepto} - ${tipoVenta}`),
        });
      };
      // `armarBloqueContado` (Contado) ya enriquece el concepto internamente;
      // `moverAjustesAlFinal` (Crédito) no lo hace — mismo patrón que el
      // camino legado (línea de abajo: `enriquecerConceptoConCliente(moverAjustesAlFinal(credito), ...)`).
      push('Contado',                              cSplit.ventas,                                                         overrides.folioContado);
      push('Credito',                              enriquecerConceptoConCliente(rSplit.ventas, nombresClientes, ticketsPorFactura), overrides.folioCredito);
      push('Bonificaciones de Contado',             cSplit.bonificaciones);
      push('Bonificaciones de Crédito',             enriquecerConceptoConCliente(rSplit.bonificaciones, nombresClientes));
      push('Cancelaciones y Devoluciones de Contado', cSplit.descuentosDevoluciones);
      push('Cancelaciones y Devoluciones de Crédito', enriquecerConceptoConCliente(rSplit.descuentosDevoluciones, nombresClientes));

      if (bloques.length === 0) {
        throw new ValidationError('No hay movimientos para generar la póliza de CEDIS.');
      }
    } else

    bloques = (contado.length > 0 && credito.length > 0)
      ? [
          // Contado: la práctica contable real solo registra el abono (Ingreso+IVA)
          // por CFDI, y el cargo va consolidado por cuenta/centro de costo (no por
          // factura) — refleja el depósito real de caja/banco del periodo.
          {
            tipoVenta: 'Contado',
            movs:      armarBloqueContado(contado, verdadBancaria, nombresClientes, { bancoRealPorTicket, cuentaDepositosReal, netpayInfo, ticketsPorFactura }),
            folio:     overrides.folioContado   ?? poliza.numero,
            concepto:  overrides.conceptoContado ?? _conceptoConTipoVenta('Contado', `${poliza.concepto} - Ventas de Contado`),
          },
          {
            tipoVenta: 'Credito',
            movs:      enriquecerConceptoConCliente(moverAjustesAlFinal(credito), nombresClientes, ticketsPorFactura),
            folio:     overrides.folioCredito   ?? (poliza.numero + 1),
            concepto:  overrides.conceptoCredito ?? _conceptoConTipoVenta('Credito', `${poliza.concepto} - Ventas de Crédito`),
          },
        ]
      // Un solo tipo de venta presente: no hace falta un segundo folio, pero si
      // es Contado igual se consolida el cargo (no se deja uno por factura);
      // en ambos casos (Contado o Crédito) se enriquece el concepto con cliente y serie-folio.
      : [{
          tipoVenta: null,
          movs:      contado.length > 0
            ? armarBloqueContado(contado, verdadBancaria, nombresClientes, { bancoRealPorTicket, cuentaDepositosReal, netpayInfo, ticketsPorFactura })
            : enriquecerConceptoConCliente(moverAjustesAlFinal(movimientos), nombresClientes, ticketsPorFactura),
          folio:     overrides.folioContado   ?? poliza.numero,
          concepto:  overrides.conceptoContado ?? _conceptoConTipoVenta(contado.length > 0 ? 'Contado' : 'Credito', poliza.concepto),
        }];
  } else {
    // Pólizas de Pago (cobros de facturas PPD): internamente son tipo 'D',
    // identificables porque sus movimientos traen tipoComprobante='P'. El cargo
    // (dinero recibido en Caja/Bancos) se consolida igual que en Contado, pero
    // con subcódigo 20 (PPD) en vez de 21 (PUE) — no aplica el caso OPA aquí,
    // los cobros de PPD nunca son "Recepción de Anticipo".
    const esPagos = movimientos.some(m => m.tipoComprobante === 'P');
    bloques = [{
      tipoVenta: null,
      movs:      esPagos
        ? anotarCargosPorFacturaSinAgrupar(movimientos, 20, verdadBancaria, nombresClientes, { fechaPoliza: fechaFinal })
        : ordenarCargoAntesDeAbono(movimientos),
      folio:     overrides.folioContado   ?? poliza.numero,
      concepto:  overrides.conceptoContado ?? poliza.concepto,
    }];
  }

  if (rangoContpaq) await _aplicarFoliosContpaqIngreso(poliza, bloques, rangoContpaq, overrides);

  _inyectarCobrosSucursal(bloques, filasCobroSucursal, filasTarjetaCobroSucursal);
  if (cargosAnticipoSinCobro.length) {
    _inyectarDepositosAnticipo(bloques, await _renglonesDepositoAnticipos(cargosAnticipoSinCobro, nombresClientes));
  }
  if (poliza.tipo === 'I' && poliza.depositosEfectivoNoConciliados?.length) {
    const { renglones, contabilizados } = await _renglonesDepositoEfectivoFactura(poliza, movimientosOriginales, nombresClientes);
    _inyectarDepositosAnticipo(bloques, renglones);
    poliza._depositosEfectivoContabilizados = contabilizados;
  }
  if (poliza.tipo === 'I' && filasOtrosIngresos.length) {
    const cuentaOtrosIngresos = await AccountPlan.findOne({
      where: { codigo: CUENTA_OTROS_INGRESOS_CONSOLIDADO }, attributes: ['id', 'codigo', 'nombre'], raw: true,
    });
    _inyectarOtrosIngresos(bloques, filasOtrosIngresos, cuentaOtrosIngresos);
  }

  // Retiros de EFECTIVO de caja (/desgloses-salidas/caja) — se restan de
  // "Depósitos consolidados (Efectivo)" y se anotan en el desglose
  // (_detalle) para que quede visible de dónde salió el ajuste. Confirmado
  // con el usuario 2026-09-11 (caso real Hidalgo 3-sep: RETIRO DE EFECTIVO
  // $253,965.64). Solo Ingreso (tipo 'I') — Pagos/Egresos no tienen esta línea.
  //
  // El nombre exacto de `tipoMovimiento` varía día a día (verificado con
  // datos reales: 3-sep solo trae "RETIRO DE EFECTIVO"; 1-sep en cambio trae
  // "RETIRO POR FALTANTE DE EFECTIVO EN EL CIERRE DE SESIÓN" y "RETIRO POR
  // DEVOLUCION Y/O CANCELACION DE VENTA", pero NO "RETIRO DE EFECTIVO") — por
  // eso se hace match por PREFIJO ("RETIRO...") en vez de una lista fija de
  // nombres exactos, confirmado con el usuario el mismo día para estos 3
  // casos. "Salida por Transferencia" y "CIERRE CAJA" NUNCA se restan — ese
  // efectivo se convirtió en un depósito bancario real que ya se cuenta
  // aparte (restarlo también duplicaría la resta), y ninguno de los dos
  // empieza con "RETIRO" así que el prefijo ya los excluye por sí solo.
  //
  // "RETIRO POR DEVOLUCION Y/O CANCELACION DE VENTA" se EXCLUYE a propósito
  // del match por prefijo — investigado y CONFIRMADO doble conteo real
  // 2026-09-11 (Hidalgo 1-sep, póliza 755): el ERP ya reportaba este mismo
  // retiro ($337.99, ticket B0-260900062) como ajuste `SF-RETIRO-EFECTIVO`
  // DENTRO del consolidado de Venta/Efectivo (ver `ajustesEfectivoRetiroSF`
  // en cfdi-poliza-generator.service.js — devolución que genera Saldo a Favor
  // y el cliente lo retira en efectivo, mismo monto exacto). Restarlo TAMBIÉN
  // aquí duplicaba la resta. Ambos mecanismos parten del mismo dato real
  // (`usos[].serieOrigen==='ABO'` en `/saldos-favor`, que es el mismo evento
  // que `/desgloses-salidas/caja` reporta con este tipoMovimiento) — por eso
  // se excluye explícitamente, aunque SÍ empiece con "RETIRO".
  const RETIRO_EXCLUIDO_DOBLE_CONTEO = 'RETIRO POR DEVOLUCION Y/O CANCELACION DE VENTA';
  // "RETIRO DE DEPOSITO EN EFECTIVO" (RDPE) NUNCA se resta (confirmado con el
  // usuario 2026-11-20, caso real Ferrocarril 18-nov: RDPE $100,000 en CAJA
  // VENTAS 2 dejó "Depósitos consolidados (Efectivo)" en −$35,420.28 → salía
  // como Abono). No es efectivo de ventas que salió de caja: saca dinero que
  // entró como depósito, igual que "Salida por Transferencia"/"CIERRE CAJA".
  const _esRetiroNoRestable = (s) => {
    const abrev = (s.tipoMovimiento?.abreviatura || '').trim().toUpperCase();
    const nombre = (s.tipoMovimiento?.nombre || '').trim().toUpperCase();
    return abrev === 'RDPE' || nombre.startsWith('RETIRO DE DEPOSITO');
  };
  if (poliza.tipo === 'I') {
    const fechaYMD = fechaFinal.toISOString().slice(0, 10);
    // `centroCosto`/`centroCostoObj.clave` (ej. "111") es la clave NUMÉRICA
    // que se muestra en columna/se usa para agrupar líneas — el ERP no la
    // reconoce como "almacen". El endpoint espera `serieFacturacion` (ej.
    // "B0"), un campo DISTINTO del mismo `CentroCosto` (bug real 2026-09-11:
    // usar `clave` aquí hacía que /desgloses-salidas/caja nunca encontrara
    // nada, sin lanzar error — la resta simplemente nunca se aplicaba).
    const serieDeClave = new Map(); // clave (ej. "111") → serieFacturacion (ej. "B0")
    for (const m of movimientos) {
      const clave = m.centroCostoObj?.clave ?? m.centroCosto ?? null;
      const serie = m.centroCostoObj?.serieFacturacion ?? null;
      if (clave && serie && !serieDeClave.has(clave)) serieDeClave.set(clave, serie);
    }
    if (serieDeClave.size) {
      // RETD ("RETIRO POR DEVOLUCION Y/O CANCELACION DE VENTA") se resta
      // SOLO cuando devuelve un "Cobro sin factura" del mismo día (confirmado
      // con el usuario 2026-09-24, caso real CONSTRUCASA 22-sep: tickets sin
      // factura C0-260904264 $115.16 y C0-260904353 $16.27, cobrados y
      // devueltos el mismo día — el reporte de caja los netea en $0 y la
      // póliza dejaba contado el cobro sin nada que descontara la salida).
      // En cualquier otro caso el RETD ya está representado: ticket con
      // factura → su Devolución/Cancelación (CFDI) ya abona Caja en su propio
      // renglón; saldo a favor retirado → `SF-RETIRO-EFECTIVO`; venta y
      // cancelación el mismo día → el cobro ni entra al consolidado (restarlo
      // dejaba de menos, ej. Hidalgo 1-sep póliza 742, $337.99 — el doble
      // conteo que motivó la exclusión de 2026-09-11). La salida no trae el
      // ticket, así que se empareja por centro + monto (±$0.01), consumiendo
      // cada "Cobro sin factura" una sola vez.
      const cobrosSinFacturaPorCentro = new Map(); // clave → [montos COBRO-SIN-FACTURA]
      for (const m of movimientos) {
        if (m.reglaNombre !== 'COBRO-SIN-FACTURA' || !(Number(m.debe) > 0)) continue;
        const clave = m.centroCostoObj?.clave ?? m.centroCosto ?? null;
        if (!clave) continue;
        if (!cobrosSinFacturaPorCentro.has(clave)) cobrosSinFacturaPorCentro.set(clave, []);
        cobrosSinFacturaPorCentro.get(clave).push(Number(m.debe));
      }
      const retirosPorCentro = new Map(); // clave → { monto, montoRetd } (para emparejar con mov.centroCosto)
      const retirosInformativos = [];      // RETIRO* que ya no restan → Desglose Consolidado
      poliza._retirosInformativos = retirosInformativos;
      for (const [claveCentro, serieAlmacen] of serieDeClave) {
        let salidas = [];
        try {
          salidas = await obtenerDesglosesSalidasCajaPorAlmacen({
            rfc: poliza.rfc, almacen: serieAlmacen,
            fechaDesde: `${fechaYMD}T00:00:00-06:00`, fechaHasta: `${fechaYMD}T23:59:59-06:00`,
          });
        } catch (e) {
          // Solo-lectura/informativo — si el ERP falla, no debe tumbar el export completo.
          const { logger } = require('../../../shared/utils/logger');
          logger.warn(`[exportContpaqXlsx] /desgloses-salidas/caja falló para ${serieAlmacen} ${fechaYMD}: ${e.message}`);
          continue;
        }
        // 2026-12-21 (decisión del usuario, igual que la ficha de efectivo desde
        // el 26-nov/17-dic): los RETIRO* de caja YA NO se restan — RETIRO DE
        // EFECTIVO (RETEF), RETIRO POR TRASLADO AL BANCO (RTB)… salvo el faltante (RPF).
        // Solo informativos en el Desglose Consolidado. Caso real CEDIS 17-dic:
        // RTB $940,695.50 (el efectivo que CEDIS lleva al banco; las demás
        // sucursales lo hacen con "Salida por Transferencia", que nunca restó)
        // + RETEF $15,000 + RPF $1.89 dejaban el consolidado en −$533,913.45.
        // Mismo motivo que el RDPE del 20-nov (Ferrocarril 18-nov −$35,420.28).
        // Siguen restando (usuario 2026-12-21: "en pólizas solo resta retiro por
        // faltante"): el RETIRO POR FALTANTE DE EFECTIVO (RPF) y el RETD que
        // devuelve un "Cobro sin factura" (abajo).
        const esFaltante = s => String(s.tipoMovimiento?.abreviatura ?? '').trim().toUpperCase() === 'RPF'
          || (s.tipoMovimiento?.nombre || '').trim().toUpperCase().startsWith('RETIRO POR FALTANTE');
        const retiroEfectivo = salidas.filter(esFaltante).reduce((sum, s) => sum + (Number(s.montoRetirado) || 0), 0);
        const informativos = new Map();
        for (const s of salidas) {
          const nombre = (s.tipoMovimiento?.nombre || '').trim().toUpperCase();
          if (!nombre.startsWith('RETIRO') || nombre === RETIRO_EXCLUIDO_DOBLE_CONTEO || _esRetiroNoRestable(s) || esFaltante(s)) continue;
          const etiqueta = [s.tipoMovimiento?.abreviatura, s.tipoMovimiento?.nombre].filter(Boolean).join(' ').trim();
          const monto = Number(s.montoRetirado) || 0;
          if (monto > 0) informativos.set(etiqueta, Math.round(((informativos.get(etiqueta) ?? 0) + monto) * 100) / 100);
        }
        for (const [etiqueta, monto] of informativos) {
          retirosInformativos.push({ centroCosto: claveCentro, etiqueta, monto });
        }
        const cobrosSinFacturaDisponibles = [...(cobrosSinFacturaPorCentro.get(claveCentro) ?? [])];
        let retiroRetd = 0;
        for (const s of salidas) {
          if ((s.tipoMovimiento?.nombre || '').trim().toUpperCase() !== RETIRO_EXCLUIDO_DOBLE_CONTEO) continue;
          const monto = Number(s.montoRetirado) || 0;
          if (monto <= 0) continue;
          const idx = cobrosSinFacturaDisponibles.findIndex(x => Math.abs(x - monto) < 0.015);
          if (idx === -1) continue; // ya representado por otro lado (ver comentario arriba)
          cobrosSinFacturaDisponibles.splice(idx, 1);
          retiroRetd += monto;
        }
        const total = Math.round((retiroEfectivo + retiroRetd) * 100) / 100;
        if (total > 0) retirosPorCentro.set(claveCentro, { monto: total, montoRetd: Math.round(retiroRetd * 100) / 100 });
      }

      if (retirosPorCentro.size) {
        for (const bloque of bloques) {
          for (const mov of bloque.movs) {
            if (mov.concepto !== 'Depósitos consolidados (Efectivo)') continue;
            const infoRetiro = retirosPorCentro.get(mov.centroCosto);
            if (!infoRetiro) continue;
            const retiro = infoRetiro.monto;
            const netoAjustado = Math.round((Number(mov.debe) - Number(mov.haber || 0) - retiro) * 100) / 100;
            mov.debe  = netoAjustado > 0 ? netoAjustado : 0;
            mov.haber = netoAjustado < 0 ? Math.abs(netoAjustado) : 0;
            if (!Array.isArray(mov._detalle)) mov._detalle = [];
            const retiroSinRetd = Math.round((retiro - infoRetiro.montoRetd) * 100) / 100;
            if (retiroSinRetd > 0) {
              mov._detalle.push({
                cfdiUuid: null, serie: null, monto: -retiroSinRetd, formaPago: 'EFECTIVO',
                nota: 'RETIRO POR FALTANTE DE EFECTIVO (salida de caja)',
              });
            }
            if (infoRetiro.montoRetd > 0) {
              mov._detalle.push({
                cfdiUuid: null, serie: null, monto: -infoRetiro.montoRetd, formaPago: 'EFECTIVO',
                nota: 'RETIRO POR DEVOLUCION Y/O CANCELACION DE VENTA (salida de caja)',
              });
            }
          }
        }
      }
    }
  }

  // Fichas de efectivo con sus depósitos (ver `_aplicarFichasEfectivo`): después
  // de los retiros, con el consolidado de Efectivo ya final. Si falla, el
  // Excel sale como antes.
  if (poliza.tipo === 'I') {
    try {
      await _aplicarFichasEfectivo(poliza, bloques, fechaFinal, movimientosOriginales);
    } catch (err) {
      const { logger } = require('../../../shared/utils/logger');
      logger.warn(`[exportContpaqXlsx] fichas de efectivo no disponibles para póliza ${poliza.id}: ${err.message}`);
    }
  }

  _conservarAdDeEgresosOcultos(bloques, movimientos);
  if (poliza.tipo === 'I') await _unificarRenglonesPorDepositoBancario(bloques);
  if (poliza.tipo === 'I') _ordenarCobrosIngreso(bloques);

  // Hoja informativa "Facturas Sin Timbrar" (2026-11-09): facturas/NC de esta
  // sucursal y día que existen en Kore pero aún no se timbran. NO toca los
  // movimientos; si la consulta falla, el export sale igual sin la hoja.
  if (poliza.tipo === 'I') {
    try {
      const { sinTimbrarDePolizas } = require('../cfdi-mapping/sin-timbrar.service');
      poliza.facturasSinTimbrar = (await sinTimbrarDePolizas([poliza.id]))[poliza.id]?.facturas ?? [];
    } catch (err) {
      const { logger } = require('../../../shared/utils/logger');
      logger.warn(`[exportContpaqXlsx] sin timbrar no disponible para póliza ${poliza.id}: ${err.message}`);
      poliza.facturasSinTimbrar = [];
    }
  }

  if (esCedis) {
    // CEDIS: 3 archivos — Ventas (Contado+Crédito), Bonificaciones (Contado+
    // Crédito) y Descuentos y Devoluciones (Contado+Crédito). Cada archivo
    // trae 1 o 2 encabezados 'P' — mismo patrón que ya usa el resto de
    // sucursales para Contado/Crédito (un solo folio si falta un lado, dos
    // folios consecutivos compartiendo archivo si están ambos).
    const GRUPO_POR_TIPO_VENTA = {
      'Contado': 'Ventas', 'Credito': 'Ventas',
      'Bonificaciones de Contado': 'Bonificaciones', 'Bonificaciones de Crédito': 'Bonificaciones',
      'Cancelaciones y Devoluciones de Contado': 'Cancelaciones y Devoluciones',
      'Cancelaciones y Devoluciones de Crédito': 'Cancelaciones y Devoluciones',
    };
    const gruposOrdenados = ['Ventas', 'Bonificaciones', 'Cancelaciones y Devoluciones'];
    const bloquesPorGrupo = new Map(gruposOrdenados.map(g => [g, []]));
    for (const bloque of bloques) {
      bloquesPorGrupo.get(GRUPO_POR_TIPO_VENTA[bloque.tipoVenta]).push(bloque);
    }

    const workbooks = [];
    for (const grupo of gruposOrdenados) {
      const bloquesGrupo = bloquesPorGrupo.get(grupo);
      if (bloquesGrupo.length === 0) continue;
      // "Otros Ingresos" y "Saldos a favor usados" van solo en el archivo de
      // Ventas — ahí es donde se inyectan los cobros de sucursal
      // (_inyectarCobrosSucursal).
      const otrosIngresosGrupo = grupo === 'Ventas' ? filasOtrosIngresos : [];
      const saldoFavorUsadoGrupo = grupo === 'Ventas' ? filasSaldoFavorUsado : [];
      // NetPay (igual que Otros Ingresos/Saldos a favor arriba): solo tiene
      // sentido en el archivo de Ventas — ahí viven las ventas Contado con
      // Tarjeta que pudieron matchear con una terminal.
      const netpayInfoGrupo = grupo === 'Ventas' ? netpayInfo : null;
      workbooks.push({
        tipoVenta: grupo,
        folio:     bloquesGrupo[0].folio,
        // MOSTRADOR también solo en Ventas (las facturas de mostrador son ventas).
        workbook:  _construirWorkbookPoliza(poliza, bloquesGrupo, fechaFinal, nombresClientes, otrosIngresosGrupo, saldoFavorUsadoGrupo, netpayInfoGrupo, grupo === 'Ventas', grupo === 'Ventas' ? filasCobroPendienteFactura : [], uuidsSinAD, grupo === 'Ventas' ? filasTicketsOtroDia : []),
      });
    }
    return { poliza, workbooks };
  }

  const workbook = _construirWorkbookPoliza(poliza, bloques, fechaFinal, nombresClientes, filasOtrosIngresos, filasSaldoFavorUsado, netpayInfo, true, filasCobroPendienteFactura, uuidsSinAD, filasTicketsOtroDia);
  return { poliza, workbooks: [{ tipoVenta: null, folio: bloques[0]?.folio, workbook }] };
}

/**
 * UUIDs que en esta póliza de Ingreso aparecen SOLO como cobro de otra
 * sucursal (2026-11-12, pedido del usuario): no llevan su renglón 'AD'. El
 * asiento no cambia; el UUID solo debe ir en la póliza donde está la venta de
 * esa factura (su abono de Ingresos/IVA/Clientes), p. ej. la Global de
 * HIDALGO B0-261100739 solo en HIDALGO 7-nov, no en CEDIS/ATZOMPA/REFORMA/
 * SIMBOLOS donde se cobraron tickets suyos.
 * Criterio: ningún renglón con ese uuid es un Abono distinto de 'Cobro
 * Sucursal' (el abono a la cuenta puente del lado cobrador). Lo que queda son
 * solo Cargos (Venta/Cargo Especial del dinero recibido) y el puente.
 */
function _uuidsSoloCobroOtraSucursal(movimientos) {
  const conVentaPropia = new Set();
  const todos = new Set();
  for (const m of movimientos ?? []) {
    if (!m.cfdiUuid) continue;
    todos.add(m.cfdiUuid);
    if (Number(m.haber) > 0 && m.tipoOrigen !== 'Cobro Sucursal') conVentaPropia.add(m.cfdiUuid);
  }
  return new Set([...todos].filter(u => !conVentaPropia.has(u)));
}

/**
 * Las líneas OPA-REVERSION (Egreso "Aplicación de anticipo") se ocultan del
 * export desde 2026-09-15 — pero su UUID SÍ debe seguir en las filas 'AD'
 * (confirmado con el usuario 2026-09-24, caso real Santa Rosa 18-sep póliza
 * 906, Egreso M0-260900431 / 230311FE). Al ocultar las líneas se perdía
 * también el 'AD', porque las 'AD' salen de los movimientos que sí se
 * muestran. Se cuelga el UUID del cierre OPA de su venta (misma `serie`, ver
 * `emparejarCierreOpaConReversion`); sin cierre visible, del primer
 * movimiento del primer bloque.
 */
function _conservarAdDeEgresosOcultos(bloques, movimientos) {
  const visibles = new Set(bloques.flatMap(b => b.movs.map(m => m.cfdiUuid)).filter(Boolean));
  const ocultos = new Map(); // uuid → serie del Egreso
  for (const m of movimientos) {
    if (m.reglaNombre !== 'OPA-REVERSION' || !m.cfdiUuid || visibles.has(m.cfdiUuid)) continue;
    if (!ocultos.has(m.cfdiUuid)) ocultos.set(m.cfdiUuid, m.serie);
  }
  if (!ocultos.size) return;
  const todos = bloques.flatMap(b => b.movs);
  for (const [uuid, serie] of ocultos) {
    const destino = todos.find(m => m.reglaNombre === 'OPA' && m.serie === serie) ?? todos[0];
    if (!destino) continue;
    destino._cfdiUuidsExtra = [...(destino._cfdiUuidsExtra ?? []), uuid];
  }
}

/**
 * Anticipo cobrado con su propio depósito (2026-12-01, pedido del usuario:
 * CONSTRUCASA 30-nov, ESCUDO GH BIENES RAICES OPA-01555/01556/01557 — SPEI BBVA
 * 062025/062023/062022). La recepción del anticipo (Reg 22C) se genera con su
 * Cargo 'Venta Sin Cobro' en Bancos por identificar, y ese Cargo se quita del
 * export (decisión 2026-08-27, ver `_extraerCobrosSucursal`): solo salían los
 * abonos 2103010001/2104010002, sin el depósito. En Bancos el depósito se liga
 * a la cuenta OPA de Kore (erpLinks serie 'OPA' + folioExterno, sin
 * folioFiscal), así que `construirVerdadBancaria` (por uuid o serie-folio de la
 * factura) nunca lo encuentra.
 *
 * Solo se usa un depósito identificado cuya ÚNICA liga es esa OPA, y la suma
 * de sus depósitos debe cuadrar con el anticipo ±$1. Un depósito que también
 * paga facturas ya sale COMPLETO en el renglón de la factura, OPA incluida
 * (ver `_unificarRenglonesPorDepositoBancario`): agregarlo aquí lo contaría
 * dos veces. Sin depósito propio (p. ej. el anticipo que nace de una
 * devolución) todo queda como antes.
 * @returns {object[]|null} depósitos a usar, o null
 */
const TOLERANCIA_DEPOSITO_ANTICIPO = 1;
const _folioOpaDeConcepto = (concepto) => /^OPA-(\d+)$/.exec(String(concepto ?? '').trim())?.[1] ?? null;
function _esCargoAnticipoSinCobro(m) {
  return m?.tipoOrigen === 'Venta Sin Cobro' && esRecepcionAnticipo(m.reglaNombre)
    && Number(m.debe) > 0 && !(Number(m.haber) > 0) && _folioOpaDeConcepto(m.concepto) != null;
}
function _depositosPropiosDeAnticipo(mov, depositos) {
  const folioOpa = _folioOpaDeConcepto(mov?.concepto);
  if (folioOpa == null) return null;
  const ligados = (depositos ?? []).filter(d => d.isActive !== false && (d.erpLinks ?? [])
    .some(l => l.serie === 'OPA' && String(l.folioExterno ?? '') === folioOpa));
  if (!ligados.length) return null;
  const todosPropios = ligados.every(d => d.status === 'identificado'
    && typeof d.deposito === 'number' && d.deposito > 0 && /^\d{6}$/.test(String(d.folio ?? ''))
    && (d.erpLinks ?? []).length === 1);
  if (!todosPropios) return null;
  const suma = ligados.reduce((s, d) => s + d.deposito, 0);
  if (Math.abs(suma - Number(mov.debe)) > TOLERANCIA_DEPOSITO_ANTICIPO) return null;
  return [...ligados].sort((a, b) => String(a.folio).localeCompare(String(b.folio)));
}

/**
 * Renglones de Cargo (banco real, columna C el folio del depósito) para las
 * recepciones de anticipo con depósito propio — ver `_depositosPropiosDeAnticipo`.
 */
async function _renglonesDepositoAnticipos(movimientos, nombresClientes) {
  const candidatos = (movimientos ?? []).filter(_esCargoAnticipoSinCobro);
  if (!candidatos.length) return [];
  const folios = [...new Set(candidatos.map(m => _folioOpaDeConcepto(m.concepto)))];
  const depositos = await BankMovement.find(
    { erpLinks: { $elemMatch: { serie: 'OPA', folioExterno: { $in: folios } } } },
    { folio: 1, banco: 1, deposito: 1, status: 1, isActive: 1, 'erpLinks.serie': 1, 'erpLinks.folioExterno': 1 },
  ).lean();
  if (!depositos.length) return [];
  const cuentasBanco = await AccountPlan.findAll({
    where: { codigo: { [Op.in]: Object.values(BANCO_A_CODIGO_CUENTA) } }, attributes: ['id', 'codigo', 'nombre'], raw: true,
  });
  const cuentaPorCodigo = new Map(cuentasBanco.map(r => [r.codigo, { id: r.id, codigo: r.codigo, nombre: r.nombre }]));

  const usados = new Set();
  const renglones = [];
  for (const m of candidatos) {
    const propios = _depositosPropiosDeAnticipo(m, depositos);
    if (!propios || propios.some(d => usados.has(String(d._id)))) continue;
    for (const d of propios) usados.add(String(d._id));
    const nombre = nombresClientes?.get((m.cfdiUuid || '').toUpperCase()) || '';
    for (const d of propios) {
      renglones.push({
        cuenta: cuentaPorCodigo.get(BANCO_A_CODIGO_CUENTA[d.banco]) ?? m.cuenta,
        serie: d.folio,
        concepto: [nombre, String(m.concepto).trim()].filter(Boolean).join(' / '),
        centroCosto: m.centroCostoObj?.clave ?? m.centroCosto ?? '',
        debe: Math.round(d.deposito * 100) / 100, haber: 0,
        cfdiUuid: m.cfdiUuid ?? null, _subcodigo: 21, _categoria: null,
        _ordenCobro: ORDEN_COBRO.TRANSFERENCIA,
      });
    }
  }
  return renglones;
}

/**
 * "DEPOSITO EN EFECTIVO" ligado a una factura en Bancos (2026-12-21, pedido del
 * usuario; antes, desde el 10-sep, solo informativo): el ticket que el cliente
 * pagó depositando directo al banco (`poliza.depositosEfectivoNoConciliados`)
 * sale como Cargo al banco del depósito, columna C el folio de Numo e importe
 * del banco tal cual (decisión del usuario: sin ajustar los centavos contra la
 * venta; `_unificarRenglonesPorDepositoBancario` lo lleva al depósito completo).
 * Sin depósito en Bancos ligado a ese ticket, se queda informativo como antes.
 * Caso real: Hidalgo 18-dic B0-261205519 $2,252.26 → Azteca 066372 $2,253.00.
 */
async function _renglonesDepositoEfectivoFactura(poliza, movimientos, nombresClientes) {
  const entradas = (poliza.depositosEfectivoNoConciliados ?? [])
    .map(d => ({ d, m: /^([A-Z0-9]+)-(\d+)$/i.exec(String(d.serie ?? '').trim()) }))
    .filter(x => x.m);
  if (!entradas.length) return { renglones: [], contabilizados: new Set() };
  const depositos = await BankMovement.find(
    { isActive: { $ne: false }, deposito: { $gt: 0 }, $or: entradas.map(({ m }) => ({ erpLinks: { $elemMatch: { serie: m[1].toUpperCase(), folioExterno: m[2] } } })) },
    { folio: 1, banco: 1, deposito: 1, status: 1, fecha: 1, 'erpLinks.serie': 1, 'erpLinks.folioExterno': 1, 'erpLinks.saldoPagado': 1 },
  ).sort({ fecha: 1, folio: 1 }).lean();
  if (!depositos.length) return { renglones: [], contabilizados: new Set() };
  const cuentasBanco = await AccountPlan.findAll({
    where: { codigo: { [Op.in]: Object.values(BANCO_A_CODIGO_CUENTA) } }, attributes: ['id', 'codigo', 'nombre'], raw: true,
  });
  const cuentaPorCodigo = new Map(cuentasBanco.map(r => [r.codigo, { id: r.id, codigo: r.codigo, nombre: r.nombre }]));
  // Centro de costo: el de los renglones de esa factura; si no, el más común de la póliza.
  const conteoCentros = new Map();
  for (const m of movimientos ?? []) {
    const c = m.centroCostoObj?.clave ?? m.centroCosto;
    if (c) conteoCentros.set(c, (conteoCentros.get(c) ?? 0) + 1);
  }
  const centroComun = [...conteoCentros.entries()].sort((a, b) => b[1] - a[1])[0]?.[0] ?? '';
  const centroDe = (uuid) => {
    const m = (movimientos ?? []).find(x => uuid && (x.cfdiUuid || '').toUpperCase() === uuid.toUpperCase() && (x.centroCostoObj?.clave ?? x.centroCosto));
    return m ? (m.centroCostoObj?.clave ?? m.centroCosto) : centroComun;
  };

  const renglones = [];
  const contabilizados = new Set();
  // Un depósito que además paga tickets que NO son depósito en efectivo de esta
  // póliza (otra factura, un anticipo OPA, otro día) sale solo por lo aplicado
  // a esta venta, nunca completo: lo demás se contabiliza en su propia póliza
  // (nov-dic: 057650 $75,686.22 también paga 5 facturas A0 de octubre; 061991
  // $80,000 también es del anticipo OPA-01554).
  const ticketsDeEstaPoliza = new Set(entradas.map(({ m }) => `${m[1].toUpperCase()}-${m[2]}`));
  const pagaOtros = b => (b.erpLinks ?? []).some(l => !ticketsDeEstaPoliza.has(`${String(l.serie ?? '').toUpperCase()}-${String(l.folioExterno ?? '')}`));
  for (const { d, m } of entradas) {
    const ticket = `${m[1].toUpperCase()}-${m[2]}`;
    const suyos = depositos.filter(b => /^\d{6}$/.test(String(b.folio ?? ''))
      && (b.erpLinks ?? []).some(l => String(l.serie ?? '').toUpperCase() === m[1].toUpperCase() && String(l.folioExterno ?? '') === m[2]));
    // Lo que cada depósito aplicó a ESTE ticket. Una consignación se paga en
    // varios depósitos y solo una parte es la de esta venta (CEDIS 17-dic
    // A0-261004646: $467.18 del 061667; el 063308 de $8,166 es otro abono):
    // vale el depósito cuyo aplicado cuadra con la venta (±$1) o, si no, todos
    // juntos si su suma cuadra. Sin cuadre se queda informativo.
    const aplicadoDe = b => (b.erpLinks ?? [])
      .filter(l => String(l.serie ?? '').toUpperCase() === m[1].toUpperCase() && String(l.folioExterno ?? '') === m[2])
      .reduce((s, l) => s + (typeof l.saldoPagado === 'number' ? l.saldoPagado : 0), 0);
    const candidatos = suyos.filter(b => cuentaPorCodigo.has(BANCO_A_CODIGO_CUENTA[b.banco]))
      .map(b => ({ b, aplicado: Math.round(aplicadoDe(b) * 100) / 100 }));
    const montoVenta = Number(d.monto) || 0;
    const unico = candidatos
      .filter(c => Math.abs(c.aplicado - montoVenta) <= TOLERANCIA_EFECTIVO_DEPOSITO)
      .sort((a, b) => Math.abs(a.aplicado - montoVenta) - Math.abs(b.aplicado - montoVenta))[0];
    const sumaTodos = candidatos.reduce((s, c) => s + c.aplicado, 0);
    const conCuenta = unico ? [unico]
      : (candidatos.length > 1 && Math.abs(sumaTodos - montoVenta) <= TOLERANCIA_EFECTIVO_DEPOSITO ? candidatos : []);
    if (!conCuenta.length) continue;
    contabilizados.add(ticket);
    const nombre = nombresClientes?.get((d.cfdiUuid || '').toUpperCase()) || '';
    for (const { b, aplicado } of conCuenta) {
      const monto = conCuenta.length === 1 ? montoVenta : aplicado;
      renglones.push({
        cuenta: cuentaPorCodigo.get(BANCO_A_CODIGO_CUENTA[b.banco]),
        serie: b.folio,
        concepto: [nombre, ticket].filter(Boolean).join(' / '),
        centroCosto: centroDe(d.cfdiUuid),
        debe: Math.round(monto * 100) / 100, haber: 0,
        cfdiUuid: d.cfdiUuid ?? null, _subcodigo: 21, _categoria: null,
        _ordenCobro: ORDEN_COBRO.TRANSFERENCIA,
        _soloAplicado: pagaOtros(b),
        _tipoDesglose: 'Depósito',
        _detalle: [{
          cfdiUuid: d.cfdiUuid ?? null, serie: ticket, monto: Math.round(Number(d.monto) * 100) / 100,
          formaPago: 'DEPOSITOS EN EFECTIVO', nota: `Depósito en efectivo ${b.banco} ${b.folio} $${Number(b.deposito).toFixed(2)}`,
        }],
      });
    }
  }
  return { renglones, contabilizados };
}

const _r2f = n => Math.round((Number(n) || 0) * 100) / 100;
const _claveAgregadaFicha = v => `${String(v.remision ?? '').toUpperCase()}|${v.cobro ?? ''}|${_r2f(v.importe).toFixed(2)}`;

/** Depósitos de una ficha que pueden ir a la póliza: con folio de Numo y banco con cuenta contable. */
function _depositosElegiblesFicha(resumen, cuentaPorCodigo) {
  return (resumen?.depositos ?? [])
    .filter(m => Number(m.deposito) > 0 && /^\d{6}$/.test(String(m.folio ?? '')) && cuentaPorCodigo.has(BANCO_A_CODIGO_CUENTA[m.banco]));
}

/**
 * Depósito que junta en un solo importe las ventas agregadas y otros apartados de la ficha
 * (2026-12-24, ficha 12015: 066893 $104,729.90 = cobranza $74,591.13 + agregadas $30,138.77).
 * `totalesOtros`: concepto → total, sin las agregadas. Un apartado que ya tiene su propio depósito
 * exacto no se combina. Gana la combinación de menos apartados y, a igual importe, el ÚLTIMO
 * depósito (las ventas del día toman desde el primero).
 * @returns {{dep: object, conceptos: string[]}|null}
 */
function _depositoConAgregadas(elegibles, totalAgregadas, totalesOtros) {
  const igual = (d, x) => Math.abs(Number(d.deposito) - x) <= TOLERANCIA_EFECTIVO_DEPOSITO;
  const otros = [...totalesOtros.entries()].filter(([, x]) => x > 0 && !elegibles.some(d => igual(d, x)));
  const alReves = [...elegibles].reverse();
  let mejor = null;
  for (let mascara = 1; mascara < (1 << otros.length); mascara++) {
    const parte = otros.filter((_, i) => mascara & (1 << i));
    if (mejor && parte.length >= mejor.conceptos.length) continue;
    const suma = _r2f(parte.reduce((t, [, x]) => t + x, totalAgregadas));
    const dep = alReves.find(d => igual(d, suma));
    if (dep) mejor = { dep, conceptos: parte.map(([c]) => c) };
  }
  return mejor;
}

const GRUPO_FICHA = {
  consignacionFacturada: 'Consignación facturada', efectivoFacturado: 'Contado facturado', cobranzaEfectivo: 'Cobranza',
  abonosEfectivo: 'Abonos', cobroOtraSucursal: 'Cobro de otra sucursal', ventaAgregada: 'Ventas agregadas',
};
const _grupoFicha = c => GRUPO_FICHA[c] ?? (c || 'Otros');

/** Menor conjunto de depósitos (2 o más) que suma exactamente `total`; null si no hay. */
function _depositosQueSuman(deps, total) {
  const cent = x => Math.round(Number(x) * 100);
  const meta = cent(total);
  if (deps.length > 14) return null;
  let mejor = null;
  for (let mascara = 1; mascara < (1 << deps.length); mascara++) {
    const parte = deps.filter((_, i) => mascara & (1 << i));
    if (parte.length < 2 || (mejor && parte.length >= mejor.length)) continue;
    if (Math.abs(parte.reduce((t, d) => t + cent(d.deposito), 0) - meta) <= 1) mejor = parte;
  }
  return mejor;
}

/**
 * Ficha a la que le FALTAN depósitos (2026-12-24, pedido del usuario): reparte los que sí están.
 * El banco no dice qué ventas trae cada depósito, así que se asigna por GRUPO de la ficha: primero
 * el depósito (o la suma de varios) por el importe exacto del grupo; los demás, en orden, a lo que
 * siga sin cubrir de esta póliza.
 * @param {object[]} depositos disponibles (sin el de las ventas agregadas)
 * @param {Map<string, number>} grupos concepto → total en la ficha (sin los ya cubiertos)
 * @param {Map<string, number>} necesita concepto → importe de sus ventas en esta póliza
 * @returns {{montos: Map<string, {monto: number, grupos: Set<string>}>, faltan: Map<string, number>, estimado: boolean}}
 */
function _repartirDepositosFicha(depositos, grupos, necesita) {
  let libres = [...depositos];
  const propios = new Map();
  const asignar = (c, deps) => { propios.set(c, deps); libres = libres.filter(d => !deps.includes(d)); };
  for (const [c, total] of grupos) {
    const d = total > 0 && libres.find(x => Math.abs(Number(x.deposito) - total) <= TOLERANCIA_EFECTIVO_DEPOSITO);
    if (d) asignar(c, [d]);
  }
  for (const [c, total] of grupos) {
    const deps = total > 0 && !propios.has(c) ? _depositosQueSuman(libres, total) : null;
    if (deps) asignar(c, deps);
  }
  const resto = new Map(depositos.map(d => [String(d.folio), _r2f(d.deposito)]));
  const montos = new Map();
  const faltan = new Map();
  let usoLibres = false;
  for (const [c, importe] of necesita) {
    let falta = _r2f(importe);
    for (const d of propios.get(c) ?? libres) {
      const folio = String(d.folio);
      const monto = _r2f(Math.min(resto.get(folio), falta));
      if (monto <= 0.005) continue;
      if (!propios.has(c)) usoLibres = true;
      resto.set(folio, _r2f(resto.get(folio) - monto));
      falta = _r2f(falta - monto);
      const m = montos.get(folio) ?? { monto: 0, grupos: new Set() };
      m.monto = _r2f(m.monto + monto);
      m.grupos.add(c);
      montos.set(folio, m);
    }
    if (falta > 0.005) faltan.set(c, falta);
  }
  const sinPropio = [...grupos].filter(([c, total]) => total > 0 && !propios.has(c)).length;
  return { montos, faltan, estimado: usoLibres && sinPropio > 1 };
}

/**
 * Ventas AGREGADAS a una ficha (2026-12-21, pedido del usuario): venta retirada de la ficha de su
 * día y agregada a una ficha posterior. Su dinero va en los depósitos de la ficha que la agrega,
 * pero la venta está en la póliza de SU día. Reparte de forma fija (igual desde cualquier póliza)
 * qué pedazo de qué depósito le toca a cada agregada: el depósito por el total exacto de las
 * agregadas si existe, o el que las junta con otro apartado (`combinado`, ver
 * `_depositoConAgregadas`); si no, desde el ÚLTIMO depósito hacia atrás (las ventas propias del día de
 * la ficha toman desde el primero) y sin los depósitos por el total exacto de otro apartado
 * (cobranza, otra sucursal…). `usado` (folio → monto) es lo que la póliza del día de la ficha ya
 * no debe tomar. Si a la ficha le faltan depósitos, solo cuando su depósito se reconoce por el
 * importe exacto (sin adivinar).
 */
function _planAgregadasFicha(ficha, resumen, cuentaPorCodigo) {
  const usado = new Map();
  const porVenta = new Map();
  const ventas = ficha.deposito?.ventas ?? [];
  const agregadas = ventas.filter(v => v.concepto === 'ventaAgregada' && Number(v.importe) > 0);
  if (!agregadas.length || !['cuadra', 'falta'].includes(resumen?.cuadre)) return { usado, porVenta, combinado: null };
  const elegibles = _depositosElegiblesFicha(resumen, cuentaPorCodigo);
  const total = _r2f(agregadas.reduce((s, v) => s + Number(v.importe), 0));
  let pool;
  let combinado = null;
  const exacto = elegibles.find(d => Math.abs(Number(d.deposito) - total) <= TOLERANCIA_EFECTIVO_DEPOSITO);
  if (exacto) pool = [exacto];
  else {
    const totalesOtros = new Map();
    for (const v of ventas) {
      if (v.concepto === 'ventaAgregada') continue;
      totalesOtros.set(v.concepto ?? '', _r2f((totalesOtros.get(v.concepto ?? '') ?? 0) + Number(v.importe)));
    }
    const montosOtros = [...totalesOtros.values()].filter(x => x > 0);
    combinado = _depositoConAgregadas(elegibles, total, totalesOtros);
    if (!combinado && resumen.cuadre !== 'cuadra') return { usado, porVenta, combinado };
    pool = combinado
      ? [combinado.dep]
      : [...elegibles].reverse().filter(d => !montosOtros.some(x => Math.abs(x - Number(d.deposito)) <= TOLERANCIA_EFECTIVO_DEPOSITO));
  }
  let k = 0;
  let disp = pool.length ? _r2f(pool[0].deposito) : 0;
  for (const v of agregadas) {
    let falta = _r2f(v.importe);
    const partes = [];
    while (falta > 0.005 && k < pool.length) {
      const m = _r2f(Math.min(disp, falta));
      if (m > 0) {
        partes.push({ dep: pool[k], monto: m });
        usado.set(String(pool[k].folio), _r2f((usado.get(String(pool[k].folio)) ?? 0) + m));
      }
      falta = _r2f(falta - m);
      disp = _r2f(disp - m);
      if (disp <= 0.005) { k++; disp = k < pool.length ? _r2f(pool[k].deposito) : 0; }
    }
    const clave = _claveAgregadaFicha(v);
    if (!porVenta.has(clave)) porVenta.set(clave, { partes, falta });
  }
  return { usado, porVenta, combinado };
}

/**
 * Fichas de efectivo con sus depósitos (2026-12-21, pedido del usuario): si la
 * caja (serie + día) de esta póliza está en una ficha VIGENTE de Fichas de
 * efectivo y sus depósitos en Bancos cuadran con la ficha (±$1, mismo criterio
 * que la pestaña Depósitos), las ventas de la ficha que están en "Depósitos
 * consolidados (Efectivo)" salen de ese consolidado y en su lugar van los
 * depósitos: un renglón por depósito, cuenta del banco, columna C el folio de
 * Numo, concepto "FICHA EN EFECTIVO <folio>". Los depósitos cubren SOLO esas
 * ventas (la cobranza u otras sucursales de la ficha ya se contabilizan en su
 * póliza); lo que los depósitos no alcancen se queda en el consolidado. En el
 * Desglose Consolidado, apartado "FICHA EN EFECTIVO <folio>" con las ventas y
 * los depósitos. Si a la ficha le FALTAN depósitos (2026-12-24, pedido del usuario), van los que
 * hay (`_repartirDepositosFicha`) y lo que falte de estas ventas, en un renglón "FALTANTE FICHA
 * <folio>" a Caja por identificar. Sin depósitos, o si sobran, todo sigue igual y queda un aviso.
 * Las ventas se cruzan por factura (uuid) + importe: la ficha guarda la
 * remisión original y la póliza el ticket de la venta (consignaciones).
 */
async function _aplicarFichasEfectivo(poliza, bloques, fechaFinal, movimientos) {
  const dia = new Date(fechaFinal).toISOString().slice(0, 10);
  const clavePorCentroId = new Map();
  const series = new Set();
  for (const m of movimientos ?? []) {
    const serie = m.centroCostoObj?.serieFacturacion;
    if (serie) series.add(String(serie).trim().toUpperCase());
    if (m.centroCostoId != null && (m.centroCostoObj?.clave ?? m.centroCosto)) clavePorCentroId.set(Number(m.centroCostoId), m.centroCostoObj?.clave ?? m.centroCosto);
  }
  if (!series.size) return;
  const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
  const VentaQuitada = require('../reportes-por-facturar/VentaQuitadaFicha.model');
  const fichasDepositos = require('../reportes-por-facturar/reportes-por-facturar.fichas-depositos');
  const fichas = await FichaEfectivo.find({
    rfc: poliza.rfc, estado: 'vigente', cajas: { $in: [...series].map(s => `${s}|${dia}`) },
  }).lean();
  // Ventas retiradas de una ficha (botón "Ventas") de los últimos 120 días de estas series: las de
  // esta póliza se reconocen después por factura (uuid) + importe.
  const desde = new Date(new Date(`${dia}T00:00:00Z`).getTime() - 120 * 86400000).toISOString().slice(0, 10);
  const retiradas = await VentaQuitada.find({
    rfc: poliza.rfc, serie: { $in: [...series] }, dia: { $gte: desde, $lte: dia }, estado: { $in: ['quitada', 'agregada'] },
  }).lean();
  const idsFichas = new Set(fichas.map(f => String(f._id)));
  const otrasIds = [...new Set(retiradas.flatMap(r => [r.fichaAgregaId, r.fichaQuitaId]).filter(Boolean).map(String))].filter(id => !idsFichas.has(id));
  const otras = otrasIds.length ? await FichaEfectivo.find({ _id: { $in: otrasIds } }).lean() : [];
  const fichaPorId = new Map([...fichas, ...otras].map(f => [String(f._id), f]));
  const conDepositos = [...fichaPorId.values()].filter(f => f.estado === 'vigente'
    && (idsFichas.has(String(f._id)) || retiradas.some(r => r.estado === 'agregada' && String(r.fichaAgregaId) === String(f._id))));
  if (!conDepositos.length && !retiradas.length) return;
  const movsPorFicha = conDepositos.length ? await fichasDepositos.movimientosDe(conDepositos) : new Map();
  const cuentasBanco = await AccountPlan.findAll({
    where: { codigo: { [Op.in]: [...Object.values(BANCO_A_CODIGO_CUENTA), CODIGO_CUENTA_CAJA_POR_IDENTIFICAR] } }, attributes: ['id', 'codigo', 'nombre'], raw: true,
  });
  const cuentaPorCodigo = new Map(cuentasBanco.map(r => [r.codigo, { id: r.id, codigo: r.codigo, nombre: r.nombre }]));
  const r2 = _r2f;
  const resumenes = new Map();
  const planes = new Map();
  for (const f of conDepositos) {
    const resumen = fichasDepositos.resumir(f, movsPorFicha.get(String(f._id)) ?? []);
    resumenes.set(String(f._id), resumen);
    planes.set(String(f._id), _planAgregadasFicha(f, resumen, cuentaPorCodigo));
  }

  for (const ficha of fichas) {
    const etiqueta = `FICHA EN EFECTIVO ${ficha.folio}`;
    const clave = clavePorCentroId.get(Number(ficha.centroCostoId)) ?? null;
    // Consolidado de Efectivo de la sucursal de la ficha.
    let bloque = null; let idx = -1;
    for (const b of bloques) {
      const i = b.movs.findIndex(x => x.concepto === 'Depósitos consolidados (Efectivo)' && (clave == null || String(x.centroCosto) === String(clave)));
      if (i !== -1) { bloque = b; idx = i; break; }
    }
    if (!bloque) continue;
    const consolidado = bloque.movs[idx];
    if (!Array.isArray(consolidado._detalle)) consolidado._detalle = [];
    const aviso = (nota) => consolidado._detalle.push({ cfdiUuid: null, serie: null, monto: 0, formaPago: 'EFECTIVO', nota: `⚠ ${etiqueta}: ${nota}` });

    const resumen = resumenes.get(String(ficha._id));
    const usadoAgregadas = planes.get(String(ficha._id))?.usado ?? new Map();
    const conFaltante = resumen.cuadre === 'falta';
    if (resumen.cuadre !== 'cuadra' && !conFaltante) {
      aviso(resumen.cuadre === 'sin'
        ? 'sin depósitos en Bancos; su efectivo sigue en este consolidado'
        : `sus depósitos no cuadran con la ficha (${resumen.diferencia > 0 ? 'falta' : 'sobra'} $${Math.abs(resumen.diferencia).toFixed(2)}); su efectivo sigue en este consolidado`);
      continue;
    }
    const ventas = ficha.deposito?.ventas ?? [];
    if (!ventas.length) { aviso('la ficha no tiene guardadas sus ventas (↻ Actualizar la ficha); su efectivo sigue en este consolidado'); continue; }

    // Ventas de la ficha dentro del consolidado: por uuid de la factura + importe, cada renglón una vez.
    const usados = new Set();
    const casados = [];
    for (const v of ventas) {
      const uuid = String(v.facturaUuid ?? '').toUpperCase();
      if (!uuid) continue;
      const i = consolidado._detalle.findIndex((d, k) => !usados.has(k) && Number(d.monto) > 0
        && String(d.cfdiUuid ?? '').toUpperCase() === uuid && Math.abs(Number(d.monto) - Number(v.importe)) < 0.015);
      if (i === -1) continue;
      usados.add(i);
      casados.push({ k: i, d: consolidado._detalle[i], v });
    }
    const totalVentas = r2(casados.reduce((s, c) => s + Number(c.d.monto), 0));
    if (!(totalVentas > 0)) continue;

    // Depósitos de la ficha (no los cargos/cheques), en orden, hasta cubrir esas
    // ventas. Sin los que son de lo que NO está en esta póliza: Bancos suele
    // depositar cada apartado de la ficha por separado (ficha 12012: cobranza
    // $113,356.90 y cobro de otra sucursal $17,002.83 en su propio depósito),
    // así que un depósito por el total exacto de un apartado sin ventas aquí no
    // cubre ventas.
    const casadasSet = new Set(casados.map(c => c.v));
    const ajenosPorConcepto = new Map();
    for (const v of ventas) {
      if (casadasSet.has(v) || v.concepto === 'ventaAgregada') continue; // las agregadas: ver _planAgregadasFicha
      ajenosPorConcepto.set(v.concepto ?? '', r2((ajenosPorConcepto.get(v.concepto ?? '') ?? 0) + Number(v.importe)));
    }
    const conceptosConVentas = new Set(casados.map(c => c.v.concepto ?? ''));
    // Depósito que junta las ventas agregadas con apartados que tampoco están en esta póliza
    // (cobranza): no cubre ventas de aquí, aunque ningún apartado por sí solo dé su importe.
    const combinado = planes.get(String(ficha._id))?.combinado ?? null;
    const combinadoAjeno = combinado && combinado.conceptos.every(c => !conceptosConVentas.has(c)) ? combinado : null;
    const montosAjenos = [...ajenosPorConcepto.entries()]
      .filter(([c, s]) => !conceptosConVentas.has(c) && s > 0 && !combinadoAjeno?.conceptos.includes(c)).map(([, s]) => s);
    const depositos = _depositosElegiblesFicha(resumen, cuentaPorCodigo)
      .filter(m => {
        if (combinadoAjeno && String(m.folio) === String(combinadoAjeno.dep.folio)) return false;
        const i = montosAjenos.findIndex(s => Math.abs(s - Number(m.deposito)) <= TOLERANCIA_EFECTIVO_DEPOSITO);
        if (i === -1) return true;
        montosAjenos.splice(i, 1);
        return false;
      });
    // Con faltante, el reparto es por grupo; un depósito anotado en dos fichas no se toma.
    let reparto = null;
    if (conFaltante) {
      const plan = planes.get(String(ficha._id));
      const grupos = new Map();
      for (const v of ventas) {
        const c = v.concepto ?? '';
        if ((c === 'ventaAgregada' && plan?.usado.size) || plan?.combinado?.conceptos.includes(c)) continue;
        grupos.set(c, r2((grupos.get(c) ?? 0) + Number(v.importe)));
      }
      const necesita = new Map();
      for (const c of casados) necesita.set(c.v.concepto ?? '', r2((necesita.get(c.v.concepto ?? '') ?? 0) + Number(c.d.monto)));
      reparto = _repartirDepositosFicha(
        _depositosElegiblesFicha(resumen, cuentaPorCodigo).filter(d => !usadoAgregadas.has(String(d.folio))
          && fichasDepositos.foliosDelCampo(d.campoFicha).length <= 1),
        grupos, necesita);
    }
    let restante = totalVentas;
    const renglones = [];
    for (const dep of conFaltante ? _depositosElegiblesFicha(resumen, cuentaPorCodigo) : depositos) {
      if (restante <= 0.005) break;
      // Lo que ya va con las ventas agregadas en la póliza de su día no se vuelve a tomar.
      const parte = reparto?.montos.get(String(dep.folio)) ?? null;
      const disponible = reparto ? (parte?.monto ?? 0) : r2(Number(dep.deposito) - (usadoAgregadas.get(String(dep.folio)) ?? 0));
      if (disponible <= 0.005) continue;
      const monto = r2(Math.min(disponible, restante));
      restante = r2(restante - monto);
      renglones.push({
        cuenta: cuentaPorCodigo.get(BANCO_A_CODIGO_CUENTA[dep.banco]),
        serie: dep.folio, concepto: etiqueta,
        centroCosto: consolidado.centroCosto, centroCostoObj: consolidado.centroCostoObj,
        debe: monto, haber: 0, cfdiUuid: null,
        _subcodigo: consolidado._subcodigo ?? 21, _esTransferencia: false, _esResto: true,
        _ordenCobro: ORDEN_COBRO.EFECTIVO, _fichaEfectivo: true, _tipoDesglose: 'Depósito',
        _detalle: [{
          cfdiUuid: null, serie: null, monto,
          formaPago: etiqueta,
          nota: `Depósito ${dep.banco} ${dep.folio} del ${String(new Date(dep.fecha).toISOString()).slice(0, 10)} $${Number(dep.deposito).toFixed(2)}${monto < Number(dep.deposito) ? ` (aplicado a ventas $${monto.toFixed(2)}; el resto es cobranza/otros de la ficha${usadoAgregadas.has(String(dep.folio)) ? ` o ventas agregadas de otros días $${usadoAgregadas.get(String(dep.folio)).toFixed(2)}` : ''})` : ''}${parte ? ` — ${[...parte.grupos].map(_grupoFicha).join(' y ')}` : ''}`,
        }],
      });
    }
    // Lo que falta de estas ventas: a Caja por identificar, nunca más que el faltante de la ficha
    // (lo demás está en cargos o depósitos sin folio y se queda en el consolidado).
    const cuentaFaltante = cuentaPorCodigo.get(CODIGO_CUENTA_CAJA_POR_IDENTIFICAR);
    const faltante = conFaltante && cuentaFaltante && renglones.length ? r2(Math.min(restante, resumen.diferencia)) : 0;
    if (faltante > 0.005) {
      restante = r2(restante - faltante);
      const porGrupo = [...reparto.faltan].map(([c, x]) => `${_grupoFicha(c)} $${x.toFixed(2)}`).join(', ');
      renglones.push({
        cuenta: cuentaFaltante, serie: 'FALTANTE', concepto: `FALTANTE FICHA ${ficha.folio}`,
        centroCosto: consolidado.centroCosto, centroCostoObj: consolidado.centroCostoObj,
        debe: faltante, haber: 0, cfdiUuid: null,
        _subcodigo: consolidado._subcodigo ?? 21, _esTransferencia: false, _esResto: true,
        _ordenCobro: ORDEN_COBRO.EFECTIVO, _fichaEfectivo: true, _tipoDesglose: 'Faltante',
        _detalle: [{ cfdiUuid: null, serie: null, monto: faltante, formaPago: `FALTANTE FICHA ${ficha.folio}`,
          nota: `⚠ Ventas de esta póliza sin depósito en Bancos (${porGrupo})` }],
      });
    }
    const cubierto = r2(totalVentas - restante);
    if (!(cubierto > 0)) { aviso('sus depósitos no tienen folio de Numo o banco con cuenta; su efectivo sigue en este consolidado'); continue; }

    // Las ventas casadas salen del consolidado (al apartado de la ficha). Si los
    // depósitos no alcanzan, lo no cubierto se queda en el consolidado.
    const ventasDesglose = casados.map(c => ({
      cfdiUuid: c.d.cfdiUuid, serie: c.d.serie || c.v.remision || null, monto: Number(c.d.monto),
      formaPago: etiqueta, nota: `Venta de la ficha (${c.v.remision ?? ''}${c.v.factura ? ` / ${c.v.factura}` : ''})`,
    }));
    renglones[0]._detalle = [...ventasDesglose, ...renglones[0]._detalle];
    if (conFaltante) {
      renglones[0]._detalle.push({ cfdiUuid: null, serie: null, monto: 0, formaPago: etiqueta,
        nota: `⚠ A la ficha le faltan $${resumen.diferencia.toFixed(2)} de depósito; de las ventas de esta póliza, $${faltante.toFixed(2)}${reparto.estimado ? '. Reparto ESTIMADO: los importes no permiten saber a qué grupo corresponde cada depósito' : ''}` });
    }
    consolidado._detalle = consolidado._detalle.filter((_, k) => !casados.some(c => c.k === k));
    if (restante > 0.005) {
      consolidado._detalle.push({ cfdiUuid: null, serie: null, monto: restante, formaPago: 'EFECTIVO', nota: `${etiqueta}: ventas sin depósito suficiente, se quedan aquí` });
    }
    const neto = r2(Number(consolidado.debe) - Number(consolidado.haber || 0) - cubierto);
    consolidado.debe = neto > 0 ? neto : 0;
    consolidado.haber = neto < 0 ? Math.abs(neto) : 0;
    bloque.movs.splice(idx + 1, 0, ...renglones);
  }

  _aplicarVentasRetiradasFicha({ bloques, retiradas, fichaPorId, resumenes, planes, cuentaPorCodigo });
}

/**
 * Ventas retiradas de la ficha de su día (2026-12-21, pedido del usuario), en la póliza de su día:
 *  - AGREGADA después a otra ficha vigente que cuadra con Bancos → sale de "Depósitos consolidados
 *    (Efectivo)" y va con el depósito de ESA ficha (renglón "FICHA EN EFECTIVO <folio>", columna C el
 *    folio de Numo), el pedazo que le asigna `_planAgregadasFicha` (la póliza del día de esa ficha ya
 *    no lo toma).
 *  - Retirada y aún no agregada (o la ficha que la agrega no cuadra) → se queda en el consolidado con
 *    una nota en el Desglose.
 * Se reconocen por la factura (uuid de la ficha que la retiró) + importe.
 */
function _aplicarVentasRetiradasFicha({ bloques, retiradas, fichaPorId, resumenes, planes, cuentaPorCodigo }) {
  const r2 = _r2f;
  for (const vq of retiradas ?? []) {
    const fichaQuita = fichaPorId.get(String(vq.fichaQuitaId ?? ''));
    const renglonQuita = (fichaQuita?.detalle ?? []).find(d => d.concepto === 'ventaQuitada'
      && d.serie === vq.serie && d.dia === vq.dia && (d.conceptoOriginal ?? d.concepto) === vq.concepto
      && (d.remision ?? null) === (vq.remision ?? null) && (d.cobro ?? null) === (vq.cobro ?? null));
    const uuid = String(renglonQuita?.facturaUuid ?? '').toUpperCase();
    if (!uuid) continue;
    let bloque = null; let consolidado = null; let k = -1;
    for (const b of bloques) {
      for (const m of b.movs) {
        if (m.concepto !== 'Depósitos consolidados (Efectivo)' || !Array.isArray(m._detalle)) continue;
        const i = m._detalle.findIndex(d => Number(d.monto) > 0 && !d._retiradaFicha
          && String(d.cfdiUuid ?? '').toUpperCase() === uuid && Math.abs(Number(d.monto) - Number(vq.importe)) < 0.015);
        if (i !== -1) { bloque = b; consolidado = m; k = i; break; }
      }
      if (consolidado) break;
    }
    if (!consolidado) continue;
    const entrada = consolidado._detalle[k];
    const deFicha = `retirada de la ficha ${vq.fichaQuitaFolio ?? fichaQuita?.folio ?? ''} (${vq.motivo ?? 'sin motivo'})`;

    const fichaAgrega = vq.estado === 'agregada' ? fichaPorId.get(String(vq.fichaAgregaId ?? '')) : null;
    const plan = fichaAgrega ? planes.get(String(fichaAgrega._id))?.porVenta.get(_claveAgregadaFicha(vq)) : null;
    const resumen = fichaAgrega ? resumenes.get(String(fichaAgrega._id)) : null;
    if (!fichaAgrega || fichaAgrega.estado !== 'vigente' || !plan || !['cuadra', 'falta'].includes(resumen?.cuadre) || !plan.partes.length) {
      const porque = !fichaAgrega ? 'pendiente de agregar a una ficha'
        : `agregada a la ficha ${vq.fichaAgregaFolio ?? fichaAgrega.folio}, que aún no cuadra con sus depósitos en Bancos`;
      entrada.nota = [entrada.nota, `Venta ${deFicha}; ${porque}: se queda en Efectivo`].filter(Boolean).join(' — ');
      entrada._retiradaFicha = true;
      continue;
    }
    const etiqueta = `FICHA EN EFECTIVO ${fichaAgrega.folio}`;
    const cubierto = r2(plan.partes.reduce((s, p) => s + p.monto, 0));
    const renglones = plan.partes.map((p, n) => ({
      cuenta: cuentaPorCodigo.get(BANCO_A_CODIGO_CUENTA[p.dep.banco]),
      serie: p.dep.folio, concepto: etiqueta,
      centroCosto: consolidado.centroCosto, centroCostoObj: consolidado.centroCostoObj,
      debe: p.monto, haber: 0, cfdiUuid: null,
      _subcodigo: consolidado._subcodigo ?? 21, _esTransferencia: false, _esResto: true,
      _ordenCobro: ORDEN_COBRO.EFECTIVO, _fichaEfectivo: true, _tipoDesglose: 'Depósito',
      _detalle: [
        ...(n === 0 ? [{
          cfdiUuid: entrada.cfdiUuid, serie: entrada.serie || vq.remision || null, monto: Number(entrada.monto),
          formaPago: etiqueta,
          nota: `Venta ${deFicha} y agregada a la ficha ${fichaAgrega.folio} del ${fichaAgrega.fechaFin ?? vq.agregadaDia ?? ''} (${vq.remision ?? ''}${vq.factura ? ` / ${vq.factura}` : ''})`,
        }] : []),
        {
          cfdiUuid: null, serie: null, monto: p.monto, formaPago: etiqueta,
          nota: `Depósito ${p.dep.banco} ${p.dep.folio} del ${String(new Date(p.dep.fecha).toISOString()).slice(0, 10)} $${Number(p.dep.deposito).toFixed(2)}${p.monto < Number(p.dep.deposito) ? ` (aplicado a esta venta $${p.monto.toFixed(2)})` : ''}`,
        },
      ],
    }));
    consolidado._detalle.splice(k, 1);
    if (plan.falta > 0.005) {
      consolidado._detalle.push({ cfdiUuid: null, serie: null, monto: plan.falta, formaPago: 'EFECTIVO', nota: `${etiqueta}: venta agregada sin depósito suficiente, se queda aquí` });
    }
    const neto = r2(Number(consolidado.debe) - Number(consolidado.haber || 0) - cubierto);
    consolidado.debe = neto > 0 ? neto : 0;
    consolidado.haber = neto < 0 ? Math.abs(neto) : 0;
    const idx = bloque.movs.indexOf(consolidado);
    bloque.movs.splice(idx + 1, 0, ...renglones);
  }
}

/** Cada renglón va al bloque donde quedaron los abonos de su anticipo. */
function _inyectarDepositosAnticipo(bloques, renglones) {
  for (const r of renglones ?? []) {
    const destino = bloques.find(b => b.movs.some(x => r.cfdiUuid && x.cfdiUuid === r.cfdiUuid && Number(x.haber) > 0))
      ?? bloques[0];
    if (destino) destino.movs.push(r);
  }
}

/**
 * Un depósito bancario = UN renglón en la póliza (confirmado con el usuario
 * 2026-09-24): columna C el folio/número de autorización, importe el depósito
 * COMPLETO de Bancos (`BankMovement.deposito`) y en el concepto los serie-folio
 * de TODOS los tickets ligados a ese depósito — aunque parte de ellos caiga en
 * otra póliza (otro día/sucursal) o sea un anticipo (OPA), decisión explícita
 * del usuario aceptando el riesgo de que el mismo depósito aparezca en 2
 * pólizas.
 *
 * Antes un mismo depósito podía salir en varios renglones — uno por ticket en
 * Crédito/Cobranza (caso real 045901: 5 renglones de $6,036.97 + $515.34 +
 * $377.85 + $4,205.57 + $969.09 = depósito $12,104.82) — o con solo la porción
 * de esta póliza (caso real 048471: $1,048.19 de un depósito de $12,870.92
 * repartido en 3 tickets; 045604: $3,404.24 de $4,191.17, el resto anticipo
 * OPA-00899).
 *
 * Solo BankMovement con status 'identificado': en 'no_identificado' el resto
 * del depósito aún no está ligado a nadie (ver `montoDeposito` en
 * `construirBancoRealPorTicket`). Se ignoran folios repetidos entre bancos
 * (ambiguos). Muta `bloques` en sitio: el renglón unificado se queda donde
 * aparecía el primero y los demás se quitan de su bloque.
 */
async function _unificarRenglonesPorDepositoBancario(bloques) {
  // Los depósitos de una ficha de efectivo van por lo aplicado a sus ventas, no completos.
  const esRenglonBanco = m => !m._fichaEfectivo && !m._soloAplicado && Number(m.debe) > 0 && !(Number(m.haber) > 0)
    && /^\d{6}$/.test(m.serie || '') && String(m.cuenta?.codigo || '').startsWith('1102');

  const porFolio = new Map(); // folio → [{ bloque, mov }]
  for (const bloque of bloques) {
    for (const mov of bloque.movs) {
      if (!esRenglonBanco(mov)) continue;
      if (!porFolio.has(mov.serie)) porFolio.set(mov.serie, []);
      porFolio.get(mov.serie).push({ bloque, mov });
    }
  }
  if (!porFolio.size) return;

  const movsBanco = await BankMovement.find(
    { folio: { $in: [...porFolio.keys()] }, isActive: { $ne: false } },
    { folio: 1, deposito: 1, status: 1, 'erpLinks.serie': 1, 'erpLinks.folioExterno': 1 },
  ).lean();
  const bancoPorFolio = new Map();
  const repetidos = new Set();
  for (const b of movsBanco) {
    if (bancoPorFolio.has(b.folio)) repetidos.add(b.folio);
    bancoPorFolio.set(b.folio, b);
  }

  const aQuitar = new Set();
  for (const [folio, ocurrencias] of porFolio) {
    const banco = bancoPorFolio.get(folio);
    if (!banco || repetidos.has(folio) || banco.status !== 'identificado' || typeof banco.deposito !== 'number') continue;

    const tickets = [...new Set((banco.erpLinks ?? [])
      .filter(l => l.serie && l.folioExterno)
      .map(l => `${l.serie}-${l.folioExterno}`))];
    const deposito = Math.round(banco.deposito * 100) / 100;
    const [{ mov: principal }, ...resto] = ocurrencias;
    const yaCuadra = resto.length === 0 && Math.abs(Number(principal.debe) - deposito) < 0.005;
    if (yaCuadra && tickets.length <= 1) continue;

    const todos = ocurrencias.map(o => o.mov);
    principal.debe = deposito;
    // Con 1 solo ticket se conserva el concepto de siempre ("Cliente / Serie-Folio").
    if (tickets.length > 1) principal.concepto = tickets.join(', ');
    principal._detalle = todos.flatMap(m => m._detalle ?? [{
      cfdiUuid: m.cfdiUuid ?? null, serie: m.serieVentaTicket && m.folioVentaTicket ? `${m.serieVentaTicket}-${m.folioVentaTicket}` : (m.serie || null),
      monto: Number(m.debe), formaPago: 'TRANSFERENCIA', nota: m.concepto || null,
    }]);
    // Conservar los 'AD' de los renglones que se quitan (ver `_construirWorkbookPoliza`).
    principal._cfdiUuidsExtra = [...new Set([...todos.map(m => m.cfdiUuid), ...todos.flatMap(m => m._cfdiUuidsExtra ?? [])].filter(Boolean))];
    for (const { mov } of resto) aQuitar.add(mov);
  }

  if (aQuitar.size) {
    for (const bloque of bloques) bloque.movs = bloque.movs.filter(m => !aQuitar.has(m));
  }
}

/**
 * Arma el workbook de CONTPAQ (hoja `poliza` con filas P/M1/AD, más las hojas
 * informativas de Desglose Consolidado y CFDIs Sustitutos si aplican) para el
 * subconjunto de `bloques` recibido — 1 sola llamada para el caso normal
 * (todos los bloques en un archivo) o 1 llamada POR bloque para CEDIS (cada
 * bloque en su propio archivo).
 */
function _construirWorkbookPoliza(poliza, bloques, fechaFinal, nombresClientes, filasOtrosIngresos = [], filasSaldoFavorUsado = [], netpayInfo = null, incluirMostrador = true, filasCobroPendienteFactura = [], uuidsSinAD = null, filasTicketsOtroDia = []) {
  const workbook = new ExcelJS.Workbook();
  const sheet = workbook.addWorksheet('poliza');

  // Sin anchos de columna, Excel muestra "#######" en celdas numéricas/fecha
  // que no entran en el ancho default (~8.4) — ej. columna B con "dd/mm/yyyy"
  // (10 caracteres). Solo afecta la vista en Excel, nunca el valor real de la
  // celda que lee CONTPAQ. Anchos cubren tanto la fila 'P' (encabezado, 10
  // columnas) como 'M1' (detalle, 9 columnas, desplazadas — concepto cae en
  // la columna H, no G) y 'AD' (2 columnas).
  sheet.columns = [
    { width: 6 },   // A: marcador P/M1/AD
    { width: 14 },  // B: fecha (P) / cuenta contable (M1)
    { width: 10 },  // C: tipo póliza (P) / serie (M1)
    { width: 10 },  // D: folio (P) / cargo-abono (M1)
    { width: 16 },  // E: '1' (P) / monto (M1)
    { width: 10 },  // F: '0' (P) / subcódigo (M1)
    { width: 65 },  // G: concepto del encabezado (P)
    { width: 50 },  // H: '11' (P) / concepto del movimiento (M1)
    { width: 14 },  // I: '0' (P) / centro de costo (M1)
    { width: 10 },  // J: '0' (P)
  ];

  // Detalle de qué CFDIs componen cada línea consolidada (Depósitos/Anticipos) —
  // esas líneas de la póliza no llevan serie/folio propio por ser un total
  // agregado; este arreglo alimenta la hoja "Desglose Consolidado" para poder
  // rastrear después qué facturas conforman cada monto.
  const desgloseConsolidado = [];

  for (const bloque of bloques) {
    // La columna Fecha del encabezado es una celda de fecha genuina (ctype
    // XL_CELL_DATE), no un número plano ni texto — CONTPAQ lee el valor real
    // de la celda, no el formato de despliegue, así que cambiar `numFmt` es
    // seguro para la importación. Formato "dd/mm/yyyy" (ej. "09/07/2026", con
    // cero a la izquierda en día/mes) confirmado con el usuario 2026-07-24;
    // antes usaba "m/d/yy" (formato de EE.UU., sin ceros a la izquierda).
    // "- DEV" solo aplica al encabezado cuando el bloque completo es de
    // Descuentos/Devoluciones (CEDIS) — el resto de bloques (Ventas, Crédito,
    // Pagos, Bonificaciones) no debe llevarlo (confirmado con el usuario
    // 2026-07-22; antes se pegaba a todos los bloques por error).
    const esBloqueDevoluciones = /devoluci[oó]n/i.test(bloque.tipoVenta || '');
    const conceptoHeader = esBloqueDevoluciones ? `${bloque.concepto} - DEV` : bloque.concepto;
    const headerRow = sheet.addRow([
      'P',
      fechaFinal,
      tipoPolExport(poliza),
      bloque.folio,
      '1',
      '0',
      conceptoHeader,
      '11',
      '0',
      '0',
    ]);
    headerRow.getCell(2).numFmt = 'dd/mm/yyyy';
    // Cobranza: folio con dos dígitos (01, 02… — pedido del usuario
    // 2026-10-16). Solo formato de despliegue: el valor sigue numérico, como
    // la fecha de arriba.
    if (esPolizaCobranza(poliza)) headerRow.getCell(4).numFmt = '00';
    headerRow.eachCell({ includeEmpty: true }, (cell) => {
      cell.font = { color: { argb: 'FFFFFFFF' }, bold: true };
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF000000' } };
    });

    const uuidsVistos = new Set();
    const uuidsOrdenados = [];

    // Alternar un color de relleno por factura (grupo de movimientos con el mismo
    // cfdiUuid) para diferenciarlas a simple vista. `movimientos` viene ordenado
    // por `orden` (repo.findByIdLight), así que cada CFDI ya llega agrupado.
    const FILL_ALTERNADO = ['FFFFFFFF', 'FFF2F2F2'];
    let colorIdx = -1;
    let cfdiAnterior;

    for (const m of bloque.movs) {
      if (m.cfdiUuid !== cfdiAnterior) {
        colorIdx = (colorIdx + 1) % FILL_ALTERNADO.length;
        cfdiAnterior = m.cfdiUuid;
      }

      const esCargo = Number(m.debe) > 0;
      // Facturas PPD cobradas en otra sucursal (cobros-sucursal-puente.service.js):
      // la etiqueta va en reglaNombre, no en serie -- `serie` es varchar(25) en
      // Postgres y no le cabe "COS-TRANSFERENCIA".
      const columnaC = /^COS\b/.test(m.reglaNombre || '') ? m.reglaNombre : (m.serie || '');
      // `cuentaFaltante` (cuenta no encontrada en el catálogo, ej. código mal
      // configurado en una regla): sin este resguardo, `Number(undefined)` =
      // NaN se escribía literalmente en la celda (`<v>NaN</v>`, inválido en el
      // XML de Excel) — Excel entero rechazaba el archivo con "se encontró un
      // problema con el contenido" en vez de solo esa línea (confirmado con
      // el usuario 2026-09-01). 0 dentro de un archivo que además marca
      // `cuentaFaltante` es una señal clara de "corregir manualmente", nunca
      // se confunde con una cuenta real (ningún código empieza en 0).
      const _numOr0 = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0; };
      // Bucket consolidado (Depósitos consolidados, etc.) cuyo neto cae en
      // $0.00 -- ej. un cargo cancelado exactamente por una NC/ajuste dentro
      // del mismo bucket -- no aporta nada al balance de la póliza, solo
      // ruido visual (confirmado con el usuario 2026-09-03, caso real cuentas
      // 1101010003/1102012001). Se oculta SOLO de esta hoja; el detalle sigue
      // intacto en "Desglose Consolidado" (más abajo) para poder auditarlo.
      const esLineaCeroConsolidada = m._esResto
        && Math.abs(_numOr0(m.debe)) < 0.005 && Math.abs(_numOr0(m.haber)) < 0.005;
      if (!esLineaCeroConsolidada) {
        const row = sheet.addRow([
          'M1',
          _numOr0(m.cuenta?.codigo),
          columnaC,
          esCargo ? 0 : 1,
          esCargo ? _numOr0(m.debe) : _numOr0(m.haber),
          m._subcodigo ?? 0,
          0,
          m.concepto || '',
          m.centroCostoObj?.clave ?? m.centroCosto ?? '',
        ]);
        // Monto (columna E) siempre con 2 decimales — sin esto, $199.90 se ve
        // como "199.9" en Excel (igual que ya se fuerza `numFmt` en la fecha
        // del encabezado). No cambia el valor real de la celda que lee
        // CONTPAQ, solo cómo se despliega (confirmado con el usuario 2026-08-07).
        row.getCell(5).numFmt = '#,##0.00';
        // Cada categoría de ajuste (Devolución, Descuento, Bonificación, Club
        // Tuberos, Anticipo) lleva su propio color fijo — tanto en Contado
        // (`consolidarCargos`) como en Crédito (`moverAjustesAlFinal`) — para
        // distinguirlas a simple vista del resto de los movimientos del bloque.
        const colorFila = m._sinAutorizacion ? 'FFFFC7CE'
          : m._categoria ? COLOR_CATEGORIA[m._categoria]
          : m._esResto ? 'FFF2F2F2'
          : FILL_ALTERNADO[colorIdx];
        row.eachCell({ includeEmpty: true }, (cell) => {
          cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: colorFila } };
          // Rojo estándar de Excel (relleno claro + texto oscuro) para que la
          // fila destaque de inmediato como "falta número de autorización" —
          // confirmado con el usuario 2026-09-14.
          if (m._sinAutorizacion) cell.font = { ...(cell.font ?? {}), color: { argb: 'FF9C0006' } };
        });
      }

      if (m._detalle) {
        for (const d of m._detalle) {
          desgloseConsolidado.push({
            cuenta:           m.cuenta?.codigo,
            centroCosto:      m.centroCostoObj?.clave ?? m.centroCosto ?? '',
            tipo:             m._tipoDesglose ?? (m._esAnticipo ? 'Anticipo' : 'Depósito'),
            transferencia:    m._esTransferencia ? 'Sí' : 'No',
            formaPago:        d.formaPago || '',
            cfdiSerie:        d.serie || '',
            cliente:          nombresClientes.get((d.cfdiUuid || '').toUpperCase()) || '',
            monto:            d.monto,
            nota:             d.nota || '',
          });
        }
      }

      for (const uuid of [m.cfdiUuid, ...(m._cfdiUuidsExtra ?? [])]) {
        if (!uuid || uuidsVistos.has(uuid) || uuidsSinAD?.has(uuid)) continue;
        uuidsVistos.add(uuid);
        uuidsOrdenados.push(uuid);
      }
    }

    for (const uuid of uuidsOrdenados) {
      sheet.addRow(['AD', uuid]);
    }
  }

  // Retiros de caja que ya no se restan del consolidado de Efectivo (2026-12-21,
  // ver `retirosInformativos` en exportContpaqXlsx): solo informativos.
  if (incluirMostrador) {
    for (const r of poliza._retirosInformativos ?? []) {
      desgloseConsolidado.push({
        cuenta: null, centroCosto: r.centroCosto ?? '', tipo: 'Salida de caja', transferencia: 'No',
        formaPago: 'RETIROS DE CAJA (INFORMATIVO)', cfdiSerie: '', cliente: '',
        monto: r.monto, nota: `${r.etiqueta} — informativo, no se resta del efectivo`,
      });
    }
  }

  // "DEPOSITO EN EFECTIVO" sin conciliar (confirmado con el usuario
  // 2026-09-10): nunca se contabilizan en la póliza (ver `_esDepositoEfectivo`,
  // cfdi-mapping.service.js) — solo aparecen aquí, en su propio apartado
  // dentro de "Desglose Consolidado" (mismo mecanismo de encabezado por
  // `formaPago` que ya separa Efectivo/Tarjeta más abajo).
  // Los que ya tienen su depósito en Bancos salen contabilizados (ver
  // `_renglonesDepositoEfectivoFactura`) — aquí solo los que siguen sin depósito.
  if (poliza.depositosEfectivoNoConciliados?.length > 0) {
    const contabilizados = poliza._depositosEfectivoContabilizados ?? new Set();
    for (const d of poliza.depositosEfectivoNoConciliados) {
      if (contabilizados.has(String(d.serie ?? '').trim().toUpperCase())) continue;
      desgloseConsolidado.push({
        cuenta:        null,
        centroCosto:   d.centroCosto ?? '',
        tipo:          'Depósito',
        transferencia: 'No',
        formaPago:     'DEPOSITOS EN EFECTIVO',
        cfdiSerie:     d.serie ?? '',
        cliente:       nombresClientes.get((d.cfdiUuid || '').toUpperCase()) || '',
        monto:         d.monto,
        nota:          'SIN CONCILIAR (no se contabiliza)',
      });
    }
  }

  // Sección NETPAY (2026-09-21, pedido explícito del usuario): qué ventas
  // exactas se cobraron por una terminal NetPay conocida y cuánto se llevó
  // NetPay de comisión en CADA una — ver `construirNetpayInfo`. Antes de esto
  // solo se veía el resultado ya consolidado (depósito neto + comisión total
  // del día en la póliza, `_lineasNetpay`); esta sección deja rastrear el
  // detalle venta por venta detrás de esos totales, igual que ya se hace para
  // Depósitos/Anticipos arriba.
  // VENTAS SHOPIFY (2026-11-05): qué ventas forman el renglón de cada almacén.
  for (const infoCentro of netpayInfo?.shopifyPorCentro?.values() ?? []) {
    const centroCosto = infoCentro.centroCostoObj?.clave ?? '';
    for (const d of infoCentro.detalle ?? []) {
      desgloseConsolidado.push({
        cuenta: null, centroCosto, tipo: 'Venta', transferencia: 'No', formaPago: infoCentro.procesador,
        cfdiSerie: d.fila.serie || '', ventaSerie: d.ticket,
        // El cliente de Kore (la factura Global dice PUBLICO EN GENERAL).
        cliente: d.cliente || nombresClientes.get((d.fila.cfdiUuid || '').toUpperCase()) || '',
        monto: d.monto, nota: `Tarjeta de ${infoCentro.cliente} (sin comisión)`,
      });
    }
    desgloseConsolidado.push({
      cuenta: null, centroCosto, tipo: 'Resumen', transferencia: 'No', formaPago: infoCentro.procesador, cfdiSerie: '', cliente: infoCentro.cliente,
      monto: infoCentro.gross, nota: `${infoCentro.procesador}: ${infoCentro.detalle.length} venta(s) con tarjeta, fuera del total de Tarjeta y de NetPay`,
    });
  }

  if (netpayInfo?.porCentro?.size) {
    for (const infoCentro of netpayInfo.porCentro.values()) {
      const centroCosto = infoCentro.centroCostoObj?.clave ?? '';
      if (infoCentro.grossAmex > 0) {
        desgloseConsolidado.push({
          cuenta: null, centroCosto, tipo: 'Resumen', transferencia: 'No', formaPago: 'NETPAY', cfdiSerie: '', cliente: '',
          monto: infoCentro.grossAmex,
          nota:  `AMEX del día: $${infoCentro.grossAmex.toFixed(2)} sin comisión${infoCentro.amexSinReporte > 0
            ? ` — ${LEYENDA_AMEX_REVISAR_DEPOSITO} (${infoCentro.amexSinReporte} sin reporte NetPay)`
            : ' — ya en reporte NetPay'}`,
        });
      }
      // Centro con solo AMEX (sin NetPay normal): no hay asiento de 7 líneas que desglosar.
      if (!(infoCentro.gross > 0)) continue;
      for (const d of (infoCentro.detalle ?? [])) {
        const fila = d.fila;
        // CFDI y venta en columnas separadas (2026-10-12, caso real Puerto
        // 3-oct): antes "CFDI (Serie-Folio)" mostraba el folio de la VENTA
        // (O0-261000099) y no el de la factura (O0-261000082) — en Puerto la
        // serie O0 numera ventas y facturas por separado, así que ese número
        // también era el de otra factura distinta.
        const ventaSerie = (fila.serieVentaTicket && fila.folioVentaTicket)
          ? `${fila.serieVentaTicket}-${fila.folioVentaTicket}`
          : '';
        desgloseConsolidado.push({
          cuenta:        null,
          centroCosto,
          // Cobro de otra sucursal en la terminal de esta (ver
          // `cobrosOtraSucursalTarjeta` en `construirNetpayInfo`) — se marca
          // aparte en el desglose (confirmado con el usuario 2026-09-24).
          tipo:          fila._cobroOtraSucursal ? 'Cobro de otra sucursal' : 'Venta',
          transferencia: 'No',
          formaPago:     'NETPAY',
          cfdiSerie:     fila.serie || '',
          ventaSerie,
          cliente:       nombresClientes.get((fila.cfdiUuid || '').toUpperCase()) || '',
          monto:         d.monto,
          nota:          `${fila._cobroOtraSucursal ? 'Cobro de otra sucursal — ' : ''}Terminal ${d.terminalID} — comisión + IVA de esta venta: $${d.comision.toFixed(2)}${d.provisional ? ' (PROVISIONAL: sin reporte NetPay, comisión de Kore)' : ''}${d.nota ? ` — ${d.nota}` : ''}`,
        });
      }
      // Resumen del día/centro — mismo cálculo que `_lineasNetpay` (el neto
      // real descuenta la comisión Y su IVA, no solo la comisión) para poder
      // cuadrar rápido contra el asiento contable de la póliza.
      const ivaComisionCentro  = infoCentro.ivaComision;
      const totalFacturaCentro = Math.round((infoCentro.comision + ivaComisionCentro) * 100) / 100;
      const netoCentro         = Math.round((infoCentro.gross - totalFacturaCentro) * 100) / 100;
      const provisionalesCentro = infoCentro.comisionesProvisionales ?? 0;
      const totalVentasCentro   = provisionalesCentro + (infoCentro.comisionesConReporte ?? 0);
      const leyendaComision = _leyendaComisionNetpay(infoCentro);
      const leyendaCentro = leyendaComision
        ? ` — ${leyendaComision}: ${provisionalesCentro} de ${totalVentasCentro} ventas sin reporte NetPay (comisión de Kore)`
        : '';
      desgloseConsolidado.push({
        cuenta:        null,
        centroCosto,
        tipo:          'Resumen',
        transferencia: 'No',
        formaPago:     'NETPAY',
        cfdiSerie:     '',
        cliente:       '',
        monto:         infoCentro.gross,
        nota:          `TOTAL del día: bruto $${infoCentro.gross.toFixed(2)} − comisión $${infoCentro.comision.toFixed(2)} − IVA comisión $${ivaComisionCentro.toFixed(2)} = neto depositado $${netoCentro.toFixed(2)}${leyendaCentro}`,
      });
    }
  }

  // Hoja de desglose: qué CFDIs componen cada línea consolidada de Depósitos/
  // Anticipos (esas líneas en la póliza no llevan serie/folio por ser un total
  // agregado — aquí se puede rastrear el detalle real detrás de cada monto).
  if (desgloseConsolidado.length > 0) {
    const wsDesglose = workbook.addWorksheet('Desglose Consolidado');
    wsDesglose.columns = [
      { header: 'Cuenta',        key: 'cuenta',        width: 14 },
      { header: 'Sucursal',      key: 'centroCosto',   width: 12 },
      { header: 'Tipo',          key: 'tipo',           width: 12 },
      { header: 'Transferencia', key: 'transferencia',  width: 14 },
      { header: 'Forma de pago', key: 'formaPago',      width: 14 },
      { header: 'CFDI (Serie-Folio)', key: 'cfdiSerie', width: 20 },
      { header: 'Venta (Serie-Folio)', key: 'ventaSerie', width: 20 },
      { header: 'Cliente',       key: 'cliente',        width: 34 },
      { header: 'Monto',         key: 'monto',          width: 16 },
      { header: 'Nota',          key: 'nota',           width: 34 },
    ];
    wsDesglose.getRow(1).font = { bold: true };
    wsDesglose.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFD9D9D9' } };
    });

    // Efectivo y Tarjeta primero (mismo orden que en la póliza), agrupados
    // TODOS juntos sin importar cuenta/sucursal — el usuario pidió que no
    // queden mezclados, con un renglón de encabezado divisorio cada vez que
    // cambia la forma de pago. Transferencia/Cheque agrupados (cuando
    // comparten referencia bancaria real) y cualquier forma de pago sin
    // mapear caen después, en el orden en que ya llegan.
    // STRIPE y SHOPIFY PAYMENTS (2026-11-06, antes un solo VENTAS SHOPIFY) justo después de NETPAY, con su propio color.
    const ORDEN_FORMA_PAGO_DESGLOSE = { EFECTIVO: 0, TARJETA: 1, NETPAY: 2, [PROCESADORES_SHOPIFY[0]]: 2.5, [PROCESADORES_SHOPIFY[1]]: 2.6 };
    const FILL_HEADER_FORMA_PAGO = { EFECTIVO: 'FFD9E8FB', TARJETA: 'FFFCE4D6', NETPAY: 'FFE2D9F3', [PROCESADORES_SHOPIFY[0]]: 'FFE0E7FF', [PROCESADORES_SHOPIFY[1]]: 'FFD9F2E3' };
    desgloseConsolidado.sort((a, b) =>
      (ORDEN_FORMA_PAGO_DESGLOSE[a.formaPago] ?? 3) - (ORDEN_FORMA_PAGO_DESGLOSE[b.formaPago] ?? 3)
      || (a.cuenta - b.cuenta) || a.centroCosto.localeCompare(b.centroCosto),
    );

    let formaPagoAnterior = null;
    for (const d of desgloseConsolidado) {
      if (d.formaPago !== formaPagoAnterior) {
        const rowHeader = wsDesglose.addRow([d.formaPago || 'OTRA FORMA DE PAGO']);
        wsDesglose.mergeCells(`A${rowHeader.number}:I${rowHeader.number}`);
        rowHeader.font = { bold: true };
        rowHeader.eachCell({ includeEmpty: true }, cell => {
          cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: FILL_HEADER_FORMA_PAGO[d.formaPago] ?? 'FFE2E2E2' } };
        });
        formaPagoAnterior = d.formaPago;
      }
      const row = wsDesglose.addRow(d);
      row.getCell('monto').numFmt = '#,##0.00';
    }
    wsDesglose.autoFilter = { from: 'A1', to: 'H1' };
  }

  // Hoja "Otros Ingresos": trae SOLO SF-MENOR-SIN-USAR (SF generado sin usar
  // y menor a $50). SF-OCULTO ya NO va aquí (2026-09-15) y COBRO-DIA-REAL
  // tampoco (2026-09-17) — ambos van a "Movimientos de Saldos a Favor". El
  // SF usado normal tampoco va aquí.
  if (filasOtrosIngresos.length > 0) {
    const wsOtrosIngresos = workbook.addWorksheet('Otros Ingresos');
    wsOtrosIngresos.columns = [
      { header: 'Cuenta',        key: 'cuenta',      width: 14 },
      { header: 'Sucursal',      key: 'centroCosto', width: 12 },
      { header: 'Cliente / Serie-Folio', key: 'concepto', width: 40 },
      { header: 'Monto',         key: 'monto',       width: 16 },
      { header: 'Motivo',        key: 'motivo',      width: 42 },
    ];
    wsOtrosIngresos.getRow(1).font = { bold: true };
    wsOtrosIngresos.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFD9D9D9' } };
    });
    for (const f of filasOtrosIngresos) {
      const row = wsOtrosIngresos.addRow({
        cuenta:      f.cuenta?.codigo ?? '',
        centroCosto: f.centroCosto ?? '',
        concepto:    f.concepto ?? '',
        monto:       Number(f.debe) || Number(f.haber) || 0,
        motivo:      f.motivo ?? '',
      });
      row.getCell('monto').numFmt = '#,##0.00';
    }
    wsOtrosIngresos.autoFilter = { from: 'A1', to: 'E1' };
  }

  // Hoja "Saldos a favor usados": TODO el Saldo a Favor aplicado a una venta
  // (sin importar el monto, confirmado con el usuario 2026-09-15) — sale por
  // completo de "Cobro de otra sucursal" y de "Otros Ingresos" (donde antes
  // solo aparecían los ≤$50) y se concentra únicamente aquí.
  if (filasSaldoFavorUsado.length > 0) {
    // Nombre de hoja (2026-09-15, confirmado con el usuario): "Movimientos de
    // Saldos a Favor" — antes "Saldos a favor usados".
    const wsSaldoFavorUsado = workbook.addWorksheet('Movimientos de Saldos a Favor');
    wsSaldoFavorUsado.columns = [
      { header: 'Cuenta',        key: 'cuenta',      width: 14 },
      { header: 'Sucursal',      key: 'centroCosto', width: 12 },
      { header: 'Cliente / Serie-Folio', key: 'concepto', width: 40 },
      { header: 'Monto',         key: 'monto',       width: 16 },
      // Columna "Motivo" (2026-09-15, confirmado con el usuario) — mismo
      // patrón que la hoja "Otros Ingresos": distingue el SF-OCULTO (generado
      // y usado el mismo día/almacén, ya NO se oculta desde el fix de hoy)
      // del resto de SF usado normal, sin mezclarlos sin explicación.
      { header: 'Motivo',        key: 'motivo',      width: 40 },
    ];
    wsSaldoFavorUsado.getRow(1).font = { bold: true };
    wsSaldoFavorUsado.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFD9D9D9' } };
    });
    for (const f of filasSaldoFavorUsado) {
      // `f.motivo` ya viene calculado (ver limpieza de `filasSaldoFavorUsado`
      // en `_extraerCobrosSucursal`) — `_formaPagoLabel` ya no existe aquí.
      const row = wsSaldoFavorUsado.addRow({
        cuenta:      f.cuenta?.codigo ?? '',
        centroCosto: f.centroCosto ?? '',
        concepto:    f.concepto ?? '',
        monto:       Number(f.debe) || Number(f.haber) || 0,
        motivo:      f.motivo ?? '',
      });
      row.getCell('monto').numFmt = '#,##0.00';
    }
    wsSaldoFavorUsado.autoFilter = { from: 'A1', to: 'E1' };
  }

  // Hoja de CFDIs sustitutos (tipoRelacion='04') excluidos automáticamente al
  // generar esta póliza por riesgo de doble conteo — ver
  // _particionarSustitutosPorRiesgo en cfdi-poliza-generator.service.js. No se
  // contabilizaron; quedan aquí para que el contador decida caso por caso.
  if (poliza.sustitutosExcluidos?.length > 0) {
    const wsSustitutos = workbook.addWorksheet('CFDIs Sustitutos');
    wsSustitutos.columns = [
      { header: 'UUID Sustituto', key: 'uuid',        width: 38 },
      { header: 'Serie-Folio',    key: 'serieFolio',   width: 16 },
      { header: 'Fecha',          key: 'fecha',        width: 14 },
      { header: 'Tipo',           key: 'tipo',         width: 8 },
      { header: 'Total',          key: 'total',        width: 14 },
      { header: 'Sustituye a (UUID)', key: 'sustituyeA', width: 60 },
      { header: 'Periodo original',   key: 'periodoOriginal', width: 18 },
      { header: 'Motivo exclusión',   key: 'motivo',    width: 26 },
    ];
    wsSustitutos.getRow(1).font = { bold: true };
    wsSustitutos.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFD9D9D9' } };
    });
    const motivoLabel = {
      ya_contabilizado_en_numo: 'Sustituto — original ya contabilizado en Numo',
      periodo_anterior:         'Sustituto — original de periodo anterior',
      sin_riesgo_detectado:     'Sustituto — sin riesgo detectado, revisar manualmente',
    };
    for (const s of poliza.sustitutosExcluidos) {
      const row = wsSustitutos.addRow({
        uuid:            s.uuid,
        serieFolio:      [s.serie, s.folio].filter(Boolean).join('-') || null,
        fecha:           s.fecha ? new Date(s.fecha) : null,
        tipo:            s.tipoDeComprobante,
        total:           s.total,
        sustituyeA:      (s.sustituyeA || []).join(', '),
        periodoOriginal: (s.originales || [])
          .map(o => (o.periodo != null ? `${o.periodo}/${o.ejercicio}` : '—'))
          .join(', '),
        motivo: motivoLabel[s.motivo] ?? s.motivo,
      });
      if (row.getCell('fecha').value) row.getCell('fecha').numFmt = 'm/d/yy';
      row.getCell('total').numFmt = '#,##0.00';
    }
    wsSustitutos.autoFilter = { from: 'A1', to: 'H1' };
  }

  // NC de Aplicación de Anticipo timbradas tarde (2026-11-25): su anticipo ya
  // se aplicó (cierre OPA) en la póliza de la factura; no se contabilizaron.
  // Su XML se asocia en CONTPAQi a esa póliza.
  if (poliza.ncsAnticipoYaAplicadas?.length > 0) {
    const wsNcAnt = workbook.addWorksheet('NC anticipo ya aplicadas');
    wsNcAnt.columns = [
      { header: 'NC',                    key: 'serieFolio',   width: 16 },
      { header: 'Fecha',                 key: 'fecha',        width: 12 },
      { header: 'Cliente',               key: 'receptor',     width: 40 },
      { header: 'Total',                 key: 'total',        width: 14 },
      { header: 'Póliza donde se aplicó', key: 'poliza',      width: 22 },
      { header: 'OPA',                   key: 'opa',          width: 14 },
      { header: 'UUID NC',               key: 'uuid',         width: 38 },
      { header: 'UUID factura',          key: 'facturaUuid',  width: 38 },
    ];
    wsNcAnt.getRow(1).font = { bold: true };
    wsNcAnt.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFD9D9D9' } };
    });
    for (const n of poliza.ncsAnticipoYaAplicadas) {
      const row = wsNcAnt.addRow({
        serieFolio:  n.serieFolio,
        fecha:       n.fecha ? new Date(n.fecha) : null,
        receptor:    n.receptor,
        total:       n.total,
        poliza:      n.polizaNumero != null ? `${n.polizaNumero} (${n.polizaFecha})` : 'póliza anterior',
        opa:         n.opa,
        uuid:        n.uuid,
        facturaUuid: n.facturaUuid,
      });
      if (row.getCell('fecha').value) row.getCell('fecha').numFmt = 'd/m/yy';
      row.getCell('total').numFmt = '#,##0.00';
    }
  }

  // Hoja de tickets de cajas con cobro real (mismo día) pero SIN ninguna
  // factura ligada — ej. venta de mostrador que nunca se globalizó. Solo
  // informativo: NUNCA se contabilizaron en esta póliza — ver
  // `_detectarPendientesPorFacturar` en cobros-sucursal-puente.service.js.
  // Cobros del día de ventas que aún no se facturan (2026-11-11, pedido del
  // usuario): informativo, NO está en la póliza — se contabiliza el día que se
  // timbre su factura (ver ETIQUETA_COBRO_PENDIENTE_FACTURA).
  if (filasCobroPendienteFactura.length > 0) {
    const wsCobrosPend = workbook.addWorksheet('Cobros pendientes de facturar');
    wsCobrosPend.columns = [
      { header: 'Cuenta',          key: 'cuenta',      width: 14 },
      { header: 'Sucursal',        key: 'centroCosto', width: 12 },
      { header: 'Ticket',          key: 'ticket',      width: 22 },
      { header: 'Forma de pago',   key: 'formaPago',   width: 14 },
      { header: 'Fecha del cobro', key: 'fechaCobro',  width: 16 },
      { header: 'Monto',           key: 'monto',       width: 16 },
      { header: 'Nota',            key: 'nota',        width: 60 },
    ];
    wsCobrosPend.getRow(1).font = { bold: true };
    wsCobrosPend.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFD9D9D9' } };
    });
    for (const f of filasCobroPendienteFactura) {
      const row = wsCobrosPend.addRow({
        cuenta: f.cuenta?.codigo ?? '', centroCosto: f.centroCosto ?? '', ticket: f.ticket ?? '',
        formaPago: f.formaPago ?? '', fechaCobro: f.fechaCobro ?? '', monto: f.monto,
        nota: 'No se contabiliza aquí: entra en la póliza del día en que se timbre su factura',
      });
      row.getCell('monto').numFmt = '#,##0.00';
    }
    wsCobrosPend.autoFilter = { from: 'A1', to: 'G1' };
  }

  // Contraparte de la hoja anterior (2026-12-08): tickets timbrados en esta
  // póliza cuyo cobro fue otro día (ver `_ticketsCobradosOtroDia`).
  if (filasTicketsOtroDia.length > 0) {
    const wsOtroDia = workbook.addWorksheet('Tickets cobrados otro día');
    wsOtroDia.columns = [
      { header: 'Ticket',                 key: 'ticket',      width: 18 },
      { header: 'Factura timbrada aquí',  key: 'factura',     width: 20 },
      { header: 'Forma de pago',          key: 'formaPago',   width: 15 },
      { header: 'Monto',                  key: 'monto',       width: 14 },
      { header: 'Fecha del cobro',        key: 'fechaCobro',  width: 15 },
      { header: 'Póliza del cobro',       key: 'polizaCobro', width: 15 },
      { header: 'Cómo quedó',             key: 'estado',      width: 70 },
    ];
    wsOtroDia.getRow(1).font = { bold: true };
    wsOtroDia.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFD9D9D9' } };
    });
    for (const f of filasTicketsOtroDia) {
      const row = wsOtroDia.addRow(f);
      row.getCell('monto').numFmt = '#,##0.00';
      if (String(f.estado).startsWith('⚠')) {
        row.eachCell(cell => { cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFFFE699' } }; });
      }
    }
    wsOtroDia.autoFilter = { from: 'A1', to: 'G1' };
  }

  if (poliza.pendientesPorFacturar?.length > 0) {
    const wsPorFacturar = workbook.addWorksheet('Pendientes Por Facturar');
    wsPorFacturar.columns = [
      { header: 'Centro de costo',  key: 'centroCosto',  width: 14 },
      { header: 'Sucursal',         key: 'sucursal',     width: 18 },
      { header: 'Cliente',          key: 'nombreCliente', width: 28 },
      { header: 'Serie',            key: 'serie',        width: 8 },
      { header: 'Folio venta',      key: 'folio',        width: 16 },
      { header: 'Fecha del cobro',  key: 'fecha',        width: 16 },
      { header: 'Monto cobrado',    key: 'monto',        width: 16 },
      { header: 'Formas de pago',   key: 'formasPago',   width: 32 },
      { header: 'Folio del cobro (cajas)', key: 'folioOrigen', width: 20 },
    ];
    wsPorFacturar.getRow(1).font = { bold: true };
    wsPorFacturar.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFFFE699' } };
    });
    for (const p of poliza.pendientesPorFacturar) {
      const row = wsPorFacturar.addRow({
        centroCosto:   p.centroCosto,
        sucursal:      p.sucursal,
        nombreCliente: p.nombreCliente ?? 'CLIENTE NO IDENTIFICADO',
        serie:         p.serie,
        folio:         p.folio,
        fecha:         p.fecha ? new Date(p.fecha) : null,
        monto:         p.monto,
        formasPago:    (p.formasPago || []).map(fp => `${fp.nombre ?? '?'}: ${fp.monto}`).join(', '),
        folioOrigen:   p.folioOrigen,
      });
      if (row.getCell('fecha').value) row.getCell('fecha').numFmt = 'm/d/yy hh:mm';
      row.getCell('monto').numFmt = '#,##0.00';
    }
    wsPorFacturar.autoFilter = { from: 'A1', to: 'I1' };
  }

  // Hoja de saldo a favor aplicado a una venta que sigue PPD/POR FACTURAR en
  // Kore (2026-09-11, caso real CATEDRAL RESTAURANTE BAR, confirmado con el
  // usuario) — informativo, NUNCA se contabilizó en esta póliza (mismo
  // criterio que "Pendientes Por Facturar") — ver
  // `_prefetchAjustesFacturaPropia` (cfdi-poliza-generator.service.js).
  if (poliza.movimientosPpdPorFacturar?.length > 0) {
    const wsPpd = workbook.addWorksheet('Movimientos PPD por facturar');
    wsPpd.columns = [
      { header: 'Cliente',              key: 'nombreCliente',    width: 28 },
      { header: 'Serie',                key: 'serie',            width: 8 },
      { header: 'Folio venta',          key: 'folio',            width: 16 },
      { header: 'Monto SF aplicado',    key: 'montoSFAplicado',  width: 18 },
      { header: 'Total de la venta',    key: 'totalVenta',       width: 18 },
      { header: 'Fecha de la venta',    key: 'fechaVenta',       width: 16 },
      { header: 'Fecha de aplicación',  key: 'fechaAplicacion',  width: 16 },
      { header: 'Origen del saldo',     key: 'origenSaldo',      width: 20 },
    ];
    wsPpd.getRow(1).font = { bold: true };
    wsPpd.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFFFE699' } };
    });
    for (const p of poliza.movimientosPpdPorFacturar) {
      const row = wsPpd.addRow({
        nombreCliente:   p.nombreCliente ?? 'CLIENTE NO IDENTIFICADO',
        serie:           p.serie,
        folio:           p.folio,
        montoSFAplicado: p.montoSFAplicado,
        totalVenta:      p.totalVenta,
        fechaVenta:      p.fechaVenta ? new Date(p.fechaVenta) : null,
        fechaAplicacion: p.fechaAplicacion ? new Date(p.fechaAplicacion) : null,
        origenSaldo:     p.origenSaldo,
      });
      if (row.getCell('fechaVenta').value) row.getCell('fechaVenta').numFmt = 'm/d/yy hh:mm';
      if (row.getCell('fechaAplicacion').value) row.getCell('fechaAplicacion').numFmt = 'm/d/yy hh:mm';
      row.getCell('montoSFAplicado').numFmt = '#,##0.00';
      if (row.getCell('totalVenta').value != null) row.getCell('totalVenta').numFmt = '#,##0.00';
    }
    wsPpd.autoFilter = { from: 'A1', to: 'H1' };
  }

  // Hoja "MOSTRADOR" (2026-10-21) — informativo, NUNCA se contabilizó en esta
  // póliza. La arma mostrador-hoja.js (la misma que usa el reporte "Por
  // facturar" de Reportes).
  if (incluirMostrador) agregarHojaMostrador(workbook, poliza);

  // Hoja "Facturas Sin Timbrar" (2026-11-09) — informativo, al final. Mismo
  // criterio que MOSTRADOR: en CEDIS solo en el archivo de Ventas.
  if (incluirMostrador && poliza.facturasSinTimbrar?.length > 0) {
    const wsSt = workbook.addWorksheet('Facturas Sin Timbrar');
    wsSt.columns = [
      { header: 'Folio',            key: 'serieFolio',     width: 16 },
      { header: 'Día',              key: 'dia',            width: 12 },
      { header: 'Días sin timbrar', key: 'diasSinTimbrar', width: 16 },
      { header: 'Tipo',             key: 'tipo',           width: 16 },
      { header: 'Pago',             key: 'metodoPago',     width: 8 },
      { header: 'Forma',            key: 'formaPago',      width: 8 },
      { header: 'Subtotal',         key: 'subTotal',       width: 14 },
      { header: 'Total',            key: 'total',          width: 14 },
      { header: 'Cliente',          key: 'cliente',        width: 36 },
      { header: 'RFC cliente',      key: 'rfcCliente',     width: 15 },
      { header: 'Sucursal',         key: 'sucursal',       width: 16 },
    ];
    wsSt.getRow(1).font = { bold: true };
    wsSt.getRow(1).eachCell(cell => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFFFE699' } };
    });
    for (const f of poliza.facturasSinTimbrar) {
      const [y, m, d] = String(f.dia || '').split('-');
      const row = wsSt.addRow({
        ...f,
        dia: d ? `${d}/${m}/${y}` : '',
        tipo: f.tipo === 'E' ? 'Nota de crédito' : 'Factura',
      });
      row.getCell('subTotal').numFmt = '#,##0.00';
      row.getCell('total').numFmt = '#,##0.00';
    }
    wsSt.autoFilter = { from: 'A1', to: 'K1' };
  }

  return workbook;
}

/**
 * Registra con qué folio(s) de CONTPAQi quedó asociada la póliza tras importar
 * el archivo exportado — es solo trazabilidad, no vuelve a tocar el archivo.
 */
// ── Pólizas Traspasos C.P. (2026-08-25) ─────────────────────────────────────────
// El usuario decidió que esta póliza tenga el MISMO ciclo de vida que Ingreso/
// Cobranza (folio real vía create()/repo.create() — advisory lock + numeración
// simple MAX+1, balance validado, índice único parcial gratis), en vez del runId
// ad-hoc que usaba el flujo standalone (generarPolizasContpaqTraspasosPorRango,
// que sigue existiendo tal cual, sin tocar, para quien todavía la use directo).
//
// UNA póliza por día (UTC) dentro del rango — mismo agrupamiento que ya usa
// generarPolizasContpaqTraspasosPorRango (los traspasos siempre son mismo-día,
// ver bucketKey en traspasos-internos.service.js) — necesario además porque
// Poliza.fecha tiene que caer dentro de Poliza.ejercicio/periodo (validado en
// create() de este archivo), y un rango puede cruzar de mes.
async function generarYGuardarTraspasos({ rfc, fechaInicio, fechaFin }, user) {
  if (!rfc)                      throw new ValidationError('El RFC es requerido');
  if (!fechaInicio || !fechaFin) throw new ValidationError('Se requiere fechaInicio y fechaFin');

  const resultado = await traspasosInternosService.matchTraspasosInternos(
    { categoriaBbva: traspasosInternosService.RE_CATEGORIA_TRASPASO_INTERNO, dryRun: true }, user,
  );

  const _utcMidnight = (fecha) => {
    const d = new Date(fecha);
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
  };
  const inicioUtc = _utcMidnight(fechaInicio);
  const finUtc    = _utcMidnight(fechaFin);

  const porDia = new Map(); // diaUtcMs → { fechaIso, pares[] }
  for (const par of resultado.relacionados) {
    const diaUtc = _utcMidnight(par.bbva.fecha);
    if (diaUtc < inicioUtc || diaUtc > finUtc) continue;
    if (!porDia.has(diaUtc)) porDia.set(diaUtc, { fechaIso: new Date(diaUtc).toISOString().slice(0, 10), pares: [] });
    porDia.get(diaUtc).pares.push(par);
  }

  if (porDia.size === 0) {
    throw new ValidationError('No hay traspasos relacionados en el rango de fechas seleccionado.');
  }

  // Cuenta contable real por banco — un solo query para todos los días del rango.
  // BANCO_A_CODIGO_CUENTA ya está definido arriba en este mismo archivo (línea ~24),
  // mismo mapa que usa construirVerdadBancaria — no se duplica de nuevo.
  const bancosNecesarios = new Set();
  for (const { pares } of porDia.values()) {
    for (const { bbva, contraparte } of pares) { bancosNecesarios.add(bbva.banco); bancosNecesarios.add(contraparte.banco); }
  }
  // Bancos sin cuenta dedicada (ver BANCO_A_CODIGO_CUENTA arriba) deben caer en
  // la MISMA cuenta puente "Bancos por identificar" que usa el flujo CFDI —
  // así el movimiento queda marcado `cuentaFaltante:true` sobre un `cuentaId`
  // real (no `null`), y `resolverCuentasBanco`/`reemplazarCuenta` (2924, ya
  // genéricos, sin acoplarse a cfdiUuid) lo resuelven sin cambios.
  const codigosNecesarios = [...new Set([...bancosNecesarios].map(b => BANCO_A_CODIGO_CUENTA[b]).filter(Boolean).concat(CODIGO_CUENTA_PUENTE_BANCOS))];
  const cuentasRows = codigosNecesarios.length
    ? await AccountPlan.findAll({ where: { codigo: { [Op.in]: codigosNecesarios } }, attributes: ['id', 'codigo'], raw: true })
    : [];
  const cuentaIdPorCodigo = new Map(cuentasRows.map(r => [r.codigo, r.id]));
  const cuentaPuenteBancosId = cuentaIdPorCodigo.get(CODIGO_CUENTA_PUENTE_BANCOS) ?? null;
  const cuentaIdPorBanco  = (banco) => {
    const codigo = BANCO_A_CODIGO_CUENTA[banco];
    return codigo ? (cuentaIdPorCodigo.get(codigo) ?? null) : null;
  };

  const dias = [...porDia.values()].sort((a, b) => a.fechaIso.localeCompare(b.fechaIso));
  const polizasCreadas = [];

  for (const { fechaIso, pares } of dias) {
    const movimientos = [];
    for (const { bbva, contraparte } of pares) {
      const monto          = bbva.deposito ?? contraparte.retiro;
      const cuentaCargoReal = cuentaIdPorBanco(bbva.banco);
      const cuentaAbonoReal = cuentaIdPorBanco(contraparte.banco);
      // Cada lado del par tiene su PROPIO folio de estado de cuenta — antes se
      // usaba un único `folioRef` (contraparte.folio ?? bbva.folio) para AMBOS
      // conceptos, mostrando el mismo folio en cargo y abono. Cada movimiento
      // debe mostrar el folio del banco al que está atado (bbva.folio para el
      // cargo, contraparte.folio para el abono).
      const folioBbva        = bbva.folio ?? '';
      const folioContraparte = contraparte.folio ?? '';
      // Banco sin cuenta dedicada en el catálogo (ver BANCO_A_CODIGO_CUENTA arriba)
      // → cae en la cuenta puente "Bancos por identificar" (mismo criterio que el
      // flujo CFDI: cuentaFaltante:true marca la línea para resolverla después vía
      // resolver-cuentas-banco/reemplazar-cuenta, en vez de bloquear la póliza).
      movimientos.push({
        cuentaId: cuentaCargoReal ?? cuentaPuenteBancosId, cuentaFaltante: !cuentaCargoReal,
        concepto: `TRASPASO ENTRE CUENTAS PROPIAS — ${bbva.banco} → ${contraparte.banco} (folio ${folioBbva})`.slice(0, 500),
        debe: monto, haber: 0,
      });
      movimientos.push({
        cuentaId: cuentaAbonoReal ?? cuentaPuenteBancosId, cuentaFaltante: !cuentaAbonoReal,
        concepto: `TRASPASO ENTRE CUENTAS PROPIAS — ${bbva.banco} → ${contraparte.banco} (folio ${folioContraparte})`.slice(0, 500),
        debe: 0, haber: monto,
      });
    }

    const d         = new Date(`${fechaIso}T00:00:00.000Z`);
    const ejercicio = d.getUTCFullYear();
    const periodo   = d.getUTCMonth() + 1;

    // Snapshot liviano para poder reconstruir el Excel CONTPAQ más adelante sin
    // depender de resolver cuentaId → nombre de banco (ver Poliza.js#traspasosPares).
    const traspasosPares = pares.map(({ bbva, contraparte }) => ({
      bbva:        { banco: bbva.banco, folio: bbva.folio ?? null, fecha: bbva.fecha, deposito: bbva.deposito ?? null },
      contraparte: { banco: contraparte.banco, folio: contraparte.folio ?? null, fecha: contraparte.fecha, retiro: contraparte.retiro ?? null },
    }));

    // eslint-disable-next-line no-await-in-loop -- cada día necesita su propio advisory
    // lock/folio dentro de create(); no hay forma segura de paralelizar esto.
    const poliza = await create({
      tipo: 'T', fecha: fechaIso, concepto: `Traspasos entre cuentas propias — ${fechaIso}`,
      ejercicio, periodo, rfc, movimientos,
    }, user);

    // eslint-disable-next-line no-await-in-loop
    await Poliza.update({ traspasosPares }, { where: { id: poliza.id } });

    // Relación 1-1 (BankMovement.traspasoInterno) — mismo mecanismo que ya usa
    // generarPolizasContpaqTraspasosPorRango, con el id de la Poliza recién creada
    // como correlador (reemplaza el runId ad-hoc — ver revertirTraspasosInternos en
    // el cancel() de más abajo, que ahora resuelve este mismo id).
    const runIdPoliza = String(poliza.id);
    const now = new Date();
    const ops = [];
    for (const { bbva, contraparte } of pares) {
      ops.push(traspasosInternosService._buildIdentificarOp(bbva, contraparte, user, runIdPoliza, now));
      ops.push(traspasosInternosService._buildIdentificarOp(contraparte, bbva, user, runIdPoliza, now));
    }
    // eslint-disable-next-line no-await-in-loop
    if (ops.length > 0) await ejecutarBulkConTransaccion(ops);

    polizasCreadas.push(poliza);
  }

  return polizasCreadas;
}

/**
 * Exporta a Excel CONTPAQ (formato P/M1) una póliza de Traspasos YA persistida —
 * reusa generarPolizaContpaqTraspasos() tal cual (traspasos-internos.service.js),
 * alimentada por el snapshot guardado en Poliza.traspasosPares en vez de re-consultar
 * MongoDB en vivo (los movimientos ya pueden estar en otro estado para entonces).
 */
async function exportContpaqTraspasosXlsx(id) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza) throw new NotFoundError('Póliza');
  if (poliza.tipo !== 'T') throw new ValidationError('Esta póliza no es de tipo Traspasos.');

  const pares = poliza.traspasosPares;
  if (!Array.isArray(pares) || pares.length === 0) {
    throw new ValidationError('Esta póliza no tiene traspasos guardados para exportar.');
  }

  const relacionados = pares.map(p => ({ bbva: p.bbva, contraparte: p.contraparte }));
  const buffer = await traspasosInternosService.generarPolizaContpaqTraspasos(
    relacionados, { folio: poliza.numero, fecha: poliza.fecha },
  );
  return { buffer, poliza };
}

/**
 * Resuelve, para UN movimiento (cargo o abono) de una póliza de Traspasos ya
 * persistida, el BankMovement de Mongo del que salió — para poder navegar desde
 * "ver movimientos" hasta el registro real en Bancos. `Poliza.traspasosPares`
 * (snapshot liviano, sin _id de Mongo) + `PolizaMovimiento.orden` (1-based,
 * cargo=impar/bbva, abono=par/contraparte, ver generarYGuardarTraspasos) ubican
 * banco+folio+fecha del lado correcto; `traspasoInterno.runId` (=String(polizaId),
 * ver traspasos-internos.service.js#_buildIdentificarOp) + banco + folio
 * identifican el BankMovement exacto sin ambigüedad entre pares del mismo día.
 */
async function resolverBankMovimientoDeTraspaso(id, movimientoId) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza) throw new NotFoundError('Póliza');
  if (poliza.tipo !== 'T') throw new ValidationError('Esta póliza no es de tipo Traspasos.');

  const movimiento = poliza.movimientos.find(m => m.id === Number(movimientoId));
  if (!movimiento) throw new NotFoundError('Movimiento de póliza');

  const pares = poliza.traspasosPares;
  if (!Array.isArray(pares) || pares.length === 0) {
    throw new ValidationError('Esta póliza no tiene traspasos guardados.');
  }

  const idx  = movimiento.orden - 1;
  const par  = pares[Math.floor(idx / 2)];
  if (!par) throw new NotFoundError('Par de traspaso');
  const lado = idx % 2 === 0 ? par.bbva : par.contraparte;
  if (!lado) throw new NotFoundError('Lado del par de traspaso');

  const bankMovement = await BankMovement.findOne(
    { banco: lado.banco, folio: lado.folio, 'traspasoInterno.runId': String(id) },
    { _id: 1, banco: 1 },
  ).lean();
  if (!bankMovement) throw new NotFoundError('Movimiento bancario relacionado');

  return { bankMovementId: String(bankMovement._id), banco: bankMovement.banco };
}

/**
 * Candidatas para "Cancelar todas" en la bandeja de Traspasos C.P. — mismo criterio
 * que la versión de Compensaciones/Intereses (listBorradorCandidatasCompensacionesIntereses):
 * todas las pólizas tipo 'T' en borrador del rfc, sin acotar a un periodo — Traspasos
 * genera 1 póliza POR DÍA, así que puede haber varias en borrador de meses distintos
 * a la vez, no tiene sentido acotar a un solo periodo como hace Ingreso/Cobranza.
 */
async function listBorradorCandidatasTraspasos({ rfc }) {
  if (!rfc) throw new ValidationError('RFC requerido');

  return Poliza.findAll({
    where: { rfc, tipo: 'T', estado: 'borrador' },
    attributes: ['id', 'tipo', 'numero', 'concepto', 'fecha'],
    order: [['fecha', 'DESC'], ['numero', 'DESC']],
  });
}

/**
 * Cancela en bloque las pólizas de Traspasos C.P. en borrador del rfc — mismo patrón
 * que cancelarTodasCompensacionesIntereses: reusa cancel() por póliza (misma reversión
 * de identificación vía revertirTraspasosInternos, mismo aviso de IVA PPD si aplicara),
 * un error en una no detiene las demás.
 */
async function cancelarTodasTraspasos({ rfc, polizaIds }, user, motivo) {
  if (!rfc) throw new ValidationError('RFC requerido');

  const where = { rfc, tipo: 'T', estado: 'borrador' };
  if (Array.isArray(polizaIds) && polizaIds.length) where.id = polizaIds;

  const polizas = await Poliza.findAll({ where, attributes: ['id', 'numero', 'tipo'] });

  let canceladas = 0;
  const errores = [];
  for (const p of polizas) {
    try {
      // eslint-disable-next-line no-await-in-loop -- un error en una póliza no
      // debe detener el resto, mismo criterio que cancelarTodas.
      await cancel(p.id, user, motivo);
      canceladas++;
    } catch (err) {
      errores.push({ polizaId: p.id, numero: p.numero, tipo: p.tipo, error: err.message });
    }
  }

  return { canceladas, errores, total: polizas.length };
}

const MESES_ES_CI = ['ENERO','FEBRERO','MARZO','ABRIL','MAYO','JUNIO','JULIO','AGOSTO','SEPTIEMBRE','OCTUBRE','NOVIEMBRE','DICIEMBRE'];

// Agrupa candidatos por MES CALENDARIO (UTC) de su propia fecha, no del rango pedido
// — normalmente una póliza cubre un mes completo (confirmado con el usuario
// 2026-08-27); si el rango pedido cruza 2+ meses, cada mes con candidatos arma (o
// retroalimenta, ver más abajo) su PROPIA póliza en vez de mezclarse en una sola.
function _agruparPorMes(candidatos) {
  const porMes = new Map(); // "ejercicio-periodo" → { ejercicio, periodo, candidatos[] }
  for (const c of candidatos) {
    const d         = new Date(c.fecha);
    const ejercicio = d.getUTCFullYear();
    const periodo   = d.getUTCMonth() + 1;
    const key       = `${ejercicio}-${periodo}`;
    if (!porMes.has(key)) porMes.set(key, { ejercicio, periodo, candidatos: [] });
    porMes.get(key).candidatos.push(c);
  }
  return [...porMes.values()].sort((a, b) => a.ejercicio - b.ejercicio || a.periodo - b.periodo);
}

/**
 * Genera y persiste las pólizas de Compensaciones Bancarias (tipo 'B') e Intereses
 * Ganados (tipo 'G') para el rango de fechas dado — réplica de la póliza mensual que
 * hoy arma contabilidad a mano ("D-185 COMP 186 INT GANADOS.xls"). A diferencia de
 * Traspasos (1 póliza por día), acá es 1 póliza por CATEGORÍA y MES calendario (ver
 * `_agruparPorMes` — un rango que cruza varios meses genera varias pólizas, no una
 * sola), cada una con TODOS sus candidatos de ese mes agrupados: muchas líneas de
 * banco individuales (una por BankMovement) contra UNA sola línea de cierre agregada.
 * Si una categoría no tiene candidatos en un mes, esa póliza simplemente se omite
 * (confirmado 2026-08-27: no es un error, el mes puede no tener intereses/compensaciones).
 *
 * "Retroalimentar" (2026-08-27, evita saturar de registros al re-generar con un rango
 * más amplio que ya cubrió antes): si YA existe una póliza BORRADOR de ese mismo
 * tipo+mes+rfc, los candidatos nuevos de ese mes se le agregan (nueva línea de cierre
 * con el total recalculado) en vez de crear otra póliza — el `numero`/folio no cambia.
 * Los candidatos que ya quedaron `identificado` en una corrida anterior nunca vuelven a
 * aparecer como candidato (ver `_cargarCandidatos`, status excluye 'identificado'), así
 * que esto es naturalmente idempotente: solo se agrega la diferencia real. Si la
 * existente ya está CONTABILIZADA (no editable), se crea una póliza nueva solo con el
 * resto — decisión confirmada con el usuario, no se reabre la contabilizada.
 */
async function generarYGuardarCompensacionesIntereses({ rfc, fechaInicio, fechaFin }, user) {
  if (!rfc)                      throw new ValidationError('El RFC es requerido');
  if (!fechaInicio || !fechaFin) throw new ValidationError('Se requiere fechaInicio y fechaFin');

  const inicio = new Date(`${fechaInicio}T00:00:00.000Z`);
  const fin    = new Date(`${fechaFin}T23:59:59.999Z`);

  const [candidatosComp, candidatosInt] = await Promise.all([
    compensacionesInteresesService._cargarCandidatos(compensacionesInteresesService.CATEGORIAS_COMPENSACIONES, inicio, fin),
    compensacionesInteresesService._cargarCandidatos(compensacionesInteresesService.CATEGORIAS_INTERESES_GANADOS, inicio, fin),
  ]);

  if (candidatosComp.length === 0 && candidatosInt.length === 0) {
    throw new ValidationError('No hay movimientos de Compensaciones ni de Intereses Ganados en el rango seleccionado.');
  }

  // Cuentas de cierre (fijas, ya en el catálogo semilla) + cuentas de banco reales
  // (mismo mapa que ya usa Traspasos) — un solo query para todo lo que se necesite.
  const codigosCierre = [
    compensacionesInteresesService.CUENTA_OTROS_INGRESOS_CODIGO,
    compensacionesInteresesService.CUENTA_INTERESES_GANADOS_CODIGO,
  ];
  const bancosNecesarios = new Set([...candidatosComp, ...candidatosInt].map(c => c.banco));
  const codigosBanco = [...bancosNecesarios].map(b => BANCO_A_CODIGO_CUENTA[b]).filter(Boolean);
  const cuentasRows = await AccountPlan.findAll({
    where: { codigo: { [Op.in]: [...codigosCierre, ...codigosBanco] } },
    attributes: ['id', 'codigo'], raw: true,
  });
  const cuentaIdPorCodigo = new Map(cuentasRows.map(r => [r.codigo, r.id]));
  const cuentaIdPorBanco = (banco) => {
    const codigo = BANCO_A_CODIGO_CUENTA[banco];
    return codigo ? (cuentaIdPorCodigo.get(codigo) ?? null) : null;
  };

  const bancosFaltantes = [...bancosNecesarios].filter(b => !cuentaIdPorBanco(b));
  if (bancosFaltantes.length > 0) {
    throw new ValidationError(`Banco(s) sin cuenta contable mapeada: ${bancosFaltantes.join(', ')}.`);
  }

  const definiciones = [
    {
      candidatos: candidatosComp, tipo: 'B', nombreCategoria: 'COMPENSACIONES',
      cuentaCierreCodigo: compensacionesInteresesService.CUENTA_OTROS_INGRESOS_CODIGO,
      tagCierre:          compensacionesInteresesService.TAG_CIERRE_COMPENSACIONES,
      conceptoCierre:     compensacionesInteresesService.CONCEPTO_CIERRE_COMPENSACIONES,
    },
    {
      candidatos: candidatosInt, tipo: 'G', nombreCategoria: 'INTERESES GANADOS',
      cuentaCierreCodigo: compensacionesInteresesService.CUENTA_INTERESES_GANADOS_CODIGO,
      tagCierre:          compensacionesInteresesService.TAG_CIERRE_INTERESES,
      conceptoCierre:     compensacionesInteresesService.CONCEPTO_CIERRE_INTERESES,
    },
  ];

  const polizasResultado = [];

  for (const def of definiciones) {
    const meses = _agruparPorMes(def.candidatos);

    for (const { ejercicio, periodo, candidatos } of meses) {
      const mesNombre      = MESES_ES_CI[periodo - 1];
      const concepto       = `${def.nombreCategoria} DEL MES DE ${mesNombre} ${ejercicio}`;
      // Fecha de la póliza = último día del mes (Date.UTC con día 0 del mes siguiente),
      // mismo criterio que "D-185 COMP 186 INT GANADOS.xls" (fecha 2026-07-31 para Julio).
      const fechaPoliza    = new Date(Date.UTC(ejercicio, periodo, 0)).toISOString().slice(0, 10);
      const cuentaCierreId = cuentaIdPorCodigo.get(def.cuentaCierreCodigo);
      const total          = candidatos.reduce((s, c) => s + compensacionesInteresesService._montoCandidato(c), 0);

      const movimientosNuevos = candidatos.map(c => ({
        cuentaId: cuentaIdPorBanco(c.banco),
        concepto: String(c.concepto || '').slice(0, 500),
        debe:     compensacionesInteresesService._montoCandidato(c), haber: 0,
      }));
      const lineasNuevas = candidatos.map(c => ({
        banco: c.banco, folio: c.folio ?? null, fecha: c.fecha, concepto: c.concepto,
        monto: compensacionesInteresesService._montoCandidato(c), movimientoId: String(c._id),
      }));

      // eslint-disable-next-line no-await-in-loop -- cada mes/categoría se procesa uno
      // por uno, necesita saber si ya hay una póliza borrador antes de decidir crear/actualizar.
      const existente = await Poliza.findOne({ where: { tipo: def.tipo, rfc, ejercicio, periodo, estado: 'borrador' } });

      let poliza;
      if (existente) {
        // eslint-disable-next-line no-await-in-loop
        const full = await repo.findById(existente.id);
        // La línea de cierre agregada es la única con haber > 0 (ver generarPoliza...
        // más abajo, siempre 1 sola por póliza) — el resto son líneas de banco (debe > 0).
        const cierreViejo   = full.movimientos.find(m => Number(m.haber) > 0);
        const debitosViejos = full.movimientos.filter(m => Number(m.debe) > 0);
        const totalNuevo    = (cierreViejo ? Number(cierreViejo.haber) : 0) + total;

        const movimientosFinal = [
          ...debitosViejos.map(m => ({ cuentaId: m.cuentaId, concepto: m.concepto, debe: m.debe, haber: 0 })),
          ...movimientosNuevos,
          { cuentaId: cuentaCierreId, concepto: def.conceptoCierre, debe: 0, haber: totalNuevo },
        ];

        // eslint-disable-next-line no-await-in-loop
        poliza = await update(existente.id, { movimientos: movimientosFinal }, user);

        const lineasFinal = [...(existente.compensacionesInteresesLineas || []), ...lineasNuevas];
        // eslint-disable-next-line no-await-in-loop
        await Poliza.update({ compensacionesInteresesLineas: lineasFinal }, { where: { id: existente.id } });
      } else {
        const movimientosFinal = [...movimientosNuevos, { cuentaId: cuentaCierreId, concepto: def.conceptoCierre, debe: 0, haber: total }];
        // eslint-disable-next-line no-await-in-loop -- cada mes/tipo necesita su propio
        // advisory lock/folio dentro de create(), igual que cada día en Traspasos.
        poliza = await create({
          tipo: def.tipo, fecha: fechaPoliza, concepto, ejercicio, periodo, rfc, movimientos: movimientosFinal,
        }, user);
        // eslint-disable-next-line no-await-in-loop
        await Poliza.update({ compensacionesInteresesLineas: lineasNuevas }, { where: { id: poliza.id } });
      }

      const runIdPoliza = String(poliza.id);
      const now = new Date();
      const ops = candidatos.map(c => compensacionesInteresesService._buildIdentificarOp(c, user, runIdPoliza, now));
      // eslint-disable-next-line no-await-in-loop
      if (ops.length > 0) await ejecutarBulkConTransaccion(ops);

      polizasResultado.push(poliza);
    }
  }

  return polizasResultado;
}

/**
 * Exporta a Excel CONTPAQ (formato P/M1) una póliza de Compensaciones/Intereses ya
 * persistida — reusa generarPolizaContpaqCompensacionesIntereses() tal cual, alimentada
 * por el snapshot guardado en Poliza.compensacionesInteresesLineas (mismo criterio que
 * exportContpaqTraspasosXlsx).
 */
async function exportContpaqCompensacionesInteresesXlsx(id) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza) throw new NotFoundError('Póliza');
  if (poliza.tipo !== 'B' && poliza.tipo !== 'G') {
    throw new ValidationError('Esta póliza no es de tipo Compensaciones ni Intereses Ganados.');
  }

  const lineas = poliza.compensacionesInteresesLineas;
  if (!Array.isArray(lineas) || lineas.length === 0) {
    throw new ValidationError('Esta póliza no tiene movimientos guardados para exportar.');
  }

  const esCompensaciones = poliza.tipo === 'B';
  const buffer = await compensacionesInteresesService.generarPolizaContpaqCompensacionesIntereses(
    lineas.map(l => ({ banco: l.banco, deposito: l.monto, retiro: 0, concepto: l.concepto })),
    {
      folio: poliza.numero, fecha: poliza.fecha, concepto: poliza.concepto,
      cuentaCierreCodigo: esCompensaciones
        ? compensacionesInteresesService.CUENTA_OTROS_INGRESOS_CODIGO
        : compensacionesInteresesService.CUENTA_INTERESES_GANADOS_CODIGO,
      tagCierre: esCompensaciones
        ? compensacionesInteresesService.TAG_CIERRE_COMPENSACIONES
        : compensacionesInteresesService.TAG_CIERRE_INTERESES,
      conceptoCierre: esCompensaciones
        ? compensacionesInteresesService.CONCEPTO_CIERRE_COMPENSACIONES
        : compensacionesInteresesService.CONCEPTO_CIERRE_INTERESES,
    },
  );
  return { buffer, poliza };
}

/**
 * Resuelve, para UNA línea de banco (débito) de una póliza de Compensaciones/Intereses
 * ya persistida, el BankMovement de Mongo del que salió — para "ver movimientos" poder
 * navegar hasta el registro real en Bancos. Más simple que el equivalente de Traspasos
 * (resolverBankMovimientoDeTraspaso): acá el snapshot (`compensacionesInteresesLineas`)
 * ya guarda el `movimientoId` de Mongo directo, no hace falta reconstruir por banco+folio.
 * `PolizaMovimiento.orden` (1-based, ver generarYGuardarCompensacionesIntereses: primero
 * N líneas de banco en el mismo orden que `lineas[]`, la última es el cierre agregado sin
 * BankMovement de origen) ubica la entrada correcta del snapshot.
 */
async function resolverBankMovimientoDeCompensacionIntereses(id, movimientoId) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza) throw new NotFoundError('Póliza');
  if (poliza.tipo !== 'B' && poliza.tipo !== 'G') {
    throw new ValidationError('Esta póliza no es de tipo Compensaciones ni Intereses Ganados.');
  }

  const movimiento = poliza.movimientos.find(m => m.id === Number(movimientoId));
  if (!movimiento) throw new NotFoundError('Movimiento de póliza');

  const lineas = poliza.compensacionesInteresesLineas;
  if (!Array.isArray(lineas) || lineas.length === 0) {
    throw new ValidationError('Esta póliza no tiene movimientos guardados.');
  }

  const idx   = movimiento.orden - 1;
  const linea = lineas[idx];
  // idx === lineas.length es la línea de cierre agregada (Otros Ingresos/Intereses
  // Ganados) — no sale de ningún BankMovement puntual, no hay a dónde navegar.
  if (!linea) throw new ValidationError('Esta línea es el cierre de la póliza, no corresponde a un movimiento bancario puntual.');

  const bankMovement = await BankMovement.findById(linea.movimientoId, { banco: 1 }).lean();
  if (!bankMovement) throw new NotFoundError('Movimiento bancario relacionado');

  return { bankMovementId: String(bankMovement._id), banco: bankMovement.banco };
}

/**
 * Candidatas para "Cancelar todas" en la bandeja de Compensaciones/Intereses —
 * todas las pólizas tipo 'B'/'G' en borrador del rfc, sin importar ejercicio/periodo
 * (a diferencia de `listBorradorCandidatas`, acá SÍ puede haber varios meses a la vez
 * por diseño, ver `generarYGuardarCompensacionesIntereses`/_agruparPorMes — no tiene
 * sentido acotar a un solo periodo como hace Ingreso/Cobranza).
 */
async function listBorradorCandidatasCompensacionesIntereses({ rfc }) {
  if (!rfc) throw new ValidationError('RFC requerido');

  return Poliza.findAll({
    where: { rfc, tipo: { [Op.in]: ['B', 'G'] }, estado: 'borrador' },
    attributes: ['id', 'tipo', 'numero', 'concepto', 'fecha'],
    order: [['fecha', 'DESC'], ['tipo', 'ASC'], ['numero', 'DESC']],
  });
}

/**
 * Cancela en bloque las pólizas de Compensaciones/Intereses en borrador del rfc —
 * mismo patrón que `cancelarTodas` (Ingreso/Cobranza): reusa `cancel()` por póliza
 * (misma reversión de identificación, mismo aviso de IVA PPD si aplicara), un error
 * en una no detiene las demás. Si `polizaIds` viene con elementos, solo cancela esas
 * (selección manual desde el modal); si no, cancela todas las de borrador del rfc.
 */
async function cancelarTodasCompensacionesIntereses({ rfc, polizaIds }, user, motivo) {
  if (!rfc) throw new ValidationError('RFC requerido');

  const where = { rfc, tipo: { [Op.in]: ['B', 'G'] }, estado: 'borrador' };
  if (Array.isArray(polizaIds) && polizaIds.length) where.id = polizaIds;

  const polizas = await Poliza.findAll({ where, attributes: ['id', 'numero', 'tipo'] });

  let canceladas = 0;
  const errores = [];
  for (const p of polizas) {
    try {
      // eslint-disable-next-line no-await-in-loop -- un error en una póliza no
      // debe detener el resto, mismo criterio que cancelarTodas.
      await cancel(p.id, user, motivo);
      canceladas++;
    } catch (err) {
      errores.push({ polizaId: p.id, numero: p.numero, tipo: p.tipo, error: err.message });
    }
  }

  return { canceladas, errores, total: polizas.length };
}

// Folio CONTPAQi de las pólizas de INGRESO (tabla del usuario 2026-10-16,
// "NUMERACION DE SUCURSALES PARA POLIZAS TIPO INGRESOS" — reemplaza la del
// 2026-09-07): cada sucursal tiene su rango, arranca en X01, NUNCA sale de él
// y se reinicia cada mes (ejercicio+periodo). PROMOTORIA comparte el de CEDIS
// y LICITACION HIDALGO el de HIDALGO (confirmado el mismo día). Solo el folio
// que va a CONTPAQi — `poliza.numero` de NUMO tiene su propio rango (ver
// RANGOS_FOLIO_POR_SUCURSAL en cfdi-poliza-generator.service.js). Cobranza y
// el resto de tipos no usan esta tabla.
const RANGOS_FOLIO_CONTPAQ_INGRESO = [
  { sucursales: ['CEDIS', 'PROMOTORIA'],           desde: 101,  hasta: 199 },
  { sucursales: ['HIDALGO', 'LICITACION HIDALGO'], desde: 301,  hasta: 399 },
  { sucursales: ['CONSTRUCASA'],                   desde: 401,  hasta: 499 },
  { sucursales: ['REFORMA'],                       desde: 501,  hasta: 599 },
  { sucursales: ['ATZOMPA'],                       desde: 601,  hasta: 699 },
  { sucursales: ['FERROCARRIL'],                   desde: 701,  hasta: 799 },
  { sucursales: ['SIMBOLOS'],                      desde: 801,  hasta: 899 },
  { sucursales: ['TEHUANTEPEC'],                   desde: 901,  hasta: 999 },
  { sucursales: ['SANTA ROSA'],                    desde: 1001, hasta: 1099 },
  { sucursales: ['VIGUERA'],                       desde: 1101, hasta: 1199 },
  { sucursales: ['PUERTO ESCONDIDO'],              desde: 1201, hasta: 1299 },
];
// Notas de crédito (BON/DEV/CAC): las pólizas propias de Bonificaciones y
// Descuentos/Devoluciones que exporta CEDIS (ver rama `esCedis` de
// exportContpaqXlsx). Las demás sucursales llevan sus NC dentro de su póliza.
const RANGO_FOLIO_CONTPAQ_NC = { desde: 201, hasta: 299 };

// Sucursal de la póliza = la de la MAYORÍA de sus renglones (mismo criterio
// que `esCedis` en exportContpaqXlsx): un renglón suelto de otra sucursal
// (cobro cruzado) no debe cambiarle el rango.
function _sucursalMayoritaria(movimientos) {
  const conteo = new Map();
  for (const m of movimientos ?? []) {
    const suc = (m.centroCostoObj?.sucursal || '').trim().toUpperCase();
    if (suc) conteo.set(suc, (conteo.get(suc) ?? 0) + 1);
  }
  let mejor = null;
  for (const [suc, n] of conteo) if (!mejor || n > mejor.n) mejor = { suc, n };
  return mejor?.suc ?? null;
}

function _rangoFolioContpaqIngreso(poliza) {
  if (poliza?.tipo !== 'I') return null;
  const suc = _sucursalMayoritaria(poliza.movimientos);
  return RANGOS_FOLIO_CONTPAQ_INGRESO.find(r => r.sucursales.includes(suc)) ?? null;
}

const _enRango = (f, rango) => Number.isInteger(f) && f >= rango.desde && f <= rango.hasta;

// Folios CONTPAQi ya usados dentro de `rango` por las demás pólizas de
// Ingreso vigentes del mismo mes. Se filtra por el NÚMERO (cada rango es de
// una sola sucursal), no por los centros de costo de sus renglones: antes
// una póliza con renglones de varias sucursales "contagiaba" su folio a las
// otras (caso real oct-2026: Reforma/Construcasa/Santa Rosa en 1113–1119,
// dentro del rango de Viguera). Si otra póliza POSTERIOR (id mayor) repite
// un folio de esta, el folio se queda con esta (la primera que lo tuvo) y
// es la otra la que cambia al re-exportarse.
async function _foliosContpaqOcupados(poliza, rango) {
  const otras = await Poliza.findAll({
    where: {
      tipo: 'I', rfc: poliza.rfc, ejercicio: poliza.ejercicio, periodo: poliza.periodo,
      estado: { [Op.ne]: 'cancelada' }, id: { [Op.ne]: poliza.id },
    },
    attributes: ['id', 'contpaqFolioContado', 'contpaqFolioCredito', 'contpaqFoliosNc'],
    raw: true,
  });
  const foliosDe = p => [p.contpaqFolioContado, p.contpaqFolioCredito, ...(Array.isArray(p.contpaqFoliosNc) ? p.contpaqFoliosNc : [])];
  const propios = new Set(foliosDe(poliza));
  const ocupados = new Set();
  for (const p of otras) {
    for (const f of foliosDe(p)) {
      if (!_enRango(f, rango)) continue;
      if (propios.has(f) && p.id > poliza.id) continue;
      ocupados.add(f);
    }
  }
  return ocupados;
}

// `n` folios SEGUIDOS para esta póliza (Contado 101 → Crédito 102, pedido
// del usuario 2026-10-16). Los que ya tiene (re-export) se conservan si
// siguen en el rango, seguidos y libres; si no, el primer bloque libre desde
// el inicio del rango — el folio de una póliza cancelada se reutiliza aunque
// quede en medio (antes solo se liberaba el del tope).
function _asignarFolios(propios, ocupados, rango, n, etiqueta = '') {
  if (n <= 0) return [];
  const bloqueLibre = inicio => {
    const bloque = Array.from({ length: n }, (_, i) => inicio + i);
    return bloque.every(f => _enRango(f, rango) && !ocupados.has(f)) ? bloque : null;
  };
  if (propios[0] != null) {
    const propio = bloqueLibre(propios[0]);
    if (propio) return propio;
  }
  for (let f = rango.desde; f + n - 1 <= rango.hasta; f++) {
    const bloque = bloqueLibre(f);
    if (bloque) return bloque;
  }
  throw new ValidationError(`Se agotó el rango de folios CONTPAQi${etiqueta} (${rango.desde}–${rango.hasta}) para este mes.`);
}

// Contado 101 → Crédito 102: el de Crédito siempre es el que sigue.
function _validarCreditoConsecutivo(folioContado, folioCredito) {
  if (folioContado != null && folioCredito != null && folioCredito !== folioContado + 1) {
    throw new ValidationError(`El folio CONTPAQi de Crédito debe ser el consecutivo del de Contado (${folioContado} → ${folioContado + 1}), no ${folioCredito}.`);
  }
}

// Mismo criterio que exportContpaqXlsx: Contado = todo lo que no es PPD.
function _esIngresoMixto(poliza) {
  const movs = poliza.movimientos ?? [];
  return movs.some(m => m.metodoPago === 'PPD') && movs.some(m => m.metodoPago !== 'PPD');
}

function _validarFolioEnRango(folio, rango, campo) {
  if (folio == null) return;
  if (!_enRango(folio, rango)) {
    throw new ValidationError(`El folio CONTPAQi ${campo} ${folio} está fuera del rango de la sucursal (${rango.desde}–${rango.hasta}).`);
  }
}

// Pone el folio CONTPAQi a cada bloque del export de una póliza de Ingreso:
// Contado/Crédito en el rango de la sucursal (el del formulario si vino, si
// no el que toca — así el ZIP multi-póliza, que no manda folios, tampoco sale
// del rango) y las NC de CEDIS en 201–299. Se guardan en la póliza para que
// la siguiente exportación del mes continúe después de ellos; con export
// parcial (`centroCostoIds`) no se guardan, porque no son todos los bloques.
async function _aplicarFoliosContpaqIngreso(poliza, bloques, rango, overrides) {
  const esVentas = b => b.tipoVenta == null || b.tipoVenta === 'Contado' || b.tipoVenta === 'Credito';
  const ventas = bloques.filter(esVentas);
  const nc     = bloques.filter(b => !esVentas(b));

  let foliosVentas;
  if (overrides.folioContado != null) {
    _validarCreditoConsecutivo(overrides.folioContado, overrides.folioCredito ?? null);
    foliosVentas = [overrides.folioContado, overrides.folioContado + 1].slice(0, ventas.length);
    foliosVentas.forEach(f => _validarFolioEnRango(f, rango, ''));
  } else {
    const ocupados = await _foliosContpaqOcupados(poliza, rango);
    const propios  = [poliza.contpaqFolioContado, poliza.contpaqFolioCredito].filter(f => f != null);
    foliosVentas = _asignarFolios(propios, ocupados, rango, ventas.length);
  }
  ventas.forEach((b, i) => { b.folio = foliosVentas[i]; });

  let foliosNc = [];
  if (nc.length) {
    const ocupadosNc = await _foliosContpaqOcupados(poliza, RANGO_FOLIO_CONTPAQ_NC);
    const propiosNc  = Array.isArray(poliza.contpaqFoliosNc) ? poliza.contpaqFoliosNc : [];
    foliosNc = _asignarFolios(propiosNc, ocupadosNc, RANGO_FOLIO_CONTPAQ_NC, nc.length, ' de notas de crédito');
    nc.forEach((b, i) => { b.folio = foliosNc[i]; });
  }

  if (poliza.estado === 'cancelada' || overrides.centroCostoIds?.length) return;
  const cambios = {
    contpaqFolioContado: foliosVentas[0] ?? null,
    contpaqFolioCredito: foliosVentas[1] ?? null,
    contpaqFoliosNc:     foliosNc.length ? foliosNc : null,
  };
  const igual = cambios.contpaqFolioContado === (poliza.contpaqFolioContado ?? null)
    && cambios.contpaqFolioCredito === (poliza.contpaqFolioCredito ?? null)
    && JSON.stringify(cambios.contpaqFoliosNc) === JSON.stringify(poliza.contpaqFoliosNc ?? null);
  if (!igual) await Poliza.update(cambios, { where: { id: poliza.id } });
}

/**
 * Folio CONTPAQ sugerido para esta póliza — el valor que usa el export de la
 * pantalla de pólizas (`abrirExportContpaqForm` en poliza-list.component.ts).
 * Solo Ingreso (ver `RANGOS_FOLIO_CONTPAQ_INGRESO`) y Cobranza; cualquier
 * otro tipo, o una sucursal sin rango, regresa nulls (el caller cae al
 * comportamiento anterior).
 */
async function siguienteFolioContpaq(id) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza) throw new NotFoundError('Póliza');

  // Cobranza: su folio ya es el contador propio 01–99 que asignó la
  // generación (RANGO_FOLIO_COBRANZA) — no el rango por sucursal de Ingreso.
  if (esPolizaCobranza(poliza)) {
    return { folioContado: poliza.numero ?? null, folioCredito: null };
  }

  const rango = _rangoFolioContpaqIngreso(poliza);
  if (!rango) return { folioContado: null, folioCredito: null };

  const ocupados = await _foliosContpaqOcupados(poliza, rango);
  const propios  = [poliza.contpaqFolioContado, poliza.contpaqFolioCredito].filter(f => f != null);
  const folios   = _asignarFolios(propios, ocupados, rango, _esIngresoMixto(poliza) ? 2 : 1);
  return { folioContado: folios[0], folioCredito: folios[1] ?? null };
}

async function asociarFolioContpaq(id, { folioContado, folioCredito }, user) {
  const poliza = await repo.findByIdLight(id);
  if (!poliza) throw new NotFoundError('Póliza');

  const rango = _rangoFolioContpaqIngreso(poliza);
  if (rango) {
    _validarFolioEnRango(folioContado ?? null, rango, 'de Contado');
    _validarFolioEnRango(folioCredito ?? null, rango, 'de Crédito');
    _validarCreditoConsecutivo(folioContado ?? null, folioCredito ?? null);
  }

  await Poliza.update(
    {
      contpaqFolioContado: folioContado ?? null,
      contpaqFolioCredito: folioCredito ?? null,
      contpaqAsociadoPor:  userLabel(user),
      contpaqAsociadoEn:   new Date(),
    },
    { where: { id } },
  );
  await audit.registrar('folio_contpaq', poliza, user, {
    detalle: { folioContado: folioContado ?? null, folioCredito: folioCredito ?? null },
  });

  return repo.findByIdLight(id);
}

module.exports = {
  list, getById, create, update, cancel, cancelarTodas, listBorradorCandidatas, contabilizar, revertir, generarXmlSat,
  reporteDescuadradas, generarCierreIVA, exportContpaqXlsx, asociarFolioContpaq, siguienteFolioContpaq, reemplazarCuenta, resolverCuentasBanco,
  resolverCuentasPorCfdisIdentificados,
  // Pólizas Traspasos C.P. (2026-08-25)
  generarYGuardarTraspasos, exportContpaqTraspasosXlsx, resolverBankMovimientoDeTraspaso,
  listBorradorCandidatasTraspasos, cancelarTodasTraspasos,
  // Pólizas Compensaciones Bancarias / Intereses Ganados (2026-08-27)
  generarYGuardarCompensacionesIntereses, exportContpaqCompensacionesInteresesXlsx,
  resolverBankMovimientoDeCompensacionIntereses,
  listBorradorCandidatasCompensacionesIntereses, cancelarTodasCompensacionesIntereses,
  _consolidarCargos: consolidarCargos, _moverAjustesAlFinal: moverAjustesAlFinal,
  _categorizarAjusteContado: categorizarAjusteContado, _categoriaDeGrupoCredito: categoriaDeGrupoCredito, _juntarDevolucionConSuOpa,
  // Exports temporales de diagnóstico (solo lectura, sin cambio de comportamiento
  // — expone funciones ya existentes para poder reproducir el pipeline real de
  // exportContpaqXlsx desde un script aislado). Seguro quitarlos después.
  _construirVerdadBancaria: construirVerdadBancaria, _opcionesVerdadBancariaExport: opcionesVerdadBancariaExport, _categorizarAjusteContado: categorizarAjusteContado, _anotarCargosPorFacturaSinAgrupar: anotarCargosPorFacturaSinAgrupar, _esDepositoDeOtroAbono, _esEfectivoCajaPropia, _depositosPropiosDeAnticipo, _esCargoAnticipoSinCobro, _renglonesDepositoAnticipos, _inyectarDepositosAnticipo, _enriquecerConceptoConCliente: enriquecerConceptoConCliente, _construirBancoRealPorTicket: construirBancoRealPorTicket,
  _extraerCobrosSucursal, _ordenarCobrosIngreso, _armarBloqueContado: armarBloqueContado,
  _construirNetpayInfo: construirNetpayInfo, _lineasNetpay, _lineaNetpayAmex,
  _construirVentasShopifyInfo: construirVentasShopifyInfo, _lineaVentasShopify, _ticketsClientesShopify, _esClienteShopify,
  _construirWorkbookPoliza,
  _uuidsSoloCobroOtraSucursal,
  _ticketsPropiosOtroDia, _armarFilasTicketsOtroDia, _ticketsCobradosOtroDia,
  _planAgregadasFicha, _aplicarFichasEfectivo, _repartirDepositosFicha,
};
