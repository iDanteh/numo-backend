'use strict';

const CFDI                 = require('../../../visor/models/CFDI');
const { PolizaMovimiento, AccountPlan, CfdiMappingRule, Poliza } = require('../../../shared/models/postgres');
const centrosSvc = require('../centros-costo/centros-costo.service');
const { Op, QueryTypes }   = require('sequelize');
const { sequelize }        = require('../../../config/database.postgres');
const mappingSvc           = require('./cfdi-mapping.service');
const { _getRulesActive, _enrichTasaIvaFromRelatedCfdis, _normalizarEgresoPue99, _normalizarEgresoCondonacion, _normalizarEgresoSegunFacturaRelacionada, _metaFacturasRelacionadas } = require('./balanza-preliminar.service');
const ErpCuentaPendiente   = require('../erp/ErpCuentaPendiente.model');
const BankMovement         = require('../banks/BankMovement.model');
const opaCobranzaSvc       = require('./opa-cobranza.service');
const { detectarMovimientosMostrador, detectarDepositosPendientesFactura, esEstatusPorFacturar } = require('./mostrador.service');
const { construirMovimientosPuente, _extraerDocumentosRelacionados, _sincronizarCobroSucursalPendiente } = require('./cobros-sucursal-puente.service');
const { obtenerSaldosFavor, obtenerDesglosesCobroAlmacen, obtenerDesglosesCobroAlmacenPorCentro, obtenerSaldosFavorPorCentro, sincronizarCuentasPendientes, obtenerNombrePersonaTicket, fotoEstadisticasErp } = require('../erp/erp-sync.service');
const { SERIES_CON_AUTH } = require('../erp/erp-auth.utils');
const { BadRequestError, ConflictError } = require('../../shared/errors/AppError');
const { repararSubtotalDesdeXml }  = require('../../../visor/services/cfdiSubtotalRepair');
const {
  _splitUuids,
  _extraerSustitutos,
  _enriquecerSustitutosConPeriodoOriginal,
  _particionarSustitutosPorRiesgo,
} = require('./sustitutos-cfdi.util');

// Extrae los uuids de CFDIs relacionados de un CFDI — soporta tanto `uuids`
// (array, formato ERP) como `uuid` (singular, formato SAT), según el origen.
const _uuidsRelacionados = (cfdi) => (cfdi.cfdiRelacionados || []).flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []));

// Debug temporal (2026-08-31): imprime por qué anticipoFolioRef no resuelve
// para un CFDI puntual — activar con DEBUG_OPA_UUID=<uuid> (mayúsculas o
// minúsculas, se normaliza). Seguro quitar después.
const _DEBUG_OPA_UUID = (process.env.DEBUG_OPA_UUID || '').toUpperCase() || null;

// El pre-fetch de relMetodoPagoMap/relFacturaMetaMap (más abajo, `relTipoUuidsProp`/
// `relTipoUuidsGuard`) se calcula ANTES del merge con ERP, a partir del
// `cfdiRelacionados` crudo de SAT — pero algunas NC (Devolución/Bonificación)
// solo traen `cfdiRelacionados` poblado en la fuente ERP, no en SAT (confirmado
// con el usuario: NC 82AA95D2-A255-4441-9C99-BEE4D3E9B959, factura origen
// A0-260615344 PPD — su `cfdiRelacionados` en SAT llega vacío, solo aparece
// tras el merge ERP). Sin esto, esas NC nunca resuelven `metodoPagoRelacionado`
// (ni tampoco lo ven `_normalizarEgresoCondonacion`/`_normalizarEgresoSegunFacturaRelacionada`,
// que dependen del mismo mapa) y se clasifican con su propio metodoPago en vez
// del de la venta que ajustan. Se llama DESPUÉS del merge para completar los
// mapas con los uuids relacionados que solo aparecieron ahí (solo agrega, nunca
// sobrescribe lo que el pre-fetch original ya resolvió).
async function _completarRelacionadosPostMerge(cfdisFinal, relMetodoPagoMap, relFacturaMetaMap) {
  const faltantes = [...new Set(cfdisFinal.flatMap(c => _uuidsRelacionados(c)))]
    .filter(u => !(u in relMetodoPagoMap));
  if (!faltantes.length) return;
  const relCfdis = await CFDI.find({ uuid: { $in: faltantes } })
    .select('uuid metodoPago formaPago').lean();
  for (const c of relCfdis) {
    // Un mismo uuid trae DOS documentos (source SAT y ERP) — el de SAT suele
    // no tener metodoPago/formaPago propio (undefined). Sin este guard, si el
    // doc SAT se procesa después del ERP, pisa el valor bueno con `undefined`.
    if (c.metodoPago == null) continue;
    relMetodoPagoMap[c.uuid]  = c.metodoPago;
    relFacturaMetaMap[c.uuid] = { metodoPago: c.metodoPago, formaPago: c.formaPago };
  }
}

const SUCURSAL_DEFAULT = 'Cedis';

// Categorías de filtro por forma de pago para la póliza de Cobranza (Pagos) —
// mismas categorías/códigos que ya usa el export CONTPAQ
// (poliza.service.js: LABEL_FORMA_PAGO_CONSOLIDADO/FORMA_PAGO_TRANSFERENCIA/
// FORMA_PAGO_CHEQUE), duplicado a propósito aquí (mismo patrón que otras
// constantes pequeñas ya compartidas entre estos dos archivos). Solo aplica
// cuando `tipoCfdi === 'P'` — para Ingreso/Egreso se ignora (confirmado con
// el usuario 2026-08-11).
const FORMA_PAGO_A_CATEGORIA = { '01': 'EFECTIVO', '02': 'CHEQUE', '03': 'TRANSFERENCIA', '04': 'TARJETA', '28': 'TARJETA' };

// Para tipo P, `formaPago` casi nunca viene en el header del CFDI — vive en
// el complemento (mismo fallback que ya usa `findRuleInList`/`satMeta` en
// cfdi-mapping.service.js).
function _formaPagoResuelta(cfdi) {
  return cfdi.formaPago ?? cfdi.complementoPago?.pagos?.[0]?.formaDePagoP ?? null;
}

// Misma lista que TIPO_MARCADORES en cobros-sucursal-puente.service.js — el
// marcador de TIPO del documento relacionado (no la referencia real a la
// venta). Duplicado a propósito (archivo pequeño, mismo patrón que
// ETIQUETA_COBRO_SUCURSAL ya duplicado entre poliza.service.js y ese archivo).
const TIPO_MARCADORES_DEV = ['BON', 'BCT', 'DEV', 'CAC'];

// Etiqueta especial de columna C para el par generación+uso de un saldo a
// favor que se "lava" el mismo día en el mismo almacén (ver
// `_prefetchSaldosFavorGenerados`) — `_extraerCobrosSucursal`
// (poliza.service.js) las omite del export por completo (ni siquiera como
// "Cobro de otra sucursal"), pero SIGUEN existiendo en poliza_movimientos —
// mismo patrón que ya usa el sistema para el Abono real de una Devolución
// (se oculta del export, nunca se borra de la BD). Duplicado a propósito en
// cobros-sucursal-puente.service.js.
const ETIQUETA_SALDO_FAVOR_OCULTO = 'SF-OCULTO';

// Saldo a favor GENERADO que sigue COMPLETAMENTE sin usar (ningún `uso`
// registrado) y es menor a $50 (2026-09-15, confirmado con el usuario) — a
// diferencia de SF-OCULTO (que se oculta del export por completo), este SÍ
// debe verse, pero en la hoja "Otros Ingresos" en vez de mezclado con el
// resto de "Saldos a favor usados"/la póliza principal — es dinero tan
// pequeño que probablemente nunca se reclame, se trata como ingreso menor.
// `_extraerCobrosSucursal` (poliza.service.js) lo detecta por este
// reglaNombre y lo redirige, mismo patrón que SF-OCULTO/COBRO-DIA-REAL.
const ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR = 'SF-MENOR-SIN-USAR';
// SF generado y usado el mismo día/almacén con un sobrante MENOR a esto: se
// oculta igual que un uso completo (SF-OCULTO) y el sobrante va a "Otros
// Ingresos" (SF-MENOR-SIN-USAR) — confirmado con el usuario 2026-09-24, mismo
// umbral que "SF sin usar menor a $50". Sobrante >= $50 = uso parcial, se muestra.
const SOBRANTE_MAX_SF_OCULTO = 50;

// Nombre del cliente de la VENTA QUE GENERÓ un saldo a favor — todo renglón
// de SF (generado o usado, visible u oculto) lleva "cliente de la venta
// origen / esa venta" (confirmado con el usuario 2026-09-24, caso real Puerto
// Escondido 23-sep: SF de O0-260900036/CAYETANO GARCIA SANTIAGO usado por
// otra venta salía como "CLIENTE NO IDENTIFICADO / O0-260900916", y el SF de
// O0-260900916 usado por INMOBILIARIA UNMA salía con el cliente consumidor).
// Fuente: Kore `/cuentas-pendientes` (nombrePersona del ticket, necesita su
// fechaCreacion — se obtiene de `/saldos-favor` del mismo ticket). El folio de
// ticket NO es el de la factura, así que buscar el CFDI por ese folio no es
// confiable. Caché en memoria por proceso (el nombre de un ticket no cambia).
const _cacheNombreVentaOrigen = new Map(); // `${rfc}|${serie}-${folio}` → Promise<string|null>
function _nombreClienteVentaOrigen(rfc, serie, folio) {
  if (!rfc || !serie || !folio) return Promise.resolve(null);
  const clave = `${rfc}|${serie}-${folio}`;
  if (!_cacheNombreVentaOrigen.has(clave)) {
    _cacheNombreVentaOrigen.set(clave, (async () => {
      try {
        const cuentas = await obtenerSaldosFavor({ rfc, series: [serie], folios: [String(folio)] });
        const cuenta = (cuentas ?? []).find(c => c.serieVenta === serie && String(c.folioVenta) === String(folio));
        if (!cuenta?.fechaCreacion) return null;
        return await obtenerNombrePersonaTicket({ rfc, serie, folio: String(folio), fechaCreacion: cuenta.fechaCreacion });
      } catch (err) { return null; }
    })());
  }
  return _cacheNombreVentaOrigen.get(clave);
}

/**
 * Deduplica líneas de Saldo a Favor (SF/SF-OCULTO) que DOS mecanismos
 * independientes pueden detectar por separado para el MISMO saldo usado,
 * generando dos líneas idénticas en vez de una:
 *   1. `_prefetchAjustesFacturaPropia` (consulta "por centro", cubre TODO el
 *      uso de SF de esta factura sin importar forma de pago ni período).
 *   2. El bloque "SF usado por ventas de período anterior pagadas con APA"
 *      en `construirMovimientosPuente` (cobros-sucursal-puente.service.js,
 *      2026-08-17) — pensado para huecos que el (1) no cubría, pero ahora
 *      que (1) también cubre período anterior, se solapan para tickets que
 *      SÍ están en el batch actual.
 * Se identifican por compartir concepto+cuenta+debe+haber exactos — una
 * coincidencia casi imposible entre dos SF reales distintos (confirmado con
 * el usuario 2026-08-18, caso real Global 89CF6A7F: DEV-055991 aparecía dos
 * veces, $365.16+$58.42 cada vez, una como 'Cargo Especial' y otra como
 * 'Cobro Sucursal').
 *
 * El concepto YA NO basta tal cual para la clave (bug real 2026-09-03, caso
 * PJ CONSTRUCCIONES/D0-260803703): desde el sobrante visible (2026-09-01),
 * el mecanismo (1) le agrega " (saldo disponible: $X.XX)" al concepto (ver
 * `emitirLineaSF` en cfdi-mapping.service.js), pero el mecanismo (2) sigue
 * armando el suyo sin ese sufijo (`conceptoSF` en cobros-sucursal-puente.
 * service.js) — mismo evento, conceptos ahora distintos, el dedup dejaba de
 * verlos como duplicados y aparecía DOS veces en vez de una. Se normaliza
 * quitando el sufijo antes de comparar, y entre dos líneas que solo difieren
 * en eso se conserva la que SÍ trae el sobrante (más informativa).
 */
const _SUFIJO_SOBRANTE_SF_RE = / \(saldo disponible: \$[\d,.]+\)$/;
function _deduplicarSFRedundante(movs) {
  const claveBase = (m) => {
    const conceptoBase = (m.concepto || '').replace(_SUFIJO_SOBRANTE_SF_RE, '');
    return `${conceptoBase}|${m.cuentaId}|${Number(m.debe).toFixed(2)}|${Number(m.haber).toFixed(2)}`;
  };
  const elegidoPorClave = new Map();
  for (const m of movs) {
    if (m.reglaNombre !== 'SF' && m.reglaNombre !== ETIQUETA_SALDO_FAVOR_OCULTO) continue;
    const key = claveBase(m);
    const actual = elegidoPorClave.get(key);
    if (!actual || (_SUFIJO_SOBRANTE_SF_RE.test(m.concepto || '') && !_SUFIJO_SOBRANTE_SF_RE.test(actual.concepto || ''))) {
      elegidoPorClave.set(key, m);
    }
  }
  const resultado = [];
  for (const m of movs) {
    if (m.reglaNombre !== 'SF' && m.reglaNombre !== ETIQUETA_SALDO_FAVOR_OCULTO) { resultado.push(m); continue; }
    if (elegidoPorClave.get(claveBase(m)) !== m) continue;
    resultado.push(m);
  }
  return resultado;
}

/**
 * Para cada Devolución (CFDI tipo E) del batch, consulta en lote
 * /desgloses-cobro/saldos-favor (vía `obtenerSaldosFavor`) usando el folioVenta
 * de la venta ORIGINAL que ajusta (su documento relacionado, excluyendo el
 * marcador de tipo) y devuelve `{ mapa, devsOcultos }`:
 *   - `mapa`: `DEV|folio` → { monto, ventaSerie, ventaFolio, oculto,
 *     centroProcesamiento } — para saber si ESA Devolución específica generó
 *     un saldo a favor real, y a qué VENTA se le atribuye (confirmado con el
 *     usuario 2026-08-04: DEV-055225 generó $136.22 registrados bajo la
 *     venta I0-260700186 — NO bajo el folio propio de la devolución).
 *   - `devsOcultos`: Set de `DEV|folio` cuyo saldo se generó Y se consumió
 *     POR COMPLETO el MISMO día en el MISMO almacén (una sola aplicación,
 *     sin sobrante) — confirmado con el usuario 2026-08-04: ese caso es un
 *     "lavado" interno del mismo almacén/día y no debe verse en el export
 *     (ni la línea de generación ni la de uso), aunque sí queden guardadas.
 *     Si se generó en OTRO almacén, se usó OTRO día, o el uso fue parcial
 *     (sobrante > 0, sea del mismo almacén o de otro), SÍ debe verse.
 *     `construirMovimientosPuente` (cobros-sucursal-puente.service.js) usa
 *     este set para marcar igual el lado de "uso".
 *
 * "MISMO almacén" (corregido 2026-08-05): se compara el `claveCentro` REAL
 * de `/desgloses-cobro/almacen` de ambos lados (dónde se cobró la venta que
 * generó el saldo vs. dónde se cobró la venta que lo usó), no la serie de
 * facturación — dos ventas de la MISMA sucursal facturadora (misma serie)
 * pueden haberse cobrado ambas en OTRA sucursal física (caso real:
 * MUNICIPIO DE SAN MIGUEL PERAS, generación I0-260700208 y uso I0-260700210,
 * ambas facturadas como PROMOTORIA/I0 pero cobradas físicamente en CEDIS —
 * comparar por serie sí las consideraba "mismo almacén" por coincidencia,
 * pero antes de este fix `centroProcesamiento` tampoco se resolvía bien, así
 * que el caso real a verificar es que ambas piezas ahora usen el mismo dato
 * (`claveCentro`) de forma consistente).
 *
 * `centroProcesamiento`: la Devolución puede haberse procesado físicamente
 * en una sucursal DISTINTA a la del CFDI (mismo patrón que un cobro cruzado
 * normal, confirmado con el usuario — caso real: DEV-055219, CFDI serie
 * I0/PROMOTORIA, pero el cobro se hizo en CEDIS). Se obtiene de
 * `/desgloses-cobro/almacen` consultado con la serie/folio de la VENTA que
 * se devuelve (NO el marcador "DEV"/"BON"/etc. de la propia devolución —
 * probado contra el ERP real 2026-08-05: ese marcador no es un folio real
 * del sistema de cajas, la consulta regresa vacía), emparejando por MONTO
 * contra `gen.monto` (ver `_claveCentroPorMonto` — una cuenta puede tener
 * varios cobros sin relación entre sí, ej. el pago original de la factura;
 * tomar "cualquiera con claveCentro" sin verificar el monto atribuye mal la
 * sucursal, caso real JONATAN/DEV-055225 confirmado con el usuario
 * 2026-08-05). `_inyectarSaldoFavorGenerado` decide con esto si debe encolar
 * el asiento para la sucursal real en vez de ponerlo en la del CFDI.
 */
// Dado un mapa `${serie}|${folio}` → cobros[] crudos de /desgloses-cobro/almacen
// y un monto a buscar, encuentra el cobro real (tipo reconocido, con
// claveCentro) cuyo monto coincide — una cuenta puede tener VARIOS cobros sin
// relación entre sí (el pago original de la factura, aplicaciones de saldo a
// favor de otras devoluciones, etc.), así que no basta con tomar "cualquiera
// con claveCentro": hay que emparejar por MONTO (confirmado con el usuario
// 2026-08-05 — caso real JONATAN/DEV-055225: el primer cobro con claveCentro
// de esa cuenta era una transferencia de $25,546.16 sin relación, ajena al
// saldo de $136.22, y encoló mal la generación a CEDIS cuando debía quedarse
// en PROMOTORIA).
// Forma de pago SAT dominante (por monto acumulado) de los cobros REALES de
// una venta — mismo criterio de filtrado que `_prefetchAjustesFacturaPropia`
// (solo SERIES_CON_AUTH, excluye Puntos/Saldo a favor del texto de la forma
// de pago), pero sin filtrar por día: aquí solo se usa para el caso "mismo
// folio" (ver `_prefetchSaldosFavorGenerados`), donde ya sabemos que
// generación y consumo son la MISMA venta, así que cualquier cobro real de
// esa cuenta es válido. Se usa UN solo valor dominante (no desglose) porque
// el usuario pidió restar directo del consolidado sin partir por forma de
// pago (confirmado 2026-08-13).
function _formaPagoDominante(cobros) {
  const acumuladoPorClave = new Map();
  for (const c of (cobros ?? [])) {
    if (!SERIES_CON_AUTH.includes((c.serieOrigen ?? '').toUpperCase())) continue;
    for (const fp of (c.formasPago ?? [])) {
      if (/puntos|saldo\s*a\s*favor/i.test(fp.nombre ?? '')) continue;
      const clave = (fp.claveSat ?? '').trim();
      if (!clave) continue;
      acumuladoPorClave.set(clave, (acumuladoPorClave.get(clave) ?? 0) + (Number(fp.monto) || 0));
    }
  }
  if (!acumuladoPorClave.size) return null;
  return [...acumuladoPorClave.entries()].sort((a, b) => b[1] - a[1])[0][0];
}

// 'APA' (2026-08-14, confirmado con el usuario — caso real LAZARO ROJAS
// RODRIGUEZ, ventas antiguas E0-260500658/659): cuando se USA un saldo a
// favor, el ERP registra en la cuenta que lo GENERÓ un cobro espejo
// serieOrigen='APA' con el mismo monto y la misma hora exacta que el cobro
// real del lado que lo usó, y sí trae `claveCentro` confiable. No es un pago
// real (no debe entrar al split de forma de pago ni a bank-autorizaciones),
// por eso NO se agrega a SERIES_CON_AUTH global — se acepta solo aquí, para
// resolver claveCentro del lado de generación de saldo a favor.
const SERIES_CLAVE_CENTRO_SF = [...SERIES_CON_AUTH, 'APA'];

function _claveCentroPorMonto(cobrosPorCuenta, serie, folio, monto, fechaExacta) {
  const cobros = cobrosPorCuenta.get(`${serie}|${folio}`) ?? [];
  const match = cobros.find(c => {
    if (!SERIES_CLAVE_CENTRO_SF.includes((c.serieOrigen ?? '').toUpperCase()) || !c.claveCentro) return false;
    // El cobro que generó/usó el saldo puede ser un pago MIXTO (ej. parte
    // efectivo + parte saldo a favor en un solo registro) — el monto TOTAL
    // del cobro no coincide con el monto del saldo en ese caso (confirmado
    // con el usuario 2026-08-05, caso real MUNICIPIO/I0-260700210: cobro de
    // $1,901.33 = $207.51 efectivo + $1,693.82 saldo a favor). Se acepta el
    // match si el TOTAL coincide (caso simple) O si el monto aparece exacto
    // dentro de alguna de sus formasPago (caso mixto).
    if (Math.abs(Math.abs(Number(c.monto) || 0) - Number(monto)) < 0.01) return true;
    if ((c.formasPago ?? []).some(fp =>
      /saldo\s*a\s*favor/i.test(fp.nombre ?? '')
      && Math.abs(Math.abs(Number(fp.monto) || 0) - Number(monto)) < 0.01,
    )) return true;
    // Varios saldos a favor DISTINTOS pueden aplicarse JUNTOS en un solo
    // cobro (caso real LAZARO ROJAS RODRIGUEZ, 2026-08-14: dos DEV de 252.82
    // y 402.17 se usaron en un solo pago combinado de 654.99 — ningún monto
    // individual coincide con esa formaPago sumada). En ese caso se acepta
    // el match por fecha EXACTA (mismo evento de aplicación, hasta el
    // microsegundo, confirmado idéntico entre `usos[].fecha` y `cobro.fecha`
    // en los datos reales del ERP).
    if (fechaExacta && c.fecha && new Date(c.fecha).getTime() === new Date(fechaExacta).getTime()
      && (c.formasPago ?? []).some(fp => /saldo\s*a\s*favor/i.test(fp.nombre ?? ''))) return true;
    return false;
  });
  return match?.claveCentro ?? null;
}

async function _prefetchSaldosFavorGenerados(cfdis, rfc, ccBySerieMap, opciones = {}) {
  const { centroPropioClave, fechaDesde, fechaHasta } = opciones;

  const generadosPorCuenta = []; // [{ cuenta, gen }]
  const cobrosPorVenta     = new Map();
  const cobrosPorVentaUso  = new Map();
  // Solo se popula en el camino fallback (sin centro+fecha), donde conocemos
  // los CFDIs del batch y podemos mapear venta → serie del CFDI de Devolución.
  const cfdiSeriePorVenta  = new Map();
  // `cuenta.anticipos[]` (confirmado 2026-09-08): /saldos-favor ahora trae,
  // por cada venta que aplicó un Anticipo, el UUID y folio REAL del Anticipo
  // (`anticipoUuid`/`anticipoReferencia`) — a diferencia de
  // `_resolverReferenciaOpaPorMonto` (Bancos, requiere depósito conciliado)
  // y `_prefetchCuentasPendientesAnticipo` (`/cuentas-pendientes`, purga el
  // registro al liquidarse), esta fuente da un match DIRECTO por UUID, sin
  // heurístico de monto/fecha, y no depende de que el CFDI del Anticipo haya
  // sincronizado en Mongo. Caso real que esto resuelve (2026-09-08): RAYMUNDO
  // CUELLAR MENDOZA, anticipo `176AFBF3-...` nunca sincronizado — antes caía
  // al fallback de serie-folio del Egreso, ahora resuelve "OPA-00175" real.
  const anticipoFolioPorUuidDesdeSaldosFavor = {};

  if (centroPropioClave && fechaDesde && fechaHasta) {
    // Camino principal: consulta directa por centro+fecha — fuente única para
    // saldos generados y cobros. Equivalente a lo que ya hace
    // `construirMovimientosPuente` para el lado de USO, pero para el lado de
    // GENERACIÓN. Encuentra todos los saldos del día en este centro sin
    // requerir conocer de antemano las ventas de cada Devolución — incluyendo
    // las que no tienen referencia de venta en `documentosRelacionados`.
    const [cuentasSF, cuentasAlm] = await Promise.all([
      obtenerSaldosFavorPorCentro({
        rfc, centro: centroPropioClave,
        fechaDesde: fechaDesde.toISOString(), fechaHasta: fechaHasta.toISOString(),
      }),
      obtenerDesglosesCobroAlmacenPorCentro({
        rfc, centro: centroPropioClave,
        fechaDesde: fechaDesde.toISOString(), fechaHasta: fechaHasta.toISOString(),
      }),
    ]);
    for (const cuenta of cuentasSF) {
      for (const gen of (cuenta.saldosFavorGenerados ?? [])) {
        generadosPorCuenta.push({ cuenta, gen });
      }
      for (const apl of (cuenta.anticipos ?? [])) {
        if (apl?.anticipoUuid && apl?.anticipoReferencia) {
          anticipoFolioPorUuidDesdeSaldosFavor[apl.anticipoUuid.toUpperCase()] = apl.anticipoReferencia;
        }
      }
    }
    for (const cuenta of cuentasAlm) {
      const k = `${cuenta.serieVenta}|${cuenta.folioVenta}`;
      const cobros = cuenta.cobros ?? [];
      if (!cobros.length) continue;
      cobrosPorVenta.set(k, [...(cobrosPorVenta.get(k) ?? []), ...cobros]);
      cobrosPorVentaUso.set(k, [...(cobrosPorVentaUso.get(k) ?? []), ...cobros]);
    }
  } else {
    // Camino fallback: sin centro+fecha conocidos (ej. generación de periodo
    // completo sin filtro de sucursal). Usa las Devoluciones del batch y sus
    // ventas relacionadas para consultar el ERP por serie/folio.
    const devolucionesConVenta = cfdis
      .map(cfdi => {
        if (cfdi.tipoDeComprobante !== 'E') return null;
        const marcador = (cfdi.documentosRelacionados ?? [])
          .find(d => TIPO_MARCADORES_DEV.includes((d.Serie ?? '').toUpperCase()) && d.Folio);
        const venta = _extraerDocumentosRelacionados(cfdi)[0];
        return (marcador && venta) ? { marcador, venta, cfdiSerie: cfdi.serie ?? null } : null;
      })
      .filter(Boolean);
    if (!devolucionesConVenta.length) return { mapa: new Map(), devsOcultos: new Set(), ajustesEfectivoRetiroSF: [], anticiposConvertidos: [], anticipoFolioPorUuidDesdeSaldosFavor: {} };
    devolucionesConVenta.forEach(d => cfdiSeriePorVenta.set(`${d.venta.serie}|${d.venta.folio}`, d.cfdiSerie));

    const LOTE = 150;
    for (let i = 0; i < devolucionesConVenta.length; i += LOTE) {
      const lote = devolucionesConVenta.slice(i, i + LOTE);
      const resultado = await obtenerSaldosFavor({
        rfc,
        series: lote.map(d => d.venta.serie),
        folios: lote.map(d => d.venta.folio),
      });
      for (const cuenta of resultado) {
        for (const gen of (cuenta.saldosFavorGenerados ?? [])) {
          generadosPorCuenta.push({ cuenta, gen });
        }
        for (const apl of (cuenta.anticipos ?? [])) {
          if (apl?.anticipoUuid && apl?.anticipoReferencia) {
            anticipoFolioPorUuidDesdeSaldosFavor[apl.anticipoUuid.toUpperCase()] = apl.anticipoReferencia;
          }
        }
      }
    }
    if (!generadosPorCuenta.length) return { mapa: new Map(), devsOcultos: new Set(), ajustesEfectivoRetiroSF: [], anticiposConvertidos: [], anticipoFolioPorUuidDesdeSaldosFavor };

    const paresGeneracion = [...new Map(
      generadosPorCuenta.map(({ cuenta }) => [`${cuenta.serieVenta}|${cuenta.folioVenta}`, { serie: cuenta.serieVenta, folio: cuenta.folioVenta }]),
    ).values()];
    for (let i = 0; i < paresGeneracion.length; i += LOTE) {
      const lote = paresGeneracion.slice(i, i + LOTE);
      const resultadoAlmacen = await obtenerDesglosesCobroAlmacen({ rfc, series: lote.map(p => p.serie), folios: lote.map(p => p.folio) });
      for (const cuenta of resultadoAlmacen) cobrosPorVenta.set(`${cuenta.serieVenta}|${cuenta.folioVenta}`, cuenta.cobros ?? []);
    }

    const paresUso = [...new Map(
      generadosPorCuenta
        .map(({ gen }) => (gen.usos ?? []).length === 1 ? gen.usos[0] : null)
        .filter(Boolean)
        .map(u => [`${u.serieVenta}|${u.folioVenta}`, { serie: u.serieVenta, folio: u.folioVenta }]),
    ).values()];
    for (let i = 0; i < paresUso.length; i += LOTE) {
      const lote = paresUso.slice(i, i + LOTE);
      const resultadoAlmacen = await obtenerDesglosesCobroAlmacen({ rfc, series: lote.map(p => p.serie), folios: lote.map(p => p.folio) });
      for (const cuenta of resultadoAlmacen) cobrosPorVentaUso.set(`${cuenta.serieVenta}|${cuenta.folioVenta}`, cuenta.cobros ?? []);
    }
  }

  if (!generadosPorCuenta.length) return { mapa: new Map(), devsOcultos: new Set(), ajustesEfectivoRetiroSF: [], anticiposConvertidos: [], anticipoFolioPorUuidDesdeSaldosFavor };

  // Descarta generaciones de SF cuyo documento origen (BON/DEV/CAC/BCT) está
  // CANCELADO en el SAT sin sustituto — confirmado con el usuario 2026-09-08,
  // caso real BON-314125 ($56.46, CONSTRUCASA): `/saldos-favor` lo sigue
  // reportando como generado a pesar de que el CFDI (`DD129D7A-...`) tiene
  // `satStatus:'Cancelado'` y no existe ningún CFDI que lo sustituya (SAT no
  // lo retira del reporte del ERP con la cancelación). Un documento cancelado
  // sin sustituto nunca tuvo efecto fiscal real, así que el saldo a favor que
  // "generó" tampoco debería existir. Se busca por el marcador (Serie/Folio
  // dentro de `documentosRelacionados`, no el serie/folio propio del CFDI —
  // mismo criterio que usa el resto de este archivo para localizar NCs), y
  // solo se descarta si se encuentra el CFDI Y ninguna copia (SAT/ERP) está
  // Vigente — si no se encuentra nada, se deja pasar (no penalizar por falta
  // de sincronización, mismo criterio que el resto de los guards de este
  // archivo).
  const marcadoresGen = [...new Map(
    generadosPorCuenta
      .filter(({ gen }) => gen.serieOrigen && gen.folioOrigen)
      .map(({ gen }) => {
        const serie = gen.serieOrigen.toUpperCase();
        return [`${serie}|${gen.folioOrigen}`, { serie, folio: gen.folioOrigen }];
      }),
  ).values()];
  const cfdisOrigenCancelados = new Set();
  // Marcadores (DEV/CAC/…) que SÍ tienen su nota de crédito vigente en BD —
  // ver excepción `ventaYCancelacionMismoDia` más abajo (2026-09-25).
  const marcadoresConNcVigente = new Set();
  if (marcadoresGen.length) {
    const cfdisOrigen = await CFDI.find({
      $or: marcadoresGen.map(({ serie, folio }) => ({ documentosRelacionados: { $elemMatch: { Serie: serie, Folio: folio } } })),
    }).select('documentosRelacionados satStatus').lean();
    const vigentePorMarcador = new Map(); // clave -> boolean (true si al menos una copia esta Vigente)
    for (const c of cfdisOrigen) {
      for (const d of (c.documentosRelacionados ?? [])) {
        const clave = `${(d.Serie ?? '').toUpperCase()}|${d.Folio}`;
        if (!marcadoresGen.some(m => `${m.serie}|${m.folio}` === clave)) continue;
        vigentePorMarcador.set(clave, (vigentePorMarcador.get(clave) ?? false) || c.satStatus === 'Vigente');
        if (c.satStatus === 'Vigente') marcadoresConNcVigente.add(clave);
      }
    }
    for (const { serie, folio } of marcadoresGen) {
      const clave = `${serie}|${folio}`;
      if (vigentePorMarcador.has(clave) && !vigentePorMarcador.get(clave)) cfdisOrigenCancelados.add(clave);
    }
  }
  const generadosFiltrados = cfdisOrigenCancelados.size
    ? generadosPorCuenta.filter(({ gen }) => !cfdisOrigenCancelados.has(`${(gen.serieOrigen ?? '').toUpperCase()}|${gen.folioOrigen}`))
    : generadosPorCuenta;

  // Armar `mapa`/`devsOcultos` ya con los dos lados resueltos.
  const mapa = new Map();
  const devsOcultos = new Set();
  // Conversión SF→Anticipo reportada NATIVAMENTE por /saldos-favor (campo
  // `gen.anticipo`, confirmado 2026-09-08) — a diferencia del guard viejo
  // (`_esConversionAAnticipoPorMonto`/`_prefetchCuentasPendientesAnticipo`),
  // esta señal sale del mismo endpoint que ya es la única fuente de verdad
  // para SF (regla confirmada 2026-09-04), así que no depende de que
  // `/cuentas-pendientes` siga listando el Anticipo como pendiente (ese
  // endpoint purga el registro en cuanto se liquida, ver docstring de
  // `_esConversionAAnticipoPorMonto`). Se usa en 2 lugares: (1) como guard
  // primario en `_inyectarSaldoFavorGenerado` (vía `anticipoReferencia` en
  // `mapa`), y (2) para recuperar el folio OPA real cuando ese Anticipo se
  // consuma después (`_resolverReferenciaOpaDesdeSaldosFavor`).
  const anticiposConvertidos = []; // [{ monto, fecha, anticipoReferencia }]
  // Retiros en EFECTIVO del saldo a favor (serieOrigen='ABO' dentro de
  // `usos`, confirmado con el usuario 2026-08-19: un "ABO" no es otra venta
  // que consume el saldo, es al cliente sacando su saldo en efectivo de
  // caja) — dinero real que salió, así que se resta del consolidado de
  // Efectivo (mismo patrón que `_ajusteConsolidadoSF`/"SF-MISMO-FOLIO":
  // Cargo NEGATIVO, sin fila propia), SIEMPRE — sin importar si el saldo
  // generado terminó en $0 ese día o le quedó un remanente pendiente.
  const ajustesEfectivoRetiroSF = [];
  for (const { cuenta, gen } of generadosFiltrados) {
    const key = `${gen.serieOrigen}|${gen.folioOrigen}`;
    if (gen.anticipo?.anticipoReferencia) {
      anticiposConvertidos.push({
        monto: Number(gen.anticipo.monto ?? gen.monto) || 0,
        fecha: gen.anticipo.fecha ?? gen.fecha ?? null,
        anticipoReferencia: gen.anticipo.anticipoReferencia,
      });
    }
    const usos     = gen.usos ?? [];
    const usoUnico = usos.length === 1 ? usos[0] : null;
    // _diaMx: hora México (UTC-6) — sin esto, eventos después de las 6pm local
    // cruzan al "día siguiente" en UTC y la comparación diaGen===diaUso falla.
    const diaGen = _diaMx(gen.fecha);
    const diaUso = _diaMx(usoUnico?.fecha ?? null);
    const usoCompleto = usoUnico && Math.abs(Number(usoUnico.montoSobrante) || 0) < 0.01;
    // Para ocultar basta sobrante < $50 (ver `SOBRANTE_MAX_SF_OCULTO`); el
    // sobrante se emite aparte a "Otros Ingresos" (`_inyectarSaldoFavorGenerado`).
    // `usoCompleto` (exacto) se sigue usando para `mismoFolio`.
    const usoOcultable = usoUnico && (Number(usoUnico.montoSobrante) || 0) > -0.01
      && (Number(usoUnico.montoSobrante) || 0) < SOBRANTE_MAX_SF_OCULTO;

    // Multi-uso el mismo día (2026-08-19, caso real CAC-077160: $97.36
    // aplicados a otra venta + $195.54 retirados en efectivo vía ABO, ambos
    // el mismo día de la generación): a diferencia del caso de un solo uso
    // (arriba), aquí se suman TODOS los usos del día y se compara contra lo
    // generado — si cierra en $0, se oculta igual que el caso normal; si NO
    // cierra, el remanente (`saldoRestanteSF`) se muestra como línea visible
    // de SF en vez de todo-o-nada. El retiro en efectivo se resta del
    // consolidado SIEMPRE, sin importar si cierra en $0 o no.
    const usosMismoDia = diaGen ? usos.filter(u => _diaMx(u.fecha) === diaGen) : [];
    const sumaUsosMismoDia = usosMismoDia.reduce((s, u) => s + (Math.abs(Number(u.montoUsado)) || 0), 0);
    const saldoRestanteSF = Math.round(((Number(gen.monto) || 0) - sumaUsosMismoDia) * 100) / 100;
    // Solo los usos tipo ABO (retiro en efectivo) se restan aquí del Abono de
    // generación — ver `montoAEmitir` abajo. Un uso normal (venta que pagó con
    // este saldo en OTRO ticket) ya se debita por separado en
    // `saldoFavorUsado` (ver `_prefetchAjustesFacturaPropia`, corrección
    // 2026-08-19 ticket C0-260800403/431) — restarlo TAMBIÉN aquí sería una
    // doble resta (el caso que este comentario original advertía, pero que
    // solo aplicaba de verdad al retiro ABO, no a cualquier uso).
    // EXCEPCIÓN (2026-09-17, caso real Hidalgo B0-260900062): cuando la
    // VENTA que generó este saldo (la que se canceló) fue creada el MISMO
    // día que la cancelación/generación (`diaGen`), el ciclo completo
    // venta→cobro→cancelación→retiro cae ENTERO dentro de este mismo lote
    // — la venta original ya queda excluida de "Depósitos consolidados"
    // (se va al bucket de Devolución/Cancelación, que neta en $0 por su
    // cuenta) y restar TAMBIÉN el retiro deja un -$337.99 "huérfano" sin
    // nada que lo compense, aunque el efecto real de caja de todo el ciclo
    // fue $0 (confirmado contra el ledger real del ERP: venta+cobro netos
    // $0, cancelación+retiro netos $0). La regla "SIEMPRE restar" (arriba)
    // sigue aplicando sin cambios cuando la venta es de un día ANTERIOR al
    // de esta póliza — ahí la venta nunca apareció en el Efectivo de hoy,
    // así que restar el retiro de hoy sigue siendo correcto.
    const diaVentaOriginal = _diaMx(cuenta.fechaCreacion ?? null);
    const ventaYCancelacionMismoDia = !!(diaVentaOriginal && diaGen && diaVentaOriginal === diaGen);

    let sumaABOMismoDia = 0;
    for (const u of usosMismoDia) {
      if ((u.serieOrigen ?? u.serieVenta ?? '').toUpperCase() !== 'ABO') continue;
      const montoRetiro = Math.abs(Number(u.montoUsado)) || 0;
      if (montoRetiro <= 0) continue;
      sumaABOMismoDia += montoRetiro;
      // Excepción NO aplica (sí se resta) cuando el ticket YA está facturado
      // y la cancelación NO tiene nota de crédito (2026-09-25, confirmado con
      // el usuario, caso real CONSTRUCASA 24-sep, 5 RETD por $456.16, ej.
      // C0-260904868/CAC-079425): cancelado en parte ANTES de facturar, la
      // Factura Global C0-260901486 cobra el ticket COMPLETO en Efectivo y
      // nada compensa el retiro. Ticket sin factura (caso Hidalgo
      // B0-260900062: su cobro nunca entra al consolidado; o "Cobro sin
      // factura", que ya resta la regla RETD del export) o cancelación con
      // NC (la NC ya abona Caja): se salta como antes.
      // Además el cobro del ticket debe ser en la caja PROPIA: cobrado en otra
      // (ej. F0-260902381 cobrado en caja B0) ese efectivo nunca entra al
      // consolidado de esta sucursal (sale como cobro de otra sucursal).
      const ticketFacturado = !!(cuenta.serieFactura && cuenta.folioFactura);
      const cancelacionConNc = marcadoresConNcVigente.has(`${(gen.serieOrigen ?? '').toUpperCase()}|${gen.folioOrigen}`);
      const cobradoEnCajaPropia = !!centroPropioClave && (cobrosPorVenta.get(`${cuenta.serieVenta}|${cuenta.folioVenta}`) ?? [])
        .some(cb => cb.claveCentro === centroPropioClave && Number(cb.monto) < 0);
      if (ventaYCancelacionMismoDia && (!ticketFacturado || cancelacionConNc || !cobradoEnCajaPropia)) continue;
      ajustesEfectivoRetiroSF.push({
        monto: montoRetiro,
        centro: centroPropioClave ?? null,
        fecha: u.fecha ?? gen.fecha ?? null,
        ventaSerie: cuenta.serieVenta ?? null,
        ventaFolio: cuenta.folioVenta ?? null,
      });
    }
    const saldoRestanteSoloABO = Math.round(((Number(gen.monto) || 0) - sumaABOMismoDia) * 100) / 100;

    // En el camino principal (centro+fecha), `obtenerSaldosFavorPorCentro`
    // garantiza que TODOS los saldosFavorGenerados pertenecen al centro
    // consultado — la venta GEN puede ser de un día anterior y sus cobros no
    // estarán en `cobrosPorVenta` (que solo cubre el día del batch), así que
    // usar `_claveCentroPorMonto` devolvería null y rompería la detección de
    // `oculto`. En el camino fallback (por lote) sí usamos los cobros porque
    // no tenemos certeza del centro.
    const claveCentroGen = centroPropioClave
      ?? _claveCentroPorMonto(cobrosPorVenta, cuenta.serieVenta, cuenta.folioVenta, gen.monto);
    // En el camino principal, `cobrosPorVentaUso` se llena desde
    // `obtenerDesglosesCobroAlmacenPorCentro` — si la venta USO aparece en ese
    // mapa, ya sabemos que pertenece a `centroPropioClave`, aunque los cobros
    // individuales no tengan `serieOrigen` en SERIES_CLAVE_CENTRO_SF (que es el
    // requisito interno de `_claveCentroPorMonto` para extraer `claveCentro`).
    // Se usa `centroPropioClave` como fallback en lugar de dejar null y romper
    // la detección de SF-OCULTO (confirmado con el usuario 2026-08-17).
    const claveCentroUso = usoUnico
      ? (_claveCentroPorMonto(cobrosPorVentaUso, usoUnico.serieVenta, usoUnico.folioVenta, usoUnico.montoUsado, usoUnico.fecha)
         ?? (centroPropioClave && cobrosPorVentaUso.has(`${usoUnico.serieVenta}|${usoUnico.folioVenta}`) ? centroPropioClave : null))
      : null;
    const centro = (claveCentroGen && ccBySerieMap) ? (ccBySerieMap[claveCentroGen] ?? null) : null;

    // `cfdiSeriePorVenta` solo tiene datos en el camino fallback — en el
    // camino por centro+fecha cc=null → esCruzado=false (el cruce real ya lo
    // detecta `_inyectarSaldoFavorGenerado` vía `centroProcesamiento`).
    const cfdiSerie = cfdiSeriePorVenta.get(`${cuenta.serieVenta}|${cuenta.folioVenta}`);
    const cc        = (cfdiSerie && ccBySerieMap) ? (ccBySerieMap[cfdiSerie] ?? null) : null;
    const esCruzado = !!(centro && cc && String(centro.id) !== String(cc.id));

    // Multi-uso resuelto el mismo día (ver `saldoRestanteSF` arriba): oculta
    // igual que el caso de un solo uso cuando la SUMA de todos los usos de
    // ese día cierra el saldo en $0 — no se exige coincidencia de almacén
    // por uso individual (a diferencia del caso de un solo uso) porque un
    // retiro en efectivo (ABO) no necesariamente ocurre en el mismo almacén
    // que la generación, y eso no lo hace menos "resuelto el mismo día".
    const ocultoMultiUso = usosMismoDia.length > 1 && saldoRestanteSF > -0.01 && saldoRestanteSF < SOBRANTE_MAX_SF_OCULTO;
    // Mismo almacén por VENTA (2026-09-25, confirmado con el usuario, caso
    // real DEV-057798 UBALDO HERNANDEZ ALONSO $698.09, Promotoría 24-sep):
    // la venta que generó el saldo y la que lo usó son AMBAS de esta sucursal,
    // aunque el cobro que lo consumió se hiciera en la caja de OTRA
    // (`claveCentroUso` = esa caja, por eso la comparación de abajo fallaba).
    // Solo camino por centro. El cobro original de la venta generadora sale
    // entonces como "cobro de otra sucursal" (ver `_detectarPendientesPorFacturar`,
    // cobros-sucursal-puente.service.js) — mismo criterio en ambos lados.
    const usoMismaSucursalPorVenta = !!(centroPropioClave && usoUnico
      && usoUnico.serieVenta === centroPropioClave && cuenta.serieVenta === centroPropioClave);
    // Uso parcial el mismo día con sobrante >= $50 (2026-09-29, confirmado con
    // el usuario: "tengo un saldo a favor de 100 y ocupo 80, me sobran 20"):
    // la póliza muestra SOLO el sobrante (Abono SF visible por $20, ver
    // `_inyectarSaldoFavorGenerado`), y la generación y los usos del día van a
    // "Movimientos de Saldos a Favor" (SF-OCULTO). Solo camino por centro y
    // solo si TODOS los usos del día son de esta sucursal (o retiros ABO):
    // un uso en otra sucursal sale visible en SU póliza y ocultarlo aquí
    // dejaría ese Cargo sin su Abono. También con sobrante < $50 si ese
    // sobrante se usó OTRO día: sigue siendo saldo del cliente (SF visible),
    // no va a "Otros Ingresos" — ver `sobranteSFVisible`.
    const hayUsosOtroDia = usos.length > usosMismoDia.length;
    const ocultoParcialMismoDia = !!(centroPropioClave && !esCruzado && usosMismoDia.length > 0
      && (saldoRestanteSF >= SOBRANTE_MAX_SF_OCULTO || (hayUsosOtroDia && saldoRestanteSF >= 0.01))
      && usosMismoDia.every(u => (u.serieOrigen ?? u.serieVenta ?? '').toUpperCase() === 'ABO'
        || u.serieVenta === centroPropioClave
        || _claveCentroPorMonto(cobrosPorVentaUso, u.serieVenta, u.folioVenta, u.montoUsado, u.fecha) === claveCentroGen));
    const oculto = ocultoMultiUso || ocultoParcialMismoDia || (!esCruzado && !!(usoUnico && usoOcultable && diaGen && diaGen === diaUso
      && claveCentroGen && ((claveCentroUso && claveCentroGen === claveCentroUso) || usoMismaSucursalPorVenta)));
    if (oculto) devsOcultos.add(key);

    // Caso "mismo folio" (confirmado con el usuario 2026-08-13): la MISMA
    // venta generó Y consumió el saldo a favor (uso completo, sin sobrante).
    // Guard: solo si ambas ventas tienen serie+folio no nulos, para evitar
    // que dos saldos sin venta asociada se igualen falsamente por `null===null`.
    // Además requiere MISMO DÍA (`diaGen === diaUso`, igual que `oculto` arriba)
    // -- bug real 2026-09-03, caso Hidalgo, venta B0-260705994: el saldo se
    // generó el 11-ago y no se consumió hasta el 1-sep (3 semanas y un periodo
    // después, confirmado con la "Cuenta saldada" real del ERP: RET 260806905
    // 11-ago -$22,239.13, RET 260900377 1-sep +$22,239.13) -- sin este guard,
    // `mismoFolio` daba true solo por compartir serie+folio, tratándolo como
    // "salida de caja que ya volvió a entrar" el mismo día y restándolo
    // directo de Caja/Bancos en AGOSTO, cuando en realidad a cierre de agosto
    // seguía siendo un pasivo real sin usar (el reporte real de Movimientos en
    // Caja del 11-ago no tiene NINGÚN movimiento de este monto, confirmando
    // que nunca fue una salida/entrada de efectivo real ese día).
    const mismoFolio = !!(usoUnico && usoCompleto
      && cuenta.serieVenta && cuenta.folioVenta
      && String(cuenta.serieVenta) === String(usoUnico.serieVenta)
      && String(cuenta.folioVenta) === String(usoUnico.folioVenta)
      && diaGen && diaUso && diaGen === diaUso);

    // Monto a EMITIR como Abono de Saldo a Favor:
    // - Si el día cierra en $0 (oculto, ver arriba) se usa `saldoRestanteSF`
    //   (resta TODOS los usos) — da ~0, sin cambios respecto al caso ya
    //   confirmado (CAC-077160: venta + ABO cierran juntos el saldo).
    // - Si NO cierra (remanente visible), solo se resta el retiro ABO
    //   (`saldoRestanteSoloABO`) — un retiro en efectivo no tiene otra fila
    //   que lo compense, así que se descuenta aquí. Un uso normal (venta en
    //   otro ticket) SÍ tiene su propia fila (débito vía `saldoFavorUsado`),
    //   así que el Abono de generación se emite en BRUTO respecto a ese uso
    //   — restarlo aquí también sería la doble resta que el comentario
    //   original de este archivo advertía (2026-08-19, caso real
    //   C0-260800403 $89.15 generado / C0-260800431 $85.36 usado: se
    //   emitía solo el sobrante de $3.79 en vez del generado completo,
    //   dejando el Abono de $85.36 sin su Cargo compensatorio).
    // - Si no hubo NINGÚN uso el mismo día, se emite el monto generado
    //   completo (comportamiento anterior, sin cambios).
    const montoAEmitir = oculto
      ? Math.max(saldoRestanteSF, 0)
      : (usosMismoDia.length > 0 ? Math.max(saldoRestanteSoloABO, 0) : (Number(gen.monto) || 0));

    const prev = mapa.get(key);
    mapa.set(key, {
      monto:      (prev?.monto ?? 0) + montoAEmitir,
      // Monto BRUTO generado (sin restar usos) — la generación oculta sin CFDI
      // se muestra completa en "Movimientos de Saldos a Favor" (2026-09-24).
      montoGenerado: (prev?.montoGenerado ?? 0) + (Number(gen.monto) || 0),
      // Total usado según Kore (cualquier día/almacén) — solo lo leen los
      // SF GEN-huérfanos para el caso "sin usar y < $50" → Otros Ingresos.
      montoUsadoKore: (prev?.montoUsadoKore ?? 0)
        + (gen.usos ?? []).reduce((s, u) => s + (Math.abs(Number(u.montoUsado)) || 0), 0),
      ventaSerie: cuenta.serieVenta,
      ventaFolio: cuenta.folioVenta,
      oculto,
      // Sobrante del día que se queda como SF visible (no "Otros Ingresos"),
      // ver `ocultoParcialMismoDia`.
      sobranteSFVisible: ocultoParcialMismoDia || prev?.sobranteSFVisible || false,
      mismoFolio: mismoFolio || prev?.mismoFolio || false,
      formaPagoReal: mismoFolio
        ? (_formaPagoDominante(cobrosPorVenta.get(`${cuenta.serieVenta}|${cuenta.folioVenta}`)) ?? prev?.formaPagoReal ?? null)
        : (prev?.formaPagoReal ?? null),
      centroProcesamiento: centro ?? prev?.centroProcesamiento ?? null,
      anticipoReferencia: gen.anticipo?.anticipoReferencia ?? prev?.anticipoReferencia ?? null,
    });
  }

  return { mapa, devsOcultos, ajustesEfectivoRetiroSF, anticiposConvertidos, anticipoFolioPorUuidDesdeSaldosFavor };
}

/**
 * Para cada CFDI tipo I del batch, consulta en lote /desgloses-cobro/almacen
 * (vía `obtenerDesglosesCobroAlmacen`) usando la serie/folio PROPIA de la
 * factura (es su propia venta en cajas — a diferencia de una Devolución, que
 * usa la venta que ajusta) y devuelve `serie|folio → formasPago[]` real —
 * consumido por `cfdiToMovimientos` (`context.desglosePagoReal`) para partir
 * el Cargo por forma de pago real en vez del `formaPago` que declara el CFDI
 * (confirmado con el usuario 2026-08-06: ese dato casi siempre viene
 * mal/genérico).
 *
 * Alcance de esta primera versión (confirmado con el usuario): SOLO tipo I.
 * Egresos (E) y Pagos (P) quedan fuera por ahora — la venta a consultar en
 * cajas para esos tipos no es la serie/folio propia del CFDI (para E sería
 * la venta original que ajusta; para P, la factura que el complemento está
 * pagando), y merece diseñarse aparte con más cuidado.
 *
 * Solo se consultan las facturas cuya regla YA seleccionó una cuenta de
 * Caja/Bancos "por identificar" (`rule.cuentaCargo`) — cualquier otra regla
 * no depende de `formaPago` para elegir cuenta, así que no hay nada que
 * corregir y se evita tráfico innecesario al ERP.
 */
// Corrección 2026-08-06 (mismo día, tras revisar datos reales con el
// usuario): esta función devolvía TODAS las `formasPago` de los `cobros[]`
// con serieOrigen en SERIES_CON_AUTH (ABO/CBT/CPF/CFC) mezcladas en un solo
// arreglo — pero 'CBT' (Club Tuberos/Puntos) es un evento DISTINTO al pago
// original de la venta (que llega por ABO/CPF/CFC), y frecuentemente es el
// ÚNICO cobro que trae esta consulta para una venta dada (caso real
// verificado con el usuario: factura de $1,023.63 con SOLO un cobro CBT de
// $87.79 de Puntos — el pago real, el resto, no aparece aquí). El split
// proporcional de `cfdiToMovimientos` asumía que la suma de `formasPago`
// encontradas era el 100% de la factura, así que atribuía la factura
// COMPLETA a Puntos cuando solo era una fracción. Ahora los cobros CBT se
// separan aparte (`puntosUsado`, ver `montoPuntosUsado` en
// cfdi-mapping.service.js) y NUNCA entran al `desglosePagoReal` que alimenta
// el split de Efectivo/Tarjeta.
// Día calendario en México (UTC-6, sin DST desde 2022) de una fecha/hora ISO
// cualquiera. Usado para verificar que un cobro real (fecha/hora exacta del
// evento en cajas) ocurrió el MISMO día que el CFDI que se está procesando —
// sin esto, un cobro de una cuenta/ticket abierta días antes (factura emitida
// después, patrón común de facturación diferida/Global) se atribuye por error
// al día de la factura en vez del día real en que ocurrió (confirmado con el
// usuario 2026-08-06: Puntos de $87.79/$331.56/$108.16 que mi código sumó al
// consolidado del 10/07 en realidad ocurrieron el 04 y 06/07 — la factura de
// esa venta no se emitió hasta el 10/07, días después del ticket real).
function _diaMx(fechaIso) {
  if (!fechaIso) return null;
  return new Date(new Date(fechaIso).getTime() - 6 * 3600 * 1000).toISOString().slice(0, 10);
}

// Día calendario de un CFDI a partir de SU PROPIO campo `fecha` — a
// diferencia de `_diaMx` (pensada para timestamps REALES de eventos en UTC,
// ej. un cobro del ERP), el `fecha` de un CFDI ya viene en hora LOCAL de
// México aunque Mongo lo guarde con sufijo "Z" — restarle 6h de más (como
// hace `_diaMx`) rueda al día ANTERIOR cuando la factura se timbra entre
// 00:00 y 05:59 (bug real confirmado 2026-09-18, Factura Global
// H0-260900441, `fecha`="2026-09-17T00:00:00.000Z" resolvía a "2026-09-16"
// en vez de "2026-09-17" — el SF usado real de esa factura, con hora real
// de uso sí correcta vía `_diaMx`, nunca coincidía con el día de la factura
// y se descartaba en silencio). Usar SIEMPRE esta función (no `_diaMx`) para
// el `fecha` propio de un CFDI; `_diaMx` sigue siendo correcta para
// timestamps de eventos reales (cobros, usos de SF, etc.).
function _diaCfdi(fechaIso) {
  if (!fechaIso) return null;
  return new Date(fechaIso).toISOString().slice(0, 10);
}

// Diferencia en días calendario (México) entre una fecha/hora ISO (ej. un
// cobro) y un día ya resuelto en formato 'YYYY-MM-DD' (ej. `_diaMx` de un
// CFDI) — usada para la tolerancia de ±1 día de facturación diferida (ver
// `TOLERANCIA_DIAS_FACTURACION_DIFERIDA` más abajo). null si falta cualquiera.
function _diferenciaDiasMx(fechaIso, diaYaResuelto) {
  const diaCobro = _diaMx(fechaIso);
  if (!diaCobro || !diaYaResuelto) return null;
  const msCobro = new Date(`${diaCobro}T00:00:00Z`).getTime();
  const msObjetivo = new Date(`${diaYaResuelto}T00:00:00Z`).getTime();
  return Math.round(Math.abs(msCobro - msObjetivo) / (24 * 3600 * 1000));
}

// Tolerancia entre el cobro real y la fecha de la factura — ELIMINADA
// (2026-08-25, confirmado con el usuario, caso real B0-260801321/ticket
// 260802904: Transferencia $6,262.49 cobrada el 11-ago, factura timbrada
// hasta el 12-ago — el usuario confirmó que debe caer en el día REAL del
// cobro, el 11, sin importar que la diferencia sea de solo 1 día). Antes
// (2026-08-14) se toleraba ±1 día completo, dejando el asiento en el día de
// la factura para ese caso — esa decisión quedó revertida explícitamente hoy:
// CUALQUIER diferencia (1 día o más) manda el dinero al día real del cobro
// vía `_cobrosSinFacturaPorCentro`, y el día de la factura oculta su propio
// Cargo (`sinCobrosEnSucursal`/`yaContabilizadoOtroDia`, ver
// `_prefetchAjustesFacturaPropia`) para no duplicar. En 0 el comportamiento
// es "mismo día calendario exacto o se considera facturación diferida" — los
// cobros de facturas viejas (varios días/semanas antes, cobranza de crédito)
// siguen excluidos de este mecanismo, esos los maneja Cobranza.
const TOLERANCIA_DIAS_FACTURACION_DIFERIDA = 0;

// Cobro de una venta que se factura DESPUÉS (2026-11-11, pedido del usuario,
// caso real EUGENIO CORTES JIMENEZ A0-261004610: cobrada el 7-nov, entró a la
// Factura Global A0-261103732 del 10-nov): desde los cobros del 1-nov el
// dinero se contabiliza el día en que se timbra su factura, no el día del
// cobro. El día del cobro sale solo en la hoja informativa "Cobros pendientes
// de facturar" (`ETIQUETA_COBRO_PENDIENTE_FACTURA`); el día de la factura su
// Cargo ya no se oculta (`yaContabilizadoOtroDia`). Cobros anteriores al
// corte siguen como antes (día del cobro), para no duplicar los que ya están
// en pólizas de septiembre/octubre. Un cobro cuya factura se timbró ANTES
// tampoco cambia (no hay "día de factura" después).
const FECHA_CORTE_COBRO_EN_DIA_FACTURA = '2026-11-01';
const ETIQUETA_COBRO_PENDIENTE_FACTURA = 'COBRO-PENDIENTE-FACTURA';
const _cobroVaAlDiaDeFactura = (diaCobro, diaFactura) =>
  !!diaCobro && diaCobro >= FECHA_CORTE_COBRO_EN_DIA_FACTURA && !(diaFactura && diaFactura < diaCobro);

/**
 * Factura que Kore no liga a la cuenta (2026-12-24, caso real
 * CEDIS 19-dic, A0-261212260…269: 6 de 7 remisiones llegan
 * sin `serieFactura`/`folioFactura`): el cobro se buscaba con el folio de la
 * REMISIÓN, que nunca es el de la factura, y la venta salía "Venta Sin Cobro".
 * El CFDI declara su remisión en `documentosRelacionados`; se liga solo si UNA
 * factura la declara y lo cobrado no pasa de su total (ese campo a veces trae
 * referencias sin relación). Mismo criterio que la Ficha de efectivo
 * (`_ligarPorDocumentosRelacionados`). `facturas`: CFDIs tipo I.
 * Devuelve una función que liga (en sitio) las cuentas que recibe.
 */
function _ligadorPorDocumentosRelacionados(facturas) {
  const porTicket = new Map(); // ticket -> Map(claveFactura -> cfdi)
  const propias = new Map();   // claveFactura -> Set(tickets que declara)
  for (const f of facturas) {
    const clave = `${f.serie}|${f.folio}`;
    const tickets = _extraerDocumentosRelacionados(f).filter(t => t.serie === f.serie).map(t => `${t.serie}|${t.folio}`);
    propias.set(clave, new Set(tickets));
    for (const t of tickets) {
      if (!porTicket.has(t)) porTicket.set(t, new Map());
      porTicket.get(t).set(clave, f);
    }
  }
  return (cuentas) => {
    for (const c of cuentas ?? []) {
      if ((c.serieFactura && c.folioFactura) || !c.serieVenta || !c.folioVenta) continue;
      const ticket = `${c.serieVenta}|${c.folioVenta}`;
      // Factura 1 a 1 con el mismo folio que su ticket: ya se encuentra sola.
      const misma = propias.get(ticket);
      if (misma && (!misma.size || misma.has(ticket))) continue;
      const fs = porTicket.get(ticket);
      if (!fs || fs.size !== 1) continue;
      const [f] = fs.values();
      const cobrado = (c.cobros ?? []).reduce((s, cb) => s + Math.abs(Number(cb.monto) || 0), 0);
      if (cobrado > (Number(f.total) || 0) + 1) continue;
      c.serieFactura = f.serie;
      c.folioFactura = f.folio;
    }
  };
}

/**
 * Agrega a cada cuenta de `parciales` los cobros que solo trae su versión
 * completa. Regresa las claves `serie|folio` de las que cambiaron.
 */
function _completarCobros(parciales, completas) {
  const idCuenta = (c) => `${c.serieVenta}|${c.folioVenta}|${c.cuentaId ?? ''}`;
  const idCobro = (cb) => `${cb.serieOrigen}|${cb.folioOrigen}|${cb.fecha}`;
  const porId = new Map((completas ?? []).map(c => [idCuenta(c), c]));
  const cambiadas = new Set();
  for (const c of parciales) {
    const vistos = new Set((c.cobros ?? []).map(idCobro));
    const nuevos = (porId.get(idCuenta(c))?.cobros ?? []).filter(cb => !vistos.has(idCobro(cb)));
    if (!nuevos.length) continue;
    c.cobros = [...(c.cobros ?? []), ...nuevos];
    cambiadas.add(`${c.serieVenta}|${c.folioVenta}`);
  }
  return cambiadas;
}

/**
 * Fusión de `_prefetchDesglosePagoReal` + `_prefetchSaldoFavorUsadoPropio`
 * (2026-08-07, optimización): ambas funciones filtraban EXACTAMENTE el mismo
 * `candidatos` (tipo I, cuentaCargo Caja/Bancos) y calculaban el mismo
 * `diaCfdiPorClave` por separado — y, más importante, recorrían el MISMO
 * lote de facturas en bloques de 150 pero llamando cada una a SU propio
 * endpoint del ERP de forma secuencial (una función completa antes de
 * empezar la otra). Medido con datos reales: una póliza grande (Hidalgo,
 * ~30 lotes) hacía 66 llamadas ERP en 75s de pared, con boilerplate
 * (filtrado/mapa de fechas) duplicado.
 *
 * Aquí se calculan `candidatos`/`diaCfdiPorClave` UNA sola vez, y por cada
 * lote se llama a `/desgloses-cobro/almacen` y `/desgloses-cobro/saldos-favor`
 * EN PARALELO (`Promise.all`) — son endpoints DISTINTOS, así que no reintroduce
 * el problema de 429 que motivó quitar el paralelismo (ese fue por llamar el
 * MISMO endpoint demasiado rápido, no por llamar dos endpoints distintos a la
 * vez). Los lotes entre sí siguen siendo secuenciales (uno a la vez por
 * endpoint), preservando esa protección. Verificado que el resultado es
 * IDÉNTICO al de las dos funciones por separado (mismo póliza de prueba,
 * mismos montos por cuenta) antes de reemplazarlas.
 */
async function _prefetchAjustesFacturaPropia(cfdiConRegla, rfc, opciones = {}) {
  const candidatos = cfdiConRegla.filter(({ cfdi, rule }) =>
    cfdi.tipoDeComprobante === 'I' && cfdi.serie && cfdi.folio &&
    rule?.cuentaCargo && [CODIGO_CUENTA_CAJA, CODIGO_CUENTA_BANCOS].includes(rule.cuentaCargo),
  );
  // Facturas REALMENTE presentes en este batch (sincronizadas en Mongo,
  // cualquiera sea su regla) — usado más abajo para detectar `saldoFavorUsado`
  // huérfano: un saldo a favor cuyo uso SÍ confirma el ERP, pero cuya factura
  // consumidora (normalmente una Factura Global) todavía no sincronizó. Sin
  // esto, ese uso real se pierde en silencio (el loop principal solo consulta
  // `saldoFavorUsado` iterando `cfdis`, nunca visita una factura que no está
  // ahí) aunque el dato ya viniera completo desde `/saldos-favor` (confirmado
  // con el usuario 2026-09-18, caso real H0-260900441/Tehuantepec).
  const clavesConCfdi = new Set(cfdiConRegla.map(({ cfdi }) => `${cfdi.serie}|${cfdi.folio}`));
  const vacio = { desglosePagoReal: new Map(), puntosUsado: new Map(), saldoFavorUsado: new Map(), anticipoUsado: new Map(), movimientosPpdPorFacturar: [], saldoFavorUsadoSinFactura: [], puntosUsadoSinFactura: 0 };
  if (!candidatos.length) return vacio;

  // Día de CADA factura (México) — para filtrar cobros/usos que coinciden en
  // serie/folio pero son de un día distinto (ver `_diaCfdi`, NO `_diaMx` —
  // esto es el `fecha` propio del CFDI, no un timestamp de evento real).
  const diaCfdiPorClave = new Map(candidatos.map(({ cfdi }) => [`${cfdi.serie}|${cfdi.folio}`, _diaCfdi(cfdi.fecha)]));

  // Ticket real de la venta (misma sucursal, factura PUE facturada días
  // después de que ya se cobró) — el CFDI ya declara esa relación en
  // `documentosRelacionados` (mismo campo que usa `_referenciaDocRelacionado`
  // en cfdi-mapping.service.js para armar el concepto, ej. "B0-260801859"),
  // así que no hay que ADIVINAR el cobro real por fecha — se consulta por su
  // folio EXACTO, sin la ventana ±1 día ni el filtro de `TOLERANCIA_DIAS_
  // FACTURACION_DIFERIDA` de abajo (confirmado con el usuario 2026-08-21,
  // caso real Hidalgo/B0 E48070D3 $618.81: venta B0-260801859 cobrada por
  // Tarjeta el 2026-08-07, factura emitida hasta el 2026-08-11, 4 días
  // después — el filtro de tolerancia normal lo descartaba como "sin cobro
  // real" pese a que el vínculo con el ticket ya estaba disponible en el
  // propio CFDI). Solo PUE: una factura PPD "cobrada antes" de facturarse no
  // aplica aquí — eso es cobranza de crédito, la maneja Cobranza.
  // 'OPA' (anticipo aplicado sin NC, ver REGLAS_MEZCLADAS_CON_VENTAS en
  // poliza.service.js) NO es un ticket real de venta en cajas — es la
  // referencia del recibo de anticipo. `_extraerDocumentosRelacionados` solo
  // excluye BON/BCT/DEV/CAC (TIPO_MARCADORES), no OPA, así que hay que
  // filtrarlo aparte aquí — bug encontrado 2026-08-21 (caso real folio
  // OPA-260702661): sin este filtro, se consultaba el ERP con
  // series='OPA'/folios='260702661' como si fuera un ticket de almacén.
  const ticketsPropioPorClave = new Map(); // clave factura `serie|folio` -> {serie, folio} del ticket real
  for (const { cfdi } of candidatos) {
    if (cfdi.metodoPago !== 'PUE') continue;
    const ticket = _extraerDocumentosRelacionados(cfdi)[0];
    if (!ticket || ticket.serie === 'OPA' || (ticket.serie === cfdi.serie && ticket.folio === cfdi.folio)) continue;
    ticketsPropioPorClave.set(`${cfdi.serie}|${cfdi.folio}`, ticket);
  }
  // Factura Global: TODOS sus tickets, no solo el primero (2026-12-07, caso
  // CEDIS A0-261114493 del 27-nov, 23 tickets: 19 cobrados el 26-nov y solo el
  // primero, A0-261000318 $20,760.16, salía — los otros $246,554.93 quedaban en
  // "Venta Sin Cobro"). Ver su uso abajo: solo valen si Kore confirma que la
  // factura del ticket es esta misma global.
  const ticketsGlobalPorClave = new Map(); // clave factura `serie|folio` -> Set `serie|folio` de tickets
  for (const { cfdi } of candidatos) {
    if (cfdi.metodoPago !== 'PUE') continue;
    const set = new Set(_extraerDocumentosRelacionados(cfdi)
      .filter(t => t.serie === cfdi.serie && t.folio !== cfdi.folio)
      .map(t => `${t.serie}|${t.folio}`));
    // Factura individual que junta VARIAS remisiones: igual que la global
    // (2026-12-24, caso A0-261212408 = remisiones
    // A0-261001908 + A0-261102283; el cobro de la segunda, $3,250.82, quedaba
    // en "Venta Sin Cobro"). Con una sola ya la cubre `ticketsPropioPorClave`.
    if (!_esFacturaGlobalRefacturacion(cfdi, null) && set.size < 2) continue;
    if (set.size) ticketsGlobalPorClave.set(`${cfdi.serie}|${cfdi.folio}`, set);
  }
  const _esTicketDeSuGlobal = (c) => !!(c.serieFactura && c.folioFactura
    && ticketsGlobalPorClave.get(`${c.serieFactura}|${c.folioFactura}`)?.has(`${c.serieVenta}|${c.folioVenta}`));

  const desglosePagoReal = new Map(); // `${serie}|${folio}` → [{ nombre, claveSat, monto }] (ABO/CPF/CFC — pago real de la venta)
  const puntosUsado = new Map();      // `${serie}|${folio}` → monto (solo CBT — redención de Club Tuberos, evento aparte)
  const saldoFavorUsado = new Map();  // `${serie}|${folio}` → { monto, detalle: [...] }
  // Saldo a favor usado en una venta CONSUMIDORA que, según /cuentas-pendientes,
  // sigue tipoPago='PPD' y nombreTipoMovimiento='POR FACTURAR' (2026-09-11,
  // caso real CATEDRAL RESTAURANTE BAR, Hidalgo 4-sep-2026, confirmado con el
  // usuario) — informativo, NUNCA se contabiliza en la póliza (mismo criterio
  // que `pendientesPorFacturar`): mientras esa venta no tenga su propia
  // factura real, el Cargo Especial de SF no debe aparecer en el bloque
  // normal — se lista aparte en la hoja "Movimientos PPD por facturar" (ver
  // `_construirWorkbookPoliza`, poliza.service.js).
  const movimientosPpdPorFacturar = [];
  // Monto REAL de anticipo aplicado a esta venta, desde el desglose de Kore
  // (formaPago nombre='ANTICIPO', mismo claveSat='30' que "SALDO A FAVOR" pero
  // texto distinto — confirmado con el usuario 2026-08-28, caso real AIDA
  // ISLAS ACEVEDO F0-260800426: $518.74 de anticipo + $18.24 Efectivo real).
  // Usado por el cierre "Aplicación de anticipo sin NC" (`anticipoFolioRefProp`
  // más abajo) para NO asumir que el anticipo cubre el 100% de la venta —
  // antes de este fix, si además había un tipoRelacion='07' en el CFDI, se
  // cerraba el Abono Ingresos+IVA COMPLETO contra Anticipos/IVA-anticipo, sin
  // dejar rastro del Efectivo real que sí entró aparte.
  const anticipoUsado = new Map();    // `${serie}|${folio}` → monto
  // Porción ANTICIPO de cobros 'APA' (2026-09-25): NO entra a `anticipoUsado`
  // (el cierre OPA ya la captura, ver fix 1fd7f81 del 16-sep) — SOLO se usa
  // para decidir si el Egreso "Aplicación de anticipo" de esa venta se
  // convierte en OPA-REVERSION (`ventasConAnticipoRedirigido`). Sin esto, con
  // el anticipo dentro de un APA la NC quedaba normal: Anticipos cargado 2
  // veces + Abono a Clientes huérfano (caso real NC D0-260900931, Reforma
  // 23-sep; 12 NCs así en septiembre, todas con cobro APA).
  const anticipoApaUsado = new Map(); // `${serie}|${folio}` → monto

  // Fuente de los cobros reales — confirmado con el usuario 2026-08-14:
  // reemplaza POR COMPLETO la consulta por serie/folio propio cuando se
  // conoce el centro+rango de fechas de esta sucursal. La consulta por
  // serie/folio (bloque `else`) solo encuentra cobros de ventas que YA
  // sabíamos buscar (las del batch actual) — cualquier cobro real de esa
  // sucursal que no quedara ligado a esa venta específica (venta de
  // mostrador, ticket sin CFDI directo ese día, etc.) se perdía, y el split
  // de Cargo (`esCasoNormalParaSplit`/`esCasoAjusteSFPuntos` en
  // cfdi-mapping.service.js) caía al `formaPago` genérico declarado por el
  // CFDI en vez del real — caso real confirmado: Atzompa 09/07/2026, Tarjeta
  // de $16,067.38 contabilizada casi toda como Efectivo por falta de
  // desglose confiable. La consulta "por centro" trae TODOS los cobros de esa
  // sucursal en el rango sin depender de conocer de antemano cada serie/folio,
  // así que cubre ese hueco. Sigue filtrando por día de CADA factura
  // (`diaCfdiPorClave`/`_diaMx`) exactamente igual que antes.
  const { centroPropioClave, fechaDesde, fechaHasta } = opciones;
  // Día(s) de ESTA generación (México) — único sustituto disponible de
  // `diaCfdi` para una factura huérfana (sin CFDI sincronizado, ver
  // `clavesConCfdi`): sin esto, el filtro de "mismo día" de abajo se
  // desactiva por completo para esas facturas (`!diaCfdi` siempre pasa),
  // arrastrando cobros/usos de CUALQUIER día dentro de la ventana ampliada
  // ±1 día del ERP hacia la póliza de este día (bug real 2026-09-18: SF de
  // H0-260901772/H0-260901550, del 16-sep, apareciendo en la póliza del
  // 17-sep).
  const diaGenDesde = fechaDesde ? _diaMx(fechaDesde) : null;
  const diaGenHasta = fechaHasta ? _diaMx(fechaHasta) : null;
  let resultadosAlmacen = [];
  let resultadosSaldos  = [];
  let usoCaminoPorCentro = false;
  if (centroPropioClave && fechaDesde && fechaHasta) {
    try {
      // Ventana ampliada ±1 día SOLO para esta consulta (no para
      // `candidatos`/`diaCfdiPorClave`, que siguen siendo exactos al día de
      // esta generación) — puramente para poder VER cobros de un día
      // calendario adyacente (ej. redondeo de zona horaria en el límite del
      // día) antes de decidir si aplican; la decisión real de "aplica o no"
      // ya no depende de esto, usa `TOLERANCIA_DIAS_FACTURACION_DIFERIDA`
      // (=0 desde 2026-08-25) más abajo. Se mantiene fija en 1 día aunque la
      // tolerancia de negocio se haya eliminado — es solo margen de consulta.
      const VENTANA_CONSULTA_ERP_DIAS = 1;
      const UN_DIA_MS = 24 * 3600 * 1000;
      const fechaDesdeAmpliada = new Date(fechaDesde.getTime() - VENTANA_CONSULTA_ERP_DIAS * UN_DIA_MS);
      const fechaHastaAmpliada = new Date(fechaHasta.getTime() + VENTANA_CONSULTA_ERP_DIAS * UN_DIA_MS);
      [resultadosAlmacen, resultadosSaldos] = await Promise.all([
        obtenerDesglosesCobroAlmacenPorCentro({ rfc, centro: centroPropioClave, fechaDesde: fechaDesdeAmpliada.toISOString(), fechaHasta: fechaHastaAmpliada.toISOString() }),
        obtenerSaldosFavorPorCentro({ rfc, centro: centroPropioClave, fechaDesde: fechaDesdeAmpliada.toISOString(), fechaHasta: fechaHastaAmpliada.toISOString() }),
      ]);
      usoCaminoPorCentro = true;
    } catch (err) {
      // Si el endpoint "por centro" falla (timeout, 5xx, lo que sea) esto NO
      // debe tumbar la generación completa de la póliza — confirmado con el
      // usuario 2026-08-14, caso real: timeout de 15s en
      // obtenerSaldosFavorPorCentro reventó generarYGuardar por completo
      // (la excepción se propagaba sin capturar). Se ignora esta fuente y se
      // cae al camino viejo por serie/folio (mismo patrón defensivo que ya
      // usa `construirMovimientosPuente` en cobros-sucursal-puente.service.js
      // para este mismo endpoint).
      const { logger } = require('../../../shared/utils/logger');
      logger.warn(`[AjustesFacturaPropia] Camino "por centro" falló (${err.message}), cae al camino viejo por serie/folio.`);
      resultadosAlmacen = [];
      resultadosSaldos  = [];
    }
  }
  if (!usoCaminoPorCentro) {
    // Fallback: sin centro/rango de fechas conocido (ej. generación sin
    // fechaInicio/fechaFin, o sin centroCostoId resuelto), o si el camino por
    // centro falló — vuelve al camino viejo, por serie/folio de cada factura
    // del batch.
    const LOTE = 150;
    for (let i = 0; i < candidatos.length; i += LOTE) {
      const lote = candidatos.slice(i, i + LOTE);
      const series = lote.map(({ cfdi }) => cfdi.serie);
      const folios = lote.map(({ cfdi }) => cfdi.folio);
      const [rA, rS] = await Promise.all([
        obtenerDesglosesCobroAlmacen({ rfc, series, folios }),
        obtenerSaldosFavor({ rfc, series, folios }),
      ]);
      resultadosAlmacen.push(...rA);
      resultadosSaldos.push(...rS);
    }
  }

  const _ligarFactura = _ligadorPorDocumentosRelacionados(candidatos.map(({ cfdi }) => cfdi));
  _ligarFactura(resultadosAlmacen);
  _ligarFactura(resultadosSaldos);

  // El camino "por centro" regresa cada cuenta SOLO con los cobros de su
  // ventana (±1 día): un ticket con un pago de días atrás llega incompleto y,
  // como ya está presente, nadie lo volvía a pedir (2026-12-24, caso
  // A0-261001908: traía el abono de $2,889 del 18-dic pero no el CPF de $3,000
  // del 14-dic, que quedaba en "Venta Sin Cobro"). Se piden completos los
  // tickets de las facturas de este lote; el cobro agregado pasa por
  // `diasYaContabilizadosGlobal` para no repetir lo que ya tenga Cargo su día.
  const ticketsCompletados = new Set();
  if (usoCaminoPorCentro) {
    const delLote = new Set([
      ...[...ticketsPropioPorClave.values()].map(t => `${t.serie}|${t.folio}`),
      ...[...ticketsGlobalPorClave.values()].flatMap(s => [...s]),
    ]);
    const presentes = resultadosAlmacen.filter(c => delLote.has(`${c.serieVenta}|${c.folioVenta}`));
    const claves = [...new Set(presentes.map(c => `${c.serieVenta}|${c.folioVenta}`))];
    const LOTE = 150;
    for (let i = 0; i < claves.length; i += LOTE) {
      const lote = claves.slice(i, i + LOTE).map(k => k.split('|'));
      let completas = [];
      try {
        completas = await obtenerDesglosesCobroAlmacen({ rfc, series: lote.map(t => t[0]), folios: lote.map(t => t[1]) });
      } catch (err) {
        const { logger } = require('../../../shared/utils/logger');
        logger.warn(`[AjustesFacturaPropia] No se pudieron completar los cobros de otros días (${err.message}); se usan los de la ventana.`);
        break;
      }
      for (const k of _completarCobros(presentes, completas)) ticketsCompletados.add(k);
    }
  }

  // Completa `resultadosAlmacen`/`resultadosSaldos` con los tickets propios
  // detectados arriba (`ticketsPropioPorClave`) que NINGUNO de los dos
  // caminos anteriores trajo — el camino "por centro" solo mira ±1 día
  // alrededor del batch (no llega a un cobro de días atrás) y el camino
  // viejo consulta por el folio DE LA FACTURA, no el del ticket real. Se
  // consulta por folio exacto (sin ventana de fecha) y se marcan con
  // `_viaTicketPropio` para que el loop de abajo no les aplique el filtro de
  // `TOLERANCIA_DIAS_FACTURACION_DIFERIDA` (el vínculo ya es exacto, no una
  // adivinanza por fecha).
  if (ticketsPropioPorClave.size) {
    const ticketsPropioVentaKeys = new Set(
      [...ticketsPropioPorClave.values()].map(t => `${t.serie}|${t.folio}`),
    );
    // Bug real 2026-09-10 (caso SD SOLUTIONS, F0-260900061 timbrada
    // 04-sep pero su ticket F0-260900334 cobrado y con SF usado el 03-sep):
    // `_viaTicketPropio` solo se marcaba en las cuentas traídas por el
    // fallback de abajo (`faltantes`) — si el camino "por centro" YA había
    // traído la cuenta del ticket (por pura coincidencia de rango de
    // fechas, sin saber que es un "ticket propio"), esa cuenta se quedaba
    // SIN la bandera, y el filtro de mismo-día (`diaCfdi === _diaMx(u.fecha)`
    // más abajo) descartaba el uso de SF por completo — ni el día del
    // cobro real (no tiene la factura) ni el día de la factura (el cobro
    // real es de OTRO día) lo mostraban nunca. Se marca la bandera en
    // CUALQUIER cuenta ya presente cuyo serie/folio sea un ticket propio
    // conocido, sin importar qué camino la trajo.
    for (const c of resultadosAlmacen) {
      if (ticketsPropioVentaKeys.has(`${c.serieVenta}|${c.folioVenta}`)) c._viaTicketPropio = true;
    }
    for (const c of resultadosSaldos) {
      if (ticketsPropioVentaKeys.has(`${c.serieVenta}|${c.folioVenta}`)) c._viaTicketPropio = true;
    }
    const yaPresentes = new Set(resultadosAlmacen.map(c => `${c.serieVenta}|${c.folioVenta}`));
    const faltantes = [...ticketsPropioPorClave.values()]
      .filter(t => !yaPresentes.has(`${t.serie}|${t.folio}`));
    const LOTE = 150;
    for (let i = 0; i < faltantes.length; i += LOTE) {
      const lote = faltantes.slice(i, i + LOTE);
      const [rA, rS] = await Promise.all([
        obtenerDesglosesCobroAlmacen({ rfc, series: lote.map(t => t.serie), folios: lote.map(t => t.folio) }),
        obtenerSaldosFavor({ rfc, series: lote.map(t => t.serie), folios: lote.map(t => t.folio) }),
      ]);
      for (const c of rA) c._viaTicketPropio = true;
      for (const c of rS) c._viaTicketPropio = true;
      _ligarFactura(rA);
      _ligarFactura(rS);
      resultadosAlmacen.push(...rA);
      resultadosSaldos.push(...rS);
    }
  }
  // Tickets de una Factura Global cobrados otro día (ver `ticketsGlobalPorClave`):
  // misma bandera, pero solo si Kore liga el ticket a ESA global
  // (`serieFactura`/`folioFactura`) — una referencia "ruido" del docRel nunca
  // coincide con la factura que Kore le asigna al ticket.
  // `ticketsViaGlobal`: tickets que SOLO por este camino quedan sin límite de
  // días — más abajo se revisa que su cobro de otro día no tenga ya Cargo en
  // una póliza anterior (`diasYaContabilizadosGlobal`), para no duplicarlo.
  const ticketsViaGlobal = new Set(ticketsCompletados);
  if (ticketsGlobalPorClave.size) {
    for (const c of resultadosAlmacen) {
      if (!_esTicketDeSuGlobal(c)) continue;
      if (!c._viaTicketPropio) ticketsViaGlobal.add(`${c.serieVenta}|${c.folioVenta}`);
      c._viaTicketPropio = true;
    }
    const yaPresentesG = new Set(resultadosAlmacen.map(c => `${c.serieVenta}|${c.folioVenta}`));
    const yaPresentesSaldosG = new Set(resultadosSaldos.map(c => `${c.serieVenta}|${c.folioVenta}`));
    const faltantesG = [...new Set([...ticketsGlobalPorClave.values()].flatMap(s => [...s]))]
      .filter(k => !yaPresentesG.has(k))
      .map(k => { const [serie, folio] = k.split('|'); return { serie, folio }; });
    const LOTE = 150;
    for (let i = 0; i < faltantesG.length; i += LOTE) {
      const lote = faltantesG.slice(i, i + LOTE);
      let rA = [];
      let rS = [];
      try {
        [rA, rS] = await Promise.all([
          obtenerDesglosesCobroAlmacen({ rfc, series: lote.map(t => t.serie), folios: lote.map(t => t.folio) }),
          obtenerSaldosFavor({ rfc, series: lote.map(t => t.serie), folios: lote.map(t => t.folio) }),
        ]);
      } catch (err) {
        const { logger } = require('../../../shared/utils/logger');
        logger.warn(`[AjustesFacturaPropia] Tickets de Factura Global cobrados otro día: consulta falló (${err.message}), se omiten.`);
        break;
      }
      _ligarFactura(rA);
      _ligarFactura(rS);
      const agregados = new Set();
      for (const c of rA ?? []) {
        if (!_esTicketDeSuGlobal(c)) continue;
        const k = `${c.serieVenta}|${c.folioVenta}`;
        c._viaTicketPropio = true;
        resultadosAlmacen.push(c);
        agregados.add(k);
        ticketsViaGlobal.add(k);
      }
      // Su Saldo a Favor también (antes lo traía la verificación uno-a-uno de
      // abajo, que ahora los salta por ya estar en `resultadosAlmacen`). Los
      // no ligados a la global no se agregan: esa verificación los consulta
      // completos (cobros + SF) como siempre.
      for (const s of rS ?? []) {
        const k = `${s.serieVenta}|${s.folioVenta}`;
        if (!agregados.has(k) || yaPresentesSaldosG.has(k)) continue;
        resultadosSaldos.push(s);
      }
    }
  }
  // Cobro de otro día de un ticket de `ticketsViaGlobal` que YA tiene Cargo en
  // la póliza de ESE día (ej. la del día del cobro se generó cuando la global
  // anterior todavía no estaba cancelada en el SAT): se oculta aquí, igual que
  // `yaContabilizadoOtroDia`, para no contar el mismo dinero dos veces.
  let diasYaContabilizadosGlobal = new Set();
  if (ticketsViaGlobal.size && diaGenDesde) {
    try {
      diasYaContabilizadosGlobal = await _diasConCargoPorTicket(ticketsViaGlobal, { rfc, fechaInicio: diaGenDesde });
    } catch (err) {
      const { logger } = require('../../../shared/utils/logger');
      logger.warn(`[AjustesFacturaPropia] Tickets de Factura Global: no se pudo revisar pólizas anteriores (${err.message}); sus cobros de otro día se ocultan para no duplicar.`);
      diasYaContabilizadosGlobal = null; // null = no se sabe → ocultar
    }
  }
  const _cobroGlobalYaContabilizado = (cuenta, cobro, diaFactura) => {
    const k = `${cuenta.serieVenta}|${cuenta.folioVenta}`;
    if (!ticketsViaGlobal.has(k)) return false;
    const diaCobro = _diaMx(cobro.fecha);
    if (!diaCobro || !diaFactura || diaCobro >= diaFactura) return false;
    if (diasYaContabilizadosGlobal === null) return true;
    return diasYaContabilizadosGlobal.has(`${String(cuenta.serieVenta).toUpperCase()}|${cuenta.folioVenta}|${diaCobro}`);
  };

  // Verificación uno-a-uno de tickets "sin cobro" (2026-08-25, confirmado con
  // el usuario, caso real B0-260801256/$6,207.20; ampliado 2026-08-26 a
  // facturas normales, no solo Facturas Globales): cada concepto de una
  // Factura Global trae `noIdentificacion` = folio del ticket real de cajas;
  // una factura normal es su propio único ticket. El camino "por centro"
  // (ventana de fechas del batch) puede no traer un ticket si su cuenta quedó
  // fuera del filtro por factura — se consulta INDIVIDUALMENTE (mismo patrón
  // de lote que `ticketsPropioPorClave` arriba, sin ventana de fecha) cada
  // ticket (de concepto, o la factura misma si es normal) que el camino
  // anterior no había asociado a ESTA factura, para no dejar la duda: o bien
  // aparece con su cobro real (se agrega a `resultadosAlmacen` normal — si el
  // ERP lo liga a esta misma factura, entra al split normal), o bien se
  // confirma con certeza que no hay cobro.
  //
  // Caso real encontrado (2026-08-25, ticket B0-260802904, $6,262.50): la
  // consulta individual SÍ encontró el ticket con su cobro real ($6,262.49
  // Transferencia) — pero el ERP lo tiene ligado a OTRA factura
  // (folioFactura=260801321), no a la que lo lista en `conceptos`
  // (260801256). A diferencia del "reparto proporcional" de abajo (que
  // reparte cuando el mismo ticket aparece en varios `documentosRelacionados`
  // de CFDIs distintos, cada uno representando ese ticket casi por completo),
  // aquí no hay forma segura de saber cuál de las dos facturas es la dueña
  // real del ticket (¿doble facturación en el ERP? ¿reasignación posterior?)
  // — forzar un reparto adivinando sería un asiento contable incorrecto. Se
  // deja tal cual (el monto NO se atribuye a esta factura, sigue cayendo en
  // "Venta Sin Cobro") pero se loguea el conflicto explícito para que el
  // equipo de cajas lo resuelva del lado del ERP.
  //
  // `atribuidoOtraFacturaMap` (2026-08-26, confirmado con el usuario, mismo
  // caso real B0-260802904 de arriba): además de loguearse, se expone por
  // facturaKey para que `cfdiToMovimientos` pueda mostrar en el concepto de
  // la línea "Venta Sin Cobro" la factura REAL a la que el ERP ligó el
  // cobro (ej. "B0-260801321") en vez del ticket o el folio propio — mucho
  // más útil para que cajas/facturación rastree el caso.
  const atribuidoOtraFacturaMap = new Map(); // facturaKey -> "SERIE-FOLIO" de la factura real
  {
    const facturaKeyPorTicketConceptos = new Map(); // `${serie}|${folioTicket}` -> facturaKey que lo reclama en `conceptos`
    const ticketsEsperados = []; // [{ serie, folio, facturaKey, montoEsperado }]
    const yaAtribuidosAEstaFactura = new Set(
      resultadosAlmacen.map(c => `${c.serieVenta}|${c.folioVenta}|${c.serieFactura}|${c.folioFactura}`),
    );
    // Facturas ya con AL MENOS UNA cuenta de cajas encontrada por los caminos
    // de arriba ("por centro" o el viejo por serie/folio) — para las normales
    // (1 solo ticket, el suyo propio) no hace falta re-consultar si ya se
    // encontró algo; solo se verifican individualmente las que quedaron en 0.
    const yaEncontradas = new Set(resultadosAlmacen.map(c => `${c.serieVenta}|${c.folioVenta}`));
    for (const { cfdi } of candidatos) {
      const facturaKey = `${cfdi.serie}|${cfdi.folio}`;
      if (Array.isArray(cfdi.conceptos) && cfdi.conceptos.length >= 2) {
        for (const concepto of cfdi.conceptos) {
          const folioTicket = (concepto.noIdentificacion ?? '').trim();
          if (!folioTicket || folioTicket === cfdi.folio) continue;
          const ticketKey = `${cfdi.serie}|${folioTicket}`;
          facturaKeyPorTicketConceptos.set(ticketKey, facturaKey);
          if (yaAtribuidosAEstaFactura.has(`${ticketKey}|${facturaKey}`)) continue;
          ticketsEsperados.push({ serie: cfdi.serie, folio: folioTicket, facturaKey, montoEsperado: Number(concepto.importe) || 0 });
        }
      } else if (usoCaminoPorCentro && !yaEncontradas.has(facturaKey)) {
        // Factura normal (1 ticket = ella misma, sin Factura Global de por
        // medio): si el camino "por centro" no trajo su cuenta de cajas, se
        // verifica individualmente por su propio serie/folio antes de
        // resignarse a "Venta Sin Cobro" — mismo criterio de certeza que ya
        // se exigía solo para tickets de Factura Global, no hay razón para
        // limitarlo a esas (confirmado con el usuario 2026-08-26). Solo
        // aplica cuando se usó "por centro": el camino viejo (`else` de
        // arriba) YA consultó esta misma factura por su propio serie/folio —
        // repetirlo aquí sería una llamada idéntica y redundante al ERP.
        ticketsEsperados.push({ serie: cfdi.serie, folio: cfdi.folio, facturaKey, montoEsperado: Number(cfdi.total) || 0 });
      }
    }
    if (ticketsEsperados.length) {
      const yaConsultados = new Set(resultadosAlmacen.map(c => `${c.serieVenta}|${c.folioVenta}`));
      const porConsultar = ticketsEsperados.filter(t => !yaConsultados.has(`${t.serie}|${t.folio}`));
      const LOTE = 150;
      for (let i = 0; i < porConsultar.length; i += LOTE) {
        const lote = porConsultar.slice(i, i + LOTE);
        const [rA, rS] = await Promise.all([
          obtenerDesglosesCobroAlmacen({ rfc, series: lote.map(t => t.serie), folios: lote.map(t => t.folio) }),
          obtenerSaldosFavor({ rfc, series: lote.map(t => t.serie), folios: lote.map(t => t.folio) }),
        ]);
        resultadosAlmacen.push(...rA);
        resultadosSaldos.push(...rS);
      }

      const { logger } = require('../../../shared/utils/logger');
      const encontradosPorTicket = new Map(resultadosAlmacen.map(c => [`${c.serieVenta}|${c.folioVenta}`, c]));
      const sinCobro = [];
      const atribuidosAOtraFactura = [];
      for (const t of ticketsEsperados) {
        const ticketKey = `${t.serie}|${t.folio}`;
        const cuenta = encontradosPorTicket.get(ticketKey);
        if (!cuenta) { sinCobro.push(t); continue; }
        const facturaReal = (cuenta.serieFactura && cuenta.folioFactura) ? `${cuenta.serieFactura}|${cuenta.folioFactura}` : null;
        if (facturaReal && facturaReal !== t.facturaKey) {
          if (!atribuidoOtraFacturaMap.has(t.facturaKey)) {
            atribuidoOtraFacturaMap.set(t.facturaKey, facturaReal.replace('|', '-'));
          }
          atribuidosAOtraFactura.push({ ...t, facturaReal, montoCobradoReal: (cuenta.cobros ?? []).reduce((s, cb) => s + Math.abs(Number(cb.monto) || 0), 0) });
        }
      }
      if (sinCobro.length) {
        logger.warn(`[VentaSinCobro] ${sinCobro.length} ticket(s) (de Factura Global o normal) CONFIRMADOS sin cobro en el ERP (consulta individual por serie/folio, no solo por centro): ${JSON.stringify(sinCobro)}`);
      }
      if (atribuidosAOtraFactura.length) {
        logger.warn(`[VentaSinCobro] ${atribuidosAOtraFactura.length} ticket(s) con cobro real encontrado pero atribuido en el ERP a OTRA factura distinta de la que lo declara (Factura Global) o de la propia factura (normal) (revisar del lado del ERP/cajas cual es la dueña real): ${JSON.stringify(atribuidosAOtraFactura)}`);
      }
    }
  }

  // Reparto proporcional cuando el MISMO ticket se facturó en varios CFDIs
  // distintos (el ERP solo asocia su cobro a UNO vía serieFactura/
  // folioFactura, ver más abajo) — confirmado con el usuario 2026-08-24,
  // caso real Viguera B0-260801749: el ticket se facturó en 5 CFDIs (folios
  // 767-771), pero el ERP solo liga el cobro real ($9,430.13) a la factura
  // 771 — las otras 4 (767-770) nunca encontraban su cobro y caían en
  // "Venta Sin Cobro" pese a que el dinero sí existe. Se reparte
  // proporcional al `total` de cada factura que comparte el ticket.
  //
  // `ticketsPropioPorClave` viene de `documentosRelacionados` (campo interno
  // del ERP) — confirmado con datos reales 2026-07-17 que ese campo trae en
  // 8 de 9 facturas una referencia "ruido" (Serie propia + folio distinto,
  // sin relación real, ver `_foliosCancelacionDelDia`). Regresión encontrada
  // el mismo día del fix original: sin filtrar ese ruido, el reparto
  // proporcional agrupaba facturas SIN relación real bajo el mismo
  // ticketKey y mezclaba dinero entre facturas ajenas, vaciando
  // Efectivo/Tarjeta/SF/Puntos de casi toda la póliza a "Venta Sin Cobro".
  // Se exige que el ticket candidato exista REALMENTE como cuenta de cajas
  // (`serieVenta`/`folioVenta` presente en `resultadosAlmacen`, ya sea
  // porque ya estaba en el batch o porque la consulta de "faltantes" de
  // arriba encontró una cuenta real para él) — un folio ruido no
  // corresponde a ningún ticket real, así que nunca aparece ahí y se
  // descarta solo, sin necesidad de adivinar cuál referencia es falsa.
  const ticketsRealesConfirmados = new Set(resultadosAlmacen.map(c => `${c.serieVenta}|${c.folioVenta}`));
  const candidatosPorClave = new Map(candidatos.map(({ cfdi }) => [`${cfdi.serie}|${cfdi.folio}`, cfdi]));
  const facturasPorTicket = new Map(); // ticketKey `serie|folio` -> [{ facturaKey, total }]
  for (const [facturaKey, ticket] of ticketsPropioPorClave) {
    const ticketKey = `${ticket.serie}|${ticket.folio}`;
    if (!ticketsRealesConfirmados.has(ticketKey)) continue;
    const cfdiRef = candidatosPorClave.get(facturaKey);
    const arr = facturasPorTicket.get(ticketKey) ?? [];
    arr.push({ facturaKey, total: Number(cfdiRef?.total) || 0 });
    facturasPorTicket.set(ticketKey, arr);
  }

  // Ticket refacturado cuyo cobro ya va el día de su Factura Global (ver
  // `_cobrosSinFacturaPorCentro`, caso Atzompa E0-261200304 2026-12-07): aquí,
  // en el día de la factura nueva, su Cargo se oculta (`yaContabilizadoOtroDia`)
  // aunque NUMO no la detecte como refacturación (NC CANCELACION de otro día).
  const _diaRefDesde = diaGenDesde || [...diaCfdiPorClave.values()].filter(Boolean).sort()[0] || null;
  const _diaRefHasta = diaGenHasta || [...diaCfdiPorClave.values()].filter(Boolean).sort().pop() || null;
  let globalesPrevias = new Map();
  if (_diaRefDesde && _diaRefHasta) {
    const ini = new Date(`${_diaRefDesde}T00:00:00Z`); ini.setUTCDate(ini.getUTCDate() - 60);
    globalesPrevias = await _globalesPorTicket({
      tickets: new Set(resultadosAlmacen.filter(c => c.serieVenta && c.folioVenta).map(c => `${c.serieVenta}|${c.folioVenta}`)),
      fechaInicio: ini.toISOString().slice(0, 10),
      fechaFin: _diaRefHasta,
    });
  }
  const _cobroYaEnGlobalPrevia = (cuenta, cobro, facturaKey, diaFactura) => {
    const diaCobro = _diaMx(cobro.fecha);
    if (!diaCobro || !diaFactura || diaCobro >= diaFactura) return false;
    if (!_cobroVaAlDiaDeFactura(diaCobro, diaFactura)) return false;
    if (cobro.claveCentro !== cuenta.serieVenta) return false;
    const origen = (cobro.serieOrigen ?? '').toUpperCase();
    if (origen !== 'CBT' && origen !== 'APS' && origen !== 'CCE' && !SERIES_CON_AUTH.includes(origen)) return false;
    const fg = globalesPrevias.get(`${cuenta.serieVenta}|${cuenta.folioVenta}|${diaCobro}`);
    return !!fg && `${fg.serie}|${fg.folio}` !== facturaKey;
  };

  {
    for (const cuenta of resultadosAlmacen) {
      // `serieFactura`/`folioFactura` (2026-08-14, confirmado con datos
      // reales de producción): en una Factura Global, MUCHOS tickets de
      // mostrador individuales (cada uno con su propio `serieVenta`/
      // `folioVenta` en cajas) se facturan juntos bajo UN solo CFDI — el
      // ERP ya trae esa relación en cada cuenta. Si se agrupa por
      // `serieVenta/folioVenta` (el ticket), la clave nunca coincide con la
      // factura real que está procesando `cfdiToMovimientos` (que busca por
      // su propio serie/folio, el de la Factura Global) y el split nunca se
      // aplicaba — aunque el desglose ya estuviera disponible. Se usa
      // `serieFactura/folioFactura` cuando vienen (fallback a
      // serieVenta/folioVenta si no, para no romper el camino viejo por
      // serie/folio, donde ambos suelen coincidir). Como varios tickets caen
      // bajo la MISMA factura, hay que ACUMULAR (no sobreescribir).
      const key = `${cuenta.serieFactura || cuenta.serieVenta}|${cuenta.folioFactura || cuenta.folioVenta}`;
      const diaCfdi = diaCfdiPorClave.get(key);
      const formasPago = [];
      let montoPuntos = 0;
      let montoAnticipo = 0;
      let montoAnticipoApa = 0; // ver `anticipoApaUsado`
      for (const cobro of (cuenta.cobros ?? [])) {
        // El cobro debe haber ocurrido el MISMO día que la factura (con
        // tolerancia de ±1 día por facturación diferida — ver
        // `TOLERANCIA_DIAS_FACTURACION_DIFERIDA`/`_diferenciaDiasMx`). Sin
        // esto, una cuenta/ticket abierta DÍAS o SEMANAS antes (cobranza de
        // una factura vieja, no un simple desfase de frontera) mezclaría esa
        // actividad en el batch de hoy — la tolerancia de 1 día sigue
        // bloqueando ese caso (confirmado con el usuario 2026-08-14).
        // Excepción: `_viaTicketPropio` (ver `ticketsPropioPorClave` arriba)
        // — el vínculo con este ticket ya viene EXACTO del propio CFDI
        // (`documentosRelacionados`), no de una adivinanza por fecha, así que
        // no aplica ningún límite de días (confirmado con el usuario
        // 2026-08-21).
        const diffDias = _diferenciaDiasMx(cobro.fecha, diaCfdi);
        if (diaCfdi && !cuenta._viaTicketPropio && (diffDias === null || diffDias > TOLERANCIA_DIAS_FACTURACION_DIFERIDA)) continue;
        // Factura huérfana (`!diaCfdi`, ver comentario en `diaGenDesde`
        // arriba): usa el rango de ESTA generación en vez de dejar pasar
        // cualquier día.
        if (!diaCfdi) {
          const diaCobro = _diaMx(cobro.fecha);
          if (!diaCobro || (diaGenDesde && diaCobro < diaGenDesde) || (diaGenHasta && diaCobro > diaGenHasta)) continue;
        }
        // Cobro cruzado de sucursal (2026-08-14, caso real Ferrocarril
        // 09/07/2026): un ticket de la Factura Global de ESTA sucursal puede
        // haberse cobrado FÍSICAMENTE en otra (`cobro.claveCentro` distinto
        // de `centroPropioClave`) — ej. $9,159.56 en Tarjeta cobrados en C0
        // pero facturados en la Global de Ferrocarril (F0). Ese dinero no es
        // parte del Efectivo/Tarjeta de ESTA sucursal — el cruce ya lo
        // maneja aparte `cobros-sucursal-puente.service.js` (cuenta puente +
        // encolado para la sucursal cobradora). Sin este filtro, se sumaba
        // por partida doble: como Cargo normal aquí Y como cruce allá.
        const origen = (cobro.serieOrigen ?? '').toUpperCase();
        // 'CCE' (Cobro Contra Entrega): hasta 2026-09-23 se exceptuaba de este
        // filtro (fix 2026-09-08, caso CONSTRUCASA C0-260806153) porque el
        // mecanismo de "cobro de otra sucursal" no reconocía 'CCE' y el cobro
        // se perdía. Revertido 2026-09-23 (confirmado con el usuario, caso
        // real Promotoría I0-260900290/291, CCE cobrado en caja A0): el
        // `claveCentro` del endpoint de cobros es la caja donde se cobró, así
        // que un CCE en otra caja ES cobro de otra sucursal como cualquier
        // otro origen — ahora 'CCE' se acepta también en ese mecanismo
        // (cobrosCobradoraDirecta, cobros-sucursal-puente.service.js).
        if (centroPropioClave && cobro.claveCentro && cobro.claveCentro !== centroPropioClave) continue;
        // 'CBT' NO es exclusivamente Puntos/Club Tuberos — confirmado con
        // datos reales 2026-08-06: un mismo cobro CBT puede traer
        // EFECTIVO/TARJETA/TRANSFERENCIA/SALDO A FAVOR mezclados (parece ser
        // un evento genérico de reclasificación/corrección de forma de pago,
        // no específico de monedero). Sumar TODO el cobro atribuía de más a
        // Puntos (caso real: $202,152 sumado vs $527.51 real filtrando por
        // nombre) — hay que filtrar por `nombre` cada `formaPago` individual.
        //
        // Corrección 2026-08-14 (caso real Atzompa E0-092, confirmado con el
        // usuario): este mismo filtro por texto (Puntos/Saldo a favor) SOLO
        // se aplicaba para origen CBT — un cobro `ABO` con un $654.99
        // etiquetado "SALDO A FAVOR" dentro de sus formasPago se colaba sin
        // filtrar, contándose como Tarjeta/Bancos real (no es Efectivo, cae
        // al bucket contrario) cuando ese monto YA se contabiliza aparte vía
        // `/saldos-favor` (`saldoFavorUsado`). El filtro ahora aplica igual
        // para CUALQUIER origen reconocido (CBT/ABO/CPF/CFC), no solo CBT.
        if (origen === 'CBT') {
          // Corrección 2026-08-07: las formasPago NO-Puntos dentro de un
          // cobro CBT (Efectivo/Tarjeta/Transferencia/SF) SÍ deben entrar al
          // `formasPago` general — antes se descartaban por completo, y una
          // factura cuyo ÚNICO cobro real viniera vía CBT (caso real:
          // transferencia BBVA $7,193.06, referencia Numo "034135") nunca
          // recibía su split, quedándose con el `formaPago` genérico
          // declarado por el CFDI en vez del real. El riesgo de origen (CBT
          // frecuentemente parcial, ver bug de Puntos de más arriba) ya no
          // se resuelve descartando el origen — se resuelve más abajo en
          // `cfdi-mapping.service.js` verificando que la suma de
          // `formasPago` encontradas coincida con el total del Cargo antes
          // de usarlas para partir (si no coincide, no se fuerza el split).
        } else if (origen === 'APS') {
          // 'APS' (2026-08-20, confirmado con el usuario contra datos reales
          // de Hidalgo/B0 — caso real folioOrigen 260800139/260800133): a
          // diferencia de 'APA' (mero espejo de atribución, sin dinero
          // nuevo, por eso NUNCA se agrega a SERIES_CON_AUTH), un cobro 'APS'
          // ES el pago real y primario del ticket cuando parte se cubrió con
          // dinero real y parte con saldo a favor ya existente (ej. $860.58
          // Tarjeta + $228.47 Saldo a Favor en un solo cobro APS, sin ningún
          // otro cobro ABO/CBT asociado a esa cuenta). Al no estar en
          // SERIES_CON_AUTH, el cobro completo — incluida su porción de
          // dinero real — se descartaba, faltando del corte de caja de
          // Efectivo/Tarjeta (parte de la brecha de $5,958.81 en Tarjeta de
          // Hidalgo 11-ago). La porción "saldo a favor" del texto de la
          // forma de pago se sigue filtrando abajo igual que en cualquier
          // otro origen — solo se deja pasar la porción de dinero real.
        } else if (origen === 'APA') {
          // 'APA' (2026-09-16, caso real Hidalgo B0-260900150 — $6,977
          // Tarjeta + $1,323 Anticipo): normalmente es un espejo de
          // atribución sin dinero nuevo (por eso NUNCA entra a
          // SERIES_CON_AUTH). Pero el ERP también lo usa para cobros
          // mixtos reales donde parte viene de dinero nuevo (Tarjeta/
          // Efectivo) y parte de un anticipo ya capturado. En ese caso
          // SÍ hay dinero real que falta en el corte de caja.
          // La porción ANTICIPO ya se captura independientemente vía el
          // path OPA (línea ~1735) — aquí solo se pasan las formasPago
          // NO-anticipo. Si todas son ANTICIPO, no hay dinero nuevo → skip.
          //
          // EXCLUSIÓN AGREGADA (2026-09-17, caso real Hidalgo B0-260900019/
          // B0-260900024, B0-260900040/044, B0-260900073/077,
          // B0-260900121/132, B0-260900167/185, B0-260900025/029): cuando
          // el cobro mezcla dinero real CON "Saldo a favor" (no con
          // Anticipo), es el mismo espejo de siempre — el ERP registra
          // este mismo cobro EXACTO (mismo monto, misma hora) como 'APS'
          // en la cuenta que sí generó/consumió el saldo. Contarlo aquí
          // TAMBIÉN duplica esa porción de dinero real (verificado: 6
          // pares de tickets en póliza 739 de Hidalgo 1-sep, mismo monto
          // Efectivo exacto en ambos lados, $472.52 duplicados en total).
          // El chequeo `tieneFormaReal` de abajo solo excluía Puntos/SF/
          // Anticipo del CONTEO, pero no rechazaba el cobro COMPLETO
          // cuando además de dinero real traía una porción de Saldo a
          // favor — se agrega ese rechazo total aquí, antes de decidir si
          // hay "forma real". El caso legítimo original de este fix
          // (B0-260900150, Tarjeta+Anticipo, SIN Saldo a favor) no tiene
          // este componente, así que sigue aceptándose sin cambios.
          const tieneSaldoAFavorApa = (cobro.formasPago ?? []).some(fp =>
            /saldo\s*a\s*favor/i.test(fp.nombre ?? ''));
          if (tieneSaldoAFavorApa) continue;
          // Solo registro para `anticipoApaUsado` (no es dinero cobrado).
          montoAnticipoApa += (cobro.formasPago ?? [])
            .filter(fp => /anticipo/i.test(fp.nombre ?? ''))
            .reduce((s, fp) => s + (Number(fp.monto) || 0), 0);
          const tieneFormaReal = (cobro.formasPago ?? []).some(fp =>
            !/puntos|saldo\s*a\s*favor|anticipo/i.test(fp.nombre ?? ''));
          if (!tieneFormaReal) continue;
        } else if (origen === 'MIS') {
          // 2026-11-09 (pedido del usuario): las ventas MISCELÁNEA ya NO se
          // toman en cuenta en la póliza de Ingreso — se ignora el cobro.
          continue;
          // 'MIS' (2026-08-20, confirmado con el usuario contra el "Reporte
          // de Movimientos en Cajas" real de Hidalgo/B0 11-ago): es "VENTA
          // MISCELANEA" (ej. "TIENDITA TYC" — venta de refresco/artículos
          // varios en la caja), NO una venta sin facturar como se asumió
          // inicialmente — el reporte oficial del ERP SÍ la suma dentro del
          // total de Efectivo de "ventas" ($633.11 confirmado exacto contra
          // el reporte). Siempre 100% dinero real (nunca mezclado con saldo
          // a favor en los casos observados), así que se acepta igual que
          // ABO/CBT/CPF/CFC.
        } else if (origen === 'CCE') {
          // Dinero real de Cobro Contra Entrega cobrado en ESTA caja — se
          // acepta igual que MIS/APS/SERIES_CON_AUTH (ver comentario arriba).
        } else if (!SERIES_CON_AUTH.includes(origen)) {
          continue;
        }
        // Bug del ERP (2026-08-14, confirmado con el usuario contra el
        // corte de caja real de Atzompa 09/07 y contra la consulta directa
        // por serie/folio): cuando UN pago real cierra varios tickets con
        // montos DESIGUALES (ej. real: $16.19 + $178.75 + $188.70 = $383.64
        // entre 3 tickets), este endpoint regresa `formasPago[].monto` con
        // el TOTAL del pago ($383.64) repetido en CADA ticket afectado, en
        // vez del monto real de cada uno — triplicando el monto real a
        // $1,150.92 (era ~86% del excedente de $892.03 encontrado en esa
        // Factura Global). El campo `cobro.monto` (nivel superior, no el de
        // `formasPago[]`) SÍ trae el monto real de ESE ticket específico
        // (confirmado: consulta directa por serie/folio del ticket
        // 260700883 devolvió `cobro.monto: -178.75`, exacto al corte de
        // caja, mientras `formasPago[0].monto` seguía en 383.64). Cuando el
        // cobro trae UN solo formaPago, `|cobro.monto|` y `fp.monto` deben
        // ser el mismo número en el caso normal (confirmado contra decenas
        // de cobros reales) — así que usar `cobro.monto` en ese caso corrige
        // el bug sin afectar los cobros normales. Con 2+ formasPago
        // mezclados no se puede hacer este reemplazo (ahí `cobro.monto` es
        // la suma de todos, no de uno solo), así que se deja `fp.monto` tal
        // cual para ese caso.
        const cobrosFormaPago = cobro.formasPago ?? [];
        // Con 2+ formasPago el mismo bug también repite en cada ticket el
        // TOTAL de cada forma (2026-09-29, pedido del usuario "checa para que
        // esto no pase"): si la suma de las formas excede `|cobro.monto|` (el
        // monto real de ESTE ticket), cada forma se escala proporcionalmente
        // (forma × monto del ticket / suma de formas). Sumado sobre todos los
        // tickets del pago, cada forma vuelve a dar exacto su total real.
        // Sin exceso (caso normal) el factor es 1 y nada cambia; con un solo
        // formaPago se sigue usando `|cobro.monto|` como antes.
        // EXCEPTO APA: ahí `cobro.monto` es solo la porción de saldo a favor
        // (ej. I0-260900408: TARJETA $80.07 + SALDO A FAVOR $698.09, monto
        // $698.09) — la suma de formas siempre lo excede sin que nada esté
        // repetido; escalar rebajaría el dinero real (medido sept: los 676
        // cobros mixtos con exceso son APA, ninguno de otro origen).
        const montoRealCobro = cobro.monto != null ? Math.abs(Number(cobro.monto) || 0) : null;
        const sumaFormasCobro = cobrosFormaPago.reduce((s, f) => s + (Number(f.monto) || 0), 0);
        const factorRepetido = (origen !== 'APA' && cobrosFormaPago.length > 1 && montoRealCobro != null && sumaFormasCobro > montoRealCobro + 0.05)
          ? montoRealCobro / sumaFormasCobro
          : 1;
        const montoDeForma = (f) => ((cobrosFormaPago.length === 1 && montoRealCobro != null)
          ? montoRealCobro
          : factorRepetido === 1
            ? (Number(f.monto) || 0)
            : Math.round((Number(f.monto) || 0) * factorRepetido * 100) / 100);
        for (const fp of cobrosFormaPago) {
          // Mismo bug del ERP descrito arriba (total del pago repetido en cada
          // ticket): con un solo formaPago, el monto real de ESTE ticket es
          // `|cobro.monto|` (2026-09-29, caso real Tehuantepec 28-sep: un ABO
          // de $152.14 en Puntos para H0-260902853 $94.15 + H0-260902852
          // $57.99 se contaba 2 veces → Puntos $869.15 en vez de $717.01).
          if (/puntos/i.test(fp.nombre ?? '')) {
            montoPuntos += montoDeForma(fp);
            continue;
          }
          // "Saldo a favor" en el texto de la forma de pago se ignora aquí —
          // la fuente autoritativa para SF usado es `/saldos-favor`
          // (`saldoFavorUsado`, ver abajo), no este texto — mezclarlo en
          // `formasPago` lo trataría como Efectivo/Bancos real.
          if (/saldo\s*a\s*favor/i.test(fp.nombre ?? '')) continue;
          // "ANTICIPO" (2026-08-28, caso real AIDA ISLAS ACEVEDO F0-260800426):
          // mismo claveSat='30' que "SALDO A FAVOR" pero texto distinto — sin
          // este filtro caía sin distinguir al bucket genérico de Bancos "por
          // identificar" en `splitPorFormaPagoReal` (cfdi-mapping.service.js),
          // como si fuera un depósito bancario real. Se acumula aparte
          // (`montoAnticipo`) para el cierre de Anticipos/IVA-anticipo más
          // abajo, con el monto REAL aplicado en vez de asumir el 100% de la
          // venta.
          if (/anticipo/i.test(fp.nombre ?? '')) {
            // APA: la porción ANTICIPO ya se captura vía OPA — no acumular
            // montoAnticipo aquí para evitar doble conteo.
            if (origen !== 'APA') montoAnticipo += montoDeForma(fp);
            continue;
          }
          const monto = montoDeForma(fp);
          // `serieVentaTicket`/`folioVentaTicket`: ticket real de cajas al que
          // pertenece ESTA porción del cobro (no la Factura Global que lo
          // agrupa) — confirmado con el usuario 2026-08-18 que cajas NO manda
          // número de autorización en este endpoint (`fp.autorizacion` no
          // existe); el dato real vive en `bank_movements.erpLinks` ligado
          // por serie+folioExterno DEL TICKET (verificado con datos reales:
          // Factura Global O0-260800164, 41 tickets, 6 BankMovements
          // distintos cada uno ligado a UN ticket específico vía erpLinks,
          // con su propio numeroAutorizacion). Permite que `consolidarCargos`
          // resuelva la autorización real POR TICKET (nunca por CFDI
          // completo, que fue justo el bug de Facturas Globales de Hidalgo
          // 2026-08-14) y agrupe Tarjeta por ella.
          formasPago.push({
            nombre: fp.nombre ?? null, claveSat: fp.claveSat ?? null, monto,
            serieVentaTicket: cuenta.serieVenta ?? null, folioVentaTicket: cuenta.folioVenta ?? null,
            // Este cobro solo llegó aquí gracias a `_viaTicketPropio` (línea
            // 781: sin ese bypass, `diffDias > TOLERANCIA` habría hecho
            // `continue`) — es decir, el cobro real ocurrió DÍAS antes que la
            // factura, fuera de la tolerancia normal. `_cobrosSinFacturaPorCentro`
            // (mismo criterio de origen CBT/APS/MIS/SERIES_CON_AUTH) ya lo
            // contabilizó en el día REAL del cobro — este Cargo, en el día de
            // la factura, debe quedar oculto de "Depósitos consolidados" para
            // no contar el mismo dinero dos veces (fix 2026-08-25, caso real
            // E48070D3 $618.81: Tarjeta duplicada entre el 7-ago y el 11-ago).
            // Desde el corte del 1-nov, un cobro ANTERIOR a su factura se
            // contabiliza aquí (día de la factura) y ya no se oculta — ver
            // `FECHA_CORTE_COBRO_EN_DIA_FACTURA`.
            yaContabilizadoOtroDia: (!!(diaCfdi && diffDias !== null && diffDias > TOLERANCIA_DIAS_FACTURACION_DIFERIDA)
              && !_cobroVaAlDiaDeFactura(_diaMx(cobro.fecha), diaCfdi))
              || _cobroYaEnGlobalPrevia(cuenta, cobro, key, diaCfdi)
              || _cobroGlobalYaContabilizado(cuenta, cobro, diaCfdi),
          });
        }
      }
      // Si el ticket de esta cuenta se facturó en varias facturas distintas
      // (ver `facturasPorTicket` arriba), el cobro se reparte proporcional
      // al `total` de cada una — en vez de irse completo a la única factura
      // que el ERP marca como dueña (`key`), dejando a las demás sin cobro.
      const ticketKeyCuenta = `${cuenta.serieVenta}|${cuenta.folioVenta}`;
      const facturasCompartidas = facturasPorTicket.get(ticketKeyCuenta);
      const targets = (facturasCompartidas && facturasCompartidas.length > 1)
        ? facturasCompartidas
        : [{ facturaKey: key, total: 1 }];
      const totalPeso = targets.reduce((s, t) => s + t.total, 0) || targets.length;
      if (formasPago.length) {
        for (const t of targets) {
          const peso = (t.total || (totalPeso / targets.length)) / totalPeso;
          const prevFp = desglosePagoReal.get(t.facturaKey) ?? [];
          const formasPagoRepartidas = targets.length > 1
            ? formasPago.map(fp => ({ ...fp, monto: parseFloat((fp.monto * peso).toFixed(2)) }))
            : formasPago;
          desglosePagoReal.set(t.facturaKey, [...prevFp, ...formasPagoRepartidas]);
        }
      }
      if (montoPuntos > 0) {
        for (const t of targets) {
          const peso = (t.total || (totalPeso / targets.length)) / totalPeso;
          const montoRepartido = targets.length > 1 ? montoPuntos * peso : montoPuntos;
          puntosUsado.set(t.facturaKey, (puntosUsado.get(t.facturaKey) ?? 0) + montoRepartido);
        }
      }
      if (montoAnticipo > 0) {
        for (const t of targets) {
          const peso = (t.total || (totalPeso / targets.length)) / totalPeso;
          const montoRepartido = targets.length > 1 ? montoAnticipo * peso : montoAnticipo;
          anticipoUsado.set(t.facturaKey, (anticipoUsado.get(t.facturaKey) ?? 0) + montoRepartido);
        }
      }
      if (montoAnticipoApa > 0) {
        for (const t of targets) anticipoApaUsado.set(t.facturaKey, (anticipoApaUsado.get(t.facturaKey) ?? 0) + montoAnticipoApa);
      }
    }

    // Saldo a favor generado y consumido DENTRO de la misma Factura Global
    // (2026-08-14, confirmado con el usuario, caso real Atzompa DEV-055175):
    // cuando la devolución ocurre ANTES de facturar la Global (el ticket
    // vendido ese mismo día aún no tiene CFDI al cual aplicársela), el ERP no
    // puede hacer una devolución normal — genera un saldo a favor temporal en
    // su lugar. Para cuando se factura la Global (al final del día), esa
    // devolución YA está reflejada: el ticket que la generó entra a la
    // Global con su monto NETO (post-devolución), no el original. Si ESE
    // MISMO ticket usa su propio saldo, restarla de nuevo aquí sería una
    // doble resta — el monto de la factura ya viene sin ese dinero contado.
    // OJO (2026-08-19, caso real confirmado: C0-260800403 generó DEV-056086
    // $89.15, usado en C0-260800431 $85.36 — TICKETS DISTINTOS dentro de la
    // misma Global de 200+ tickets): el neteo "monto NETO post-devolución"
    // solo aplica a la propia línea del ticket que generó el saldo — no a
    // cualquier OTRO ticket de la misma Global que después lo use. El cobro
    // real de ese otro ticket ya excluye ese monto (filtro "saldo a favor" en
    // formasPago, línea ~735) y nadie más lo resta, así que ese dinero
    // desaparecía del split de Cargo por completo. La clave para decidir
    // "ya viene neto" debe ser la VENTA (ticket) que generó el saldo, NO la
    // Factura Global completa — solo se excluye cuando el mismo ticket generó
    // Y usó su propio saldo. Para distinguir del caso normal (SF generado por
    // una Devolución de un día/factura ANTERIOR — ahí sí hay que restar,
    // confirmado con datos reales de la factura E0-092), se arma primero un
    // mapa `marcador → venta (ticket) que lo generó` recorriendo TODOS los
    // `saldosFavorGenerados` del batch.
    const _ventaGeneradoraPorMarcador = new Map();
    for (const cuenta of resultadosSaldos) {
      const ventaGenKey = `${cuenta.serieVenta}|${cuenta.folioVenta}`;
      for (const gen of (cuenta.saldosFavorGenerados ?? [])) {
        const marcador = `${(gen.serieOrigen ?? '').toUpperCase()}|${gen.folioOrigen ?? ''}`;
        _ventaGeneradoraPorMarcador.set(marcador, ventaGenKey);
      }
    }

    for (const cuenta of resultadosSaldos) {
      // Mismo criterio que arriba — agrupar por la factura real, no por el ticket.
      const key = `${cuenta.serieFactura || cuenta.serieVenta}|${cuenta.folioFactura || cuenta.folioVenta}`;
      const diaCfdi = diaCfdiPorClave.get(key);
      const ventaConsumidora = `${cuenta.serieVenta}|${cuenta.folioVenta}`;
      const usados = (cuenta.saldosFavorUsados ?? [])
        // A diferencia del filtro de `resultadosAlmacen` (línea ~1050), aquí
        // NO se exime por `_viaTicketPropio` — confirmado con el usuario
        // 2026-09-10: cuando el uso real cae en un día distinto al de la
        // factura (factura tardía), el SF usado debe mostrarse en el día
        // REAL del uso (ver `_sfUsadoAntesDeFacturarPorCentro`, mecanismo
        // independiente, mismo patrón que `_cobrosSinFacturaPorCentro` para
        // Efectivo), no en el día de la factura — mostrarlo aquí TAMBIÉN
        // sería contarlo dos veces entre ambos días.
        .filter(u => {
          if (diaCfdi) return _diaMx(u.fecha) === diaCfdi;
          // Factura huérfana — ver comentario en `diaGenDesde` arriba: usa el
          // rango de esta generación en vez de dejar pasar cualquier día.
          const diaUso = _diaMx(u.fecha);
          return !!diaUso && (!diaGenDesde || diaUso >= diaGenDesde) && (!diaGenHasta || diaUso <= diaGenHasta);
        })
        // Excluir SOLO el autoconsumo real (mismo ticket genera y usa su
        // propio saldo) — ver comentario arriba. Si el marcador no se
        // encuentra (Devolución con su propio CFDI, caso normal) o el ticket
        // que lo generó es DISTINTO al que lo usa, sí se resta.
        .filter(u => _ventaGeneradoraPorMarcador.get(`${(u.serieOrigen ?? '').toUpperCase()}|${u.folioOrigen ?? ''}`) !== ventaConsumidora);
      if (!usados.length) continue;
      const monto = usados.reduce((s, u) => s + (Math.abs(Number(u.montoUsado)) || 0), 0);
      if (monto <= 0) continue;

      // PPD y "por facturar" (2026-09-11, caso real CATEDRAL RESTAURANTE BAR,
      // Hidalgo 4-sep-2026, confirmado con el usuario): si la venta
      // CONSUMIDORA de este saldo (`cuenta.serieVenta/folioVenta`) sigue
      // siendo, según /cuentas-pendientes, una cuenta tipoPago='PPD' con
      // nombreTipoMovimiento='POR FACTURAR', esta porción del saldo a favor
      // NO se contabiliza como Cargo Especial normal — se lista aparte
      // (informativo) hasta que esa venta tenga su propia factura real.
      // Consulta acotada a 30 días desde `cuenta.fechaCreacion` (límite del
      // ERP es 31 días) — si falla, no hay fecha, o el ERP no regresa nada,
      // se asume que NO aplica (nunca oculta una línea real por error, mismo
      // criterio que el resto de las consultas opcionales de esta función).
      let esPpdPorFacturar = false;
      let cuentaPpdInfo = null;
      if (cuenta.serieVenta && cuenta.folioVenta && cuenta.fechaCreacion) {
        try {
          const fCreacion = new Date(cuenta.fechaCreacion);
          const fHastaPpd = new Date(fCreacion.getTime() + 30 * 24 * 3600 * 1000);
          const resultadoPpd = await sincronizarCuentasPendientes({
            serieExterna: cuenta.serieVenta, folioExterno: cuenta.folioVenta,
            fechaDesde: fCreacion.toISOString(), fechaHasta: fHastaPpd.toISOString(),
          });
          cuentaPpdInfo = (resultadoPpd?.raw ?? []).find(
            c => c.serieExterna === cuenta.serieVenta && String(c.folioExterno) === String(cuenta.folioVenta),
          ) ?? null;
          esPpdPorFacturar = !!(cuentaPpdInfo
            && cuentaPpdInfo.tipoPago === 'PPD'
            // Desde el 12-nov Kore manda "CONSIGNACION" en vez de "POR FACTURAR"
            // (2026-11-13, confirmado con el usuario) — se aceptan los dos.
            && esEstatusPorFacturar(cuentaPpdInfo.nombreTipoMovimiento));
        } catch (err) {
          const { logger } = require('../../../shared/utils/logger');
          logger.warn(`[PolizaGen] Consulta PPD-por-facturar (${cuenta.serieVenta}-${cuenta.folioVenta}) falló, se ignora: ${err.message}`);
        }
      }
      if (esPpdPorFacturar) {
        movimientosPpdPorFacturar.push({
          nombreCliente:  (cuentaPpdInfo.nombrePersona ?? '').trim() || 'CLIENTE NO IDENTIFICADO',
          serie:          cuenta.serieVenta,
          folio:          cuenta.folioVenta,
          montoSFAplicado: Math.round(monto * 100) / 100,
          totalVenta:     cuentaPpdInfo.total ?? null,
          fechaVenta:     cuentaPpdInfo.fechaCreacion ?? cuenta.fechaCreacion ?? null,
          fechaAplicacion: usados[0]?.fecha ?? null,
          origenSaldo:    usados.map(u => [u.serieOrigen, u.folioOrigen].filter(Boolean).join('-')).filter(Boolean).join(', ') || null,
        });
        continue;
      }

      const prevSF = saldoFavorUsado.get(key);
      saldoFavorUsado.set(key, {
        monto: (prevSF?.monto ?? 0) + monto,
        // `serieVenta`/`folioVenta`: la VENTA que generó el saldo (no el
        // marcador DEV/CAC) — para SF visible (periodo anterior), la columna
        // C debe mostrar esta referencia real de venta, no el marcador
        // (confirmado con el usuario 2026-08-18: DEV-055991/CAC-075406 no son
        // "serie y folio" auditables en cajas, la venta real sí lo es).
        detalle: [...(prevSF?.detalle ?? []), ...usados.map(u => ({
          serieOrigen: u.serieOrigen ?? null, folioOrigen: u.folioOrigen ?? null,
          monto: Math.abs(Number(u.montoUsado)) || 0,
          ventaSerie: u.serieVenta ?? null, ventaFolio: u.folioVenta ?? null,
          // Venta CONSUMIDORA (ticket que usó el saldo, no el que lo generó) y
          // fecha exacta del uso — sirven solo para encontrar el `uso` correcto
          // dentro de `gen.usos[]` al consultar por la venta origen abajo
          // (`saldoSobrante`). Nunca se exponen fuera de esta función.
          _consumidoraSerie: cuenta.serieVenta ?? null, _consumidoraFolio: cuenta.folioVenta ?? null,
          // Saldo que le queda al cliente de ESTE origen después de este uso.
          // El ERP NO manda este dato en `saldosFavorUsados[]` (confirmado
          // 2026-09-01 con datos reales) — solo viene en
          // `saldosFavorGenerados[].usos[].montoSobrante` de la VENTA QUE
          // GENERÓ el saldo. Se completa más abajo con una consulta extra por
          // esa venta origen. Puramente informativo: no afecta el `debe` real
          // de la línea de Cargo — solo se usa para anotar "(saldo disponible:
          // $X)" en el concepto cuando queda un remanente (ver `emitirLineaSF`
          // en cfdi-mapping.service.js).
          saldoSobrante: null,
        }))],
      });
    }

    // Completar `saldoSobrante`: consulta extra por cada venta ORIGEN distinta
    // encontrada arriba (no la consumidora) para leer `usos[].montoSobrante` —
    // ver comentario en el bucle de arriba sobre por qué no viene directo en
    // `saldosFavorUsados[]`.
    const origenesAConsultar = new Map();
    for (const { detalle } of saldoFavorUsado.values()) {
      for (const d of detalle) {
        if (d.ventaSerie && d.ventaFolio) {
          origenesAConsultar.set(`${d.ventaSerie}|${d.ventaFolio}`, { serie: d.ventaSerie, folio: d.ventaFolio });
        }
      }
    }
    if (origenesAConsultar.size > 0) {
      const paresOrigen = [...origenesAConsultar.values()];
      const usosPorMarcador = new Map(); // "SERIEORIGEN|folioOrigen" -> usos[]
      const LOTE_ORIGEN = 150;
      for (let i = 0; i < paresOrigen.length; i += LOTE_ORIGEN) {
        const lote = paresOrigen.slice(i, i + LOTE_ORIGEN);
        const cuentasOrigen = await obtenerSaldosFavor({ rfc, series: lote.map(p => p.serie), folios: lote.map(p => p.folio) });
        for (const cuentaOrigen of cuentasOrigen) {
          for (const gen of (cuentaOrigen.saldosFavorGenerados ?? [])) {
            usosPorMarcador.set(`${(gen.serieOrigen ?? '').toUpperCase()}|${gen.folioOrigen ?? ''}`, gen.usos ?? []);
          }
        }
      }
      for (const entry of saldoFavorUsado.values()) {
        entry.detalle = entry.detalle.map((d) => {
          const usosOrigen = usosPorMarcador.get(`${(d.serieOrigen ?? '').toUpperCase()}|${d.folioOrigen ?? ''}`);
          if (!usosOrigen) return d;
          const usoMatch = usosOrigen.find(u => u.serieVenta === d._consumidoraSerie && u.folioVenta === d._consumidoraFolio
            && Math.abs((Math.abs(Number(u.montoUsado)) || 0) - d.monto) < 0.01);
          if (!usoMatch) return d;
          return { ...d, saldoSobrante: Number.isFinite(Number(usoMatch.montoSobrante)) ? Number(usoMatch.montoSobrante) : null };
        });
      }
    }
  }

  // Cobros de series ajenas cobrados FÍSICAMENTE en este centro (camino "por
  // centro", 2026-08-15): el endpoint devuelve cuentas cuya serieFactura/
  // folioFactura pertenece a otra sucursal (ej. D0|260800038) pero el cobro
  // fue físicamente en centroPropioClave. Esas entradas ya pasaron el filtro
  // de claveCentro (línea 588) — el cobro SÍ fue aquí — pero su clave no
  // coincide con ningún CFDI del batch, así que quedan en desglosePagoReal
  // sin usarse. Se recogen aquí como `cobrosCobradoraDirecta` para que el
  // generator pueda generar el Cargo+Abono de cobradora sin necesitar la cola
  // (`CobroSucursalPendiente`) ni esperar que la sucursal vendedora genere
  // primero. Solo aplica en el camino "por centro" — en el fallback por
  // serie/folio este caso nunca puede ocurrir (las cuentas foráneas no se
  // consultan).
  //
  // OJO: se itera `resultadosAlmacen` directamente (no `desglosePagoReal`)
  // para poder filtrar por fecha de cobro. La ventana ±1 día del endpoint
  // existe para facturas PROPIAS con facturación diferida — un cobro ajeno
  // debe ir en la póliza del día en que físicamente se cobró (cobro.fecha),
  // sin tolerancia adicional. Sin este filtro, cobros reales del día anterior
  // o siguiente (presentes en la ventana ampliada) aparecían en la póliza
  // incorrecta (caso real 2026-08-15: G1|260800010 del 6-ago en la póliza
  // del 5-ago, G1|260800005 del 4-ago idem, misma causa).
  let cobrosCobradoraDirecta = [];
  if (usoCaminoPorCentro) {
    // Derivar el prefijo de periodo del batch y el día exacto de la poliza.
    let folioPrefijoBatch = null;
    let diaPoliza = fechaDesde ? _diaMx(fechaDesde.toISOString()) : null;
    if (diaCfdiPorClave.size > 0) {
      const primeraClaveDelBatch = diaCfdiPorClave.keys().next().value;
      const folioDelBatch = primeraClaveDelBatch?.split('|')[1];
      folioPrefijoBatch = folioDelBatch?.substring(0, 4) ?? null; // "2608"
      if (!diaPoliza) diaPoliza = diaCfdiPorClave.get(primeraClaveDelBatch) ?? null;
    }

    for (const cuenta of resultadosAlmacen) {
      const serie = cuenta.serieFactura || cuenta.serieVenta;
      const folio = String(cuenta.folioFactura || cuenta.folioVenta || '');
      const k    = `${serie}|${folio}`;
      if (!serie || diaCfdiPorClave.has(k)) continue;                        // propio del batch
      if (serie === centroPropioClave) continue;                              // mismo centro
      if (folioPrefijoBatch && !folio.startsWith(folioPrefijoBatch)) continue; // periodo distinto

      for (const cobro of (cuenta.cobros ?? [])) {
        // Filtro de fecha estricto (diffDias > 0, sin tolerancia): el cobro
        // ajeno pertenece a la póliza del día en que se cobró físicamente, no
        // a la del CFDI de otra sucursal — la tolerancia ±1 no aplica aquí.
        if (diaPoliza) {
          const diffDias = _diferenciaDiasMx(cobro.fecha, diaPoliza);
          if (diffDias === null || diffDias > 0) continue;
        }
        if (centroPropioClave && cobro.claveCentro && cobro.claveCentro !== centroPropioClave) continue;
        const origen = (cobro.serieOrigen ?? '').toUpperCase();
        // 'APS'/'MIS' se aceptan aquí igual que arriba (ver comentarios
        // 2026-08-20 en el loop de `desglosePagoReal`) — dinero real
        // (mixto con SF en el caso de APS, venta miscelánea en el caso de
        // MIS), a diferencia de 'APA' que es solo un espejo.
        // 'CCE' (Cobro Contra Entrega): dinero real, se trata igual que cualquier
        // otro cobro según la caja donde se hizo (`claveCentro`) — ver
        // comentario 2026-09-23 en `_prefetchAjustesFacturaPropia`.
        // MIS se ignora desde 2026-11-09 (pedido del usuario).
        if (origen !== 'APS' && origen !== 'CCE' && !SERIES_CON_AUTH.includes(origen)) continue;
        for (const fp of (cobro.formasPago ?? [])) {
          if (/puntos|saldo\s*a\s*favor/i.test(fp.nombre ?? '')) continue;
          // "ANTICIPO" — mismo criterio que `desglosePagoReal` (línea ~1175)
          // y `_cobrosSinFacturaPorCentro` (línea ~2793): claveSat='30' igual
          // que "SALDO A FAVOR" pero texto distinto; sin este filtro, un
          // cobro cruzado de sucursal pagado con aplicación de anticipo se
          // contaría como Cargo real (Efectivo/Tarjeta) cuando el dinero ya
          // se reconoció al crearse el anticipo.
          if (/anticipo/i.test(fp.nombre ?? '')) continue;
          const monto = (cobro.formasPago.length === 1 && cobro.monto != null)
            ? Math.abs(Number(cobro.monto) || 0)
            : (Number(fp.monto) || 0);
          if (monto <= 0) continue;
          // `claveFac` (serieFactura|folioFactura) es SOLO para resolver el CFDI
          // en Mongo (que indexa por folio SAT) — el texto que se le muestra al
          // contador (concepto) debe usar el documento relacionado real
          // (serieVenta/folioVenta, "serie y folio interno" auditable en cajas),
          // nunca el folio de la factura (confirmado con el usuario 2026-08-17:
          // mostrar el folio de factura llevaba a buscar un ticket equivocado en
          // Kore y comparar contra un saldo que no correspondía).
          const serFolTicket = `${cuenta.serieVenta || serie}-${cuenta.folioVenta ? String(cuenta.folioVenta) : folio}`;
          if (process.env.DEBUG_COS_TICKET && serFolTicket.includes(process.env.DEBUG_COS_TICKET)) {
            console.warn(`[DEBUG_COS_PUSH] claveFac=${k} serFolTicket=${serFolTicket} monto=${monto} claveSat=${fp.claveSat} folioOrigen=${cobro.folioOrigen}`);
          }
          cobrosCobradoraDirecta.push({ claveSat: (fp.claveSat ?? '').trim() || null, monto, claveFac: k, serFolTicket, folioOrigen: cobro.folioOrigen ?? null });
        }
      }
    }

    // Enriquecer con nombre del receptor buscando en MongoDB por serie+folio
    if (cobrosCobradoraDirecta.length > 0) {
      const clavesUnicas = [...new Set(cobrosCobradoraDirecta.map(c => c.claveFac))];
      const serFolPairs = clavesUnicas.map(cv => { const [s, f] = cv.split('|'); return { serie: s, folio: f }; });
      const cfdisFac = await CFDI.find(
        { $or: serFolPairs },
        { serie: 1, folio: 1, 'receptor.nombre': 1, uuid: 1, metodoPago: 1 },
      ).lean();
      // OJO: la colección CFDI puede tener MÁS DE UN documento para el mismo
      // uuid/serie/folio (un "stub" incompleto sincronizado antes que el CFDI
      // completo, confirmado con el usuario 2026-08-17: caso real FILEMON
      // A0-260801889, dos documentos con el mismo uuid, uno sin `metodoPago`).
      // Un Map normal se queda con el ÚLTIMO valor visto sin importar cuál —
      // si el stub llega después, pisa el PPD real con `null` y el filtro de
      // abajo nunca lo detecta. Se recorre a mano prefiriendo SIEMPRE el
      // documento que sí trae el dato, sin importar el orden que regrese Mongo.
      const nombrePorClave     = new Map();
      const uuidPorClave       = new Map();
      const metodoPagoPorClave = new Map();
      for (const c of cfdisFac) {
        const key = `${c.serie}|${c.folio}`;
        if (c.receptor?.nombre) nombrePorClave.set(key, c.receptor.nombre);
        else if (!nombrePorClave.has(key)) nombrePorClave.set(key, null);
        if (c.uuid) uuidPorClave.set(key, c.uuid);
        else if (!uuidPorClave.has(key)) uuidPorClave.set(key, null);
        if (c.metodoPago) metodoPagoPorClave.set(key, c.metodoPago);
        else if (!metodoPagoPorClave.has(key)) metodoPagoPorClave.set(key, null);
      }
      for (const entry of cobrosCobradoraDirecta) {
        entry.nombre    = nombrePorClave.get(entry.claveFac) ?? null;
        entry.cfdiUuid  = uuidPorClave.get(entry.claveFac)   ?? null;
      }
      // PPD (Crédito): el cierre de esta CxC es responsabilidad exclusiva de
      // Cobranza, nunca de Ingreso — mismo criterio que `esPPD` en
      // cobros-sucursal-puente.service.js (confirmado con el usuario
      // 2026-08-05). Este camino ("por centro", 2026-08-15) no tenía el
      // filtro y dejaba pasar cobros de facturas PPD (confirmado con el
      // usuario 2026-08-17).
      cobrosCobradoraDirecta = cobrosCobradoraDirecta.filter(
        entry => metodoPagoPorClave.get(entry.claveFac) !== 'PPD',
      );
    }
  }

  // Saldo a favor usado, confirmado por el ERP, cuya factura consumidora
  // (`facturaKey`) no está en este batch — ver comentario en `clavesConCfdi`
  // arriba. Se expone aparte (nunca se mezcla en `saldoFavorUsado`, que sigue
  // siendo SOLO lo que el loop por-factura puede consultar) para que el
  // caller decida cómo mostrarlo sin un CFDI real detrás (solo serie/folio,
  // sin nombre de cliente ni UUID).
  //
  // Solo facturas consumidoras de ESTA sucursal (serie de `facturaKey` =
  // `centroPropioClave`): `/saldos-favor` por centro también regresa usos
  // del saldo en OTRA sucursal, cuya factura nunca va a estar en este batch
  // aunque sí esté sincronizada — se contaba dos veces, en la póliza de la
  // sucursal que cobró (correcto) y aquí sin contrapartida (bug real
  // 2026-09-24, Ferrocarril 18-sep póliza 909: saldos de F0-260800614 y
  // F0-251100167 usados en Atzompa E0-260901756/751, ya en la póliza 764).
  const esFacturaDeEsteCentro = (facturaKey) =>
    !centroPropioClave || String(facturaKey).split('|')[0] === centroPropioClave;
  const saldoFavorUsadoSinFactura = [...saldoFavorUsado.entries()]
    .filter(([facturaKey]) => !clavesConCfdi.has(facturaKey) && esFacturaDeEsteCentro(facturaKey))
    .map(([facturaKey, { monto, detalle }]) => ({ facturaKey, monto, detalle }));

  // Mismo hueco que `saldoFavorUsadoSinFactura`, pero para Puntos/Club
  // Tuberos: la línea consolidada de Puntos (ver `puntosAcumuladosProp`/
  // `Guard`) ya no necesita nombre de cliente ni UUID (usa un concepto
  // genérico por sucursal, "CLIENTE DE MOSTRADOR SUC. X"), así que aquí basta
  // con el monto total — el caller lo suma directo al acumulado de su propio
  // centro (confirmado con el usuario 2026-09-18, mismo caso real
  // H0-260900441/Tehuantepec).
  const puntosUsadoSinFactura = [...puntosUsado.entries()]
    .filter(([facturaKey]) => !clavesConCfdi.has(facturaKey) && esFacturaDeEsteCentro(facturaKey))
    .reduce((s, [, monto]) => s + (Number(monto) || 0), 0);

  return { desglosePagoReal, puntosUsado, saldoFavorUsado, anticipoUsado, anticipoApaUsado, cobrosCobradoraDirecta, usoCaminoPorCentro, atribuidoOtraFacturaMap, movimientosPpdPorFacturar, saldoFavorUsadoSinFactura, puntosUsadoSinFactura };
}

/**
 * Para cada CFDI tipo P (Complemento de Pago), extrae de
 * `complementoPago.pagos[].doctosRelacionados[]` la serie/folio/monto de
 * CADA factura que ese Pago liquida (`doctosPorUuid`, indexado por el UUID
 * del propio Pago) — consumido por `cfdiToMovimientos` (`context.doctosPago`)
 * para partir TANTO el Cargo como el Abono (columna H) en un asiento completo
 * POR FACTURA liquidada, con concepto "{cliente} / {serie}-{folio de esa
 * factura}" en vez de una sola línea agregada con el concepto genérico del
 * Pago completo (confirmado con el usuario 2026-08-11 — solo aplica a Pagos,
 * nunca a Ingreso/Egreso).
 *
 * Cada documento trae también su propio `montoSF` — lo consultado en
 * `/desgloses-cobro/saldos-favor` (mismo endpoint que
 * `_prefetchAjustesFacturaPropia` usa para tipo I) por la serie/folio de ESA
 * factura específica, para saber si esa liquidación puntual se pagó (parcial
 * o totalmente) con saldo a favor del cliente. A diferencia de tipo I, aquí
 * NO se fusiona en el mapa agregado de `esCasoAjusteSFPuntos` — cada factura
 * necesita su propio Cargo a Anticipos Otros individual, no uno agregado por
 * todo el Pago (confirmado con el usuario 2026-08-11, corrigiendo el diseño
 * inicial de esta función que sí agregaba por Pago).
 *
 * Simplificación consciente (confirmado con el usuario 2026-08-11): a
 * diferencia de `_prefetchAjustesFacturaPropia`, NO filtra por día ni
 * prorratea retenciones de IVA/ISR — un Pago PPD casi siempre ocurre días
 * después de la venta que liquida, así que filtrar por el día de la factura
 * descartaría el uso real; y este cliente no maneja Pagos con retención en la
 * práctica. Si eso cambia, hay que revisar ambos puntos.
 */
async function _prefetchDoctosPago(cfdiConRegla, rfc) {
  const pagos = cfdiConRegla.filter(({ cfdi }) => cfdi.tipoDeComprobante === 'P');
  const doctosPorUuid   = new Map(); // uuid del Pago → [{ serie, folio, monto }]
  const paresVistos     = new Map(); // `${serie}|${folio}` → { serie, folio } (dedup entre Pagos)
  const fechaPagoPorUuid = new Map(); // uuid del Pago → cfdi.fecha (para filtrar el desglose real por día)

  for (const { cfdi } of pagos) {
    fechaPagoPorUuid.set(cfdi.uuid, cfdi.fecha ?? null);
    const doctos = [];
    for (const pago of (cfdi.complementoPago?.pagos ?? [])) {
      for (const dr of (pago.doctosRelacionados ?? [])) {
        const serie = dr.serie ?? null;
        const folio = dr.folio ?? null;
        const monto = Number(dr.impPagado ?? 0);
        if (!serie || !folio || monto <= 0) continue;
        // IVA de ESTE doctoRelacionado — mismo cálculo que el agregado de
        // `iva` en cfdiToMovimientos (líneas ~558-565), pero por documento en
        // vez de sumado para todo el Pago, para poder partir el swap "IVA
        // cobrado" (Debe cuentaIvaPPD / Haber cuentaIva) por factura.
        const ivaDoc = (dr.trasladosDR ?? [])
          .filter(t => (t.impuesto || t.Impuesto || '') === '002' && Number(t.tasaOCuota ?? t.TasaOCuota ?? 0) > 0)
          .reduce((s, t) => s + Number(t.importe || t.importeDR || t.ImporteDR || 0), 0);
        doctos.push({ serie, folio, monto, montoSF: 0, ivaDoc, desglosePagoReal: [] });
        paresVistos.set(`${serie}|${folio}`, { serie, folio });
      }
    }
    if (doctos.length > 0 && cfdi.uuid) doctosPorUuid.set(cfdi.uuid, doctos);
  }

  if (paresVistos.size === 0) return { doctosPorUuid };

  const pares = [...paresVistos.values()];
  const LOTE  = 150;
  const saldoFavorPorFactura = new Map(); // `${serie}|${folio}` de la factura → monto usado
  // Cobros CRUDOS (sin sumar todavía) de `/desgloses-cobro/almacen` por
  // factura — una misma factura PPD puede recibir VARIOS pagos parciales en
  // fechas distintas, cada uno su propio Complemento de Pago; este endpoint
  // se consulta por serie/folio de la FACTURA (no del Pago), así que devuelve
  // el HISTORIAL COMPLETO de cobros de esa factura, no solo el de HOY. Filtrar
  // por fecha (abajo, contra `cfdi.fecha` de CADA Pago) es obligatorio — sin
  // esto, un Pago que liquida el remanente de una factura con pagos previos
  // se queda con el desglose acumulado de TODOS los pagos anteriores también,
  // desbalanceando el asiento (bug real 2026-09-01, detectado en testnumo:
  // "ASIENTO DESBALANCEADO" con diferencias de hasta 8x el monto real).
  const cobrosCrudosPorFactura = new Map(); // `${serie}|${folio}` → cobro[] (con su `fecha` propia)
  for (let i = 0; i < pares.length; i += LOTE) {
    const lote = pares.slice(i, i + LOTE);
    const [resultadoSF, resultadoAlmacen] = await Promise.all([
      obtenerSaldosFavor({ rfc, series: lote.map(p => p.serie), folios: lote.map(p => p.folio) }),
      obtenerDesglosesCobroAlmacen({ rfc, series: lote.map(p => p.serie), folios: lote.map(p => p.folio) }),
    ]);
    for (const cuenta of resultadoSF) {
      const usados = cuenta.saldosFavorUsados ?? [];
      if (!usados.length) continue;
      const monto = usados.reduce((s, u) => s + (Math.abs(Number(u.montoUsado)) || 0), 0);
      if (monto > 0) saldoFavorPorFactura.set(`${cuenta.serieVenta}|${cuenta.folioVenta}`, monto);
    }
    for (const cuenta of resultadoAlmacen) {
      const key = `${cuenta.serieVenta}|${cuenta.folioVenta}`;
      const cobros = cuenta.cobros ?? [];
      if (!cobros.length) continue;
      cobrosCrudosPorFactura.set(key, [...(cobrosCrudosPorFactura.get(key) ?? []), ...cobros]);
    }
  }

  // Extrae `[{monto, claveSat}]` de los `cobros[]` de una factura, quedándose
  // SOLO con los del mismo día calendario (México) que el Pago que se está
  // procesando — mismo criterio de fecha que `_diaMx`/`_diferenciaDiasMx`
  // (arriba, usadas por Ingreso), tolerancia 0 (a diferencia de Ingreso, que
  // tolera ±1 día por facturación diferida: aquí no hay ese desfase, el cobro
  // y el Pago son el mismo evento).
  const extraerFormasPagoDelDia = (cobros, fechaPago) => {
    const diaPago = _diaMx(fechaPago);
    const formasPago = [];
    for (const cobro of cobros) {
      if (diaPago && _diferenciaDiasMx(cobro.fecha, diaPago) !== 0) continue;
      const cobrosFormaPago = cobro.formasPago ?? [];
      for (const fp of cobrosFormaPago) {
        // Mismo criterio de texto que `_prefetchAjustesFacturaPropia`:
        // Puntos/Saldo a favor/Anticipo no son dinero nuevo cobrado hoy — se
        // excluyen para no confundirlos con Efectivo/Bancos real.
        if (/puntos/i.test(fp.nombre ?? '')) continue;
        if (/saldo\s*a\s*favor/i.test(fp.nombre ?? '')) continue;
        if (/anticipo/i.test(fp.nombre ?? '')) continue;
        // Mismo ajuste que `_prefetchAjustesFacturaPropia` (bug del ERP:
        // `formasPago[].monto` repite el total del pago en cada ticket
        // afectado cuando un cobro cierra varios tickets desiguales) —
        // `cobro.monto` sí trae el monto real cuando solo hay una forma de
        // pago en ese cobro.
        const monto = (cobrosFormaPago.length === 1 && cobro.monto != null)
          ? Math.abs(Number(cobro.monto) || 0)
          : (Number(fp.monto) || 0);
        if (monto > 0) formasPago.push({ monto, claveSat: (fp.claveSat ?? '').trim() || null });
      }
    }
    return formasPago;
  };

  for (const [uuid, doctos] of doctosPorUuid.entries()) {
    const fechaPago = fechaPagoPorUuid.get(uuid);
    for (const d of doctos) {
      const sf = saldoFavorPorFactura.get(`${d.serie}|${d.folio}`);
      if (sf > 0) d.montoSF = sf;
      const cobrosCrudos = cobrosCrudosPorFactura.get(`${d.serie}|${d.folio}`) ?? [];
      d.desglosePagoReal = extraerFormasPagoDelDia(cobrosCrudos, fechaPago);
    }
  }

  return { doctosPorUuid };
}

/**
 * Fallback estructural al guard de `origenesConvertidosAAnticipo` (ver
 * `_prefetchCuentasPendientesAnticipo`): ese guard depende de que
 * `/cuentas-pendientes` SIGA reportando la `anotacion` de conversión
 * SF→Anticipo, pero ese endpoint solo lista saldos PENDIENTES — en cuanto
 * Kore liquida el Anticipo (normalmente en pocos días), la `anotacion`
 * desaparece de la API para siempre y el guard queda ciego (caso real
 * confirmado 2026-09-07, Reforma, JOSE IRAN SUAREZ LINARES/DEV-057088: 5
 * días después de detectado, `/cuentas-pendientes` con ventana amplia y
 * completitud confirmada ya NO traía ningún registro con ese folio).
 *
 * Como respaldo, se compara el monto (tolerancia $0.01, igual que
 * `_resolverReferenciaOpaPorMonto`) y la fecha (±5 días, misma ventana) de
 * ESTA Cancelación/Devolución contra los CFDIs que RECIBEN un Anticipo
 * (Reg 22/22A — `cuentaAbono === CODIGO_CUENTA_ANTICIPOS_CLIENTES`) ya
 * clasificados en este mismo lote, del MISMO cliente (rfc) — estos datos
 * salen de nuestra propia consulta de CFDIs (`cfdiConRegla`), nunca
 * desaparecen del ERP como sí le pasa a `/cuentas-pendientes`.
 */
function _esConversionAAnticipoPorMonto(cfdi, montoPropio, anticiposClasificados) {
  if (!montoPropio || !anticiposClasificados?.length) return false;
  const rfcCliente = (cfdi.receptor?.rfc || '').toUpperCase();
  const fechaCfdi = cfdi.fecha ? new Date(cfdi.fecha).getTime() : null;
  const VENTANA_MS = 5 * 24 * 3600 * 1000;
  return anticiposClasificados.some(a => {
    if (Math.abs((Number(a.total) || 0) - montoPropio) >= 0.01) return false;
    if (rfcCliente && (a.receptor?.rfc || '').toUpperCase() !== rfcCliente) return false;
    if (fechaCfdi && a.fecha) {
      const diff = Math.abs(new Date(a.fecha).getTime() - fechaCfdi);
      if (diff > VENTANA_MS) return false;
    }
    return true;
  });
}

/**
 * Redirige las cuentas de una NC Egreso/Aplicación de Anticipo (Reg TO-EGR/
 * Reg 23) cuando la venta que referencia ya se saldó 100% con Anticipo vía
 * el mecanismo "cierre OPA" (ver `ventasConAnticipoRedirigido` en
 * `generarPropuesta`/`generarYGuardar`) — en ese caso la venta NUNCA tuvo
 * saldo en Clientes que cancelar (su Cargo se sustituyó por Cargo Anticipos
 * +IVA-anticipo), así que las cuentas normales de la regla (Cargo Anticipos
 * otra vez / Abono Clientes) duplicarían el Cargo a Anticipos y dejarían un
 * Abono a Clientes sin ninguna contraparte (confirmado con datos reales de
 * Postgres, caso CONSTRUCASA 2026-09-07: Anticipos debitada 2 veces por el
 * mismo monto, Clientes con abono huérfano de $3,827.37).
 *
 * Se REVIERTE la venta en su lugar — confirmado con el usuario: Cargo
 * Devoluciones s/Ventas (mismo monto que iba a Anticipos) / Abono Anticipos
 * + IVA-anticipo (reinstala el MISMO pasivo que "cierre OPA" ya había
 * cancelado). La línea de IVA de la regla (cuentaIva, ej. 2104010001) se
 * deja intacta — sigue siendo la reversión correcta del IVA definitivo.
 * Muta `movs` in-place; no-op si no encuentra las líneas esperadas (Cargo
 * a `rule.cuentaCargo` + Abono a `rule.cuentaAbono`).
 */
function _redirigirEgresoAnticipoSaldado(movs, rule, cuentaMap) {
  const cargoAnticipo = movs.find(m => m.cuentaId === cuentaMap[rule?.cuentaCargo] && Number(m.debe) > 0);
  const abonoClientes = movs.find(m => m.cuentaId === cuentaMap[rule?.cuentaAbono] && Number(m.haber) > 0);
  if (!cargoAnticipo || !abonoClientes) return;
  const cargoIva = movs.find(m => m.cuentaId === cuentaMap[rule?.cuentaIva] && Number(m.debe) > 0);
  const ivaMonto = Number(cargoIva?.debe) || 0;
  const subtotalMonto = Math.round(((Number(abonoClientes.haber) || 0) - ivaMonto) * 100) / 100;
  cargoAnticipo.cuentaId = cuentaMap[CODIGO_CUENTA_DEVOLUCIONES] ?? cargoAnticipo.cuentaId;
  abonoClientes.cuentaId = cuentaMap[CODIGO_CUENTA_ANTICIPOS_CLIENTES] ?? abonoClientes.cuentaId;
  abonoClientes.haber = subtotalMonto;
  // poliza.service.js (`bloquesAjustesContado`/`moverAjustesAlFinal`) oculta
  // por convención el Cargo de cualquier NC categoría "anticipo" (para no
  // duplicar visualmente el Cargo de la venta, confirmado 2026-08-27) —
  // excepto las líneas marcadas `REGLAS_MEZCLADAS_CON_VENTAS` (hoy 'OPA',
  // ahora también 'OPA-REVERSION'). Sin este marcador, el Cargo Devoluciones
  // +IVA de ESTE caso (una venta ya REVERSADA, no un anticipo estándar con
  // Cargo-Clientes visible en otro lado) desaparecía por completo del export
  // aunque quedó bien persistido en Postgres — confirmado con el usuario
  // 2026-09-07, caso real CONSTRUCASA (bug encontrado DESPUÉS de verificar
  // este mismo fix contra el export real, no solo contra la BD). Se usa un
  // valor NUEVO en `reglaNombre`, no el `reglaNombre` original de la regla
  // ni el literal 'OPA' — debe seguir siendo reconocible por
  // `REGLAS_MEZCLADAS_CON_VENTAS` (poliza.service.js) para la visibilidad,
  // y por `categorizarAjusteContado`/esa misma constante para la
  // categorización ('anticipo'), sin perder trazabilidad de que es una
  // reversión, no la recepción/aplicación original.
  cargoAnticipo.reglaNombre = 'OPA-REVERSION';
  if (cargoIva) cargoIva.reglaNombre = 'OPA-REVERSION';
  // Las 4 líneas de la reversión (Cargo Devoluciones+IVA / Abono Anticipos+
  // IVA-anticipo) deben quedar con el MISMO reglaNombre — antes solo se
  // renombraban las 2 de Cargo, dejando las 2 de Abono con el nombre
  // original de la regla TO-EGR ("Reg TO-EGR-16 — NC Egreso ERP 16%..."),
  // confirmado con datos reales en Postgres 2026-09-07 (póliza 695). No
  // afecta el export (el filtro de visibilidad solo mira líneas de Cargo),
  // pero mezclaba el regla_nombre de las 4 líneas de un mismo asiento.
  abonoClientes.reglaNombre = 'OPA-REVERSION';
  if (ivaMonto > 0) {
    movs.push({ ...abonoClientes, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_ANTICIPO] ?? null, haber: ivaMonto });
  }
}

/**
 * Arma las 2 líneas (Abono subtotal + Abono IVA) del saldo a favor generado
 * por una Devolución — ver `_prefetchSaldosFavorGenerados` (el monto viene
 * confirmado por el ERP, no es especulativo). Hasta 2026-08-10 estas 2 líneas
 * se dejaban deliberadamente sin ningún Cargo que las compensara (confirmado
 * con el usuario 2026-08-04: "el saldo a favor es un pasivo con saldo
 * corrido, no tiene que cuadrar el mismo día") — pero eso descuadraba el
 * asiento completo, porque el Abono normal de la Devolución (Caja por
 * identificar/Bancos/Clientes) ya contaba el mismo dinero como "salida de
 * efectivo" Y estas 2 líneas lo contaban OTRA VEZ como "pasivo nuevo". Ambas
 * cosas no pueden ser ciertas a la vez por el mismo monto. El caller (ver
 * `generarPropuesta`/`generarPolizaDesdeMovimientos`) ahora agrega una
 * tercera línea de Cargo que cierra exactamente ese Abono normal por el
 * monto que se convirtió en saldo a favor — el pasivo en sí (cuenta
 * Anticipos Otros) sigue con saldo corrido igual que antes; lo que cambia es
 * que ya no se duplica el mismo dinero dentro de ESTE asiento. Su consumo
 * futuro (cuando el saldo se aplica a otra venta) sigue sin tocarse aquí —
 * ver `usadosPorCuenta` en cobros-sucursal-puente.service.js.
 * Concepto/serie usan la VENTA que generó el saldo, no el folio propio de la
 * Devolución. Devuelve `[]` si esta Devolución no generó saldo a favor.
 *
 * Cruce de sucursal (2026-08-05): si `generado.centroProcesamiento` (dónde
 * se procesó la Devolución en sí, ver `_prefetchSaldosFavorGenerados`) existe
 * y es DISTINTO de `cc` (la sucursal dueña del CFDI), esta función NO puede
 * inyectar el asiento directo — cc es la única que puede ver este CFDI (su
 * propia serie), pero el asiento le corresponde a la otra sucursal. En vez de
 * eso, ENCOLA en `CobroSucursalPendiente` (mismo mecanismo que un cobro
 * cruzado normal) para que esa sucursal lo aplique al generar su propia
 * póliza, y regresa `[]` aquí (nada que inyectar en esta póliza — tampoco
 * hay Cargo de cierre que agregar en el caller, porque no hay líneas).
 */
async function _inyectarSaldoFavorGenerado({ cfdi, mapaGenerados, cuentaSaldoFavorId, cuentaIvaSaldoFavorId, cuentaCajaId, cuentaBancosId, cc, rfc, origenesConvertidosAAnticipo, anticiposClasificados }) {
  if (cfdi.tipoDeComprobante !== 'E' || !cuentaSaldoFavorId || !cuentaIvaSaldoFavorId) return [];
  const marcador = (cfdi.documentosRelacionados ?? [])
    .find(d => TIPO_MARCADORES_DEV.includes((d.Serie ?? '').toUpperCase()) && d.Folio);
  if (!marcador) return [];
  // Si Kore ya convirtió este mismo saldo en un Anticipo, no se vuelve a
  // inyectar como SF: sería el mismo dinero contado dos veces (caso real
  // Reforma, JOSE IRAN SUAREZ LINARES, DEV-057088 $976.23). 3 señales, de
  // más a menos confiable:
  // 1. `generado.anticipoReferencia` — NATIVO de /saldos-favor (campo
  //    `gen.anticipo`, confirmado 2026-09-08), no depende de que ningún
  //    otro endpoint siga listando el Anticipo como pendiente.
  // 2. `origenesConvertidosAAnticipo` — `anotacion` de `/cuentas-pendientes`
  //    (ver `_prefetchCuentasPendientesAnticipo`); ese endpoint PURGA el
  //    registro en cuanto se liquida, así que es una ventana de tiempo
  //    limitada (días) desde que se detecta hasta que se pierde.
  // 3. `_esConversionAAnticipoPorMonto` — heurístico monto+fecha+cliente,
  //    último respaldo si ninguna de las 2 anteriores resolvió.
  const generado = mapaGenerados.get(`${marcador.Serie}|${marcador.Folio}`);
  if (generado?.anticipoReferencia) {
    if (process.env.DEBUG_OPA_UUID) {
      console.warn(`[DEBUG_SF_ANTICIPO_GUARD_NATIVO] cfdi=${cfdi.serie}-${cfdi.folio} `
        + `suprimido, convertido a ${generado.anticipoReferencia} segun /saldos-favor`);
    }
    return [];
  }
  const _claveMarcadorSF = `${(marcador.Serie ?? '').toUpperCase()}|${marcador.Folio}`;
  if (process.env.DEBUG_OPA_UUID) {
    console.warn(`[DEBUG_SF_ANTICIPO_GUARD] cfdi=${cfdi.serie}-${cfdi.folio} claveMarcador=${_claveMarcadorSF} `
      + `enSet=${!!origenesConvertidosAAnticipo?.has(_claveMarcadorSF)} setSize=${origenesConvertidosAAnticipo?.size ?? 0}`);
  }
  if (origenesConvertidosAAnticipo?.has(_claveMarcadorSF)) return [];
  if (!generado?.monto) return [];

  // El monto real de ESTA Cancelación/Devolución es `cfdi.total` — NUNCA
  // `generado.monto` (bug real, caso Hidalgo 11-ago, venta origen
  // B0-260705994): cuando la MISMA venta origen se cancela repartida en 2+
  // CFDIs tipo E distintos (folios 260801211/212/213), `mapaGenerados` solo
  // guarda UN registro por marcador (Serie|Folio de la venta origen) con el
  // monto TOTAL generado por esa venta — cada uno de los CFDIs lo consultaba
  // y se llevaba el monto COMPLETO, restándolo (o en el caso "mismo folio"
  // de abajo, generando una línea de ajuste) 3 veces en vez de una.
  // `generado` sigue usándose para las banderas de clasificación
  // (mismoFolio/oculto/formaPagoReal/centroProcesamiento), que sí son
  // propiedades de la venta origen compartidas correctamente entre los
  // CFDIs — solo el monto en pesos debe ser el de ESTE CFDI puntual.
  // NOTA: a diferencia del intento de fix del 2026-09-02 (revertido por dar
  // resultado incorrecto en testnumo), aquí NO se toca `formaPago` en el
  // caso "mismo folio" más abajo — el usuario confirmó que Efectivo/Tarjeta
  // consolidados ($256,295.27 / $114,363.62 en el caso real) NO deben
  // moverse, así que este ajuste se queda en su línea separada, solo con el
  // monto corregido.
  // Tope: lo que Kore REALMENTE dejó como saldo a favor para este marcador
  // (`generado.montoGenerado`, suma de `saldosFavorGenerados[].monto`) — 2026-11-12,
  // caso JOSUE ISIDRO LOPEZ MARTINEZ, BON-325848 (NC A0-261102119 $329.86, CEDIS
  // 7-nov): la bonificación se aplicó directo al saldo de la venta A0-261001339
  // (RET-261103385 $329.85) y Kore solo generó $0.01 de saldo a favor, pero aquí
  // salía el total de la NC como SF (2103090001 + IVA). Mismo caso en 28 NC de
  // CEDIS de noviembre (BON/CAC aplicadas a la cuenta, Kore $0.01). Con 2+ NC del
  // mismo marcador cada una sigue llevando su propio total (≤ al generado).
  const montoGeneradoKore = Number(generado.montoGenerado) || 0;
  const montoPropio = montoGeneradoKore > 0
    ? Math.min(Number(cfdi.total) || 0, Math.round(montoGeneradoKore * 100) / 100)
    : (Number(cfdi.total) || 0);
  if (montoPropio <= 0) return [];
  // Respaldo de `_esConversionAAnticipoPorMonto` cuando `/cuentas-pendientes`
  // ya no trae la `anotacion` (ver docstring de esa función) — mismo caso
  // real que el guard de arriba, solo que detectado por monto+fecha+cliente
  // en vez de por texto libre del ERP.
  if (_esConversionAAnticipoPorMonto(cfdi, montoPropio, anticiposClasificados)) {
    if (process.env.DEBUG_OPA_UUID) {
      console.warn(`[DEBUG_SF_ANTICIPO_GUARD_MONTO] cfdi=${cfdi.serie}-${cfdi.folio} monto=${montoPropio} `
        + `suprimido por match de monto+fecha+cliente contra Anticipo clasificado`);
    }
    return [];
  }
  const subtotal = Math.round((montoPropio / 1.16) * 100) / 100;
  const iva = Math.round((montoPropio - subtotal) * 100) / 100;
  // El nombre del cliente debe ser el de la VENTA ORIGEN (generado.ventaSerie/
  // ventaFolio), NUNCA el receptor de la Devolución/NC misma (`cfdi`) — bug
  // real 2026-09-03, caso JOSUE YAIR CARMONA NORIEGA / D0-260806293: la
  // venta original SÍ tenía el cliente real capturado, pero la NC que generó
  // el saldo a favor se capturó genérica como "PUBLICO EN GENERAL" en el
  // POS, y el concepto (que muestra la referencia de la VENTA, no de la NC)
  // terminaba con un nombre que no correspondía a esa venta. Si no se
  // encuentra la venta origen, cae al receptor de la NC como antes.
  const cfdiVentaOrigen = (generado.ventaSerie && generado.ventaFolio)
    ? await CFDI.findOne(
        { 'emisor.rfc': rfc, serie: generado.ventaSerie, folio: String(generado.ventaFolio) },
        { 'receptor.nombre': 1 },
      ).lean()
    : null;
  const nombreCliente = (await _nombreClienteVentaOrigen(rfc, generado.ventaSerie, generado.ventaFolio))
    ?? cfdiVentaOrigen?.receptor?.nombre ?? cfdi.receptor?.nombre ?? 'CLIENTE NO IDENTIFICADO';
  const serieFolioVenta = [generado.ventaSerie, generado.ventaFolio].filter(Boolean).join('-') || null;
  const reglaSF = generado.oculto ? ETIQUETA_SALDO_FAVOR_OCULTO : 'SF';

  const centroReal = generado.centroProcesamiento;
  const esCruzado = !!(centroReal && (!cc || String(centroReal.id) !== String(cc.id)));
  // Siempre se sincroniza (no solo cuando hay cruce): si esta vez NO es
  // cruzado, limpia cualquier fila vieja de este folio en vez de dejarla
  // huérfana (ver `_sincronizarCobroSucursalPendiente`).
  await _sincronizarCobroSucursalPendiente({
    rfc,
    folioOrigen:          marcador.Folio,
    centroCostoIdOrigen:  cc?.id ?? null,
    centroCostoIdDestino: esCruzado ? centroReal.id : null,
    serieFolioTicket:     serieFolioVenta,
    cfdiUuid:             cfdi.uuid,
    nombreCliente,
    montoTotal:           subtotal + iva,
    lineas: esCruzado ? [
      { cuentaId: cuentaSaldoFavorId,    monto: subtotal, reglaNombre: reglaSF },
      { cuentaId: cuentaIvaSaldoFavorId, monto: iva,      reglaNombre: reglaSF },
    ] : [],
    tratamiento: 'SF_GENERADO',
    fechaCobro:  cfdi.fecha ?? null,
  });
  if (esCruzado) return [];

  const base = {
    concepto:      [nombreCliente, serieFolioVenta].filter(Boolean).join(' / '),
    serie:         serieFolioVenta,
    centroCosto:   cc?.clave ?? null,
    centroCostoId: cc?.id    ?? null,
    cfdiUuid:      cfdi.uuid,
    cuentaFaltante: false,
  };

  // Caso "mismo folio" (confirmado con el usuario 2026-08-13, ver
  // `_prefetchSaldosFavorGenerados`): la MISMA venta generó y consumió el
  // saldo — no es un pasivo real, es una salida de caja que ya volvió a
  // entrar. En vez de las 2 líneas de Anticipos Otros, se devuelve UNA sola
  // línea de Cargo NEGATIVO a Caja/Bancos (según la forma de pago real de esa
  // venta) — al llegar a `consolidarCargos` (poliza.service.js), que solo
  // agrupa por cuenta+centro+forma de pago y SUMA `debe`, este valor negativo
  // resta directo del total sin crear una fila propia (confirmado con el
  // usuario: "solo restarlo", sin desglose). `_ajusteConsolidadoSF` le indica
  // al caller (generarPropuesta/generarYGuardar) que trate esta línea como
  // el equivalente del Abono SF para efectos de cerrar/cancelar el Abono
  // normal de la Devolución (mismo mecanismo de cuadre por asiento que ya
  // existe para el caso normal, ver comentario junto al caller).
  // Alcance: solo si además NO hay cruce de sucursal (`esCruzado` ya
  // descartado arriba) — la combinación mismoFolio+cruzado no tiene caso real
  // confirmado con el usuario; si aparece, cae al comportamiento normal de
  // abajo (pasivo vía Anticipos Otros).
  if (generado.mismoFolio) {
    const esTarjeta      = generado.formaPagoReal === '04' || generado.formaPagoReal === '28';
    const cuentaAjusteId = esTarjeta ? cuentaBancosId : cuentaCajaId;
    if (cuentaAjusteId) {
      return [{
        ...base,
        cuentaId:    cuentaAjusteId,
        tipoOrigen:  'Ajuste Consolidado SF',
        reglaNombre: 'SF-MISMO-FOLIO',
        formaPago:   generado.formaPagoReal ?? null,
        debe:        -(subtotal + iva),
        haber:       0,
        _ajusteConsolidadoSF: true,
      }];
    }
    // Sin cuenta de Caja/Bancos disponible: no hay dónde ajustar el
    // consolidado — cae al comportamiento normal (pasivo) en vez de perder el
    // registro por completo.
  }

  // Sin usar en absoluto (ningún `uso` registrado todavía) y menor a $50 —
  // ver `ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR`. `montoPropio` (no `generado.monto`)
  // porque es el monto real de ESTA línea (ver comentario arriba sobre por
  // qué nunca se usa `generado.monto` directo); el estado "sin usar" sí se
  // revisa contra el saldo agregado completo (`generado.montoUsadoKore`),
  // correcto incluso cuando la misma venta origen se dividió en 2+ CFDIs tipo E.
  // OJO: el mapa NO guarda `usos` — antes se leía `generado.usos` y siempre
  // daba 0, así que un SF < $50 usado otro día se iba a Otros Ingresos (2026-09-25).
  const montoUsadoTotal = Number(generado.montoUsadoKore) || 0;
  const reglaSFExport = (montoUsadoTotal < 0.01 && montoPropio < 50)
    ? ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR
    : reglaSF;

  // Oculto con sobrante (< $50, ver `SOBRANTE_MAX_SF_OCULTO`): lo usado el
  // mismo día/almacén se oculta (SF-OCULTO) y el sobrante va a "Otros
  // Ingresos" (SF-MENOR-SIN-USAR) — confirmado con el usuario 2026-09-24,
  // caso real Ferrocarril 18-sep DEV-057586: $151.15 generado, $151.14
  // usado, $0.01 sobrante. `generado.monto` ya es el remanente del día
  // cuando `oculto` (ver `montoAEmitir` en `_prefetchSaldosFavorGenerados`).
  const sobranteOculto = generado.oculto
    ? Math.min(Math.max(Math.round((Number(generado.monto) || 0) * 100) / 100, 0), montoPropio)
    : 0;
  if (sobranteOculto >= 0.01) {
    const montoOculto = Math.round((montoPropio - sobranteOculto) * 100) / 100;
    const subOculto  = Math.round((montoOculto / 1.16) * 100) / 100;
    const ivaOculto  = Math.round((montoOculto - subOculto) * 100) / 100;
    const subSobra   = Math.round((subtotal - subOculto) * 100) / 100;
    const ivaSobra   = Math.round((iva - ivaOculto) * 100) / 100;
    // Uso parcial mismo día (ver `ocultoParcialMismoDia`): el sobrante queda
    // como SF visible en la póliza en vez de "Otros Ingresos".
    const reglaSobrante = generado.sobranteSFVisible ? 'SF' : ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR;
    return [
      ...(montoOculto >= 0.01 ? [
        { ...base, cuentaId: cuentaSaldoFavorId,    tipoOrigen: 'Cobro Sucursal', reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO, debe: 0, haber: subOculto },
        { ...base, cuentaId: cuentaIvaSaldoFavorId, tipoOrigen: 'Cobro Sucursal', reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO, debe: 0, haber: ivaOculto },
      ] : []),
      { ...base, cuentaId: cuentaSaldoFavorId,    tipoOrigen: 'Cobro Sucursal', reglaNombre: reglaSobrante, debe: 0, haber: subSobra },
      { ...base, cuentaId: cuentaIvaSaldoFavorId, tipoOrigen: 'Cobro Sucursal', reglaNombre: reglaSobrante, debe: 0, haber: ivaSobra },
    ].filter(l => l.haber > 0);
  }

  return [
    // tipoOrigen='Cobro Sucursal' (NO un tipo propio) — a propósito: solo así
    // pasa por `_extraerCobrosSucursal` (poliza.service.js), que arma columna
    // C = "SF" (por `reglaNombre`) SIN reconstruir el concepto — a diferencia
    // de `bloquesAbonosNormales`+`enriquecerConceptoConCliente` (el camino que
    // toma cualquier otro tipoOrigen), que SÍ reconstruye el concepto a partir
    // de `serie` — poner serie="SF" ahí corrompía el concepto a "cliente / SF"
    // en vez de "cliente / I0-260700186" (confirmado con el usuario 2026-08-04).
    // 'SF-OCULTO' cuando se generó y se consumió por completo el mismo día
    // en el mismo almacén — ver `_prefetchSaldosFavorGenerados` — para que
    // `_extraerCobrosSucursal` la omita del export (sigue en poliza_movimientos).
    // 'SF-MENOR-SIN-USAR' cuando sigue sin usarse y es menor a $50 — se
    // redirige a "Otros Ingresos" en vez de "Saldos a favor usados".
    { ...base, cuentaId: cuentaSaldoFavorId,    tipoOrigen: 'Cobro Sucursal', reglaNombre: reglaSFExport, debe: 0, haber: subtotal },
    { ...base, cuentaId: cuentaIvaSaldoFavorId, tipoOrigen: 'Cobro Sucursal', reglaNombre: reglaSFExport, debe: 0, haber: iva },
  ];
}

// Cuentas fijas para los cobros cruzados de sucursales (ver
// cobros-sucursal-puente.service.js). PUE usa directamente Caja/Bancos por
// identificar en ambos lados; PPD usa la cuenta puente (2103040001) para el
// asiento adicional que cierra Clientes contra el Cargo/Abono cruzado.
// Saldo a favor (cualquiera de los dos) usa Anticipos Otros (2103090001) +
// IVA Trasladado - Anticipos (2104010002), con columna C = "SF".
const CODIGO_CUENTA_PUENTE_SUCURSALES = '2103040001';
const CODIGO_CUENTA_CAJA              = '1101010003';
const CODIGO_CUENTA_BANCOS            = '1102011005';
const CODIGO_CUENTA_SALDO_FAVOR       = '2103090001';
const CODIGO_CUENTA_IVA_SALDO_FAVOR   = '2104010002';
// Monedero electrónico Club Tuberos — "PUNTOS" como forma de pago (cliente
// paga/aplica su saldo del monedero) usa esta cuenta para el subtotal, con el
// mismo split 16% e IVA compartido (2104010002) que usa Saldo a Favor —
// confirmado con el usuario 2026-08-06.
const CODIGO_CUENTA_CLUB_TUBEROS      = '2103090002';
// Anticipos de clientes (2103010001) + IVA Trasladado Anticipos (2104010002,
// misma cuenta que CODIGO_CUENTA_IVA_SALDO_FAVOR) — usados cuando una factura
// tipo I trae `cfdiRelacionados` tipoRelacion='07' (aplicación de anticipo)
// pero la regla que le tocó NO es una regla de anticipo (sin `cuentaIvaAnticipo`,
// ver "Fix doble-contabilización anticipo PUE" más abajo): el ERP no emite una
// Nota de Crédito que cancele el anticipo, así que sin este ajuste el Cargo se
// iba completo a Clientes en vez de cancelar el pasivo de Anticipos (2026-08-19,
// confirmado con el usuario, caso real CONSTRUCTORA CARRASCO ORTEGA
// C0-260800064/065 contra el anticipo C0-260701665).
const CODIGO_CUENTA_ANTICIPOS_CLIENTES = '2103010001';
const CODIGO_CUENTA_IVA_ANTICIPO       = '2104010002';
// Devoluciones s/Ventas 16% — usada para revertir una venta que ya se saldó
// 100% con Anticipo (ver `ventasConAnticipoRedirigido`, "Fix doble-
// contabilización anticipo PUE" más abajo).
const CODIGO_CUENTA_DEVOLUCIONES      = '4200010001';
// IVA Trasladado (definitivo, PUE) — usado por el combo especial de 2+
// anticipos (ver `ventasConComboEspecialAnticipoProp`).
const CODIGO_CUENTA_IVA_TRASLADADO    = '2104010001';
// Mismo split subtotal/IVA que usa Saldo a Favor (TASA_IVA_SALDO_FAVOR en
// cfdi-mapping.service.js) para prorratear el monto REAL de anticipo
// aplicado (ver `montoAnticipoRealProp` más abajo).
const TASA_IVA_ANTICIPO = 0.16;

// Referencia real del RECIBO del anticipo (ej. "OPA-00766") — el ERP la
// identifica con su propia serie/folio interno en `bank_movements.erpLinks`,
// SIN relación directa con el folio de la factura de anticipo ni con
// `folioFiscal` (confirmado con el usuario 2026-08-19, caso real:
// transferencia BBVA $689,000, `erpLinks: [{serie:'OPA', folioExterno:'00766',
// total: 689000}]`, encontrada solo por monto exacto — ni por folioFiscal ni
// por el folio de la factura/ticket). Se busca por el TOTAL exacto de la
// factura de anticipo dentro de una ventana de ±5 días de su fecha. Si no se
// encuentra (aún no sincronizado con bancos), el caller cae al placeholder de
// serie-folio de la factura.
async function _resolverReferenciaOpaPorMonto(anticiposCfdi) {
  const mapa = {};
  for (const c of anticiposCfdi) {
    const totalAnticipo = Number(c.total) || 0;
    if (totalAnticipo <= 0 || !c.fecha) continue;
    const fechaAnticipo = new Date(c.fecha);
    const VENTANA_MS = 5 * 24 * 3600 * 1000;
    // OJO (2026-08-25, caso real MONSAN B0-260801098/6037C46E): `findOne` con
    // este mismo filtro devolvía un documento que NO cumplía la condición de
    // `erpLinks.total` (comportamiento inconsistente de Mongo/Mongoose con
    // `findOne` + rango sobre un campo dentro de un array, sin `$elemMatch`,
    // reproducido en real — `find` con el filtro IDÉNTICO sí trae el
    // documento correcto entre varios). Se usa `find` + selección en JS del
    // primero cuyo `erpLinks` realmente calce, en vez de confiar en `findOne`.
    const candidatos = await BankMovement.find({
      fecha: { $gte: new Date(fechaAnticipo.getTime() - VENTANA_MS), $lte: new Date(fechaAnticipo.getTime() + VENTANA_MS) },
      'erpLinks.total': { $gte: totalAnticipo - 0.01, $lte: totalAnticipo + 0.01 },
    }).select('erpLinks').lean();
    let link = null;
    for (const bm of candidatos) {
      link = (bm.erpLinks ?? []).find(l => Math.abs((Number(l.total) || 0) - totalAnticipo) < 0.01);
      if (link) break;
    }
    if (link?.serie && link?.folioExterno) {
      mapa[c.uuid.toUpperCase()] = `${link.serie}-${link.folioExterno}`;
    }
  }
  return mapa;
}

/**
 * Resuelve el folio OPA real a partir de la conversión SF→Anticipo que el
 * propio endpoint `/saldos-favor` reporta (`saldosFavorGenerados[].anticipo`,
 * confirmado 2026-09-08) — `anticiposConvertidos` viene de
 * `_prefetchSaldosFavorGenerados` (mismo fetch que ya se hace para el guard
 * de duplicado, sin llamada ERP adicional).
 *
 * A diferencia de `_resolverReferenciaOpaPorMonto` (Bancos) y
 * `_prefetchCuentasPendientesAnticipo` (`/cuentas-pendientes`, que PURGA el
 * registro en cuanto el Anticipo se liquida — ver docstring de
 * `_esConversionAAnticipoPorMonto`), esta fuente sigue disponible
 * indefinidamente porque vive en el historial de generación del saldo a
 * favor, no en una lista de "pendientes". Pensado como el respaldo final
 * para el caso donde ambas fuentes anteriores ya no tienen el dato (caso
 * real 2026-09-07, JOSE IRAN SUAREZ LINARES/DEV-057088: folio OPA-00844
 * conocido por `anotacion` en su momento, mas tarde irrecuperable).
 *
 * `anticipoUuid` siempre llega vacío desde el ERP, así que se empareja por
 * monto (tolerancia $0.01) + fecha (±5 días), mismo criterio que el resto de
 * los resolutores de folio OPA de este archivo.
 */
function _resolverReferenciaOpaDesdeSaldosFavor(anticiposCfdi, anticiposConvertidos) {
  const mapa = {};
  if (!anticiposConvertidos?.length) return mapa;
  const VENTANA_MS = 5 * 24 * 3600 * 1000;
  for (const c of anticiposCfdi) {
    const total = Number(c.total) || 0;
    if (total <= 0 || !c.fecha || !c.uuid) continue;
    const fechaCfdi = new Date(c.fecha).getTime();
    const match = anticiposConvertidos.find(a => {
      if (Math.abs((Number(a.monto) || 0) - total) >= 0.01) return false;
      if (!a.fecha) return true;
      return Math.abs(new Date(a.fecha).getTime() - fechaCfdi) <= VENTANA_MS;
    });
    if (match) mapa[c.uuid.toUpperCase()] = match.anticipoReferencia;
  }
  return mapa;
}

/**
 * Consulta "Cuentas Pendientes" del ERP (CxC/Bancos, `/cuentas-pendientes` —
 * distinto del endpoint de cajas usado en el resto de este archivo) para
 * resolver Anticipos con más precisión que los 2 mecanismos anteriores:
 *
 * 1. Referencia OPA real: `_resolverReferenciaOpaPorMonto` busca un depósito
 *    bancario (`BankMovement`) por monto+fecha del anticipo — si Bancos no
 *    tiene ese movimiento conciliado, cae al folio crudo de la factura
 *    ("OPA-260900026" en vez de "OPA-00837"). Cuentas Pendientes trae la
 *    cuenta del anticipo con `serieExterna:'OPA'`/`folioExterno` — el
 *    folio real, sin depender de Bancos.
 * 2. Monto real aplicado a CADA venta: `context.montoAnticipoUsado` (desglose
 *    de `/desgloses-cobro/almacen`) a veces no distingue la porción de
 *    Anticipo — cuando eso pasa, el caller asume que el 100% de la venta se
 *    cubrió con Anticipo, ignorando que esa venta pudo tener OTRO ajuste
 *    (ej. una Bonificación) que ya redujo el saldo antes de aplicar el
 *    Anticipo (bug real 2026-09-03, caso MARIA DE LOURDES SANCHEZ RIOS,
 *    OPA-00837: 2 de 3 ventas mostraban el Anticipo aplicado por el TOTAL
 *    completo de la venta —$1,722.65/$1,922.07— en vez del saldo real
 *    después de su Bonificación de $60.60 —$1,662.04/$1,861.47—, confirmado
 *    contra la cuenta saldada real de Kore). Cuentas Pendientes trae, por
 *    cada venta, el movimiento de cierre con `formasPago[].nombreFormaPago
 *    === 'ANTICIPO'` y su monto YA neto de cualquier otro ajuste.
 *
 * `fechas`: fechas de los CFDIs relevantes (anticipos Y ventas que los
 * consumen) — se usa el mín/máx ±5 días (misma ventana que
 * `_resolverReferenciaOpaPorMonto`) como rango de consulta, porque el
 * endpoint exige `fechaDesde`/`fechaHasta` y no filtra por serie/folio de
 * factura (solo por serie/folio INTERNO de ticket, que no conocemos aquí).
 * Si el ERP falla o no hay fechas, regresa mapas vacíos — el caller sigue
 * funcionando con los mecanismos anteriores como respaldo.
 */
async function _prefetchCuentasPendientesAnticipo(fechas) {
  const montoAnticipoPorFactura = new Map();
  const referenciaOpaPorFactura = new Map();
  // BUG CORREGIDO 2026-09-04 (caso real Reforma, JOSE IRAN SUAREZ LINARES,
  // DEV-057088 $976.23): confirmado con el usuario y con el propio ERP que
  // cuando un Anticipo se genera a partir del saldo a favor de una
  // Cancelación (Kore lo declara EXPLÍCITAMENTE en `anotacion`, ej. "Anticipo
  // generado por el saldo a favor de la cancelación DEV-057088 de la venta
  // D0-260900332"), ese saldo YA NO es un saldo a favor disponible — es el
  // MISMO dinero, ahora representado como Anticipo. `_inyectarSaldoFavorGenerado`
  // no tenía forma de saberlo (el CFDI del Anticipo, D0-260900064 en el caso
  // real, no trae NINGUNA relación hacia la Cancelación en el propio CFDI —
  // el vínculo solo existe en este texto libre de Cuentas Pendientes) y
  // duplicaba el mismo crédito como pasivo de SF (2103090001) Y de Anticipos
  // (2103010001) a la vez. Se parsea `anotacion` para armar el marcador
  // (SERIE|FOLIO) de la cancelación ya "convertida" y excluirla más abajo.
  const origenesConvertidosAAnticipo = new Set();
  const fechasValidas = fechas.filter(Boolean).map(f => new Date(f)).filter(f => !isNaN(f.getTime()));
  if (!fechasValidas.length) return { montoAnticipoPorFactura, referenciaOpaPorFactura, origenesConvertidosAAnticipo };

  const VENTANA_MS = 5 * 24 * 3600 * 1000;
  let fechaDesde = new Date(Math.min(...fechasValidas.map(f => f.getTime())) - VENTANA_MS);
  const fechaHasta = new Date(Math.max(...fechasValidas.map(f => f.getTime())) + VENTANA_MS);

  // BUG CORREGIDO 2026-09-07 (caso real CONSTRUCASA, 1-sep): el ERP rechaza
  // con 400 CUALQUIER rango de fechas mayor a 31 días ("rango de fechas
  // mayor a 31 días") — límite no documentado hasta hoy. Si el lote incluye
  // fechas de CFDIs de Anticipo muy dispersas en el tiempo (normal: llegan de
  // toda la ventana rel07-sin-regla, no solo del periodo actual), el
  // min/max ±5 días puede superar fácilmente ese tope y tirar TODA la
  // consulta (mapas vacíos para el lote completo, no solo para el caso
  // disperso) — confirmado con `[DEBUG_CUENTAS_PENDIENTES] FALLO: ...400`.
  // Se recorta `fechaDesde` para que el rango nunca exceda 30 días (1 de
  // margen bajo el límite real), sacrificando cobertura de fechas viejas
  // dispersas antes que fallar la consulta completa — `fechaHasta` se deja
  // intacto porque el periodo que se está generando siempre es el extremo
  // más reciente.
  const MAX_VENTANA_MS = 30 * 24 * 3600 * 1000;
  if (fechaHasta.getTime() - fechaDesde.getTime() > MAX_VENTANA_MS) {
    fechaDesde = new Date(fechaHasta.getTime() - MAX_VENTANA_MS);
  }

  if (process.env.DEBUG_OPA_UUID) {
    console.warn(`[DEBUG_CUENTAS_PENDIENTES] fechaDesde=${fechaDesde.toISOString()} fechaHasta=${fechaHasta.toISOString()}`);
  }
  let cuentas;
  try {
    const resultado = await sincronizarCuentasPendientes({
      fechaDesde: fechaDesde.toISOString(),
      fechaHasta: fechaHasta.toISOString(),
    });
    cuentas = resultado.raw ?? [];
    if (process.env.DEBUG_OPA_UUID) {
      console.warn(`[DEBUG_CUENTAS_PENDIENTES] cuentas.length=${cuentas.length}`);
    }
  } catch (err) {
    const { logger } = require('../../../shared/utils/logger');
    logger.error(`[PolizaGen] /cuentas-pendientes fallo, se usan los mecanismos de respaldo: ${err.message}`);
    if (process.env.DEBUG_OPA_UUID) {
      console.warn(`[DEBUG_CUENTAS_PENDIENTES] FALLO: ${err.message}`);
    }
    return { montoAnticipoPorFactura, referenciaOpaPorFactura, origenesConvertidosAAnticipo };
  }

  const _regexAnotacionCancelacion = /cancelaci[oó]n\s+([A-Z]+)-(\d+)/i;
  for (const cuenta of cuentas) {
    const matchAnotacion = _regexAnotacionCancelacion.exec(cuenta.anotacion ?? '');
    if (matchAnotacion) {
      origenesConvertidosAAnticipo.add(`${matchAnotacion[1].toUpperCase()}|${matchAnotacion[2]}`);
    }
    if (!cuenta.serieFactura || !cuenta.folioFactura) continue;
    const keyFactura = `${cuenta.serieFactura}|${cuenta.folioFactura}`;
    // La cuenta ES el anticipo (su propia factura, ej. D0-260900026) —
    // `serieExterna`/`folioExterno` son el folio interno real de Kore
    // (ej. "OPA"/"00837"), no el folio de la factura.
    if ((cuenta.serieExterna || '').toUpperCase() === 'OPA' && cuenta.folioExterno) {
      referenciaOpaPorFactura.set(keyFactura, `OPA-${cuenta.folioExterno}`);
    }
    // La cuenta ES una venta que consumió Anticipo — suma todas las
    // formasPago 'ANTICIPO' de todos sus movimientos (normalmente un solo
    // movimiento de cierre, pero por seguridad se suman todas por si el
    // cierre se dio en 2+ pasos).
    let montoAnticipo = 0;
    for (const mov of (cuenta.movimientos ?? [])) {
      for (const fp of (mov.formasPago ?? [])) {
        if ((fp.nombreFormaPago || '').toUpperCase() === 'ANTICIPO') montoAnticipo += Number(fp.monto) || 0;
      }
    }
    if (montoAnticipo > 0) {
      montoAnticipoPorFactura.set(keyFactura, (montoAnticipoPorFactura.get(keyFactura) ?? 0) + montoAnticipo);
    }
  }
  if (process.env.DEBUG_OPA_UUID) {
    console.warn(`[DEBUG_CUENTAS_PENDIENTES] referenciaOpaPorFactura.size=${referenciaOpaPorFactura.size} `
      + `B0|260900009=${referenciaOpaPorFactura.get('B0|260900009')} `
      + `origenesConvertidosAAnticipo=${JSON.stringify([...origenesConvertidosAAnticipo])}`);
  }
  return { montoAnticipoPorFactura, referenciaOpaPorFactura, origenesConvertidosAAnticipo };
}

// Recepción de anticipo (la factura ES la cuenta OPA en Kore, ver
// `referenciaOpaPorFactura`): sus renglones llevan el folio OPA como concepto
// (confirmado con el usuario 2026-09-28, caso real Hidalgo 25-sep
// B0-260903049 ALTURATH → OPA-01045). Antes decían "Anticipo" (descripción del
// CFDI) o la factura de un ticket con el mismo número que el folio del CFDI
// (ej. B0-260901463, coincidencia sin relación). Solo cambia el concepto.
function _conceptoOpaRecepcionAnticipo(cfdi, movs, referenciaOpaPorFactura) {
  if (cfdi.tipoDeComprobante !== 'I' || !cfdi.serie || !cfdi.folio) return;
  const refOpa = referenciaOpaPorFactura?.get(`${cfdi.serie}|${cfdi.folio}`);
  if (!refOpa) return;
  for (const m of movs) {
    if (m.cfdiUuid === cfdi.uuid) m.concepto = refOpa;
  }
}

// Originales cancelados-con-sustitución del mismo periodo que entran al batch:
// solo los de la sucursal que se está generando (por la serie del sustituto) y
// UNA copia por uuid (la SAT si existe). Antes entraban los de TODAS las
// sucursales del día y las dos copias (SAT y ERP), cada una con su propia
// regla (2026-10-13, Ferrocarril 12-oct: C0-261000641 y M0-261000375 de otras
// sucursales, con Reg 1C/1D y Reg 22C a la vez, por una relación 04 falsa).
// Sustitutos excluidos que se LISTAN en la póliza (hoja "CFDIs Sustitutos" y advertencia): solo los de
// la sucursal que se genera, por la serie del sustituto (2026-12-16, usuario: los M0-2612004xx y
// G0-261200263 salían en las pólizas de todas las sucursales). Sin sucursal (todas) → todos.
function _sustitutosDelCentro(sustitutos, { centroCostoId, ccBySerieMap }) {
  if (!centroCostoId) return sustitutos;
  return sustitutos.filter(s => String(ccBySerieMap?.[s.serie]?.id ?? '') === String(centroCostoId));
}

async function _originalesSustituidosDelCentro(sustitutos, { centroCostoId, ccBySerieMap }) {
  const delCentro = centroCostoId
    ? sustitutos.filter(s => String(ccBySerieMap?.[s.serie]?.id ?? '') === String(centroCostoId))
    : sustitutos;
  const uuids = [...new Set(delCentro.flatMap(s => s.sustituyeA))];
  if (!uuids.length) return [];
  const docs = await CFDI.find({ uuid: { $in: uuids } })
    .select('uuid tipoDeComprobante metodoPago formaPago fecha folio serie emisor receptor subTotal total descuento impuestos complementoPago conceptos cfdiRelacionados lastComparisonStatus tasaIvaInferida source')
    .lean();
  const porUuid = new Map();
  for (const d of docs) {
    const k = String(d.uuid).toUpperCase();
    const previo = porUuid.get(k);
    if (!previo || (previo.source !== 'SAT' && d.source === 'SAT')) porUuid.set(k, d);
  }
  return [...porUuid.values()];
}

// Recepción de anticipo cuya OPA salió del sobrante de un depósito de cobranza
// (cuentas PPD con complemento): va en la póliza de Cobranza, no aquí (regla
// del usuario 2026-10-13, ver opa-cobranza.service.js). Vacía `movs` y regresa
// el texto para la advertencia; null si el anticipo se queda en Ingreso.
async function _desviarAnticipoACobranza(cfdi, movs, cuentaMap, referenciaOpaPorFactura, cache) {
  if (cfdi.tipoDeComprobante !== 'I') return null;
  const idAnticipos = cuentaMap?.[CODIGO_CUENTA_ANTICIPOS_CLIENTES];
  if (!idAnticipos || !movs.some(m => m.cuentaId === idAnticipos && Number(m.haber) > 0)) return null;
  const refOpa = referenciaOpaPorFactura?.get(`${cfdi.serie}|${cfdi.folio}`) ?? null;
  const ref = await opaCobranzaSvc.referenciaOpaDeCobranza(cfdi, refOpa, cache);
  if (!ref) return null;
  movs.length = 0;
  return `${ref} (${cfdi.serie}-${cfdi.folio} $${Number(cfdi.total).toFixed(2)})`;
}

// Egreso SAT que formaliza la aplicación del anticipo directamente contra la
// VENTA (tipoRelacion='07' apuntando al UUID de la propia venta — al revés
// de la relación que trae la venta hacia SU anticipo). Cuando existe, trae el
// monto REAL y exacto (subTotal/total propios) de lo aplicado — más confiable
// que `montoAnticipoUsado` (desglose de Kore) cuando ese desglose no logra
// identificar la porción de anticipo de un ticket (caso real 2026-08-28,
// AIDA ISLAS ACEVEDO F0-260800426/Egreso F0-260800428: Kore no traía el
// forma-de-pago "ANTICIPO" para ese ticket y el cierre OPA cayó al fallback
// de 100%, tapando los $18.24 de Efectivo real cobrados aparte). Se prefiere
// SIEMPRE sobre el dato de Kore cuando está disponible.
async function _fetchEgresosAplicacionAnticipoPorVenta(ventaUuids, rfc) {
  if (!ventaUuids?.length) return new Map();
  const ventaSet = new Set(ventaUuids.map(u => (u || '').toUpperCase()));

  // BUG CORREGIDO 2026-09-07 (mismo problema que `_fetchNotasCreditoParaFusion`
  // — ver comentario ahí, caso real CONSTRUCASA C0-260900036): algunos
  // Egresos de Aplicación de Anticipo traen `cfdiRelacionados` VACÍO a nivel
  // SAT — la relación tipoRelacion=07 solo vive en el CFDI fuente ERP
  // (`tipoOrigen: 'Egreso'`). Se resuelve primero qué venta referencia cada
  // Egreso usando el ERP, y se usa como fallback cuando el SAT no la trae —
  // sin esto, `serieCierreProp`/`serieCierreGuard` nunca encontraban el
  // Egreso real y la columna C del cierre "OPA" caía siempre al placeholder
  // "OPA-XXXXX" en vez del folio real del Egreso.
  const erpEgresos07 = await CFDI.find({
    'emisor.rfc': rfc, tipoDeComprobante: 'E', source: 'ERP',
    $or: [{ tipoOrigen: 'Egreso' }, { 'cfdiRelacionados.tipoRelacion': '07' }],
  }).select('uuid cfdiRelacionados').lean();
  const ventaPorEgresoErp = new Map();
  for (const eg of erpEgresos07) {
    const uuidsRel = (eg.cfdiRelacionados ?? [])
      .filter(r => r.tipoRelacion === '07')
      .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))
      .map(u => (u || '').toUpperCase());
    const ventaMatch = uuidsRel.find(u => ventaSet.has(u));
    if (ventaMatch) ventaPorEgresoErp.set(eg.uuid, ventaMatch);
  }

  const egresos = await CFDI.find({
    'emisor.rfc':                     rfc,
    tipoDeComprobante:                'E',
    source:                           'SAT',
    satStatus:                        'Vigente',
    isActive:                         true,
    $or: [
      { 'cfdiRelacionados.tipoRelacion': '07' },
      { uuid: { $in: [...ventaPorEgresoErp.keys()] } },
    ],
  }).select('uuid serie folio subTotal total fecha cfdiRelacionados').lean();

  const matches = [];
  for (const eg of egresos) {
    const uuidsRel = (eg.cfdiRelacionados ?? [])
      .filter(r => r.tipoRelacion === '07')
      .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))
      .map(u => (u || '').toUpperCase());
    const ventaMatch = uuidsRel.find(u => ventaSet.has(u)) ?? ventaPorEgresoErp.get(eg.uuid);
    if (!ventaMatch) continue;
    const total = Number(eg.total) || 0;
    if (total <= 0) continue;
    matches.push({
      ventaUuid: ventaMatch,
      uuid:      eg.uuid,
      total,
      subTotal:  Number(eg.subTotal) || total,
      fecha:     eg.fecha,
      // Serie-folio del propio Egreso — se usa como referencia trazable en la
      // columna C (serie) del cierre, para que quede ligado al documento SAT
      // real en vez de solo al placeholder "OPA-..." (confirmado con el
      // usuario 2026-08-28, caso real MONSAN B0-260801098/Egreso B0-260801103).
      serieFolio: [eg.serie, eg.folio].filter(Boolean).join('-') || null,
    });
  }
  if (!matches.length) return new Map();

  // Folio OPA real (BankMovement.erpLinks) resuelto con el monto/fecha del
  // EGRESO en vez del CFDI del anticipo — encadenamiento pedido por el
  // usuario 2026-08-28 ("para relacionarlo el ingreso busca al egreso y el
  // egreso la opa"): más confiable porque no depende de que el CFDI del
  // anticipo esté sincronizado en Mongo (caso pendiente real OPA-00665, ver
  // memoria del proyecto — su CFDI nunca se sincronizó, pero el Egreso que
  // aplica la venta sí puede existir).
  const folioPorEgresoUuid = await _resolverReferenciaOpaPorMonto(
    matches.map(m => ({ uuid: m.uuid, total: m.total, fecha: m.fecha })),
  );

  const mapa = new Map();
  for (const m of matches) {
    const folioOpa = folioPorEgresoUuid[m.uuid.toUpperCase()] ?? null;
    const prev = mapa.get(m.ventaUuid);
    // Más de un Egreso aplicando al mismo anticipo/venta no debería ser
    // común, pero se suman para no perder datos si llegara a pasar.
    if (prev) {
      prev.total      = parseFloat((prev.total + m.total).toFixed(2));
      prev.subTotal   = parseFloat((prev.subTotal + m.subTotal).toFixed(2));
      prev.serieFolio = prev.serieFolio ?? m.serieFolio;
      prev.folioOpa   = prev.folioOpa ?? folioOpa;
      prev.uuids.push(m.uuid);
    } else {
      mapa.set(m.ventaUuid, { total: m.total, subTotal: m.subTotal, serieFolio: m.serieFolio, folioOpa, uuids: [m.uuid] });
    }
  }
  return mapa;
}
// Egreso de Aplicación de Anticipo timbrado TARDE (2026-11-25, pedido del
// usuario): su factura ya tuvo el cierre "OPA" (Cargo Anticipos + IVA del
// anticipo) en la póliza de un día ANTERIOR — ese cierre YA es la aplicación
// del anticipo; contabilizar el Egreso otra vez (TO-EGR: Cargo Anticipos /
// Abono Clientes) descontaba el anticipo dos veces y dejaba un abono a
// Clientes sin cargo. Casos reales CONSTRUCASA 23-nov: C0-261100329 (SYMS,
// factura C0-261100327 con OPA-01356 en la póliza del 7-nov) y C0-261100121
// (CARRASCO, factura C0-261100120 con OPA-00766 en la del 4-nov), creados en
// Kore esos días y timbrados el 23-nov. Solo pólizas de días anteriores: al
// regenerar el día de la factura la póliza vieja se cancela primero.
// Devuelve uuid de la factura → { polizaId, numero, fecha, opa }.
async function _facturasConOpaEnPolizaAnterior({ rfc, uuids, fechaInicio }) {
  if (!uuids?.size || !fechaInicio) return new Map();
  const dia = String(fechaInicio instanceof Date ? fechaInicio.toISOString() : fechaInicio).slice(0, 10);
  const rows = await sequelize.query(
    `SELECT UPPER(m.cfdi_uuid) AS uuid, m.concepto, p.id AS poliza_id, p.numero, p.fecha
       FROM poliza_movimientos m
       JOIN polizas p ON p.id = m.poliza_id
      WHERE m.regla_nombre = 'OPA'
        AND p.estado <> 'cancelada'
        AND p.rfc = :rfc
        AND p.fecha < :dia
        AND UPPER(m.cfdi_uuid) IN (:uuids)
      ORDER BY p.fecha, m.orden`,
    { replacements: { rfc, dia, uuids: [...uuids] }, type: QueryTypes.SELECT },
  );
  const mapa = new Map();
  for (const r of rows) {
    if (!mapa.has(r.uuid)) mapa.set(r.uuid, { polizaId: r.poliza_id, numero: r.numero, fecha: r.fecha, opa: r.concepto ?? null });
  }
  return mapa;
}

function _avisoNcsAnticipoYaAplicadas(advertencias, ncs) {
  if (!ncs.length) return;
  advertencias.push(`ℹ ${ncs.length} NC de aplicación de anticipo no se contabilizan: el anticipo ya se aplicó (OPA) en la póliza de la factura — ver hoja "NC anticipo ya aplicadas"`);
  for (const n of ncs.slice(0, 5)) {
    advertencias.push(`  • ${n.serieFolio ?? n.uuid?.slice(0, 8)} ${n.receptor ?? ''} $${n.total.toFixed(2)}${n.polizaNumero != null ? ` — póliza ${n.polizaNumero} del ${n.polizaFecha}${n.opa ? ` (${n.opa})` : ''}` : ''}`);
  }
  if (ncs.length > 5) advertencias.push(`  … y ${ncs.length - 5} más`);
}

// Renglón de la hoja "NC anticipo ya aplicadas" (2026-11-25).
function _ncAnticipoYaAplicada(cfdi, uuidFactura, previa) {
  return {
    uuid:        cfdi.uuid,
    serieFolio:  [cfdi.serie, cfdi.folio].filter(Boolean).join('-') || null,
    fecha:       cfdi.fecha ?? null,
    receptor:    cfdi.receptor?.nombre ?? null,
    total:       Number(cfdi.total) || 0,
    facturaUuid: uuidFactura,
    polizaNumero: previa?.numero ?? null,
    polizaFecha:  previa?.fecha ?? null,
    opa:          previa?.opa ?? null,
  };
}

// Egreso de Aplicación de Anticipo (tipoRelacion=07) cuya Factura Final ya
// trae el cierre "OPA" en este mismo batch: ese cierre (Cargo Anticipos +
// IVA-anticipo, con la serie-folio del Egreso en la columna C) YA es la
// aplicación del anticipo — las líneas propias del Egreso la duplicaban con
// otras cuentas (OPA-REVERSION: Devoluciones/Abono Anticipos, o TO-BON:
// Bonificaciones/Abono Bancos). Confirmado con el usuario 2026-10-12, caso
// real Puerto O0-261000074/Egreso O0-261000173/OPA-01081 (póliza 1189). Se
// quitan del resultado; mismo criterio que el "Fix 5" cross-batch (Egreso
// sin líneas propias). También cuando el anticipo cubre el 100% de la venta
// (Egreso por el total): ya no se trata como "cancelación completa" con
// OPA-REVERSION (criterio del 2026-09-07, caso CONSTRUCASA), confirmado con
// el usuario 2026-10-12 — una cancelación real llega como CFDI cancelado o NC
// tipoRelacion 01/03, no como Egreso 07.
function _quitarEgresosAplicadosEnCierre(movs, uuidsEgresos) {
  if (!uuidsEgresos.size) return;
  for (let i = movs.length - 1; i >= 0; i--) {
    const uuid = (movs[i].cfdiUuid ?? movs[i]._cfdiInfo?.uuid ?? '').toUpperCase();
    if (uuidsEgresos.has(uuid)) movs.splice(i, 1);
  }
}

// Mismo texto que TIPO_ORIGEN_CARGO_ESPECIAL en cfdi-mapping.service.js/
// poliza.service.js (duplicado a propósito) — usado aquí solo para la línea
// consolidada de Puntos del batch (ver `puntosAcumuladosProp` más abajo).
const TIPO_ORIGEN_CARGO_ESPECIAL      = 'Cargo Especial';

// UUIDs cuyo Cargo YA está cubierto por una línea 'Cobro Sucursal' guardada
// en CUALQUIER póliza no cancelada (de cualquier día) — complementa el
// `facturasVendedorCubiertas` que devuelve `construirMovimientosPuente`, que
// solo detecta lo del MISMO día que se está generando. Necesario cuando una
// Factura Global se reconoce como Venta un día distinto al que se cobraron
// sus tickets (ej. Global emitida el 11/07, tickets cobrados el 10/07): sin
// esto, el día 11 nunca ve que esos tickets ya cubrieron su Cargo y termina
// duplicándolo contra el Abono de Ingresos/IVA (confirmado con el usuario
// 2026-08-04, Global I0-260700155).
// Devuelve uuid → monto Cargo YA cubierto (suma de `debe`) por líneas
// 'Cobro Sucursal' guardadas en CUALQUIER póliza no cancelada de días previos
// — corrección 2026-08-06: antes era un Set (solo sí/no), tratando cualquier
// cobertura previa como "cargo completo cubierto". Para una Factura Global,
// eso perdía el resto del cargo (tickets de la MISMA sucursal) — ver
// docstring de `facturasVendedorCubiertas` en cobros-sucursal-puente.service.js.
async function _uuidsConCargoCubiertoEnBD({ rfc }) {
  const rows = await PolizaMovimiento.findAll({
    where: { tipoOrigen: 'Cobro Sucursal', cfdiUuid: { [Op.ne]: null } },
    attributes: ['cfdiUuid', 'debe'],
    include: [{
      model:      Poliza,
      as:         'poliza',
      attributes: [],
      where:      { rfc, estado: { [Op.ne]: 'cancelada' } },
      required:   true,
    }],
    raw: true,
  });
  const mapa = new Map();
  for (const r of rows) {
    const uuid = r.cfdiUuid?.toUpperCase();
    if (!uuid) continue;
    mapa.set(uuid, (mapa.get(uuid) ?? 0) + (Number(r.debe) || 0));
  }
  return mapa;
}

async function _resolverCuentasPuenteSucursales() {
  const rows = await AccountPlan.findAll({
    where:      { codigo: [CODIGO_CUENTA_PUENTE_SUCURSALES, CODIGO_CUENTA_CAJA, CODIGO_CUENTA_BANCOS, CODIGO_CUENTA_SALDO_FAVOR, CODIGO_CUENTA_IVA_SALDO_FAVOR, CODIGO_CUENTA_CLUB_TUBEROS] },
    attributes: ['id', 'codigo'],
    raw:        true,
  });
  const byCodigo = Object.fromEntries(rows.map(r => [r.codigo, r.id]));
  return {
    cuentaPuenteId:        byCodigo[CODIGO_CUENTA_PUENTE_SUCURSALES] ?? null,
    cuentaCajaId:          byCodigo[CODIGO_CUENTA_CAJA] ?? null,
    cuentaBancosId:        byCodigo[CODIGO_CUENTA_BANCOS] ?? null,
    cuentaSaldoFavorId:    byCodigo[CODIGO_CUENTA_SALDO_FAVOR] ?? null,
    cuentaIvaSaldoFavorId: byCodigo[CODIGO_CUENTA_IVA_SALDO_FAVOR] ?? null,
    cuentaClubTuberosId:   byCodigo[CODIGO_CUENTA_CLUB_TUBEROS] ?? null,
  };
}

// Universo de CFDIs para que construirMovimientosPuente resuelva documentos
// relacionados (cliente/metodoPago de la venta original) SIN restringirlo al
// día que se está generando — a diferencia de `cfdisSinPolizaFinal`, que sí
// se acota al día (ver `uuidsPorFechaEfectiva` en generarPropuesta/
// generarYGuardar). Necesario porque el CFDI que trae el `documentoRelacionado`
// (ej. una Factura Global que agrupa varios tickets) puede fecharse un día
// DESPUÉS del día real en que se cobraron esos tickets — sin este universo
// amplio, esos cobros nunca se detectan al generar por día (confirmado con el
// usuario 2026-08-04: ticket I0-260700183/184/etc., cobrados el 10/07, solo
// referenciados por la Global I0-260700155 fechada el 11/07). El filtro por
// fecha REAL del cobro (no del CFDI) se aplica después, dentro de
// construirMovimientosPuente, vía `cobro.fecha` — ver fechaDesde/fechaHasta.
//
// Se acota a `serie` (la propia serie de facturación del centro que se está
// generando) — el "documento relacionado" de una venta SIEMPRE sale de un
// CFDI de la MISMA serie que vendió (nunca de quien solo cobró) — ampliar a
// las 11 sucursales saturaba el ERP (429 Too Many Requests) y, aun con
// caché+reintento, tardaba 5+ minutos en la primera sucursal generada de
// cada periodo (confirmado con el usuario 2026-08-05). Se abandonó ese
// enfoque: el lado COBRADOR de un cobro cruzado ya NO se resuelve buscando
// el CFDI de la vendedora desde aquí — se resuelve vía la cola
// `CobroSucursalPendiente` (ver `_encolarCobroSucursalPendiente`/
// `_aplicarCobrosSucursalPendientes` más abajo): cuando ESTA función corre
// para la sucursal VENDEDORA (con su propia serie, rápido de siempre) y
// `construirMovimientosPuente` detecta el cobro cruzado, encola lo que la
// sucursal cobradora necesita para su asiento — sin volver a tocar el ERP
// cuando esa sucursal genere su propia póliza.
// Tickets cubiertos por otra sucursal SIN renglón propio de Caja/Bancos en
// esta factura (2026-09-23, confirmado con el usuario, caso real Global
// I0-260900267/Promotoría 21-sep, póliza 876): cuando TODOS los tickets de
// una Factura Global se cobraron en otra caja, el generador deja un solo
// renglón "Venta Sin Cobro" por la factura (sin `folioVentaTicket`) y la
// reducción por ticket nunca encontraba dónde aplicarse — el Cargo salía
// doble ($77,639.66 + los "Cobro Sucursal" de sus tickets). Se pasa el monto
// de esos tickets a la clave de la factura, que es la del renglón excedente.
// Los tickets que SÍ tienen renglón propio no se tocan (ver bug 2026-08-27,
// Reforma D0-260800038: la resta no debe caer en el excedente de otro ticket).
function _reasignarCubiertoSinLineaPropia(mapaPorTicket, movs, cfdi, idsCajaBancos) {
  if (!mapaPorTicket.size) return;
  const facturaKey = `${cfdi.serie}|${cfdi.folio}`;
  const ticketsConLinea = new Set(movs
    .filter(m => m.folioVentaTicket != null && Number(m.debe) > 0 && idsCajaBancos.includes(m.cuentaId))
    .map(m => `${m.serieVentaTicket ?? cfdi.serie}|${m.folioVentaTicket}`));
  for (const [k, monto] of [...mapaPorTicket]) {
    if (k === facturaKey || ticketsConLinea.has(k) || !(monto > 0)) continue;
    mapaPorTicket.delete(k);
    mapaPorTicket.set(facturaKey, parseFloat(((mapaPorTicket.get(facturaKey) ?? 0) + monto).toFixed(2)));
  }
}

async function _fetchCfdisParaPuenteAmplio({ rfc, ejercicio, periodo, tipoCfdi, serie }) {
  const satCfdis = await CFDI.find({
    'emisor.rfc':      rfc,
    ejercicio:         Number(ejercicio),
    periodo:           Number(periodo),
    tipoDeComprobante: tipoCfdi,
    source:            'SAT',
    satStatus:         'Vigente',
    isActive:          true,
    ...(serie ? { serie } : {}),
  }).select('uuid documentosRelacionados receptor metodoPago formaPago serie folio fecha').lean();

  const uuids = satCfdis.map(c => c.uuid);
  const erpCfdis = uuids.length
    ? await CFDI.find({ uuid: { $in: uuids }, source: 'ERP' }).select('uuid documentosRelacionados metodoPago formaPago').lean()
    : [];
  const erpMap = Object.fromEntries(erpCfdis.map(c => [c.uuid, c]));

  // Filtrar aquí (no dejárselo solo a construirMovimientosPuente) para no
  // acarrear miles de CFDIs sin documento relacionado del periodo completo —
  // la mayoría no trae ninguno.
  //
  // `metodoPago` también se fusiona con ERP (no solo `documentosRelacionados`):
  // SAT muchas veces NO trae metodoPago propio (undefined) — sin este merge,
  // `esPPD` en construirMovimientosPuente caía a `false` para esos CFDIs y el
  // cobro se procesaba como PUE (Cargo directo a Bancos, sin Abono a Clientes)
  // en vez de PPD (cuenta puente + Abono) — confirmado con el usuario
  // 2026-08-04, HERROZINC I0-260700082: quedó como asiento descuadrado
  // ($19,037.47 de Cargo sin ninguna contrapartida).
  return satCfdis
    .map(c => {
      const erp = erpMap[c.uuid];
      return {
        ...c,
        documentosRelacionados: erp?.documentosRelacionados ?? c.documentosRelacionados ?? [],
        metodoPago:             c.metodoPago ?? erp?.metodoPago ?? null,
        formaPago:              c.formaPago ?? erp?.formaPago ?? null,
      };
    })
    .filter(c => c.documentosRelacionados.length > 0);
}

// Rango de folios de CONTPAQ reservado por sucursal (confirmado con el
// usuario 2026-07-27) — cada póliza de Ingreso nueva de esa sucursal toma el
// siguiente folio libre DENTRO de su rango, nunca fuera de él. El rango se
// reinicia cada periodo (ejercicio+periodo): el primer folio de la sucursal
// en un mes nuevo siempre es `desde`. Nombres deben coincidir EXACTO con
// CentroCosto.sucursal (ver seed-account-plan.js) — comparación case-insensitive.
const RANGOS_FOLIO_POR_SUCURSAL = [
  { sucursales: ['CEDIS', 'PROMOTORIA'],          desde: 100,  hasta: 199 },
  { sucursales: ['HIDALGO', 'LICITACION HIDALGO'], desde: 300,  hasta: 399 },
  { sucursales: ['CONSTRUCASA'],                  desde: 400,  hasta: 499 },
  { sucursales: ['REFORMA'],                       desde: 500,  hasta: 599 },
  { sucursales: ['SIMBOLOS'],                      desde: 600,  hasta: 699 },
  { sucursales: ['FERROCARRIL'],                   desde: 700,  hasta: 799 },
  { sucursales: ['ATZOMPA'],                       desde: 800,  hasta: 899 },
  { sucursales: ['TEHUANTEPEC'],                   desde: 900,  hasta: 999 },
  { sucursales: ['SANTA ROSA'],                    desde: 1000, hasta: 1099 },
  { sucursales: ['VIGUERA'],                        desde: 1100, hasta: 1199 },
  { sucursales: ['PUERTO ESCONDIDO'],               desde: 1200, hasta: 1299 },
];

function _rangoFolioPorSucursal(sucursal) {
  if (!sucursal) return null;
  const norm = String(sucursal).trim().toUpperCase();
  return RANGOS_FOLIO_POR_SUCURSAL.find(r => r.sucursales.includes(norm)) ?? null;
}

// Folio siguiente disponible dentro del rango de la sucursal — a diferencia
// de un contador que solo sube, aquí una póliza CANCELADA libera su folio
// para que una futura generación lo reutilice (confirmado con el usuario
// 2026-07-27). Una póliza de Ingreso con Contado Y Crédito mezclados ocupa
// DOS folios consecutivos en el export (numero y numero+1, ver
// _conceptoConTipoVenta/bloques en poliza.service.js) aunque en Postgres solo
// exista una fila — por eso se deriva de sus propios movimientos (metodoPago)
// si cada póliza activa ocupó 1 o 2 folios, en vez de asumirlo.
// CEDIS es un caso aparte: además de Contado/Crédito separa Bonificaciones y
// Descuentos/Devoluciones en pólizas propias (ver rama `esCedis` en
// poliza.service.js), consumiendo hasta 6 folios consecutivos desde una sola
// fila de Postgres. Replicar aquí cuántos de esos 6 bloques tuvieron datos
// requeriría duplicar la categorización completa del export, así que para
// una póliza CEDIS (pasada o nueva) siempre se reservan/bloquean los 6 —
// conservador pero sin riesgo de colisión.
const FOLIOS_MAX_CEDIS = 6;

function _esCedisPorSucursal(sucursal) {
  return (sucursal || '').trim().toUpperCase() === 'CEDIS';
}

// Cobranza: contador propio 01–99 por mes, uno solo para todas las sucursales
// (confirmado con el usuario 2026-10-13, PDF "incidencia numo cobranza") —
// ya no comparte el rango por sucursal de Ingreso. Cada póliza de Cobranza
// ocupa un solo folio en el export (un bloque, ver exportContpaqXlsx).
const RANGO_FOLIO_COBRANZA = { desde: 1, hasta: 99 };

async function _folioSiguienteDisponible({ tipoPropuesta, rfc, ejercicio, periodo, rangoFolio, foliosNecesarios, ccBySerieMap, transaction, unFolioPorPoliza = false }) {
  if (!rangoFolio) {
    const max = await Poliza.max('numero', {
      where: { tipo: tipoPropuesta, rfc, ejercicio: Number(ejercicio), periodo: Number(periodo) },
      transaction,
    });
    return { numero: (max || 0) + 1, agotado: false };
  }

  const activas = await Poliza.findAll({
    where: {
      tipo: tipoPropuesta, rfc, ejercicio: Number(ejercicio), periodo: Number(periodo),
      estado: { [Op.ne]: 'cancelada' },
      numero: { [Op.between]: [rangoFolio.desde, rangoFolio.hasta] },
    },
    attributes: ['id', 'numero'],
    include: [{ model: PolizaMovimiento, as: 'movimientos', attributes: ['metodoPago', 'centroCostoId'], required: false }],
    transaction,
  });

  const sucursalDeCentro = (id) => Object.values(ccBySerieMap ?? {}).find(c => String(c.id) === String(id))?.sucursal ?? null;

  const ocupados = new Set();
  for (const p of activas) {
    if (unFolioPorPoliza) { ocupados.add(p.numero); continue; }
    const movs = p.movimientos ?? [];
    const esCedisPast = movs.length > 0 && movs.every(m => _esCedisPorSucursal(sucursalDeCentro(m.centroCostoId)));
    if (esCedisPast) {
      for (let i = 0; i < FOLIOS_MAX_CEDIS; i++) ocupados.add(p.numero + i);
      continue;
    }
    const metodos = new Set(movs.map(m => m.metodoPago));
    const tieneContado = [...metodos].some(m => m !== 'PPD');
    const tieneCredito = metodos.has('PPD');
    ocupados.add(p.numero);
    if (tieneContado && tieneCredito) ocupados.add(p.numero + 1);
  }

  const necesarios = foliosNecesarios ?? 1;
  for (let n = rangoFolio.desde; n <= rangoFolio.hasta - necesarios + 1; n++) {
    let libre = true;
    for (let i = 0; i < necesarios; i++) {
      if (ocupados.has(n + i)) { libre = false; break; }
    }
    if (libre) return { numero: n, agotado: false };
  }
  return { numero: null, agotado: true };
}

// Series de documentosRelacionados (ERP) que identifican una NC como ajuste
// de una venta (bonificación/devolución/cancelación) — mismo catálogo que
// TIPO_MARCADORES de report.controller.js, más 'CANCELACION' (NCs de
// refacturación por cancelación, encontradas 2026-07-17: no traen
// cfdiRelacionados.tipoRelacion poblado, solo este indicador del ERP).
// 'DVE' = "Devolución Especial", variante real del ERP (10 casos, no un typo
// de 'DEV') que tampoco trae cfdiRelacionados.tipoRelacion a nivel SAT —
// sin este marcador la NC nunca se fusiona con ningún día/sucursal
// (encontrado 2026-07-23, UUID B576F5AE-EE3E-449A-B654-9C1A6F44141A).
// 'BEP'/'BXC'/'BN' = variantes de Bonificación (Especial / Por Cambio /
// Cliente Mostrador); 'ANN'/'CES' = variantes de Cancelación (de Anticipos /
// Especial) -- mismo problema de fusión, tipoOrigen ya viene correcto del
// ERP ("Bonificación"/"Cancelación") pero sin este marcador tampoco se
// fusionan (BEP: 5 casos, BN: 42 casos, CES: 1 caso confirmados en base;
// BXC/ANN sin casos aún pero se agregan igual, aportadas por el usuario
// 2026-07-23).
const SERIES_FUSION_NC = ['BCT', 'BON', 'DEV', 'DVE', 'CAC', 'CANCELACION', 'BEP', 'BXC', 'BN', 'ANN', 'CES'];

// Folios (del ERP) referenciados por NCs Serie=CANCELACION dentro del rango
// de fecha efectiva — usado para detectar la factura de REFACTURACIÓN que
// reemplaza la venta cancelada (misma serie que la NC, mismo Folio
// referenciado). Cruce exacto por Folio: NO basta con "documentosRelacionados
// trae algún Serie=propia con Folio distinto al mío" — ese patrón es normal
// en casi cualquier factura del ERP (dato interno sin relación con
// cancelaciones), confirmado con datos reales 2026-07-17 (8 de 9 facturas de
// un día cualquiera lo tenían, falso positivo masivo).
// Factura Global (o a PUBLICO EN GENERAL): nunca es una refacturación — ver
// `esRefacturacion` (caso Atzompa 2026-08-03, FG diaria con tickets cancelados).
function _esFacturaGlobalRefacturacion(cfdi, erp) {
  if (erp?.informacionGlobal?.mes || cfdi?.informacionGlobal?.mes) return true;
  return String(cfdi?.receptor?.rfc ?? '').trim().toUpperCase() === 'XAXX010101000';
}

async function _foliosCancelacionDelDia({ rfc, ejercicio, periodo, fechaInicio, fechaFin }) {
  if (!fechaInicio || !fechaFin) return new Set();
  const uuidsE = await _uuidsPorFechaEfectiva({ rfc, ejercicio, periodo, tipoCfdi: 'E', fechaInicio, fechaFin });
  if (!uuidsE.size) return new Set();
  const docs = await CFDI.find({
    uuid:   { $in: [...uuidsE] },
    source: 'ERP',
    'documentosRelacionados.Serie': 'CANCELACION',
  }).select('serie documentosRelacionados').lean();
  // Claves "SERIE|FOLIO" del TICKET cancelado (2026-11-20): el folio solo se
  // repite entre series (ej. ticket 261100132 existe en F0 y en A0), así que
  // cruzar únicamente por folio confundía tickets de otra sucursal. La serie
  // del ticket sale de la otra entrada del mismo docRel (ej. NC O0-261100471:
  // [{CANCELACION,261100672},{O0,261100672}]); si no viene, la de la NC.
  const claves = new Set();
  for (const d of docs) {
    const rels = d.documentosRelacionados || [];
    for (const dr of rels) {
      if (dr.Serie !== 'CANCELACION' || !dr.Folio) continue;
      const ticket = rels.find(x => x.Serie && x.Serie !== 'CANCELACION' && x.Folio === dr.Folio);
      const serieTicket = String(ticket?.Serie ?? d.serie ?? '').trim().toUpperCase();
      if (serieTicket) claves.add(`${serieTicket}|${dr.Folio}`);
    }
  }
  return _ticketsConCobroYaContabilizado(claves, { rfc, fechaInicio });
}

// Solo cuenta como refacturación (cargo oculto) el ticket cuyo cobro YA está
// en una póliza de Ingreso vigente de un día ANTERIOR (2026-11-20, pedido del
// usuario: "¿no lo puede confundir?"). Kore re-liga el ticket a la factura
// nueva y lo quita de la Factura Global original (verificado: O0-261100433 ya
// no trae O0-261100672); si se regenerara el día de la FG, el cobro saldría de
// ahí y, ocultándolo también aquí, desaparecería de ambos días. Con este
// cruce, si el día anterior ya no lo tiene, el depósito sale el día de la
// refactura. Cruce por `serie_venta_ticket`/`folio_venta_ticket` guardados
// (ej. póliza 1749 Puerto Escondido 18-nov: O0|261100672 $8,220.49).
// COBRO-PENDIENTE-FACTURA no cuenta (2026-12-07, caso Atzompa E0-261200304,
// BBVA 063230 $25,225.86): es solo la hoja informativa del día del cobro, el
// dinero se contabiliza el día de la factura — tomarlo como "ya contabilizado"
// ocultaba el depósito en la refactura y no salía en ningún día.
async function _ticketsConCobroYaContabilizado(claves, { rfc, fechaInicio }) {
  if (!claves.size || !fechaInicio) return new Set();
  const pares = [...claves].map(k => k.split('|'));
  const rows = await sequelize.query(
    `SELECT DISTINCT UPPER(m.serie_venta_ticket) AS serie, m.folio_venta_ticket AS folio
       FROM poliza_movimientos m
       JOIN polizas p ON p.id = m.poliza_id
      WHERE p.tipo = 'I'
        AND p.estado <> 'cancelada'
        AND p.fecha < :fechaInicio
        ${rfc ? 'AND p.rfc = :rfc' : ''}
        AND m.debe > 0
        AND COALESCE(m.tipo_origen, '') NOT ILIKE 'refacturaci%'
        AND COALESCE(m.regla_nombre, '') <> :etiquetaPendiente
        AND (UPPER(m.serie_venta_ticket), m.folio_venta_ticket) IN (:pares)`,
    { replacements: { fechaInicio, rfc, pares, etiquetaPendiente: ETIQUETA_COBRO_PENDIENTE_FACTURA }, type: QueryTypes.SELECT },
  );
  return new Set(rows.map(r => `${r.serie}|${r.folio}`));
}

// Días (anteriores a `fechaInicio`) en que cada ticket ya tiene Cargo en una
// póliza de Ingreso vigente — mismo criterio que `_ticketsConCobroYaContabilizado`,
// pero con el día de la póliza: `SERIE|FOLIO|AAAA-MM-DD` (2026-12-08, tickets
// de Factura Global cobrados otro día, CEDIS A0-261114493).
async function _diasConCargoPorTicket(claves, { rfc, fechaInicio }) {
  if (!claves.size || !fechaInicio) return new Set();
  const pares = [...claves].map(k => { const [s, f] = k.split('|'); return [String(s).toUpperCase(), f]; });
  const rows = await sequelize.query(
    `SELECT DISTINCT UPPER(m.serie_venta_ticket) AS serie, m.folio_venta_ticket AS folio,
            TO_CHAR(p.fecha, 'YYYY-MM-DD') AS dia
       FROM poliza_movimientos m
       JOIN polizas p ON p.id = m.poliza_id
      WHERE p.tipo = 'I'
        AND p.estado <> 'cancelada'
        AND p.fecha < :fechaInicio
        ${rfc ? 'AND p.rfc = :rfc' : ''}
        AND m.debe > 0
        AND COALESCE(m.tipo_origen, '') NOT ILIKE 'refacturaci%'
        AND COALESCE(m.regla_nombre, '') NOT IN (:etiquetas)
        AND (UPPER(m.serie_venta_ticket), m.folio_venta_ticket) IN (:pares)`,
    { replacements: { fechaInicio, rfc, pares, etiquetas: [ETIQUETA_COBRO_PENDIENTE_FACTURA, 'COBRO-DIA-REAL' /* ETIQUETA_COBRO_YA_CONTABILIZADO de cfdi-mapping.service.js */] }, type: QueryTypes.SELECT },
  );
  return new Set(rows.map(r => `${r.serie}|${r.folio}|${r.dia}`));
}

// Busca facturas tipo I canceladas en SAT (dentro del mismo rango de uuids
// por fecha efectiva que ya se usa para las vigentes) que NO tengan ninguna
// NC/sustituto (`cfdiRelacionados`) apuntándoles — esas SÍ están correctamente
// manejadas por el flujo normal de Devolución/Cancelación. Las que quedan sin
// ningún documento que las compense son las huérfanas: el CFDI se canceló
// pero nadie más contabiliza ese dinero. Devuelve los CFDIs listos para unirse
// al batch normal (mismos campos que `filtroBase`).
async function _cfdisCanceladasSinCompensar({ rfc, ejercicio, periodo, uuidsPorFecha }) {
  const filtro = {
    'emisor.rfc':      rfc,
    ejercicio:         Number(ejercicio),
    periodo:           Number(periodo),
    tipoDeComprobante: 'I',
    source:            'SAT',
    satStatus:         'Cancelado',
    ...(uuidsPorFecha ? { uuid: { $in: [...uuidsPorFecha] } } : {}),
    isActive:          true,
  };
  const candidatas = await CFDI.find(filtro)
    .select('uuid tipoDeComprobante metodoPago formaPago fecha folio serie emisor receptor subTotal total descuento impuestos complementoPago conceptos cfdiRelacionados lastComparisonStatus tasaIvaInferida')
    .lean();
  if (!candidatas.length) return [];

  const uuidsCandidatas = candidatas.map(c => c.uuid.toUpperCase());
  const conNC = await CFDI.find({
    'emisor.rfc': rfc,
    $or: [
      { 'cfdiRelacionados.uuid':  { $in: uuidsCandidatas } },
      { 'cfdiRelacionados.uuids': { $in: uuidsCandidatas } },
    ],
  }).select('cfdiRelacionados').lean();
  const uuidsConNC = new Set();
  for (const doc of conNC) {
    for (const r of doc.cfdiRelacionados || []) {
      for (const u of (r.uuids ?? (r.uuid ? [r.uuid] : []))) uuidsConNC.add(String(u).toUpperCase());
    }
  }
  return candidatas.filter(c => !uuidsConNC.has(c.uuid.toUpperCase()));
}

// Lado "cobros sin factura" de `_ligadorPorDocumentosRelacionados`: sin esto el
// mismo cobro saldría en la factura Y en "Cobros pendientes de facturar". Solo
// facturas vigentes timbradas alrededor del día: lo que se factura después sigue
// siendo pendiente ese día.
async function _ligarFacturasDelDia({ cuentas, rfc, centro, fechaInicio, fechaFin }) {
  const folios = [...new Set((cuentas ?? [])
    .filter(c => !(c.serieFactura && c.folioFactura) && c.serieVenta === centro && c.folioVenta)
    .map(c => String(c.folioVenta)))];
  if (!folios.length || !fechaInicio || !fechaFin) return;
  const desde = new Date(`${fechaInicio}T00:00:00Z`); desde.setUTCDate(desde.getUTCDate() - 1);
  const hasta = new Date(`${fechaFin}T23:59:59.999Z`); hasta.setUTCDate(hasta.getUTCDate() + 1);
  try {
    const docs = await CFDI.find({
      'emisor.rfc': rfc, fecha: { $gte: desde, $lte: hasta }, tipoDeComprobante: 'I', source: 'ERP', serie: centro,
      isActive: { $ne: false }, satStatus: { $ne: 'Cancelado' }, 'documentosRelacionados.Folio': { $in: folios },
    }).select('serie folio total documentosRelacionados').lean();
    if (docs?.length) _ligadorPorDocumentosRelacionados(docs)(cuentas);
  } catch (err) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn(`[CobrosSinFactura] No se pudo ligar por documentos relacionados (${err.message}), se omite.`);
  }
}

// Cobros reales (Efectivo/Tarjeta/etc., origen reconocido) de cuentas SIN
// ninguna factura asociada (ni Global ni individual) — dinero real cobrado
// en cajas que el pipeline CFDI-driven no puede representar porque no existe
// ningún CFDI al cual atarlo (confirmado con el usuario 2026-08-20, caso real
// B0 11-ago $759.59). Mismo criterio de reconocimiento/dedupe/filtrado que
// `_prefetchAjustesFacturaPropia` (CBT/APS/MIS/SERIES_CON_AUTH, excluye texto
// Puntos/Saldo a Favor, usa `cobro.monto` cuando solo hay una formaPago).
// Devuelve Map<claveSat, monto> para inyectar como línea aparte (sin CFDI).
async function _cobrosSinFacturaPorCentro({ rfc, centro, fechaInicio, fechaFin }) {
  if (!centro || !fechaInicio || !fechaFin) return [];

  const fechaDesdeISO = new Date(`${fechaInicio}T00:00:00-06:00`).toISOString();
  const fechaHastaISO = new Date(`${fechaFin}T23:59:59.999-06:00`).toISOString();

  let resultado = [];
  try {
    resultado = await obtenerDesglosesCobroAlmacenPorCentro({ rfc, centro, fechaDesde: fechaDesdeISO, fechaHasta: fechaHastaISO });
  } catch (err) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn(`[CobrosSinFactura] Consulta "por centro" falló (${err.message}), se omite este ajuste.`);
    return [];
  }

  // Ventas canceladas/devueltas (2026-08-21, confirmado con el usuario contra
  // el reporte oficial de Movimientos en Caja de Hidalgo/B0 11-ago, caso real
  // B0-260802634 OPERADORA DE FRANQUICIAS SEB $132.59): cuando un ticket SIN
  // factura se cobra y LUEGO se cancela/devuelve en caja (RETD), el ERP no
  // borra el cobro original en `/desgloses-cobro/almacen` — en vez de eso,
  // `/saldos-favor` trae una Devolución (`serieOrigen: 'DEV'`) generada por la
  // MISMA venta (serieVenta/folioVenta), por el monto cancelado. Sin restar
  // esto, esta función sobreestimaba "Cobros sin factura" por cada venta
  // cancelada el mismo día.
  //
  // Corrección 2026-08-26 (confirmado con el usuario, caso real Atzompa/E0
  // 11-ago, venta E0-260801031 $306.40): una Devolución NO siempre significa
  // que el efectivo salió de caja el mismo día — el ERP genera el mismo
  // `serieOrigen: 'DEV'` tanto para un reembolso real en caja (RETD) como para
  // una devolución que se queda como saldo a favor y se USA DESPUÉS en otra
  // venta (aquí: consumido 2 días más tarde en E0-260801333, `usos[].
  // montoUsado` = monto total, `montoSobrante: 0`). En ese segundo caso el
  // efectivo nunca se devolvió — se quedó cobrado el día original y solo
  // cambió de "venta que lo cobró" a "crédito aplicado a otra venta" — restar
  // el monto completo de la venta que lo generó lo hacía desaparecer sin que
  // ninguna otra venta lo "recuperara" (el filtro de texto "SALDO A FAVOR" en
  // el split de abajo ya evita que se cuente de más en la venta que lo usó).
  //
  // Corrección 2026-09-28 (confirmado con el usuario, caso real Hidalgo
  // 25-sep, B0-260906772 CLIENTE MOSTRADOR: $188.27 con tarjeta de débito,
  // DEV-057834 por $188.27, $120.08 usados en B0-260906791, sobrante $68.19):
  // ya NO se resta nada aquí. Antes se restaba la porción sin usar, pero un
  // reembolso real en caja SÍ aparece en `usos[]` (uso cuya venta es
  // "ABO-…", verificado en B0-260802634 y CONSTRUCASA 22-sep C0-260904264),
  // así que lo "disponible" es siempre saldo que se QUEDÓ con el cliente
  // (como SF visible o convertido en Anticipo OPA) — el dinero sigue cobrado
  // y restarlo dejaba Bancos/Caja de menos contra un pasivo que sí se
  // registra. El reembolso real ya se descuenta por su lado: la regla RETD
  // del export (empareja contra este mismo "Cobro sin factura") o
  // `SF-RETIRO-EFECTIVO`.

  // Cobranza de facturas que aún no existen el día del cobro (2026-08-21,
  // confirmado con el usuario: "el cobro debe caer el día que se cobró y la
  // factura o los asientos saldrán cuando se timbre" — caso real Hidalgo
  // B0-260801397, $50,286.19: ticket vendido 29-jul, cobrado en efectivo el
  // 7-ago, pero la Factura Global que lo agrupa no se timbró hasta el 13-ago,
  // 6 días después — muy fuera de `TOLERANCIA_DIAS_FACTURACION_DIFERIDA`
  // (±1 día). Antes esto se perdía por completo: el filtro de arriba
  // descartaba la cuenta por tener `folioFactura`, asumiendo (incorrecto)
  // que el pipeline normal por CFDI ya la cubriría — pero ese pipeline solo
  // procesa candidatos del DÍA que se está generando, y esta factura no
  // pertenece al batch del 7-ago (pertenece al del 13). El dinero real
  // cobrado el 7-ago no debe esperar a que exista la factura: se inyecta
  // aquí mismo, en el día real del cobro, igual que un "cobro sin factura"
  // — la factura seguirá generando su propio asiento de Ingreso/IVA normal
  // el día que se timbre, sin duplicar el cargo (ese día no vuelve a
  // encontrar este cobro porque para entonces sí cae dentro de tolerancia
  // del lado del pipeline normal).
  // `serieFactura`/`folioFactura` vienen VACÍOS en el ERP cuando la factura es
  // 1-a-1 con el ticket (sin agrupar en una Factura Global) — solo se llenan
  // cuando difieren de `serieVenta`/`folioVenta` (bug real 2026-09-03, caso
  // Hidalgo B0-260900073/PEDRO YAIR ORTIZ LUCERO: el CFDI real existe con
  // exactamente esa serie/folio, pero al venir `serieFactura`/`folioFactura`
  // vacíos, `facturaKey` daba `null` y el chequeo de "ya cubierto por el
  // pipeline normal" de abajo nunca se ejecutaba — el cobro se duplicaba acá
  // como "SIN FACTURA" aunque el ticket SÍ tenía su factura). Cuando faltan,
  // se usa `serieVenta`/`folioVenta` como factura candidata — es correcto en
  // el caso 1-a-1, y en el caso agrupado (Factura Global) simplemente no
  // encontrará ningún CFDI con esa serie/folio de ticket, sin efecto.
  const _facturaKeyDe = (cuenta) => (cuenta.serieFactura && cuenta.folioFactura)
    ? `${cuenta.serieFactura}|${cuenta.folioFactura}`
    : (cuenta.serieVenta && cuenta.folioVenta) ? `${cuenta.serieVenta}|${cuenta.folioVenta}` : null;
  // true solo cuando el ERP mandó `serieFactura`/`folioFactura` directo (link
  // confirmado) — false cuando `_facturaKeyDe` tuvo que caer al respaldo
  // `serieVenta`/`folioVenta` (el folio del propio ticket). Ver `facturasPPD`
  // más abajo: esa distinción es la que evita el bug de 2026-09-15.
  const _facturaConfirmada = (cuenta) => !!(cuenta.serieFactura && cuenta.folioFactura);
  await _ligarFacturasDelDia({ cuentas: resultado, rfc, centro, fechaInicio, fechaFin });
  const foliosFacturaReferenciados = new Set();
  for (const cuenta of resultado) {
    const key = _facturaKeyDe(cuenta);
    if (key) foliosFacturaReferenciados.add(key);
  }
  const diaCfdiPorFolioFactura = new Map();
  // Facturas PPD referenciadas — su cobro NUNCA es responsabilidad de este
  // mecanismo (2026-09-15, caso real CEDIS 12-sep, depósito 046510: 3
  // facturas PPD timbradas en junio/julio, cobradas por CFDI de Pago real
  // el 12-sep — Cobranza ya las procesa correctamente, con cuenta bancaria
  // real resuelta). El chequeo de tolerancia de abajo (`diaCfdiPorFolioFactura`
  // + `TOLERANCIA_DIAS_FACTURACION_DIFERIDA`) solo cubre el caso PUE de
  // "factura timbrada 1 día después del cobro" — para PPD, el cobro puede
  // caer semanas o meses después de la factura sin que eso signifique que
  // "no tiene factura": ya tiene, y su cierre es 100% de Cobranza (CFDI de
  // Pago), nunca de este consolidado. Sin este guard, cualquier pago PPD
  // fuera de la ventana de 0-1 día se duplicaba aquí como "COBRO-SIN-FACTURA"
  // además de la línea correcta que ya genera Cobranza — mismo dinero
  // contado dos veces. Ver docstring del archivo: "los cobros de facturas
  // viejas (varios días/semanas antes, cobranza de crédito) siguen excluidos
  // de este mecanismo, esos los maneja Cobranza" — la intención ya estaba
  // documentada, pero nunca se implementó.
  const facturasPPD = new Set();
  if (foliosFacturaReferenciados.size) {
    const orConditions = [...foliosFacturaReferenciados].map(k => {
      const [serie, folio] = k.split('|');
      return { serie, folio };
    });
    const cfdisReferenciados = await CFDI.find({ $or: orConditions }).select('serie folio fecha metodoPago').lean();
    for (const c of cfdisReferenciados) {
      const key = `${c.serie}|${c.folio}`;
      if (c.metodoPago === 'PPD') facturasPPD.add(key);
      const dia = _diaCfdi(c.fecha); // `fecha` propio del CFDI — ver `_diaCfdi`, no `_diaMx`
      // Si hay varios CFDIs con el mismo serie/folio (visto en producción,
      // registros duplicados), se queda con la fecha MÁS TEMPRANA — es la
      // interpretación más conservadora (más probabilidad de estar dentro
      // de tolerancia del cobro real).
      const actual = diaCfdiPorFolioFactura.get(key);
      if (!actual || dia < actual) diaCfdiPorFolioFactura.set(key, dia);
    }
  }

  const globalMismoDiaPorTicket = await _globalesPorTicket({
    tickets: new Set((resultado ?? []).filter(c => c.serieVenta === centro && c.folioVenta).map(c => `${c.serieVenta}|${c.folioVenta}`)),
    fechaInicio, fechaFin,
  });

  const vistos = new Set();
  const porVenta = new Map(); // ventaKey -> [{ clave, monto }], mismo orden en que llegan los cobros
  for (const cuenta of resultado) {
    const facturaKey = _facturaKeyDe(cuenta);
    const ventaKey = `${cuenta.serieVenta}|${cuenta.folioVenta}`;
    // Ventas de OTRA sucursal (`cuenta.serieVenta !== centro`) cobradas aquí:
    // desde 2026-09-09 ese caso lo cubre `construirMovimientosPuente`
    // (bloque "Cobrador directo, sin factura" en cobros-sucursal-puente.service.js)
    // como línea separada de "Cobro de otra sucursal" — no debe ADEMÁS
    // fundirse aquí en el consolidado de Efectivo/Tarjeta como
    // 'COBRO-SIN-FACTURA', o el mismo dinero se cuenta dos veces (caso real:
    // 4 tickets de CEDIS/A0 cobrados en Puerto Escondido/O0, ver
    // [[project_cobrador_directo_ppd_sin_factura_9sep]]). Esta función se
    // queda solo con el caso genuino "vendido y cobrado en la MISMA
    // sucursal, sin factura todavía".
    for (const cobro of (cuenta.cobros ?? [])) {
      if (cobro.claveCentro !== centro) continue;
      if (cuenta.serieVenta && cuenta.serieVenta !== centro) continue;
      const fechaCobroMx = new Date(cobro.fecha);
      fechaCobroMx.setHours(fechaCobroMx.getHours() - 6);
      const diaCobro = fechaCobroMx.toISOString().slice(0, 10);
      if (diaCobro < fechaInicio || diaCobro > fechaFin) continue;
      // Desde el 1-nov va al día de su factura (ver `FECHA_CORTE_COBRO_EN_DIA_FACTURA`),
      // salvo que la factura confirmada por el ERP se haya timbrado antes. Solo
      // la confirmada: el respaldo por folio de ticket puede caer en un CFDI de
      // otro cliente con la misma numeración (ver `_facturaConfirmada`).
      const diaFacturaConfirmada = facturaKey && _facturaConfirmada(cuenta) ? (diaCfdiPorFolioFactura.get(facturaKey) ?? null) : null;
      let pendienteFactura = _cobroVaAlDiaDeFactura(diaCobro, diaFacturaConfirmada);
      // Ticket refacturado (2026-12-07, caso Atzompa E0-261200304, BBVA 063230
      // $25,225.86): estaba en la Factura Global E0-261200042 timbrada el MISMO
      // día del cobro (3-dic); al día siguiente se sacó con NC CANCELACION y se
      // facturó a GRUPO SINERGIA (E0-261200047). Kore re-liga el ticket a la
      // factura nueva y ya no lo trae en el desglose de la global, así que el
      // cobro quedaba "pendiente de facturar" para el 4-dic, donde la refactura
      // lo oculta. Va el día de la global: ahí se cobró y se facturó.
      let enGlobal = null;
      if (pendienteFactura) {
        const fg = globalMismoDiaPorTicket.get(`${ventaKey}|${diaCobro}`);
        if (fg && `${fg.serie}|${fg.folio}` !== facturaKey) {
          pendienteFactura = false;
          enGlobal = `${fg.serie}-${fg.folio}`;
        }
      }

      if (facturaKey) {
        // PPD: su cobro es de Cobranza (CFDI de Pago), sin importar cuánto
        // tiempo pasó desde la factura — ver docstring de `facturasPPD` arriba.
        //
        // BUG CORREGIDO 2026-09-15 (caso real centro A0, 45 tickets/$349,050
        // en 1-15 sep, ej. A0-260704334/JOSE DIAZ MARTINEZ $1,007.13 y
        // A0-260803149/CONCEPCION ESPINOSA MERLIN $5,000.00): este salto
        // confiaba en `facturaKey` sin importar si vino del campo CONFIRMADO
        // del ERP (`serieFactura`/`folioFactura`) o del respaldo por folio de
        // TICKET (`_facturaKeyDe` cae a `serieVenta`/`folioVenta` cuando el
        // ERP no trae los primeros — ver su docstring). El respaldo puede
        // coincidir por pura casualidad de numeración con un CFDI PPD de OTRO
        // cliente sin relación real (confirmado con datos reales: el folio
        // "coincidente" resultaba ser de un cliente completamente distinto).
        // Como el chequeo de tolerancia de abajo se salta a propósito para
        // PPD, no había ninguna otra validación — el ticket se excluía y el
        // dinero desaparecía del export por completo (ni aquí ni en Cobranza,
        // que tampoco tiene ninguna relación real que procesar). Verificado
        // que el caso real que motivó este guard (depósito 046510/046497)
        // SIEMPRE usa el campo confirmado, nunca el respaldo — restringir el
        // salto automático a solo ese campo no le quita nada a ese caso.
        if (facturasPPD.has(facturaKey) && _facturaConfirmada(cuenta)) continue;
        const diaCfdi = diaCfdiPorFolioFactura.get(facturaKey);
        // CFDI existe Y su fecha está dentro de tolerancia del cobro → el
        // pipeline normal por CFDI ya lo cubre (o lo cubrirá) — no duplicar.
        if (diaCfdi && _diferenciaDiasMx(cobro.fecha, diaCfdi) <= TOLERANCIA_DIAS_FACTURACION_DIFERIDA) continue;
      }

      const origen = (cobro.serieOrigen ?? '').toUpperCase();
      // 'CCE' (Cobro Contra Entrega) cobrado en la PROPIA caja SÍ cuenta
      // (confirmado con el usuario 2026-09-24, caso real CONSTRUCASA 22-sep
      // C0-260904218 $849.63, ticket sin factura, el reporte de caja lo suma
      // como efectivo del día). No se duplica con la factura: si ésta existe
      // dentro de tolerancia se salta arriba, y si se timbra después el lado
      // factura lo marca `yaContabilizadoOtroDia` (acepta 'CCE' igual que
      // 'CBT'). Revierte 3e154b2 (2026-09-23), que lo había quitado por
      // precaución (CEDIS 18-sep, $140,928.60) — re-verificado antes de subir.
      // MIS se ignora desde 2026-11-09 (pedido del usuario).
      if (origen !== 'CBT' && origen !== 'APS' && origen !== 'CCE' && !SERIES_CON_AUTH.includes(origen)) continue;

      const dedupeKey = `${cobro.serieOrigen}|${cobro.folioOrigen}|${cuenta.serieVenta}|${cuenta.folioVenta}`;
      if (vistos.has(dedupeKey)) continue;
      vistos.add(dedupeKey);

      const formasPago = cobro.formasPago ?? [];
      for (const fp of formasPago) {
        if (/puntos|saldo\s*a\s*favor/i.test(fp.nombre ?? '')) continue;
        // "ANTICIPO" (bug real 2026-09-14, caso real Santa Rosa 10-sep,
        // ticket M0-260901042 $628.41, claveSat='30'): mismo claveSat='30'
        // que "SALDO A FAVOR" pero texto distinto — ver comentario
        // equivalente en `desglosePagoReal` (línea ~1167) donde SÍ se filtra.
        // Un ticket "sin factura" pagado con aplicación de anticipo no trajo
        // dinero real nuevo a caja (el anticipo ya se reconoció como pasivo
        // al crearse) — sin este filtro se contaba una segunda vez como si
        // fuera efectivo/tarjeta real.
        if (/anticipo/i.test(fp.nombre ?? '')) continue;
        const monto = (formasPago.length === 1 && cobro.monto != null)
          ? Math.abs(Number(cobro.monto) || 0)
          : (Number(fp.monto) || 0);
        const clave = (fp.claveSat ?? '').trim();
        if (!clave || monto <= 0) continue;
        if (!porVenta.has(ventaKey)) porVenta.set(ventaKey, []);
        porVenta.get(ventaKey).push({ clave, monto, pendienteFactura, diaCobro, enGlobal });
      }
    }
  }

  // Restar la Devolución de cada venta cancelada de sus propios renglones
  // (más recientes primero — la cancelación reversa el cobro más reciente de
  // esa venta) antes de devolver el detalle POR TICKET.
  //
  // Corrección 2026-08-27 (confirmado con el usuario): antes se devolvía un
  // solo total agregado por forma de pago (`porClave`), perdiendo a qué
  // ticket pertenecía cada monto — para Transferencia/Tarjeta eso hacía
  // imposible mostrar el número de autorización real (una sola línea de
  // $168,731.13 no puede tener "un" número de autorización, es la suma de
  // varios depósitos distintos). Ahora se devuelve el detalle por ticket
  // (`ventaSerie`/`ventaFolio`/`clave`/`monto`) marcado con
  // `serieVentaTicket`/`folioVentaTicket` al inyectarlo — el mecanismo que
  // YA existe para resolver el banco real por ticket (`bancoRealPorTicket`,
  // `construirBancoRealPorTicket`) lo recoge automáticamente, sin necesidad
  // de una consulta bancaria nueva aquí.
  const detalle = []; // [{ ventaSerie, ventaFolio, clave, monto }]
  for (const [ventaKey, renglones] of porVenta) {
    const [ventaSerie, ventaFolio] = ventaKey.split('|');
    for (const r of renglones) {
      if (r.monto <= 0) continue;
      detalle.push({ ventaSerie, ventaFolio, clave: r.clave, monto: Math.round(r.monto * 100) / 100, pendienteFactura: !!r.pendienteFactura, diaCobro: r.diaCobro ?? null, enGlobal: r.enGlobal ?? null });
    }
  }
  return detalle;
}

// Factura Global (ERP, `informacionGlobal`) de la MISMA sucursal que trae el
// ticket en `documentosRelacionados`, por día propio del CFDI — clave
// "SERIE|FOLIO_TICKET|AAAA-MM-DD" → { serie, folio } de la global. `tickets`:
// claves "SERIE|FOLIO". Ver el caso de refacturación en
// `_cobrosSinFacturaPorCentro` (día del cobro) y `_prefetchAjustesFacturaPropia`
// (día de la refactura).
async function _globalesPorTicket({ tickets, fechaInicio, fechaFin }) {
  const mapa = new Map();
  if (!tickets?.size || !fechaInicio || !fechaFin) return mapa;
  const series = new Set();
  const folios = new Set();
  for (const k of tickets) {
    const [serie, folio] = k.split('|');
    if (serie && folio) { series.add(serie); folios.add(folio); }
  }
  if (!series.size) return mapa;
  // `fecha` del ERP es la hora local guardada como UTC (ver `_diaCfdi`): un día
  // de margen a cada lado y el filtro fino por `_diaCfdi`.
  const desde = new Date(`${fechaInicio}T00:00:00Z`); desde.setUTCDate(desde.getUTCDate() - 1);
  const hasta = new Date(`${fechaFin}T23:59:59.999Z`); hasta.setUTCDate(hasta.getUTCDate() + 1);
  let docs = [];
  try {
    docs = await CFDI.find({
      source: 'ERP',
      serie: { $in: [...series] },
      isActive: { $ne: false },
      'informacionGlobal.mes': { $exists: true, $nin: [null, ''] },
      fecha: { $gte: desde, $lte: hasta },
      documentosRelacionados: { $elemMatch: { Serie: { $in: [...series] }, Folio: { $in: [...folios] } } },
    }).select('serie folio fecha documentosRelacionados').lean();
  } catch (err) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn(`[GlobalesPorTicket] Consulta de Facturas Globales falló (${err.message}), se omite.`);
    return mapa;
  }
  // Global cancelada (2026-12-07, caso CEDIS A0-261113924 del 26-nov, cancelada
  // en el SAT y reemitida el 27-nov como A0-261114493): no cuenta — el cobro
  // va con la global vigente. Basta con que UNA copia (SAT o ERP, hay
  // duplicados del ERP con estado distinto) diga Cancelado.
  const canceladas = new Set();
  if (docs?.length) {
    try {
      const pares = [...new Map(docs.map(d => [`${d.serie}|${d.folio}`, { serie: d.serie, folio: d.folio }])).values()];
      const canc = await CFDI.find({ $or: pares, satStatus: 'Cancelado' }).select('serie folio').lean();
      for (const c of canc ?? []) canceladas.add(`${c.serie}|${c.folio}`);
    } catch (err) {
      const { logger } = require('../../../shared/utils/logger');
      logger.warn(`[GlobalesPorTicket] Consulta de globales canceladas falló (${err.message}), se omite.`);
      return new Map();
    }
  }
  for (const d of docs ?? []) {
    if (canceladas.has(`${d.serie}|${d.folio}`)) continue;
    const dia = _diaCfdi(d.fecha);
    if (!dia || dia < fechaInicio || dia > fechaFin) continue;
    for (const dr of d.documentosRelacionados ?? []) {
      const k = `${dr.Serie}|${dr.Folio}`;
      if (dr.Serie !== d.serie || !tickets.has(k)) continue;
      mapa.set(`${k}|${dia}`, { serie: d.serie, folio: d.folio });
    }
  }
  return mapa;
}

// Saldo a favor USADO en el día real del cobro cuando la factura que lo
// consume se timbra un día distinto (confirmado con el usuario 2026-09-10,
// caso real SD SOLUTIONS/Ferrocarril: factura F0-260900061 timbrada 4-sep
// 22:15, pero su ticket real F0-260900334 usó $2,689.72 de saldo a favor
// (de 3 cuentas SF distintas) el 3-sep 18:50). Mismo principio que
// `_cobrosSinFacturaPorCentro` para Efectivo ("el cobro debe caer el día
// que se cobró, la factura saldrá cuando se timbre") aplicado a SF: el
// mecanismo normal (`_prefetchAjustesFacturaPropia`/`emitirLineaSF`) solo
// emite esta línea como parte de procesar la factura, en SU propio día —
// si el uso real cae en un día distinto, se pierde sin importar qué día se
// genere (ni el del cobro real, que no tiene la factura en su batch, ni el
// de la factura, por el filtro de mismo-día). Esta función es el mecanismo
// INDEPENDIENTE que la muestra en el día real, sin depender de que la
// factura esté en el batch. Para NO duplicar cuando la factura SÍ cae en
// este mismo rango (caso normal, sin desfase), `_prefetchAjustesFacturaPropia`
// ya NO exime por `_viaTicketPropio` el filtro de mismo-día de SF (ver
// comentario ahí) — cada mecanismo cubre exactamente un caso, sin solape.
async function _sfUsadoAntesDeFacturarPorCentro({ rfc, centro, fechaInicio, fechaFin }) {
  if (!centro || !fechaInicio || !fechaFin) return [];

  const fechaDesdeISO = new Date(`${fechaInicio}T00:00:00-06:00`).toISOString();
  const fechaHastaISO = new Date(`${fechaFin}T23:59:59.999-06:00`).toISOString();

  let resultadosSaldos = [];
  try {
    resultadosSaldos = await obtenerSaldosFavorPorCentro({ rfc, centro, fechaDesde: fechaDesdeISO, fechaHasta: fechaHastaISO });
  } catch (err) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn(`[SFUsadoAntesDeFacturar] Consulta "por centro" falló (${err.message}), se omite este ajuste.`);
    return [];
  }

  // SF-OCULTO (confirmado con el usuario, caso real F0-260900222→CAC-078425
  // generado 08:09am, usado 09:00am por F0-260900236, mismo almacén F0,
  // mismo día 3-sep, uso completo): la regla ya establecida de "se genera y
  // se ocupa el mismo día y mismo almacén, completo → sigue oculto" aplica
  // AQUÍ IGUAL — no importa que la FACTURA consumidora se timbre otro día,
  // lo que decide oculto es el par generación/uso, no la factura. Sin este
  // filtro, `_sfUsadoAntesDeFacturarPorCentro` mostraba como línea visible
  // un SF que nunca debió verse en ningún lado (bug real 2026-09-10).
  // `resultadosSaldos` (mismo centro+día que ya se consultó arriba) trae
  // TODAS las generaciones de este almacén ese rango — no hace falta
  // ninguna consulta extra.
  const diaGenPorMarcador = new Map(); // `${serieOrigen}|${folioOrigen}` -> día (México) de la generación
  for (const cuenta of resultadosSaldos) {
    for (const gen of (cuenta.saldosFavorGenerados ?? [])) {
      const marcador = `${(gen.serieOrigen ?? '').toUpperCase()}|${gen.folioOrigen ?? ''}`;
      diaGenPorMarcador.set(marcador, _diaMx(gen.fecha));
    }
  }

  // Usos reales cuyo día cae en este rango — sin importar el día de la
  // factura que los consume (eso se decide después).
  const candidatosUso = [];
  for (const cuenta of resultadosSaldos) {
    for (const u of (cuenta.saldosFavorUsados ?? [])) {
      const diaUso = _diaMx(u.fecha);
      if (!diaUso || diaUso < fechaInicio || diaUso > fechaFin) continue;
      const marcador = `${(u.serieOrigen ?? '').toUpperCase()}|${u.folioOrigen ?? ''}`;
      const diaGen = diaGenPorMarcador.get(marcador);
      if (diaGen && diaGen === diaUso) continue; // oculto: mismo día/almacén, no se muestra
      candidatosUso.push({ cuenta, uso: u });
    }
  }
  if (!candidatosUso.length) return [];

  // Resolver el día real y el cliente de cada factura consumidora conocida
  // — si su propio día CAE en este mismo rango, el mecanismo normal ya la
  // muestra (no duplicar aquí); si no, o si el CFDI aún no sincronizó, se
  // inyecta aquí.
  const facturaKeys = [...new Set(
    candidatosUso.map(({ cuenta }) => `${cuenta.serieFactura || cuenta.serieVenta}|${cuenta.folioFactura || cuenta.folioVenta}`),
  )];
  const orConditions = facturaKeys.map(k => {
    const [serie, folio] = k.split('|');
    return { serie, folio };
  });
  const cfdisFactura = orConditions.length
    ? await CFDI.find({ 'emisor.rfc': rfc, $or: orConditions })
        .select('serie folio fecha uuid receptor').lean()
    : [];
  // La colección CFDI puede tener MÁS DE UN documento para el mismo
  // serie/folio (un "stub" incompleto sincronizado antes que el CFDI
  // completo, mismo patrón confirmado 2026-08-17, caso real FILEMON
  // A0-260801889) — bug real encontrado 2026-09-10, caso NOE ALAN FLORES
  // SANCHEZ/F0-260900096: el stub sin `receptor.nombre` pisaba al documento
  // completo, saliendo "CLIENTE NO IDENTIFICADO" aunque el CFDI real SÍ
  // estaba sincronizado con su nombre. Se prefiere SIEMPRE el documento
  // más completo (con `receptor.nombre`), y solo entre documentos
  // igualmente completos se usa la fecha más temprana como desempate.
  const datosFacturaPorKey = new Map(); // key -> { dia, uuid, nombreCliente, completo }
  for (const c of cfdisFactura) {
    const key = `${c.serie}|${c.folio}`;
    const dia = _diaCfdi(c.fecha); // `fecha` propio del CFDI — ver `_diaCfdi`, no `_diaMx`
    const completo = !!c.receptor?.nombre;
    const actual = datosFacturaPorKey.get(key);
    if (!actual || (completo && !actual.completo) || (completo === actual.completo && dia < actual.dia)) {
      datosFacturaPorKey.set(key, { dia, uuid: c.uuid ?? null, nombreCliente: c.receptor?.nombre ?? null, completo });
    }
  }

  const detalle = [];
  const vistos = new Set();
  for (const { cuenta, uso } of candidatosUso) {
    const facturaKey = `${cuenta.serieFactura || cuenta.serieVenta}|${cuenta.folioFactura || cuenta.folioVenta}`;
    const datosFactura = datosFacturaPorKey.get(facturaKey);
    if (datosFactura?.dia && datosFactura.dia >= fechaInicio && datosFactura.dia <= fechaFin) continue;
    const dedupeKey = `${(uso.serieOrigen ?? '').toUpperCase()}|${uso.folioOrigen ?? ''}|${cuenta.serieVenta}|${cuenta.folioVenta}|${uso.fecha}`;
    if (vistos.has(dedupeKey)) continue;
    vistos.add(dedupeKey);
    const monto = Math.abs(Number(uso.montoUsado) || 0);
    if (monto <= 0) continue;
    detalle.push({
      ventaSerie: cuenta.serieVenta ?? null, ventaFolio: cuenta.folioVenta ?? null,
      // Venta que GENERÓ el saldo (para el concepto, ver `_nombreClienteVentaOrigen`).
      origenSerie: uso.serieVenta ?? null, origenFolio: uso.folioVenta ?? null,
      monto,
      nombreCliente: datosFactura?.nombreCliente ?? 'CLIENTE NO IDENTIFICADO',
      facturaUuid: datosFactura?.uuid ?? null,
    });
  }
  return detalle;
}

function _fmtDMY(fechaISO) {
  const [y, m, d] = fechaISO.split('-');
  return `${d}/${m}/${y}`;
}

function _ultimoDiaDelMes(ejercicio, periodo) {
  return new Date(Date.UTC(Number(ejercicio), Number(periodo), 0)).toISOString().slice(0, 10);
}

// Concepto de pólizas de Ingreso (Contado/Crédito): base sin el calificativo de
// tipo de venta — poliza.service.js lo inserta al exportar según el bloque
// (Contado/Crédito), así la fecha/sucursal salen de esta única fuente y nunca
// se desincronizan entre el encabezado (columna B) y el concepto (columna G).
function _construirConceptoIngresoBase({ centroCostoId, ccBySerieMap, fechaInicio, fechaFin, ejercicio, periodo }) {
  const centro = centroCostoId
    ? Object.values(ccBySerieMap).find(c => String(c.id) === String(centroCostoId))
    : null;
  const sucursal = centro?.sucursal || SUCURSAL_DEFAULT;
  let rango;
  if (fechaInicio && fechaFin && fechaInicio !== fechaFin) {
    rango = `Día: ${_fmtDMY(fechaInicio)} al ${_fmtDMY(fechaFin)}`;
  } else if (fechaInicio) {
    rango = `Día: ${_fmtDMY(fechaInicio)}`;
  } else {
    rango = `Día: ${_fmtDMY(`${ejercicio}-${String(periodo).padStart(2, '0')}-01`)} al ${_fmtDMY(_ultimoDiaDelMes(ejercicio, periodo))}`;
  }
  return `Ingresos por Ventas Suc. ${sucursal} ${rango}`;
}

/**
 * Enriquece en memoria el campo `tasaIvaInferida` de CFDIs tipo P Metadata
 * cuyos UUIDs relacionados se encuentran en erp_cuentas_pendientes.
 * Replica la misma lógica del bloque ERP en balanza-preliminar.service.js.
 * Muta los objetos del array — NO escribe a MongoDB.
 */
async function _enrichTasaIvaErp(cfdis) {
  const sinTasa = cfdis.filter(c =>
    c.tasaIvaInferida == null &&
    !c.complementoPago?.pagos?.length &&
    c.cfdiRelacionados?.length,
  );
  if (!sinTasa.length) return;

  const uuidToIdxs = new Map();
  for (let i = 0; i < sinTasa.length; i++) {
    const uuids = (sinTasa[i].cfdiRelacionados ?? [])
      .flatMap(r => r.uuids ?? [])
      .flatMap(u => u.split(/\s*\|\s*/))
      .map(u => u.trim().toUpperCase())
      .filter(u => u.length >= 32);
    for (const uuid of uuids) {
      if (!uuidToIdxs.has(uuid)) uuidToIdxs.set(uuid, []);
      uuidToIdxs.get(uuid).push(i);
    }
  }
  if (!uuidToIdxs.size) return;

  const erpDocs = await ErpCuentaPendiente.find(
    { folioFiscal: { $in: [...uuidToIdxs.keys()] } },
    { folioFiscal: 1, factorImpuesto: 1, impuesto: 1, subtotal: 1 },
  ).lean();
  if (!erpDocs.length) return;

  const tasasPorIdx = new Map();
  for (const erp of erpDocs) {
    const uuidNorm = (erp.folioFiscal || '').trim().toUpperCase();
    const tasa = erp.factorImpuesto != null
      ? (erp.factorImpuesto > 0 ? '16' : '0')
      : (erp.subtotal > 0 && erp.impuesto != null
          ? (erp.impuesto > 0 ? '16' : '0') : null);
    if (!tasa) continue;
    for (const idx of (uuidToIdxs.get(uuidNorm) ?? [])) {
      if (!tasasPorIdx.has(idx)) tasasPorIdx.set(idx, []);
      tasasPorIdx.get(idx).push(tasa);
    }
  }
  for (const [idx, tasas] of tasasPorIdx) {
    const tiene16 = tasas.some(t => t === '16' || t === 'mixto');
    const tiene0  = tasas.some(t => t === '0'  || t === 'mixto');
    sinTasa[idx].tasaIvaInferida =
      (tiene16 && tiene0) ? 'mixto' : tiene16 ? '16' : tiene0 ? '0' : null;
  }
}

/**
 * Busca las Notas de Crédito (tipo E, tipoRelacion 01/03 — devolución,
 * descuento, bonificación, Club Tuberos) relacionadas a las facturas de
 * Ingreso de este batch, para FUSIONARLAS en la misma póliza de Ingreso en
 * vez de generarse como póliza de Egreso aparte. Confirmado con el usuario:
 * las NC deben vivir dentro de la póliza de la venta que ajustan, no en una
 * póliza de Egreso independiente — así el bloque Contado/Crédito de
 * `poliza.service.js` las puede agrupar y colorear junto a esa venta.
 *
 * Excluye NC que ya tengan movimiento en una póliza activa (mismo criterio
 * que `uuidsYaUsados`, ya resuelto por el caller).
 *
 * fechaInicio/fechaFin (opcionales, generación por día): cuando se generan
 * pólizas por día, la NC debe vivir en la póliza de SU PROPIO día (fecha
 * efectiva ERP/SAT — confirmado con el usuario), no en la del día de la
 * factura que ajusta si cae en un día distinto. Sin fechaInicio/fechaFin
 * (generación de todo el periodo) no se filtra por fecha — comportamiento
 * previo sin cambios.
 *
 * centroCostoId (opcional, generación por sucursal): en modo por día, la NC
 * solo se fusiona si SU PROPIA serie pertenece a esta sucursal — si no, se
 * excluye aquí y se recoge cuando le toque generarse la póliza de su propia
 * sucursal. Requiere `ccBySerieMap` (mapa serie→centro ya resuelto por el
 * caller, se reutiliza para no pagar una consulta extra a Postgres).
 *
 * @param {Array} facturasI - CFDIs tipo I ya cargados/enriquecidos de este batch
 * @param {string} rfc
 * @param {Set<string>} uuidsYaUsados - uuids (mayúsculas) con póliza activa
 * @param {{ejercicio?: number, periodo?: number, fechaInicio?: string, fechaFin?: string, centroCostoId?: string|number, ccBySerieMap?: object}} [opts]
 */
async function _fetchNotasCreditoParaFusion(facturasI, rfc, uuidsYaUsados, opts = {}) {
  const { ejercicio, periodo, fechaInicio, fechaFin, centroCostoId, ccBySerieMap } = opts;
  const facturaUuids = facturasI.map(c => c.uuid).filter(Boolean);

  const relUuidsDe = (c) => (c.cfdiRelacionados ?? [])
    .filter(r => r.tipoRelacion === '01' || r.tipoRelacion === '03')
    .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []));

  // Solo NCs EMITIDAS por esta entidad — una NC donde `rfc` es receptor es una
  // que le dieron a esta entidad como CLIENTE (compra), no una que emitió
  // sobre sus propias ventas. Mismo bug de fondo que ya se corrigió en
  // notInErp/discrepanciasMontos/discrepanciasCriticas (faltaba filtro
  // emisor.rfc) — confirmado con el usuario 2026-07-28 al encontrar un CFDI
  // recibido colado en una póliza de Ingresos vía este mismo patrón de $or.
  const filtroBaseNc = {
    'emisor.rfc':      rfc,
    tipoDeComprobante: 'E',
    source:            'SAT',
    satStatus:         'Vigente',
    isActive:          true,
  };
  const selectNc = 'uuid tipoDeComprobante metodoPago formaPago fecha folio serie emisor receptor subTotal total descuento impuestos complementoPago conceptos cfdiRelacionados tasaIvaInferida';

  let ncs;
  if (fechaInicio && fechaFin) {
    // Generación por día: la NC debe vivir en la póliza de SU PROPIO día
    // (fecha efectiva ERP/SAT — confirmado con el usuario), sin importar si
    // la factura que ajusta cayó en un día distinto y por tanto no está en
    // `facturasI` de este batch. Por eso se busca DIRECTO por la fecha
    // efectiva de la NC, no partiendo de la relación con las facturas del
    // lote (que nunca encontraría una NC cuya factura ya se generó en otro
    // día).
    const uuidsNcDelDia = await _uuidsPorFechaEfectiva({ rfc, ejercicio, periodo, tipoCfdi: 'E', fechaInicio, fechaFin });
    if (!uuidsNcDelDia.size) return [];

    // Algunas NCs (Club Tuberos, cancelaciones-refacturación) no traen
    // cfdiRelacionados.tipoRelacion poblado a nivel SAT — solo se identifican
    // por el indicador documentosRelacionados del ERP (hallazgo 2026-07-17,
    // UUIDs 102A4165.../79B7BB10... no se fusionaban por esto). Se calcula
    // el set de UUIDs con ese indicador para incluirlas también.
    const erpConIndicador = await CFDI.find({
      uuid:   { $in: [...uuidsNcDelDia] },
      source: 'ERP',
      'documentosRelacionados.Serie': { $in: SERIES_FUSION_NC },
    }).select('uuid').lean();
    const uuidsConIndicadorErp = erpConIndicador.map(d => d.uuid);

    // BUG CORREGIDO 2026-09-07 (caso real CONSTRUCASA, venta C0-260900035/
    // Egreso C0-260900036, cancelación COMPLETA de una Factura Final de
    // Anticipo, ambos $3,827.37): mismo problema que el bloque de arriba,
    // pero para NCs tipoRelacion='07' (Aplicación de Anticipo — "Reg 23"/
    // "TO-EGR"). El ERP declara `tipoOrigen: 'Egreso'` y/o su propio
    // `cfdiRelacionados.tipoRelacion='07'`, pero el SAT trae
    // `cfdiRelacionados: []` — sin este indicador, esta función NUNCA las
    // encontraba (ni por el filtro 01/03 ni por el indicador de arriba,
    // pensado solo para BON/BCT/CANCELACION), así que jamás se fusionaban a
    // la póliza de Ingreso de su venta — el ingreso quedaba reconocido sin
    // su reversión, sin ningún error visible.
    const erpConAnticipo07 = await CFDI.find({
      uuid:   { $in: [...uuidsNcDelDia] },
      source: 'ERP',
      $or: [
        { tipoOrigen: 'Egreso' },
        { 'cfdiRelacionados.tipoRelacion': '07' },
      ],
    }).select('uuid').lean();
    const uuidsConAnticipo07Erp = erpConAnticipo07.map(d => d.uuid);

    const ncsRaw = await CFDI.find({
      ...filtroBaseNc,
      uuid: { $in: [...uuidsNcDelDia] },
      $or: [
        { 'cfdiRelacionados.tipoRelacion': { $in: ['01', '03'] } },
        { uuid: { $in: uuidsConIndicadorErp } },
        { uuid: { $in: uuidsConAnticipo07Erp } },
      ],
    })
      .select(selectNc)
      .lean();
    ncs = ncsRaw.filter(nc => !uuidsYaUsados.has((nc.uuid || '').toUpperCase()));
    // Generación por sucursal (centroCostoId presente): la NC solo debe
    // fusionarse aquí si SU PROPIA serie pertenece a esta sucursal — si no,
    // se estaba colando en la póliza de una sucursal ajena (bug real
    // reportado: "seleccioné solo Atzompa y me manda de más sucursales").
    if (centroCostoId && ccBySerieMap) {
      ncs = ncs.filter(nc => String(ccBySerieMap[nc.serie]?.id ?? '') === String(centroCostoId));
    }
  } else {
    // Generación de todo el periodo: comportamiento original, por relación
    // con las facturas ya cargadas en este batch. NOTA: a diferencia del
    // branch por día, aquí NO se agrega el indicador documentosRelacionados
    // (BCT/CANCELACION/etc.) — esas NCs no tienen cfdiRelacionados.uuid, así
    // que el matching por relUuidsDe()/facturaSet nunca las encontraría de
    // todos modos; requeriría matching por serie+folio, no por UUID. Pendiente
    // si se necesita generación de periodo completo (no por día) con estas NCs.
    if (!facturaUuids.length) return [];
    const ncsRaw = await CFDI.find({ ...filtroBaseNc, 'cfdiRelacionados.tipoRelacion': { $in: ['01', '03'] } }).select(selectNc).lean();
    const facturaSet = new Set(facturaUuids.map(u => u.toUpperCase()));
    ncs = ncsRaw.filter(nc =>
      !uuidsYaUsados.has((nc.uuid || '').toUpperCase()) &&
      relUuidsDe(nc).some(u => facturaSet.has((u || '').toUpperCase())),
    );
  }
  if (!ncs.length) return [];

  await repararSubtotalDesdeXml(ncs);

  // Enriquecer con ERP — mismo patrón que el resto del pipeline.
  const uuidsSinMeta = ncs
    .filter(c => !c.formaPago || !c.metodoPago || !c.conceptos?.length)
    .map(c => c.uuid);
  let erpMetaMap = {};
  if (uuidsSinMeta.length) {
    const erpCfdis = await CFDI.find({ uuid: { $in: uuidsSinMeta }, source: 'ERP' })
      .select('uuid formaPago metodoPago conceptos impuestos tipoOrigen cfdiRelacionados documentosRelacionados').lean();
    erpMetaMap = Object.fromEntries(erpCfdis.map(c => [c.uuid, c]));
  }
  // NC SAT ya completa (no pasa por el enriquecimiento de arriba): solo se toma
  // del ERP su documentosRelacionados para el marcador del concepto (columna H,
  // "Cliente / CAC-079958" en vez de "Cliente / H0-261000130") — en un campo
  // aparte para no alterar nada más que lea documentosRelacionados (SF
  // generado, etc.). Caso real Tehuantepec 7-oct, H0-261000130 / CAC-079958.
  const uuidsCompletas = ncs.map(c => c.uuid).filter(u => u && !erpMetaMap[u]);
  const docsRelErpPorUuid = {};
  if (uuidsCompletas.length) {
    const erpDocs = await CFDI.find({ uuid: { $in: uuidsCompletas }, source: 'ERP', 'documentosRelacionados.0': { $exists: true } })
      .select('uuid documentosRelacionados').lean();
    for (const d of erpDocs) docsRelErpPorUuid[d.uuid] = d.documentosRelacionados;
  }
  const ncsEnriquecidas = ncs.map(cfdi => {
    const erp = erpMetaMap[cfdi.uuid];
    if (!erp) {
      const docsRelErp = docsRelErpPorUuid[cfdi.uuid];
      return docsRelErp ? { ...cfdi, documentosRelacionadosConcepto: docsRelErp } : cfdi;
    }
    const satHasTraslados = cfdi.conceptos?.some(con => con.impuestos?.traslados?.length);
    const relSAT     = cfdi.cfdiRelacionados ?? [];
    const tiposEnSAT = new Set(relSAT.map(r => r.tipoRelacion));
    const relERP     = (erp.cfdiRelacionados ?? []).filter(r => !tiposEnSAT.has(r.tipoRelacion));
    const esBCT = erp.documentosRelacionados?.some(d => d.Serie === 'BCT');
    const esBON = !esBCT && erp.documentosRelacionados?.some(d => (d.Serie ?? '').startsWith('BON'));
    return {
      ...cfdi,
      formaPago:              cfdi.formaPago  || erp.formaPago,
      metodoPago:             cfdi.metodoPago || erp.metodoPago,
      conceptos:              satHasTraslados ? cfdi.conceptos : (erp.conceptos?.length ? erp.conceptos : cfdi.conceptos ?? []),
      impuestos:              erp.impuestos ?? cfdi.impuestos,
      tipoOrigen:             esBCT ? 'Bonificación Club Tuberos' : esBON ? 'Bonificación' : (cfdi.tipoOrigen ?? erp.tipoOrigen ?? null),
      documentosRelacionados: erp.documentosRelacionados ?? cfdi.documentosRelacionados ?? [],
      cfdiRelacionados:       relERP.length ? [...relSAT, ...relERP] : relSAT,
    };
  });

  _normalizarEgresoPue99(ncsEnriquecidas);

  // metodoPago/formaPago reales de la factura relacionada: primero se busca
  // entre las ya cargadas en este mismo batch (sin costo extra de query); lo
  // que falte (factura de otro periodo) se resuelve con una consulta puntual.
  // metodoPagoPorFactura (solo metodoPago) alimenta _normalizarEgresoCondonacion
  // (formaPago=15); facturaRelacionadaMeta (metodoPago+formaPago) alimenta
  // _normalizarEgresoSegunFacturaRelacionada (medios de pago reales).
  // Sin depender del orden de las copias SAT/ERP — ver `_metaFacturasRelacionadas`.
  const { metodoPago: metodoPagoPorFactura, meta: facturaRelacionadaMeta } = _metaFacturasRelacionadas(facturasI, { mayusculas: true });
  const faltantes = [...new Set(ncsEnriquecidas.flatMap(relUuidsDe))]
    .map(u => (u || '').toUpperCase())
    .filter(u => metodoPagoPorFactura[u] == null);
  if (faltantes.length) {
    const extra = await CFDI.find({ uuid: { $in: faltantes } }).select('uuid source metodoPago formaPago').lean();
    const { metodoPago: mpExtra, meta: metaExtra } = _metaFacturasRelacionadas(extra, { mayusculas: true });
    for (const k of Object.keys(mpExtra)) {
      if (mpExtra[k] != null || metodoPagoPorFactura[k] == null) metodoPagoPorFactura[k] = mpExtra[k] ?? metodoPagoPorFactura[k];
      facturaRelacionadaMeta[k] = {
        metodoPago: facturaRelacionadaMeta[k]?.metodoPago ?? metaExtra[k].metodoPago,
        formaPago:  facturaRelacionadaMeta[k]?.formaPago  ?? metaExtra[k].formaPago,
      };
    }
  }
  _normalizarEgresoCondonacion(ncsEnriquecidas, metodoPagoPorFactura);
  _normalizarEgresoSegunFacturaRelacionada(ncsEnriquecidas, facturaRelacionadaMeta);

  return ncsEnriquecidas;
}

/**
 * Genera una PROPUESTA de póliza a partir de los CFDIs vigentes del periodo
 * que aún no tienen movimiento contable registrado.
 *
 * No guarda nada en base de datos — devuelve el objeto para que el
 * frontend lo muestre en el modal de revisión.
 */
const LIMITE_CFDIS = 500;
const CHUNK_SIZE   = 200;

async function generarPropuesta({ rfc, ejercicio, periodo, tipoPropuesta = 'D', tipoCfdi, centroCostoId, fechaInicio, fechaFin, formaPagoFiltro }) {
  if (!rfc)       throw new BadRequestError('RFC requerido');
  if (!ejercicio) throw new BadRequestError('Ejercicio requerido');
  if (!periodo)   throw new BadRequestError('Periodo requerido');
  if (!tipoCfdi)  throw new BadRequestError('Debes seleccionar el tipo de CFDI a procesar (I, E o P)');

  // Cobranza (Pagos, tipoCfdi='P'): generación TOTALMENTE independiente — ver
  // cobranza-poliza-generator.service.js. Ni una sola línea de abajo (pensada
  // para Ingreso/Egreso) se ejecuta para Pagos; el require es perezoso (no en
  // el top del archivo) para evitar un ciclo, ya que ese módulo reutiliza
  // utilidades de numeración de folio exportadas de aquí (2026-09-01,
  // confirmado con el usuario: la generación de Cobranza no debe compartir
  // código con la de Ingreso, solo utilería genérica sin lógica de negocio).
  if (tipoCfdi === 'P') {
    return require('./cobranza-poliza-generator.service').generarPropuestaCobranza({
      rfc, ejercicio, periodo, tipoPropuesta, centroCostoId, fechaInicio, fechaFin, formaPagoFiltro,
    });
  }

  // 1. UUIDs ya contabilizados — solo los del RFC solicitado (JOIN con polizas)
  const yaContabilizados = await PolizaMovimiento.findAll({
    // tipoOrigen != 'Cobro Sucursal': esas líneas solo REFERENCIAN el CFDI
    // (ej. una Factura Global citada por construirMovimientosPuente como
    // `cfdiOriginal` de varios tickets cruzados) — no registran su propia
    // venta. Sin esta exclusión, en cuanto la Global se cita una vez queda
    // "ya contabilizada" para siempre y su propia línea de Venta (Ingresos +
    // IVA) nunca se genera en ningún día (confirmado con el usuario
    // 2026-08-04: Global I0-260700155 nunca aparecía como Venta).
    // reglaNombre != 'COS': mismo problema, otra variante — el Cargo del
    // mecanismo "cobrosCobradoraDirecta" (línea ~2506) etiqueta su propia
    // mitad del par cruzado como tipoOrigen='Venta' (a propósito, para que
    // entre al consolidado de Depósitos de la sucursal COBRADORA), pero eso
    // la deja indistinguible de la Venta real de la Factura Global — vuelve a
    // marcarla "ya contabilizada" para siempre en la sucursal VENDEDORA (caso
    // real confirmado 2026-08-17: VIGUERA N0-260800019 nunca generaba su
    // línea de Venta porque el ticket 260800046 cobrado en otra sucursal ya
    // había insertado esta fila). 'COS' es el único reglaNombre que usa este
    // mecanismo (nunca lo usa una regla de mapeo real). `[Op.or]` con
    // `reglaNombre: null` porque `!=` en SQL no matchea NULL — sin esto,
    // cualquier Venta normal con reglaNombre NULL se excluiría por error de
    // "ya contabilizados" (nunca se marcaría como ya usada).
    // tipoOrigen != 'Cargo Especial' (2026-09-29): SF/Puntos usados solo
    // REFERENCIAN la factura consumidora (ej. `_sfUsadoAntesDeFacturarPorCentro`
    // pone la UUID de la factura en el SF del día real del uso) — sin esto,
    // si la póliza del día del uso se generaba antes que la del día de la
    // factura, la factura quedaba "ya contabilizada" y su Venta nunca salía
    // (caso real: Global CEDIS A0-260916986 $219,253.77 del 28-sep, excluida
    // por el SF de YANELI PEREZ TOLEDO en la póliza del 26-sep). La venta
    // propia de una factura siempre trae renglones 'Venta', que sí marcan.
    where: {
      cfdiUuid:   { [Op.ne]: null },
      tipoOrigen: { [Op.notIn]: ['Cobro Sucursal', TIPO_ORIGEN_CARGO_ESPECIAL] },
      [Op.and]: [
        { [Op.or]: [{ reglaNombre: { [Op.ne]: 'COS' } }, { reglaNombre: null }] },
        // Cargo de "cobrosCobradoraDirecta" (tipoOrigen='Venta'): desde
        // 2026-09-03 su reglaNombre ya no es 'COS' sino 'EFECTIVO'/'TARJETA'/
        // null (fix "COS-COS"), así que el filtro de arriba dejó de excluirlo
        // y la factura de la sucursal VENDEDORA quedaba "ya contabilizada"
        // sin su Venta (caso real 2026-09-23: Promotoría 21-sep, 10 facturas
        // cobradas en caja de CEDIS; CONSTRUCASA 18-sep, Global C0-260901076).
        // Esa línea es la única con tipoOrigen='Venta' y `serie` vacía
        // (verificado en producción: 392 líneas así, 0 ventas reales sin
        // serie) -- `[Op.ne]: ''` también descarta NULL.
        { [Op.or]: [{ tipoOrigen: { [Op.ne]: 'Venta' } }, { serie: { [Op.ne]: '' } }] },
      ],
    },
    attributes: ['cfdiUuid'],
    include: [{
      model:      Poliza,
      as:         'poliza',
      attributes: [],
      where:      { rfc, estado: { [Op.ne]: 'cancelada' } },
      required:   true,
    }],
    raw: true,
  });
  const uuidsYaUsados = new Set(yaContabilizados.map(m => m.cfdiUuid));

  // 2. CFDIs vigentes del periodo filtrados por tipo
  // Proyección mínima: solo los campos que necesita cfdiToMovimientos
  // fechaInicio/fechaFin (opcionales): acotan el periodo a un rango de días
  // específico — usado por `generarYGuardarPorDia` y por el filtro manual de
  // fecha en la UI. Sin ellos, el comportamiento es el de siempre (mes completo).
  // El filtro usa la fecha EFECTIVA (ERP cuando existe, SAT si no — ver
  // `_uuidsPorFechaEfectiva`), no el `fecha` crudo de SAT.
  const uuidsPorFechaProp = (fechaInicio && fechaFin)
    ? await _uuidsPorFechaEfectiva({ rfc, ejercicio, periodo, tipoCfdi, fechaInicio, fechaFin })
    : null;
  const foliosCancelacionProp = await _foliosCancelacionDelDia({ rfc, ejercicio, periodo, fechaInicio, fechaFin });
  // Solo CFDIs EMITIDOS por esta entidad — con receptor.rfc en el filtro se
  // colaban compras/gastos (CFDIs donde `rfc` es cliente de un tercero) dentro
  // de la póliza de Ingresos de sus propias ventas (confirmado con el usuario
  // 2026-07-28, mismo patrón de bug ya corregido en notInErp/discrepancias*).
  const filtroBase = {
    'emisor.rfc':      rfc,
    ejercicio:         Number(ejercicio),
    periodo:           Number(periodo),
    tipoDeComprobante: tipoCfdi,
    source:            'SAT',
    satStatus:         'Vigente',
    ...(uuidsPorFechaProp ? { uuid: { $in: [...uuidsPorFechaProp] } } : {}),
    isActive:          true,
  };

  const totalEncontrados = await CFDI.countDocuments(filtroBase);
  if (totalEncontrados > LIMITE_CFDIS) {
    throw new BadRequestError(
      `Se encontraron ${totalEncontrados} CFDIs tipo ${tipoCfdi} en este periodo. ` +
      `El límite por operación es ${LIMITE_CFDIS}. Divide el proceso por fuente (ERP/SAT) ` +
      `o contacta a soporte para procesamiento por lotes.`,
    );
  }

  const cfdis = await CFDI.find(filtroBase)
    .select('uuid tipoDeComprobante metodoPago formaPago fecha folio serie emisor receptor subTotal total descuento impuestos complementoPago conceptos cfdiRelacionados lastComparisonStatus tasaIvaInferida')
    .lean();

  // Facturas tipo I canceladas en SAT SIN ninguna NC/sustituto que las
  // compense: el CFDI se canceló pero el dinero SÍ entró y quedó huérfano.
  // NO se procesan con la regla normal (eso reconocería Ingresos/IVA de un
  // CFDI sin efecto fiscal) — se les da un asiento aparte más abajo (solo
  // Cargo Caja/Bancos por el cobro real contra Anticipos de Clientes, ver
  // `_asientosCanceladasConCobroReal`), confirmado con el usuario 2026-08-20
  // caso real B0-260801159 ($41,533.90 Efectivo).
  const cfdisCanceladasSinCompensarProp = tipoCfdi === 'I'
    ? await _cfdisCanceladasSinCompensar({ rfc, ejercicio, periodo, uuidsPorFecha: uuidsPorFechaProp })
    : [];

  await repararSubtotalDesdeXml(cfdis);

  // Filtro por forma de pago (solo Cobranza/Pagos) — ver `FORMA_PAGO_A_CATEGORIA`.
  const cfdisSinPoliza = cfdis.filter(c =>
    !uuidsYaUsados.has(c.uuid) &&
    (!formaPagoFiltro || tipoCfdi !== 'P' || FORMA_PAGO_A_CATEGORIA[_formaPagoResuelta(c)] === formaPagoFiltro),
  );

  // Antes ambos casos (cero CFDIs encontrados vs. todos ya poliza'dos) tiraban
  // el mismo mensaje "ya tienen póliza registrada" — confuso cuando en
  // realidad no se encontró ningún CFDI (ej. día sin facturas al generar "por
  // día"): no había nada que contabilizar, no que ya estuviera contabilizado.
  if (cfdis.length === 0) {
    const rango = (fechaInicio && fechaFin)
      ? (fechaInicio === fechaFin ? `el día ${fechaInicio}` : `el rango ${fechaInicio} a ${fechaFin}`)
      : `el periodo ${periodo}/${ejercicio}`;
    throw new BadRequestError(`No se encontró ningún CFDI tipo ${tipoCfdi} para ${rango}`);
  }
  if (cfdisSinPoliza.length === 0) {
    throw new BadRequestError('Todos los CFDIs vigentes del periodo ya tienen póliza registrada');
  }

  // 3. Cargar reglas activas (cacheadas 60s)
  const rules = await _getRulesActive();

  // 4. Pre-fetch tipoDeComprobante de CFDIs relacionados para discriminador relacionadoTipo
  // (r.uuid singular o r.uuids array — cfdiRelacionados usa ambas formas según el origen).
  const relTipoUuidsProp = [...new Set(
    cfdisSinPoliza
      .flatMap(c => (c.cfdiRelacionados || []).flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))),
  )];
  const relTipoCfdisArr = relTipoUuidsProp.length
    ? await CFDI.find({ uuid: { $in: relTipoUuidsProp } })
        .select('uuid source tipoDeComprobante metodoPago formaPago').lean()
    : [];
  const relTipoMap = Object.fromEntries(relTipoCfdisArr.map(c => [c.uuid, c.tipoDeComprobante]));
  // uuid de factura → su metodoPago (para _normalizarEgresoCondonacion, NCs
  // formaPago=15) y → metodoPago+formaPago (para
  // _normalizarEgresoSegunFacturaRelacionada) — sin depender del orden de las
  // copias SAT/ERP, ver `_metaFacturasRelacionadas`.
  const { metodoPago: relMetodoPagoMap, meta: relFacturaMetaMap } = _metaFacturasRelacionadas(relTipoCfdisArr);

  // Inyectar _relacionadoTipo en cada CFDI antes del matching
  const cfdisSinPolizaEnriquecidos = cfdisSinPoliza.map(cfdi => {
    const primerUuid = (cfdi.cfdiRelacionados || [])[0]?.uuid;
    return primerUuid && relTipoMap[primerUuid]
      ? { ...cfdi, _relacionadoTipo: relTipoMap[primerUuid] }
      : cfdi;
  });

  // Enriquecer CFDIs SAT con datos del homólogo ERP — misma lógica que balanza-preliminar
  // para que el matching de reglas produzca movimientos idénticos a la balanza.
  const uuidsSinMeta = new Set(
    cfdisSinPolizaEnriquecidos
      .filter(c => c.uuid && (
        !c.formaPago ||
        !c.metodoPago ||
        !c.conceptos?.length ||
        c.conceptos.every(con => !(con.impuestos?.traslados?.length)) ||
        (c.tipoDeComprobante === 'I' && c.metodoPago === 'PPD') ||
        // Enriquecer también sustitutos (tipoRelacion='04'): se conservan en
        // la póliza y necesitan formaPago/conceptos/tipoOrigen del ERP.
        (['E', 'P'].includes(c.tipoDeComprobante) && c.cfdiRelacionados?.length > 0) ||
        // Factura Final de Anticipo (formaPago='30', marcador interno del ERP,
        // no un c_FormaPago real del SAT) sin tipoRelacion='07' declarado a
        // nivel SAT (caso real 2026-08-25, MONSAN B0-260801098/EDDCAB96: SAT
        // trae cfdiRelacionados=[] pero el ERP sí trae 2 entradas tipoRelacion
        // 07) — sin esto, `_rel07UuidsSinReglaGuard`/`rel07SinReglaProp` nunca
        // encontraba la relación con el anticipo (solo miraba `cfdiRelacionados`
        // ya mezclado, que se quedaba vacío porque este CFDI ya venía "completo"
        // a nivel SAT y no disparaba ningún otro motivo de enriquecimiento).
        (c.tipoDeComprobante === 'I' && c.formaPago === '30' && !c.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
      ))
      .map(c => c.uuid),
  );
  let erpMetaMap = {};
  if (uuidsSinMeta.size) {
    const erpCfdis = await CFDI.find({
      uuid:   { $in: [...uuidsSinMeta] },
      source: 'ERP',
    }).select('uuid formaPago metodoPago conceptos impuestos tipoOrigen cfdiRelacionados documentosRelacionados informacionGlobal').lean();
    erpMetaMap = Object.fromEntries(erpCfdis.map(c => [c.uuid, c]));
  }
  const cfdisSinPolizaFinal = cfdisSinPolizaEnriquecidos.map(cfdi => {
    const erp = erpMetaMap[cfdi.uuid];
    if (!erp) return cfdi;
    const satHasTraslados     = cfdi.conceptos?.some(con => con.impuestos?.traslados?.length);
    const satHasBaseTraslados = (cfdi.impuestos?.traslados ?? []).some(t => (t.base ?? 0) > 0);
    const relSAT    = cfdi.cfdiRelacionados ?? [];
    const tiposEnSAT = new Set(relSAT.map(r => r.tipoRelacion));
    const relERP    = (erp.cfdiRelacionados ?? []).filter(r => !tiposEnSAT.has(r.tipoRelacion));
    const metodoPagoFinal = (cfdi.metodoPago === 'PPD' && erp.metodoPago === 'PUE')
      ? 'PUE' : (cfdi.metodoPago || erp.metodoPago);
    const esBCT = erp.documentosRelacionados?.some(d => d.Serie === 'BCT');
    const esBON = !esBCT && erp.documentosRelacionados?.some(d => (d.Serie ?? '').startsWith('BON'));
    // Refacturación (factura nueva que reemplaza una venta cancelada, misma
    // serie/sucursal, Folio referenciado coincide con el que referencia una
    // NC Serie=CANCELACION del mismo día) — confirmado con el usuario
    // 2026-07-17: su cargo (dinero en banco/caja) ya está contabilizado en el
    // asiento de la CANCELACION original, así que no debe consolidarse como
    // depósito nuevo (ver `esRefacturacion` en poliza.service.js). Cruce
    // exacto por Folio contra `foliosCancelacionProp` — ver comentario en
    // `_foliosCancelacionDelDia`. Prerequisito adicional: el CFDI debe declarar
    // `tipoRelacion='04'` (Sustitución) en sus `cfdiRelacionados` SAT — sin
    // esto, las devoluciones de tickets individuales dentro de un FG disparan
    // falsos positivos (caso real Atzompa 2026-08-03: tickets 260800116/135
    // devueltos ese día aparecen en `foliosCancelacion` Y en el docRel del FG,
    // marcando el FG entero como refacturación cuando en realidad es el FG
    // diario normal con tickets cancelados). Una refacturación real siempre
    // declara `tipoRelacion='04'` en el XML SAT; un FG con devoluciones no.
    //
    // CAMBIO 2026-11-20 (caso real Puerto Escondido O0-261100474, ticket
    // O0-261100672): el prerequisito `tipoRelacion='04'` se reemplaza por
    // "NO es Factura Global". Kore timbra la refactura SIN relación 04 (solo
    // la NC CANCELACION trae relación 01 a la FG), así que nunca se detectaba
    // y su cobro (transferencia 059361 $8,220.49, ya contado el 18-nov dentro
    // de la FG O0-261100433) volvía a salir como depósito el 19-nov. Además,
    // desde 2026-11-12 todo CFDI con 04 va a "CFDIs Sustitutos" y no se
    // contabiliza, así que con el 04 la regla ya no aplicaba nunca. El falso
    // positivo de Atzompa (FG diaria con tickets cancelados) sigue cubierto:
    // la FG es global (InformacionGlobal / PUBLICO EN GENERAL).
    const esRefacturacion = !esBCT && !esBON &&
      !_esFacturaGlobalRefacturacion(cfdi, erp) &&
      erp.documentosRelacionados?.some(d => d.Serie === cfdi.serie && foliosCancelacionProp.has(`${String(d.Serie).toUpperCase()}|${d.Folio}`));
    return {
      ...cfdi,
      formaPago:              cfdi.formaPago  || erp.formaPago,
      metodoPago:             metodoPagoFinal,
      conceptos:              satHasTraslados     ? cfdi.conceptos : (erp.conceptos?.length ? erp.conceptos : cfdi.conceptos ?? []),
      impuestos:              satHasBaseTraslados  ? cfdi.impuestos : (erp.impuestos ?? cfdi.impuestos),
      tipoOrigen:             esBCT ? 'Bonificación Club Tuberos' : esBON ? 'Bonificación' : esRefacturacion ? 'Refacturación' : (cfdi.tipoOrigen ?? erp.tipoOrigen ?? null),
      documentosRelacionados: erp.documentosRelacionados ?? cfdi.documentosRelacionados ?? [],
      cfdiRelacionados:       relERP.length ? [...relSAT, ...relERP] : relSAT,
    };
  });

  // Completar relMetodoPagoMap/relFacturaMetaMap con relacionados que solo
  // aparecieron tras el merge ERP — ver `_completarRelacionadosPostMerge`.
  await _completarRelacionadosPostMerge(cfdisSinPolizaFinal, relMetodoPagoMap, relFacturaMetaMap);

  // Enriquecer tasaIvaInferida en memoria para CFDIs P Metadata.
  // Paso 1: facturas relacionadas en MongoDB SAT. Paso 2: fallback ERP.
  if (tipoCfdi === 'P') {
    await _enrichTasaIvaFromRelatedCfdis(cfdisSinPolizaFinal);
    await _enrichTasaIvaErp(cfdisSinPolizaFinal);
  }

  // Normalización: E PUE formaPago=99 → PPD (en memoria, antes de matching)
  _normalizarEgresoPue99(cfdisSinPolizaFinal);
  // Normalización: E formaPago=15 (Condonación) → metodoPago real de la factura relacionada
  _normalizarEgresoCondonacion(cfdisSinPolizaFinal, relMetodoPagoMap);
  // Normalización: E con medio de pago real (Efectivo/Cheque/Transferencia/Tarjeta)
  // que ajusta una factura PPD nunca cobrada → formaPago+metodoPago de esa factura.
  _normalizarEgresoSegunFacturaRelacionada(cfdisSinPolizaFinal, relFacturaMetaMap);

  // Excluir el CFDI cancelado cuando existe un sustituto (tipoRelacion='04').
  const _canceladosPorSustitutoProp = new Set(
    cfdisSinPolizaFinal
      .filter(c => c.cfdiRelacionados?.some(r => r.tipoRelacion === '04'))
      .flatMap(c => (c.cfdiRelacionados || [])
        .filter(r => r.tipoRelacion === '04')
        .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))
        .flatMap(_splitUuids)
        .map(u => u.toUpperCase())
      )
  );
  // Sustitutos cuyo original es de un periodo ya cerrado (o no se pudo
  // determinar su periodo) se excluyen y se listan aparte (`sustitutos`) para
  // revisión manual — ver _particionarSustitutosPorRiesgo. Los del MISMO
  // periodo (`mismoPeriodo`) se contabilizan automático más abajo: el
  // sustituto entra normal al batch, y el original se agrega aparte con su
  // asiento + reversión (ver `cfdisOriginalesCanceladosProp`).
  const sustitutosEnriquecidosProp = await _enriquecerSustitutosConPeriodoOriginal(_extraerSustitutos(cfdisSinPolizaFinal));
  const { excluidos: sustitutosClasificadosProp } = _particionarSustitutosPorRiesgo(sustitutosEnriquecidosProp, { uuidsYaUsados, ejercicio, periodo });
  const sustitutosMismoPeriodoProp = sustitutosClasificadosProp.filter(s => s.mismoPeriodo);
  let sustitutosProp = sustitutosClasificadosProp.filter(s => !s.mismoPeriodo);
  const _uuidsSustitutosExcluidosProp = new Set(sustitutosProp.map(s => s.uuid?.toUpperCase()).filter(Boolean));

  const cfdisSinPolizaFinalFiltradoSustituto = (_canceladosPorSustitutoProp.size || _uuidsSustitutosExcluidosProp.size)
    ? cfdisSinPolizaFinal.filter(c =>
        !_canceladosPorSustitutoProp.has(c.uuid?.toUpperCase() ?? '') &&
        !_uuidsSustitutosExcluidosProp.has(c.uuid?.toUpperCase() ?? '')
      )
    : cfdisSinPolizaFinal;

  // Centro de costo por serie de facturación del CFDI (asignación automática).
  // Se resuelve aquí (antes del matching de reglas) para poder filtrar por
  // sucursal cuando se pide una sola, y se reutiliza más abajo para etiquetar
  // cada movimiento — evita una segunda consulta a Postgres.
  const ccBySerieMapProp = await centrosSvc.resolveBySerieMap();
  sustitutosProp = _sustitutosDelCentro(sustitutosProp, { centroCostoId, ccBySerieMap: ccBySerieMapProp });

  const cfdisSinPolizaFinalFiltrado = centroCostoId
    ? cfdisSinPolizaFinalFiltradoSustituto.filter(c =>
        String(ccBySerieMapProp[c.serie]?.id ?? '') === String(centroCostoId),
      )
    : cfdisSinPolizaFinalFiltradoSustituto;

  if (centroCostoId && cfdisSinPolizaFinalFiltrado.length === 0) {
    const totalSinPoliza = cfdisSinPolizaFinalFiltradoSustituto.length;
    const totalCfdis     = cfdis.length;
    const totalUsados    = cfdis.filter(c => uuidsYaUsados.has(c.uuid)).length;
    const seriesEncontradas = [...new Set(cfdisSinPolizaFinalFiltradoSustituto.map(c => c.serie).filter(Boolean))].join(', ') || '(ninguna)';
    throw new BadRequestError(
      `No hay CFDIs sin póliza para la sucursal seleccionada en este periodo. ` +
      `(Total CFDIs del periodo: ${totalCfdis}, ya en póliza: ${totalUsados}, sin póliza: ${totalSinPoliza}, series disponibles: ${seriesEncontradas})`,
    );
  }

  // Fusionar NC (tipo E) relacionadas a estas facturas en la MISMA póliza de
  // Ingreso — ver _fetchNotasCreditoParaFusion. Se agregan al final del batch
  // 'I'; el resto del pipeline (matching de reglas, cfdiToMovimientos) ya
  // maneja tipos mixtos genéricamente.
  const cfdisConNCSinReversionProp = tipoCfdi === 'I'
    ? [...cfdisSinPolizaFinalFiltrado, ...await _fetchNotasCreditoParaFusion(cfdisSinPolizaFinalFiltrado, rfc, uuidsYaUsados, { ejercicio, periodo, fechaInicio, fechaFin, centroCostoId, ccBySerieMap: ccBySerieMapProp })]
    : cfdisSinPolizaFinalFiltrado;

  // Originales cancelados-con-sustitución del MISMO periodo (ver
  // `sustitutosMismoPeriodoProp` arriba) — se agregan al batch para que
  // pasen por el mismo matching de reglas y `cfdiToMovimientos` que
  // cualquier CFDI normal (su asiento "como si estuviera vigente"); el
  // asiento de reversión que lo cancela se agrega después de generar todos
  // los movimientos (ver `sustitutosMismoPeriodoProp` más abajo, tras el
  // loop principal).
  const cfdisOriginalesCanceladosProp = await _originalesSustituidosDelCentro(sustitutosMismoPeriodoProp, { centroCostoId, ccBySerieMap: ccBySerieMapProp });
  const cfdisConNCProp = [...cfdisConNCSinReversionProp, ...cfdisOriginalesCanceladosProp];

  // Póliza de Pagos (Cobranza): ordenar por folio del Pago ascendente — sin
  // esto el orden es el que regresa Mongo (esencialmente arbitrario), lo que
  // resultaba en saltos entre centros de costo sin ningún criterio visible
  // (confirmado con el usuario 2026-08-11). Solo tipo P — Ingreso/Egreso no
  // se tocan.
  if (tipoCfdi === 'P') {
    cfdisConNCProp.sort((a, b) => Number(a.folio) - Number(b.folio));
  }

  // Las NC fusionadas (_fetchNotasCreditoParaFusion) se agregan DESPUÉS del
  // primer `_completarRelacionadosPostMerge` — completar de nuevo (solo agrega
  // lo que aún falte) para que su `context.metodoPagoRelacionado` también se
  // resuelva más abajo.
  await _completarRelacionadosPostMerge(cfdisConNCProp, relMetodoPagoMap, relFacturaMetaMap);

  // Serie propia de esta sucursal — se calcula aquí (antes de lo que la
  // necesita: `_prefetchSaldosFavorGenerados` y, más abajo,
  // `_prefetchAjustesFacturaPropia`) como `centroPropioClave` para consultar
  // por centro+fecha en vez de por serie/folio propio.
  let serieDelCentroProp = centroCostoId
    ? Object.entries(ccBySerieMapProp).find(([, cc]) => String(cc.id) === String(centroCostoId))?.[0]
    : null;

  // Saldos a favor generados por las Devoluciones de este batch — ANTES de
  // construirMovimientosPuente porque `devsOcultos` (ver
  // `_prefetchSaldosFavorGenerados`) debe llegar a esa llamada, para que el
  // lado de "uso" también sepa marcar como oculto el mismo par
  // generación+uso "lavado" el mismo día en el mismo almacén.
  const { mapa: mapaSaldosFavorGeneradosProp, devsOcultos: devsOcultosSFProp, ajustesEfectivoRetiroSF: ajustesEfectivoRetiroSFProp, anticiposConvertidos: anticiposConvertidosProp, anticipoFolioPorUuidDesdeSaldosFavor: anticipoFolioPorUuidDesdeSaldosFavorProp } = await _prefetchSaldosFavorGenerados(cfdisConNCProp, rfc, ccBySerieMapProp, {
    centroPropioClave: serieDelCentroProp,
    fechaDesde: fechaInicio ? _medianocheMx(fechaInicio) : null,
    fechaHasta: fechaFin   ? new Date(_medianocheMx(_diaSiguiente(fechaFin)).getTime() - 1) : null,
  });

  // Adelantado (2026-09-04, antes de `construirMovimientosPuente`): el
  // mecanismo APA de ese bloque necesita `saldoFavorUsadoMapProp` para saber
  // qué facturas ya va a cubrir `cfdiToMovimientos` (split por origen) más
  // abajo en el loop principal, y así NO duplicar la misma línea de SF usado
  // (caso real Ferrocarril 1-sep, factura F0-260800614: el split por origen
  // ya emitía 2 líneas — una por cada devolución de origen — y el bloque APA
  // agregaba una TERCERA línea con el monto total combinado, literal la suma
  // de las otras dos). `_deduplicarSFRedundante` solo detecta duplicados de
  // monto EXACTO, así que nunca cachaba este caso (2 líneas parciales vs. 1
  // línea con el total). Se movió aquí (antes vivía después de
  // `construirMovimientosPuente`) porque no depende de nada que ese bloque
  // calcule — solo de `cfdisConNCProp`/`rules` (ya disponibles arriba) y
  // `serieDelCentroProp`/fechaInicio/fechaFin (ya disponibles arriba).
  const cfdiConRegla = cfdisConNCProp.map(cfdi => ({
    cfdi,
    rule: mappingSvc.findRuleInList(cfdi, rules),
  }));
  if (process.env.DEBUG_OPA_UUID) {
    const _t = process.env.DEBUG_OPA_UUID.toUpperCase();
    const enCfdisConNC = cfdisConNCProp.some(c => (c.uuid || '').toUpperCase() === _t);
    const enCfdiConRegla = cfdiConRegla.some(({ cfdi }) => (cfdi.uuid || '').toUpperCase() === _t);
    console.warn(`[DEBUG_EGR_BATCH] uuid=${_t} enCfdisConNCProp=${enCfdisConNC} enCfdiConRegla=${enCfdiConRegla}`);
  }

  // CFDIs que RECIBEN un Anticipo (Reg 22/22A — cuentaAbono=2103010001,
  // claveProdServ 84111506) ya clasificados en este lote — ver
  // `_esConversionAAnticipoPorMonto` (respaldo del guard SF↔Anticipo cuando
  // `/cuentas-pendientes` ya no trae la `anotacion`). OJO: `rule.cuentaIvaAnticipo`
  // NO sirve aquí — esa propiedad solo la usan las reglas que CANCELAN un
  // anticipo (Reg 22C/23), no la que lo recibe.
  const anticiposClasificadosProp = cfdiConRegla
    .filter(({ rule, cfdi: c }) => c.tipoDeComprobante === 'I' && rule?.cuentaAbono === CODIGO_CUENTA_ANTICIPOS_CLIENTES)
    .map(({ cfdi: c }) => ({ total: c.total, fecha: c.fecha, receptor: c.receptor }));

  // Solo para que `_prefetchAjustesFacturaPropia` también resuelva el cobro
  // real de las canceladas-sin-compensar (ver bloque más abajo que las
  // convierte en línea de Efectivo/Bancos) — la regla-placeholder NUNCA se
  // usa para generar movimientos vía `cfdiToMovimientos` (esas facturas no
  // entran a `cfdiConRegla`, solo a esta copia extendida).
  const cfdiConReglaParaDesglose = cfdisCanceladasSinCompensarProp.length
    ? [...cfdiConRegla, ...cfdisCanceladasSinCompensarProp.map(cfdi => ({ cfdi, rule: { cuentaCargo: CODIGO_CUENTA_CAJA } }))]
    : cfdiConRegla;

  const codigosNecesarios = [...new Set(
    cfdiConRegla
      .filter(({ rule }) => rule)
      .flatMap(({ rule: r }) => [
        r.cuentaCargo, r.cuentaAbono, r.cuentaIva,
        r.cuentaIvaPPD, r.cuentaIvaRetenido, r.cuentaIsrRetenido,
        r.cuentaAbono2, r.cuentaDescuento, r.cuentaDescuento0,
        r.cuentaIvaAnticipo, r.cuentaDeltaAnticipo, r.cuentaCargo2,
        r.cuentaCargoMixto0, r.cuentaIvaAbono,
      ].filter(Boolean))
      // Caja/Bancos/Saldo a Favor/Club Tuberos SIEMPRE, aunque ninguna regla
      // de este batch las use — el split por forma de pago real (ver
      // `_prefetchDesglosePagoReal`) puede necesitar CUALQUIERA de estas
      // cuatro sin importar qué cuenta seleccionó la regla original (ej.
      // matcheó Efectivo/Caja, pero el desglose real trae una porción de
      // Tarjeta, o de Saldo a Favor/Puntos) — sin esto, `cuentaMap[...]`
      // saldría undefined y esa porción del split se saltaría en silencio.
      .concat([CODIGO_CUENTA_CAJA, CODIGO_CUENTA_BANCOS, CODIGO_CUENTA_SALDO_FAVOR, CODIGO_CUENTA_CLUB_TUBEROS, CODIGO_CUENTA_IVA_SALDO_FAVOR, CODIGO_CUENTA_ANTICIPOS_CLIENTES, CODIGO_CUENTA_IVA_ANTICIPO, CODIGO_CUENTA_PUENTE_SUCURSALES,
        // Clientes 16%/0%: abono de NC que ajusta una venta a crédito (ver `esNcVentaCredito` en cfdiToMovimientos).
        '1103010001', '1103010002']),
  )];

  const cuentasRows = codigosNecesarios.length
    ? await AccountPlan.findAll({
        where:      { codigo: { [Op.in]: codigosNecesarios } },
        attributes: ['id', 'codigo'],
        raw:        true,
      })
    : [];
  const cuentaMap = Object.fromEntries(cuentasRows.map(c => [c.codigo, c.id]));

  // Desglose real de forma de pago (ver `_prefetchDesglosePagoReal`) — antes
  // de precalcular el `context` por CFDI, para que esté disponible ahí.
  // `centroPropioClave`/fechaDesde/fechaHasta (2026-08-14): consulta por
  // centro+rango de fechas en vez de por serie/folio propio — ver docstring
  // en `_prefetchAjustesFacturaPropia`.
  const { desglosePagoReal: desglosePagoRealMapProp, puntosUsado: puntosUsadoMapProp, saldoFavorUsado: saldoFavorUsadoMapProp, anticipoUsado: anticipoUsadoMapProp = new Map(), anticipoApaUsado: anticipoApaUsadoMapProp = new Map(), cobrosCobradoraDirecta: cobrosCobradoraDirectaProp = [], usoCaminoPorCentro: usoCaminoPorCentroProp = false, atribuidoOtraFacturaMap: atribuidoOtraFacturaMapProp = new Map(), movimientosPpdPorFacturar: movimientosPpdPorFacturarProp = [], saldoFavorUsadoSinFactura: saldoFavorUsadoSinFacturaProp = [], puntosUsadoSinFactura: puntosUsadoSinFacturaProp = 0 } = await _prefetchAjustesFacturaPropia(cfdiConReglaParaDesglose, rfc, {
    centroPropioClave: serieDelCentroProp,
    fechaDesde: fechaInicio ? _medianocheMx(fechaInicio) : null,
    fechaHasta: fechaFin   ? new Date(_medianocheMx(_diaSiguiente(fechaFin)).getTime() - 1) : null,
  });
  // Ver comentario en el parámetro `ventasSFCubiertasPorSplit` de
  // `construirMovimientosPuente` (cobros-sucursal-puente.service.js) — set de
  // ventas GENERADORAS (`d.ventaSerie|d.ventaFolio`, no la factura
  // consumidora) que el split por origen de `cfdiToMovimientos` ya va a
  // cubrir, para que el bloque APA de ese archivo no las duplique.
  const ventasSFCubiertasPorSplitProp = new Set();
  for (const sfUsado of saldoFavorUsadoMapProp.values()) {
    for (const d of (sfUsado.detalle ?? [])) {
      const key = (d.ventaSerie && d.ventaFolio) ? `${d.ventaSerie}|${d.ventaFolio}`
        : (d.serieOrigen && d.folioOrigen) ? `${d.serieOrigen}|${d.folioOrigen}` : null;
      if (key) ventasSFCubiertasPorSplitProp.add(key);
    }
  }

  // Cobros de sucursales (Caja/Bancos por identificar, ver
  // cobros-sucursal-puente.service.js) — solo aplica a pólizas de Ingreso.
  // Se calcula ANTES del loop de reglas (más abajo) porque
  // `facturasVendedorCubiertas` se usa ahí para omitir el Cargo normal de las
  // facturas cuyo Cargo ya cubre este flujo — si no se omite, la póliza queda
  // con doble Cargo (uno normal + uno de sucursal) contra un solo Abono.
  // Usa cfdisSinPolizaFinal (SIN filtrar por centro) para poder detectar el
  // cobro cruzado en cualquier dirección; el propio construirMovimientosPuente
  // filtra las líneas según centroCostoId.
  //
  // Al generar POR DÍA (fechaInicio/fechaFin), el universo de CFDIs para
  // resolver documentos relacionados se amplía a TODO el periodo (ver
  // `_fetchCfdisParaPuenteAmplio`) — el cobro se filtra por su fecha REAL
  // (fechaDesde/fechaHasta, dentro de construirMovimientosPuente), no por la
  // fecha del CFDI que lo referencia.
  let movsPuente = [];
  let facturasVendedorCubiertas = new Map(); // uuid → monto ya cubierto (ver docstring en cobros-sucursal-puente.service.js)
  let facturasPPDCubiertas = new Map();
  let pendientesPorFacturarProp = [];
  // "DEPOSITO EN EFECTIVO" sin conciliar (ver `_esDepositoEfectivo`,
  // cfdi-mapping.service.js) — informativo, nunca se contabiliza en la
  // póliza (confirmado con el usuario 2026-09-10).
  const depositosEfectivoProp = [];
  let cuentaSaldoFavorIdProp = null;
  let cuentaIvaSaldoFavorIdProp = null;
  if (tipoCfdi === 'I' && centroCostoId) {
    const { cuentaPuenteId, cuentaCajaId, cuentaBancosId, cuentaSaldoFavorId, cuentaIvaSaldoFavorId, cuentaClubTuberosId } = await _resolverCuentasPuenteSucursales();
    cuentaSaldoFavorIdProp = cuentaSaldoFavorId;
    cuentaIvaSaldoFavorIdProp = cuentaIvaSaldoFavorId;
    if (cuentaCajaId && cuentaBancosId) {
      // Acotado a la serie propia para ESTA consulta — el lado cobrador ya no
      // depende SOLO de ampliar esta consulta (ver `_fetchCfdisParaPuenteAmplio`
      // y la cola `CobroSucursalPendiente`): cuando se genera por día, además
      // se consulta directo por centro+fecha vía `centroPropioClave` (ver
      // comentario en `construirMovimientosPuente`).
      const serieDelCentro = serieDelCentroProp;
      const cfdisParaPuente = (fechaInicio && fechaFin)
        ? await _fetchCfdisParaPuenteAmplio({ rfc, ejercicio, periodo, tipoCfdi, serie: serieDelCentro })
        : cfdisSinPolizaFinal;
      const resultadoPuente = await construirMovimientosPuente({
        cfdis: cfdisParaPuente,
        centroCostoId,
        ccBySerieMap: ccBySerieMapProp,
        cuentaCajaId,
        cuentaBancosId,
        cuentaPuenteId,
        cuentaSaldoFavorId,
        cuentaIvaSaldoFavorId,
        cuentaClubTuberosId,
        rfc,
        fechaDesde: fechaInicio ? _medianocheMx(fechaInicio) : null,
        fechaHasta: fechaFin ? new Date(_medianocheMx(_diaSiguiente(fechaFin)).getTime() - 1) : null,
        devsOcultosSF: devsOcultosSFProp,
        centroPropioClave: serieDelCentro,
        // Ver comentario arriba (adelantado 2026-09-04) — evita que el
        // mecanismo APA duplique el SF que `cfdiToMovimientos` ya va a
        // desglosar por origen para esta misma venta generadora.
        ventasSFCubiertasPorSplit: ventasSFCubiertasPorSplitProp,
      });
      movsPuente = resultadoPuente.movimientos;
      facturasVendedorCubiertas = resultadoPuente.facturasVendedorCubiertas;
      facturasPPDCubiertas = resultadoPuente.facturasPPDCubiertas;
      pendientesPorFacturarProp = resultadoPuente.pendientesPorFacturar ?? [];
      // Ver comentario en `_uuidsConCargoCubiertoEnBD` — complementa lo
      // detectado hoy con lo ya cubierto en días previos.
      // Si el puente ya trae `{ monto, detalle }` para esta factura, NO se le
      // suma el número de BD: `objeto + número` lo convertía en texto
      // ("[object Object]0"), se perdía `detalle` y la reducción por ticket no
      // se aplicaba — Cargo doble cuando la sucursal cobradora se guardaba
      // ANTES que la vendedora (caso real Global I0-260900317, Promotoría
      // 24-sep, póliza 140: cobrada toda en CEDIS, póliza 134). 2026-09-25.
      for (const [u, monto] of await _uuidsConCargoCubiertoEnBD({ rfc })) {
        const prevCubierto = facturasVendedorCubiertas.get(u);
        if (prevCubierto && typeof prevCubierto === 'object') continue;
        facturasVendedorCubiertas.set(u, (prevCubierto ?? 0) + monto);
      }
    }
  }

  // cfdiConRegla / cuentaMap / saldoFavorUsadoMapProp se calculan ANTES de
  // `construirMovimientosPuente` (más arriba, ver ese bloque) — necesarios
  // ahí para que el mecanismo APA sepa qué facturas ya cubre el split por
  // origen de `cfdiToMovimientos`, y evite duplicar (ver comentario en
  // `_deduplicarSFRedundante` y el fix del 2026-09-04).
  // Documentos liquidados por cada Pago (asiento completo por factura,
  // incluyendo su propio saldo a favor si aplica) — ver `_prefetchDoctosPago`.
  const { doctosPorUuid: doctosPagoMapProp } = await _prefetchDoctosPago(cfdiConRegla, rfc);
  // Acumulador de Puntos usados en TODO el batch, por sucursal — Puntos va
  // consolidado en una sola línea genérica al final (a diferencia de Saldo a
  // Favor, que sí es individual), ver push al final de este flujo.
  const puntosAcumuladosProp = new Map(); // centroCostoId → { monto, centroCosto }

  // 6. Pre-fetch CFDIs relacionados (5° movimiento anticipo) y saldo a favor
  const relUuidsProp = [...new Set(
    cfdiConRegla
      .filter(({ rule, cfdi }) => rule?.cuentaDeltaAnticipo && cfdi.cfdiRelacionados?.length)
      .flatMap(({ cfdi }) => cfdi.cfdiRelacionados.map(r => r.uuid).filter(Boolean)),
  )];
  const relCfdiMapProp = relUuidsProp.length
    ? Object.fromEntries(
        (await CFDI.find({ uuid: { $in: relUuidsProp } }).select('uuid total impuestos.totalImpuestosTrasladados').lean())
          .map(c => [c.uuid, c]),
      )
    : {};

  // Aplicación de anticipo SIN Nota de Crédito SAT — ver comentario en
  // `CODIGO_CUENTA_ANTICIPOS_CLIENTES`. Solo se resuelve el folio del anticipo
  // para las facturas que califican (regla sin `cuentaIvaAnticipo`, para no
  // pisar el mecanismo ya existente cuando la regla SÍ es de anticipo).
  const _rel07UuidsSinReglaProp = [...new Set(
    cfdiConRegla
      .filter(({ rule, cfdi }) => cfdi.tipoDeComprobante === 'I' && !rule?.cuentaIvaAnticipo
        && cfdi.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
      .flatMap(({ cfdi }) => cfdi.cfdiRelacionados
        .filter(r => r.tipoRelacion === '07')
        .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))),
  )];
  const anticipoCfdisProp = _rel07UuidsSinReglaProp.length
    ? await CFDI.find({ uuid: { $in: _rel07UuidsSinReglaProp } }).select('uuid serie folio total fecha').lean()
    : [];
  // Egresos SAT que ya formalizan la aplicación de cada venta candidata a
  // OPA — ver `_fetchEgresosAplicacionAnticipoPorVenta`.
  const ventaUuidsConAnticipoProp = cfdiConRegla
    .filter(({ rule, cfdi }) => cfdi.tipoDeComprobante === 'I' && !rule?.cuentaIvaAnticipo
      && cfdi.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
    .map(({ cfdi }) => cfdi.uuid)
    .filter(Boolean);
  const egresosAnticipoPorVentaProp = await _fetchEgresosAplicacionAnticipoPorVenta(ventaUuidsConAnticipoProp, rfc);
  // Cuentas Pendientes (CxC/Bancos) — ver `_prefetchCuentasPendientesAnticipo`:
  // fuente más confiable que `_resolverReferenciaOpaPorMonto` (referencia) y
  // que `context.montoAnticipoUsado` (monto) para Anticipo. Rango de fechas
  // cubre tanto los CFDIs de anticipo como las ventas que los consumen.
  const {
    montoAnticipoPorFactura: montoAnticipoPorFacturaProp,
    referenciaOpaPorFactura: referenciaOpaPorFacturaProp,
    origenesConvertidosAAnticipo: origenesConvertidosAAnticipoProp,
  } = await _prefetchCuentasPendientesAnticipo([
      // BUG CORREGIDO 2026-09-07: el arreglo de fechas ANTES solo traía fechas
      // del mecanismo "Anticipo sin regla" (rel07) — nunca la fecha de la
      // propia Cancelación/Devolución (CFDI tipo E que dispara
      // `_inyectarSaldoFavorGenerado`, el que en realidad necesita el guard
      // `origenesConvertidosAAnticipo`). Si ese mecanismo no aparecía en el
      // lote, el arreglo llegaba VACÍO y `_prefetchCuentasPendientesAnticipo`
      // regresaba de inmediato con los 3 mapas vacíos (ver su código) — el
      // guard de 6eda690 quedaba siempre desactivado sin ningún error visible
      // (caso real Reforma, JOSE IRAN SUAREZ LINARES, DEV-057088). Se agrega
      // fechaInicio/fechaFin (todo el periodo que se está generando) para que
      // la ventana SIEMPRE cubra las Cancelaciones/Devoluciones del lote,
      // igual que ya hace `_prefetchSaldosFavorGenerados` arriba.
      fechaInicio, fechaFin,
      ...anticipoCfdisProp.map(c => c.fecha),
      ...cfdiConRegla
        .filter(({ rule, cfdi }) => cfdi.tipoDeComprobante === 'I' && !rule?.cuentaIvaAnticipo
          && cfdi.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
        .map(({ cfdi }) => cfdi.fecha),
    ]);
  const anticipoFolioPorUuidProp = {
    ...Object.fromEntries(
      anticipoCfdisProp.map(c => [c.uuid.toUpperCase(), `OPA-${c.folio || c.serie || c.uuid}`]),
    ),
    ...(await _resolverReferenciaOpaPorMonto(anticipoCfdisProp)),
    // Cuentas Pendientes gana sobre ambos anteriores cuando trae el dato —
    // folio real de Kore, sin depender de que Bancos ya haya conciliado el
    // depósito (ver docstring de `_prefetchCuentasPendientesAnticipo`).
    ...Object.fromEntries(
      anticipoCfdisProp
        .map(c => [c.uuid.toUpperCase(), referenciaOpaPorFacturaProp.get(`${c.serie}|${c.folio}`)])
        .filter(([, ref]) => ref),
    ),
    // Prioridad alta: /saldos-favor no purga la conversión SF→Anticipo (ver
    // docstring de `_resolverReferenciaOpaDesdeSaldosFavor`) — cubre el caso
    // donde Cuentas Pendientes ya perdió el registro.
    ..._resolverReferenciaOpaDesdeSaldosFavor(anticipoCfdisProp, anticiposConvertidosProp),
    // Máxima prioridad: match DIRECTO por UUID (`cuenta.anticipos[]` de
    // /saldos-favor, confirmado 2026-09-08) — no depende de que el CFDI del
    // Anticipo haya sincronizado en Mongo (caso real RAYMUNDO CUELLAR
    // MENDOZA, anticipo `176AFBF3-...` nunca sincronizado, ver docstring de
    // `anticipoFolioPorUuidDesdeSaldosFavor` en `_prefetchSaldosFavorGenerados`).
    ...anticipoFolioPorUuidDesdeSaldosFavorProp,
  };

  let saldoRestanteProp = 0;
  if (cfdiConRegla.some(({ rule }) => rule?.esAplicacionSaldo)) {
    const rows = await sequelize.query(
      `SELECT COALESCE(SUM(pm.debe) - SUM(pm.haber), 0) AS saldo
       FROM poliza_movimientos pm
       JOIN polizas p ON pm.poliza_id = p.id
       JOIN account_plans ap ON pm.cuenta_id = ap.id
       WHERE p.rfc = :rfc AND ap.codigo = '2103090001' AND p.estado != 'cancelada'`,
      { replacements: { rfc }, type: QueryTypes.SELECT },
    );
    saldoRestanteProp = Number(rows[0]?.saldo || 0);
  }

  // 6. Generar movimientos usando cuentaMap pre-cargado
  // (ccBySerieMapProp ya se resolvió arriba, antes del filtro por sucursal)

  // ── Fix doble-contabilización anticipo PUE (venta ya saldada 100% con
  // Anticipo, luego cancelada por completo vía Egreso "Reg TO-EGR"/"Reg 23") ──
  // BUG CORREGIDO 2026-09-07 (2do ajuste, caso real CONSTRUCASA, venta
  // C0-260900035/Egreso C0-260900036, ambos $3,827.37): el primer intento
  // aquí comparaba `rule.cuentaCargo === '2103010001'` para detectar el
  // "modelo 2 asientos" — pero Reg 22C SIEMPRE usa cuentaCargo=1103010001
  // (Clientes), ese chequeo nunca disparaba (dead code, confirmado con
  // trazas en vivo). La señal real es el mecanismo "cierre OPA" (más abajo,
  // `reglaNombre: 'OPA'`), que SUSTITUYE el Cargo-Clientes original de la
  // venta por Cargo Anticipos+IVA-anticipo cuando `/desgloses-cobro`
  // confirma que esa venta se saldó con Anticipo (`anticipoUsadoMapProp`,
  // ya prefetched arriba). Cuando eso pasa, la venta NUNCA tuvo saldo en
  // Clientes que cancelar — un Egreso con las cuentas normales de TO-EGR
  // (Cargo Anticipos otra vez / Abono Clientes) duplicaría el Cargo a
  // Anticipos Y dejaría un Abono a Clientes sin contraparte (confirmado
  // con datos reales de Postgres: Anticipos debitada 2 veces por el mismo
  // monto, Clientes con abono huérfano). Confirmado con el usuario: en ese
  // caso el Egreso debe REVERTIR la venta (Cargo Devoluciones s/Ventas+IVA)
  // reinstalando el MISMO pasivo que "cierre OPA" ya había cancelado
  // (Abono Anticipos+IVA-anticipo) — nunca tocar Clientes. Aplicado más
  // abajo, justo después de `cfdiToMovimientos`, sobre las líneas de la NC.
  const ventasConAnticipoRedirigido = new Set();
  for (const { cfdi: c } of cfdiConRegla) {
    if (c.tipoDeComprobante !== 'I' || !c.serie || !c.folio || !c.uuid) continue;
    // `anticipoApaUsadoMapProp`: anticipo dentro de un cobro APA (ver `anticipoApaUsado`).
    if (Number(anticipoUsadoMapProp.get(`${c.serie}|${c.folio}`)) > 0
        || Number(anticipoApaUsadoMapProp.get(`${c.serie}|${c.folio}`)) > 0) {
      ventasConAnticipoRedirigido.add(c.uuid.toUpperCase());
    }
  }
  // Ventas con 2+ anticipos combinados en un solo cierre OPA (ver
  // `anticiposResueltosProp` más abajo) que ADEMÁS van a ser revertidas por un
  // Egreso real en este mismo batch (`ventasConAnticipoRedirigido`) —
  // confirmado con el usuario 2026-09-14/15, caso real Ferrocarril
  // F0-260900139 (OPA-00908/00909): en vez de las 8 líneas normales (4 del
  // cierre OPA por anticipo + 4 de OPA-REVERSION), este caso combinado se
  // muestra en solo 4: TODOS los anticipos MENOS EL ÚLTIMO se cargan a
  // Devoluciones+IVA normal (su monto propio completo, sumado si son 2+), y
  // SOLO el ÚLTIMO se carga a Anticipos+IVA-anticipo (su monto propio
  // completo) — regla confirmada explícitamente por el usuario, acepta que
  // pueda quedar una diferencia de centavos contra el total real consumido/
  // revertido (no se fuerza a cuadrar exacto).
  // Mapa (no Set): uuid de la Factura → montos de la porción "previos" que el
  // EGRESO (procesado más abajo, en este mismo batch) debe generar en SU
  // PROPIO cfdiUuid con reglaNombre='OPA-REVERSION' — necesario para que
  // `ordenarCargoAntesDeAbono`/`bloquesAjustesContado` (poliza.service.js)
  // sigan intercalando "Ingreso → Egreso → cierre OPA" igual que el caso de
  // 1 solo anticipo (esa lógica exige 2 grupos, uno 'OPA' y otro
  // 'OPA-REVERSION', en cfdis distintos — bug real 2026-09-15, ver comentario
  // completo más abajo donde se llena este mapa).
  const ventasConComboEspecialAnticipoProp = new Map();

  // Fix 5 (sin cambios): verificar también en BD — la NC y la factura final
  // pueden venir en batches distintos. Si el UUID relacionado tipo 07 de
  // alguna NC ya tiene movimiento en una regla con cuentaIvaAnticipo en una
  // póliza no cancelada, la NC está cubierta aunque no esté en el batch
  // actual — se sigue OMITIENDO por completo (criterio amount-blind
  // anterior, sin el ajuste de redirección de cuentas de arriba, hasta
  // confirmar un caso real cross-batch que lo amerite).
  const anticosCubiertosPorReg22C = new Map();
  const opaPreviaProp = new Map();
  const ncsAnticipoYaAplicadasProp = [];
  {
    const uuids07 = new Set(
      cfdiConRegla
        .filter(({ cfdi: c }) =>
          c.tipoDeComprobante === 'E' &&
          c.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
        .flatMap(({ cfdi: c }) =>
          (c.cfdiRelacionados || [])
            .filter(r => r.tipoRelacion === '07')
            .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))
            .map(u => u.toUpperCase()),
        ),
    );
    if (uuids07.size > 0) {
      const reglasAnticipo = await CfdiMappingRule.findAll({
        where: { cuentaIvaAnticipo: { [Op.ne]: null } },
        attributes: ['id'], raw: true,
      });
      const idsAnticipo = reglasAnticipo.map(r => r.id);
      if (idsAnticipo.length > 0) {
        const yaEnBD = await PolizaMovimiento.findAll({
          where: { cfdiUuid: { [Op.in]: [...uuids07] }, reglaId: { [Op.in]: idsAnticipo } },
          attributes: ['cfdiUuid'],
          include: [{ model: Poliza, as: 'poliza', attributes: [], where: { rfc, estado: { [Op.ne]: 'cancelada' } }, required: true }],
        });
        for (const m of yaEnBD) anticosCubiertosPorReg22C.set(m.cfdiUuid.toUpperCase(), Infinity);
      }
      // Factura con cierre OPA en la póliza de un día anterior (2026-11-25).
      for (const [u, previa] of await _facturasConOpaEnPolizaAnterior({ rfc, uuids: uuids07, fechaInicio })) {
        anticosCubiertosPorReg22C.set(u, Infinity);
        opaPreviaProp.set(u, previa);
      }
    }
  }

  const movimientosResult = [];
  // Ver `_quitarEgresosAplicadosEnCierre`.
  const egresosAplicadosEnCierreProp = new Set();
  let sinRegla = 0;

  // Anticipos cuya OPA salió de un depósito de cobranza — ver `_desviarAnticipoACobranza`.
  const anticiposACobranzaProp = [];
  const cacheOpaCobranzaProp = new Map();
  for (const { cfdi, rule } of cfdiConRegla) {
    // uuid07: venta referenciada por esta NC tipo E vía tipoRelacion=07 (si
    // aplica) — se usa tanto para el skip "Fix 5" (cross-batch, abajo) como
    // para la redirección de cuentas cuando esa venta ya se saldó 100% con
    // Anticipo (`ventasConAnticipoRedirigido`, ver comentario arriba).
    let uuid07;
    if (cfdi.tipoDeComprobante === 'E' &&
        cfdi.cfdiRelacionados?.some(r => r.tipoRelacion === '07')) {
      const _rel07 = (cfdi.cfdiRelacionados || []).find(r => r.tipoRelacion === '07');
      uuid07 = (_rel07?.uuids?.[0] ?? _rel07?.uuid ?? '').toUpperCase() || undefined;
      // Fix 5 (cross-batch): omitir por completo si el anticipo ya se
      // procesó en una póliza previa no cancelada (ver comentario arriba).
      if (uuid07 && anticosCubiertosPorReg22C.get(uuid07) === Infinity) {
        ncsAnticipoYaAplicadasProp.push(_ncAnticipoYaAplicada(cfdi, uuid07, opaPreviaProp.get(uuid07)));
        continue;
      }
    }
    const context = {};
    if (rule?.cuentaDeltaAnticipo && cfdi.cfdiRelacionados?.length) {
      const uuidsProp = cfdi.cfdiRelacionados.map(r => r.uuid).filter(Boolean);
      const foundProp  = uuidsProp.some(u => relCfdiMapProp[u]);
      if (foundProp) {
        context.totalRelacionado = uuidsProp
          .reduce((s, u) => s + Number(relCfdiMapProp[u]?.total || 0), 0);
        context.ivaRelacionado = uuidsProp
          .reduce((s, u) => s + Number(relCfdiMapProp[u]?.impuestos?.totalImpuestosTrasladados || 0), 0);
      }
      // Si no se encontró el CFDI relacionado en MongoDB, omitir delta (sin context.totalRelacionado)
    }
    if (rule?.esAplicacionSaldo && saldoRestanteProp > 0) {
      context.saldoDisponible = saldoRestanteProp;
    }
    // Las NC (tipo E) deben tratarse como la VENTA ORIGINAL que ajustan, no
    // según su propio metodoPago declarado (puede no coincidir — confirmado
    // con el usuario: una NC "Efectivo/PUE" puede estar ajustando una
    // factura PPD nunca cobrada). Con esto el motor usa cuentaIvaPPD en vez
    // de cuentaIva cuando la factura relacionada era a crédito.
    if (cfdi.tipoDeComprobante === 'E') {
      const metodoPagoRel = _uuidsRelacionados(cfdi).map(u => relMetodoPagoMap[u]).find(Boolean);
      if (metodoPagoRel) context.metodoPagoRelacionado = metodoPagoRel;
    }
    if (cfdi.tipoDeComprobante === 'I' && cfdi.serie && cfdi.folio) {
      const desgloseReal = desglosePagoRealMapProp.get(`${cfdi.serie}|${cfdi.folio}`);
      // En camino por centro tenemos imagen completa del periodo: si no hay
      // cobro para esta factura en esta sucursal, desglosePagoReal = [] para
      // que cfdiToMovimientos detecte n=0 y marque el Cargo como 'Cobro Sucursal'
      // (registro aparte, no entra al consolidado de Efectivo/Tarjeta).
      if (desgloseReal || usoCaminoPorCentroProp) context.desglosePagoReal = desgloseReal ?? [];
      const atribuidoOtra = atribuidoOtraFacturaMapProp.get(`${cfdi.serie}|${cfdi.folio}`);
      if (atribuidoOtra) context.atribuidoOtraFactura = atribuidoOtra;
      const sfUsado = saldoFavorUsadoMapProp.get(`${cfdi.serie}|${cfdi.folio}`);
      if (sfUsado) {
        // Split por origen (no todo-o-nada): una Factura Global puede combinar
        // SF de VARIAS Devoluciones — algunas "lavadas" el mismo día/almacén
        // (ocultables) y otras de un periodo anterior (NO ocultables). El
        // `.every()` anterior exigía que TODAS calificaran para ocultar
        // cualquier cosa, así que un solo origen no-ocultable escondía la
        // ocultación de TODO el monto combinado (caso real confirmado
        // 2026-08-17: Atzompa E0-260800025, DEV-056098 mismo día/almacén +
        // DEV-055729 de julio — el monto completo se quedaba visible en vez
        // de ocultar solo la porción de DEV-056098).
        const detalle = sfUsado.detalle ?? [];
        // `detalleVisible`: cada origen NO ocultable (periodo anterior) por
        // separado, con su propia referencia (serieOrigen-folioOrigen) — antes
        // se combinaban en un solo monto bajo el concepto del CFDI actual,
        // perdiendo de qué devolución/cancelación viene cada porción
        // (confirmado con el usuario 2026-08-18, caso real Global 89CF6A7F:
        // DEV-055991 de julio + CAC-075406 de junio, combinados como un solo
        // "$523.91 SF" sin poder rastrear el origen de cada uno).
        const detalleVisible = detalle.filter(d => !devsOcultosSFProp.has(`${d.serieOrigen}|${d.folioOrigen}`));
        // Oculto también POR ORIGEN (2026-09-24): antes se sumaba todo en una
        // sola línea con el concepto del CFDI consumidor.
        const detalleOculto = detalle.filter(d => devsOcultosSFProp.has(`${d.serieOrigen}|${d.folioOrigen}`));
        for (const d of [...detalleVisible, ...detalleOculto]) {
          d.nombreClienteOrigen = await _nombreClienteVentaOrigen(rfc, d.ventaSerie, d.ventaFolio);
        }
        const montoOculto = Math.round(detalleOculto
          .reduce((s, d) => s + (Number(d.monto) || 0), 0) * 100) / 100;
        context.saldoFavorUsadoPropio = {
          ...sfUsado,
          montoOculto,
          montoVisible: Math.round((sfUsado.monto - montoOculto) * 100) / 100,
          detalleVisible,
          detalleOculto,
        };
      }
      const puntosUsadoCfdi = puntosUsadoMapProp.get(`${cfdi.serie}|${cfdi.folio}`);
      if (puntosUsadoCfdi > 0) context.montoPuntosUsado = puntosUsadoCfdi;
      const anticipoUsadoCfdi = anticipoUsadoMapProp.get(`${cfdi.serie}|${cfdi.folio}`);
      if (anticipoUsadoCfdi > 0) context.montoAnticipoUsado = anticipoUsadoCfdi;
    }
    if (cfdi.tipoDeComprobante === 'P') {
      const doctosPago = doctosPagoMapProp.get(cfdi.uuid);
      if (doctosPago) context.doctosPago = doctosPago;
    }

    const movs = await mappingSvc.cfdiToMovimientos(cfdi, rule, cuentaMap, context);
    _conceptoOpaRecepcionAnticipo(cfdi, movs, referenciaOpaPorFacturaProp);
    const desviadoProp = await _desviarAnticipoACobranza(cfdi, movs, cuentaMap, referenciaOpaPorFacturaProp, cacheOpaCobranzaProp);
    if (desviadoProp) anticiposACobranzaProp.push(desviadoProp);
    if (context.depositosEfectivoDetectados?.length) depositosEfectivoProp.push(...context.depositosEfectivoDetectados);
    const comboEspecialProp = uuid07 ? ventasConComboEspecialAnticipoProp.get(uuid07) : null;
    if (comboEspecialProp) {
      // El combo especial de 2+ anticipos (ver `ventasConComboEspecialAnticipoProp`)
      // ya generó la porción "último anticipo" (Anticipos+IVA-anticipo) al
      // procesar la Factura Final — las líneas propias de ESTE Egreso (Cargo
      // Anticipos otra vez/Abono Clientes de la regla TO-EGR) se DESCARTAN
      // por completo y se reemplazan por la porción "previos" (Devoluciones+
      // IVA-normal), tagueada 'OPA-REVERSION' en el cfdiUuid de este Egreso
      // — mismo patrón de 2 grupos que el caso normal de 1 anticipo, para que
      // el orden de despliegue (poliza.service.js) siga funcionando igual.
      movs.length = 0;
      const baseComboEgresoProp = {
        cfdiUuid: cfdi.uuid, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'OPA-REVERSION',
        concepto: comboEspecialProp.refCombo, serie: comboEspecialProp.serieCombo,
        centroCosto: rule?.centroCosto ?? '',
      };
      if (comboEspecialProp.subtotalPrevios > 0) {
        movs.push({ ...baseComboEgresoProp, cuentaId: cuentaMap[CODIGO_CUENTA_DEVOLUCIONES] ?? null, debe: comboEspecialProp.subtotalPrevios, haber: 0 });
      }
      if (comboEspecialProp.ivaPrevios > 0) {
        movs.push({ ...baseComboEgresoProp, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_TRASLADADO] ?? null, debe: comboEspecialProp.ivaPrevios, haber: 0 });
      }
    } else if (uuid07 && ventasConAnticipoRedirigido.has(uuid07)) {
      _redirigirEgresoAnticipoSaldado(movs, rule, cuentaMap);
      if (process.env.DEBUG_OPA_UUID && (cfdi.uuid || '').toUpperCase() === process.env.DEBUG_OPA_UUID.toUpperCase()) {
        console.warn(`[DEBUG_EGR_REDIRECT] cfdi=${cfdi.serie}-${cfdi.folio} uuid07=${uuid07} movs=${JSON.stringify(movs)}`);
      }
    }

    if (rule?.esAplicacionSaldo) {
      const usado = movs.find(m => m._saldoUsado != null)?._saldoUsado ?? 0;
      saldoRestanteProp = Math.max(0, saldoRestanteProp - usado);
    }

    const ccProp = cfdi.serie ? (ccBySerieMapProp[cfdi.serie] ?? null) : null;

    // Aplicación de anticipo SIN Nota de Crédito SAT — ver comentario en
    // `CODIGO_CUENTA_ANTICIPOS_CLIENTES`. Si esta factura califica, se agrega
    // MÁS ABAJO un cierre adicional (Cargo Ingresos+IVA revirtiendo la venta +
    // Abono Anticipos/IVA-anticipo liberando el pasivo), referenciando el
    // folio del anticipo con el marcador "OPA" — el Cargo principal a
    // Clientes y el Abono normal de Ingresos/IVA de la regla NO se tocan
    // (confirmado con el usuario 2026-08-25, caso real MONSAN
    // B0-260801098/EDDCAB96: antes se sustituía el Cargo Clientes, ahora se
    // deja intacto y el cierre se agrega aparte).
    // Puede haber VARIAS relaciones tipoRelacion='07' (caso real 2026-08-25,
    // MONSAN B0-260801098/EDDCAB96: 2 anticipos, OPA-00763 y OPA-00665) — se
    // concatenan TODAS las que logren resolver folio (formato
    // "OPA-00763-00665"), no solo la primera. Mejora pendiente (pedida por el
    // usuario): cuando alguna de las relacionadas no tiene su CFDI
    // sincronizado en Mongo (como pasa aquí con OPA-00665) no se puede
    // resolver su folio ni prorratear el monto entre ambos anticipos — por
    // ahora solo se refleja el/los que sí resuelven.
    let anticipoFolioRefProp = null;
    // Declarado fuera del `if` (bug real 2026-09-15, ReferenceError en
    // producción): se usa más abajo, fuera de este bloque, al armar el
    // desglose por anticipo del cierre OPA.
    const anticiposResueltosProp = [];
    const _califica07Prop = cfdi.tipoDeComprobante === 'I' && !rule?.cuentaIvaAnticipo;
    if (_califica07Prop) {
      // Solo los folios que SÍ resuelven se concatenan ("OPA-00763-00665");
      // si además hay alguna relación sin resolver (CFDI relacionado sin
      // sincronizar en Mongo), se agrega UN solo "-" al final ("OPA-00763-"),
      // sin importar en qué posición del arreglo venga la que no resolvió —
      // así nunca queda un guion doble en medio (bug real 2026-08-25: el no
      // resuelto venía primero y el join daba "OPA--00763").
      //
      // IMPORTANTE (2026-08-31, caso real MONSAN B0-260801098): SAT suele
      // agrupar VARIOS anticipos distintos en una sola relación con varios
      // `uuids` (en vez de una relación por anticipo, como sí hace el ERP) —
      // el loop interno ANTES hacía `break` en cuanto CUALQUIER uuid resolvía
      // algo (aunque fuera el folio crudo de fallback), así que con 2 uuids
      // en el mismo array, el SEGUNDO (con folio real "OPA-00763" resuelto
      // por monto) nunca se intentaba — se quedaba con el fallback crudo del
      // primero ("OPA-260201994", el folio interno del anticipo, no un
      // OPA-XXXXX real). Ahora se recorren TODOS los uuids de cada relación
      // (no solo el primero que "resuelva" algo), tratando cada uno como un
      // anticipo distinto a concatenar — mismo criterio que ya se usa entre
      // relaciones separadas.
      const foliosResueltosProp = [];
      // Desglose por anticipo individual (2026-09-14, caso real Ferrocarril
      // F0-260900139/OPA-00908-00909, confirmado con el usuario): monto propio
      // de CADA anticipo resuelto (de `anticipoCfdisProp`), en el mismo orden
      // en que el SAT los lista — usado más abajo para repartir
      // `montoAnticipoConsumidoProp` por anticipo en vez de una sola línea
      // combinada. Con 0 o 1 anticipo resuelto (o si algún `total` no está
      // disponible) se cae al comportamiento combinado de siempre.
      let faltaAlgunoProp = false;
      for (const rel of (cfdi.cfdiRelacionados ?? [])) {
        if (rel.tipoRelacion !== '07') continue;
        for (const u of (rel.uuids ?? (rel.uuid ? [rel.uuid] : []))) {
          const ref = anticipoFolioPorUuidProp[(u || '').toUpperCase()];
          if (ref) {
            const folioLimpio = ref.replace(/^OPA-/, '');
            foliosResueltosProp.push(folioLimpio);
            const anticipoCfdi = anticipoCfdisProp.find(c => c.uuid.toUpperCase() === (u || '').toUpperCase());
            if (Number(anticipoCfdi?.total) > 0) {
              anticiposResueltosProp.push({ folio: folioLimpio, total: Number(anticipoCfdi.total) });
            }
          } else faltaAlgunoProp = true;
        }
      }
      if (foliosResueltosProp.length) anticipoFolioRefProp = `OPA-${foliosResueltosProp.join('-')}${faltaAlgunoProp ? '-' : ''}`;
    }
    if (_DEBUG_OPA_UUID && (cfdi.uuid || '').toUpperCase() === _DEBUG_OPA_UUID) {
      console.warn(`[DEBUG_OPA_PROP] ${cfdi.serie}-${cfdi.folio} uuid=${cfdi.uuid} formaPago=${cfdi.formaPago} `
        + `cuentaIvaAnticipo=${rule?.cuentaIvaAnticipo} cfdiRelacionados=${JSON.stringify(cfdi.cfdiRelacionados)} `
        + `anticipoFolioPorUuidProp=${JSON.stringify(anticipoFolioPorUuidProp)} anticipoFolioRefProp=${anticipoFolioRefProp}`);
    }
    // Monto REAL de anticipo aplicado (ver `anticipoUsado`/`montoAnticipoUsado`
    // en `_prefetchAjustesFacturaPropia`) — cuando está disponible (viene del
    // desglose real de Kore, formaPago nombre='ANTICIPO'), evita asumir que el
    // anticipo cubre el 100% del Abono Ingresos+IVA (caso real 2026-08-28,
    // AIDA ISLAS ACEVEDO F0-260800426: anticipo $518.74 de una venta de
    // $536.98, resto $18.24 Efectivo real aparte). Capado al total de la venta
    // para nunca generar un Cargo Anticipos mayor a la venta misma. Si no hay
    // dato real (`=== 0`), el cierre de más abajo cae al comportamiento viejo
    // (asumir 100%, ocultar+revertir el Cargo completo) — mismo criterio ya
    // confirmado para los casos sin desglose real disponible (ej. PPD).
    let movVentasAbonoProp = null;
    let movVentas0AbonoProp = null;
    let movIvaAbonoProp    = null;
    let montoAnticipoRealProp = 0;
    // Tasa efectiva para prorratear subtotal/IVA del cierre — 16% fijo salvo
    // que haya un Egreso real (ver abajo), cuyo propio subTotal/total da la
    // tasa exacta en vez de asumirla.
    let tasaIvaAnticipoEfectivaProp = TASA_IVA_ANTICIPO;
    // Serie-folio del Egreso real (columna C del cierre) cuando exista —
    // ver `_fetchEgresosAplicacionAnticipoPorVenta`.
    let serieEgresoAnticipoProp = null;
    // Egreso SAT real (tipoRelacion=07 contra esta venta) — evidencia MÁS
    // confiable que el CFDI del anticipo original (puede no estar
    // sincronizado en Mongo, ver comentario de `anticipoFolioRefProp` arriba)
    // — se evalúa SIEMPRE que la regla califique, sin exigir que
    // `anticipoFolioRefProp` ya haya resuelto folio. BUG CORREGIDO
    // 2026-09-07 (caso real RAYMUNDO CUELLAR MENDOZA C0-260900021/022): antes
    // este chequeo vivía ANIDADO dentro de `if (anticipoFolioRefProp)` — si
    // el CFDI del anticipo original no estaba sincronizado en Mongo,
    // `anticipoFolioRefProp` se quedaba null y el cierre completo se saltaba
    // por completo, aunque YA teníamos evidencia sólida e independiente (el
    // propio Egreso apuntando directo a esta venta vía tipoRelacion=07). Esto
    // dejaba el Cargo-Clientes de la venta oculto (categoría "anticipo" por
    // el nombre de la regla) SIN ningún reemplazo visible — desbalance visual
    // real en el export aunque Postgres cuadraba.
    const egresoAnticipoProp = _califica07Prop
      ? egresosAnticipoPorVentaProp.get((cfdi.uuid || '').toUpperCase())
      : null;
    if (anticipoFolioRefProp || egresoAnticipoProp) {
      movVentasAbonoProp = rule?.cuentaAbono
        ? movs.find(m => m.cuentaId === (cuentaMap[rule.cuentaAbono] ?? null) && Number(m.haber) > 0)
        : null;
      movIvaAbonoProp = [rule?.cuentaIva, rule?.cuentaIvaPPD]
        .filter(Boolean)
        .map(cod => movs.find(m => m.cuentaId === (cuentaMap[cod] ?? null) && Number(m.haber) > 0))
        .find(Boolean) ?? null;
      // Regla MIXTA (0%+16%): la porción 0% va en `cuentaAbono2` — también
      // es venta que el anticipo puede cubrir. BUG CORREGIDO 2026-11-30 (caso
      // real ATZOMPA E0-261100317, OPA-01536 $53.36): sin ella el tope era solo
      // Ventas 16%+IVA ($13.19), la OPA se cerraba por $11.37/$1.82 y los $40.17
      // restantes quedaban como Caja 'Venta Sin Cobro'.
      movVentas0AbonoProp = rule?.cuentaAbono2
        ? movs.find(m => m.cuentaId === (cuentaMap[rule.cuentaAbono2] ?? null) && Number(m.haber) > 0) ?? null
        : null;
      const totalVentaProp = Number(movVentasAbonoProp?.haber ?? 0) + Number(movVentas0AbonoProp?.haber ?? 0) + Number(movIvaAbonoProp?.haber ?? 0);
      if (egresoAnticipoProp) {
        montoAnticipoRealProp = Math.min(egresoAnticipoProp.total, totalVentaProp);
        serieEgresoAnticipoProp = egresoAnticipoProp.serieFolio ?? null;
        if (egresoAnticipoProp.subTotal > 0 && egresoAnticipoProp.total > egresoAnticipoProp.subTotal) {
          tasaIvaAnticipoEfectivaProp = (egresoAnticipoProp.total - egresoAnticipoProp.subTotal) / egresoAnticipoProp.subTotal;
        }
        // Folio OPA resuelto con el monto/fecha del Egreso tiene prioridad
        // sobre el resuelto por el CFDI del anticipo (puede no estar
        // sincronizado en Mongo) — ver `_fetchEgresosAplicacionAnticipoPorVenta`.
        if (egresoAnticipoProp.folioOpa) anticipoFolioRefProp = egresoAnticipoProp.folioOpa;
        // Ninguno de los 2 anteriores resolvió folio real (ni el CFDI del
        // anticipo, ni el folio por monto/Cuentas Pendientes del Egreso) —
        // usar la serie-folio del propio Egreso, SIN el prefijo "OPA-", como
        // referencia de último recurso (nunca dejar `anticipoFolioRefProp`
        // null habiendo ya decidido entrar a este bloque — el cierre de abajo
        // lo necesita). BUG CORREGIDO 2026-09-07 (caso real RAYMUNDO CUELLAR
        // MENDOZA): el primer intento envolvía la serie-folio con "OPA-"
        // (ej. "OPA-C0-260900022"), pero `_REFERENCIA_REGEX`
        // (cfdi-mapping.service.js, `esConceptoMarcadorAjuste`) solo acepta
        // segmentos NUMÉRICOS tras cada guion — "C0" (con letra) rompía el
        // match, y `enriquecerConceptoConCliente` descartaba el concepto
        // completo cayendo al folio plano sin ningún indicio de "OPA". Sin
        // el prefijo, la serie-folio del Egreso SÍ matchea (mismo patrón que
        // "DEV-054861"), igual que ya se decidió para el concepto propio de
        // la NC (ver comentario en `_redirigirEgresoAnticipoSaldado`).
        if (!anticipoFolioRefProp) {
          anticipoFolioRefProp = serieEgresoAnticipoProp ?? `OPA-${(cfdi.uuid || '').slice(0, 8)}`;
        }
      } else {
        // Cuentas Pendientes (ver `_prefetchCuentasPendientesAnticipo`) tiene
        // prioridad sobre `context.montoAnticipoUsado` (desglose de almacén,
        // que a veces no distingue la porción de Anticipo y hace que el
        // caller asuma 100% de la venta, ignorando otros ajustes ya
        // aplicados como una Bonificación — bug real 2026-09-03, caso
        // MARIA DE LOURDES SANCHEZ RIOS/OPA-00837).
        const montoCuentasPendientesProp = montoAnticipoPorFacturaProp.get(`${cfdi.serie}|${cfdi.folio}`);
        montoAnticipoRealProp = (montoCuentasPendientesProp > 0)
          ? Math.min(montoCuentasPendientesProp, totalVentaProp)
          : Math.min(Number(context.montoAnticipoUsado ?? 0), totalVentaProp);
      }
    }
    // Cuánto de ese monto real queda por "consumir" contra las líneas de
    // Cargo principal del loop de abajo — se va reduciendo línea a línea.
    let montoAnticipoRestanteProp = montoAnticipoRealProp;
    if (_DEBUG_OPA_UUID && (cfdi.uuid || '').toUpperCase() === _DEBUG_OPA_UUID) {
      console.warn(`[DEBUG_OPA_PROP_MONTO] uuid=${cfdi.uuid} montoAnticipoUsadoContext=${context.montoAnticipoUsado} `
        + `montoAnticipoRealProp=${montoAnticipoRealProp} rule.cuentaCargo=${rule?.cuentaCargo} `
        + `cuentaCargoId=${cuentaMap[rule?.cuentaCargo]} CODIGO_CUENTA_CAJA_id=${cuentaMap[CODIGO_CUENTA_CAJA]} CODIGO_CUENTA_BANCOS_id=${cuentaMap[CODIGO_CUENTA_BANCOS]}`);
    }

    // Acumular Puntos usados por esta factura hacia el total de la sucursal
    // (ver `puntosAcumuladosProp` — Puntos va consolidado, no individual).
    const puntosUsadoEstaCfdi = movs.find(m => m._puntosUsado != null)?._puntosUsado ?? 0;
    if (puntosUsadoEstaCfdi > 0 && ccProp) {
      const prev = puntosAcumuladosProp.get(ccProp.id) ?? { monto: 0, centroCosto: ccProp };
      prev.monto = parseFloat((prev.monto + puntosUsadoEstaCfdi).toFixed(2));
      puntosAcumuladosProp.set(ccProp.id, prev);
    }

    // Si esta factura ya recibió (parte de) su Cargo vía
    // cobros-sucursal-puente.service.js (cobrada en otra sucursal), ese monto
    // se RESTA del Cargo normal de la regla — no se omite siempre por
    // completo (corrección 2026-08-06: para una Factura Global, un solo
    // ticket cruzado de cientos NO cubre el total de la factura — tratarlo
    // como sí/no perdía el resto del cargo real, ver docstring de
    // `facturasVendedorCubiertas` en cobros-sucursal-puente.service.js).
    // Por TICKET, no por la primera línea Caja/Bancos que aparezca — ver
    // comentario equivalente en generarYGuardar (mismo bug real, mismo fix,
    // 2026-08-27) y `facturasVendedorCubiertas.detalle` en
    // cobros-sucursal-puente.service.js.
    const cubiertoInfoProp = facturasVendedorCubiertas.get(cfdi.uuid?.toUpperCase() ?? '');
    const montoCubiertoRestantePorTicketProp = new Map(
      (cubiertoInfoProp?.detalle ?? []).map(d => [`${d.serieVenta}|${d.folioVenta}`, d.monto]),
    );
    _reasignarCubiertoSinLineaPropia(montoCubiertoRestantePorTicketProp, movs, cfdi,
      [cuentaMap[CODIGO_CUENTA_CAJA], cuentaMap[CODIGO_CUENTA_BANCOS]].filter(Boolean));
    // Facturas PPD cobradas en otra sucursal: el Cargo a Clientes de la venta
    // sigue normal (sin tocar); se agrega ABAJO un asiento adicional (Abono a
    // Clientes + la línea de Cargo a la cuenta puente que ya viene en
    // movsPuente) — ver `facturasPPDCubiertas` en construirMovimientosPuente.
    const ppdCubierta = facturasPPDCubiertas.get(cfdi.uuid?.toUpperCase() ?? '');

    for (const m of movs) {
      // `_esCargoPrincipal` (ver cfdiToMovimientos): señal explícita que
      // cubre TAMBIÉN el caso partido por forma de pago real (2026-08-06) —
      // sin esto, el split solo se reconocería por la cuenta ORIGINAL de la
      // regla, dejando sin omitir la(s) línea(s) que el split movió a otra
      // cuenta (ej. regla=Caja pero el desglose real trajo una porción de
      // Bancos), duplicando el cargo si la factura además resulta cubierta
      // por un cobro cruzado de sucursal. Se mantiene la reconstrucción
      // original como respaldo para líneas sin el tag (anticipo/aplicación
      // de saldo/tasa mixta, fuera del alcance del split).
      const esLineaCargoPrincipal = m._esCargoPrincipal === true || (!!rule?.cuentaCargo &&
        m.cuentaId === (cuentaMap[rule.cuentaCargo] ?? null) && m.debe > 0);
      // La reducción por cruce de sucursal SOLO aplica a Caja/Bancos — nunca
      // a las líneas de SF/Puntos (`_esCargoPrincipal` también las marca,
      // pero representan dinero que fue a Anticipos Otros/Club Tuberos, no
      // efectivo/tarjeta cobrado — un cruce de sucursal cubre esto último).
      const esLineaCajaOBancos = m.cuentaId === (cuentaMap[CODIGO_CUENTA_CAJA] ?? null) || m.cuentaId === (cuentaMap[CODIGO_CUENTA_BANCOS] ?? null);
      // Anticipo sin NC — dos modos:
      //  - CON dato real (`montoAnticipoRealProp > 0`): el Cargo se REDUCE
      //    línea a línea más abajo (nunca se oculta) por el monto real
      //    aplicado — el resto (si lo hay, ej. Efectivo real) queda visible
      //    tal cual. El cierre de más abajo ya no necesita revertir nada con
      //    un Abono oculto: reducir el Cargo directamente ya deja el asiento
      //    cuadrado (caso real 2026-08-28, AIDA ISLAS ACEVEDO F0-260800426).
      //  - SIN dato real (`=== 0`, ej. PPD o desglose no disponible): cae al
      //    comportamiento viejo confirmado 2026-08-25 (caso MONSAN
      //    B0-260801098) — se asume 100% cubierto, se oculta el Cargo
      //    completo y el cierre de abajo lo revierte con un Abono oculto.
      const ocultarPorAnticipoTotal = anticipoFolioRefProp && montoAnticipoRealProp === 0 && esLineaCargoPrincipal;
      if (_DEBUG_OPA_UUID && (cfdi.uuid || '').toUpperCase() === _DEBUG_OPA_UUID) {
        console.warn(`[DEBUG_OPA_PROP_LINEA] cuentaId=${m.cuentaId} debe=${m.debe} _esCargoPrincipal=${m._esCargoPrincipal} `
          + `esLineaCargoPrincipal=${esLineaCargoPrincipal} esLineaCajaOBancos=${esLineaCajaOBancos} ocultarPorAnticipoTotal=${ocultarPorAnticipoTotal}`);
      }
      // Ver comentario equivalente en generarYGuardar sobre `ticketKeyLineaGuard`.
      const ticketKeyLineaProp = m.folioVentaTicket != null
        ? `${m.serieVentaTicket ?? cfdi.serie}|${m.folioVentaTicket}`
        : `${cfdi.serie}|${cfdi.folio}`;
      const restanteTicketProp = montoCubiertoRestantePorTicketProp.get(ticketKeyLineaProp) ?? 0;
      let debeFinalProp = Number(m.debe);
      let huboReduccionProp = false;
      if (esLineaCargoPrincipal && esLineaCajaOBancos && debeFinalProp > 0 && restanteTicketProp > 0) {
        const reduccion = Math.min(restanteTicketProp, debeFinalProp);
        montoCubiertoRestantePorTicketProp.set(ticketKeyLineaProp, parseFloat((restanteTicketProp - reduccion).toFixed(2)));
        debeFinalProp = parseFloat((debeFinalProp - reduccion).toFixed(2));
        huboReduccionProp = true;
      }
      // La reducción por ANTICIPO se separó del `if` de arriba (2026-08-31,
      // caso real ESCUELA PRIMARIA VESPERTINA CARLOS A. CARRILLO H0-260800539):
      // el cruce de sucursal SÍ debe limitarse a Caja/Bancos (nunca tocar
      // SF/Puntos, ver comentario de `esLineaCajaOBancos` arriba), pero el
      // anticipo puede aplicarse contra CUALQUIER cuenta que la regla use
      // como `cuentaCargo` — incluida una cuenta de pasivo (Reg 22C —
      // "Factura Final Anticipo", cuentaCargo=Anticipos de Clientes, NO
      // Caja/Bancos). Antes, al estar anidada bajo `esLineaCajaOBancos`, la
      // reducción nunca se aplicaba para este tipo de regla — el Cargo se
      // quedaba íntegro (100% a Anticipos) sin dejar rastro del Efectivo
      // real ($41.99 de $177.97) ni disparar el cierre OPA (`montoAnticipo
      // Consumido` siempre daba 0).
      const esLineaCargoDeLaReglaProp = m.cuentaId === (cuentaMap[rule?.cuentaCargo] ?? null);
      if (esLineaCargoPrincipal && (esLineaCajaOBancos || esLineaCargoDeLaReglaProp)
          && montoAnticipoRestanteProp > 0 && debeFinalProp > 0) {
        const reduccionAnticipo = Math.min(montoAnticipoRestanteProp, debeFinalProp);
        montoAnticipoRestanteProp = parseFloat((montoAnticipoRestanteProp - reduccionAnticipo).toFixed(2));
        debeFinalProp = parseFloat((debeFinalProp - reduccionAnticipo).toFixed(2));
        huboReduccionProp = true;
      }
      if (huboReduccionProp && debeFinalProp <= 0) continue; // línea totalmente cubierta
      movimientosResult.push({
        ...m,
        ...(huboReduccionProp ? { debe: debeFinalProp } : {}),
        centroCosto:   ccProp?.clave   ?? m.centroCosto   ?? null,
        centroCostoId: ccProp?.id      ?? null,
        ...(ocultarPorAnticipoTotal ? { tipoOrigen: 'Cobro Sucursal', reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO } : {}),
        _cfdiInfo: {
          uuid:              cfdi.uuid,
          tipo:              cfdi.tipoDeComprobante,
          emisor:            cfdi.emisor?.rfc,
          total:             cfdi.total,
          fecha:             cfdi.fecha,
          sinRegla:          !!m._sinRegla,
          comparisonStatus:  cfdi.lastComparisonStatus ?? null,
        },
      });
    }

    // Aplicación de anticipo SIN Nota de Crédito SAT — cierre ADICIONAL (el
    // Abono Ingresos/IVA de la regla se queda tal cual, es la venta normal):
    // Cargo Anticipos/IVA-anticipo (libera/aplica el pasivo del anticipo,
    // referenciando el folio "OPA-{folio}") contra un Abono a Clientes oculto
    // (cierra la CxC contra el Cargo Clientes original, también oculto — neto
    // cero, es la misma cuenta) — confirmado con el usuario 2026-08-25, caso
    // real MONSAN B0-260801098/EDDCAB96 (Anticipos/IVA-anticipo van de CARGO,
    // no de abono — corrige un intento anterior con la polaridad invertida).
    // Monto REALMENTE consumido en el loop de arriba (nunca el total "pedido"
    // — si la regla no usa Caja/Bancos como cuentaCargo, o el Cargo real ya
    // era menor al anticipo, la reducción no pudo aplicarse por completo).
    // Usar esto en vez de `montoAnticipoRealProp` garantiza que el cierre
    // NUNCA descuadre el asiento, sin importar la forma de la regla.
    const montoAnticipoConsumidoProp = parseFloat((montoAnticipoRealProp - montoAnticipoRestanteProp).toFixed(2));
    // Ver `_quitarEgresosAplicadosEnCierre`.
    if (egresoAnticipoProp && montoAnticipoConsumidoProp > 0) {
      for (const u of egresoAnticipoProp.uuids ?? []) egresosAplicadosEnCierreProp.add((u || '').toUpperCase());
    }
    if (_DEBUG_OPA_UUID && (cfdi.uuid || '').toUpperCase() === _DEBUG_OPA_UUID) {
      console.warn(`[DEBUG_OPA_PROP_CIERRE] montoAnticipoRealProp=${montoAnticipoRealProp} montoAnticipoRestanteProp=${montoAnticipoRestanteProp} `
        + `montoAnticipoConsumidoProp=${montoAnticipoConsumidoProp} anticipoFolioRefProp=${anticipoFolioRefProp}`);
    }
    if (anticipoFolioRefProp && montoAnticipoConsumidoProp > 0) {
      // CON dato real: split subtotal/IVA proporcional (16%, mismo criterio
      // que Saldo a Favor) del monto REALMENTE aplicado — el Cargo principal
      // ya se redujo directo en el loop de arriba, así que el asiento ya
      // cuadra sin ningún Abono de reversión (caso real 2026-08-28, AIDA
      // ISLAS ACEVEDO F0-260800426: $518.74 de $536.98, resto Efectivo real).
      const baseInfoProp = {
        centroCosto: ccProp?.clave ?? null, centroCostoId: ccProp?.id ?? null,
        cfdiUuid: cfdi.uuid, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'OPA',
        _cfdiInfo: {
          uuid: cfdi.uuid, tipo: cfdi.tipoDeComprobante, emisor: cfdi.emisor?.rfc,
          total: cfdi.total, fecha: cfdi.fecha, sinRegla: false,
          comparisonStatus: cfdi.lastComparisonStatus ?? null,
        },
      };
      // Desglose por anticipo individual (2026-09-14, caso real Ferrocarril
      // F0-260900139, 2 anticipos OPA-00908/00909, confirmado con el
      // usuario): con 2+ anticipos resueltos con monto propio conocido
      // (`anticiposResueltosProp`), se reparte `montoAnticipoConsumidoProp`
      // secuencialmente entre ellos (cada uno hasta su propio total) en vez
      // de una sola línea combinada — más trazable para saber cuánto de CADA
      // anticipo se aplicó. Si el consumido no alcanza para cubrir la suma de
      // todos, el desajuste se deja en el ÚLTIMO anticipo de la lista (el que
      // queda con remanente sin aplicar), sin repartir ni forzar cuadre —
      // decisión explícita del usuario, no un intento de reconciliar. Con 0 o
      // 1 anticipo resuelto, cae al comportamiento combinado de siempre.
      // Combo especial: 2+ anticipos combinados Y la venta va a ser revertida
      // por un Egreso real en este mismo batch (confirmado con el usuario
      // 2026-09-14/15, caso real Ferrocarril) — ver
      // `ventasConComboEspecialAnticipoProp` arriba para la regla completa.
      // Tiene PRIORIDAD sobre el desglose por anticipo normal de abajo.
      // IMPORTANTE (bug real 2026-09-15, orden roto en el export): las líneas
      // de "previos" (Devoluciones+IVA-normal) se dejan con `reglaNombre:
      // 'OPA-REVERSION'` y `cfdiUuid` del EGRESO (no de esta Factura) — las
      // de "último" (Anticipos+IVA-anticipo) se quedan con el `reglaNombre:
      // 'OPA'` normal de `baseInfoProp` y `cfdiUuid` de esta Factura. Esto
      // reproduce EXACTAMENTE la misma estructura de 2 grupos que el caso de
      // 1 solo anticipo (cierre OPA / OPA-REVERSION en cfdis distintos), que
      // es lo que `ordenarCargoAntesDeAbono`/`bloquesAjustesContado`
      // (poliza.service.js) ya sabe intercalar como "Ingreso → Egreso →
      // cierre OPA". Poner las 4 líneas en un solo grupo con un solo
      // reglaNombre (intento anterior) rompía ese mecanismo — sin una línea
      // 'OPA' que emparejar, el grupo entero caía al orden por defecto
      // "cargo antes que abono", mostrando el combo ANTES que el Ingreso de
      // la Factura Final.
      const uuidVentaProp = (cfdi.uuid || '').toUpperCase();
      // DESHABILITADO 2026-09-15 (caso real Ferrocarril F0-260900139/OPA-00908-
      // 00909, confirmado con el usuario): este combo especial cargaba los
      // anticipos "previos" (todos menos el último) a Devoluciones+IVA normal
      // por su propio monto — nunca por el total de la Factura Final — así que
      // NUNCA revertía el Ingreso/IVA normal completo de la venta cancelada
      // (aquí: solo $1,659.08 de $11,613.40 quedaban revertidos, el resto se
      // quedaba reconocido como ingreso real de una venta ya cancelada). El
      // desglose individual por anticipo (OPA-00908/OPA-00909, ver
      // `desglosePorAnticipoProp` más abajo) YA se genera sin este combo —
      // pasa incondicional por el cierre normal. Lo único que hacía falta era
      // que `_redirigirEgresoAnticipoSaldado` (el mecanismo de siempre, ya
      // confirmado correcto para 1 anticipo) también se aplicara aquí — y ya
      // lo hace en cuanto `esComboEspecialProp` es `false` (cae al `else if`
      // de abajo). Verificado con datos reales: la póliza 706 de hoy (antes
      // de este combo) ya mostraba el resultado correcto — desglose OPA-00908/
      // OPA-00909 en el cierre + reversión completa (Devoluciones+IVA normal
      // por el TOTAL + Abono Anticipos+IVA-anticipo por el TOTAL, restaurando
      // AMBOS anticipos) — esto solo regresa a ese comportamiento.
      const esComboEspecialProp = false && anticiposResueltosProp.length > 1 && ventasConAnticipoRedirigido.has(uuidVentaProp);
      if (esComboEspecialProp) {
        const previosProp = anticiposResueltosProp.slice(0, -1);
        const ultimoProp  = anticiposResueltosProp[anticiposResueltosProp.length - 1];
        const sumaPreviosProp = previosProp.reduce((s, a) => s + a.total, 0);
        const subtotalPreviosProp = Math.round((sumaPreviosProp / (1 + tasaIvaAnticipoEfectivaProp)) * 100) / 100;
        const ivaPreviosProp      = Math.round((sumaPreviosProp - subtotalPreviosProp) * 100) / 100;
        const subtotalUltimoProp  = Math.round((ultimoProp.total / (1 + tasaIvaAnticipoEfectivaProp)) * 100) / 100;
        const ivaUltimoProp       = Math.round((ultimoProp.total - subtotalUltimoProp) * 100) / 100;
        const refComboProp   = `OPA-${anticiposResueltosProp.map(a => a.folio).join('-')}`;
        const serieComboProp = serieEgresoAnticipoProp ?? refComboProp;
        // Guardado para que el Egreso (procesado más abajo en este mismo
        // batch) sepa qué 2 líneas de reversión generar en su propio cfdiUuid.
        ventasConComboEspecialAnticipoProp.set(uuidVentaProp, {
          subtotalPrevios: subtotalPreviosProp, ivaPrevios: ivaPreviosProp,
          refCombo: refComboProp, serieCombo: serieComboProp,
        });
        const baseComboProp = { ...baseInfoProp, concepto: refComboProp, serie: serieComboProp };
        if (subtotalUltimoProp > 0) {
          movimientosResult.push({ ...baseComboProp, cuentaId: cuentaMap[CODIGO_CUENTA_ANTICIPOS_CLIENTES] ?? null, debe: subtotalUltimoProp, haber: 0 });
        }
        if (ivaUltimoProp > 0) {
          movimientosResult.push({ ...baseComboProp, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_ANTICIPO] ?? null, debe: ivaUltimoProp, haber: 0 });
        }
      } else {
      const desglosePorAnticipoProp = [];
      if (anticiposResueltosProp.length > 1) {
        let restanteProp = montoAnticipoConsumidoProp;
        for (const a of anticiposResueltosProp) {
          if (restanteProp <= 0.004) break;
          const montoLinea = Math.round(Math.min(a.total, restanteProp) * 100) / 100;
          if (montoLinea <= 0) continue;
          restanteProp = parseFloat((restanteProp - montoLinea).toFixed(2));
          desglosePorAnticipoProp.push({ folio: a.folio, monto: montoLinea });
        }
      }
      if (desglosePorAnticipoProp.length > 1) {
        for (const d of desglosePorAnticipoProp) {
          const subtotalD = Math.round((d.monto / (1 + tasaIvaAnticipoEfectivaProp)) * 100) / 100;
          const ivaD      = Math.round((d.monto - subtotalD) * 100) / 100;
          const refOpaD      = `OPA-${d.folio}`;
          const serieCierreD = serieEgresoAnticipoProp ?? (cfdi.serie && cfdi.folio ? `${cfdi.serie}-${cfdi.folio}`.slice(0, 25) : null) ?? refOpaD;
          if (subtotalD > 0) {
            movimientosResult.push({
              ...baseInfoProp, cuentaId: cuentaMap[CODIGO_CUENTA_ANTICIPOS_CLIENTES] ?? null,
              concepto: refOpaD, serie: serieCierreD, debe: subtotalD, haber: 0,
            });
          }
          if (ivaD > 0) {
            movimientosResult.push({
              ...baseInfoProp, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_ANTICIPO] ?? null,
              concepto: refOpaD, serie: serieCierreD, debe: ivaD, haber: 0,
            });
          }
        }
      } else {
        const subtotalAnticipoProp = Math.round((montoAnticipoConsumidoProp / (1 + tasaIvaAnticipoEfectivaProp)) * 100) / 100;
        const ivaAnticipoProp      = Math.round((montoAnticipoConsumidoProp - subtotalAnticipoProp) * 100) / 100;
        const refOpaProp = anticipoFolioRefProp;
        // Columna C (serie) = folio del Egreso real que cancela el anticipo
        // cuando existe (trazable al documento SAT); columna H (concepto) =
        // siempre la referencia "OPA-..." (confirmado con el usuario
        // 2026-08-28, caso real MONSAN B0-260801098/Egreso B0-260801103).
        // Sin Egreso: la serie-folio de la factura que aplica el anticipo, no
        // la OPA (2026-10-13, confirmado con el usuario, caso real Ferrocarril
        // 12-oct JUAN CARLOS DEL VILLAR LLANDERAL: columna C "OPA-01142" →
        // "F0-261000199"; la OPA sigue en la columna H).
        const serieCierreProp = serieEgresoAnticipoProp ?? (cfdi.serie && cfdi.folio ? `${cfdi.serie}-${cfdi.folio}`.slice(0, 25) : null) ?? refOpaProp;
        if (subtotalAnticipoProp > 0) {
          movimientosResult.push({
            ...baseInfoProp, cuentaId: cuentaMap[CODIGO_CUENTA_ANTICIPOS_CLIENTES] ?? null,
            concepto: refOpaProp, serie: serieCierreProp, debe: subtotalAnticipoProp, haber: 0,
          });
        }
        if (ivaAnticipoProp > 0) {
          movimientosResult.push({
            ...baseInfoProp, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_ANTICIPO] ?? null,
            concepto: refOpaProp, serie: serieCierreProp, debe: ivaAnticipoProp, haber: 0,
          });
        }
      }
      }
    } else if (anticipoFolioRefProp && montoAnticipoRealProp === 0) {
      // SIN dato real en absoluto (fallback, comportamiento viejo confirmado
      // 2026-08-25, caso MONSAN B0-260801098/EDDCAB96): se asume que el
      // anticipo cubre el 100% del Abono Ingresos+IVA de la regla — el Cargo
      // principal se ocultó completo en el loop de arriba
      // (`ocultarPorAnticipoTotal`, misma condición `=== 0`) y este bloque lo
      // revierte con un Abono a Clientes oculto (neto cero).
      //
      // NOTA: si `montoAnticipoRealProp > 0` pero `montoAnticipoConsumidoProp`
      // dio 0 (la regla no usa Caja/Bancos como cuentaCargo — no debería pasar
      // en la práctica, ver `_prefetchAjustesFacturaPropia`), NINGUNA rama de
      // este `if` aplica a propósito: el Cargo principal nunca se ocultó en el
      // loop (esa condición también exige `=== 0`), así que revertirlo aquí
      // duplicaría visualmente la venta en vez de corregirla — se prefiere no
      // registrar el cierre a arriesgar un asiento incorrecto.
      const montoVentasAnticipoProp = parseFloat((Number(movVentasAbonoProp?.haber ?? 0) + Number(movVentas0AbonoProp?.haber ?? 0)).toFixed(2));
      const montoIvaAnticipoProp    = movIvaAbonoProp?.haber ?? 0;
      const refOpaProp = anticipoFolioRefProp; // ya viene armado como "OPA-..." (real o placeholder)
      const baseInfoProp = {
        centroCosto: ccProp?.clave ?? null, centroCostoId: ccProp?.id ?? null,
        cfdiUuid: cfdi.uuid, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'OPA',
        _cfdiInfo: {
          uuid: cfdi.uuid, tipo: cfdi.tipoDeComprobante, emisor: cfdi.emisor?.rfc,
          total: cfdi.total, fecha: cfdi.fecha, sinRegla: false,
          comparisonStatus: cfdi.lastComparisonStatus ?? null,
        },
      };
      // El Abono a Clientes (cierre de la CxC contra el anticipo) es puro
      // ajuste interno — nunca se muestra, solo las 2 líneas de Cargo
      // (Anticipos/IVA-anticipo, sí visibles con 'OPA').
      const baseInfoPropOculto = { ...baseInfoProp, tipoOrigen: 'Cobro Sucursal', reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO };
      const totalAnticipoProp = Number(montoVentasAnticipoProp) + Number(montoIvaAnticipoProp);
      if (totalAnticipoProp > 0) {
        movimientosResult.push({
          ...baseInfoPropOculto, cuentaId: cuentaMap[rule.cuentaCargo] ?? null,
          concepto: refOpaProp, serie: refOpaProp, debe: 0, haber: totalAnticipoProp,
        });
      }
      // Columna C (serie) = serie-folio real de la VENTA (la factura que
      // cierra el anticipo), columna H (concepto) = folio del anticipo
      // ("OPA-...") — confirmado con el usuario 2026-08-25.
      if (Number(montoVentasAnticipoProp) > 0) {
        movimientosResult.push({
          ...baseInfoProp, cuentaId: cuentaMap[CODIGO_CUENTA_ANTICIPOS_CLIENTES] ?? null,
          concepto: refOpaProp, serie: movVentasAbonoProp?.serie ?? refOpaProp, debe: montoVentasAnticipoProp, haber: 0,
        });
      }
      if (Number(montoIvaAnticipoProp) > 0) {
        movimientosResult.push({
          ...baseInfoProp, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_ANTICIPO] ?? null,
          concepto: refOpaProp, serie: movIvaAbonoProp?.serie ?? refOpaProp, debe: montoIvaAnticipoProp, haber: 0,
        });
      }
    }

    // Saldo a favor generado por esta Devolución (ver
    // `_prefetchSaldosFavorGenerados`/`_inyectarSaldoFavorGenerado`).
    // BUG CORREGIDO 2026-09-04 (caso real Reforma, JOSE IRAN SUAREZ LINARES,
    // DEV-057088 $976.23): cuando la propia regla de ESTA Devolución/
    // Cancelación es de anticipo (`rule.cuentaIvaAnticipo`, ver `esAnticipo`
    // en cfdi-mapping.service.js), `cfdiToMovimientos` YA contabilizó el
    // crédito completo como pasivo de Anticipos (2103010001) en el Cargo/Abono
    // normal de este mismo cfdi, arriba en este mismo loop — inyectar TAMBIÉN
    // la línea de "SF generado" (2103090001) duplicaba el mismo crédito por
    // partida doble (confirmado con el ERP real: `saldosFavorGenerados[0]
    // .usos` vacío, un solo evento, nunca usado — la duplicación era 100%
    // nuestra, no un cálculo distinto de dos usos reales).
    const lineasSaldoFavorProp = rule?.cuentaIvaAnticipo ? [] : await _inyectarSaldoFavorGenerado({
      cfdi, mapaGenerados: mapaSaldosFavorGeneradosProp,
      cuentaSaldoFavorId: cuentaSaldoFavorIdProp, cuentaIvaSaldoFavorId: cuentaIvaSaldoFavorIdProp,
      cuentaCajaId: cuentaMap[CODIGO_CUENTA_CAJA] ?? null, cuentaBancosId: cuentaMap[CODIGO_CUENTA_BANCOS] ?? null,
      cc: ccProp, rfc, origenesConvertidosAAnticipo: origenesConvertidosAAnticipoProp,
      anticiposClasificados: anticiposClasificadosProp,
    });
    for (const linea of lineasSaldoFavorProp) {
      movimientosResult.push(linea);
    }
    // Cierra el Abono de Caja/Bancos/Clientes que dejó la Devolución (mismo
    // monto que se convirtió en Anticipos Otros) — sin esto el asiento queda
    // descuadrado: el mismo dinero se contaba dos veces (salida de
    // Caja/Bancos Y pasivo de saldo a favor). Revierte, para el cuadre por
    // asiento que exige el export CONTPAQ, la coexistencia deliberada
    // confirmada 2026-08-04 (ver docstring de `_inyectarSaldoFavorGenerado`)
    // — confirmado con el usuario 2026-08-10 que debe cuadrar por asiento.
    // `_ajusteConsolidadoSF` (caso "mismo folio", 2026-08-13): esa línea no
    // trae `haber` (es un Cargo negativo), así que se suma su `debe` en
    // valor absoluto para seguir cerrando el mismo Abono con el mismo monto.
    if (lineasSaldoFavorProp.length > 0) {
      const montoSaldoFavorProp = lineasSaldoFavorProp.reduce((s, l) =>
        s + (Number(l.haber) || 0) + (l._ajusteConsolidadoSF ? Math.abs(Number(l.debe) || 0) : 0), 0);
      const abonoDevolucionProp = movs.find(m => Number(m.haber) > 0);
      if (abonoDevolucionProp && montoSaldoFavorProp > 0) {
        // Esta línea de cierre SIEMPRE debe ocultarse del export, sin importar
        // si el SF que está cerrando es visible u oculto (generado y usado el
        // mismo día/almacén) — es puramente un ajuste interno (cancela, en la
        // MISMA cuenta, el Abono que ya está oculto) para que el asiento
        // cuadre; nunca representa un cargo real de la Cancelación. Antes solo
        // se ocultaba cuando TODO el SF era oculto (confirmado con el usuario
        // 2026-08-18, caso NORBERTO VELAZQUEZ JUAREZ/CAC-077337), dejando
        // visible este mismo cargo fantasma cuando el SF era visible (caso
        // real 2026-08-25, PUBLICO EN GENERAL/CAC-077472: 3 cargos en vez de
        // 2, el tercero era este cierre sin ocultar).
        // `tipoOrigen` también se sobreescribe: `_extraerCobrosSucursal`
        // (poliza.service.js) solo revisa `reglaNombre` en líneas cuyo
        // tipoOrigen YA es 'Cobro Sucursal' — con el tipoOrigen original
        // ('Cancelación') la línea nunca llegaba a esa revisión.
        movimientosResult.push({
          ...abonoDevolucionProp,
          debe:          montoSaldoFavorProp,
          haber:         0,
          centroCosto:   ccProp?.clave ?? abonoDevolucionProp.centroCosto ?? null,
          centroCostoId: ccProp?.id    ?? null,
          tipoOrigen:  'Cobro Sucursal',
          reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO,
          _cfdiInfo: {
            uuid:              cfdi.uuid,
            tipo:              cfdi.tipoDeComprobante,
            emisor:            cfdi.emisor?.rfc,
            total:             cfdi.total,
            fecha:             cfdi.fecha,
            sinRegla:          !!abonoDevolucionProp._sinRegla,
            comparisonStatus:  cfdi.lastComparisonStatus ?? null,
          },
        });
      }
    }

    // Asiento adicional PPD cobrada en otra sucursal: Abono a Clientes (misma
    // cuenta que usó el Cargo de la venta) — cierra la CxC por el monto
    // cobrado cruzado. Su contrapartida (Cargo a la cuenta puente) ya viene
    // en `movsPuente`, agregado más abajo.
    if (ppdCubierta && rule?.cuentaCargo && (cuentaMap[rule.cuentaCargo] ?? null)) {
      // Reutiliza concepto/serie de la línea de Cargo normal (misma factura)
      // en vez de recalcularlos — cfdiToMovimientos ya resuelve el marcador
      // de documentosRelacionados (ej. "I0-260700186") cuando aplica; armarlos
      // aquí desde cfdi.serie/cfdi.folio mostraba el folio propio de la
      // factura en vez del documento relacionado, inconsistente con sus
      // líneas hermanas.
      const cargoOriginal = movs.find(m => m._esCargoPrincipal === true)
        ?? movs.find(m => m.cuentaId === (cuentaMap[rule.cuentaCargo] ?? null) && m.debe > 0);
      const serieCfdi = cargoOriginal?.serie ?? ([cfdi.serie, cfdi.folio].filter(Boolean).join('-').slice(0, 25) || null);
      // `cargoOriginal.concepto` (armado por cfdiToMovimientos) NUNCA incluye
      // el nombre del cliente — eso se agrega después vía
      // enriquecerConceptoConCliente (poliza.service.js), un paso que solo
      // corre sobre las líneas normales. Esta línea va por el camino de
      // "Cobro Sucursal" (tipoOrigen abajo) y no pasa por ahí, así que hay
      // que anteponer el nombre aquí mismo — mismo patrón que `conceptoBase`
      // en cobros-sucursal-puente.service.js.
      const conceptoConCliente = [cfdi.receptor?.nombre, cargoOriginal?.concepto ?? serieCfdi].filter(Boolean).join(' / ');
      movimientosResult.push({
        cuentaId:      cuentaMap[rule.cuentaCargo],
        cuentaFaltante: false,
        concepto:      conceptoConCliente,
        debe:          0,
        haber:         ppdCubierta.monto,
        serie:         serieCfdi,
        centroCosto:   ccProp?.clave ?? null,
        centroCostoId: ccProp?.id    ?? null,
        // metodoPago='PPD' es OBLIGATORIO: poliza.service.js (exportContpaqXlsx,
        // ~línea 1356) separa Contado/Crédito únicamente por
        // `m.metodoPago === 'PPD'` — sin esto, esta línea cae por default en
        // Contado (huérfana, sin su Cargo original al lado) en vez de en
        // Crédito junto a sus hermanas.
        metodoPago:    'PPD',
        // tipoOrigen='Cobro Sucursal': confirmado con el usuario 2026-08-03 —
        // esta línea (y su contrapartida, el Cargo a la cuenta puente) debe
        // quedar al FINAL del apartado de Crédito, no junto a sus hermanas
        // por serie-folio. _extraerCobrosSucursal/_inyectarCobrosSucursal
        // (poliza.service.js) la sacan y reinyectan al final del bloque
        // correcto (Crédito, por `metodoPago==='PPD'`).
        tipoOrigen:    'Cobro Sucursal',
        reglaNombre:   ppdCubierta.reglaNombre,
        cfdiUuid:      cfdi.uuid,
        _cfdiInfo: {
          uuid:              cfdi.uuid,
          tipo:              cfdi.tipoDeComprobante,
          emisor:            cfdi.emisor?.rfc,
          total:             cfdi.total,
          fecha:             cfdi.fecha,
          sinRegla:          false,
          comparisonStatus:  cfdi.lastComparisonStatus ?? null,
        },
      });
    }
    if (!rule) sinRegla++;
  }
  _quitarEgresosAplicadosEnCierre(movimientosResult, egresosAplicadosEnCierreProp);

  // Saldos a favor GEN-huérfanos: entradas del mapa cuya Devolución no pasó
  // por el loop de CFDIs (ej. su CFDI tiene fecha distinta, serie de otra
  // sucursal o no tiene los marcadores SAT/ERP que exige
  // `_fetchNotasCreditoParaFusion` para incluirla en el batch). El mapa ya
  // las tiene porque `_prefetchSaldosFavorGenerados` usa
  // `obtenerSaldosFavorPorCentro` (por centro+fecha) como fuente principal —
  // `_inyectarSaldoFavorGenerado` nunca se llamó para ellas, así que las
  // líneas HABER no se crearon. Se inyectan aquí con el mismo formato que
  // produce `_inyectarSaldoFavorGenerado` (tipoOrigen='Cobro Sucursal',
  // reglaNombre='SF'/'SF-OCULTO') para que `_extraerCobrosSucursal`
  // (poliza.service.js) las trate exactamente igual.
  if (cuentaSaldoFavorIdProp && cuentaIvaSaldoFavorIdProp) {
    const ccOrfanos = serieDelCentroProp ? (ccBySerieMapProp[serieDelCentroProp] ?? null) : null;
    const clavesConsumidas = new Set(
      cfdisConNCProp
        .filter(c => c.tipoDeComprobante === 'E')
        .map(c => {
          const marcador = (c.documentosRelacionados ?? [])
            .find(d => TIPO_MARCADORES_DEV.includes((d.Serie ?? '').toUpperCase()) && d.Folio);
          return marcador ? `${marcador.Serie}|${marcador.Folio}` : null;
        })
        .filter(Boolean),
    );
    for (const [key, generado] of mapaSaldosFavorGeneradosProp) {
      if (clavesConsumidas.has(key)) continue;
      if (!generado?.monto && !(generado?.oculto && generado?.montoGenerado)) continue;
      // Mismo guard nativo que `_inyectarSaldoFavorGenerado` (ver ese
      // comentario) — si Kore ya convirtió este saldo en Anticipo, no se
      // inyecta como SF huérfano tampoco (mismo dinero contado dos veces).
      // Caso real: JASIVE ARAGON ALDERETE, DEV-057045→OPA-00833, Puerto
      // Escondido 1-sep — la Devolución nunca sincronizó, así que solo este
      // camino (no el guard de `_inyectarSaldoFavorGenerado`) la emitía.
      if (generado?.anticipoReferencia) continue;
      // Huérfano oculto: `generado.monto` es el sobrante (< $50) del día → "Otros Ingresos"
      // (ver `SOBRANTE_MAX_SF_OCULTO`), igual que en `_inyectarSaldoFavorGenerado`.
      // Sin usar en absoluto y menor a $50 → también "Otros Ingresos" (mismo
      // criterio que `reglaSFExport` en `_inyectarSaldoFavorGenerado`) — caso
      // real D0-260904439 (CAC-079379, $0.01), centro 112 24-sep, póliza 511.
      // Oculto con sobrante que queda como SF (ver `ocultoParcialMismoDia`) → SF visible.
      const reglaSF = ((generado.oculto && !generado.sobranteSFVisible) || ((Number(generado.montoUsadoKore) || 0) < 0.01 && (Number(generado.monto) || 0) < 50))
        ? ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR
        : 'SF';
      const subtotal = Math.round((generado.monto / 1.16) * 100) / 100;
      const iva      = Math.round((generado.monto - subtotal) * 100) / 100;
      const serieFolioVenta = [generado.ventaSerie, generado.ventaFolio].filter(Boolean).join('-') || null;
      const nombreOrigenGenProp = await _nombreClienteVentaOrigen(rfc, generado.ventaSerie, generado.ventaFolio);
      const conceptoGenProp = [nombreOrigenGenProp, serieFolioVenta].filter(Boolean).join(' / ') || key;
      const base = {
        concepto:       conceptoGenProp,
        serie:          serieFolioVenta,
        centroCosto:    ccOrfanos?.clave ?? null,
        centroCostoId:  ccOrfanos?.id    ?? null,
        cfdiUuid:       null,
        cuentaFaltante: false,
        tipoOrigen:     'Cobro Sucursal',
        reglaNombre:    reglaSF,
        debe:           0,
      };
      if ((Number(generado.monto) || 0) >= 0.01) {
        movimientosResult.push({ ...base, cuentaId: cuentaSaldoFavorIdProp,    haber: subtotal });
        movimientosResult.push({ ...base, cuentaId: cuentaIvaSaldoFavorIdProp, haber: iva     });
      }
      // Generación sin CFDI oculta (generada y usada el mismo día/almacén):
      // lo USADO también se registra, como SF-OCULTO, para que la generación
      // completa aparezca en "Movimientos de Saldos a Favor" (confirmado con el
      // usuario 2026-09-24, caso real Puerto Escondido DEV-057750 $7,790.37);
      // el sobrante (arriba, SF-MENOR-SIN-USAR) sigue yendo a Otros Ingresos.
      // Partido por cuenta como diferencia contra el total, para que sumado al
      // sobrante dé exacto el subtotal/IVA de lo generado.
      if (generado.oculto && (Number(generado.montoGenerado) || 0) - (Number(generado.monto) || 0) >= 0.01) {
        const totalGenProp = Math.round((Number(generado.montoGenerado) || 0) * 100) / 100;
        const subTotalGenProp = Math.round((totalGenProp / 1.16) * 100) / 100;
        const ivaTotalGenProp = Math.round((totalGenProp - subTotalGenProp) * 100) / 100;
        const baseOculto = { ...base, reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO };
        movimientosResult.push({ ...baseOculto, cuentaId: cuentaSaldoFavorIdProp,    haber: Math.round((subTotalGenProp - subtotal) * 100) / 100 });
        movimientosResult.push({ ...baseOculto, cuentaId: cuentaIvaSaldoFavorIdProp, haber: Math.round((ivaTotalGenProp - iva) * 100) / 100 });
      }
    }
  }

  // Retiros en EFECTIVO de saldo a favor (ABO) — ver
  // `_prefetchSaldosFavorGenerados`/`ajustesEfectivoRetiroSF`: dinero real
  // que salió de caja, se resta del consolidado de Efectivo con un Cargo
  // NEGATIVO sin fila propia (mismo patrón que "SF-MISMO-FOLIO"), sin
  // importar si el saldo generado terminó en $0 ese día o le quedó un
  // remanente pendiente (ese remanente, si existe, ya se muestra aparte
  // como línea de SF visible más arriba).
  if (cuentaMap[CODIGO_CUENTA_CAJA] && ajustesEfectivoRetiroSFProp.length) {
    const ccRetiroProp = serieDelCentroProp ? (ccBySerieMapProp[serieDelCentroProp] ?? null) : null;
    for (const ret of ajustesEfectivoRetiroSFProp) {
      const serieFolioRetiro = [ret.ventaSerie, ret.ventaFolio].filter(Boolean).join('-') || null;
      movimientosResult.push({
        concepto:       serieFolioRetiro ?? 'Retiro de saldo a favor',
        serie:          serieFolioRetiro,
        centroCosto:    ccRetiroProp?.clave ?? null,
        centroCostoId:  ccRetiroProp?.id    ?? null,
        cfdiUuid:       null,
        cuentaFaltante: false,
        tipoOrigen:     'Ajuste Consolidado SF',
        reglaNombre:    'SF-RETIRO-EFECTIVO',
        formaPago:      '01',
        cuentaId:       cuentaMap[CODIGO_CUENTA_CAJA],
        debe:           -ret.monto,
        haber:          0,
        _ajusteConsolidadoSF: true,
      });
    }
  }

  // Facturas tipo I canceladas en SAT sin NC/sustituto que las compense (ver
  // `_cfdisCanceladasSinCompensar`), con cobro real encontrado en cajas: el
  // dinero SÍ entró aunque el CFDI se haya cancelado — se funde en el MISMO
  // "Depósitos consolidados (Efectivo/Tarjeta)" que cualquier venta normal
  // (`tipoOrigen: 'Venta'`), SIN generar Abono ni IVA (el CFDI cancelado no
  // tiene efecto fiscal que reconocer) — confirmado con el usuario 2026-08-20,
  // caso real B0-260801159 ($41,533.90 Efectivo). Si no se encontró cobro
  // real para alguna, simplemente no se agrega nada (no se inventa dinero).
  // `reglaNombre`/`concepto` distintos permiten identificarla en el desglose
  // sin disparar los filtros de texto de `categorizarAjusteContado` (solo
  // busca "devolución"/"cancelación" en `tipoOrigen`, y "devolución" en
  // `concepto" — "cancelada" en concepto no dispara nada).
  for (const cfdiCancelada of cfdisCanceladasSinCompensarProp) {
    const keyCancelada = `${cfdiCancelada.serie}|${cfdiCancelada.folio}`;
    const formasPagoRealCancelada = desglosePagoRealMapProp.get(keyCancelada) ?? [];
    if (!formasPagoRealCancelada.length) continue;
    const ccCancelada = cfdiCancelada.serie ? (ccBySerieMapProp[cfdiCancelada.serie] ?? null) : null;
    const conceptoCancelada = [
      cfdiCancelada.receptor?.nombre ?? 'CLIENTE NO IDENTIFICADO',
      `${cfdiCancelada.serie}-${cfdiCancelada.folio}`,
      '(factura cancelada, cobro real)',
    ].filter(Boolean).join(' / ');
    for (const fp of formasPagoRealCancelada) {
      const montoLineaCancelada = Math.round((Number(fp.monto) || 0) * 100) / 100;
      if (montoLineaCancelada <= 0) continue;
      const esEfectivoCancelada = (fp.claveSat ?? '').trim() === '01';
      movimientosResult.push({
        concepto:       conceptoCancelada,
        serie:          `${cfdiCancelada.serie}-${cfdiCancelada.folio}`,
        centroCosto:    ccCancelada?.clave ?? null,
        centroCostoId:  ccCancelada?.id    ?? null,
        cfdiUuid:       cfdiCancelada.uuid,
        cuentaId:       esEfectivoCancelada ? (cuentaMap[CODIGO_CUENTA_CAJA] ?? null) : (cuentaMap[CODIGO_CUENTA_BANCOS] ?? null),
        debe:           montoLineaCancelada,
        haber:          0,
        tipoOrigen:     'Venta',
        reglaNombre:    'FACTURA-CANCELADA-COBRO-REAL',
        formaPago:      (fp.claveSat ?? '').trim() || null,
        _cfdiInfo: {
          uuid: cfdiCancelada.uuid, tipo: cfdiCancelada.tipoDeComprobante, emisor: cfdiCancelada.emisor?.rfc,
          total: cfdiCancelada.total, fecha: cfdiCancelada.fecha, sinRegla: false, comparisonStatus: null,
        },
      });
    }
  }

  // Cobros reales (Efectivo/Tarjeta) de tickets SIN ninguna factura (ni
  // Global ni individual) — dinero real que el pipeline CFDI-driven no puede
  // representar porque no hay ningún CFDI al cual atarlo (ver
  // `_cobrosSinFacturaPorCentro`). Se inyecta como línea aparte (cfdiUuid:
  // null, mismo patrón que SF-RETIRO-EFECTIVO), sin Abono/IVA — confirmado
  // con el usuario 2026-08-20, caso real B0 11-ago $759.59.
  if (tipoCfdi === 'I' && centroCostoId && fechaInicio && fechaFin) {
    const cobrosSinFacturaProp = await _cobrosSinFacturaPorCentro({ rfc, centro: serieDelCentroProp, fechaInicio, fechaFin });
    const ccSinFacturaProp = serieDelCentroProp ? (ccBySerieMapProp[serieDelCentroProp] ?? null) : null;
    // Una línea POR TICKET (2026-08-27, confirmado con el usuario) — antes se
    // consolidaba todo en una sola línea por forma de pago, imposibilitando
    // mostrar el número de autorización real de Transferencia/Tarjeta (una
    // suma de varios depósitos no puede tener "un" número). `serieVentaTicket`/
    // `folioVentaTicket` deja que `bancoRealPorTicket`/`consolidarCargos`
    // (poliza.service.js) resuelvan el banco real y agrupen por autorización
    // exactamente igual que ya hacen para los tickets normales.
    for (const t of cobrosSinFacturaProp) {
      const cuentaDestinoSF = t.clave === '01' ? (cuentaMap[CODIGO_CUENTA_CAJA] ?? null) : (cuentaMap[CODIGO_CUENTA_BANCOS] ?? null);
      if (!cuentaDestinoSF || t.monto <= 0) continue;
      movimientosResult.push({
        concepto:      `${t.pendienteFactura ? 'Cobro pendiente de facturar' : t.enGlobal ? `Cobro en Factura Global ${t.enGlobal}` : 'Cobros sin factura'} / ${t.ventaSerie}-${t.ventaFolio}`,
        serie:         null,
        centroCosto:   ccSinFacturaProp?.clave ?? null,
        centroCostoId: ccSinFacturaProp?.id    ?? null,
        cfdiUuid:      null,
        cuentaId:      cuentaDestinoSF,
        debe:          t.monto,
        haber:         0,
        tipoOrigen:    'Venta',
        reglaNombre:   t.pendienteFactura ? ETIQUETA_COBRO_PENDIENTE_FACTURA : 'COBRO-SIN-FACTURA',
        ...(t.pendienteFactura ? { ventaFecha: t.diaCobro } : {}),
        formaPago:     t.clave,
        serieVentaTicket: t.ventaSerie,
        folioVentaTicket: t.ventaFolio,
      });
    }
  }

  // Saldo a favor usado el día real cuando la factura que lo consume se
  // timbra otro día (factura tardía) — ver `_sfUsadoAntesDeFacturarPorCentro`.
  // Misma forma que una línea normal de SF (`emitirLineaSF` en
  // cfdi-mapping.service.js): tipoOrigen/reglaNombre iguales para que
  // `_extraerCobrosSucursal` (poliza.service.js) la trate exactamente igual
  // (columna C = "SF", sin prefijo "Cobro de otra sucursal").
  let sfTardioProp = [];
  if (tipoCfdi === 'I' && centroCostoId && fechaInicio && fechaFin
      && cuentaMap[CODIGO_CUENTA_SALDO_FAVOR] && cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR]) {
    sfTardioProp = await _sfUsadoAntesDeFacturarPorCentro({ rfc, centro: serieDelCentroProp, fechaInicio, fechaFin });
    const ccSfTardioProp = serieDelCentroProp ? (ccBySerieMapProp[serieDelCentroProp] ?? null) : null;
    for (const d of sfTardioProp) {
      const subtotal = Math.round((d.monto / 1.16) * 100) / 100;
      const iva = Math.round((d.monto - subtotal) * 100) / 100;
      // Concepto: cliente y venta que GENERÓ el saldo (2026-09-24), no la consumidora.
      const referenciaVenta = [d.origenSerie, d.origenFolio].filter(Boolean).join('-')
        || [d.ventaSerie, d.ventaFolio].filter(Boolean).join('-') || null;
      const nombreOrigenTardio = await _nombreClienteVentaOrigen(rfc, d.origenSerie, d.origenFolio);
      const conceptoSfTardio = [nombreOrigenTardio ?? d.nombreCliente, referenciaVenta].filter(Boolean).join(' / ');
      const baseSfTardio = {
        concepto: conceptoSfTardio, serie: referenciaVenta,
        centroCosto: ccSfTardioProp?.clave ?? null, centroCostoId: ccSfTardioProp?.id ?? null,
        cfdiUuid: d.facturaUuid ?? null, cuentaFaltante: false,
        tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'SF', haber: 0,
      };
      movimientosResult.push({ ...baseSfTardio, cuentaId: cuentaMap[CODIGO_CUENTA_SALDO_FAVOR],    debe: subtotal });
      movimientosResult.push({ ...baseSfTardio, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR], debe: iva });
    }
  }

  // Saldo a favor usado (confirmado por el ERP) cuya factura consumidora
  // todavía no sincronizó en Mongo — ver `saldoFavorUsadoSinFactura` en
  // `_prefetchAjustesFacturaPropia`. Sin CFDI real no hay cliente ni UUID
  // confiables, así que se muestra solo con la referencia de la venta que
  // generó el saldo (serie-folio, auditable en cajas) — igual que el resto
  // de líneas de SF, pero sin nombre de cliente (confirmado con el usuario
  // 2026-09-18: mejor mostrarlo así que perderlo en silencio).
  if (tipoCfdi === 'I' && cuentaMap[CODIGO_CUENTA_SALDO_FAVOR] && cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR]) {
    const ccSinFacturaProp = serieDelCentroProp ? (ccBySerieMapProp[serieDelCentroProp] ?? null) : null;
    // Evita duplicar con `sfTardioProp` (arriba) en el caso borde donde AMBOS
    // aplicarían (factura tardía Y sin sincronizar a la vez): esa función ya
    // identifica cada uso por la venta CONSUMIDORA (`d.ventaSerie/ventaFolio`
    // ahí es la cuenta que USÓ el saldo, no la que lo generó) + monto.
    const yaCubiertoPorSfTardio = new Set(
      sfTardioProp.map(d => `${d.ventaSerie}|${d.ventaFolio}|${(Math.round((Number(d.monto) || 0) * 100) / 100).toFixed(2)}`),
    );
    for (const { detalle } of saldoFavorUsadoSinFacturaProp) {
      for (const d of (detalle ?? [])) {
        const monto = Math.abs(Number(d.monto) || 0);
        if (monto <= 0) continue;
        const dedupeKeySinFactura = `${d._consumidoraSerie}|${d._consumidoraFolio}|${monto.toFixed(2)}`;
        if (yaCubiertoPorSfTardio.has(dedupeKeySinFactura)) continue;
        const subtotalSF = Math.round((monto / 1.16) * 100) / 100;
        const ivaSF = Math.round((monto - subtotalSF) * 100) / 100;
        const referenciaVentaSF = [d.ventaSerie, d.ventaFolio].filter(Boolean).join('-')
          || [d.serieOrigen, d.folioOrigen].filter(Boolean).join('-') || null;
        const nombreOrigenSF = await _nombreClienteVentaOrigen(rfc, d.ventaSerie, d.ventaFolio);
        const baseSinFacturaProp = {
          concepto: [nombreOrigenSF, referenciaVentaSF].filter(Boolean).join(' / ') || referenciaVentaSF, serie: referenciaVentaSF,
          centroCosto: ccSinFacturaProp?.clave ?? null, centroCostoId: ccSinFacturaProp?.id ?? null,
          cfdiUuid: null, cuentaFaltante: false,
          tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'SF', haber: 0,
          // Origen oculto (generado y usado el mismo día, ver `devsOcultos`):
          // mismo trato que el uso con factura (`detalleOculto`) — sin esto el
          // Cargo quedaba visible mientras la generación ya salía neta.
          ...(devsOcultosSFProp.has(`${d.serieOrigen}|${d.folioOrigen}`)
            ? { tipoOrigen: 'Cobro Sucursal', reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO } : {}),
        };
        movimientosResult.push({ ...baseSinFacturaProp, cuentaId: cuentaMap[CODIGO_CUENTA_SALDO_FAVOR],    debe: subtotalSF });
        movimientosResult.push({ ...baseSinFacturaProp, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR], debe: ivaSF });
      }
    }
    // Puntos/Club Tuberos con el mismo hueco (factura consumidora sin
    // sincronizar) — se suma directo al acumulado de la sucursal; la línea
    // consolidada ya es genérica ("CLIENTE DE MOSTRADOR SUC. X"), así que no
    // necesita nada adicional del CFDI para mostrarse (ver `puntosUsadoSinFactura`
    // en `_prefetchAjustesFacturaPropia`).
    if (puntosUsadoSinFacturaProp > 0 && ccSinFacturaProp) {
      const prevPuntos = puntosAcumuladosProp.get(ccSinFacturaProp.id) ?? { monto: 0, centroCosto: ccSinFacturaProp };
      prevPuntos.monto = parseFloat((prevPuntos.monto + puntosUsadoSinFacturaProp).toFixed(2));
      puntosAcumuladosProp.set(ccSinFacturaProp.id, prevPuntos);
    }
  }

  // Puntos/Club Tuberos usados en el batch: UNA sola línea consolidada por
  // sucursal (no individual, a diferencia de Saldo a Favor — confirmado con
  // el usuario 2026-08-06, revirtió su decisión anterior sobre Puntos),
  // etiqueta genérica "CLIENTE DE MOSTRADOR SUC. X". `tipoOrigen:
  // TIPO_ORIGEN_CARGO_ESPECIAL` (mismo valor que usa cfdi-mapping.service.js
  // para SF) para que `_extraerCobrosSucursal` (poliza.service.js) la saque
  // del pipeline normal de consolidación — si no, `consolidarCargos` la
  // agruparía con otras líneas sin `formaPago` bajo "Depósitos consolidados"
  // genérico, perdiendo la etiqueta "PAGO"/el nombre de la sucursal.
  for (const { monto, centroCosto: ccPuntos } of puntosAcumuladosProp.values()) {
    if (monto <= 0 || !cuentaMap[CODIGO_CUENTA_CLUB_TUBEROS] || !cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR]) continue;
    const subtotal = Math.round((monto / 1.16) * 100) / 100;
    const iva = Math.round((monto - subtotal) * 100) / 100;
    const conceptoConsolidado = `CLIENTE DE MOSTRADOR SUC. ${ccPuntos?.sucursal ?? ccPuntos?.clave ?? ''}`.trim();
    const baseConsolidado = {
      concepto: conceptoConsolidado, centroCosto: ccPuntos?.clave ?? null, centroCostoId: ccPuntos?.id ?? null,
      haber: 0, cfdiUuid: null, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'PAGO',
    };
    movimientosResult.push({ ...baseConsolidado, cuentaId: cuentaMap[CODIGO_CUENTA_CLUB_TUBEROS] ?? null, debe: subtotal });
    movimientosResult.push({ ...baseConsolidado, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR] ?? null, debe: iva });
  }

  // Facturas PPD cobradas en otra sucursal cuya VENTA ORIGINAL no cae en el
  // lote de hoy (ej. factura del día 4, cobrada el día 10 — normal en PPD,
  // que por definición se cobra días/semanas después) — el Abono a Clientes
  // de arriba nunca corre para ellas porque ese loop solo recorre
  // `cfdiConRegla` (CFDIs del día que se está generando). Se resuelven aparte
  // (confirmado con el usuario 2026-08-04, HERROZINC I0-260700082: factura
  // del 04/07 cobrada en CEDIS el 10/07 — quedaba como asiento descuadrado,
  // Cargo a la cuenta puente sin su Abono a Clientes).
  const uuidsPPDManejadosProp = new Set(cfdiConRegla.map(({ cfdi: c }) => c.uuid?.toUpperCase()).filter(Boolean));
  const uuidsPPDOrfanosProp = [...facturasPPDCubiertas.keys()].filter(u => !uuidsPPDManejadosProp.has(u));
  if (uuidsPPDOrfanosProp.length) {
    const satOrfanosProp = await CFDI.find({ uuid: { $in: uuidsPPDOrfanosProp }, source: 'SAT' })
      .select('uuid tipoDeComprobante metodoPago formaPago fecha folio serie emisor receptor conceptos impuestos').lean();
    const erpOrfanosProp = await CFDI.find({ uuid: { $in: uuidsPPDOrfanosProp }, source: 'ERP' })
      .select('uuid formaPago metodoPago conceptos impuestos').lean();
    const erpOrfanosMapProp = Object.fromEntries(erpOrfanosProp.map(c => [c.uuid, c]));
    for (const cfdiOrfano of satOrfanosProp) {
      const erpOrf = erpOrfanosMapProp[cfdiOrfano.uuid];
      const cfdiFinalOrf = {
        ...cfdiOrfano,
        formaPago:  cfdiOrfano.formaPago  || erpOrf?.formaPago,
        metodoPago: cfdiOrfano.metodoPago || erpOrf?.metodoPago,
        conceptos:  erpOrf?.conceptos?.length ? erpOrf.conceptos : cfdiOrfano.conceptos,
        impuestos:  erpOrf?.impuestos ?? cfdiOrfano.impuestos,
      };
      const ruleOrfano = mappingSvc.findRuleInList(cfdiFinalOrf, rules);
      if (!ruleOrfano?.cuentaCargo) continue;
      let cuentaCargoIdOrfano = cuentaMap[ruleOrfano.cuentaCargo];
      if (!cuentaCargoIdOrfano) {
        const rowOrfano = await AccountPlan.findOne({ where: { codigo: ruleOrfano.cuentaCargo }, attributes: ['id'], raw: true });
        cuentaCargoIdOrfano = rowOrfano?.id ?? null;
        if (cuentaCargoIdOrfano) cuentaMap[ruleOrfano.cuentaCargo] = cuentaCargoIdOrfano;
      }
      if (!cuentaCargoIdOrfano) continue;
      const ppdCubiertaOrfano = facturasPPDCubiertas.get(cfdiOrfano.uuid.toUpperCase());
      const ccOrfano = cfdiFinalOrf.serie ? (ccBySerieMapProp[cfdiFinalOrf.serie] ?? null) : null;
      const serieCfdiOrfano = [cfdiFinalOrf.serie, cfdiFinalOrf.folio].filter(Boolean).join('-').slice(0, 25) || null;
      const conceptoOrfano = [cfdiFinalOrf.receptor?.nombre, serieCfdiOrfano].filter(Boolean).join(' / ');
      movimientosResult.push({
        cuentaId:      cuentaCargoIdOrfano,
        cuentaFaltante: false,
        concepto:      conceptoOrfano,
        debe:          0,
        haber:         ppdCubiertaOrfano.monto,
        serie:         serieCfdiOrfano,
        centroCosto:   ccOrfano?.clave ?? null,
        centroCostoId: ccOrfano?.id    ?? null,
        metodoPago:    'PPD',
        tipoOrigen:    'Cobro Sucursal',
        reglaNombre:   ppdCubiertaOrfano.reglaNombre,
        cfdiUuid:      cfdiOrfano.uuid,
      });
    }
  }

  movimientosResult.push(...movsPuente);

  // Cobros de series ajenas recibidos físicamente en ESTA sucursal (2026-08-15):
  // detectados directamente del endpoint ERP "por centro" — no requieren que la
  // sucursal vendedora genere primero y encole en CobroSucursalPendiente.
  // Para PUE: Cargo a Caja/Bancos (el ingreso real) + Abono a la misma cuenta
  // (contrapartida que cuadra contra la póliza de la sucursal vendedora).
  const _ccCobradora = serieDelCentroProp ? (ccBySerieMapProp[serieDelCentroProp] ?? null) : null;
  if (process.env.DEBUG_COS_TICKET) {
    console.warn(`[DEBUG_COS_GATE] serieDelCentroProp=${serieDelCentroProp} _ccCobradora=${JSON.stringify(_ccCobradora)} cobrosCobradoraDirectaProp.length=${cobrosCobradoraDirectaProp.length}`);
  }
  if (cobrosCobradoraDirectaProp.length > 0 && _ccCobradora) {
    const cuentaCajaIdDir   = cuentaMap[CODIGO_CUENTA_CAJA]   ?? null;
    const cuentaBancosIdDir = cuentaMap[CODIGO_CUENTA_BANCOS] ?? null;
    // Cobros que la cola CobroSucursalPendiente ya procesó (vendedora generó
    // primero y encoló el dato para la cobradora). Deduplica por UUID del CFDI:
    // el UUID es la clave SAT universal y está en la cola (cfdiUuid del vendedor)
    // y en MongoDB (consultado más arriba en _prefetchAjustesFacturaPropia).
    // El folioOrigen del ERP sirve de fallback por si el UUID no está disponible.
    // NOTE: series/folios NO son confiables como clave de dedup porque el queue
    // usa serieFolioTicket="serieVenta-folioVenta" (número interno de ticket) y
    // cobrosCobradoraDirecta usa claveFac="serieFactura|folioFactura" (folio SAT)
    // — son sistemas de numeración distintos (bug confirmado 2026-08-15).
    const _uuidsYaEnPuente = new Set(
      movsPuente
        .filter(m => m.tipoOrigen === 'Cobro Sucursal' && m.cfdiUuid)
        .map(m => m.cfdiUuid.toUpperCase()),
    );
    const _foliosYaEnPuente = new Set(
      movsPuente.filter(m => m.tipoOrigen === 'Cobro Sucursal' && m.folio != null).map(m => String(m.folio)),
    );
    for (const { claveSat, monto, claveFac, serFolTicket, nombre, folioOrigen, cfdiUuid } of cobrosCobradoraDirectaProp) {
      const esEfe     = claveSat === '01';
      const cuentaDir = esEfe ? cuentaCajaIdDir : cuentaBancosIdDir;
      if (!cuentaDir || monto <= 0) continue;
      // Concepto: SIEMPRE el documento relacionado (serieVenta-folioVenta,
      // "serie y folio interno" auditable en cajas) — nunca serieFactura/
      // folioFactura (`claveFac`, que solo sirve para resolver el CFDI en
      // Mongo). Mostrar el folio de factura llevaba a buscar un ticket
      // equivocado en Kore (confirmado con el usuario 2026-08-17).
      const _serFol = serFolTicket || (claveFac ?? '');
      const _esDebug = process.env.DEBUG_COS_TICKET && serFolTicket && serFolTicket.includes(process.env.DEBUG_COS_TICKET);
      // Saltar si la cola ya tiene este cobro — el DEBE+HABER de cobradora
      // ya lo generó `construirMovimientosPuente` (en movsPuente arriba).
      // Incluirlo aquí también inflaría el consolidado por partida doble
      // (bug real: Hidalgo EFECTIVO $215k vs $147k esperado, 2026-08-15).
      if (cfdiUuid && _uuidsYaEnPuente.has(cfdiUuid.toUpperCase())) {
        if (_esDebug) console.warn(`[DEBUG_COS_SKIP] saltado por _uuidsYaEnPuente cfdiUuid=${cfdiUuid}`);
        continue;
      }
      if (folioOrigen != null && _foliosYaEnPuente.has(String(folioOrigen))) {
        if (_esDebug) console.warn(`[DEBUG_COS_SKIP] saltado por _foliosYaEnPuente folioOrigen=${folioOrigen}`);
        continue;
      }
      if (_esDebug) console.warn(`[DEBUG_COS_OK] serFolTicket=${serFolTicket} monto=${monto} cuentaDir=${cuentaDir} cfdiUuid=${cfdiUuid} nombre=${nombre}`);
      const _concepto = nombre ? `${nombre} / ${_serFol}` : _serFol;
      const baseDir = {
        concepto:      _concepto.slice(0, 255) || 'Cobro Suc. Ajena',
        centroCosto:   _ccCobradora.clave ?? null,
        centroCostoId: _ccCobradora.id    ?? null,
        // NUNCA el literal 'COS' (bug real 2026-09-03, caso M0-260900018:
        // `_extraerCobrosSucursal` en poliza.service.js arma la columna C
        // como "COS-${reglaNombre}" -- con reglaNombre='COS' salía
        // literalmente "COS-COS" en vez de "COS-EFECTIVO"/"COS-TARJETA".
        // Mismo mapeo que `LABEL_FORMA_PAGO_CONSOLIDADO` (poliza.service.js).
        reglaNombre:   esEfe ? 'EFECTIVO' : (claveSat === '04' || claveSat === '28') ? 'TARJETA' : null,
        formaPago:     claveSat || null,
      };
      // DEBE: Cargo a Caja/Bancos — cash físico recibido aquí de otra sucursal
      // → SIEMPRE va al consolidado ("Depósitos consolidados") para su depósito.
      // `cfdiUuid` se conserva SIEMPRE (2026-09-04, antes solo para Efectivo):
      // `consolidarCargos` lo necesita para resolver el depósito bancario real
      // (`verdadBancaria`/`bancoRealPorTicket`) y así mostrar el número de
      // autorización/referencia real en Tarjeta/Transferencia — sin él, la
      // línea caía anónima dentro de "Depósitos consolidados" (caso real
      // Reforma 1-sep, $188,232.29/$226,990.18/$74,596.32 sin cliente ni
      // referencia). El riesgo que esto evitaba antes (arrastrar por error
      // esta línea junto con una porción Efectivo del mismo ticket, mismo
      // uuid) ahora se resuelve en `_extraerCobrosSucursal`
      // (`_cuentasCobradasPorSucursalPorUuid`, poliza.service.js), que exige
      // TAMBIÉN la misma cuenta — la cuenta puente del Abono de Tarjeta/
      // Transferencia (ver abajo) nunca coincide con la cuenta de banco real
      // de este Cargo, así que nunca calificará para ese emparejamiento.
      movimientosResult.push({ ...baseDir, cuentaId: cuentaDir, cfdiUuid: cfdiUuid ?? null, tipoOrigen: 'Venta', debe: monto, haber: 0 });
      // HABER (contrapartida): Efectivo SÍ puede transferirse físicamente
      // entre sucursales, así que su Abono va a la MISMA cuenta (con el mismo
      // cfdiUuid, para que `_extraerCobrosSucursal` empareje y saque AMBAS
      // líneas del consolidado — el efectivo termina donde lo requiera la
      // sucursal vendedora, no se queda aquí). Tarjeta/Transferencia NUNCA se
      // pueden "mover" — el banco ya depositó en la cuenta de ESTA sucursal
      // sin importar quién facturó, así que su Abono va a la cuenta puente
      // (2103040001, deuda con la sucursal vendedora) — para que el Cargo de
      // arriba NO se empareje/extraiga y sí cuente en el consolidado de
      // Tarjeta (confirmado con el usuario 2026-08-19, caso real CONSTRUCASA
      // 13-ago: el corte de caja de Tarjeta cierra exacto contra el bruto sin
      // excluir cruces, a diferencia de Efectivo) sigue sin cfdiUuid: no lo
      // necesita (nunca se resuelve contra `verdadBancaria`) y así tampoco
      // arriesga que el emparejador la use por error como si fuera un HABER
      // en la cuenta real.
      if (esEfe) {
        movimientosResult.push({ ...baseDir, cuentaId: cuentaDir, cfdiUuid: cfdiUuid ?? null, tipoOrigen: 'Cobro Sucursal', debe: 0, haber: monto });
      } else {
        // Concepto deliberadamente DISTINTO al del Cargo (arriba): el
        // emparejador de `_extraerCobrosSucursal` también empareja pares sin
        // cfdiUuid por concepto+monto idénticos (caso "pendiente por
        // facturar") — si el concepto fuera el mismo, esta línea volvería a
        // arrastrar el Cargo de Tarjeta fuera del consolidado por esa otra vía.
        movimientosResult.push({
          ...baseDir, cuentaId: cuentaMap[CODIGO_CUENTA_PUENTE_SUCURSALES] ?? null,
          concepto: `${baseDir.concepto} (cruce sucursal)`.slice(0, 255),
          cfdiUuid: null, tipoOrigen: 'Cobro Sucursal', debe: 0, haber: monto,
        });
      }
    }
  }

  // Reversión de originales cancelados-con-sustitución del mismo periodo (ver
  // `sustitutosMismoPeriodoProp`/`cfdisOriginalesCanceladosProp` arriba): ya
  // se generó su asiento normal (como si estuviera vigente, junto con el
  // resto del batch); aquí se agrega el asiento contrario (debe/haber
  // invertidos) que lo cancela — confirmado con el usuario 2026-08-13.
  if (sustitutosMismoPeriodoProp.length) {
    const uuidsOriginalesMismoPeriodoProp = new Set(sustitutosMismoPeriodoProp.flatMap(s => s.sustituyeA));
    const reversionesProp = movimientosResult
      .filter(m => m.cfdiUuid && uuidsOriginalesMismoPeriodoProp.has(m.cfdiUuid.toUpperCase()))
      .map(m => ({
        ...m,
        debe:        m.haber,
        haber:       m.debe,
        tipoOrigen:  'Cancelación por Sustitución',
        reglaNombre: `Reversión — ${m.reglaNombre ?? ''}`.trim(),
      }));
    movimientosResult.push(...reversionesProp);
  }

  // 4. Construir propuesta (no guardada)
  // Si se generó para un día específico (fechaInicio), el encabezado debe
  // mostrar ESE día, no la fecha en la que se corrió la generación — si no,
  // una póliza del 1 de mayo mostraría en el encabezado la fecha de hoy.
  const fecha = fechaInicio ? new Date(`${fechaInicio}T12:00:00.000Z`) : new Date();
  const mesStr = String(periodo).padStart(2, '0');

  // ── Obs 4: detectar facturas PPD con tipoRelacion='07' que deberían ser PUE ──
  // Cuando el anticipo cubre el 100%, la factura final debe emitirse como PUE.
  // Si llega como PPD, el asiento queda incompleto (IVA en Por Trasladar en lugar de Trasladado).
  const ppd07 = cfdisSinPolizaFinal.filter(c =>
    c.tipoDeComprobante === 'I' &&
    c.metodoPago === 'PPD' &&
    c.cfdiRelacionados?.some(r => r.tipoRelacion === '07')
  );

  // Recopilar diagnóstico de CFDIs sin regla para incluir en advertencias
  const _sinReglaInfo = cfdiConRegla
    .filter(({ rule }) => !rule)
    .slice(0, 5)
    .map(({ cfdi: c }) => {
      const tasaDetectada = c.tipoDeComprobante === 'P' ? mappingSvc.detectTasaIva(c) : undefined;
      return (
        `${c.uuid?.slice(0, 8)}… tipo=${c.tipoDeComprobante} método=${c.metodoPago || '—'} ` +
        `forma=${c.formaPago || '—'} emisor=${c.emisor?.rfc || '—'}` +
        (tasaDetectada !== undefined ? ` tasaIva=${tasaDetectada ?? 'null (sin datos de tasa — descarga XML)'}` : '')
      );
    });

  const advertencias = [];
  _avisoNcsAnticipoYaAplicadas(advertencias, ncsAnticipoYaAplicadasProp);
  if (anticiposACobranzaProp.length) {
    advertencias.push(`ℹ ${anticiposACobranzaProp.length} anticipo(s) que salieron del sobrante de un depósito de cobranza (cuentas PPD con complemento) no se registran aquí: van en la póliza de Cobranza — ${anticiposACobranzaProp.join(', ')}`);
  }
  const _ncFusionadasProp = cfdisConNCSinReversionProp.length - cfdisSinPolizaFinalFiltrado.length;
  if (_ncFusionadasProp > 0) {
    advertencias.push(`${_ncFusionadasProp} Nota(s) de Crédito fusionada(s) en esta póliza de Ingreso (devoluciones/descuentos/bonificaciones/anticipos relacionados)`);
  }
  if (sinRegla > 0) {
    advertencias.push(`${sinRegla} CFDI(s) sin regla de mapeo — las cuentas deben asignarse manualmente`);
    for (const info of _sinReglaInfo) advertencias.push(`  • ${info}`);
    if (sinRegla > 5) advertencias.push(`  … y ${sinRegla - 5} más`);
  }
  if (ppd07.length > 0) {
    advertencias.push(
      `⚠ ${ppd07.length} factura(s) PPD con tipoRelacion='07' (aplicación de anticipo): ` +
      `verificar si el anticipo cubre el 100% — en ese caso debió emitirse como PUE. ` +
      `Folios: ${ppd07.map(c => [c.serie, c.folio].filter(Boolean).join('-')).slice(0, 5).join(', ')}` +
      (ppd07.length > 5 ? ` y ${ppd07.length - 5} más` : ''),
    );
  }
  // Sustitutos excluidos automáticamente por riesgo de doble conteo — ver
  // _particionarSustitutosPorRiesgo. Los "normales" (sin riesgo detectado) no
  // generan advertencia: se contabilizan igual que cualquier otro CFDI.
  if (sustitutosProp.length) {
    advertencias.push(
      `⚠ ${sustitutosProp.length} CFDI(s) sustituto(s) excluido(s) automáticamente de esta póliza por riesgo de doble conteo — revisa la lista "sustitutos" antes de incorporarlos manualmente`,
    );
    for (const s of sustitutosProp.slice(0, 5)) {
      const motivoTxt = s.motivo === 'ya_contabilizado_en_numo'
        ? 'el original ya tiene póliza contabilizada en Numo'
        : `el original es de un periodo anterior (${s.originales.map(o => `${o.periodo ?? '?'}/${o.ejercicio ?? '?'}`).join(', ')})`;
      advertencias.push(`  • ${s.uuid?.slice(0, 8)}… sustituye a ${s.sustituyeA.map(u => u.slice(0, 8)).join(', ')}… — ${motivoTxt}`);
    }
    if (sustitutosProp.length > 5) advertencias.push(`  … y ${sustitutosProp.length - 5} más`);
  }
  // Sustitutos del MISMO periodo: se contabilizaron automático (original con
  // su asiento + reversión, sustituto normal) — solo informativo, no hace
  // falta revisión manual.
  if (sustitutosMismoPeriodoProp.length) {
    advertencias.push(
      `ℹ ${sustitutosMismoPeriodoProp.length} cancelación(es) con sustitución del mismo periodo contabilizada(s) automático (original + asiento de reversión, sustituto normal)`,
    );
  }
  // Tickets de cajas con cobro real pero sin ninguna factura ligada — hoja
  // aparte "por facturar" (ver `_detectarPendientesPorFacturar`), nunca se
  // suman a `movimientos` (confirmado con el usuario 2026-08-04).
  if (pendientesPorFacturarProp.length) {
    const totalPendiente = pendientesPorFacturarProp.reduce((s, p) => s + p.monto, 0);
    advertencias.push(
      `⚠ ${pendientesPorFacturarProp.length} ticket(s) de cajas cobrados este día por $${totalPendiente.toFixed(2)} ` +
      `SIN ninguna factura ligada — ver "pendientesPorFacturar" (no se incluyen en la póliza).`,
    );
  }

  return {
    tipo:       tipoPropuesta,
    fecha:      fecha.toISOString().slice(0, 10),
    // Mismo fix que totalCfdis: con centroCostoId, cfdisSinPoliza.length sigue
    // siendo el total del periodo completo (antes del filtro por sucursal).
    concepto:   tipoPropuesta === 'I'
      ? _construirConceptoIngresoBase({ centroCostoId, ccBySerieMap: ccBySerieMapProp, fechaInicio, fechaFin, ejercicio, periodo })
      : `CFDIs ${mesStr}/${ejercicio} — ${(centroCostoId ? cfdisSinPolizaFinalFiltrado.length : cfdisSinPoliza.length)} comprobante(s)`,
    ejercicio:  Number(ejercicio),
    periodo:    Number(periodo),
    rfc,
    movimientos: _deduplicarSFRedundante(movimientosResult),
    sustitutos: sustitutosProp,
    // Hoja aparte: tickets con cobro real sin factura ligada — ver comentario
    // arriba y `_detectarPendientesPorFacturar` en cobros-sucursal-puente.service.js.
    pendientesPorFacturar: pendientesPorFacturarProp,
    depositosEfectivoNoConciliados: depositosEfectivoProp,
    // Hoja aparte: SF aplicado a una venta consumidora que sigue PPD/POR
    // FACTURAR en /cuentas-pendientes — ver comentario en
    // `_prefetchAjustesFacturaPropia`.
    movimientosPpdPorFacturar: movimientosPpdPorFacturarProp,
    _meta: {
      totalCfdis:   cfdisSinPoliza.length,
      sinRegla,
      advertencias,
    },
  };
}

// Mismo criterio que userLabel() en poliza.service.js (create() manual) —
// duplicado aquí en vez de importar para no crear una dependencia cruzada
// entre ambos servicios de pólizas.
function _userLabel(user) {
  return user?.nombre || user?.email || String(user?.dbId ?? 'sistema');
}

/**
 * Procesa los CFDIs vigentes del periodo y guarda la póliza directamente
 * como borrador en PostgreSQL. Útil cuando el volumen es demasiado grande
 * para devolver al frontend (>500 CFDIs).
 *
 * `user` (2026-09-21, pedido explícito del usuario): quién generó esta
 * póliza vía este flujo automático — antes `creadoPor` siempre quedaba
 * vacío aquí (a diferencia de poliza.service.js#create, el alta manual, que
 * sí lo guardaba), dando la falsa impresión de que era un proceso
 * desatendido cuando en realidad SIEMPRE lo dispara un usuario real desde
 * la UI (no existe ningún cron que llame a esta función).
 *
 * Devuelve: { polizaId, totalCfdis, sinRegla, advertencias }
 */
// Candado en memoria (2026-09-22, pedido explícito del usuario): evita que
// la MISMA póliza (rfc+tipo+ejercicio/periodo+sucursal+rango de fechas) se
// dispare dos veces en paralelo -- el riesgo real no es que un usuario le dé
// doble clic, es que dos personas distintas (o la misma en dos pestañas)
// generen la póliza de la misma sucursal/día al mismo tiempo: folios
// chocados, o el mismo Saldo a Favor marcándose "usado" dos veces si ambos
// procesos lo leen antes de que el primero termine de guardar. Vive en
// memoria del proceso (no en BD) -- si el servidor se reinicia a medio
// camino, el candado se limpia solo (no hace falta un TTL/staleness aparte).
// `generarYGuardarPorSucursal`/`PorDia`/`PorSucursalYDia` llaman a esta
// función internamente por cada sucursal/día, así que este único candado
// cubre las 4 rutas de generación sin duplicar lógica. Cobranza (tipoCfdi='P')
// delega a otro módulo (cobranza-poliza-generator.service.js) y NO pasa por
// acá -- fuera de alcance de este pedido puntual.
const _generacionesEnCurso = new Set();

function _claveGeneracion({ rfc, tipoCfdi, ejercicio, periodo, centroCostoId, fechaInicio, fechaFin }) {
  // Normalizada (2026-12-15): número o texto y fechaFin omitida = misma póliza.
  const t = v => String(v ?? '').trim();
  return [t(rfc).toUpperCase(), t(tipoCfdi), Number(ejercicio) || t(ejercicio), Number(periodo) || t(periodo),
    centroCostoId == null || centroCostoId === '' ? 'todas' : t(centroCostoId), t(fechaInicio), t(fechaFin || fechaInicio)].join('|');
}

const candadoCompartido = require('./poliza-candado');

/** Mensaje cuando la misma póliza ya se está generando (en este u otro proceso). */
function _mensajeEnCurso(ocupadoPor) {
  if (!ocupadoPor) return 'Ya se está generando esta póliza (misma sucursal y fecha) — espera a que termine antes de intentar de nuevo.';
  const hora = new Date(ocupadoPor.desde).toLocaleTimeString('es-MX', { timeZone: 'America/Mexico_City', hour: '2-digit', minute: '2-digit' });
  return `Esta póliza (misma sucursal y fecha) ya se está generando${ocupadoPor.usuario ? ` por ${ocupadoPor.usuario}` : ''} desde las ${hora}. `
    + 'Espera a que termine: aparecerá en la lista de pólizas.';
}

// Tiempos por fase de la generación (solo log, no cambia la póliza) — para
// ubicar qué parte hace lenta la póliza de Ingreso antes de optimizar
// (pedido por el usuario 2026-10-08). Una línea `[PolizaTiempos]` por póliza.
function _crearMedidorFases() {
  const inicio = Date.now();
  let ultimo = inicio;
  const fases = [];
  const erpAntes = fotoEstadisticasErp();
  return {
    marca(nombre) {
      const ahora = Date.now();
      fases.push(`${nombre} ${((ahora - ultimo) / 1000).toFixed(1)}s`);
      ultimo = ahora;
    },
    resumen() {
      // Llamadas reales al ERP durante esta póliza (si se generan varias en
      // paralelo, se mezclan las de las demás — para medir, generar una a la vez).
      const erp = [...fotoEstadisticasErp()]
        .map(([k, v]) => ({ k, n: v.n - (erpAntes.get(k)?.n ?? 0), ms: v.ms - (erpAntes.get(k)?.ms ?? 0) }))
        .filter(e => e.n > 0)
        .sort((a, b) => b.ms - a.ms)
        .map(e => `${e.k} ${e.n}× ${(e.ms / 1000).toFixed(1)}s`);
      return `total ${((Date.now() - inicio) / 1000).toFixed(1)}s | ${fases.join(' · ')} | ERP: ${erp.join(' · ') || 'ninguna'}`;
    },
  };
}

async function generarYGuardar(params) {
  const clave = _claveGeneracion(params);
  if (_generacionesEnCurso.has(clave)) {
    throw new ConflictError(_mensajeEnCurso(null));
  }
  // Candado compartido entre los procesos del cluster (2026-12-15, REFORMA 14-dic generada 2 veces).
  // Si Mongo falla, se sigue solo con el de memoria (como antes) para no bloquear la generación.
  let compartido = null;
  try {
    compartido = await candadoCompartido.tomar(clave, params.user ? _userLabel(params.user) : null);
  } catch (err) {
    const { logger } = require('../../../shared/utils/logger');
    logger.warn(`[Poliza] candado compartido no disponible (${err.message}); solo candado en memoria`);
  }
  if (compartido && !compartido.soltar) throw new ConflictError(_mensajeEnCurso(compartido.ocupadoPor));
  _generacionesEnCurso.add(clave);
  const medidor = params.tipoCfdi === 'P' ? null : _crearMedidorFases();
  let resultadoLog = 'ok';
  try {
    return await _generarYGuardarCore({ ...params, _medidor: medidor });
  } catch (err) {
    resultadoLog = `error: ${err.message}`;
    throw err;
  } finally {
    _generacionesEnCurso.delete(clave);
    if (compartido?.soltar) await compartido.soltar();
    if (medidor) {
      const { logger } = require('../../../shared/utils/logger');
      const { tipoCfdi, centroCostoId, fechaInicio, fechaFin } = params;
      const dias = fechaInicio ? (fechaInicio === fechaFin ? fechaInicio : `${fechaInicio}..${fechaFin}`) : 'periodo';
      logger.info(`[PolizaTiempos] tipo=${tipoCfdi} centro=${centroCostoId ?? 'todos'} dia=${dias} ${resultadoLog} | ${medidor.resumen()}`);
    }
  }
}

// ── Actualizar (regenerar) una póliza de Ingreso ya generada ────────────────
// Pedido del usuario 2026-11-09 (reporte "NO REGISTRADOS COMPAQ"): CEDIS
// factura con la fecha de la venta pero timbra 1–3 días después, así que la
// factura llega del SAT cuando la póliza de ese día ya se generó y queda
// fuera. "Actualizar" cancela la póliza (solo borrador) y la genera de nuevo
// con la MISMA sucursal y día, ya con todo lo que hay hoy en NUMO. Si la
// generación nueva falla, la anterior se restaura a borrador.
// La póliza no guarda centroCostoId ni rango: se leen del concepto que arma
// `_construirConceptoIngresoBase` ("Ingresos por Ventas Suc. X Día: dd/mm/aaaa[ al dd/mm/aaaa]").
const RE_CONCEPTO_INGRESO = /^Ingresos por Ventas Suc\. (.+?) Día: (\d{2})\/(\d{2})\/(\d{4})(?: al (\d{2})\/(\d{2})\/(\d{4}))?\s*$/;

async function _parametrosRegeneracionIngreso(poliza) {
  const m = RE_CONCEPTO_INGRESO.exec(String(poliza.concepto ?? '').trim());
  if (!m) {
    throw new BadRequestError('No se puede actualizar: el concepto de la póliza no dice la sucursal y el día (¿se editó a mano?). Genérala de nuevo desde "Generar".');
  }
  const sucursal    = m[1].trim();
  const fechaInicio = `${m[4]}-${m[3]}-${m[2]}`;
  const fechaFin    = m[5] ? `${m[7]}-${m[6]}-${m[5]}` : fechaInicio;
  const ccBySerieMap = await centrosSvc.resolveBySerieMap();
  const norm = (x) => String(x ?? '').trim().toLowerCase();
  const centro = Object.values(ccBySerieMap).find(c => norm(c.sucursal) === norm(sucursal));
  if (!centro) throw new BadRequestError(`No se encontró la sucursal "${sucursal}" del concepto de la póliza.`);
  return { centroCostoId: centro.id, sucursal: centro.sucursal, fechaInicio, fechaFin };
}

// Cobranza (2026-11-12, pedido del usuario): una sola póliza por día para
// TODAS las sucursales, tipo 'D', concepto de `_construirConceptoCobranza`
// ("Ingresos por Cobranza del Día: dd/mm/aaaa[ al dd/mm/aaaa]").
const RE_CONCEPTO_COBRANZA = /^Ingresos por Cobranza del Día: (\d{2})\/(\d{2})\/(\d{4})(?: al (\d{2})\/(\d{2})\/(\d{4}))?\s*$/;

/** Parámetros para volver a generar una póliza de Ingreso (I) o de Cobranza (D). */
async function _parametrosRegeneracion(poliza) {
  if (poliza.tipo === 'I') {
    return { ...(await _parametrosRegeneracionIngreso(poliza)), tipoCfdi: 'I', tipoPropuesta: 'I' };
  }
  const m = RE_CONCEPTO_COBRANZA.exec(String(poliza.concepto ?? '').trim());
  if (poliza.tipo !== 'D' || !m) {
    throw new BadRequestError('Solo se pueden actualizar pólizas de Ingreso o de Cobranza');
  }
  const fechaInicio = `${m[3]}-${m[2]}-${m[1]}`;
  const fechaFin    = m[4] ? `${m[6]}-${m[5]}-${m[4]}` : fechaInicio;
  return { tipoCfdi: 'P', tipoPropuesta: 'D', centroCostoId: null, sucursal: 'Todas las sucursales', fechaInicio, fechaFin };
}

async function _uuidsDePoliza(polizaId) {
  const rows = await PolizaMovimiento.findAll({
    where: { polizaId, cfdiUuid: { [Op.ne]: null } }, attributes: ['cfdiUuid'], raw: true,
  });
  return new Set(rows.map(r => r.cfdiUuid));
}

// ── Aviso "faltan CFDIs" (2026-11-09) ───────────────────────────────────────
// Por cada póliza de Ingreso (no cancelada) cuenta las facturas/NC del SAT de
// su MISMA sucursal y día (fecha efectiva, igual que la generación) que:
//   - están vigentes,
//   - llegaron a NUMO DESPUÉS de generar la póliza (createdAt de la copia SAT),
//   - no están en ninguna póliza no cancelada,
//   - no son sustitutos (tipoRelacion 04: la generación siempre los excluye).
// Solo "llegaron después" para que el aviso desaparezca al actualizar y no
// marque para siempre algo que la generación deja fuera a propósito (sin regla…).
async function facturasTardiasDePolizas(polizaIds) {
  const ids = [...new Set((polizaIds || []).map(Number).filter(Number.isFinite))].slice(0, 100);
  if (!ids.length) return {};
  const polizas = await Poliza.findAll({
    where: { id: { [Op.in]: ids }, tipo: 'I', estado: { [Op.ne]: 'cancelada' } },
    attributes: ['id', 'rfc', 'ejercicio', 'periodo', 'concepto', 'createdAt'],
  });
  const ccBySerieMap = await centrosSvc.resolveBySerieMap();
  const cacheDia = new Map(); // rfc|ejercicio|periodo|ini|fin → Set uuids (I + E)
  const resultado = {};

  for (const p of polizas) {
    let params;
    try { params = await _parametrosRegeneracionIngreso(p); } catch (_) { continue; }
    const k = [p.rfc, p.ejercicio, p.periodo, params.fechaInicio, params.fechaFin].join('|');
    if (!cacheDia.has(k)) {
      const base = { rfc: p.rfc, ejercicio: p.ejercicio, periodo: p.periodo, fechaInicio: params.fechaInicio, fechaFin: params.fechaFin };
      const [ingresos, egresos] = await Promise.all([
        _uuidsPorFechaEfectiva({ ...base, tipoCfdi: 'I' }),
        _uuidsPorFechaEfectiva({ ...base, tipoCfdi: 'E' }),
      ]);
      cacheDia.set(k, [...ingresos, ...egresos]);
    }
    const uuidsDia = cacheDia.get(k);
    if (!uuidsDia.length) continue;

    let candidatos = (await CFDI.find({
      uuid: { $in: uuidsDia }, source: 'SAT', satStatus: 'Vigente', isActive: true,
      'emisor.rfc': p.rfc, createdAt: { $gt: p.createdAt },
    }).select('uuid serie folio total tipoDeComprobante cfdiRelacionados createdAt').lean())
      .filter(c => String(ccBySerieMap[c.serie]?.id ?? '') === String(params.centroCostoId))
      .filter(c => !(c.cfdiRelacionados || []).some(r => String(r?.tipoRelacion ?? '') === '04'));
    if (!candidatos.length) continue;

    // NC (E): solo las que la generación por día SÍ fusiona a la póliza de
    // Ingreso — mismo criterio que `_fetchNotasCreditoParaFusion` (rama por
    // día): tipoRelacion 01/03 en SAT, o en el ERP indicador de serie
    // (BON/BCT/CANCELACION…) o anticipo (tipoOrigen 'Egreso' / relación 07).
    // Las demás nunca entrarían y el aviso no se quitaría al actualizar.
    const ncsCand = candidatos.filter(c => c.tipoDeComprobante === 'E');
    let ncsFusionables = new Set();
    if (ncsCand.length) {
      const porSat = ncsCand.filter(c => (c.cfdiRelacionados || []).some(r => r?.tipoRelacion === '01' || r?.tipoRelacion === '03'));
      const erp = await CFDI.find({
        uuid: { $in: ncsCand.map(c => c.uuid) }, source: 'ERP',
        $or: [
          { 'documentosRelacionados.Serie': { $in: SERIES_FUSION_NC } },
          { tipoOrigen: 'Egreso' },
          { 'cfdiRelacionados.tipoRelacion': '07' },
        ],
      }).select('uuid').lean();
      ncsFusionables = new Set([...porSat.map(c => c.uuid), ...erp.map(c => c.uuid)]);
    }
    candidatos = candidatos.filter(c => c.tipoDeComprobante !== 'E' || ncsFusionables.has(c.uuid));
    if (!candidatos.length) continue;

    const usados = new Set((await PolizaMovimiento.findAll({
      where: { cfdiUuid: { [Op.in]: candidatos.map(c => c.uuid) } },
      attributes: ['cfdiUuid'],
      include: [{ model: Poliza, as: 'poliza', attributes: [], where: { estado: { [Op.ne]: 'cancelada' } }, required: true }],
      raw: true,
    })).map(r => r.cfdiUuid));
    const faltan = candidatos.filter(c => !usados.has(c.uuid));
    if (!faltan.length) continue;

    resultado[p.id] = {
      total: faltan.length,
      facturas: faltan
        .sort((a, b) => String(a.folio).localeCompare(String(b.folio)))
        .map(c => ({
          uuid: c.uuid, serieFolio: [c.serie, c.folio].filter(Boolean).join('-'),
          tipo: c.tipoDeComprobante, total: c.total, llegoEn: c.createdAt,
        })),
    };
  }
  return resultado;
}

// Una sola actualización a la vez (pedido del usuario 2026-11-09): mientras
// una corre, las demás se rechazan (el front también bloquea los botones).
let _regeneracionEnCurso = null;

async function regenerarPolizaIngreso(polizaId, user) {
  if (_regeneracionEnCurso != null) {
    throw new ConflictError('Ya se está actualizando otra póliza — espera a que termine.');
  }
  _regeneracionEnCurso = polizaId;
  try {
    return await _regenerarPolizaIngresoCore(polizaId, user);
  } finally {
    _regeneracionEnCurso = null;
  }
}

async function _regenerarPolizaIngresoCore(polizaId, user) {
  const polizaService = require('../polizas/poliza.service');
  const poliza = await Poliza.findByPk(polizaId);
  if (!poliza) throw new BadRequestError('Póliza no encontrada');
  if (poliza.estado === 'cancelada') throw new BadRequestError('La póliza está cancelada');
  if (poliza.estado !== 'borrador') {
    throw new BadRequestError('La póliza está contabilizada: revírtela a borrador antes de actualizarla');
  }
  const params = await _parametrosRegeneracion(poliza);
  const clave = _claveGeneracion({
    rfc: poliza.rfc, tipoCfdi: params.tipoCfdi, ejercicio: poliza.ejercicio, periodo: poliza.periodo,
    centroCostoId: params.centroCostoId, fechaInicio: params.fechaInicio, fechaFin: params.fechaFin,
  });
  if (_generacionesEnCurso.has(clave)) {
    throw new ConflictError(_mensajeEnCurso(null));
  }
  // Otro proceso del cluster generando la misma póliza: no cancelar la actual (2026-12-15).
  const enOtro = await candadoCompartido.ocupado(clave).catch(() => null);
  if (enOtro) throw new ConflictError(_mensajeEnCurso(enOtro));

  const uuidsAntes = await _uuidsDePoliza(poliza.id);
  const anterior = {
    id: poliza.id, numero: poliza.numero,
    contpaqFolioContado: poliza.contpaqFolioContado ?? null,
    contpaqFolioCredito: poliza.contpaqFolioCredito ?? null,
  };

  await polizaService.cancel(poliza.id, user, params.tipoCfdi === 'P'
    ? 'Actualizada: se generó de nuevo con los complementos de pago que llegaron después'
    : 'Actualizada: se generó de nuevo con las facturas que llegaron después');

  let res;
  try {
    res = await generarYGuardar({
      rfc: poliza.rfc, ejercicio: poliza.ejercicio, periodo: poliza.periodo,
      tipoCfdi: params.tipoCfdi, tipoPropuesta: params.tipoPropuesta,
      centroCostoId: params.centroCostoId, fechaInicio: params.fechaInicio, fechaFin: params.fechaFin,
      user,
    });
  } catch (err) {
    // Restaurar la anterior tal cual estaba — el día no debe quedarse sin póliza.
    await Poliza.update(
      { estado: 'borrador', canceladoPor: null, canceladaAt: null, motivoCancelacion: null },
      { where: { id: anterior.id } },
    );
    throw err;
  }

  // Quién generó la actualización (queda en la póliza nueva y en la bitácora).
  await Poliza.update(
    { actualizadaPor: _userLabel(user), actualizadaAt: new Date(), actualizadaDe: anterior.id },
    { where: { id: res.polizaId } },
  );

  const uuidsDespues = await _uuidsDePoliza(res.polizaId);
  const etiquetas = async (uuids) => {
    if (!uuids.length) return [];
    const docs = await CFDI.find({ uuid: { $in: uuids }, source: 'SAT' }).select('uuid serie folio total').lean();
    const porUuid = new Map(docs.map(d => [d.uuid, d]));
    return uuids.map(u => {
      const d = porUuid.get(u);
      return { uuid: u, serieFolio: d ? [d.serie, d.folio].filter(Boolean).join('-') : null, total: d?.total ?? null };
    });
  };
  const nueva = await Poliza.findByPk(res.polizaId);
  const facturasAgregadas = await etiquetas([...uuidsDespues].filter(u => !uuidsAntes.has(u)));
  const facturasQuitadas  = await etiquetas([...uuidsAntes].filter(u => !uuidsDespues.has(u)));
  await require('../polizas/poliza-audit.service').registrar('actualizada', nueva, user, {
    estadoNuevo: 'borrador',
    detalle: {
      anteriorId: anterior.id, anteriorNumero: anterior.numero,
      facturasAgregadas: facturasAgregadas.map(f => f.serieFolio || f.uuid),
      facturasQuitadas:  facturasQuitadas.map(f => f.serieFolio || f.uuid),
    },
  });

  return {
    ...res,
    numero: nueva?.numero ?? null,
    anterior,
    sucursal:    params.sucursal,
    fechaInicio: params.fechaInicio,
    fechaFin:    params.fechaFin,
    actualizadaPor: nueva?.actualizadaPor ?? null,
    facturasAgregadas,
    facturasQuitadas,
  };
}

async function _generarYGuardarCore({ rfc, ejercicio, periodo, tipoPropuesta = 'D', tipoCfdi, centroCostoId, fechaInicio, fechaFin, formaPagoFiltro, user, _medidor = null }) {
  const _fase = (nombre) => _medidor?.marca(nombre);
  if (!rfc)       throw new BadRequestError('RFC requerido');
  if (!ejercicio) throw new BadRequestError('Ejercicio requerido');
  if (!periodo)   throw new BadRequestError('Periodo requerido');
  if (!tipoCfdi)  throw new BadRequestError('Debes seleccionar el tipo de CFDI a procesar (I, E o P)');

  // Cobranza (Pagos, tipoCfdi='P'): generación TOTALMENTE independiente — ver
  // comentario equivalente en generarPropuesta. `generarYGuardarPorSucursal`/
  // `PorDia`/`PorSucursalYDia` llaman a esta misma función internamente, así
  // que este único dispatch basta para las 4 rutas de generación de Cobranza
  // sin duplicar la iteración por sucursal/día (esa parte SÍ es genérica).
  if (tipoCfdi === 'P') {
    return require('./cobranza-poliza-generator.service').generarYGuardarCobranza({
      rfc, ejercicio, periodo, tipoPropuesta, centroCostoId, fechaInicio, fechaFin, formaPagoFiltro, user,
    });
  }

  // 1. UUIDs ya contabilizados (filtrado por RFC)
  const yaContabilizados = await PolizaMovimiento.findAll({
    // tipoOrigen != 'Cobro Sucursal': esas líneas solo REFERENCIAN el CFDI
    // (ej. una Factura Global citada por construirMovimientosPuente como
    // `cfdiOriginal` de varios tickets cruzados) — no registran su propia
    // venta. Sin esta exclusión, en cuanto la Global se cita una vez queda
    // "ya contabilizada" para siempre y su propia línea de Venta (Ingresos +
    // IVA) nunca se genera en ningún día (confirmado con el usuario
    // 2026-08-04: Global I0-260700155 nunca aparecía como Venta).
    // reglaNombre != 'COS': ver comentario equivalente en generarPropuesta —
    // mismo problema con el Cargo de "cobrosCobradoraDirecta" etiquetado
    // tipoOrigen='Venta' (caso real VIGUERA N0-260800019, 2026-08-17).
    // `[Op.or]` con reglaNombre: null porque `!=` en SQL no matchea NULL.
    // tipoOrigen != 'Cargo Especial': ver comentario equivalente en generarPropuesta.
    where: {
      cfdiUuid:   { [Op.ne]: null },
      tipoOrigen: { [Op.notIn]: ['Cobro Sucursal', TIPO_ORIGEN_CARGO_ESPECIAL] },
      [Op.and]: [
        { [Op.or]: [{ reglaNombre: { [Op.ne]: 'COS' } }, { reglaNombre: null }] },
        // Cargo de "cobrosCobradoraDirecta" (tipoOrigen='Venta'): desde
        // 2026-09-03 su reglaNombre ya no es 'COS' sino 'EFECTIVO'/'TARJETA'/
        // null (fix "COS-COS"), así que el filtro de arriba dejó de excluirlo
        // y la factura de la sucursal VENDEDORA quedaba "ya contabilizada"
        // sin su Venta (caso real 2026-09-23: Promotoría 21-sep, 10 facturas
        // cobradas en caja de CEDIS; CONSTRUCASA 18-sep, Global C0-260901076).
        // Esa línea es la única con tipoOrigen='Venta' y `serie` vacía
        // (verificado en producción: 392 líneas así, 0 ventas reales sin
        // serie) -- `[Op.ne]: ''` también descarta NULL.
        { [Op.or]: [{ tipoOrigen: { [Op.ne]: 'Venta' } }, { serie: { [Op.ne]: '' } }] },
      ],
    },
    attributes: ['cfdiUuid'],
    include: [{
      model:      Poliza,
      as:         'poliza',
      attributes: [],
      where:      { rfc, estado: { [Op.ne]: 'cancelada' } },
      required:   true,
    }],
    raw: true,
  });
  const uuidsYaUsados = new Set(yaContabilizados.map(m => m.cfdiUuid));
  _fase('yaContabilizados');

  // 2. CFDIs vigentes del periodo (sin límite)
  // fechaInicio/fechaFin (opcionales): ver misma nota en `generarPropuesta`
  // (usa la fecha EFECTIVA vía `_uuidsPorFechaEfectiva`, no el fecha crudo de SAT).
  const uuidsPorFechaGuard = (fechaInicio && fechaFin)
    ? await _uuidsPorFechaEfectiva({ rfc, ejercicio, periodo, tipoCfdi, fechaInicio, fechaFin })
    : null;
  _fase('dia:uuidsPorFecha');
  const foliosCancelacionGuard = await _foliosCancelacionDelDia({ rfc, ejercicio, periodo, fechaInicio, fechaFin });
  _fase('dia:foliosCancelacion');
  // Solo CFDIs EMITIDOS por esta entidad — ver comentario equivalente en
  // generarPropuesta (mismo fix, mismo motivo: receptor.rfc colaba compras
  // ajenas dentro de la póliza de Ingresos).
  const filtroBase = {
    'emisor.rfc':      rfc,
    ejercicio:         Number(ejercicio),
    periodo:           Number(periodo),
    tipoDeComprobante: tipoCfdi,
    source:            'SAT',
    satStatus:         'Vigente',
    ...(uuidsPorFechaGuard ? { uuid: { $in: [...uuidsPorFechaGuard] } } : {}),
    isActive:          true,
  };

  const cfdis = await CFDI.find(filtroBase)
    .select('uuid tipoDeComprobante metodoPago formaPago fecha folio serie emisor receptor subTotal total descuento impuestos complementoPago conceptos cfdiRelacionados tasaIvaInferida')
    .lean();
  _fase(`dia:cfdis.find(${cfdis.length})`);

  // Ver comentario equivalente en generarPropuesta / _cfdisCanceladasSinCompensar.
  // NO se unen a `cfdis` (eso les aplicaría la regla normal, reconociendo
  // Ingresos/IVA de un CFDI sin efecto fiscal) — se procesan aparte más abajo.
  const cfdisCanceladasSinCompensarGuard = tipoCfdi === 'I'
    ? await _cfdisCanceladasSinCompensar({ rfc, ejercicio, periodo, uuidsPorFecha: uuidsPorFechaGuard })
    : [];
  _fase('dia:canceladasSinCompensar');

  await repararSubtotalDesdeXml(cfdis);
  _fase('dia:repararSubtotal');

  // Filtro por forma de pago (solo Cobranza/Pagos) — ver `FORMA_PAGO_A_CATEGORIA`.
  const cfdisSinPoliza = cfdis.filter(c =>
    !uuidsYaUsados.has(c.uuid) &&
    (!formaPagoFiltro || tipoCfdi !== 'P' || FORMA_PAGO_A_CATEGORIA[_formaPagoResuelta(c)] === formaPagoFiltro),
  );

  // Antes ambos casos (cero CFDIs encontrados vs. todos ya poliza'dos) tiraban
  // el mismo mensaje "ya tienen póliza registrada" — confuso cuando en
  // realidad no se encontró ningún CFDI (ej. día sin facturas al generar "por
  // día"): no había nada que contabilizar, no que ya estuviera contabilizado.
  if (cfdis.length === 0) {
    const rango = (fechaInicio && fechaFin)
      ? (fechaInicio === fechaFin ? `el día ${fechaInicio}` : `el rango ${fechaInicio} a ${fechaFin}`)
      : `el periodo ${periodo}/${ejercicio}`;
    throw new BadRequestError(`No se encontró ningún CFDI tipo ${tipoCfdi} para ${rango}`);
  }
  if (cfdisSinPoliza.length === 0) {
    throw new BadRequestError('Todos los CFDIs vigentes del periodo ya tienen póliza registrada');
  }

  // 3. Cargar reglas activas (cacheadas 60s)
  const rules = await _getRulesActive();

  // 4. Pre-fetch tipoDeComprobante de CFDIs relacionados para discriminador relacionadoTipo
  // (r.uuid singular o r.uuids array — cfdiRelacionados usa ambas formas según el origen).
  const relTipoUuidsGuard = [...new Set(
    cfdisSinPoliza
      .flatMap(c => (c.cfdiRelacionados || []).flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))),
  )];
  const relTipoCfdisGuard = relTipoUuidsGuard.length
    ? await CFDI.find({ uuid: { $in: relTipoUuidsGuard } })
        .select('uuid source tipoDeComprobante metodoPago formaPago').lean()
    : [];
  const relTipoMapGuard = Object.fromEntries(
    relTipoCfdisGuard.map(c => [c.uuid, c.tipoDeComprobante]),
  );
  // Ver comentario equivalente en generarPropuesta (`_metaFacturasRelacionadas`).
  const { metodoPago: relMetodoPagoMapGuard, meta: relFacturaMetaMapGuard } = _metaFacturasRelacionadas(relTipoCfdisGuard);

  const cfdisSinPolizaEnriquecidosGuard = cfdisSinPoliza.map(cfdi => {
    const primerUuid = (cfdi.cfdiRelacionados || [])[0]?.uuid;
    return primerUuid && relTipoMapGuard[primerUuid]
      ? { ...cfdi, _relacionadoTipo: relTipoMapGuard[primerUuid] }
      : cfdi;
  });

  // Enriquecer CFDIs SAT con datos del homólogo ERP — misma lógica que balanza-preliminar.
  const uuidsSinMetaGuard = new Set(
    cfdisSinPolizaEnriquecidosGuard
      .filter(c => c.uuid && (
        !c.formaPago ||
        !c.metodoPago ||
        !c.conceptos?.length ||
        c.conceptos.every(con => !(con.impuestos?.traslados?.length)) ||
        (c.tipoDeComprobante === 'I' && c.metodoPago === 'PPD') ||
        // Enriquecer también sustitutos (tipoRelacion='04'): se conservan en
        // la póliza y necesitan formaPago/conceptos/tipoOrigen del ERP.
        (['E', 'P'].includes(c.tipoDeComprobante) && c.cfdiRelacionados?.length > 0) ||
        // Ver comentario equivalente en generarPropuesta: Factura Final de
        // Anticipo (formaPago='30') sin tipoRelacion='07' a nivel SAT.
        (c.tipoDeComprobante === 'I' && c.formaPago === '30' && !c.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
      ))
      .map(c => c.uuid),
  );
  let erpMetaMapGuard = {};
  if (uuidsSinMetaGuard.size) {
    const erpCfdisGuard = await CFDI.find({
      uuid:   { $in: [...uuidsSinMetaGuard] },
      source: 'ERP',
    }).select('uuid formaPago metodoPago conceptos impuestos tipoOrigen cfdiRelacionados documentosRelacionados informacionGlobal').lean();
    erpMetaMapGuard = Object.fromEntries(erpCfdisGuard.map(c => [c.uuid, c]));
  }
  const cfdisSinPolizaFinalGuard = cfdisSinPolizaEnriquecidosGuard.map(cfdi => {
    const erp = erpMetaMapGuard[cfdi.uuid];
    if (!erp) return cfdi;
    const satHasTraslados     = cfdi.conceptos?.some(con => con.impuestos?.traslados?.length);
    const satHasBaseTraslados = (cfdi.impuestos?.traslados ?? []).some(t => (t.base ?? 0) > 0);
    const relSAT    = cfdi.cfdiRelacionados ?? [];
    const tiposEnSAT = new Set(relSAT.map(r => r.tipoRelacion));
    const relERP    = (erp.cfdiRelacionados ?? []).filter(r => !tiposEnSAT.has(r.tipoRelacion));
    const metodoPagoFinal = (cfdi.metodoPago === 'PPD' && erp.metodoPago === 'PUE')
      ? 'PUE' : (cfdi.metodoPago || erp.metodoPago);
    const esBCT = erp.documentosRelacionados?.some(d => d.Serie === 'BCT');
    const esBON = !esBCT && erp.documentosRelacionados?.some(d => (d.Serie ?? '').startsWith('BON'));
    // Refacturación — ver comentario en generarPropuesta (misma detección,
    // cruce exacto por Folio contra `foliosCancelacionGuard`, más prerequisito
    // "no es Factura Global" — ver comentario completo allá).
    const esRefacturacion = !esBCT && !esBON &&
      !_esFacturaGlobalRefacturacion(cfdi, erp) &&
      erp.documentosRelacionados?.some(d => d.Serie === cfdi.serie && foliosCancelacionGuard.has(`${String(d.Serie).toUpperCase()}|${d.Folio}`));
    return {
      ...cfdi,
      formaPago:              cfdi.formaPago  || erp.formaPago,
      metodoPago:             metodoPagoFinal,
      conceptos:              satHasTraslados     ? cfdi.conceptos : (erp.conceptos?.length ? erp.conceptos : cfdi.conceptos ?? []),
      impuestos:              satHasBaseTraslados  ? cfdi.impuestos : (erp.impuestos ?? cfdi.impuestos),
      tipoOrigen:             esBCT ? 'Bonificación Club Tuberos' : esBON ? 'Bonificación' : esRefacturacion ? 'Refacturación' : (cfdi.tipoOrigen ?? erp.tipoOrigen ?? null),
      documentosRelacionados: erp.documentosRelacionados ?? cfdi.documentosRelacionados ?? [],
      cfdiRelacionados:       relERP.length ? [...relSAT, ...relERP] : relSAT,
    };
  });

  // Completar relMetodoPagoMapGuard/relFacturaMetaMapGuard con relacionados que
  // solo aparecieron tras el merge ERP — ver `_completarRelacionadosPostMerge`.
  await _completarRelacionadosPostMerge(cfdisSinPolizaFinalGuard, relMetodoPagoMapGuard, relFacturaMetaMapGuard);

  // Enriquecer tasaIvaInferida en memoria para CFDIs P Metadata.
  // Paso 1: facturas relacionadas en MongoDB SAT. Paso 2: fallback ERP.
  if (tipoCfdi === 'P') {
    await _enrichTasaIvaFromRelatedCfdis(cfdisSinPolizaFinalGuard);
    await _enrichTasaIvaErp(cfdisSinPolizaFinalGuard);
  }

  // Normalización: E PUE formaPago=99 → PPD (en memoria, antes de matching)
  _normalizarEgresoPue99(cfdisSinPolizaFinalGuard);
  // Normalización: E formaPago=15 (Condonación) → metodoPago real de la factura relacionada
  _normalizarEgresoCondonacion(cfdisSinPolizaFinalGuard, relMetodoPagoMapGuard);
  // Normalización: E con medio de pago real (Efectivo/Cheque/Transferencia/Tarjeta)
  // que ajusta una factura PPD nunca cobrada → formaPago+metodoPago de esa factura.
  _normalizarEgresoSegunFacturaRelacionada(cfdisSinPolizaFinalGuard, relFacturaMetaMapGuard);

  // Excluir el CFDI cancelado cuando existe un sustituto (tipoRelacion='04').
  // Genera póliza solo para el CFDI vigente final — espeja CONTPAQi.
  const _canceladosPorSustitutoGuard = new Set(
    cfdisSinPolizaFinalGuard
      .filter(c => c.cfdiRelacionados?.some(r => r.tipoRelacion === '04'))
      .flatMap(c => (c.cfdiRelacionados || [])
        .filter(r => r.tipoRelacion === '04')
        .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))
        .flatMap(_splitUuids)
        .map(u => u.toUpperCase())
      )
  );
  // Sustitutos del mismo periodo se contabilizan automático (ver comentario
  // equivalente en generarPropuesta) — los demás se excluyen y se listan
  // aparte (`sustitutos`) para revisión manual, ver _particionarSustitutosPorRiesgo.
  const sustitutosEnriquecidosGuard = await _enriquecerSustitutosConPeriodoOriginal(_extraerSustitutos(cfdisSinPolizaFinalGuard));
  const { excluidos: sustitutosClasificadosGuard } = _particionarSustitutosPorRiesgo(sustitutosEnriquecidosGuard, { uuidsYaUsados, ejercicio, periodo });
  const sustitutosMismoPeriodoGuard = sustitutosClasificadosGuard.filter(s => s.mismoPeriodo);
  _fase('relacionados+tasaIva+sustitutos');
  let sustitutosGuard = sustitutosClasificadosGuard.filter(s => !s.mismoPeriodo);
  const _uuidsSustitutosExcluidosGuard = new Set(sustitutosGuard.map(s => s.uuid?.toUpperCase()).filter(Boolean));

  const cfdisSinPolizaFinalGuardFiltradoSustituto = (_canceladosPorSustitutoGuard.size || _uuidsSustitutosExcluidosGuard.size)
    ? cfdisSinPolizaFinalGuard.filter(c =>
        !_canceladosPorSustitutoGuard.has(c.uuid?.toUpperCase() ?? '') &&
        !_uuidsSustitutosExcluidosGuard.has(c.uuid?.toUpperCase() ?? '')
      )
    : cfdisSinPolizaFinalGuard;

  // Centro de costo por serie de facturación (ver comentario en generarPropuesta).
  const ccBySerieMap = await centrosSvc.resolveBySerieMap();
  sustitutosGuard = _sustitutosDelCentro(sustitutosGuard, { centroCostoId, ccBySerieMap });

  const cfdisSinPolizaFinalGuardFiltrado = centroCostoId
    ? cfdisSinPolizaFinalGuardFiltradoSustituto.filter(c =>
        String(ccBySerieMap[c.serie]?.id ?? '') === String(centroCostoId),
      )
    : cfdisSinPolizaFinalGuardFiltradoSustituto;

  if (centroCostoId && cfdisSinPolizaFinalGuardFiltrado.length === 0) {
    const totalSinPolizaGuard = cfdisSinPolizaFinalGuardFiltradoSustituto.length;
    const totalCfdisGuard     = cfdis.length;
    const totalUsadosGuard    = cfdis.filter(c => uuidsYaUsados.has(c.uuid)).length;
    const seriesGuard = [...new Set(cfdisSinPolizaFinalGuardFiltradoSustituto.map(c => c.serie).filter(Boolean))].join(', ') || '(ninguna)';
    throw new BadRequestError(
      `No hay CFDIs sin póliza para la sucursal seleccionada en este periodo. ` +
      `(Total CFDIs del periodo: ${totalCfdisGuard}, ya en póliza: ${totalUsadosGuard}, sin póliza: ${totalSinPolizaGuard}, series disponibles: ${seriesGuard})`,
    );
  }

  // Fusionar NC (tipo E) relacionadas a estas facturas en la MISMA póliza de
  // Ingreso — ver _fetchNotasCreditoParaFusion.
  const cfdisConNCSinReversionGuard = tipoCfdi === 'I'
    ? [...cfdisSinPolizaFinalGuardFiltrado, ...await _fetchNotasCreditoParaFusion(cfdisSinPolizaFinalGuardFiltrado, rfc, uuidsYaUsados, { ejercicio, periodo, fechaInicio, fechaFin, centroCostoId, ccBySerieMap })]
    : cfdisSinPolizaFinalGuardFiltrado;

  // Originales cancelados-con-sustitución del mismo periodo — ver comentario
  // equivalente en generarPropuesta.
  const cfdisOriginalesCanceladosGuard = await _originalesSustituidosDelCentro(sustitutosMismoPeriodoGuard, { centroCostoId, ccBySerieMap });
  const cfdisConNCGuard = [...cfdisConNCSinReversionGuard, ...cfdisOriginalesCanceladosGuard];

  // Ver comentario equivalente en generarPropuesta.
  if (tipoCfdi === 'P') {
    cfdisConNCGuard.sort((a, b) => Number(a.folio) - Number(b.folio));
  }

  // Las NC fusionadas se agregan DESPUÉS del primer `_completarRelacionadosPostMerge`
  // — completar de nuevo (solo agrega lo que aún falte), ver comentario equivalente
  // en generarPropuesta.
  await _completarRelacionadosPostMerge(cfdisConNCGuard, relMetodoPagoMapGuard, relFacturaMetaMapGuard);

  _fase('notasCredito');

  // Serie propia de esta sucursal — ver comentario equivalente en generarPropuesta.
  let serieDelCentroGuard = centroCostoId
    ? Object.entries(ccBySerieMap).find(([, cc]) => String(cc.id) === String(centroCostoId))?.[0]
    : null;

  // Saldos a favor generados por las Devoluciones de este batch — ANTES de
  // construirMovimientosPuente, ver comentario equivalente en generarPropuesta.
  const { mapa: mapaSaldosFavorGeneradosGuard, devsOcultos: devsOcultosSFGuard, ajustesEfectivoRetiroSF: ajustesEfectivoRetiroSFGuard, anticiposConvertidos: anticiposConvertidosGuard, anticipoFolioPorUuidDesdeSaldosFavor: anticipoFolioPorUuidDesdeSaldosFavorGuard } = await _prefetchSaldosFavorGenerados(cfdisConNCGuard, rfc, ccBySerieMap, {
    centroPropioClave: serieDelCentroGuard,
    fechaDesde: fechaInicio ? _medianocheMx(fechaInicio) : null,
    fechaHasta: fechaFin   ? new Date(_medianocheMx(_diaSiguiente(fechaFin)).getTime() - 1) : null,
  });

  _fase('erpSaldosFavor');

  // Adelantado (2026-09-04) — ver comentario equivalente en generarPropuesta.
  const cfdiConRegla = cfdisConNCGuard.map(cfdi => ({
    cfdi,
    rule: mappingSvc.findRuleInList(cfdi, rules),
  }));

  // Ver comentario equivalente en generarPropuesta (anticiposClasificados).
  const anticiposClasificadosGuard = cfdiConRegla
    .filter(({ rule, cfdi: c }) => c.tipoDeComprobante === 'I' && rule?.cuentaAbono === CODIGO_CUENTA_ANTICIPOS_CLIENTES)
    .map(({ cfdi: c }) => ({ total: c.total, fecha: c.fecha, receptor: c.receptor }));

  // Ver comentario equivalente en generarPropuesta.
  const cfdiConReglaParaDesglose = cfdisCanceladasSinCompensarGuard.length
    ? [...cfdiConRegla, ...cfdisCanceladasSinCompensarGuard.map(cfdi => ({ cfdi, rule: { cuentaCargo: CODIGO_CUENTA_CAJA } }))]
    : cfdiConRegla;

  const codigosNecesarios = [...new Set(
    cfdiConRegla
      .filter(({ rule }) => rule)
      .flatMap(({ rule: r }) => [
        r.cuentaCargo, r.cuentaAbono, r.cuentaIva,
        r.cuentaIvaPPD, r.cuentaIvaRetenido, r.cuentaIsrRetenido,
        r.cuentaAbono2, r.cuentaDescuento, r.cuentaDescuento0,
        r.cuentaIvaAnticipo, r.cuentaDeltaAnticipo, r.cuentaCargo2,
        r.cuentaCargoMixto0, r.cuentaIvaAbono,
      ].filter(Boolean))
      // Caja/Bancos/Saldo a Favor/Club Tuberos SIEMPRE — ver comentario
      // equivalente en generarPropuesta.
      .concat([CODIGO_CUENTA_CAJA, CODIGO_CUENTA_BANCOS, CODIGO_CUENTA_SALDO_FAVOR, CODIGO_CUENTA_CLUB_TUBEROS, CODIGO_CUENTA_IVA_SALDO_FAVOR, CODIGO_CUENTA_ANTICIPOS_CLIENTES, CODIGO_CUENTA_IVA_ANTICIPO, CODIGO_CUENTA_PUENTE_SUCURSALES,
        // Clientes 16%/0%: abono de NC que ajusta una venta a crédito (ver `esNcVentaCredito` en cfdiToMovimientos).
        '1103010001', '1103010002']),
  )];

  const cuentasRows = codigosNecesarios.length
    ? await AccountPlan.findAll({
        where:      { codigo: { [Op.in]: codigosNecesarios } },
        attributes: ['id', 'codigo'],
        raw:        true,
      })
    : [];
  const cuentaMap = Object.fromEntries(cuentasRows.map(c => [c.codigo, c.id]));

  // Desglose real de forma de pago — ver `_prefetchDesglosePagoReal`.
  // Ver comentario equivalente en generarPropuesta sobre centroPropioClave/fechaDesde/fechaHasta.
  const { desglosePagoReal: desglosePagoRealMapGuard, puntosUsado: puntosUsadoMapGuard, saldoFavorUsado: saldoFavorUsadoMapGuard, anticipoUsado: anticipoUsadoMapGuard = new Map(), anticipoApaUsado: anticipoApaUsadoMapGuard = new Map(), cobrosCobradoraDirecta: cobrosCobradoraDirectaGuard = [], usoCaminoPorCentro: usoCaminoPorCentroGuard = false, atribuidoOtraFacturaMap: atribuidoOtraFacturaMapGuard = new Map(), movimientosPpdPorFacturar: movimientosPpdPorFacturarGuard = [], saldoFavorUsadoSinFactura: saldoFavorUsadoSinFacturaGuard = [], puntosUsadoSinFactura: puntosUsadoSinFacturaGuard = 0 } = await _prefetchAjustesFacturaPropia(cfdiConReglaParaDesglose, rfc, {
    centroPropioClave: serieDelCentroGuard,
    fechaDesde: fechaInicio ? _medianocheMx(fechaInicio) : null,
    fechaHasta: fechaFin   ? new Date(_medianocheMx(_diaSiguiente(fechaFin)).getTime() - 1) : null,
  });
  _fase('erpCobros(desglosePagoReal)');
  // Ver comentario equivalente en generarPropuesta.
  const ventasSFCubiertasPorSplitGuard = new Set();
  for (const sfUsado of saldoFavorUsadoMapGuard.values()) {
    for (const d of (sfUsado.detalle ?? [])) {
      const key = (d.ventaSerie && d.ventaFolio) ? `${d.ventaSerie}|${d.ventaFolio}`
        : (d.serieOrigen && d.folioOrigen) ? `${d.serieOrigen}|${d.folioOrigen}` : null;
      if (key) ventasSFCubiertasPorSplitGuard.add(key);
    }
  }

  // Cobros de sucursales (Caja/Bancos por identificar) — ver comentario
  // equivalente en generarPropuesta. Se calcula ANTES del loop de reglas para
  // poder omitir, ahí, el Cargo normal de las facturas cuyo Cargo ya cubre
  // este flujo (si no, la póliza queda con doble Cargo contra un solo Abono).
  //
  // Universo ampliado + filtro por fecha real del cobro — ver comentario
  // equivalente en generarPropuesta y `_fetchCfdisParaPuenteAmplio`.
  let movsPuenteGuard = [];
  let facturasVendedorCubiertasGuard = new Map(); // uuid → monto ya cubierto
  let facturasPPDCubiertasGuard = new Map();
  let pendientesPorFacturarGuard = [];
  // Ver comentario equivalente en generarPropuesta.
  const depositosEfectivoGuard = [];
  let cuentaSaldoFavorIdGuard = null;
  let cuentaIvaSaldoFavorIdGuard = null;
  if (tipoCfdi === 'I' && centroCostoId) {
    const { cuentaPuenteId, cuentaCajaId, cuentaBancosId, cuentaSaldoFavorId, cuentaIvaSaldoFavorId, cuentaClubTuberosId } = await _resolverCuentasPuenteSucursales();
    cuentaSaldoFavorIdGuard = cuentaSaldoFavorId;
    cuentaIvaSaldoFavorIdGuard = cuentaIvaSaldoFavorId;
    if (cuentaCajaId && cuentaBancosId) {
      // Acotado a la serie propia — ver comentario equivalente en generarPropuesta.
      const cfdisParaPuenteGuard = (fechaInicio && fechaFin)
        ? await _fetchCfdisParaPuenteAmplio({ rfc, ejercicio, periodo, tipoCfdi, serie: serieDelCentroGuard })
        : cfdisSinPolizaFinalGuard;
      _fase(`puente:cfdisAmplio(${cfdisParaPuenteGuard.length})`);
      const resultadoPuenteGuard = await construirMovimientosPuente({
        cfdis: cfdisParaPuenteGuard,
        centroCostoId,
        ccBySerieMap: ccBySerieMap,
        cuentaCajaId,
        cuentaBancosId,
        cuentaPuenteId,
        cuentaSaldoFavorId,
        cuentaIvaSaldoFavorId,
        cuentaClubTuberosId,
        fechaDesde: fechaInicio ? _medianocheMx(fechaInicio) : null,
        fechaHasta: fechaFin ? new Date(_medianocheMx(_diaSiguiente(fechaFin)).getTime() - 1) : null,
        rfc,
        devsOcultosSF: devsOcultosSFGuard,
        centroPropioClave: serieDelCentroGuard,
        // Ver comentario equivalente en generarPropuesta (fix 2026-09-04).
        ventasSFCubiertasPorSplit: ventasSFCubiertasPorSplitGuard,
      });
      movsPuenteGuard = resultadoPuenteGuard.movimientos;
      facturasVendedorCubiertasGuard = resultadoPuenteGuard.facturasVendedorCubiertas;
      facturasPPDCubiertasGuard = resultadoPuenteGuard.facturasPPDCubiertas;
      pendientesPorFacturarGuard = resultadoPuenteGuard.pendientesPorFacturar ?? [];
      _fase('puente:construir');
      // Ver comentario en `_uuidsConCargoCubiertoEnBD` — complementa lo
      // detectado hoy con lo ya cubierto en días previos.
      // Ver comentario equivalente en generarPropuesta (objeto + número).
      for (const [u, monto] of await _uuidsConCargoCubiertoEnBD({ rfc })) {
        const prevCubiertoGuard = facturasVendedorCubiertasGuard.get(u);
        if (prevCubiertoGuard && typeof prevCubiertoGuard === 'object') continue;
        facturasVendedorCubiertasGuard.set(u, (prevCubiertoGuard ?? 0) + monto);
      }
    }
  }

  _fase('puente:cubiertoEnBD');

  // cfdiConRegla / cuentaMap / saldoFavorUsadoMapGuard se calculan ANTES de
  // `construirMovimientosPuente` (más arriba) — ver comentario equivalente en
  // generarPropuesta (fix 2026-09-04, dedup SF-APA vs split por origen).
  // Ver comentario equivalente en generarPropuesta.
  const { doctosPorUuid: doctosPagoMapGuard } = await _prefetchDoctosPago(cfdiConRegla, rfc);
  const puntosAcumuladosGuard = new Map(); // centroCostoId → { monto, centroCosto }

  // 6. Pre-fetch CFDIs relacionados (5° movimiento anticipo) y saldo a favor
  const relUuidsGuard = [...new Set(
    cfdiConRegla
      .filter(({ rule, cfdi }) => rule?.cuentaDeltaAnticipo && cfdi.cfdiRelacionados?.length)
      .flatMap(({ cfdi }) => cfdi.cfdiRelacionados.map(r => r.uuid).filter(Boolean)),
  )];
  const relCfdiMapGuard = relUuidsGuard.length
    ? Object.fromEntries(
        (await CFDI.find({ uuid: { $in: relUuidsGuard } }).select('uuid total impuestos.totalImpuestosTrasladados').lean())
          .map(c => [c.uuid, c]),
      )
    : {};

  // Aplicación de anticipo SIN Nota de Crédito SAT — ver comentario en
  // `CODIGO_CUENTA_ANTICIPOS_CLIENTES` (misma lógica que en generarPropuesta).
  const _rel07UuidsSinReglaGuard = [...new Set(
    cfdiConRegla
      .filter(({ rule, cfdi }) => cfdi.tipoDeComprobante === 'I' && !rule?.cuentaIvaAnticipo
        && cfdi.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
      .flatMap(({ cfdi }) => cfdi.cfdiRelacionados
        .filter(r => r.tipoRelacion === '07')
        .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))),
  )];
  const anticipoCfdisGuard = _rel07UuidsSinReglaGuard.length
    ? await CFDI.find({ uuid: { $in: _rel07UuidsSinReglaGuard } }).select('uuid serie folio total fecha').lean()
    : [];
  // Egresos SAT que ya formalizan la aplicación de cada venta candidata a
  // OPA — ver `_fetchEgresosAplicacionAnticipoPorVenta` (misma lógica que en
  // generarPropuesta).
  const ventaUuidsConAnticipoGuard = cfdiConRegla
    .filter(({ rule, cfdi }) => cfdi.tipoDeComprobante === 'I' && !rule?.cuentaIvaAnticipo
      && cfdi.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
    .map(({ cfdi }) => cfdi.uuid)
    .filter(Boolean);
  const egresosAnticipoPorVentaGuard = await _fetchEgresosAplicacionAnticipoPorVenta(ventaUuidsConAnticipoGuard, rfc);
  // Cuentas Pendientes — ver comentario equivalente en generarPropuesta.
  const {
    montoAnticipoPorFactura: montoAnticipoPorFacturaGuard,
    referenciaOpaPorFactura: referenciaOpaPorFacturaGuard,
    origenesConvertidosAAnticipo: origenesConvertidosAAnticipoGuard,
  } = await _prefetchCuentasPendientesAnticipo([
      // Ver comentario equivalente en generarPropuesta (fix 2026-09-07).
      fechaInicio, fechaFin,
      ...anticipoCfdisGuard.map(c => c.fecha),
      ...cfdiConRegla
        .filter(({ rule, cfdi }) => cfdi.tipoDeComprobante === 'I' && !rule?.cuentaIvaAnticipo
          && cfdi.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
        .map(({ cfdi }) => cfdi.fecha),
    ]);
  const anticipoFolioPorUuidGuard = {
    ...Object.fromEntries(
      anticipoCfdisGuard.map(c => [c.uuid.toUpperCase(), `OPA-${c.folio || c.serie || c.uuid}`]),
    ),
    ...(await _resolverReferenciaOpaPorMonto(anticipoCfdisGuard)),
    ...Object.fromEntries(
      anticipoCfdisGuard
        .map(c => [c.uuid.toUpperCase(), referenciaOpaPorFacturaGuard.get(`${c.serie}|${c.folio}`)])
        .filter(([, ref]) => ref),
    ),
    // Prioridad alta: /saldos-favor no purga la conversión SF→Anticipo (ver
    // docstring de `_resolverReferenciaOpaDesdeSaldosFavor`) — cubre el caso
    // donde Cuentas Pendientes ya perdió el registro.
    ..._resolverReferenciaOpaDesdeSaldosFavor(anticipoCfdisGuard, anticiposConvertidosGuard),
    // Máxima prioridad: match DIRECTO por UUID (`cuenta.anticipos[]` de
    // /saldos-favor, confirmado 2026-09-08) — ver docstring de
    // `anticipoFolioPorUuidDesdeSaldosFavor` en `_prefetchSaldosFavorGenerados`.
    ...anticipoFolioPorUuidDesdeSaldosFavorGuard,
  };

  let saldoRestanteGuard = 0;
  if (cfdiConRegla.some(({ rule }) => rule?.esAplicacionSaldo)) {
    const rows = await sequelize.query(
      `SELECT COALESCE(SUM(pm.debe) - SUM(pm.haber), 0) AS saldo
       FROM poliza_movimientos pm
       JOIN polizas p ON pm.poliza_id = p.id
       JOIN account_plans ap ON pm.cuenta_id = ap.id
       WHERE p.rfc = :rfc AND ap.codigo = '2103090001' AND p.estado != 'cancelada'`,
      { replacements: { rfc }, type: QueryTypes.SELECT },
    );
    saldoRestanteGuard = Number(rows[0]?.saldo || 0);
  }

  _fase('doctosPago+anticipos');

  // 6. Generar movimientos en memoria
  // (ccBySerieMap ya se resolvió arriba, antes del filtro por sucursal)

  // ── Fix doble-contabilización anticipo PUE ────────────────────────────────
  // Ver comentario completo en generarPropuesta (`ventasConAnticipoRedirigido`).
  const ventasConAnticipoRedirigidoGuard = new Set();
  for (const { cfdi: c } of cfdiConRegla) {
    if (c.tipoDeComprobante !== 'I' || !c.serie || !c.folio || !c.uuid) continue;
    if (Number(anticipoUsadoMapGuard.get(`${c.serie}|${c.folio}`)) > 0
        || Number(anticipoApaUsadoMapGuard.get(`${c.serie}|${c.folio}`)) > 0) {
      ventasConAnticipoRedirigidoGuard.add(c.uuid.toUpperCase());
    }
  }
  // Ver comentario equivalente en generarPropuesta (`ventasConComboEspecialAnticipoProp`).
  const ventasConComboEspecialAnticipoGuard = new Map();

  // Fix 5 (sin cambios, ver comentario en generarPropuesta): verificar
  // también en BD — la NC y la factura final pueden venir en batches
  // distintos, se sigue OMITIENDO por completo (criterio amount-blind).
  const anticosCubiertosPorReg22CGuard = new Map();
  const opaPreviaGuard = new Map();
  const ncsAnticipoYaAplicadasGuard = [];
  {
    const uuids07g = new Set(
      cfdiConRegla
        .filter(({ cfdi: c }) =>
          c.tipoDeComprobante === 'E' &&
          c.cfdiRelacionados?.some(r => r.tipoRelacion === '07'))
        .flatMap(({ cfdi: c }) =>
          (c.cfdiRelacionados || [])
            .filter(r => r.tipoRelacion === '07')
            .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))
            .map(u => u.toUpperCase()),
        ),
    );
    if (uuids07g.size > 0) {
      const reglasAnticipoG = await CfdiMappingRule.findAll({
        where: { cuentaIvaAnticipo: { [Op.ne]: null } },
        attributes: ['id'], raw: true,
      });
      const idsAnticipoG = reglasAnticipoG.map(r => r.id);
      if (idsAnticipoG.length > 0) {
        const yaEnBDG = await PolizaMovimiento.findAll({
          where: { cfdiUuid: { [Op.in]: [...uuids07g] }, reglaId: { [Op.in]: idsAnticipoG } },
          attributes: ['cfdiUuid'],
          include: [{ model: Poliza, as: 'poliza', attributes: [], where: { rfc, estado: { [Op.ne]: 'cancelada' } }, required: true }],
        });
        // Ver comentario equivalente en generarPropuesta — camino cross-batch
        // sin ajuste de monto todavía, `Infinity` conserva el comportamiento
        // anterior (siempre omitir).
        for (const m of yaEnBDG) anticosCubiertosPorReg22CGuard.set(m.cfdiUuid.toUpperCase(), Infinity);
      }
      // Factura con cierre OPA en la póliza de un día anterior (2026-11-25).
      for (const [u, previa] of await _facturasConOpaEnPolizaAnterior({ rfc, uuids: uuids07g, fechaInicio })) {
        anticosCubiertosPorReg22CGuard.set(u, Infinity);
        opaPreviaGuard.set(u, previa);
      }
    }
  }

  const todosLosMovimientos = [];
  // Ver `_quitarEgresosAplicadosEnCierre`.
  const egresosAplicadosEnCierreGuard = new Set();
  let sinRegla = 0;
  const advertencias = [];
  const ruleUsageCount = new Map();
  // Diagnóstico: acumular los primeros 5 CFDIs sin regla para dar info útil
  const muestrasSinRegla = [];

  // Anticipos cuya OPA salió de un depósito de cobranza — ver `_desviarAnticipoACobranza`.
  const anticiposACobranzaGuard = [];
  const cacheOpaCobranzaGuard = new Map();
  for (const { cfdi, rule } of cfdiConRegla) {
    // uuid07: ver comentario equivalente en generarPropuesta.
    let uuid07;
    if (cfdi.tipoDeComprobante === 'E' &&
        cfdi.cfdiRelacionados?.some(r => r.tipoRelacion === '07')) {
      const _rel07g = (cfdi.cfdiRelacionados || []).find(r => r.tipoRelacion === '07');
      uuid07 = (_rel07g?.uuids?.[0] ?? _rel07g?.uuid ?? '').toUpperCase() || undefined;
      if (uuid07 && anticosCubiertosPorReg22CGuard.get(uuid07) === Infinity) {
        ncsAnticipoYaAplicadasGuard.push(_ncAnticipoYaAplicada(cfdi, uuid07, opaPreviaGuard.get(uuid07)));
        continue;
      }
    }

    if (!rule) {
      sinRegla++;
      if (muestrasSinRegla.length < 5) {
        const _tasaDet = cfdi.tipoDeComprobante === 'P' ? mappingSvc.detectTasaIva(cfdi) : undefined;
        muestrasSinRegla.push({
          uuid:    cfdi.uuid?.slice(0, 8),
          tipo:    cfdi.tipoDeComprobante,
          metodo:  cfdi.metodoPago,
          forma:   cfdi.formaPago,
          emisor:  cfdi.emisor?.rfc,
          ...(_tasaDet !== undefined ? { tasaIva: _tasaDet ?? 'null (sin datos — descarga XML)' } : {}),
        });
      }
      continue;
    }

    const context = {};
    if (rule?.cuentaDeltaAnticipo && cfdi.cfdiRelacionados?.length) {
      const uuidsGuard = cfdi.cfdiRelacionados.map(r => r.uuid).filter(Boolean);
      const foundGuard = uuidsGuard.some(u => relCfdiMapGuard[u]);
      if (foundGuard) {
        context.totalRelacionado = uuidsGuard
          .reduce((s, u) => s + Number(relCfdiMapGuard[u]?.total || 0), 0);
        context.ivaRelacionado = uuidsGuard
          .reduce((s, u) => s + Number(relCfdiMapGuard[u]?.impuestos?.totalImpuestosTrasladados || 0), 0);
      }
      // Si no se encontró el CFDI relacionado en MongoDB, omitir delta (sin context.totalRelacionado)
    }
    if (rule?.esAplicacionSaldo && saldoRestanteGuard > 0) {
      context.saldoDisponible = saldoRestanteGuard;
    }
    // Las NC (tipo E) deben tratarse como la VENTA ORIGINAL que ajustan, no
    // según su propio metodoPago declarado — ver comentario equivalente en
    // generarPropuesta.
    if (cfdi.tipoDeComprobante === 'E') {
      const metodoPagoRel = _uuidsRelacionados(cfdi).map(u => relMetodoPagoMapGuard[u]).find(Boolean);
      if (metodoPagoRel) context.metodoPagoRelacionado = metodoPagoRel;
    }
    if (cfdi.tipoDeComprobante === 'I' && cfdi.serie && cfdi.folio) {
      const desgloseReal = desglosePagoRealMapGuard.get(`${cfdi.serie}|${cfdi.folio}`);
      // En camino por centro tenemos imagen completa del periodo: si no hay
      // cobro para esta factura en esta sucursal, desglosePagoReal = [] para
      // que cfdiToMovimientos detecte n=0 y marque el Cargo como 'Cobro Sucursal'
      // (registro aparte, no entra al consolidado de Efectivo/Tarjeta).
      if (desgloseReal || usoCaminoPorCentroGuard) context.desglosePagoReal = desgloseReal ?? [];
      const atribuidoOtraGuard = atribuidoOtraFacturaMapGuard.get(`${cfdi.serie}|${cfdi.folio}`);
      if (atribuidoOtraGuard) context.atribuidoOtraFactura = atribuidoOtraGuard;
      const sfUsado = saldoFavorUsadoMapGuard.get(`${cfdi.serie}|${cfdi.folio}`);
      if (sfUsado) {
        // Ver comentario equivalente en generarPropuesta sobre el split por
        // origen (no todo-o-nada) de una Factura Global con SF combinado.
        const detalle = sfUsado.detalle ?? [];
        // Ver comentario equivalente en generarPropuesta sobre `detalleVisible`.
        const detalleVisible = detalle.filter(d => !devsOcultosSFGuard.has(`${d.serieOrigen}|${d.folioOrigen}`));
        // Oculto también POR ORIGEN (2026-09-24): antes se sumaba todo en una
        // sola línea con el concepto del CFDI consumidor.
        const detalleOculto = detalle.filter(d => devsOcultosSFGuard.has(`${d.serieOrigen}|${d.folioOrigen}`));
        for (const d of [...detalleVisible, ...detalleOculto]) {
          d.nombreClienteOrigen = await _nombreClienteVentaOrigen(rfc, d.ventaSerie, d.ventaFolio);
        }
        const montoOculto = Math.round(detalleOculto
          .reduce((s, d) => s + (Number(d.monto) || 0), 0) * 100) / 100;
        context.saldoFavorUsadoPropio = {
          ...sfUsado,
          montoOculto,
          montoVisible: Math.round((sfUsado.monto - montoOculto) * 100) / 100,
          detalleVisible,
          detalleOculto,
        };
      }
      const puntosUsadoCfdi = puntosUsadoMapGuard.get(`${cfdi.serie}|${cfdi.folio}`);
      if (puntosUsadoCfdi > 0) context.montoPuntosUsado = puntosUsadoCfdi;
      const anticipoUsadoCfdi = anticipoUsadoMapGuard.get(`${cfdi.serie}|${cfdi.folio}`);
      if (anticipoUsadoCfdi > 0) context.montoAnticipoUsado = anticipoUsadoCfdi;
    }
    if (cfdi.tipoDeComprobante === 'P') {
      const doctosPago = doctosPagoMapGuard.get(cfdi.uuid);
      if (doctosPago) context.doctosPago = doctosPago;
    }

    const movs = await mappingSvc.cfdiToMovimientos(cfdi, rule, cuentaMap, context);
    _conceptoOpaRecepcionAnticipo(cfdi, movs, referenciaOpaPorFacturaGuard);
    const desviadoGuard = await _desviarAnticipoACobranza(cfdi, movs, cuentaMap, referenciaOpaPorFacturaGuard, cacheOpaCobranzaGuard);
    if (desviadoGuard) anticiposACobranzaGuard.push(desviadoGuard);
    if (context.depositosEfectivoDetectados?.length) depositosEfectivoGuard.push(...context.depositosEfectivoDetectados);
    ruleUsageCount.set(rule.id, (ruleUsageCount.get(rule.id) || 0) + 1);
    const comboEspecialGuard = uuid07 ? ventasConComboEspecialAnticipoGuard.get(uuid07) : null;
    if (comboEspecialGuard) {
      // Ver comentario equivalente en generarPropuesta.
      movs.length = 0;
      const baseComboEgresoGuard = {
        cfdiUuid: cfdi.uuid, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'OPA-REVERSION',
        concepto: comboEspecialGuard.refCombo, serie: comboEspecialGuard.serieCombo,
        centroCosto: rule?.centroCosto ?? '',
      };
      if (comboEspecialGuard.subtotalPrevios > 0) {
        movs.push({ ...baseComboEgresoGuard, cuentaId: cuentaMap[CODIGO_CUENTA_DEVOLUCIONES] ?? null, debe: comboEspecialGuard.subtotalPrevios, haber: 0 });
      }
      if (comboEspecialGuard.ivaPrevios > 0) {
        movs.push({ ...baseComboEgresoGuard, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_TRASLADADO] ?? null, debe: comboEspecialGuard.ivaPrevios, haber: 0 });
      }
    } else if (uuid07 && ventasConAnticipoRedirigidoGuard.has(uuid07)) {
      _redirigirEgresoAnticipoSaldado(movs, rule, cuentaMap);
    }

    if (rule?.esAplicacionSaldo) {
      const usado = movs.find(m => m._saldoUsado != null)?._saldoUsado ?? 0;
      saldoRestanteGuard = Math.max(0, saldoRestanteGuard - usado);
    }

    // Marcar movimientos cuya cuenta no existe en el catálogo (cuentaId queda null).
    // Se guardan igualmente para que el usuario los identifique y corrija manualmente.
    const tieneFaltante = movs.some(m => m.cuentaId == null);
    if (tieneFaltante) {
      advertencias.push(`CFDI ${cfdi.uuid?.slice(0, 8)} — una o más cuentas no encontradas en catálogo (regla: ${rule.nombre})`);
    }
    const cc = cfdi.serie ? (ccBySerieMap[cfdi.serie] ?? null) : null;

    // Anticipo sin NC — ver comentario equivalente en generarPropuesta. Puede
    // haber VARIAS relaciones tipoRelacion='07' (caso real 2026-08-25, MONSAN
    // B0-260801098/EDDCAB96: 2 anticipos, OPA-00763 y OPA-00665) — se
    // concatenan TODAS las que resuelvan folio ("OPA-00763-00665"), no solo
    // la primera. Mejora pendiente: si alguna relacionada no tiene su CFDI
    // sincronizado en Mongo, esa no se puede resolver ni prorratear.
    let anticipoFolioRefGuard = null;
    // Declarado fuera del `if` (bug real 2026-09-15, ReferenceError en
    // producción) — ver comentario equivalente en generarPropuesta.
    const anticiposResueltosGuard = [];
    const _califica07Guard = cfdi.tipoDeComprobante === 'I' && !rule?.cuentaIvaAnticipo;
    if (_califica07Guard) {
      // Ver comentario equivalente en generarPropuesta: el "-" colgante de las
      // relaciones sin resolver SIEMPRE va al final, nunca en medio.
      // Ver comentario equivalente en generarPropuesta sobre por qué se
      // recorren TODOS los uuids de cada relación (no solo el primero que
      // "resuelva" algo) — bug real 2026-08-31, caso MONSAN B0-260801098.
      const foliosResueltosGuard = [];
      let faltaAlgunoGuard = false;
      for (const rel of (cfdi.cfdiRelacionados ?? [])) {
        if (rel.tipoRelacion !== '07') continue;
        for (const u of (rel.uuids ?? (rel.uuid ? [rel.uuid] : []))) {
          const ref = anticipoFolioPorUuidGuard[(u || '').toUpperCase()];
          if (ref) {
            const folioLimpio = ref.replace(/^OPA-/, '');
            foliosResueltosGuard.push(folioLimpio);
            const anticipoCfdi = anticipoCfdisGuard.find(c => c.uuid.toUpperCase() === (u || '').toUpperCase());
            if (Number(anticipoCfdi?.total) > 0) {
              anticiposResueltosGuard.push({ folio: folioLimpio, total: Number(anticipoCfdi.total) });
            }
          } else faltaAlgunoGuard = true;
        }
      }
      if (foliosResueltosGuard.length) anticipoFolioRefGuard = `OPA-${foliosResueltosGuard.join('-')}${faltaAlgunoGuard ? '-' : ''}`;
    }
    if (_DEBUG_OPA_UUID && (cfdi.uuid || '').toUpperCase() === _DEBUG_OPA_UUID) {
      console.warn(`[DEBUG_OPA_GUARD] ${cfdi.serie}-${cfdi.folio} uuid=${cfdi.uuid} formaPago=${cfdi.formaPago} `
        + `cuentaIvaAnticipo=${rule?.cuentaIvaAnticipo} cfdiRelacionados=${JSON.stringify(cfdi.cfdiRelacionados)} `
        + `anticipoFolioPorUuidGuard=${JSON.stringify(anticipoFolioPorUuidGuard)} anticipoFolioRefGuard=${anticipoFolioRefGuard}`);
    }
    // Monto REAL de anticipo aplicado — ver comentario equivalente en
    // generarYGuardar (`montoAnticipoRealProp`).
    let movVentasAbonoGuard = null;
    let movVentas0AbonoGuard = null;
    let movIvaAbonoGuard    = null;
    let montoAnticipoRealGuard = 0;
    // Ver comentario equivalente en generarPropuesta.
    let tasaIvaAnticipoEfectivaGuard = TASA_IVA_ANTICIPO;
    // Ver comentario equivalente en generarPropuesta.
    let serieEgresoAnticipoGuard = null;
    // Ver comentario equivalente en generarPropuesta (BUG CORREGIDO
    // 2026-09-07, caso real RAYMUNDO CUELLAR MENDOZA): se evalúa SIEMPRE que
    // la regla califique, sin exigir que `anticipoFolioRefGuard` ya haya
    // resuelto folio — el Egreso real es evidencia más confiable que el CFDI
    // del anticipo original (puede no estar sincronizado en Mongo).
    const egresoAnticipoGuard = _califica07Guard
      ? egresosAnticipoPorVentaGuard.get((cfdi.uuid || '').toUpperCase())
      : null;
    if (anticipoFolioRefGuard || egresoAnticipoGuard) {
      movVentasAbonoGuard = rule?.cuentaAbono
        ? movs.find(m => m.cuentaId === (cuentaMap[rule.cuentaAbono] ?? null) && Number(m.haber) > 0)
        : null;
      movIvaAbonoGuard = [rule?.cuentaIva, rule?.cuentaIvaPPD]
        .filter(Boolean)
        .map(cod => movs.find(m => m.cuentaId === (cuentaMap[cod] ?? null) && Number(m.haber) > 0))
        .find(Boolean) ?? null;
      // Regla MIXTA (0%+16%): la porción 0% va en `cuentaAbono2` — también
      // es venta que el anticipo puede cubrir. BUG CORREGIDO 2026-11-30 (caso
      // real ATZOMPA E0-261100317, OPA-01536 $53.36): sin ella el tope era solo
      // Ventas 16%+IVA ($13.19), la OPA se cerraba por $11.37/$1.82 y los $40.17
      // restantes quedaban como Caja 'Venta Sin Cobro'.
      movVentas0AbonoGuard = rule?.cuentaAbono2
        ? movs.find(m => m.cuentaId === (cuentaMap[rule.cuentaAbono2] ?? null) && Number(m.haber) > 0) ?? null
        : null;
      const totalVentaGuard = Number(movVentasAbonoGuard?.haber ?? 0) + Number(movVentas0AbonoGuard?.haber ?? 0) + Number(movIvaAbonoGuard?.haber ?? 0);
      if (egresoAnticipoGuard) {
        montoAnticipoRealGuard = Math.min(egresoAnticipoGuard.total, totalVentaGuard);
        serieEgresoAnticipoGuard = egresoAnticipoGuard.serieFolio ?? null;
        if (egresoAnticipoGuard.subTotal > 0 && egresoAnticipoGuard.total > egresoAnticipoGuard.subTotal) {
          tasaIvaAnticipoEfectivaGuard = (egresoAnticipoGuard.total - egresoAnticipoGuard.subTotal) / egresoAnticipoGuard.subTotal;
        }
        // Ver comentario equivalente en generarPropuesta.
        if (egresoAnticipoGuard.folioOpa) anticipoFolioRefGuard = egresoAnticipoGuard.folioOpa;
        // Ver comentario equivalente en generarPropuesta (bug real
        // RAYMUNDO CUELLAR MENDOZA, sin prefijo "OPA-" para que la
        // serie-folio pase `_REFERENCIA_REGEX`).
        if (!anticipoFolioRefGuard) {
          anticipoFolioRefGuard = serieEgresoAnticipoGuard ?? `OPA-${(cfdi.uuid || '').slice(0, 8)}`;
        }
      } else {
        // Cuentas Pendientes tiene prioridad sobre `context.montoAnticipoUsado`
        // — ver comentario equivalente en generarPropuesta.
        const montoCuentasPendientesGuard = montoAnticipoPorFacturaGuard.get(`${cfdi.serie}|${cfdi.folio}`);
        montoAnticipoRealGuard = (montoCuentasPendientesGuard > 0)
          ? Math.min(montoCuentasPendientesGuard, totalVentaGuard)
          : Math.min(Number(context.montoAnticipoUsado ?? 0), totalVentaGuard);
      }
    }
    let montoAnticipoRestanteGuard = montoAnticipoRealGuard;

    // Acumular Puntos usados por esta factura hacia el total de la sucursal
    // (ver comentario equivalente en generarPropuesta).
    const puntosUsadoEstaCfdiGuard = movs.find(m => m._puntosUsado != null)?._puntosUsado ?? 0;
    if (puntosUsadoEstaCfdiGuard > 0 && cc) {
      const prev = puntosAcumuladosGuard.get(cc.id) ?? { monto: 0, centroCosto: cc };
      prev.monto = parseFloat((prev.monto + puntosUsadoEstaCfdiGuard).toFixed(2));
      puntosAcumuladosGuard.set(cc.id, prev);
    }

    // Ver comentario equivalente en generarPropuesta: si esta factura ya
    // recibió (parte de) su Cargo vía cobros-sucursal-puente.service.js, ese
    // monto se RESTA del Cargo normal de la regla (no se omite siempre por
    // completo — corrección 2026-08-06, Facturas Globales).
    //
    // Por TICKET, no por la primera línea Caja/Bancos que aparezca (2026-08-27,
    // bug real confirmado — Reforma 1-ago, Global D0-260800038: el ticket
    // D0-260800176 se cubrió por $2,018.68 vía Tarjeta en otra sucursal, pero
    // al restar de la primera línea encontrada en vez de la del ticket 176,
    // la resta caía en el exceso "Venta Sin Cobro" y luego en el ticket
    // D0-260800218 — ajenos al cruce, perdiendo $386.53 de efectivo genuino).
    // Ver `facturasVendedorCubiertas.detalle` en cobros-sucursal-puente.service.js.
    const cubiertoInfoGuard = facturasVendedorCubiertasGuard.get(cfdi.uuid?.toUpperCase() ?? '');
    const montoCubiertoRestantePorTicketGuard = new Map(
      (cubiertoInfoGuard?.detalle ?? []).map(d => [`${d.serieVenta}|${d.folioVenta}`, d.monto]),
    );
    _reasignarCubiertoSinLineaPropia(montoCubiertoRestantePorTicketGuard, movs, cfdi,
      [cuentaMap[CODIGO_CUENTA_CAJA], cuentaMap[CODIGO_CUENTA_BANCOS]].filter(Boolean));
    // Ver comentario equivalente en generarPropuesta: PPD cobrada en otra
    // sucursal — el Cargo a Clientes normal no se toca; se agrega abajo un
    // asiento adicional (Abono a Clientes + Cargo puente, que ya viene en movsPuenteGuard).
    const ppdCubiertaGuard = facturasPPDCubiertasGuard.get(cfdi.uuid?.toUpperCase() ?? '');

    for (const m of movs) {
      // Ver comentario equivalente en generarPropuesta (`_esCargoPrincipal`).
      const esLineaCargoPrincipalGuard = m._esCargoPrincipal === true || (!!rule?.cuentaCargo &&
        m.cuentaId === (cuentaMap[rule.cuentaCargo] ?? null) && m.debe > 0);
      // Ver comentario equivalente en generarPropuesta: la reducción solo
      // aplica a Caja/Bancos, nunca a SF/Puntos.
      const esLineaCajaOBancosGuard = m.cuentaId === (cuentaMap[CODIGO_CUENTA_CAJA] ?? null) || m.cuentaId === (cuentaMap[CODIGO_CUENTA_BANCOS] ?? null);
      // eslint-disable-next-line no-unused-vars
      const { _saldoUsado, ...cleanM } = m;
      // Ver comentario equivalente en generarYGuardar (`ocultarPorAnticipoTotal`):
      // CON dato real, el Cargo se reduce línea a línea (nunca se oculta);
      // SIN dato real, cae al comportamiento viejo (ocultar el Cargo completo).
      const ocultarPorAnticipoTotalGuard = anticipoFolioRefGuard && montoAnticipoRealGuard === 0 && esLineaCargoPrincipalGuard;
      // Ticket real de esta línea (por ticket dentro de una Factura Global) o,
      // si no trae uno (factura normal de un solo ticket, o el exceso "Venta
      // Sin Cobro"), la propia factura — ver comentario arriba sobre por qué
      // ya no se resta de la primera línea Caja/Bancos que aparezca.
      const ticketKeyLineaGuard = m.folioVentaTicket != null
        ? `${m.serieVentaTicket ?? cfdi.serie}|${m.folioVentaTicket}`
        : `${cfdi.serie}|${cfdi.folio}`;
      const restanteTicketGuard = montoCubiertoRestantePorTicketGuard.get(ticketKeyLineaGuard) ?? 0;
      let debeFinalGuard = Number(m.debe);
      let huboReduccionGuard = false;
      if (esLineaCargoPrincipalGuard && esLineaCajaOBancosGuard && debeFinalGuard > 0 && restanteTicketGuard > 0) {
        const reduccion = Math.min(restanteTicketGuard, debeFinalGuard);
        montoCubiertoRestantePorTicketGuard.set(ticketKeyLineaGuard, parseFloat((restanteTicketGuard - reduccion).toFixed(2)));
        debeFinalGuard = parseFloat((debeFinalGuard - reduccion).toFixed(2));
        huboReduccionGuard = true;
      }
      // Ver comentario equivalente en generarPropuesta sobre por qué la
      // reducción por ANTICIPO se separó del cruce de sucursal (caso real
      // H0-260800539, Reg 22C con cuentaCargo=Anticipos de Clientes).
      const esLineaCargoDeLaReglaGuard = m.cuentaId === (cuentaMap[rule?.cuentaCargo] ?? null);
      if (esLineaCargoPrincipalGuard && (esLineaCajaOBancosGuard || esLineaCargoDeLaReglaGuard)
          && montoAnticipoRestanteGuard > 0 && debeFinalGuard > 0) {
        const reduccionAnticipo = Math.min(montoAnticipoRestanteGuard, debeFinalGuard);
        montoAnticipoRestanteGuard = parseFloat((montoAnticipoRestanteGuard - reduccionAnticipo).toFixed(2));
        debeFinalGuard = parseFloat((debeFinalGuard - reduccionAnticipo).toFixed(2));
        huboReduccionGuard = true;
      }
      if (huboReduccionGuard && debeFinalGuard <= 0) continue; // línea totalmente cubierta
      todosLosMovimientos.push({
        ...cleanM,
        ...(huboReduccionGuard ? { debe: debeFinalGuard } : {}),
        cuentaFaltante: cleanM.cuentaId == null,
        centroCosto:    cc?.clave ?? cleanM.centroCosto ?? null,
        centroCostoId:  cc?.id    ?? null,
        ...(ocultarPorAnticipoTotalGuard ? { tipoOrigen: 'Cobro Sucursal', reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO } : {}),
      });
    }

    // Monto REALMENTE consumido en el loop — ver comentario equivalente en
    // generarYGuardar (`montoAnticipoConsumidoProp`).
    const montoAnticipoConsumidoGuard = parseFloat((montoAnticipoRealGuard - montoAnticipoRestanteGuard).toFixed(2));
    // Ver `_quitarEgresosAplicadosEnCierre`.
    if (egresoAnticipoGuard && montoAnticipoConsumidoGuard > 0) {
      for (const u of egresoAnticipoGuard.uuids ?? []) egresosAplicadosEnCierreGuard.add((u || '').toUpperCase());
    }
    // Anticipo sin NC — ver comentario equivalente en generarYGuardar.
    if (anticipoFolioRefGuard && montoAnticipoConsumidoGuard > 0) {
      // CON dato real — ver comentario equivalente en generarYGuardar.
      const cuentaAnticiposIdGuard = cuentaMap[CODIGO_CUENTA_ANTICIPOS_CLIENTES] ?? null;
      const cuentaIvaAnticipoIdGuard = cuentaMap[CODIGO_CUENTA_IVA_ANTICIPO] ?? null;
      const baseInfoGuard = {
        centroCosto: cc?.clave ?? null, centroCostoId: cc?.id ?? null,
        cfdiUuid: cfdi.uuid, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'OPA',
      };
      // Combo especial: 2+ anticipos combinados Y la venta va a ser revertida
      // por un Egreso real — ver comentario equivalente en generarPropuesta
      // (`ventasConComboEspecialAnticipoProp`). Prioridad sobre el desglose
      // por anticipo normal de abajo.
      const uuidVentaGuard = (cfdi.uuid || '').toUpperCase();
      // DESHABILITADO 2026-09-15 — ver comentario equivalente en
      // generarPropuesta (`esComboEspecialProp`).
      const esComboEspecialGuard = false && anticiposResueltosGuard.length > 1 && ventasConAnticipoRedirigidoGuard.has(uuidVentaGuard);
      if (esComboEspecialGuard) {
        const previosGuard = anticiposResueltosGuard.slice(0, -1);
        const ultimoGuard  = anticiposResueltosGuard[anticiposResueltosGuard.length - 1];
        const sumaPreviosGuard = previosGuard.reduce((s, a) => s + a.total, 0);
        const subtotalPreviosGuard = Math.round((sumaPreviosGuard / (1 + tasaIvaAnticipoEfectivaGuard)) * 100) / 100;
        const ivaPreviosGuard      = Math.round((sumaPreviosGuard - subtotalPreviosGuard) * 100) / 100;
        const subtotalUltimoGuard  = Math.round((ultimoGuard.total / (1 + tasaIvaAnticipoEfectivaGuard)) * 100) / 100;
        const ivaUltimoGuard       = Math.round((ultimoGuard.total - subtotalUltimoGuard) * 100) / 100;
        const refComboGuard   = `OPA-${anticiposResueltosGuard.map(a => a.folio).join('-')}`;
        const serieComboGuard = serieEgresoAnticipoGuard ?? refComboGuard;
        // Ver comentario equivalente en generarPropuesta: se guarda la
        // porción "previos" para que el Egreso la genere en SU propio
        // cfdiUuid con reglaNombre='OPA-REVERSION' (2 grupos, no 1).
        ventasConComboEspecialAnticipoGuard.set(uuidVentaGuard, {
          subtotalPrevios: subtotalPreviosGuard, ivaPrevios: ivaPreviosGuard,
          refCombo: refComboGuard, serieCombo: serieComboGuard,
        });
        const baseComboGuard = { ...baseInfoGuard, concepto: refComboGuard, serie: serieComboGuard };
        if (subtotalUltimoGuard > 0) {
          todosLosMovimientos.push({ ...baseComboGuard, cuentaId: cuentaAnticiposIdGuard, debe: subtotalUltimoGuard, haber: 0, cuentaFaltante: cuentaAnticiposIdGuard == null });
        }
        if (ivaUltimoGuard > 0) {
          todosLosMovimientos.push({ ...baseComboGuard, cuentaId: cuentaIvaAnticipoIdGuard, debe: ivaUltimoGuard, haber: 0, cuentaFaltante: cuentaIvaAnticipoIdGuard == null });
        }
      } else {
      const desglosePorAnticipoGuard = [];
      if (anticiposResueltosGuard.length > 1) {
        let restanteGuard = montoAnticipoConsumidoGuard;
        for (const a of anticiposResueltosGuard) {
          if (restanteGuard <= 0.004) break;
          const montoLinea = Math.round(Math.min(a.total, restanteGuard) * 100) / 100;
          if (montoLinea <= 0) continue;
          restanteGuard = parseFloat((restanteGuard - montoLinea).toFixed(2));
          desglosePorAnticipoGuard.push({ folio: a.folio, monto: montoLinea });
        }
      }
      if (desglosePorAnticipoGuard.length > 1) {
        for (const d of desglosePorAnticipoGuard) {
          const subtotalD = Math.round((d.monto / (1 + tasaIvaAnticipoEfectivaGuard)) * 100) / 100;
          const ivaD      = Math.round((d.monto - subtotalD) * 100) / 100;
          const refOpaD      = `OPA-${d.folio}`;
          const serieCierreD = serieEgresoAnticipoGuard ?? (cfdi.serie && cfdi.folio ? `${cfdi.serie}-${cfdi.folio}`.slice(0, 25) : null) ?? refOpaD;
          if (subtotalD > 0) {
            todosLosMovimientos.push({
              ...baseInfoGuard, cuentaId: cuentaAnticiposIdGuard,
              concepto: refOpaD, serie: serieCierreD, debe: subtotalD, haber: 0,
              cuentaFaltante: cuentaAnticiposIdGuard == null,
            });
          }
          if (ivaD > 0) {
            todosLosMovimientos.push({
              ...baseInfoGuard, cuentaId: cuentaIvaAnticipoIdGuard,
              concepto: refOpaD, serie: serieCierreD, debe: ivaD, haber: 0,
              cuentaFaltante: cuentaIvaAnticipoIdGuard == null,
            });
          }
        }
        // (bloque combinado de siempre omitido a propósito: ya se emitió arriba por anticipo)
      } else {
        const subtotalAnticipoGuard = Math.round((montoAnticipoConsumidoGuard / (1 + tasaIvaAnticipoEfectivaGuard)) * 100) / 100;
        const ivaAnticipoGuard      = Math.round((montoAnticipoConsumidoGuard - subtotalAnticipoGuard) * 100) / 100;
        const refOpaGuard = anticipoFolioRefGuard;
        // Columna C (serie) = folio del Egreso real cuando existe; columna H
        // (concepto) = siempre "OPA-..." — ver comentario equivalente en
        // generarPropuesta.
        const serieCierreGuard = serieEgresoAnticipoGuard ?? (cfdi.serie && cfdi.folio ? `${cfdi.serie}-${cfdi.folio}`.slice(0, 25) : null) ?? refOpaGuard;
        if (subtotalAnticipoGuard > 0) {
          todosLosMovimientos.push({
            ...baseInfoGuard, cuentaId: cuentaAnticiposIdGuard,
            concepto: refOpaGuard, serie: serieCierreGuard, debe: subtotalAnticipoGuard, haber: 0,
            cuentaFaltante: cuentaAnticiposIdGuard == null,
          });
        }
        if (ivaAnticipoGuard > 0) {
          todosLosMovimientos.push({
            ...baseInfoGuard, cuentaId: cuentaIvaAnticipoIdGuard,
            concepto: refOpaGuard, serie: serieCierreGuard, debe: ivaAnticipoGuard, haber: 0,
            cuentaFaltante: cuentaIvaAnticipoIdGuard == null,
          });
        }
      }
      }
    } else if (anticipoFolioRefGuard && montoAnticipoRealGuard === 0) {
      // SIN dato real en absoluto (fallback) — ver comentario equivalente en
      // generarYGuardar sobre por qué el caso "real>0 pero consumido=0" no
      // entra a ninguna rama a propósito.
      const montoVentasAnticipoGuard = parseFloat((Number(movVentasAbonoGuard?.haber ?? 0) + Number(movVentas0AbonoGuard?.haber ?? 0)).toFixed(2));
      const montoIvaAnticipoGuard    = movIvaAbonoGuard?.haber ?? 0;
      const refOpaGuard = anticipoFolioRefGuard; // ya viene armado como "OPA-..." (real o placeholder)
      const cuentaAnticiposIdGuard = cuentaMap[CODIGO_CUENTA_ANTICIPOS_CLIENTES] ?? null;
      const cuentaIvaAnticipoIdGuard = cuentaMap[CODIGO_CUENTA_IVA_ANTICIPO] ?? null;
      const baseInfoGuard = {
        centroCosto: cc?.clave ?? null, centroCostoId: cc?.id ?? null,
        cfdiUuid: cfdi.uuid, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'OPA',
      };
      // Ver comentario equivalente en generarPropuesta: Anticipos/IVA-anticipo
      // van de CARGO (visibles con 'OPA'); el Abono a Clientes que cierra la
      // CxC es ajuste interno oculto (neto cero contra el Cargo Clientes
      // original, también oculto).
      const baseInfoGuardOculto = { ...baseInfoGuard, tipoOrigen: 'Cobro Sucursal', reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO };
      const totalAnticipoGuard = Number(montoVentasAnticipoGuard) + Number(montoIvaAnticipoGuard);
      if (totalAnticipoGuard > 0) {
        todosLosMovimientos.push({
          ...baseInfoGuardOculto, cuentaId: cuentaMap[rule.cuentaCargo] ?? null,
          concepto: refOpaGuard, serie: refOpaGuard, debe: 0, haber: totalAnticipoGuard,
          cuentaFaltante: (cuentaMap[rule.cuentaCargo] ?? null) == null,
        });
      }
      // Ver comentario equivalente en generarPropuesta: columna C = serie-folio
      // real de la venta, columna H = folio del anticipo.
      if (Number(montoVentasAnticipoGuard) > 0) {
        todosLosMovimientos.push({
          ...baseInfoGuard, cuentaId: cuentaAnticiposIdGuard,
          concepto: refOpaGuard, serie: movVentasAbonoGuard?.serie ?? refOpaGuard, debe: montoVentasAnticipoGuard, haber: 0,
          cuentaFaltante: cuentaAnticiposIdGuard == null,
        });
      }
      if (Number(montoIvaAnticipoGuard) > 0) {
        todosLosMovimientos.push({
          ...baseInfoGuard, cuentaId: cuentaIvaAnticipoIdGuard,
          concepto: refOpaGuard, serie: movIvaAbonoGuard?.serie ?? refOpaGuard, debe: montoIvaAnticipoGuard, haber: 0,
          cuentaFaltante: cuentaIvaAnticipoIdGuard == null,
        });
      }
    }

    // Saldo a favor generado por esta Devolución — ver comentario
    // equivalente en generarPropuesta (bug de doble-contabilización con
    // Anticipos, corregido 2026-09-04).
    const lineasSaldoFavorGuard = rule?.cuentaIvaAnticipo ? [] : await _inyectarSaldoFavorGenerado({
      cfdi, mapaGenerados: mapaSaldosFavorGeneradosGuard,
      cuentaSaldoFavorId: cuentaSaldoFavorIdGuard, cuentaIvaSaldoFavorId: cuentaIvaSaldoFavorIdGuard,
      cuentaCajaId: cuentaMap[CODIGO_CUENTA_CAJA] ?? null, cuentaBancosId: cuentaMap[CODIGO_CUENTA_BANCOS] ?? null,
      cc, rfc, origenesConvertidosAAnticipo: origenesConvertidosAAnticipoGuard,
      anticiposClasificados: anticiposClasificadosGuard,
    });
    for (const linea of lineasSaldoFavorGuard) {
      todosLosMovimientos.push(linea);
    }
    // Cierra el Abono de Caja/Bancos/Clientes de la Devolución — ver
    // comentario equivalente en generarPropuesta.
    if (lineasSaldoFavorGuard.length > 0) {
      const montoSaldoFavorGuard = lineasSaldoFavorGuard.reduce((s, l) =>
        s + (Number(l.haber) || 0) + (l._ajusteConsolidadoSF ? Math.abs(Number(l.debe) || 0) : 0), 0);
      const abonoDevolucionGuard = movs.find(m => Number(m.haber) > 0);
      if (abonoDevolucionGuard && montoSaldoFavorGuard > 0) {
        // Ver comentario equivalente en generarPropuesta: esta línea de
        // cierre SIEMPRE se oculta, sin importar si el SF es visible u
        // oculto — es un ajuste interno puro, nunca un cargo real.
        todosLosMovimientos.push({
          ...abonoDevolucionGuard,
          debe:           montoSaldoFavorGuard,
          haber:          0,
          cuentaFaltante: abonoDevolucionGuard.cuentaId == null,
          centroCosto:    cc?.clave ?? abonoDevolucionGuard.centroCosto ?? null,
          centroCostoId:  cc?.id    ?? null,
          tipoOrigen:  'Cobro Sucursal',
          reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO,
        });
      }
    }

    // Ver comentario equivalente en generarPropuesta.
    if (ppdCubiertaGuard && rule?.cuentaCargo && (cuentaMap[rule.cuentaCargo] ?? null)) {
      // Reutiliza concepto/serie de la línea de Cargo normal — ver comentario
      // equivalente en generarPropuesta.
      const cargoOriginalGuard = movs.find(m => m._esCargoPrincipal === true)
        ?? movs.find(m => m.cuentaId === (cuentaMap[rule.cuentaCargo] ?? null) && m.debe > 0);
      const serieCfdiGuard = cargoOriginalGuard?.serie ?? ([cfdi.serie, cfdi.folio].filter(Boolean).join('-').slice(0, 25) || null);
      // Ver comentario equivalente en generarPropuesta: hay que anteponer el
      // nombre del cliente aquí mismo (esta línea no pasa por
      // enriquecerConceptoConCliente).
      const conceptoConClienteGuard = [cfdi.receptor?.nombre, cargoOriginalGuard?.concepto ?? serieCfdiGuard].filter(Boolean).join(' / ');
      todosLosMovimientos.push({
        cuentaId:      cuentaMap[rule.cuentaCargo],
        cuentaFaltante: false,
        concepto:      conceptoConClienteGuard,
        debe:          0,
        haber:         ppdCubiertaGuard.monto,
        serie:         serieCfdiGuard,
        centroCosto:   cc?.clave ?? null,
        centroCostoId: cc?.id    ?? null,
        // Ver comentario equivalente en generarPropuesta: obligatorio para
        // que exportContpaqXlsx la clasifique en el bloque de Crédito.
        metodoPago:    'PPD',
        // Ver comentario equivalente en generarPropuesta: al final del
        // apartado de Crédito, no junto a sus hermanas.
        tipoOrigen:    'Cobro Sucursal',
        reglaNombre:   ppdCubiertaGuard.reglaNombre,
        cfdiUuid:      cfdi.uuid,
      });
    }
  }
  _quitarEgresosAplicadosEnCierre(todosLosMovimientos, egresosAplicadosEnCierreGuard);

  // SF GEN-huérfanos — ver comentario equivalente en generarPropuesta.
  if (cuentaSaldoFavorIdGuard && cuentaIvaSaldoFavorIdGuard) {
    const ccOrfanosGuard = serieDelCentroGuard ? (ccBySerieMap[serieDelCentroGuard] ?? null) : null;
    const clavesConsumidasGuard = new Set(
      cfdisConNCGuard
        .filter(c => c.tipoDeComprobante === 'E')
        .map(c => {
          const marcador = (c.documentosRelacionados ?? [])
            .find(d => TIPO_MARCADORES_DEV.includes((d.Serie ?? '').toUpperCase()) && d.Folio);
          return marcador ? `${marcador.Serie}|${marcador.Folio}` : null;
        })
        .filter(Boolean),
    );
    for (const [key, generado] of mapaSaldosFavorGeneradosGuard) {
      if (clavesConsumidasGuard.has(key)) continue;
      if (!generado?.monto && !(generado?.oculto && generado?.montoGenerado)) continue;
      // Ver comentario equivalente en generarPropuesta ("SF GEN-huérfanos").
      if (generado?.anticipoReferencia) continue;
      // Huérfano oculto: `generado.monto` es el sobrante (< $50) del día → "Otros Ingresos"
      // (ver `SOBRANTE_MAX_SF_OCULTO`), igual que en `_inyectarSaldoFavorGenerado`.
      // Sin usar en absoluto y menor a $50 → también "Otros Ingresos" (ver
      // comentario equivalente en generarPropuesta).
      // Oculto con sobrante que queda como SF (ver `ocultoParcialMismoDia`) → SF visible.
      const reglaSFG = ((generado.oculto && !generado.sobranteSFVisible) || ((Number(generado.montoUsadoKore) || 0) < 0.01 && (Number(generado.monto) || 0) < 50))
        ? ETIQUETA_SALDO_FAVOR_MENOR_SIN_USAR
        : 'SF';
      const subtotalG = Math.round((generado.monto / 1.16) * 100) / 100;
      const ivaG      = Math.round((generado.monto - subtotalG) * 100) / 100;
      const serieFolioVentaG = [generado.ventaSerie, generado.ventaFolio].filter(Boolean).join('-') || null;
      const nombreOrigenGenGuard = await _nombreClienteVentaOrigen(rfc, generado.ventaSerie, generado.ventaFolio);
      const conceptoGenGuard = [nombreOrigenGenGuard, serieFolioVentaG].filter(Boolean).join(' / ') || key;
      const baseG = {
        concepto:       conceptoGenGuard,
        serie:          serieFolioVentaG,
        centroCosto:    ccOrfanosGuard?.clave ?? null,
        centroCostoId:  ccOrfanosGuard?.id    ?? null,
        cfdiUuid:       null,
        cuentaFaltante: false,
        tipoOrigen:     'Cobro Sucursal',
        reglaNombre:    reglaSFG,
        debe:           0,
      };
      if ((Number(generado.monto) || 0) >= 0.01) {
        todosLosMovimientos.push({ ...baseG, cuentaId: cuentaSaldoFavorIdGuard,    haber: subtotalG });
        todosLosMovimientos.push({ ...baseG, cuentaId: cuentaIvaSaldoFavorIdGuard, haber: ivaG     });
      }
      // Generación sin CFDI oculta (generada y usada el mismo día/almacén):
      // lo USADO también se registra, como SF-OCULTO, para que la generación
      // completa aparezca en "Movimientos de Saldos a Favor" (confirmado con el
      // usuario 2026-09-24, caso real Puerto Escondido DEV-057750 $7,790.37);
      // el sobrante (arriba, SF-MENOR-SIN-USAR) sigue yendo a Otros Ingresos.
      // Partido por cuenta como diferencia contra el total, para que sumado al
      // sobrante dé exacto el subtotal/IVA de lo generado.
      if (generado.oculto && (Number(generado.montoGenerado) || 0) - (Number(generado.monto) || 0) >= 0.01) {
        const totalGenGuard = Math.round((Number(generado.montoGenerado) || 0) * 100) / 100;
        const subTotalGenGuard = Math.round((totalGenGuard / 1.16) * 100) / 100;
        const ivaTotalGenGuard = Math.round((totalGenGuard - subTotalGenGuard) * 100) / 100;
        const baseGOculto = { ...baseG, reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO };
        todosLosMovimientos.push({ ...baseGOculto, cuentaId: cuentaSaldoFavorIdGuard,    haber: Math.round((subTotalGenGuard - subtotalG) * 100) / 100 });
        todosLosMovimientos.push({ ...baseGOculto, cuentaId: cuentaIvaSaldoFavorIdGuard, haber: Math.round((ivaTotalGenGuard - ivaG) * 100) / 100 });
      }
    }
  }

  // Retiros en EFECTIVO de saldo a favor (ABO) — ver comentario equivalente
  // en generarPropuesta.
  if (cuentaMap[CODIGO_CUENTA_CAJA] && ajustesEfectivoRetiroSFGuard.length) {
    const ccRetiroGuard = serieDelCentroGuard ? (ccBySerieMap[serieDelCentroGuard] ?? null) : null;
    for (const ret of ajustesEfectivoRetiroSFGuard) {
      const serieFolioRetiroG = [ret.ventaSerie, ret.ventaFolio].filter(Boolean).join('-') || null;
      todosLosMovimientos.push({
        concepto:       serieFolioRetiroG ?? 'Retiro de saldo a favor',
        serie:          serieFolioRetiroG,
        centroCosto:    ccRetiroGuard?.clave ?? null,
        centroCostoId:  ccRetiroGuard?.id    ?? null,
        cfdiUuid:       null,
        cuentaFaltante: false,
        tipoOrigen:     'Ajuste Consolidado SF',
        reglaNombre:    'SF-RETIRO-EFECTIVO',
        formaPago:      '01',
        cuentaId:       cuentaMap[CODIGO_CUENTA_CAJA],
        debe:           -ret.monto,
        haber:          0,
        _ajusteConsolidadoSF: true,
      });
    }
  }

  _fase(`mapeoCfdis(${cfdiConRegla.length})`);

  // Facturas tipo I canceladas en SAT sin NC/sustituto que las compense, con
  // cobro real encontrado en cajas — ver comentario equivalente en
  // generarPropuesta.
  for (const cfdiCanceladaGuard of cfdisCanceladasSinCompensarGuard) {
    const keyCanceladaGuard = `${cfdiCanceladaGuard.serie}|${cfdiCanceladaGuard.folio}`;
    const formasPagoRealCanceladaGuard = desglosePagoRealMapGuard.get(keyCanceladaGuard) ?? [];
    if (!formasPagoRealCanceladaGuard.length) continue;
    const ccCanceladaGuard = cfdiCanceladaGuard.serie ? (ccBySerieMap[cfdiCanceladaGuard.serie] ?? null) : null;
    const conceptoCanceladaGuard = [
      cfdiCanceladaGuard.receptor?.nombre ?? 'CLIENTE NO IDENTIFICADO',
      `${cfdiCanceladaGuard.serie}-${cfdiCanceladaGuard.folio}`,
      '(factura cancelada, cobro real)',
    ].filter(Boolean).join(' / ');
    for (const fp of formasPagoRealCanceladaGuard) {
      const montoLineaCanceladaGuard = Math.round((Number(fp.monto) || 0) * 100) / 100;
      if (montoLineaCanceladaGuard <= 0) continue;
      const esEfectivoCanceladaGuard = (fp.claveSat ?? '').trim() === '01';
      todosLosMovimientos.push({
        concepto:       conceptoCanceladaGuard,
        serie:          `${cfdiCanceladaGuard.serie}-${cfdiCanceladaGuard.folio}`,
        centroCosto:    ccCanceladaGuard?.clave ?? null,
        centroCostoId:  ccCanceladaGuard?.id    ?? null,
        cfdiUuid:       cfdiCanceladaGuard.uuid,
        cuentaId:       esEfectivoCanceladaGuard ? (cuentaMap[CODIGO_CUENTA_CAJA] ?? null) : (cuentaMap[CODIGO_CUENTA_BANCOS] ?? null),
        debe:           montoLineaCanceladaGuard,
        haber:          0,
        tipoOrigen:     'Venta',
        reglaNombre:    'FACTURA-CANCELADA-COBRO-REAL',
        formaPago:      (fp.claveSat ?? '').trim() || null,
        _cfdiInfo: {
          uuid: cfdiCanceladaGuard.uuid, tipo: cfdiCanceladaGuard.tipoDeComprobante, emisor: cfdiCanceladaGuard.emisor?.rfc,
          total: cfdiCanceladaGuard.total, fecha: cfdiCanceladaGuard.fecha, sinRegla: false, comparisonStatus: null,
        },
      });
    }
  }

  // Cobros sin factura — ver comentario equivalente en generarPropuesta.
  if (tipoCfdi === 'I' && centroCostoId && fechaInicio && fechaFin) {
    const cobrosSinFacturaGuard = await _cobrosSinFacturaPorCentro({ rfc, centro: serieDelCentroGuard, fechaInicio, fechaFin });
    const ccSinFacturaGuard = serieDelCentroGuard ? (ccBySerieMap[serieDelCentroGuard] ?? null) : null;
    for (const t of cobrosSinFacturaGuard) {
      const cuentaDestinoSFG = t.clave === '01' ? (cuentaMap[CODIGO_CUENTA_CAJA] ?? null) : (cuentaMap[CODIGO_CUENTA_BANCOS] ?? null);
      if (!cuentaDestinoSFG || t.monto <= 0) continue;
      todosLosMovimientos.push({
        concepto:      `${t.pendienteFactura ? 'Cobro pendiente de facturar' : t.enGlobal ? `Cobro en Factura Global ${t.enGlobal}` : 'Cobros sin factura'} / ${t.ventaSerie}-${t.ventaFolio}`,
        serie:         null,
        centroCosto:   ccSinFacturaGuard?.clave ?? null,
        centroCostoId: ccSinFacturaGuard?.id    ?? null,
        cfdiUuid:      null,
        cuentaId:      cuentaDestinoSFG,
        debe:          t.monto,
        haber:         0,
        tipoOrigen:    'Venta',
        reglaNombre:   t.pendienteFactura ? ETIQUETA_COBRO_PENDIENTE_FACTURA : 'COBRO-SIN-FACTURA',
        ...(t.pendienteFactura ? { ventaFecha: t.diaCobro } : {}),
        formaPago:     t.clave,
        serieVentaTicket: t.ventaSerie,
        folioVentaTicket: t.ventaFolio,
      });
    }
  }

  // Saldo a favor usado en otro día (factura tardía) — ver comentario
  // equivalente en generarPropuesta.
  let sfTardioGuard = [];
  if (tipoCfdi === 'I' && centroCostoId && fechaInicio && fechaFin
      && cuentaMap[CODIGO_CUENTA_SALDO_FAVOR] && cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR]) {
    sfTardioGuard = await _sfUsadoAntesDeFacturarPorCentro({ rfc, centro: serieDelCentroGuard, fechaInicio, fechaFin });
    const ccSfTardioGuard = serieDelCentroGuard ? (ccBySerieMap[serieDelCentroGuard] ?? null) : null;
    for (const d of sfTardioGuard) {
      const subtotalG = Math.round((d.monto / 1.16) * 100) / 100;
      const ivaG = Math.round((d.monto - subtotalG) * 100) / 100;
      // Ver comentario equivalente en generarPropuesta (venta que generó el saldo).
      const referenciaVentaG = [d.origenSerie, d.origenFolio].filter(Boolean).join('-')
        || [d.ventaSerie, d.ventaFolio].filter(Boolean).join('-') || null;
      const nombreOrigenTardioG = await _nombreClienteVentaOrigen(rfc, d.origenSerie, d.origenFolio);
      const conceptoSfTardioG = [nombreOrigenTardioG ?? d.nombreCliente, referenciaVentaG].filter(Boolean).join(' / ');
      const baseSfTardioG = {
        concepto: conceptoSfTardioG, serie: referenciaVentaG,
        centroCosto: ccSfTardioGuard?.clave ?? null, centroCostoId: ccSfTardioGuard?.id ?? null,
        cfdiUuid: d.facturaUuid ?? null, cuentaFaltante: false,
        tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'SF', haber: 0,
      };
      todosLosMovimientos.push({ ...baseSfTardioG, cuentaId: cuentaMap[CODIGO_CUENTA_SALDO_FAVOR],    debe: subtotalG });
      todosLosMovimientos.push({ ...baseSfTardioG, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR], debe: ivaG });
    }
  }

  // Saldo a favor usado sin factura sincronizada — ver comentario equivalente
  // en generarPropuesta (`saldoFavorUsadoSinFacturaProp`).
  if (tipoCfdi === 'I' && cuentaMap[CODIGO_CUENTA_SALDO_FAVOR] && cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR]) {
    const ccSinFacturaGuard = serieDelCentroGuard ? (ccBySerieMap[serieDelCentroGuard] ?? null) : null;
    // Evita duplicar con `sfTardioGuard` — ver comentario equivalente en
    // generarPropuesta.
    const yaCubiertoPorSfTardioGuard = new Set(
      sfTardioGuard.map(d => `${d.ventaSerie}|${d.ventaFolio}|${(Math.round((Number(d.monto) || 0) * 100) / 100).toFixed(2)}`),
    );
    for (const { detalle } of saldoFavorUsadoSinFacturaGuard) {
      for (const d of (detalle ?? [])) {
        const monto = Math.abs(Number(d.monto) || 0);
        if (monto <= 0) continue;
        const dedupeKeySinFacturaGuard = `${d._consumidoraSerie}|${d._consumidoraFolio}|${monto.toFixed(2)}`;
        if (yaCubiertoPorSfTardioGuard.has(dedupeKeySinFacturaGuard)) continue;
        const subtotalSFG = Math.round((monto / 1.16) * 100) / 100;
        const ivaSFG = Math.round((monto - subtotalSFG) * 100) / 100;
        const referenciaVentaSFG = [d.ventaSerie, d.ventaFolio].filter(Boolean).join('-')
          || [d.serieOrigen, d.folioOrigen].filter(Boolean).join('-') || null;
        const nombreOrigenSFG = await _nombreClienteVentaOrigen(rfc, d.ventaSerie, d.ventaFolio);
        const baseSinFacturaGuard = {
          concepto: [nombreOrigenSFG, referenciaVentaSFG].filter(Boolean).join(' / ') || referenciaVentaSFG, serie: referenciaVentaSFG,
          centroCosto: ccSinFacturaGuard?.clave ?? null, centroCostoId: ccSinFacturaGuard?.id ?? null,
          cfdiUuid: null, cuentaFaltante: false,
          tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'SF', haber: 0,
          // Origen oculto — ver comentario equivalente en generarPropuesta.
          ...(devsOcultosSFGuard.has(`${d.serieOrigen}|${d.folioOrigen}`)
            ? { tipoOrigen: 'Cobro Sucursal', reglaNombre: ETIQUETA_SALDO_FAVOR_OCULTO } : {}),
        };
        todosLosMovimientos.push({ ...baseSinFacturaGuard, cuentaId: cuentaMap[CODIGO_CUENTA_SALDO_FAVOR],    debe: subtotalSFG });
        todosLosMovimientos.push({ ...baseSinFacturaGuard, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR], debe: ivaSFG });
      }
    }
    // Puntos/Club Tuberos con el mismo hueco — ver comentario equivalente en
    // generarPropuesta.
    if (puntosUsadoSinFacturaGuard > 0 && ccSinFacturaGuard) {
      const prevPuntosGuard = puntosAcumuladosGuard.get(ccSinFacturaGuard.id) ?? { monto: 0, centroCosto: ccSinFacturaGuard };
      prevPuntosGuard.monto = parseFloat((prevPuntosGuard.monto + puntosUsadoSinFacturaGuard).toFixed(2));
      puntosAcumuladosGuard.set(ccSinFacturaGuard.id, prevPuntosGuard);
    }
  }

  _fase('canceladas+erpCobrosSinFactura+sfTardio');

  // Puntos/Club Tuberos consolidado del batch — ver comentario equivalente en
  // generarPropuesta.
  for (const { monto, centroCosto: ccPuntosGuard } of puntosAcumuladosGuard.values()) {
    if (monto <= 0 || !cuentaMap[CODIGO_CUENTA_CLUB_TUBEROS] || !cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR]) continue;
    const subtotalGuard = Math.round((monto / 1.16) * 100) / 100;
    const ivaGuard = Math.round((monto - subtotalGuard) * 100) / 100;
    const conceptoConsolidadoGuard = `CLIENTE DE MOSTRADOR SUC. ${ccPuntosGuard?.sucursal ?? ccPuntosGuard?.clave ?? ''}`.trim();
    const baseConsolidadoGuard = {
      concepto: conceptoConsolidadoGuard, centroCosto: ccPuntosGuard?.clave ?? null, centroCostoId: ccPuntosGuard?.id ?? null,
      haber: 0, cfdiUuid: null, tipoOrigen: TIPO_ORIGEN_CARGO_ESPECIAL, reglaNombre: 'PAGO', cuentaFaltante: false,
    };
    todosLosMovimientos.push({ ...baseConsolidadoGuard, cuentaId: cuentaMap[CODIGO_CUENTA_CLUB_TUBEROS] ?? null, debe: subtotalGuard });
    todosLosMovimientos.push({ ...baseConsolidadoGuard, cuentaId: cuentaMap[CODIGO_CUENTA_IVA_SALDO_FAVOR] ?? null, debe: ivaGuard });
  }

  // Facturas PPD cobradas en otra sucursal cuya VENTA ORIGINAL no cae en el
  // lote de hoy — ver comentario equivalente en generarPropuesta.
  const uuidsPPDManejadosGuard = new Set(cfdiConRegla.map(({ cfdi: c }) => c.uuid?.toUpperCase()).filter(Boolean));
  const uuidsPPDOrfanosGuard = [...facturasPPDCubiertasGuard.keys()].filter(u => !uuidsPPDManejadosGuard.has(u));
  if (uuidsPPDOrfanosGuard.length) {
    const satOrfanosGuard = await CFDI.find({ uuid: { $in: uuidsPPDOrfanosGuard }, source: 'SAT' })
      .select('uuid tipoDeComprobante metodoPago formaPago fecha folio serie emisor receptor conceptos impuestos').lean();
    const erpOrfanosGuard = await CFDI.find({ uuid: { $in: uuidsPPDOrfanosGuard }, source: 'ERP' })
      .select('uuid formaPago metodoPago conceptos impuestos').lean();
    const erpOrfanosMapGuard = Object.fromEntries(erpOrfanosGuard.map(c => [c.uuid, c]));
    for (const cfdiOrfanoGuard of satOrfanosGuard) {
      const erpOrfG = erpOrfanosMapGuard[cfdiOrfanoGuard.uuid];
      const cfdiFinalOrfG = {
        ...cfdiOrfanoGuard,
        formaPago:  cfdiOrfanoGuard.formaPago  || erpOrfG?.formaPago,
        metodoPago: cfdiOrfanoGuard.metodoPago || erpOrfG?.metodoPago,
        conceptos:  erpOrfG?.conceptos?.length ? erpOrfG.conceptos : cfdiOrfanoGuard.conceptos,
        impuestos:  erpOrfG?.impuestos ?? cfdiOrfanoGuard.impuestos,
      };
      const ruleOrfanoGuard = mappingSvc.findRuleInList(cfdiFinalOrfG, rules);
      if (!ruleOrfanoGuard?.cuentaCargo) continue;
      let cuentaCargoIdOrfanoGuard = cuentaMap[ruleOrfanoGuard.cuentaCargo];
      if (!cuentaCargoIdOrfanoGuard) {
        const rowOrfanoGuard = await AccountPlan.findOne({ where: { codigo: ruleOrfanoGuard.cuentaCargo }, attributes: ['id'], raw: true });
        cuentaCargoIdOrfanoGuard = rowOrfanoGuard?.id ?? null;
        if (cuentaCargoIdOrfanoGuard) cuentaMap[ruleOrfanoGuard.cuentaCargo] = cuentaCargoIdOrfanoGuard;
      }
      if (!cuentaCargoIdOrfanoGuard) continue;
      const ppdCubiertaOrfanoGuard = facturasPPDCubiertasGuard.get(cfdiOrfanoGuard.uuid.toUpperCase());
      const ccOrfanoGuard = cfdiFinalOrfG.serie ? (ccBySerieMap[cfdiFinalOrfG.serie] ?? null) : null;
      const serieCfdiOrfanoGuard = [cfdiFinalOrfG.serie, cfdiFinalOrfG.folio].filter(Boolean).join('-').slice(0, 25) || null;
      const conceptoOrfanoGuard = [cfdiFinalOrfG.receptor?.nombre, serieCfdiOrfanoGuard].filter(Boolean).join(' / ');
      todosLosMovimientos.push({
        cuentaId:      cuentaCargoIdOrfanoGuard,
        cuentaFaltante: false,
        concepto:      conceptoOrfanoGuard,
        debe:          0,
        haber:         ppdCubiertaOrfanoGuard.monto,
        serie:         serieCfdiOrfanoGuard,
        centroCosto:   ccOrfanoGuard?.clave ?? null,
        centroCostoId: ccOrfanoGuard?.id    ?? null,
        metodoPago:    'PPD',
        tipoOrigen:    'Cobro Sucursal',
        reglaNombre:   ppdCubiertaOrfanoGuard.reglaNombre,
        cfdiUuid:      cfdiOrfanoGuard.uuid,
      });
    }
  }

  // Sustitutos excluidos automáticamente por riesgo de doble conteo — ver
  // _particionarSustitutosPorRiesgo. Los "normales" (sin riesgo detectado) no
  // generan advertencia: ya están contabilizados igual que cualquier CFDI.
  if (anticiposACobranzaGuard.length) {
    advertencias.push(`ℹ ${anticiposACobranzaGuard.length} anticipo(s) que salieron del sobrante de un depósito de cobranza (cuentas PPD con complemento) no se registran aquí: van en la póliza de Cobranza — ${anticiposACobranzaGuard.join(', ')}`);
  }
  _avisoNcsAnticipoYaAplicadas(advertencias, ncsAnticipoYaAplicadasGuard);
  if (sustitutosGuard.length) {
    advertencias.push(
      `⚠ ${sustitutosGuard.length} CFDI(s) sustituto(s) excluido(s) automáticamente de esta póliza por riesgo de doble conteo — revisa "sustitutosExcluidos" antes de incorporarlos manualmente`,
    );
    for (const s of sustitutosGuard.slice(0, 5)) {
      const motivoTxt = s.motivo === 'ya_contabilizado_en_numo'
        ? 'el original ya tiene póliza contabilizada en Numo'
        : `el original es de un periodo anterior (${s.originales.map(o => `${o.periodo ?? '?'}/${o.ejercicio ?? '?'}`).join(', ')})`;
      advertencias.push(`  • ${s.uuid?.slice(0, 8)}… sustituye a ${s.sustituyeA.map(u => u.slice(0, 8)).join(', ')}… — ${motivoTxt}`);
    }
    if (sustitutosGuard.length > 5) advertencias.push(`  … y ${sustitutosGuard.length - 5} más`);
  }
  // Sustitutos del MISMO periodo: se contabilizaron automático — ver
  // comentario equivalente en generarPropuesta.
  if (sustitutosMismoPeriodoGuard.length) {
    advertencias.push(
      `ℹ ${sustitutosMismoPeriodoGuard.length} cancelación(es) con sustitución del mismo periodo contabilizada(s) automático (original + asiento de reversión, sustituto normal)`,
    );
  }

  // Cobros de sucursales — ya calculado arriba (antes del loop de reglas),
  // ver `movsPuenteGuard`. Se agrega ANTES de calcular folios para que entre
  // en el mismo cálculo de rango/chunking que el resto.
  todosLosMovimientos.push(...movsPuenteGuard);

  // Cobros de series ajenas recibidos físicamente en ESTA sucursal —
  // ver comentario equivalente en generarPropuesta (lógica idéntica).
  const _ccCobradoraGuard = serieDelCentroGuard ? (ccBySerieMap[serieDelCentroGuard] ?? null) : null;
  if (cobrosCobradoraDirectaGuard.length > 0 && _ccCobradoraGuard) {
    const cuentaCajaIdCos   = cuentaMap[CODIGO_CUENTA_CAJA]   ?? null;
    const cuentaBancosIdCos = cuentaMap[CODIGO_CUENTA_BANCOS] ?? null;
    // Mismo criterio de dedup que en generarPropuesta — ver comentario allá.
    const _uuidsYaEnPuenteGuard = new Set(
      movsPuenteGuard
        .filter(m => m.tipoOrigen === 'Cobro Sucursal' && m.cfdiUuid)
        .map(m => m.cfdiUuid.toUpperCase()),
    );
    const _foliosYaEnPuenteGuard = new Set(
      movsPuenteGuard.filter(m => m.tipoOrigen === 'Cobro Sucursal' && m.folio != null).map(m => String(m.folio)),
    );
    for (const { claveSat, monto, claveFac, serFolTicket, nombre, folioOrigen, cfdiUuid } of cobrosCobradoraDirectaGuard) {
      const esEfe    = claveSat === '01';
      const cuentaCos = esEfe ? cuentaCajaIdCos : cuentaBancosIdCos;
      if (!cuentaCos || monto <= 0) continue;
      // Concepto: documento relacionado (serieVenta-folioVenta), nunca la
      // factura (`claveFac`) — ver comentario equivalente en generarPropuesta.
      const _serFolG = serFolTicket || (claveFac ?? '');
      if (cfdiUuid && _uuidsYaEnPuenteGuard.has(cfdiUuid.toUpperCase())) continue;
      if (folioOrigen != null && _foliosYaEnPuenteGuard.has(String(folioOrigen))) continue;
      const _conceptoG = nombre ? `${nombre} / ${_serFolG}` : _serFolG;
      const baseCos = {
        concepto:      _conceptoG.slice(0, 255) || 'Cobro Suc. Ajena',
        centroCosto:   _ccCobradoraGuard.clave ?? null,
        centroCostoId: _ccCobradoraGuard.id    ?? null,
        // Ver comentario equivalente en generarPropuesta -- nunca el literal
        // 'COS' (salía "COS-COS" en vez de "COS-EFECTIVO"/"COS-TARJETA").
        reglaNombre:   esEfe ? 'EFECTIVO' : (claveSat === '04' || claveSat === '28') ? 'TARJETA' : null,
        formaPago:     claveSat || null,
      };
      // Mismo criterio que en generarPropuesta (ver comentario allá): Efectivo
      // se puede mover entre sucursales (Abono a la misma cuenta, emparejado
      // por cfdiUuid, ambas líneas se sacan del consolidado). Tarjeta/
      // Transferencia NUNCA se mueven — el banco ya depositó aquí — así que su
      // Abono va a la cuenta puente, para que el Cargo sí cuente en el
      // consolidado.
      // `cfdiUuid` se conserva SIEMPRE (2026-09-04) — ver comentario equivalente en generarPropuesta.
      todosLosMovimientos.push({ ...baseCos, cuentaId: cuentaCos, cfdiUuid: cfdiUuid ?? null, tipoOrigen: 'Venta', debe: monto, haber: 0 });
      if (esEfe) {
        todosLosMovimientos.push({ ...baseCos, cuentaId: cuentaCos, cfdiUuid: cfdiUuid ?? null, tipoOrigen: 'Cobro Sucursal', debe: 0, haber: monto });
      } else {
        // Concepto distinto al del Cargo — ver comentario equivalente en generarPropuesta.
        todosLosMovimientos.push({
          ...baseCos, cuentaId: cuentaMap[CODIGO_CUENTA_PUENTE_SUCURSALES] ?? null,
          concepto: `${baseCos.concepto} (cruce sucursal)`.slice(0, 255),
          cfdiUuid: null, tipoOrigen: 'Cobro Sucursal', debe: 0, haber: monto,
        });
      }
    }
  }

  // Reversión de originales cancelados-con-sustitución del mismo periodo —
  // ver comentario equivalente en generarPropuesta. Se agrega ANTES de la
  // transacción de guardado para que quede persistida junto con el resto.
  if (sustitutosMismoPeriodoGuard.length) {
    const uuidsOriginalesMismoPeriodoGuard = new Set(sustitutosMismoPeriodoGuard.flatMap(s => s.sustituyeA));
    const reversionesGuard = todosLosMovimientos
      .filter(m => m.cfdiUuid && uuidsOriginalesMismoPeriodoGuard.has(m.cfdiUuid.toUpperCase()))
      .map(m => ({
        ...m,
        debe:        m.haber,
        haber:       m.debe,
        tipoOrigen:  'Cancelación por Sustitución',
        reglaNombre: `Reversión — ${m.reglaNombre ?? ''}`.trim(),
      }));
    todosLosMovimientos.push(...reversionesGuard);
  }

  _fase('puntos+ppdOrfanos+reversiones');

  // Hoja "MOSTRADOR": depósitos de Bancos de las facturas que quedaron como
  // "Venta Sin Cobro" (remisiones cobradas días antes) — informativo, ver
  // mostrador.service.js. Si falla, la póliza se guarda igual sin la hoja.
  let movimientosMostradorGuard = [];
  let depositosPendientesGuard = [];
  if (tipoCfdi === 'I') {
    // "PENDIENTE GENERAR FACTURA": depósitos de Bancos DEL DÍA de remisiones
    // PPD ya pagadas, "POR FACTURAR" y sin factura, de las series de esta
    // sucursal (todas si no hay centro).
    try {
      const seriesSucursal = Object.entries(ccBySerieMap ?? {})
        .filter(([, c]) => !centroCostoId || String(c.id) === String(centroCostoId))
        .map(([serie]) => serie);
      const pendientes = await detectarDepositosPendientesFactura({ rfc, series: seriesSucursal, fechaInicio, fechaFin });
      depositosPendientesGuard = pendientes.depositos;
      if (pendientes.remisionesSinRespuesta) {
        advertencias.push(`⚠ Kore no respondió ${pendientes.remisionesSinRespuesta} remisión(es) — la tabla "PENDIENTE GENERAR FACTURA" puede estar incompleta; regenera más tarde.`);
      }
    } catch (err) {
      advertencias.push(`⚠ No se pudo armar la tabla "PENDIENTE GENERAR FACTURA": ${err.message}`);
    }
    try {
      movimientosMostradorGuard = await detectarMovimientosMostrador({ rfc, cfdis: cfdisSinPolizaFinalGuardFiltrado, movimientos: todosLosMovimientos });
    } catch (err) {
      advertencias.push(`⚠ No se pudo armar la hoja MOSTRADOR: ${err.message}`);
    }
    // Solo lo que la hoja enseña: facturas globales y depósitos PPD "POR
    // FACTURAR" ya facturados a nombre del cliente.
    const globalesMostrador = movimientosMostradorGuard.filter(f => f.esGlobal).length;
    const ppdClienteMostrador = movimientosMostradorGuard
      .filter(f => !f.esGlobal).flatMap(f => f.depositos ?? []).filter(d => d.ppdPorFacturar).length;
    if (globalesMostrador || ppdClienteMostrador || depositosPendientesGuard.length) {
      advertencias.push(`ℹ Hoja "MOSTRADOR": ${globalesMostrador} factura(s) global(es), ${ppdClienteMostrador} depósito(s) PPD por facturar ya facturado(s) a nombre del cliente y ${depositosPendientesGuard.length} depósito(s) pendiente(s) de generar factura (no se contabilizan).`);
    }
  }
  _fase('mostrador');

  // 7. Guardar póliza + movimientos en una transacción con advisory lock
  // Si se generó para un día específico (fechaInicio), el encabezado debe
  // mostrar ESE día, no la fecha en la que se corrió la generación.
  const fecha    = fechaInicio ? new Date(`${fechaInicio}T12:00:00.000Z`) : new Date();
  const mesStr   = String(periodo).padStart(2, '0');
  // Mismo fix que totalCfdis: con centroCostoId, cfdisSinPoliza.length sigue
  // siendo el total del periodo completo (antes del filtro por sucursal) —
  // se guardaba un concepto con el conteo de TODAS las sucursales aunque la
  // póliza solo tuviera los CFDIs correctos de esta.
  const concepto = tipoPropuesta === 'I'
    ? _construirConceptoIngresoBase({ centroCostoId, ccBySerieMap, fechaInicio, fechaFin, ejercicio, periodo })
    : `CFDIs ${mesStr}/${ejercicio} — ${(centroCostoId ? cfdisSinPolizaFinalGuardFiltrado.length : cfdisSinPoliza.length)} comprobante(s)`;

  const poliza = await sequelize.transaction(async (t) => {
    await sequelize.query(
      'SELECT pg_advisory_xact_lock(hashtext(:key))',
      { replacements: { key: `poliza-${tipoPropuesta}-${rfc}-${ejercicio}-${periodo}` }, transaction: t },
    );

    // Rango de folios reservado por sucursal (ver RANGOS_FOLIO_POR_SUCURSAL):
    // el folio nunca sale de su rango y se reinicia en `desde` cada periodo.
    // Sin centroCostoId (o sucursal sin rango asignado) se conserva el
    // comportamiento anterior: contador simple por tipo/rfc/ejercicio/periodo.
    const centroFolio = centroCostoId
      ? Object.values(ccBySerieMap).find(c => String(c.id) === String(centroCostoId))
      : null;
    const rangoFolio = _rangoFolioPorSucursal(centroFolio?.sucursal);

    // ¿Esta póliza nueva va a mezclar Contado y Crédito? (solo aplica a
    // Ingreso) — si sí, necesita reservar 2 folios consecutivos, no 1.
    // CEDIS es un caso especial que puede necesitar hasta 6 (ver
    // _folioSiguienteDisponible arriba) — se reservan siempre los 6.
    const metodosPagoNuevos = new Set(todosLosMovimientos.map(m => m.metodoPago));
    const consumeDosFolios = tipoPropuesta === 'I'
      && [...metodosPagoNuevos].some(m => m !== 'PPD') && metodosPagoNuevos.has('PPD');
    // Ingreso: desde 2026-10-16 el folio que va a CONTPAQi se asigna aparte al
    // exportar (RANGOS_FOLIO_CONTPAQ_INGRESO / contpaq_folio_* en
    // poliza.service.js), así que `numero` es solo interno de NUMO y cada
    // póliza ocupa uno. Reservar los 6 de CEDIS agotaba 100–199 a media
    // quincena (caso real 2026-10-22: "Se agotó el rango de folios de CEDIS").
    const unFolioPorPoliza = tipoPropuesta === 'I';
    const foliosNecesarios = unFolioPorPoliza ? 1
      : _esCedisPorSucursal(centroFolio?.sucursal) ? FOLIOS_MAX_CEDIS : (consumeDosFolios ? 2 : 1);

    const { numero, agotado } = await _folioSiguienteDisponible({
      tipoPropuesta, rfc, ejercicio, periodo, rangoFolio, foliosNecesarios, ccBySerieMap, transaction: t, unFolioPorPoliza,
    });

    if (agotado) {
      throw new BadRequestError(
        `Se agotó el rango de folios de ${centroFolio.sucursal} para este periodo (${rangoFolio.desde}-${rangoFolio.hasta}).`,
      );
    }

    const polizaHeader = await Poliza.create({
      tipo:      tipoPropuesta,
      numero,
      fecha:     fecha.toISOString().slice(0, 10),
      concepto,
      ejercicio: Number(ejercicio),
      periodo:   Number(periodo),
      rfc,
      estado:    'borrador',
      creadoPor: _userLabel(user),
      sustitutosExcluidos: sustitutosGuard.length ? sustitutosGuard : null,
      ncsAnticipoYaAplicadas: ncsAnticipoYaAplicadasGuard.length ? ncsAnticipoYaAplicadasGuard : null,
      pendientesPorFacturar: pendientesPorFacturarGuard.length ? pendientesPorFacturarGuard : null,
      depositosEfectivoNoConciliados: depositosEfectivoGuard.length ? depositosEfectivoGuard : null,
      movimientosPpdPorFacturar: movimientosPpdPorFacturarGuard.length ? movimientosPpdPorFacturarGuard : null,
      movimientosMostrador: movimientosMostradorGuard.length ? movimientosMostradorGuard : null,
      depositosPendientesFactura: depositosPendientesGuard.length ? depositosPendientesGuard : null,
    }, { transaction: t });

    const movimientosFinales = _deduplicarSFRedundante(todosLosMovimientos);
    for (let i = 0; i < movimientosFinales.length; i += CHUNK_SIZE) {
      const chunk = movimientosFinales.slice(i, i + CHUNK_SIZE);
      const rows  = chunk.map((m, j) => ({
        ...m,
        polizaId: polizaHeader.id,
        orden:    i + j + 1,
        // cfdiUuid = cfdi_uuid varchar(36) — cuando el ERP no trae UUID real,
        // erp-transformer.service.js genera un sintético "SINUUID-<rfc>-<serie>-
        // <folio>-<importe>" para deduplicar SU lado (factura sin timbrar), pero
        // ese string casi siempre excede 36 caracteres y tronaba el bulkInsert
        // completo (caso real 2026-09-22: Puerto Escondido/O0, factura
        // A0-260911611, "SINUUID-CCO011113663-A0-260911611-1114.9299999999998").
        // Nunca es un UUID real de cualquier forma, así que se descarta aquí en
        // vez de perseguir cada punto del archivo que copia cfdi.uuid.
        cfdiUuid: (m.cfdiUuid && m.cfdiUuid.length <= 36) ? m.cfdiUuid : null,
      }));
      await PolizaMovimiento.bulkCreate(rows, { transaction: t });
    }

    return polizaHeader;
  });

  // Incrementar contador de uso por regla (fuera de la transacción para no bloquearla)
  if (ruleUsageCount.size > 0) {
    await Promise.all(
      [...ruleUsageCount.entries()].map(([id, count]) =>
        CfdiMappingRule.increment('vecesUsada', { by: count, where: { id } }),
      ),
    );
  }

  const advertenciasFinal = [];
  const _ncFusionadasGuard = cfdisConNCSinReversionGuard.length - cfdisSinPolizaFinalGuardFiltrado.length;
  if (_ncFusionadasGuard > 0) {
    advertenciasFinal.push(`${_ncFusionadasGuard} Nota(s) de Crédito fusionada(s) en esta póliza de Ingreso (devoluciones/descuentos/bonificaciones/anticipos relacionados)`);
  }
  if (sinRegla > 0) {
    advertenciasFinal.push(`${sinRegla} CFDI(s) omitidos por no tener regla de mapeo`);
    // Muestra diagnóstico de los primeros 5 ignorados
    for (const m of muestrasSinRegla) {
      const tasaStr = m.tasaIva !== undefined ? ` tasaIva=${m.tasaIva}` : '';
      advertenciasFinal.push(
        `  Ej. ${m.uuid}… → tipo=${m.tipo} método=${m.metodo || '—'} forma=${m.forma || '—'} emisor=${m.emisor || '—'}${tasaStr}`,
      );
    }
    // Resumen de reglas activas para comparar
    if (rules.length === 0) {
      advertenciasFinal.push('  ⚠ No hay reglas activas en la base de datos');
    } else {
      advertenciasFinal.push(
        `  Reglas activas: ${rules.map(r => `"${r.nombre}" (tipo=${r.tipoComprobante || '*'} método=${r.metodoPago || '*'} forma=${r.formaPago || '*'} RFC=${r.rfcEmisor || '*'}) isActive=${r.isActive}`).join(', ')}`,
      );
    }
  }
  advertenciasFinal.push(...advertencias);
  // Tickets de cajas con cobro real pero sin ninguna factura ligada — hoja
  // aparte, ver comentario equivalente en generarPropuesta.
  _fase('guardar');
  if (pendientesPorFacturarGuard.length) {
    const totalPendienteGuard = pendientesPorFacturarGuard.reduce((s, p) => s + p.monto, 0);
    advertenciasFinal.push(
      `⚠ ${pendientesPorFacturarGuard.length} ticket(s) de cajas cobrados este día por $${totalPendienteGuard.toFixed(2)} ` +
      `SIN ninguna factura ligada — ver "pendientesPorFacturar" (no se incluyen en la póliza).`,
    );
  }

  return {
    polizaId:   poliza.id,
    // Bug corregido: con centroCostoId, cfdisSinPoliza.length sigue siendo el
    // total del día/periodo completo (antes del filtro por sucursal) — se
    // reportaba el conteo de TODAS las sucursales aunque la póliza guardada
    // sí contenía solo los CFDIs correctos de esa sucursal.
    totalCfdis:   centroCostoId ? cfdisSinPolizaFinalGuardFiltrado.length : cfdisSinPoliza.length,
    sinRegla,
    advertencias: advertenciasFinal,
    sustitutos:   sustitutosGuard,
    // Hoja aparte: tickets con cobro real sin factura ligada — ver
    // `_detectarPendientesPorFacturar` en cobros-sucursal-puente.service.js.
    pendientesPorFacturar: pendientesPorFacturarGuard,
    // Hoja aparte: SF aplicado a una venta consumidora que sigue PPD/POR
    // FACTURAR — ver comentario en `_prefetchAjustesFacturaPropia`.
    movimientosPpdPorFacturar: movimientosPpdPorFacturarGuard,
  };
}

/**
 * Genera una póliza POR CADA sucursal (centro de costo) que tenga CFDIs sin
 * póliza en el periodo, en vez de una sola póliza con todo mezclado.
 * Reutiliza generarYGuardar por sucursal — no duplica lógica de mapeo.
 *
 * Devuelve: { resultados: [{ centroCosto, centroCostoId, polizaId?, totalCfdis?, sinRegla?, error? }] }
 */
async function generarYGuardarPorSucursal({ rfc, ejercicio, periodo, tipoPropuesta = 'D', tipoCfdi, formaPagoFiltro, user }) {
  const centros = await centrosSvc.list();
  const centrosConSerie = centros.filter(c => c.serieFacturacion);

  if (!centrosConSerie.length) {
    throw new BadRequestError('No hay centros de costo con serie de facturación configurada');
  }

  const resultados = await _conLimite(centrosConSerie, CONCURRENCIA_GENERACION, async (cc) => {
    try {
      const r = await generarYGuardar({ rfc, ejercicio, periodo, tipoPropuesta, tipoCfdi, centroCostoId: cc.id, formaPagoFiltro, user });
      return { centroCosto: cc.sucursal, centroCostoId: cc.id, ...r };
    } catch (err) {
      // "No hay CFDIs para esta sucursal" es esperado (no toda sucursal tiene
      // movimientos en cada periodo) — se reporta sin detener a las demás.
      return { centroCosto: cc.sucursal, centroCostoId: cc.id, error: err.message };
    }
  });

  return { resultados };
}

function _fmtDia(d) {
  const y  = d.getFullYear();
  const m  = String(d.getMonth() + 1).padStart(2, '0');
  const dd = String(d.getDate()).padStart(2, '0');
  return `${y}-${m}-${dd}`;
}

/**
 * Lista de días (strings 'YYYY-MM-DD') entre fechaInicio/fechaFin, o del mes
 * calendario completo de ejercicio/periodo si no se especifica rango (mismo
 * supuesto "periodo fiscal = mes calendario" que usa el resto del sistema).
 * Construido con componentes y/m/d en vez de toISOString() para no depender
 * de la zona horaria del proceso Node.
 */
function _diasDelRango({ ejercicio, periodo, fechaInicio, fechaFin }) {
  const inicio = fechaInicio ? new Date(`${fechaInicio}T00:00:00`) : new Date(Number(ejercicio), Number(periodo) - 1, 1);
  const fin    = fechaFin    ? new Date(`${fechaFin}T00:00:00`)    : new Date(Number(ejercicio), Number(periodo), 0);

  const dias = [];
  for (const d = new Date(inicio); d <= fin; d.setDate(d.getDate() + 1)) {
    dias.push(_fmtDia(d));
  }
  return dias;
}

// Medianoche de `fechaYMD` en America/Mexico_City, como instante UTC real.
// México abolió el horario de verano (DST) desde 2022 — el offset es fijo
// UTC-6 todo el año, así que sumar 6 horas basta (no hace falta librería de
// zonas horarias).
function _medianocheMx(fechaYMD) {
  return new Date(`${fechaYMD}T06:00:00.000Z`);
}

function _diaSiguiente(fechaYMD) {
  // OJO: no reutilizar _fmtDia aquí — usa getters LOCALES, pero `d` se
  // construye y manipula en términos UTC (mismo tipo de bug de zona horaria
  // ya encontrado antes). Formatear con getters UTC para que sea consistente.
  const d = new Date(`${fechaYMD}T00:00:00.000Z`);
  d.setUTCDate(d.getUTCDate() + 1);
  const y  = d.getUTCFullYear();
  const m  = String(d.getUTCMonth() + 1).padStart(2, '0');
  const dd = String(d.getUTCDate()).padStart(2, '0');
  return `${y}-${m}-${dd}`;
}

/**
 * Resuelve qué UUIDs de CFDI (tipo `tipoCfdi`, del RFC dado) tienen su fecha
 * EFECTIVA dentro de [fechaInicio, fechaFin] — usado para separar pólizas por
 * día. La fecha "efectiva" es la del documento ERP homólogo (mismo uuid,
 * source='ERP') cuando existe: el ERP entrega su fecha con hora real ya
 * resuelta a UTC (`FechaGeneracion`), mientras que la fecha del CFDI/SAT NO
 * trae zona horaria fiable — la mayoría son solo "fecha sin hora" (medianoche
 * UTC ingenua) y el resto es la hora de CDMX mal etiquetada como UTC. Por eso
 * NO se puede simplemente comparar `fecha` de SAT contra límites de huso
 * horario reales: quedaría corrida para las facturas emitidas por la tarde/
 * noche (~16% de los casos verificados). Cuando el CFDI no tiene homólogo ERP
 * (~34% de los casos), se usa su propio fecha de SAT con los mismos límites
 * "ingenuos" (UTC sin ajuste) que ya usaba el sistema — ese fecha, aunque no
 * es UTC real, ya está alineado por casualidad al día calendario de CDMX.
 */
async function _uuidsPorFechaEfectiva({ rfc, ejercicio, periodo, tipoCfdi, fechaInicio, fechaFin }) {
  const naiveInicio = new Date(`${fechaInicio}T00:00:00.000Z`);
  const naiveFin     = new Date(`${fechaFin}T23:59:59.999Z`);
  const mxInicio     = _medianocheMx(fechaInicio);
  const mxFin        = new Date(_medianocheMx(_diaSiguiente(fechaFin)).getTime() - 1);

  // Mismo fix que filtroBase en generarPropuesta/generarYGuardar — este
  // universo de UUIDs por fecha debe coincidir exactamente con el de esas
  // funciones (emisor.rfc únicamente) o el filtro por rango de fechas
  // seleccionaría un conjunto distinto de CFDIs al de la generación real.
  const filtroComun = {
    tipoDeComprobante: tipoCfdi,
    'emisor.rfc': rfc,
  };

  // 1. SAT cuyo fecha "ingenuo" cae en el rango — mismo universo que el
  //    filtro viejo, acotado por periodo (rápido, es el caso de siempre).
  const satNaive = await CFDI.find({
    ...filtroComun, source: 'SAT', ejercicio: Number(ejercicio), periodo: Number(periodo),
    fecha: { $gte: naiveInicio, $lte: naiveFin },
  }).select('uuid').lean();
  const uuidsSatNaive = satNaive.map(c => c.uuid.toUpperCase());

  // 2. De esos (no de TODO el histórico ERP del rfc), cuáles tienen homólogo
  //    ERP — para saber a cuáles no aplicarles el fallback de su fecha SAT.
  const erpDeEsosSat = uuidsSatNaive.length
    ? await CFDI.find({ uuid: { $in: uuidsSatNaive }, source: 'ERP' }).select('uuid').lean()
    : [];
  const uuidsConErp = new Set(erpDeEsosSat.map(c => c.uuid.toUpperCase()));

  // 3. UUIDs cuyo homólogo ERP cae en el rango (huso horario real de México)
  //    — acotado al rango de días, no a todo el histórico. Esto también
  //    reclasifica hacia este día CFDIs cuyo fecha SAT ingenuo cayó en OTRO
  //    día pero cuya fecha ERP real sí es este.
  //    Excepción: fecha ERP justo a medianoche (T00:00:00.000Z) = factura con
  //    fecha de día sin hora (Kore FechaGeneracion "…T06:00:00Z", ya pasada a
  //    hora local por `parseFechaFacturaERP`) — va a SU día, no al anterior
  //    (2026-10-14, caso real Puerto: O0-261000076 con fecha 12-oct 00:00,
  //    timbrada el 13, quedaba en el 11-oct y no salía en ninguna póliza;
  //    9 facturas así el 12-oct). Una hora UTC real nunca cae exacta en
  //    00:00:00.000, así que el resto (copias viejas aún en UTC real) no cambia.
  const medianochesDelRango = _diasDelRango({ fechaInicio, fechaFin }).map(d => new Date(`${d}T00:00:00.000Z`));
  const erpEnRango = await CFDI.find({
    ...filtroComun, source: 'ERP',
    $or: [{ fecha: { $gte: mxInicio, $lte: mxFin } }, { fecha: { $in: medianochesDelRango } }],
  }).select('uuid fecha').lean();
  const esMedianocheExacta = f => f instanceof Date && f.getTime() % 86400000 === 0;
  const resultado = new Set(erpEnRango
    .filter(c => !esMedianocheExacta(c.fecha) || (c.fecha >= naiveInicio && c.fecha <= naiveFin))
    .map(c => c.uuid.toUpperCase()));

  // 4. SAT sin homólogo ERP → fallback a su propio fecha (ya está en rango,
  //    viene del paso 1). Los que SÍ tienen homólogo se descartan aquí: su
  //    inclusión/exclusión ya la decidió el paso 3 según su fecha ERP real.
  for (const uuid of uuidsSatNaive) {
    if (!uuidsConErp.has(uuid)) resultado.add(uuid);
  }

  return resultado;
}

// Corre `fn` sobre `items` con como máximo `limite` llamadas en vuelo a la
// vez, preservando el orden de `items` en el arreglo devuelto. Usado para que
// generar N pólizas (por día/sucursal) no espere una por una en serie —
// generarYGuardar ya serializa la parte crítica (asignar `numero`) con
// advisory lock por rfc/ejercicio/periodo, así que correr el resto en
// paralelo (fetch/enriquecimiento de CFDIs) es seguro.
async function _conLimite(items, limite, fn) {
  const resultado = new Array(items.length);
  let siguiente = 0;
  async function trabajador() {
    while (siguiente < items.length) {
      const idx = siguiente++;
      resultado[idx] = await fn(items[idx], idx);
    }
  }
  await Promise.all(Array.from({ length: Math.min(limite, items.length) }, trabajador));
  return resultado;
}

const CONCURRENCIA_GENERACION = 4;

/**
 * Genera una póliza POR CADA DÍA del rango indicado (o del mes calendario
 * completo de ejercicio/periodo si no se especifica fechaInicio/fechaFin)
 * que tenga CFDIs sin póliza. Mismo patrón que `generarYGuardarPorSucursal`:
 * reutiliza generarYGuardar por día, no duplica lógica de mapeo.
 *
 * Devuelve: { resultados: [{ fecha, polizaId?, totalCfdis?, sinRegla?, error? }] }
 */
async function generarYGuardarPorDia({ rfc, ejercicio, periodo, tipoPropuesta = 'D', tipoCfdi, centroCostoId, fechaInicio, fechaFin, formaPagoFiltro, user }) {
  if (!ejercicio) throw new BadRequestError('Ejercicio requerido');
  if (!periodo)   throw new BadRequestError('Periodo requerido');

  const dias = _diasDelRango({ ejercicio, periodo, fechaInicio, fechaFin });
  if (!dias.length) throw new BadRequestError('Rango de fechas inválido');

  const resultados = await _conLimite(dias, CONCURRENCIA_GENERACION, async (dia) => {
    try {
      const r = await generarYGuardar({ rfc, ejercicio, periodo, tipoPropuesta, tipoCfdi, centroCostoId, fechaInicio: dia, fechaFin: dia, formaPagoFiltro, user });
      return { fecha: dia, ...r };
    } catch (err) {
      // "No hay CFDIs para este día" es esperado (no todos los días tienen
      // movimientos) — se reporta sin detener a los demás.
      return { fecha: dia, error: err.message };
    }
  });

  return { resultados };
}

/**
 * Genera una póliza POR CADA COMBINACIÓN sucursal × día — el cruce de
 * `generarYGuardarPorSucursal` y `generarYGuardarPorDia`. Útil para el
 * export a CONTPAQ en ZIP con una carpeta por sucursal y un archivo por día
 * dentro de cada una.
 *
 * Devuelve: { resultados: [{ centroCosto, centroCostoId, fecha, polizaId?, totalCfdis?, sinRegla?, error? }] }
 */
async function generarYGuardarPorSucursalYDia({ rfc, ejercicio, periodo, tipoPropuesta = 'D', tipoCfdi, fechaInicio, fechaFin, formaPagoFiltro, user }) {
  if (!ejercicio) throw new BadRequestError('Ejercicio requerido');
  if (!periodo)   throw new BadRequestError('Periodo requerido');

  const centros = await centrosSvc.list();
  const centrosConSerie = centros.filter(c => c.serieFacturacion);
  if (!centrosConSerie.length) {
    throw new BadRequestError('No hay centros de costo con serie de facturación configurada');
  }

  const dias = _diasDelRango({ ejercicio, periodo, fechaInicio, fechaFin });
  if (!dias.length) throw new BadRequestError('Rango de fechas inválido');

  // Aplanar sucursal × día en una sola lista de combinaciones para que el
  // límite de concurrencia aplique sobre el total, no por sucursal.
  const combinaciones = centrosConSerie.flatMap(cc => dias.map(dia => ({ cc, dia })));

  const resultados = await _conLimite(combinaciones, CONCURRENCIA_GENERACION, async ({ cc, dia }) => {
    try {
      const r = await generarYGuardar({ rfc, ejercicio, periodo, tipoPropuesta, tipoCfdi, centroCostoId: cc.id, fechaInicio: dia, fechaFin: dia, formaPagoFiltro, user });
      return { centroCosto: cc.sucursal, centroCostoId: cc.id, fecha: dia, ...r };
    } catch (err) {
      // "No hay CFDIs para esta sucursal/día" es esperado — se reporta sin
      // detener las demás combinaciones.
      return { centroCosto: cc.sucursal, centroCostoId: cc.id, fecha: dia, error: err.message };
    }
  });

  return { resultados };
}

/**
 * GET /api/cfdi-mapping/desglose-anticipos — reporte de SOLO LECTURA (no
 * genera ni toca ninguna póliza): para cada venta (factura tipo I) que aplicó
 * uno o más anticipos (`cfdiRelacionados.tipoRelacion === '07'`), devuelve el
 * desglose de anticipos aplicados con su referencia OPA resuelta — mismo
 * mecanismo que usa `generarYGuardar` para el cierre "Aplicación de anticipo
 * sin NC" (ver `_resolverReferenciaOpaPorMonto` y el bloque `anticipoFolioRefProp`
 * más arriba), expuesto acá para consulta sin tener que generar la póliza.
 *
 * Filtros: `rfc` (requerido) + al menos uno de (`series`+`folios`) o
 * (`fechaInicio`+`fechaFin`) — para no escanear todo el historial de la
 * empresa sin acotar.
 *   - `series`/`folios`: arreglos PARALELOS (mismo índice = misma venta),
 *     misma convención que `obtenerDesglosesCobroAlmacen({ series, folios })`
 *     en erp-sync.service.js.
 *   - `centroCostoId`: acota a un centro de costo, resuelto por la serie de
 *     facturación de la venta contra `CentroCosto.serieFacturacion`.
 *   - `fechaInicio`/`fechaFin`: ISO, inclusive, sobre la fecha de la VENTA
 *     (no de los anticipos).
 *
 * Cada anticipo trae `resuelto: true` cuando la referencia "OPA-..." viene del
 * recibo bancario real (`BankMovement.erpLinks`, por monto+fecha) y `false`
 * cuando es el placeholder armado con serie/folio del propio CFDI de anticipo
 * (mismo criterio de `anticipoFolioPorUuidProp` en `generarYGuardar`) —
 * `encontrado: false` cuando el uuid relacionado todavía no está sincronizado
 * en Mongo, y por lo tanto no se puede resolver en absoluto.
 */
async function desgloseAnticiposAplicados({ rfc, series, folios, centroCostoId, fechaInicio, fechaFin }) {
  if (!rfc) throw new BadRequestError('rfc es requerido');

  const tieneSeriesFolios = Array.isArray(series) && series.length > 0 && Array.isArray(folios) && folios.length > 0;
  if (!tieneSeriesFolios && (!fechaInicio || !fechaFin)) {
    throw new BadRequestError('Se requiere series+folios, o fechaInicio+fechaFin, para acotar la búsqueda');
  }
  if (tieneSeriesFolios && series.length !== folios.length) {
    throw new BadRequestError('series y folios deben tener la misma longitud (son arreglos paralelos)');
  }

  const filtro = {
    'emisor.rfc':                     rfc,
    tipoDeComprobante:                'I',
    satStatus:                        'Vigente',
    source:                           'SAT',
    isActive:                         true,
    'cfdiRelacionados.tipoRelacion':  '07',
  };
  if (tieneSeriesFolios) {
    filtro.$or = series.map((s, i) => ({ serie: s, folio: String(folios[i]) }));
  }
  if (fechaInicio || fechaFin) {
    filtro.fecha = {};
    if (fechaInicio) filtro.fecha.$gte = new Date(fechaInicio);
    if (fechaFin)    filtro.fecha.$lte = new Date(fechaFin);
  }

  const ventas = await CFDI.find(filtro)
    .select('uuid serie folio fecha total cfdiRelacionados receptor.rfc receptor.nombre')
    .sort({ fecha: 1 })
    .lean();

  if (!ventas.length) return { total: 0, ventas: [] };

  const bySerieMap = await centrosSvc.resolveBySerieMap();
  let ventasFiltradas = ventas;
  if (centroCostoId != null) {
    ventasFiltradas = ventas.filter(v => bySerieMap[v.serie]?.id === Number(centroCostoId));
  }

  // Resuelve TODOS los CFDIs de anticipo referenciados en un solo lote (no uno
  // por venta) — mismo criterio de prefetch que el resto del generador.
  const uuidsAnticipos = [...new Set(
    ventasFiltradas.flatMap(v => (v.cfdiRelacionados ?? [])
      .filter(r => r.tipoRelacion === '07')
      .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))),
  )];
  const anticipoCfdis = uuidsAnticipos.length
    ? await CFDI.find({ uuid: { $in: uuidsAnticipos } }).select('uuid serie folio total fecha').lean()
    : [];
  const anticipoPorUuid = Object.fromEntries(anticipoCfdis.map(c => [c.uuid.toUpperCase(), c]));
  const referenciasResueltas = await _resolverReferenciaOpaPorMonto(anticipoCfdis);

  const ventasResultado = ventasFiltradas.map(v => {
    const cc = bySerieMap[v.serie] ?? null;
    const anticipos = (v.cfdiRelacionados ?? [])
      .filter(r => r.tipoRelacion === '07')
      .flatMap(r => r.uuids ?? (r.uuid ? [r.uuid] : []))
      .map(uuid => {
        const c = anticipoPorUuid[(uuid || '').toUpperCase()];
        if (!c) return { uuid, encontrado: false };
        const referenciaReal = referenciasResueltas[c.uuid.toUpperCase()] ?? null;
        return {
          uuid: c.uuid, serie: c.serie ?? '', folio: c.folio ?? '',
          total: c.total, fecha: c.fecha,
          referencia: referenciaReal ?? `OPA-${c.folio || c.serie || c.uuid}`,
          resuelto:   !!referenciaReal,
          encontrado: true,
        };
      });
    return {
      uuid: v.uuid, serie: v.serie ?? '', folio: v.folio ?? '',
      fecha: v.fecha, total: v.total,
      receptorRfc: v.receptor?.rfc ?? '', receptorNombre: v.receptor?.nombre ?? '',
      centroCosto: cc?.clave ?? null, centroCostoId: cc?.id ?? null,
      totalAnticiposAplicados: anticipos.length,
      anticipos,
    };
  });

  return { total: ventasResultado.length, ventas: ventasResultado };
}

module.exports = {
  _sustitutosDelCentro,
  generarPropuesta, generarYGuardar, generarYGuardarPorSucursal, regenerarPolizaIngreso, facturasTardiasDePolizas, _parametrosRegeneracionIngreso, _parametrosRegeneracion,
  generarYGuardarPorDia, generarYGuardarPorSucursalYDia,
  desgloseAnticiposAplicados,
  _uuidsPorFechaEfectiva,
  _prefetchSaldosFavorGenerados, _inyectarSaldoFavorGenerado, _formaPagoDominante,
  _esFacturaGlobalRefacturacion, _ticketsConCobroYaContabilizado,
  _ligadorPorDocumentosRelacionados, _completarCobros,
  _prefetchAjustesFacturaPropia, _prefetchCuentasPendientesAnticipo,
  _sfUsadoAntesDeFacturarPorCentro,
  _cobrosSinFacturaPorCentro, _cobroVaAlDiaDeFactura,
  // Utilidades genéricas (numeración de folio, fechas) expuestas ÚNICAMENTE
  // para que cobranza-poliza-generator.service.js las reutilice sin duplicar
  // la numeración de folio (comparte el mismo contador/rango por sucursal que
  // Ingreso — duplicarla arriesgaría folios chocados entre ambos). Ninguna de
  // estas funciones tiene lógica de negocio de Ingreso: son utilería pura.
  _folioSiguienteDisponible, _rangoFolioPorSucursal, _esCedisPorSucursal, FOLIOS_MAX_CEDIS, RANGO_FOLIO_COBRANZA,
  _medianocheMx, _diaSiguiente,
};
