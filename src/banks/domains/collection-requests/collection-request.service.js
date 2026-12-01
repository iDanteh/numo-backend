'use strict';

const ExcelJS           = require('exceljs'); // reporte descargable de Solicitudes de Cobro (buildReport/buildReportMine)
const CollectionRequest = require('./CollectionRequest.model');
const BankMovement      = require('../banks/BankMovement.model');
const bankService       = require('../banks/bank.service'); // setErpIds — mismo mecanismo que usa el panel de cobros
// Objeto completo, NO desestructurado a propósito: las llamadas de abajo usan
// koreCaja.obtenerSesionCaja(...) en vez de una const local, para poder
// mockear estas funciones en pruebas (reasignando koreCaja.obtenerSesionCaja =
// ...) igual que ya se hacía con erpRoutes.obtenerSesionCaja antes de este
// refactor — desestructurar aquí rompería esa capacidad de prueba.
const koreCaja          = require('../erp/kore-caja.service');
// erp.routes expone _sincronizarConRetry/_rangoDesdeFollo (mismo helper que ya
// usan los scripts de backfill de este mismo dominio, ver
// migrate-erp-movimientoskore-formaspago.js) — es la única consulta a Kore que
// SÍ trae folioFiscal (endpoint /cuentas-pendientes del ERP; koreCaja habla con
// /cuentas de caja, cuyo mapeo no expone ese campo). Kore exige rango de fecha
// máximo un mes en este endpoint — nunca se le pega sin _rangoDesdeFollo.
const erpRoutes         = require('../erp/erp.routes');
const { parseCxcs, parseFormasPago }               = require('./collection-request.parsers');
const { buildErpLinksParaCobro, tipoSaldoEspecial, matchBancoDefault } = require('./collection-request-erp-links');
// multi-bank-movement (sdd/collection-request-multi-bank-movement, PR1): funciones
// puras de resolución de asignación {formaPago -> BankMovement} y reconciliación
// de montos — ver collection-request-asignaciones.js.
const { resolverAsignaciones, calcularReconciliacion, movimientosDe } = require('./collection-request-asignaciones');
// horasReloj (2026-08-28): reusa el MISMO cálculo de tiempo total que ya usa el
// dashboard (getIndicadoresSolicitudesCobro) para poblar las columnas "Minutos
// totales"/"Franja" del reporte — nunca reimplementar esta fórmula acá.
// collection-request-indicadores.service.js NO requiere este archivo (sin
// dependencia circular).
const { horasReloj }                                = require('./collection-request-indicadores.service');
// conTransaccion (D5): N x setErpIds + cr.save() en una sola transacción Mongo
// cuando la topología lo soporta, con fallback standalone documentado.
const { conTransaccion }                            = require('../../shared/utils/mongo-tx');
const { extractReceiptData, findMatchingMovements } = require('./receipt.service');
const driveComprobantes                  = require('./drive-comprobantes.service');
const { NotFoundError, BadRequestError, ForbiddenError } = require('../../shared/errors/AppError');
const { emitToAll, emitToBanco }         = require('../../shared/socket');
const { logger }                         = require('../../shared/utils/logger');
// Acumulación de puntos de Lealtad vía identificar() (2026-10-27, EN DISEÑO —
// ver Docs/integracion-kore-puntos-lealtad-DRAFT.md §10). Reusa el webhook de
// Lealtad TAL CUAL, sin reimplementar nada de su lógica (idempotencia, gates,
// registro de procesos fallidos) — ver el bloque dentro de identificar() más
// abajo. Sin dependencia circular: loyalty-kore-venta.service.js no importa
// nada de banks/.
const { procesarVentaKore } = require('../../../loyalty/domains/ledger/loyalty-kore-venta.service');

// Payload mínimo para 'collection-request:updated' — mismo criterio que
// bank:movement:updated en bank.service.js: solo lo que la bandeja necesita
// para actualizar la fila en el arreglo local sin volver a pedir todo el listado.
//
// multi-bank-movement: `movs` es un arreglo de 0..N BankMovement (identificar()
// manda TODOS los movimientos distintos asignados; rechazar()/cancelarPorErp()
// mandan null/[], nunca tuvieron movimiento). `bankMovementId` se conserva
// (= primer movimiento) para no romper consumidores existentes del socket;
// `bankMovements[]` es el agregado nuevo con todos.
function _eventoActualizacion(cr, movs) {
  const lista = (movs || []).filter(Boolean);
  const resumen = m => ({
    _id: m._id.toString(), banco: m.banco, fecha: m.fecha,
    concepto: m.concepto, deposito: m.deposito, retiro: m.retiro,
  });
  const primero = lista[0] ?? null;
  return {
    _id:               cr._id.toString(),
    status:            cr.status,
    motivoRechazo:     cr.motivoRechazo,
    resueltoPorUserId: cr.resueltoPorUserId,
    resueltoPorNombre: cr.resueltoPorNombre,
    resueltoAt:        cr.resueltoAt,
    canceladoPorUserId: cr.canceladoPorUserId,
    canceladoPorNombre: cr.canceladoPorNombre,
    canceladoAt:        cr.canceladoAt,
    cobroAplicado:     cr.cobroAplicado,
    cobroAplicadoAt:   cr.cobroAplicadoAt,
    solicitanteUserId: cr.solicitanteUserId,
    bankMovementId: primero ? resumen(primero) : null,
    bankMovements:  lista.map(resumen),
  };
}

// Combina el comprobante LEGACY (Mongo, un solo archivo, campo `comprobante`)
// con los nuevos (Drive, arreglo `comprobantes[]`) en una sola lista uniforme
// por índice — así todo lo que lee/analiza comprobantes no necesita bifurcar
// su lógica según de dónde viene cada uno. Los documentos nuevos solo llenan
// `comprobantes[]`; los viejos solo tienen `comprobante` — nunca ambos a la vez
// en la práctica, pero si algún día coexistieran, Drive gana (es lo vigente).
const _MIME_A_EXT = {
  'image/jpeg': 'jpg', 'image/jpg': 'jpg', 'image/png': 'png', 'image/webp': 'webp',
  'image/gif': 'gif', 'application/pdf': 'pdf',
};

function _extensionDe(originalName, mimetype) {
  const dePorNombre = /\.([a-z0-9]+)$/i.exec(originalName || '')?.[1];
  return (dePorNombre || _MIME_A_EXT[mimetype] || 'bin').toLowerCase();
}

// Nombre de archivo en Drive: serie-folio de la CxC cuando la solicitud es de una sola
// CxC (Modo 1) — identifica de un vistazo a qué cuenta corresponde el comprobante sin
// tener que abrirlo. Con varias CxC (Modo 2) no hay un solo serie-folio al que apuntar,
// así que se usa el solicitudIdErp. `originalName` (el nombre real que subió el usuario)
// se conserva aparte en la metadata del comprobante — esto solo renombra el archivo
// que vive en Drive, para que sea buscable/identificable ahí directamente.
function _nombreDriveComprobante(cxcsParsed, solicitudIdErp, index, total, originalName, mimetype) {
  const unaSolaCxc = cxcsParsed.length === 1 ? cxcsParsed[0] : null;
  const base = (unaSolaCxc?.serie && unaSolaCxc?.folioExterno)
    ? `${unaSolaCxc.serie}-${unaSolaCxc.folioExterno}`
    : solicitudIdErp;
  const sufijo = total > 1 ? `-${index + 1}` : '';
  const ext    = _extensionDe(originalName, mimetype);
  return `${base}${sufijo}.${ext}`;
}

function _comprobantesUnificados(cr) {
  if (cr.comprobantes?.length > 0) {
    return cr.comprobantes.map(c => ({
      storage: 'drive', driveFileId: c.driveFileId,
      mimetype: c.mimetype, originalName: c.originalName,
    }));
  }
  if (cr.comprobante?.data) {
    return [{
      storage: 'mongo', data: cr.comprobante.data,
      mimetype: cr.comprobante.mimetype, originalName: cr.comprobante.originalName,
    }];
  }
  return [];
}

async function analyzeReceipt(fileBuffer, mimetype, label = null) {
  const extracted  = await extractReceiptData(fileBuffer, mimetype, label);
  const candidates = await findMatchingMovements(extracted);
  return { extracted, candidates, totalCandidatos: candidates.length };
}

// Crea una solicitud de cobro — llamada por el ERP (Kore), sin sesión Numo (ver
// middleware verifyKoreApiKey en routes.js). El "usuario que solicita" viaja en
// el body porque quien llama no es ese usuario, es el backend del ERP.
// `files` es un arreglo (multer .array) — puede venir vacío, con 1 o con varios
// comprobantes; cada uno puede corresponder a un depósito bancario distinto
// (ej. mitad transferencia + mitad efectivo, cada uno con su propio comprobante).
async function create(data, files = []) {
  const {
    cxcs, formasPago, descripcion, conceptoId, solicitudIdErp,
    usuarioSolicitanteId, usuarioSolicitanteNombre,
    // Teléfono del cliente final (2026-10-27, opcional) — para acumulación de
    // puntos de Lealtad al identificar(), ver CollectionRequest.model.js. Sin
    // validación de formato ni obligatoriedad a propósito: debe ser 100% inerte
    // si no viene (el 100% de las solicitudes de hoy).
    telefono,
  } = data;

  if (!usuarioSolicitanteId) throw new BadRequestError('usuarioSolicitanteId es requerido');

  const solicitudIdErpTrim = solicitudIdErp ? String(solicitudIdErp).trim() : '';
  if (!solicitudIdErpTrim) throw new BadRequestError('solicitudIdErp es requerido');

  // Idempotencia: si el ERP reintenta el mismo POST (timeout de red, retry
  // automático, etc.) con el mismo solicitudIdErp, no se duplica — se regresa
  // la solicitud ya creada.
  const existente = await CollectionRequest.findOne({ solicitudIdErp: solicitudIdErpTrim });
  if (existente) return _toSafeJSON(existente);

  const cxcsParsed = parseCxcs(cxcs);
  const cxcInvalido = cxcsParsed.find(c => !c.erpId);
  if (cxcInvalido) throw new BadRequestError('Cada CxC requiere erpId');

  const formasPagoParsed = parseFormasPago(formasPago);
  const montoInvalido = formasPagoParsed.find(f => !f.formaPagoId || !f.formaPagoDescripcion || !(f.importe > 0));
  if (montoInvalido) {
    throw new BadRequestError('Cada forma de pago requiere formaPagoId, formaPagoDescripcion e importe > 0');
  }

  // Saldo a favor / anticipo: sin el id + monto del registro específico usado,
  // no queda claro de qué registro se descontó cada saldo/anticipo al
  // guardar la solicitud. El mismo chequeo vive en el pre('validate') del
  // modelo — se repite aquí para dar un error claro antes de tocar Mongo,
  // igual que ya se hace con la validación de Modo 2. "Puntos" (monedero Club
  // Tuberos, 2026-11-18) NO exige `id` — Kore no expone un registro puntual
  // para el monedero, solo el monto (ver tipoSaldoEspecial).
  const saldoEspecialInvalido = formasPagoParsed.find(f => {
    const tipo = tipoSaldoEspecial(f);
    if (!tipo) return false;
    const exigeId = tipo !== 'puntos';
    // Mismo autocompletado que el pre('validate') del modelo — "puntos" no tiene nada
    // que elegir, el monto es siempre el importe completo de la línea.
    if (tipo === 'puntos' && !f.saldosAplicados.length) {
      f.saldosAplicados = [{ monto: f.importe }];
    }
    if (!f.saldosAplicados.length) return true;
    if (f.saldosAplicados.some(s => (exigeId && !s.id) || !(s.monto > 0))) return true;
    const suma = Math.round(f.saldosAplicados.reduce((s, x) => s + x.monto, 0) * 100) / 100;
    return Math.abs(suma - f.importe) > 0.01;
  });
  if (saldoEspecialInvalido) {
    throw new BadRequestError(
      `La forma de pago "${saldoEspecialInvalido.formaPagoDescripcion}" requiere saldosAplicados ` +
      '(monto de cada saldo a favor/anticipo/puntos usado, con id cuando aplique) cuya suma sea igual al importe',
    );
  }

  // Modo 2 (varias CxC): Kore/cobro-panel no soportan combinar N CxC con M
  // formas de pago — exactamente 1 forma de pago global, y cada CxC debe traer
  // ya resuelto cuánto le corresponde de esa transferencia.
  if (cxcsParsed.length > 1) {
    if (formasPagoParsed.length !== 1) {
      throw new BadRequestError('Una solicitud con varias CxC (Modo 2) solo admite exactamente una forma de pago');
    }
    const sinMonto = cxcsParsed.find(c => !(c.montoAsignado > 0));
    if (sinMonto) throw new BadRequestError('En Modo 2, cada CxC requiere montoAsignado > 0');
  }

  const monto = Math.round(formasPagoParsed.reduce((s, f) => s + f.importe, 0) * 100) / 100;

  // Comprobantes nuevos van SIEMPRE a Drive (nunca a Mongo) — el campo legacy
  // `comprobante` ya no se escribe. Se suben ANTES de crear el documento: si
  // Kore reintenta con el mismo solicitudIdErp por un timeout de red real
  // (nada que ver con esto), el chequeo de idempotencia de arriba ya regresó
  // antes de llegar aquí, así que no se vuelve a subir nada en un retry normal.
  let comprobantesSubidos = [];
  if (files.length > 0) {
    try {
      comprobantesSubidos = await Promise.all(files.map(async (f, i) => {
        const driveName = _nombreDriveComprobante(
          cxcsParsed, solicitudIdErpTrim, i, files.length, f.originalname, f.mimetype,
        );
        const { driveFileId, driveWebViewLink } = await driveComprobantes.subirComprobante(f.buffer, f.mimetype, driveName);
        return { driveFileId, driveWebViewLink, mimetype: f.mimetype, originalName: f.originalname };
      }));
    } catch (err) {
      throw new BadRequestError(`No se pudieron subir los comprobantes: ${err.message}`);
    }
  }

  try {
    const cr = await CollectionRequest.create({
      cxcs: cxcsParsed,
      formasPago: formasPagoParsed,
      monto,
      descripcion: descripcion
        ? String(descripcion).trim()
        : `Solicitud de cobro de ${usuarioSolicitanteNombre || usuarioSolicitanteId} con fecha ${new Date().toISOString().slice(0, 10)}`,
      conceptoId:       conceptoId ? String(conceptoId).trim() : null,
      telefono:         telefono ? String(telefono).trim() : null,
      solicitudIdErp:   solicitudIdErpTrim,
      comprobantes:      comprobantesSubidos,
      solicitanteUserId: String(usuarioSolicitanteId).trim(),
      solicitanteNombre: usuarioSolicitanteNombre ? String(usuarioSolicitanteNombre).trim() : null,
    });

    const safe = _toSafeJSON(cr);
    // Kore ya avisa en tiempo real con este mismo POST — lo único que faltaba era
    // propagarlo a quien tenga la bandeja abierta, sin tener que recargar a mano.
    emitToAll('collection-request:created', safe);
    return safe;
  } catch (err) {
    // Race condition: dos requests casi simultáneas con el mismo solicitudIdErp
    // pasaron el check de arriba antes de que la primera terminara de insertar
    // — el índice único absorbe la carrera, aquí solo se recupera el ganador.
    if (err.code === 11000 && solicitudIdErpTrim) {
      const existente = await CollectionRequest.findOne({ solicitudIdErp: solicitudIdErpTrim });
      if (existente) return _toSafeJSON(existente);
    }
    throw err;
  }
}

// Oculta el binario del comprobante legacy en las respuestas de listado/detalle
// — se sirve aparte vía GET /:id/comprobante(s). `comprobantes[]` (Drive) nunca
// trae binario en Mongo, así que no necesita ocultarse.
function _toSafeJSON(doc) {
  const obj = doc.toObject ? doc.toObject() : doc;
  if (obj.comprobante) {
    obj.comprobante = {
      tieneComprobante: !!obj.comprobante.data,
      mimetype:         obj.comprobante.mimetype ?? null,
      originalName:     obj.comprobante.originalName ?? null,
    };
  }
  return obj;
}

// tieneComprobante debe ser true si hay AL MENOS uno, sin importar la fuente
// (legacy en Mongo o nuevos en Drive) — usado por list/listMine/getById/getByErpId,
// que trabajan sobre documentos `.lean()` (por eso no reusan _toSafeJSON).
function _tieneAlgunComprobante(doc) {
  return !!doc.comprobante?.mimetype || (doc.comprobantes?.length ?? 0) > 0;
}

// Convierte un string "YYYY-MM-DD" (fecha civil que el usuario elige en el
// calendario, sin zona horaria) a la medianoche REAL de ese día en México,
// expresada en UTC — mismo criterio que _inicioDeHoy() (México sin DST desde
// 2022, offset fijo UTC-6, no hace falta librería de zonas horarias).
function _medianocheMx(fechaStr) {
  return new Date(`${fechaStr}T06:00:00.000Z`);
}

// Filtro compartido por list()/listMine() para búsqueda de texto + rango de fecha
// de creación. Bug real 2026-08-05: este rango operaba sobre createdAt (timestamp
// real de creación) con los mismos límites que listMovements() en bank.service.js
// usa para BankMovement.fecha (fecha de calendario, sin hora real) — pero acá SÍ
// importa la hora: "fechaFin T23:59:59.999Z" equivale a las 17:59:59 hora de
// México, así que cualquier solicitud creada después de las 6pm hora de México en
// el último día del rango quedaba excluida. Ahora ambos extremos se anclan a la
// medianoche real de México (mismo criterio que _inicioDeHoy()).
function _buildBusquedaFilter({ search, fechaInicio, fechaFin }) {
  const filter = {};

  // Rango sobre createdAt (cuándo se creó la solicitud), no sobre una fecha de
  // movimiento bancario — esta bandeja no tiene equivalente a "fecha" de Bancos.
  if (fechaInicio || fechaFin) {
    filter.createdAt = {};
    if (fechaInicio) filter.createdAt.$gte = _medianocheMx(fechaInicio);
    // $lt (exclusivo) la medianoche MX del día SIGUIENTE — cubre el día completo
    // de fechaFin en hora de México, sin el corte anticipado de antes.
    if (fechaFin) {
      filter.createdAt.$lt = new Date(_medianocheMx(fechaFin).getTime() + 24 * 60 * 60 * 1000);
    }
  }

  if (search) {
    const esc = search.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    const re  = new RegExp(esc, 'i');
    const orClauses = [
      { solicitudIdErp: re },
      { solicitanteNombre: re },
      { 'cxcs.folioExterno': re },
      { 'cxcs.nombrePersona': re },
    ];

    // Folio compuesto de CxC ("D0-260705980") — reportado por el usuario: buscar solo el
    // folioExterno ("260705980", la única forma posible hasta ahora, ver 'cxcs.folioExterno'
    // arriba) es ambiguo, porque el mismo número puede repetirse bajo series distintas
    // (D0-260705980 vs A0-260705980 serían indistinguibles). Si el término trae el formato
    // "serie-folio", se agrega una cláusula PRECISA además de la anterior (no la reemplaza,
    // para no romper la búsqueda parcial por folio solo) — $elemMatch es obligatorio acá:
    // 'cxcs' es un arreglo, así que dos condiciones sueltas ({'cxcs.serie':X},
    // {'cxcs.folioExterno':Y}) matchearían aunque X y Y vinieran de DOS CxC distintas de la
    // misma solicitud, no de una sola — $elemMatch exige que ambas valgan en el MISMO elemento.
    const folioCompuesto = search.match(/^\s*([A-Za-z0-9]{1,6})[\s-]+(\d+)\s*$/);
    if (folioCompuesto) {
      const [, serieRaw, folioRaw] = folioCompuesto;
      const escSerie = serieRaw.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
      orClauses.push({
        cxcs: {
          $elemMatch: {
            serie:        new RegExp(`^${escSerie}$`, 'i'),
            folioExterno: new RegExp(folioRaw, 'i'),
          },
        },
      });
    }

    // Búsqueda por monto — mismo criterio de tolerancia que bank.service.js:
    // sin decimales → ±1 peso; 1 decimal → ±0.05; 2+ decimales → ±0.005.
    const cleanNum = search.replace(/[$,\s]/g, '');
    const num       = parseFloat(cleanNum);
    if (!isNaN(num) && num > 0) {
      const decimalPlaces = (cleanNum.split('.')[1] || '').length;
      const tolerance = decimalPlaces === 0 ? 1 : decimalPlaces === 1 ? 0.05 : 0.005;
      const lo = decimalPlaces === 0 ? num : num - tolerance;
      const hi = decimalPlaces === 0 ? num + tolerance : num + tolerance;
      orClauses.push({ monto: { $gte: lo, $lte: hi } });
    }

    filter.$or = orClauses;
  }

  return filter;
}

// `forceStatus` (2026-09-15, permiso collections:read:identificadas): cuando el usuario
// NO tiene collections:write y sí tiene el nuevo permiso, la ruta resuelve
// forceStatus='identificada' y lo manda acá — SIEMPRE gana sobre `filters.status`, para
// que no alcance con mandar `?status=pendiente` a mano para saltarse la restricción.
async function list(filters, { forceStatus } = {}) {
  const { page = 1, limit = 50, status, search, fechaInicio, fechaFin } = filters;
  const filter = _buildBusquedaFilter({ search, fechaInicio, fechaFin });
  const statusEfectivo = forceStatus || status;
  if (statusEfectivo) filter.status = statusEfectivo;

  // Pendientes: más antigua primero — se atiende en el orden en que llegó (decisión
  // del usuario 2026-07-24). Identificadas/rechazadas/canceladas (2026-08-04, a pedido
  // del usuario): más reciente primero — son historial ya resuelto, lo último resuelto
  // es lo que interesa ver arriba. `status` siempre viaja como un único valor (el tab
  // activo, ver collection-request.component.ts#reload) — nunca una lista combinada acá.
  const ordenAscendente = !statusEfectivo || statusEfectivo === 'pendiente';
  const skip = (parseInt(page) - 1) * parseInt(limit);
  const [data, total] = await Promise.all([
    // NO tocar listMine() (abajo, historial personal del solicitante en /mias) — sigue
    // más reciente primero a propósito, sin depender de status.
    CollectionRequest.find(filter)
      .sort({ createdAt: ordenAscendente ? 1 : -1 })
      .skip(skip)
      .limit(parseInt(limit))
      .select('-comprobante.data')
      .populate('bankMovementId', 'banco fecha concepto deposito retiro')
      .populate('formasPago.bankMovementId', 'banco fecha concepto deposito retiro')
      .lean(),
    CollectionRequest.countDocuments(filter),
  ]);

  return {
    data: data.map(d => ({ ...d, comprobante: { ...d.comprobante, tieneComprobante: _tieneAlgunComprobante(d) } })),
    pagination: { total, page: parseInt(page), limit: parseInt(limit), pages: Math.ceil(total / parseInt(limit)) },
  };
}

// Solicitudes creadas por el propio usuario autenticado (rol tienda revisando su historial).
async function listMine(userId, filters) {
  const { page = 1, limit = 50, status, search, fechaInicio, fechaFin } = filters;
  const filter = { ..._buildBusquedaFilter({ search, fechaInicio, fechaFin }), solicitanteUserId: userId };
  if (status) filter.status = status;

  const skip = (parseInt(page) - 1) * parseInt(limit);
  const [data, total] = await Promise.all([
    CollectionRequest.find(filter)
      .sort({ createdAt: -1 })
      .skip(skip)
      .limit(parseInt(limit))
      .select('-comprobante.data')
      .populate('bankMovementId', 'banco fecha concepto deposito retiro')
      .populate('formasPago.bankMovementId', 'banco fecha concepto deposito retiro')
      .lean(),
    CollectionRequest.countDocuments(filter),
  ]);

  return {
    data: data.map(d => ({ ...d, comprobante: { ...d.comprobante, tieneComprobante: _tieneAlgunComprobante(d) } })),
    pagination: { total, page: parseInt(page), limit: parseInt(limit), pages: Math.ceil(total / parseInt(limit)) },
  };
}

// Inicio del día en curso en hora de MÉXICO (no la hora local del servidor,
// que puede correr en otra zona) — mismo patrón ya usado en
// cfdi-poliza-generator.service.js (_medianocheMx): México abolió el DST desde
// 2022, offset fijo UTC-6, así que no hace falta librería de zonas horarias.
// El "hoy" de este conteo debe coincidir con el "hoy" que ve el usuario en
// México, no con la medianoche UTC ni la del servidor.
function _inicioDeHoy() {
  const hoyMX = new Date().toLocaleDateString('en-CA', { timeZone: 'America/Mexico_City' });
  return new Date(`${hoyMX}T06:00:00.000Z`);
}

// Conteos para las tarjetas de stats y los badges de las pestañas (Pendientes/
// Identificadas/Rechazadas, "hoy", monto pendiente). Antes se calculaban en el
// frontend sobre el arreglo de hasta 200 solicitudes que list()/listMine()
// devolvía SIN filtrar por status — con paginación real por status (arriba),
// ese arreglo ya no trae todos los estatus a la vez, así que estos conteos se
// calculan aparte, directo en Mongo, sobre el universo completo (no la página
// actual). `baseFilter` acota a las solicitudes propias en statsMine().
async function _stats(baseFilter) {
  const inicioHoy = _inicioDeHoy();
  const [porStatus, identificadasHoy, rechazadasHoy, montoPendienteAgg] = await Promise.all([
    CollectionRequest.aggregate([
      { $match: baseFilter },
      { $group: { _id: '$status', count: { $sum: 1 } } },
    ]),
    CollectionRequest.countDocuments({ ...baseFilter, status: 'identificada', resueltoAt: { $gte: inicioHoy } }),
    CollectionRequest.countDocuments({ ...baseFilter, status: 'rechazada', resueltoAt: { $gte: inicioHoy } }),
    CollectionRequest.aggregate([
      { $match: { ...baseFilter, status: 'pendiente' } },
      { $group: { _id: null, total: { $sum: '$monto' } } },
    ]),
  ]);

  const counts = { pendiente: 0, identificada: 0, rechazada: 0, cancelada: 0 };
  for (const r of porStatus) if (r._id in counts) counts[r._id] = r.count;

  return {
    counts,
    identificadasHoy,
    rechazadasHoy,
    montoPendienteTotal: montoPendienteAgg[0]?.total ?? 0,
  };
}

async function stats() {
  return _stats({});
}

async function statsMine(userId) {
  return _stats({ solicitanteUserId: userId });
}

// Verifica el acceso de un usuario restringido a UNA solicitud puntual (detalle/
// comprobante/análisis) — usado por getById/getComprobante/analyzeStoredComprobantes.
// 3 niveles, resueltos en collection-request.routes.js#_resolverAccesoSolicitud:
//   - collections:write → sin restricción (forceStatus/ownerOnly ambos null/false).
//   - collections:read:identificadas (sin write) → cualquier dueño, pero acotado a
//     status='identificada' (2026-09-15) — ocultarla de la bandeja pero dejarla
//     accesible por id sería el mismo hueco que ya se cerró en otros dominios (ver
//     GET /cuenta-por-serie-folio, banks:erp:read).
//   - ninguno de los dos (rol tienda, solo collections:read) → sin restricción de
//     status, pero SOLO si la solicitud es la suya (mismo alcance que ya tenía por
//     GET /mias — 2026-09-22, bug real: la tienda quedaba bloqueada de su propio
//     detalle/comprobante porque antes caía directo a 403 sin este chequeo de dueño).
// ForbiddenError (403), no NotFoundError (404) — el registro SÍ existe, el usuario
// no tiene permiso para verlo.
function _checkAccesoSolicitud(cr, { forceStatus, ownerOnly, requestUserId } = {}) {
  if (ownerOnly && String(cr.solicitanteUserId) !== String(requestUserId)) {
    throw new ForbiddenError('No tenés permiso para ver esta solicitud.');
  }
  if (forceStatus && cr.status !== forceStatus) {
    throw new ForbiddenError('No tenés permiso para ver esta solicitud.');
  }
}

async function getById(id, { forceStatus, ownerOnly, requestUserId } = {}) {
  const cr = await CollectionRequest.findById(id)
    .select('-comprobante.data')
    .populate('bankMovementId', 'banco fecha concepto deposito retiro numeroAutorizacion referenciaNumerica')
    .populate('formasPago.bankMovementId', 'banco fecha concepto deposito retiro numeroAutorizacion referenciaNumerica')
    .lean();
  if (!cr) throw new NotFoundError('Solicitud');
  _checkAccesoSolicitud(cr, { forceStatus, ownerOnly, requestUserId });
  return { ...cr, comprobante: { ...cr.comprobante, tieneComprobante: _tieneAlgunComprobante(cr) } };
}

// Para que el ERP (Kore) consulte el estado de una solicitud que él mismo creó
// — busca por solicitudIdErp (lo único que Kore conoce de antemano, nunca el
// _id interno de Numo). Respuesta deliberadamente MÍNIMA (a diferencia de
// getById, que sí regresa el documento completo para la bandeja de Numo):
// Kore ya conoce cxcs/formasPago/comprobantes (los mandó él al crearla) y no
// necesita IDs internos de Mongo ni quién en Numo la resolvió — solo el
// estatus, el motivo si se rechazó, cuándo se resolvió, el movimiento bancario
// al que quedó vinculada, y (agregado a petición del usuario) qué CxC quedaron
// afectadas y con qué monto — antes había que adivinarlo cruzando con Kore.
async function getByErpId(solicitudIdErp) {
  const cr = await CollectionRequest.findOne({ solicitudIdErp: String(solicitudIdErp).trim() })
    .select('solicitudIdErp status motivoRechazo resueltoAt bankMovementId cxcs monto cobroAplicado cobroAplicadoAt formasPago')
    .populate('bankMovementId', 'folio fecha deposito')
    .populate('formasPago.bankMovementId', 'folio fecha deposito')
    .lean();
  if (!cr) throw new NotFoundError('Solicitud');

  // multi-bank-movement: `bankMovement` (singular, arriba) se mantiene
  // byte-idéntico por compatibilidad con Kore (= primer movimiento, campo
  // deprecado en el modelo) — `bankMovements[]` es el agregado nuevo, uno por
  // movimiento DISTINTO, con las formasPago que le tocaron a cada uno.
  const bankMovements = [];
  const entradaPorMovId = new Map();
  for (const f of (cr.formasPago || [])) {
    const mov = f.bankMovementId;
    if (!mov) continue;
    const key = String(mov._id);
    let entrada = entradaPorMovId.get(key);
    if (!entrada) {
      entrada = { folio: mov.folio ?? null, fecha: mov.fecha ?? null, deposito: mov.deposito ?? null, formasPago: [] };
      entradaPorMovId.set(key, entrada);
      bankMovements.push(entrada);
    }
    entrada.formasPago.push({ formaPagoDescripcion: f.formaPagoDescripcion, importe: f.importe });
  }

  return {
    solicitudIdErp:  cr.solicitudIdErp,
    status:          cr.status,
    motivoRechazo:   cr.motivoRechazo ?? null,
    resueltoAt:      cr.resueltoAt ?? null,
    monto:           cr.monto,
    cobroAplicado:   cr.cobroAplicado ?? false,
    cobroAplicadoAt: cr.cobroAplicadoAt ?? null,
    // CxC afectadas por esta solicitud — montoAsignado solo viene lleno en
    // Modo 2 (varias CxC); en Modo 1 (una sola CxC) el monto cobrado es `monto`
    // de arriba, ya que ahí no se reparte entre cuentas.
    cxcs: (cr.cxcs || []).map(c => ({
      erpId:         c.erpId,
      serie:         c.serie ?? null,
      folioExterno:  c.folioExterno ?? null,
      folioFiscal:   c.folioFiscal ?? null,
      montoAsignado: c.montoAsignado ?? null,
    })),
    bankMovement: cr.bankMovementId ? {
      folio:    cr.bankMovementId.folio    ?? null,
      fecha:    cr.bankMovementId.fecha    ?? null,
      deposito: cr.bankMovementId.deposito ?? null,
    } : null,
    bankMovements,
  };
}

// `index` selecciona CUÁL comprobante de la lista unificada (legacy Mongo +
// Drive) — por default el primero, que sigue funcionando igual que antes para
// las solicitudes viejas de un solo comprobante.
async function getComprobante(id, index = 0, { forceStatus, ownerOnly, requestUserId } = {}) {
  // Sin .lean(): con lean() Mongoose no castea el campo Buffer legacy y regresa
  // el tipo BSON crudo (Binary), que Express NO sabe enviar como binario
  // (res.send lo trata como objeto plano y lo serializa mal) — hay que dejar
  // que Mongoose haga el cast normal a Buffer real.
  const cr = await CollectionRequest.findById(id).select('comprobante comprobantes status solicitanteUserId');
  if (!cr) throw new NotFoundError('Solicitud');
  // Ver nota de getById()/_checkAccesoSolicitud() — mismo criterio.
  _checkAccesoSolicitud(cr, { forceStatus, ownerOnly, requestUserId });

  const item = _comprobantesUnificados(cr)[index];
  if (!item) throw new NotFoundError('Comprobante');

  const data = item.storage === 'drive'
    ? await driveComprobantes.descargarComprobante(item.driveFileId)
    : item.data;
  return { data, mimetype: item.mimetype, originalName: item.originalName };
}

// Corre el mismo motor de OCR + matching que ya usa OcrModalComponent
// (analyzeReceipt), pero sobre los comprobantes YA guardados en la solicitud —
// el usuario no tiene que volver a subirlos. Cada comprobante se analiza de
// forma INDEPENDIENTE (nunca se combinan candidatos entre archivos — cada uno
// puede corresponder a un depósito bancario distinto), y se regresa un
// resultado por comprobante para que la búsqueda ayude a ubicar cada depósito.
async function analyzeStoredComprobantes(id, { forceStatus, ownerOnly, requestUserId } = {}) {
  const cr = await CollectionRequest.findById(id).select('comprobante comprobantes status solicitanteUserId');
  if (!cr) throw new NotFoundError('Solicitud');
  // Ver nota de getById()/_checkAccesoSolicitud() — mismo criterio.
  _checkAccesoSolicitud(cr, { forceStatus, ownerOnly, requestUserId });

  const lista = _comprobantesUnificados(cr);
  if (lista.length === 0) throw new NotFoundError('Comprobante');

  const resultados = [];
  for (let i = 0; i < lista.length; i++) {
    const item = lista[i];
    // Cada comprobante se procesa de forma AISLADA: una solicitud puede traer
    // varios (ej. mitad transferencia + mitad efectivo), y que uno esté
    // corrupto o protegido con contraseña no debe tumbar la lectura de los
    // demás, que sí pueden ser perfectamente legibles.
    try {
      const data = item.storage === 'drive'
        ? await driveComprobantes.descargarComprobante(item.driveFileId)
        : item.data;
      const label      = item.originalName || `comprobante#${i}`;
      const extracted  = await extractReceiptData(data, item.mimetype, label);
      const candidates  = await findMatchingMovements(extracted);
      resultados.push({ comprobanteIndex: i, extracted, candidates, totalCandidatos: candidates.length });
    } catch (err) {
      logger.warn(`[analyzeStoredComprobantes] Comprobante #${i} no se pudo leer:`, err.message);
      resultados.push({ comprobanteIndex: i, extracted: {}, candidates: [], totalCandidatos: 0, error: err.message });
    }
  }
  return resultados;
}

// Concilia la solicitud contra uno o varios BankMovement Y aplica el cobro real
// en Kore, en un solo paso (todo o nada): si cualquier parte de la llamada a
// Kore falla, no se guarda nada — ni el status, ni los bankMovementId, ni la
// referencia — para no dejar la solicitud en un estado a medias. El usuario ve
// el error y puede corregir (p.ej. pedirle al cajero que abra su caja) y
// reintentar.
//
// multi-bank-movement (sdd/collection-request-multi-bank-movement): `body`
// reemplaza al antiguo `bankMovementId` escalar — acepta { bankMovementId }
// (atajo D3, expande a TODAS las formasPago, comportamiento byte-idéntico al de
// antes de este cambio) o { asignaciones: [{ formaPagoDocId, bankMovementId }] }
// (una asignación por forma de pago; clave = _id REAL del subdocumento, D2 —
// nunca formaPagoId, que no es único dentro de formasPago[]).
// resolverAsignaciones() aplica el guard todo-o-nada ANTES de tocar Kore/Mongo:
// no existe identificación parcial (spec). Sigue habiendo EXACTAMENTE una
// llamada a Kore (aplicarSolicitudOperacion) sin importar cuántos movimientos
// distintos resulten — N=1 usa el mismo camino que N>1 (D5: "una sola rama, sin
// bifurcación"), solo con 1 iteración del bucle de setErpIds.
//
// La sesión de caja se resuelve con el CAJERO que generó la solicitud
// (cr.solicitanteUserId), NO con el usuario de cobranza/contabilidad que está
// identificando — es el cajero quien tiene una caja abierta en Kore.

// 2026-08-14: mismo tipo de ajuste que ya usaba _toISOFechaPago() en el panel
// manual de cobros (cobro-panel.component.ts, que sigue en +7hrs — NO TOCAR
// ese archivo, es un contrato distinto) — Kore muestra fecha_real_pago con el
// día ANTERIOR si se manda a medianoche UTC (T00:00:00Z), así que se compone
// la fecha civil (UTC) + un offset fijo.
// 2026-08-20: Kore cambió el offset que corrige el desfase de +7hrs a +10hrs
// para Solicitudes de Cobro — confirmado por el usuario, aplica a TODAS las
// solicitudes sin excepción (no depende de tipo de forma de pago).
// Recibe el `fecha` (Date) de un BankMovement; fallback a "ahora" si no hay
// fecha válida (no debería pasar nunca — `fecha` es required en el schema).
function _fechaRealPagoKore(fecha) {
  const d = fecha instanceof Date ? fecha : new Date(fecha);
  if (Number.isNaN(d.getTime())) return new Date().toISOString();
  return `${d.toISOString().slice(0, 10)}T10:00:00Z`;
}

async function identificar(id, body, user) {
  const cr = await CollectionRequest.findById(id);
  if (!cr) throw new NotFoundError('Solicitud');
  if (cr.status === 'identificada') throw new BadRequestError('La solicitud ya está identificada');

  if (!cr.conceptoId) {
    throw new BadRequestError(
      'La solicitud no trae conceptoId — no se puede aplicar el cobro automáticamente en Kore. ' +
      'Resuelve este cobro manualmente desde el panel de Bancos.',
    );
  }

  // Guard todo-o-nada (spec: "Todo-o-nada completeness gate") — ANTES de tocar
  // Kore o Mongo (más allá del findById de arriba). resolverAsignaciones lanza
  // BadRequestError si CUALQUIER formaPago queda sin AL MENOS un bankMovementId
  // asignado. `movIdsPorFormaPago` (2026-08-27): una formaPago con 2+ movIds
  // asignados = 1 sola forma de pago pagada con varios depósitos separados
  // (ver depositosAdicionales en CollectionRequest.model.js).
  const { porMovId: asignacionesPorMovId, movIdsPorFormaPago } = resolverAsignaciones(cr, body);
  const movIds = [...asignacionesPorMovId.keys()];

  // 1 sola query para TODOS los movimientos asignados (reemplaza el antiguo
  // findOne de un solo bankMovementId) — spec: "el número de queries no escala".
  //
  // Bug real 2026-08-24: este filtro usaba `uuidXML: null`, que se recalcula en
  // aplicarLogicaErp() (bank.service.js) como "¿tiene ALGÚN erpLink con
  // folioFiscal?" — bloqueaba CUALQUIER movimiento que ya hubiera tocado
  // cualquier CxC alguna vez, incluso para agregar un SEGUNDO abono parcial
  // legítimo contra la MISMA CxC desde otra solicitud de cobro (reproducido en
  // vivo: un depósito con un abono parcial de $500/$2203.36, status todavía
  // 'no_identificado', fue rechazado 404 al intentar aplicarle $100 más de la
  // misma CxC). Regla de negocio confirmada por el usuario: un depósito sigue
  // siendo candidato a nuevas identificaciones mientras su `status` sea
  // 'no_identificado' o 'reclasificado' (por conciliar) — 'identificado' u
  // 'otros' sí deben excluirlo. buildErpLinksParaCobro() (collection-request-erp-links.js)
  // ya acumulaba correctamente sobre erpLinks existentes del mismo erpId — el
  // único bloqueo real estaba acá.
  // 'nuevo' (2026-12-01, Conciliación Bancaria fase 1): mismo criterio que 'no_identificado' —
  // un depósito recién importado es candidato igual, no hay que esperar a que el cron lo
  // reclasifique para poder aplicarle un cobro. Sin esto, el frontend ya lo muestra como
  // candidato pero el backend lo rechazaría acá con 404.
  const movs = await BankMovement.find({ _id: { $in: movIds }, status: { $in: ['nuevo', 'no_identificado', 'reclasificado'] } });
  if (movs.length !== movIds.length) throw new NotFoundError('Movimiento bancario');
  const movPorId = new Map(movs.map(m => [String(m._id), m]));
  const movsOrdenados = movIds.map(movId => movPorId.get(movId));

  // Mapa inverso formaPagoDocId -> PRIMER movId (orden de asignación), para
  // resolver referencia/Aut/Numo/BancoID "principales" de CADA forma de pago
  // con SU PROPIO movimiento asignado — antes de este cambio solo existía un
  // `mov` global para toda la solicitud. Si la forma de pago tiene 2+ movIds
  // (2026-08-27, split de 1 sola forma de pago entre varios depósitos), los
  // adicionales se resuelven aparte (ver depositosAdicionalesPorFormaPagoDocId).
  const movIdPorFormaPagoDocId = new Map();
  for (const [docId, movIdsDeEstaForma] of movIdsPorFormaPago) {
    movIdPorFormaPagoDocId.set(docId, movIdsDeEstaForma[0]);
  }

  // montoEfectivo por (formaPagoDocId, movId) — con 1 solo movimiento asignado,
  // el efectivo es el importe COMPLETO de la forma de pago (comportamiento sin
  // cambios); con 2+ (split), cada movimiento aporta lo que él mismo depositó
  // (`deposito` real, nunca un reparto inventado a mano) — evita contar el
  // importe completo de la forma de pago una vez por cada depósito asignado
  // (ver buildErpLinksParaCobro, que suma esto para saldoPagado/saldoPagadoTotal).
  function montoEfectivo(f, movId) {
    const movIdsDeEstaForma = movIdsPorFormaPago.get(String(f._id)) ?? [];
    if (movIdsDeEstaForma.length <= 1) return f.importe;
    return movPorId.get(movId)?.deposito ?? 0;
  }

  // Reconciliación de montos — advisory (spec: "NUNCA bloquea"). Se calcula
  // aquí porque ya tenemos formasPago + movimientos, sin depender de Kore.
  const reconciliacion = calcularReconciliacion(cr, movsOrdenados);

  // 1. Sesión de caja del cajero solicitante.
  let sesionId, koreToken;
  try {
    ({ sesionId, koreToken } = await koreCaja.obtenerSesionCaja(cr.solicitanteUserId));
  } catch (err) {
    if (err instanceof koreCaja.KoreCajaError) {
      throw new BadRequestError(`No se pudo obtener la sesión de caja del solicitante: ${err.message}`);
    }
    throw err;
  }

  // 2. Saldo EN VIVO de cada CxC (antes de aplicar este cobro) — necesario para
  // calcular erpLinks[].saldoActual con el mismo criterio que el panel de cobros
  // (no el `total` que Kore mandó al crear la solicitud, que puede estar
  // desactualizado si hubo pagos parciales de por medio).
  let cuentasKore;
  try {
    const ids = cr.cxcs.map(c => c.erpId).join(',');
    cuentasKore = await koreCaja.obtenerCuentasKore(koreToken, ids);
  } catch (err) {
    if (err instanceof koreCaja.KoreCajaError) {
      throw new BadRequestError(`No se pudo consultar el saldo de la(s) CxC en Kore: ${err.message}`);
    }
    throw err;
  }

  // 2b. Best-effort: si alguna CxC llegó sin folioFiscal (foto de cr.cxcs tomada al
  // CREAR la solicitud — Kore puede timbrar el CFDI después, antes de autorizarla),
  // se reintenta contra /cuentas-pendientes del ERP, que sí lo trae. Nunca bloquea el
  // cobro: si el ERP no responde o no encuentra la cuenta, se sigue sin folioFiscal
  // (mismo criterio de "recuperar cuando sea posible, nunca a costa de trabar el
  // cobro" que ya usa _backfillFormasPagoYFolioFiscal en erp.routes.js).
  const cuentaKorePorId = new Map(cuentasKore.map(c => [String(c.id), c]));
  for (const cxc of cr.cxcs) {
    if (cxc.folioFiscal) continue;
    const rango = erpRoutes._rangoDesdeFollo(cxc.folioExterno);
    if (!rango) continue; // folioExterno con formato inesperado — no se puede acotar la fecha, se deja para el rescate manual
    try {
      const { raw } = await erpRoutes._sincronizarConRetry({
        serieExterna: cxc.serie, folioExterno: String(cxc.folioExterno),
        fechaDesde: rango.fechaDesde, fechaHasta: rango.fechaHasta,
      });
      const encontrada = raw.find(c => String(c.folioExterno) === String(cxc.folioExterno) && (!cxc.serie || String(c.serieExterna) === String(cxc.serie)));
      if (encontrada?.folioFiscal) {
        const cuenta = cuentaKorePorId.get(String(cxc.erpId));
        if (cuenta) cuenta.folioFiscal = encontrada.folioFiscal;
      }
    } catch (err) {
      logger.warn(`[collection-requests] identificar ${id}: no se pudo recuperar folioFiscal para erpId=${cxc.erpId} vía /cuentas-pendientes (se continúa sin él): ${err.message}`);
    }
  }

  // 3. La referencia bancaria SIEMPRE la asigna Numo con el folio del
  // movimiento identificado — nunca la que (no) haya mandado el ERP. Ahora
  // CADA forma de pago usa el folio de SU PROPIO movimiento asignado (antes
  // había un solo `mov` para toda la solicitud) y persiste su propio
  // bankMovementId (D1/D2). Si la forma de pago quedó con 2+ movimientos
  // asignados (2026-08-27, split), el primero es el "principal"
  // (bankMovementId, igual que siempre) y el resto se persisten en
  // depositosAdicionales con su propio monto real depositado.
  const formasPagoConRef = cr.formasPago.map(f => {
    // Formas no bancarias (efectivo de caja, etc.) pueden no tener movimiento
    // asignado — en ese caso referencia/bankMovementId quedan en blanco, igual
    // que estaban antes de identificar. Ver resolverAsignaciones() que exime a
    // estas formas del guard todo-o-nada.
    const movIdsDeEsta = movIdsPorFormaPago.get(String(f._id)) ?? [];
    const [movIdPrincipal, ...movIdsExtra] = movIdsDeEsta;
    const movDeEstaForma = movIdPrincipal ? movPorId.get(movIdPrincipal) : null;
    return {
      ...f.toObject(),
      referencia:     String(movDeEstaForma?.folio ?? ''),
      bankMovementId: movDeEstaForma?._id ?? null,
      depositosAdicionales: movIdsExtra.map(movId => ({
        bankMovementId: movPorId.get(movId)._id,
        montoEfectivo:  montoEfectivo(f, movId),
      })),
    };
  });

  // 4. Avisar a Kore el estatus de revisión contable de la solicitud (endpoint
  // distinto al de aplicar el cobro) — con el token del usuario de cobranza/
  // contabilidad que está identificando, NO el del cajero: esta acción es
  // "revisión contable", no aplicar un cobro, y el cajero puede no tener nada
  // que ver con quién revisa. Kore EXIGE este aviso (APROBADO) antes de
  // permitir aplicar el cobro — confirmado con Kore real: intentar aplicar el
  // cobro sin este paso responde 400 "no puede aplicar operaciones... hasta
  // resolver las solicitudes generadas anteriormente". Todo o nada: si Kore
  // rechaza este aviso, no se aplica el cobro (paso 5) ni se persiste nada en
  // Numo.
  let yaAplicadoEnKore = false;
  try {
    const tokenRevisor = await koreCaja.obtenerTokenKore(user._id);
    const avisoResult = await koreCaja.actualizarEstatusSolicitud(tokenRevisor, cr.solicitudIdErp, 'APROBADO', 'Cobro conciliado y aplicado en Numo');
    console.log(`[collection-requests] identificar ${id}: Kore confirmó APROBADO para solicitudIdErp=${cr.solicitudIdErp} →`, JSON.stringify(avisoResult));
  } catch (err) {
    const estatusReal = koreCaja.estatusActualDeErrorKore(err);
    if (estatusReal === 'APROBADO') {
      // Reintento sobre una solicitud que un intento anterior ya dejó
      // APROBADO en Kore, pero que no se persistió en Numo porque el cobro
      // (paso 5) falló en ese intento previo — no es un error real, se sigue.
      console.warn(`[collection-requests] identificar ${id}: Kore ya tenía solicitudIdErp=${cr.solicitudIdErp} en APROBADO (reintento) — se continúa con el cobro.`);
    } else if (estatusReal === 'APLICADO') {
      // Kore YA aplicó el cobro real en un intento anterior — lo que falló
      // fue el guardado posterior en Numo (o el propio aviso de este
      // intento llegó tarde), no el cobro en sí. No hay que volver a avisar
      // ni volver a aplicar (duplicaría el cobro del lado de Kore, que
      // ACUMULA sobre saldos existentes) — solo reconciliar: persistir en
      // Numo el/los movimiento(s) que el usuario ya eligió en esta llamada,
      // saltando los pasos 5 y 6 (resolución de banco + aplicar cobro).
      console.warn(`[collection-requests] identificar ${id}: Kore ya tiene solicitudIdErp=${cr.solicitudIdErp} en APLICADO — se reconcilia sin reaplicar el cobro.`);
      yaAplicadoEnKore = true;
    } else if (err instanceof koreCaja.KoreCajaError) {
      throw new BadRequestError(`No se pudo notificar el estatus a Kore: ${err.message}`);
    } else {
      throw err;
    }
  }

  let koreResult;
  if (!yaAplicadoEnKore) {
    // 5. BancoID — igual criterio que _matchBancoDefault() en cobro-panel.component.ts
    // (panel manual): en un inicio solo se mandaba para claveSAT '03' (transferencia).
    // Acá no hay un humano confirmando el banco en pantalla antes de aplicar (a
    // diferencia del panel manual), pero el usuario confirmó (2026-07-28) que igual
    // quiere el mismo fallback: si el banco del movimiento no matchea ningún banco
    // del catálogo de Kore, se manda bancos[0] (el primero del catálogo) en vez de
    // dejar el cobro sin BancoID. Con varios movimientos, cada uno puede
    // corresponder a un banco distinto (ej. transferencia BBVA + otra Santander) —
    // el match se resuelve POR MOVIMIENTO (bancoDefaultPorMovId); los catálogos
    // (formasPagoKore/bancosKore) se piden UNA sola vez, no por movimiento. Todo o
    // nada: si Kore rechaza cualquiera de los 2 catálogos, no se aplica el cobro
    // (mismo criterio que el resto de la función).
    //
    // 2026-09-01 (pedido explícito del usuario, caso real: Cheque en Bancomer +
    // Transferencia en Banco Azteca en la misma solicitud): bancoDefaultPorMovId ya
    // se resolvía por movimiento para TODOS los movimientos de la solicitud (el
    // `for` de abajo nunca filtró por tipo de forma de pago) — el dato correcto ya
    // estaba disponible, solo no se aplicaba al payload de Cheque/Depósito en
    // efectivo por el gate de abajo (ver datosAdicionalesPorFormaPago). Se extendió
    // el gate para reusar el MISMO bancoDefaultPorMovId ya calculado en Cheque y
    // Depósito en efectivo — ambos tienen un depósito bancario real detrás, igual
    // que transferencia, así que la misma necesidad aplica. SIN CONFIRMAR todavía
    // contra Kore real si su catálogo acepta BancoID para estos 2 tipos (mismo
    // riesgo que ya se vio con "Num Recibo" para Cheque, rechazado en su momento) —
    // probar antes de dar por buena esta extensión.
    const bancoDefaultPorMovId = new Map();
    const formaPagoRequiereBanco = new Map();
    // Depósito en efectivo no tiene claveSAT propia (Kore la reporta como Efectivo, '01'),
    // así que se identifica por NOMBRE — mismo criterio ya usado por
    // _esFormaPagoBancariaKore() en formas-pago-cxc.service.js.
    const formaPagoEsDepositoEfectivo = new Map();
    const _esDepositoEfectivoKore = (nombreFormaPago) => /DEPOSITO.*EFECTIVO/.test(
      String(nombreFormaPago ?? '').normalize('NFD').replace(/[̀-ͯ]/g, '').trim().toUpperCase(),
    );
    // 2026-08-28 (pedido explícito del usuario) — Cheque, mismo criterio de detección por
    // nombre que depósito en efectivo (tampoco tiene claveSAT propia distintiva). Regex
    // amplio a propósito (sin anclar "NOMINATIVO" ni nada más) para tolerar variantes del
    // nombre en el catálogo de Kore, mismo espíritu que el resto de estos matches.
    const formaPagoEsCheque = new Map();
    const _esChequeKore = (nombreFormaPago) => /CHEQUE/.test(
      String(nombreFormaPago ?? '').normalize('NFD').replace(/[̀-ͯ]/g, '').trim().toUpperCase(),
    );
    try {
      const formasPagoKore = await koreCaja.listarFormasPago(koreToken);
      for (const f of formasPagoKore) {
        formaPagoRequiereBanco.set(String(f.id), f.claveSAT === '03');
        formaPagoEsDepositoEfectivo.set(String(f.id), _esDepositoEfectivoKore(f.nombre));
        formaPagoEsCheque.set(String(f.id), _esChequeKore(f.nombre));
      }
      // 2026-09-01: además de transferencia, Cheque y Depósito en efectivo también
      // reusan bancoDefaultPorMovId ahora (ver comentario arriba) — el catálogo de
      // bancos se pide si CUALQUIERA de los 3 tipos está presente en la solicitud.
      const algunaFormaNecesitaBanco = cr.formasPago.some(f =>
        formaPagoRequiereBanco.get(f.formaPagoId) || formaPagoEsCheque.get(f.formaPagoId) || formaPagoEsDepositoEfectivo.get(f.formaPagoId));
      if (algunaFormaNecesitaBanco) {
        const bancosKore = await koreCaja.listarBancos(koreToken);
        for (const movDelGrupo of movsOrdenados) {
          bancoDefaultPorMovId.set(String(movDelGrupo._id), matchBancoDefault(bancosKore, movDelGrupo.banco));
        }
      }
    } catch (err) {
      if (err instanceof koreCaja.KoreCajaError) {
        throw new BadRequestError(`No se pudo resolver el banco para aplicar el cobro: ${err.message}`);
      }
      throw err;
    }

    // 6. Aplicar el cobro — ahora que Kore ya aprobó la solicitud, este endpoint
    // dedicado la aplica internamente con los datos que Kore ya tiene desde que
    // ÉL creó la solicitud; lo único que se manda, por cada forma de pago, es su
    // FormaPagoID, BancoID (solo si esa forma de pago lo requiere, ver arriba) y
    // DOS datos del movimiento identificado: "Aut" (el folio interno de Numo,
    // mismo folio que `referencia`, arriba) y "Numo" (el numeroAutorizacion
    // bancario real, extraído por OCR) — ambos por separado, ninguno reemplaza al
    // otro. Igual en Modo 1 y Modo 2 — un elemento del arreglo por cada forma de pago.
    // Fix 2026-08-04: el nombre correcto es "Aut", no "Autorizacion" — confirmado
    // contra el panel manual (cobro-panel.component.ts, ya funcionando en
    // producción), que es la única otra parte del sistema que manda este mismo
    // dato a Kore. El nombre equivocado provocaba errores del lado de Kore al
    // aplicar cobros vía Solicitudes de Cobro.
    // Fix 2026-08-04 (mismo día, después) — Kore actualizó su configuración: ahora
    // rechaza la solicitud completa si CUALQUIER forma de pago que no sea
    // transferencia (saldo a favor, cheque, depósito en efectivo) trae
    // DatosAdicionales. Antes se mandaba Aut/Numo sin importar el tipo; ahora se
    // exige el MISMO criterio que ya usa BancoID (`formaPagoRequiereBanco`,
    // claveSAT==='03') — nunca se manda DatosAdicionales fuera de transferencia.
    // Riesgo aceptado, no un descuido: una solicitud pagada 100% en efectivo/
    // cheque/saldo a favor ya no deja ningún tag Aut en Kore, así que
    // _montoSaldoLinkPorMovimiento (erp.routes.js) no podrá volver a matchearla
    // contra Kore más adelante — es una restricción nueva del lado de Kore, no
    // algo que Numo pueda evitar mientras la solicitud se siga aplicando.
    //
    // 2026-08-12 — Depósito en efectivo TAMBIÉN manda DatosAdicionales, a pedido
    // explícito del usuario, pero con un contrato distinto al de transferencia:
    // un solo tag `Num Recibo` (no el par Aut/Numo) con el folio consecutivo de
    // Numo — confirmado contra el ejemplo real que Kore espera para esta forma
    // de pago específica.
    //
    // 2026-08-14 - fechaRealPago se agrega como campo HERMANO de FormaPagoID/
    // BancoID (no dentro de DatosAdicionales) para las TRES variantes de forma
    // de pago, sin condicion de tipo (a diferencia de BancoID/DatosAdicionales)
    // - a pedido explicito del usuario, ya validado contra Kore. Cada forma de
    // pago manda la fecha de SU PROPIO movimiento (movDeEstaForma.fecha), no
    // una fecha global de la solicitud - soporta el caso multi-movimiento donde
    // 2 formas de pago estan asignadas a 2 depositos distintos con fechas
    // distintas. Ver _fechaRealPagoKore() arriba para el ajuste de offset.
    // 2026-08-20: Kore renombró el campo a snake_case ("fecha_real_pago") —
    // confirmado por el usuario, este cambio es propio de Solicitudes de Cobro,
    // el panel manual de cobros no usa este mismo objeto y no se toca.
    //
    // 2026-08-20 (mismo día, corrección real contra Kore): Kore además EXIGE
    // fecha_real_pago A NIVEL RAÍZ del body (hermano de todo el arreglo
    // DatosAdicionalesPorFormaPago, no solo dentro de cada elemento) — rechazo
    // real confirmado por el usuario: "fecha_real_pago es obligatorio para
    // solicitudes de Tipo=REVISION_CONTABLE". El de cada forma de pago (arriba)
    // se conserva para el desglose real por depósito (pedido explícito del
    // usuario); el de raíz usa la fecha del PRIMER movimiento asignado — solo
    // para satisfacer el chequeo obligatorio de Kore, decisión confirmada con
    // el usuario ante la ambigüedad de qué fecha única usar si hay varios
    // movimientos con fechas distintas.
    const fechaRealPagoRaiz = _fechaRealPagoKore(movsOrdenados[0]?.fecha ?? new Date());

    // 2026-08-27 (CORREGIDO tras rechazo real de Kore): 1 SOLO elemento del arreglo
    // por forma de pago — nunca uno repetido por depósito. Rechazo real: "la forma
    // de pago X subió N comprobante(s)... debe indicar el dato adicional... con N
    // valor(es) separados por coma" — Kore espera los N valores (uno por depósito)
    // JUNTOS en el mismo campo, separados por coma, no N elementos con el mismo
    // FormaPagoID repetido (lo que se había armado antes de esta corrección, sin
    // probar). Con 1 solo depósito (caso común, sin split) el join() de un arreglo
    // de 1 elemento da el mismo valor de siempre, sin coma — comportamiento
    // idéntico al de antes de este cambio.
    const datosAdicionalesPorFormaPago = cr.formasPago.map(f => {
      // Formas no bancarias (efectivo de caja, etc.) pueden no tener movimiento
      // asignado — ver resolverAsignaciones() que las exime del guard.
      const movIdsDeEstaForma = movIdsPorFormaPago.get(String(f._id)) ?? [];
      const movsDeEstaForma   = movIdsDeEstaForma.map(movId => movPorId.get(movId)).filter(Boolean);
      const movPrincipal      = movsDeEstaForma[0] ?? null;
      const bancoDefault      = movIdsDeEstaForma[0] ? (bancoDefaultPorMovId.get(movIdsDeEstaForma[0]) ?? null) : null;
      const esTransferencia     = formaPagoRequiereBanco.get(f.formaPagoId) === true;
      const esDepositoEfectivo  = formaPagoEsDepositoEfectivo.get(f.formaPagoId) === true;
      const esCheque            = formaPagoEsCheque.get(f.formaPagoId) === true;
      const autJuntos  = movsDeEstaForma.map(m => m.folio || '').join(',');
      // 2026-08-31 (pedido explícito del usuario, SOLO Solicitudes de Cobro — el cobro
      // manual de cobro-panel.component.ts no manda este tag si no hay autorización, en
      // vez de mandar un literal): cuando el depósito no trae autorización bancaria
      // (OCR no la detectó), se manda la leyenda "NULL" en vez de string vacío.
      const numoJuntos  = movsDeEstaForma.map(m => m.numeroAutorizacion || 'NULL').join(',');
      // 2026-09-01: Cheque y Depósito en efectivo se suman a Transferencia acá —
      // los 3 tienen un depósito bancario real detrás (bancoDefault ya se resolvió
      // POR MOVIMIENTO arriba, sin importar el tipo). SIN CONFIRMAR contra Kore
      // real todavía si su catálogo acepta BancoID para estos 2 tipos.
      const necesitaBanco = esTransferencia || esCheque || esDepositoEfectivo;
      return {
        ...(necesitaBanco && bancoDefault ? { BancoID: bancoDefault.id } : {}),
        FormaPagoID: f.formaPagoId,
        // fecha_real_pago del PRIMER depósito asignado — mismo criterio que
        // fechaRealPagoRaiz (abajo) para la ambigüedad de "varios movimientos,
        // 1 sola fecha posible" cuando hay split.
        // Para formas no bancarias sin movimiento, se usa hoy como fallback —
        // Kore exige fecha_real_pago en todos los elementos, pero no tiene
        // sentido derivarla de un depósito que no existe.
        fecha_real_pago: _fechaRealPagoKore(movPrincipal?.fecha ?? new Date()),
        ...(esTransferencia ? {
          DatosAdicionales: [
            { Nombre: 'Aut',  Valor: autJuntos },
            { Nombre: 'Numo', Valor: numoJuntos },
          ],
        } : {}),
        // 2026-08-28 — AJUSTE explícito del usuario, todavía SIN confirmar contra Kore
        // (pendiente de la próxima prueba): "Num Recibo" vacío, "Numo" ahora lleva
        // autJuntos (el folio — antes era "Num Recibo" quien lo llevaba) y un 3er campo
        // nuevo "Aut" lleva numoJuntos (autorización bancaria — antes era "Numo"). Mismos
        // 2 nombres de campo que transferencia ("Aut"/"Numo"), pero con la semántica
        // INVERTIDA a propósito (acá "Numo"=folio, "Aut"=autorización; en transferencia,
        // línea ~921 arriba, es al revés) — no unificar ambos bloques asumiendo que
        // comparten semántica solo porque comparten nombres de campo. Sigue valiendo la
        // regla de nunca concatenar 2 valores distintos en un mismo campo (ver
        // project_kore_numo_catalog_contradiction.md).
        ...(esDepositoEfectivo ? {
          DatosAdicionales: [
            { Nombre: 'Num Recibo', Valor: '' },
            { Nombre: 'Numo', Valor: autJuntos },
            { Nombre: 'Aut', Valor: numoJuntos },
          ],
        } : {}),
        // 2026-08-28 (mismo día, rechazo real de Kore) — Cheque NO tiene "Num Recibo" en
        // su catálogo en absoluto (a diferencia de depósito en efectivo): "el dato
        // adicional 'Num Recibo' no está configurado en la forma de pago CHEQUE... los
        // campos configurados son: Numo". Manda "Numo" con autJuntos (folio) — mismo
        // valor/criterio que el primer experimento de depósito en efectivo cuando iba
        // solo, ver memoria. 2026-08-28 (mismo día, ajuste explícito del usuario, SIN
        // confirmar todavía contra Kore): se agrega "Aut" con numoJuntos (autorización
        // bancaria) — mismos 2 campos que depósito en efectivo ahora (línea ~945 arriba),
        // sin "Num Recibo" porque Cheque no lo tiene en su catálogo.
        ...(esCheque ? {
          DatosAdicionales: [
            { Nombre: 'Numo', Valor: autJuntos },
            { Nombre: 'Aut', Valor: numoJuntos },
          ],
        } : {}),
      };
    });

    try {
      koreResult = await koreCaja.aplicarSolicitudOperacion(sesionId, cr.solicitudIdErp, koreToken, datosAdicionalesPorFormaPago, fechaRealPagoRaiz);
    } catch (err) {
      if (err instanceof koreCaja.KoreCajaError) {
        // aplicarSolicitudOperacion ya loguea el payload y el rechazo crudo de
        // Kore por consola — este log adicional deja explícito con qué
        // solicitud/CxC se relaciona ese rechazo, para no tener que cruzar logs.
        console.warn(`[collection-requests] identificar ${id}: Kore rechazó el cobro (cxcs=${cr.cxcs.map(c => c.erpId).join(',')}, conceptoId=${cr.conceptoId}):`, err.message, err.koreBody ? JSON.stringify(err.koreBody) : '');
        // 2026-10-07 — Caso real: Kore dice "forma de pago del anticipo" aunque
        // formasPago de Numo no tenga ningún anticipo. Causa confirmada: el webhook
        // con el que Kore crea la solicitud en Numo (create(), más arriba) no incluyó
        // una forma de pago extra (anticipo) que el cajero sí tiene registrada del
        // lado de Kore — gap en la integración de Kore hacia Numo, no en el parseo de
        // Numo (parseFormasPago/saldosAplicados sí sabe representar un anticipo si
        // Kore lo manda). Kore no expone GET para leer las formasPago de una
        // solicitud-operacion (todos los endpoints probados devuelven 403/500/vacío),
        // por lo que este guard reactivo es la única defensa posible desde Numo hasta
        // que Kore exponga ese GET.
        // 2026-10-08 — CONFIRMADO contra un caso real: para cuando este error ocurre,
        // Kore YA aceptó el aviso APROBADO (paso anterior) y NO ofrece ninguna forma
        // de revertirlo desde su API — ni reintentando Identificar, ni con Rechazar
        // (ver rama estatusReal==='APROBADO' en rechazar(), abajo). La única vía que
        // desatascó el caso real fue una corrección manual directa en la base de
        // datos de Kore, hecha por quien la administra. "Cancelar y recrear desde la
        // caja" (mensaje anterior de este guard) es FALSO — no es una opción una vez
        // que se llega a este punto.
        const esMismatchAnticipo = /cat.logo de anticipos|forma de pago del anticipo|forma de pago identificable/i.test(err.message);
        if (esMismatchAnticipo) {
          throw new BadRequestError(
            'Kore rechazó el cobro porque la solicitud tiene registrada una forma de pago (probablemente un ' +
            `anticipo) que nunca llegó al registro de Numo (formasPago en Numo: ${cr.formasPago.map(f => f.formaPagoDescripcion).join(', ')}). ` +
            'IMPORTANTE: Kore ya marcó esta solicitud como APROBADO y no permite revertir ese estatus desde la ' +
            'API — reintentar "Identificar" no va a funcionar, y "Rechazar" tampoco mientras siga en APROBADO. ' +
            'Hay que escalar con quien administra la base de datos de Kore: es la única vía confirmada para ' +
            'desbloquear este tipo de caso.',
          );
        }
        throw new BadRequestError(`Kore rechazó el cobro: ${err.message}`);
      }
      // Error de RED (sin respuesta HTTP: timeout, ECONNRESET, DNS, etc. — ver
      // kore-caja.service.js#_operacionConReintento, que relanza el error de axios
      // TAL CUAL cuando no hay `response`) — a diferencia de KoreCajaError (Kore
      // respondió, aunque sea con un rechazo), acá NO hay forma de saber si Kore
      // alcanzó a aplicar el cobro antes de que se perdiera la respuesta. Incidente
      // real 2026-08-19: un corte de red justo acá dejó la CxC cobrada en Kore sin
      // NINGÚN rastro en Numo (ni inconsistenciaPostKore, ni bankMovementId), porque
      // este catch simplemente relanzaba el error crudo — la solicitud quedaba en
      // 'pendiente' para siempre, y un segundo intento chocaba con Kore rechazando
      // "ya aplicado" sin que Numo supiera qué había pasado. Mismo criterio de
      // "nunca reintentar a ciegas" que ya usa el catch de la transacción más abajo
      // (paso 7) — se marca inconsistenciaPostKore aunque acá todavía no haya
      // `koreResult` (justamente porque no se sabe si lo hay del lado de Kore).
      const mensaje = `Error de red al aplicar el cobro en Kore (solicitudIdErp=${cr.solicitudIdErp}) — no se pudo confirmar si Kore alcanzó a procesarlo: ${err.message}`;
      await CollectionRequest.updateOne({ _id: cr._id }, {
        inconsistenciaPostKore: { at: new Date(), mensaje, movimientosPendientes: movIds },
      });
      logger.error(`[collection-requests] INCONSISTENCIA-POST-KORE (red, aplicarSolicitudOperacion) id=${id} solicitudIdErp=${cr.solicitudIdErp}: ${err.message}`);
      throw new BadRequestError(
        `No se pudo confirmar si Kore aplicó el cobro (falla de red: ${err.message}). ` +
        'Verificá manualmente en Kore antes de reintentar — la solicitud quedó marcada para revisión manual (inconsistenciaPostKore).',
      );
    }
  } else {
    koreResult = {
      reconciliado: true,
      mensaje: 'Kore ya tenía la solicitud en APLICADO antes de este intento — se omitió reaplicar el cobro, solo se reconcilió en Numo.',
      at: new Date(),
    };
  }

  // 7. Kore YA ACEPTÓ el cobro (paso irreversible desde Numo, D4) — vincular
  // CADA grupo de CxC/movimiento con el MISMO mecanismo que usa el panel de
  // cobros (erpLinks/erpIds/identificadoPor/saldoErp/status vía
  // aplicarLogicaErp), no un simple status a mano, y guardar la solicitud —
  // TODO dentro de una sola transacción Mongo (conTransaccion, D5). Si
  // cualquier escritura falla a mitad de camino (incluido un ConflictError
  // porque otro usuario ya tiene un movimiento tomado — antes se dejaba
  // propagar tal cual; ahora Kore YA aplicó el cobro, así que un reintento
  // ciego lo duplicaría, ver catch más abajo), NO se reintenta: se marca
  // inconsistenciaPostKore para revisión manual. Un solo grupo (N=1) usa
  // exactamente el mismo camino, sin bifurcación (D5).
  //
  // identificadoPor (dentro de setErpIds) queda a nombre de quien AUTORIZA (el
  // usuario de cobranza/contabilidad que ejecuta esta acción) — cambio de
  // criterio 2026-07-29, revierte la decisión del 2026-07-07 que dejaba acá al
  // cajero solicitante. `cr.resueltoPorUserId`/`resueltoPorNombre` (más abajo)
  // ya guardaban a este mismo usuario desde el 07-07 — ahora esa misma
  // identidad también queda en cada BankMovement.
  //
  // pagadoTotalCxc (D5, solo Modo 1): total pagado a la CxC ÚNICA por TODOS
  // los grupos combinados de este cobro — sin esto, cada grupo vería solo su
  // propia porción y dos links de un mismo cobro multi-movimiento quedarían
  // con saldoActual distinto entre sí (bug documentado en el design: 2×50k en
  // una CxC de 100k dejaría saldoActual=50k en AMBOS links en vez de 0).
  const pagadoTotalCxc = cr.cxcs.length === 1 ? cr.monto : null;
  const emisionesDiferidas = [];
  try {
    await conTransaccion(async (session) => {
      for (const [movId, formasDelGrupo] of asignacionesPorMovId) {
        const movDelGrupo = movPorId.get(movId);
        // montoEfectivo (2026-08-27): con 1 forma de pago repartida entre 2+
        // depósitos, cada grupo debe aportar SOLO lo que este movimiento en
        // particular depositó — sin este override, formasDelGrupo sumaría el
        // importe COMPLETO de la forma de pago en cada uno de sus grupos
        // (doble conteo real de saldoPagado/saldoPagadoTotal, ver
        // buildErpLinksParaCobro). Sin cambios cuando no hay split (1 solo
        // movimiento asignado): montoEfectivo devuelve f.importe tal cual.
        const formasDelGrupoConMonto = formasDelGrupo.map(f => ({
          ...f.toObject(), importe: montoEfectivo(f, movId),
        }));
        const erpLinks = buildErpLinksParaCobro(cr, cuentasKore, movDelGrupo.erpLinks, {
          formasPago: formasDelGrupoConMonto,
          pagadoTotalCxc,
        });
        const updated = await bankService.setErpIds(movId, erpLinks, user, { session });
        // setErpIds ya emite de inmediato cuando NO corre dentro de una sesión
        // real (fallback standalone: cada write ya es definitivo al guardarse)
        // — solo se diferencia el emit acá cuando SÍ hay sesión (replica set),
        // para no anunciar un cambio que el commit todavía podría revertir.
        if (session) emisionesDiferidas.push(updated);
      }

      cr.formasPago          = formasPagoConRef;
      cr.bankMovementId      = movsOrdenados[0]?._id ?? null; // D1: raíz deprecada = primer movimiento asignado (null si 0 movimientos, ej. solo Efectivo)
      cr.status              = 'identificada';
      cr.resueltoPorUserId   = user._id;
      cr.resueltoPorNombre   = user.nombre ?? null;
      cr.resueltoAt          = new Date();
      cr.cobroAplicado       = true;
      cr.cobroAplicadoAt     = new Date();
      cr.koreOperacionResult = koreResult;
      await cr.save({ session });
    });
  } catch (err) {
    // Marca de revisión manual (D4) — NUNCA reintentar: Kore ya aplicó el
    // cobro y buildErpLinksParaCobro ACUMULA sobre saldos existentes, así que
    // un reintento ciego lo duplicaría. updateOne SIN sesión a propósito: la
    // transacción que falló ya abortó (o nunca corrió, en standalone), este
    // write es independiente y debe llegar a disco sí o sí.
    const mensaje = `Kore aceptó el cobro (solicitudIdErp=${cr.solicitudIdErp}) pero la escritura en Mongo falló/abortó: ${err.message}`;
    await CollectionRequest.updateOne({ _id: cr._id }, {
      inconsistenciaPostKore: { at: new Date(), mensaje, movimientosPendientes: movIds },
    });
    logger.error(`[collection-requests] INCONSISTENCIA-POST-KORE id=${id} solicitudIdErp=${cr.solicitudIdErp}: ${err.message}`);
    throw new BadRequestError(
      `Kore ya aplicó el cobro pero no se pudo guardar en Numo (${err.message}). ` +
      'NO reintentar — la solicitud quedó marcada para revisión manual (inconsistenciaPostKore).',
    );
  }

  // 8. Emitir los avisos de Bancos que quedaron DIFERIDOS (solo hay diferidos
  // si hubo sesión real) — recién ahora, con el commit ya confirmado.
  for (const updated of emisionesDiferidas) {
    emitToBanco(updated.banco, 'bank:movement:updated', updated);
  }

  // 9. Avisar en tiempo real a quien tenga la bandeja abierta (cobranza/contabilidad/
  // admin) y a la tienda que la solicitó — sin esto, cualquier otra sesión con la
  // vista abierta se queda con el estado viejo hasta que alguien recargue a mano.
  emitToAll('collection-request:updated', _eventoActualizacion(cr, movsOrdenados));

  // 10. Acumulación de puntos de Lealtad (2026-10-27, ACTIVO desde 2026-11-06: Kore
  // ya confirmó que manda `cr.telefono`) — SIEMPRE después del commit de arriba: el
  // cobro de Bancos ya quedó confirmado e irreversible en Kore/Mongo, así que nada
  // de lo que pase acá puede (ni debe) afectarlo. Reusa procesarVentaKore() del
  // webhook de Lealtad tal cual, una vez por CxC (Modo 1 = 1 sola vuelta, Modo 2 =
  // varias, cada una su propia "venta"). Si cr.telefono no viene, este bloque ni se
  // ejecuta — cero costo.
  //
  // Contrato `abonos[]` (2026-11-06): esta vía no distingue abonos parciales — cada
  // CxC de esta solicitud es UN solo abono, identificado por su propio `serieFolio`
  // (no hay un id de movimiento de Kore más granular acá, a diferencia del webhook
  // de venta directo). `puntosAbonados` (2026-11-06, ajuste de diseño): Kore SÍ manda
  // el pre-cálculo de puntos, pero al CREAR la solicitud (`cxc.puntosAbonados`, ver
  // CollectionRequest.model.js), no en este momento — acá solo se pasa tal cual, sin
  // recalcular nada. Si una CxC nunca trajo ese pre-cálculo (`cxc.puntosAbonados`
  // null), se pasa `undefined` y `loyalty-kore-venta.service.js` calcula por su
  // cuenta con el % del catálogo de niveles (`LoyaltyKoreNivel.porcentaje`) como red
  // de seguridad — no es el camino esperado para esta vía, solo un fallback genérico
  // que ya existe para cualquier consumidor de `procesarVentaKore`. Si la solicitud
  // se RECHAZA en cambio de aprobarse, este bloque nunca corre (vive solo acá, no en
  // `rechazar()`) — cualquier pre-cálculo guardado en `cxcs[].puntosAbonados` queda
  // sin usar, nunca se abona.
  if (cr.telefono) {
    const esModo2 = cr.cxcs.length > 1;
    for (const cxc of cr.cxcs) {
      // Esta CxC no trae lo necesario para acumular — se omite en silencio, no
      // es un error (la mayoría de las CxC de hoy no van a traer subtotal).
      if (!cxc.serie || !cxc.folioExterno || !(cxc.subtotal > 0)) continue;
      const serieFolio = `${cxc.serie}-${cxc.folioExterno}`;
      const totalCxc = esModo2 ? cxc.montoAsignado : cr.monto;
      // Modo 2: 1 sola forma de pago global (ya validado en create()), prorateada
      // por CxC vía montoAsignado — nunca prorratea subtotal (viene real por CxC).
      const formasPagoCxc = esModo2
        ? [{ formaPagoId: cr.formasPago[0].formaPagoId, importe: cxc.montoAsignado }]
        : cr.formasPago.map(f => ({ formaPagoId: f.formaPagoId, importe: f.importe }));
      try {
        // eslint-disable-next-line no-await-in-loop -- en serie a propósito: todas
        // las CxC de esta solicitud son del mismo cliente (regla ya existente),
        // no hace falta paralelizar.
        const resultadoVenta = await procesarVentaKore({
          telefono: cr.telefono,
          serieFolio,
          conceptoId: cr.conceptoId, // ya validado non-null al inicio de identificar()
          metodoPago: cxc.tipoPago,
          abonos: [{
            idAbono: serieFolio,
            fecha: new Date().toISOString(),
            subtotal: cxc.subtotal,
            total: totalCxc,
            formasPago: formasPagoCxc,
            usuarioAplicaId: user._id,
            // Pre-cálculo de Kore (guardado en create(), nunca recalculado acá) —
            // `undefined` si esa CxC no lo trajo, dejando el fallback genérico.
            puntosAbonados: cxc.puntosAbonados ?? undefined,
          }],
        });
        // Un abono con error de negocio (tarjeta inactiva, saldo insuficiente, un
        // reenvío con datos distintos, etc.) ya NO lanza excepción con el contrato
        // de `abonos[]` (queda aislado por savepoint) — se refleja en `abonos[0]`
        // con `success:false` en vez de un throw. Mismo criterio de logging que el
        // catch de abajo: se deja constancia, nunca bloquea el cobro ya confirmado.
        const abonoResultado = resultadoVenta.abonos?.[0];
        if (abonoResultado && !abonoResultado.success) {
          logger.warn(`[collection-requests] identificar ${id}: acumulación de Lealtad no se aplicó para ${serieFolio} (no bloquea el cobro, ya confirmado en Kore/Mongo): ${abonoResultado.error}`);
        }
      } catch (err) {
        // 404 = el cliente no tiene tarjeta de Lealtad — es el camino ESPERADO
        // (la mayoría de clientes de Solicitudes de Cobro no participan), nunca
        // se loguea como advertencia. Mismo cliente en TODAS las CxC de esta
        // solicitud, así que si no tiene tarjeta no vale la pena seguir
        // intentando con las demás.
        if (err.statusCode === 404) break;
        // Cualquier otro error inesperado (el request completo abortó, ver
        // loyalty-kore-venta.service.js) se loguea para revisión — procesarVentaKore
        // ya registra sus propios procesos fallidos reales en LoyaltyKoreVentaFallida,
        // acá no se duplica eso, solo se deja constancia de que no se aplicó.
        logger.warn(`[collection-requests] identificar ${id}: acumulación de Lealtad no se aplicó para ${serieFolio} (no bloquea el cobro, ya confirmado en Kore/Mongo): ${err.message}`);
      }
    }
  }

  return { ..._toSafeJSON(cr), reconciliacion };
}

// Antes de tocar Mongo, se avisa a Kore el estatus de revisión contable
// (RECHAZADO) — con el token del usuario de cobranza/contabilidad que ejecuta
// la acción (no el del cajero: ver el mismo criterio en identificar()). No hay
// paso de "aplicar" para un rechazo — solo existe para aprobar un cobro. Todo
// o nada: si Kore rechaza este aviso, no se marca "rechazada" en Numo tampoco.
// El `motivo` que ya captura el usuario es el mismo texto que viaja como
// Comentario a Kore — no hace falta pedir un campo aparte.
//
// Lealtad (2026-11-06): el bloque de acumulación de puntos (bloque "10" de
// identificar(), ver arriba) vive SOLO ahí — rechazar() nunca lo invoca. Por
// diseño, una solicitud rechazada nunca abona nada: cualquier pre-cálculo de
// Kore guardado en `cxcs[].puntosAbonados` (ver CollectionRequest.model.js)
// queda en el documento sin usarse, nunca se procesa ni se descarta
// explícitamente — simplemente no hay ninguna ruta de código que lo lea fuera
// de identificar().
async function rechazar(id, motivo, user) {
  const cr = await CollectionRequest.findOne({ _id: id, status: { $ne: 'identificada' } });
  if (!cr) throw new NotFoundError('Solicitud no encontrada o ya identificada');

  try {
    const tokenRevisor = await koreCaja.obtenerTokenKore(user._id);
    await koreCaja.actualizarEstatusSolicitud(tokenRevisor, cr.solicitudIdErp, 'RECHAZADO', motivo || 'Solicitud rechazada en Numo');
  } catch (err) {
    const estatusReal = koreCaja.estatusActualDeErrorKore(err);
    if (estatusReal === 'RECHAZADO') {
      console.warn(`[collection-requests] rechazar ${id}: Kore ya tenía solicitudIdErp=${cr.solicitudIdErp} en RECHAZADO (reintento) — se continúa.`);
    } else if (estatusReal === 'APLICADO') {
      // Kore ya aplicó el cobro real de esta solicitud (en un intento previo,
      // probablemente de identificar()) — no se puede rechazar algo que ya se
      // cobró. rechazar() no recibe qué movimiento vincular (a diferencia de
      // identificar()), así que no puede reconciliar acá: solo puede avisar y
      // mandar al usuario al camino que sí reconcilia.
      throw new BadRequestError(
        'Esta solicitud ya fue aplicada en Kore (el cobro real ya se realizó) — no se puede rechazar. ' +
        'Usá "Identificar" para vincular el movimiento bancario correspondiente y reflejarlo en Numo.',
      );
    } else if (estatusReal === 'APROBADO') {
      // 2026-10-08 — Caso real: identificar() avisó APROBADO pero después falló al
      // aplicar el cobro (ej. forma de pago/anticipo que Kore tiene registrada y
      // Numo no, ver guard esMismatchAnticipo en identificar()) — la solicitud queda
      // atascada en APROBADO. Confirmado contra Kore real: ni este endpoint ni la
      // caja del propio cajero ofrecen ninguna forma de revertir un APROBADO. La
      // única vía que desatascó un caso real fue una corrección manual directa en
      // la base de datos de Kore, hecha por quien la administra — no hay ninguna
      // acción que Numo pueda tomar de este lado.
      throw new BadRequestError(
        'Esta solicitud quedó en estatus APROBADO en Kore (el aviso de revisión contable se confirmó, pero el ' +
        'cobro nunca llegó a aplicarse) y Kore no permite revertir ese estatus desde la API — ni "Identificar" ' +
        'ni "Rechazar" van a funcionar mientras siga así. Hay que escalar con quien administra la base de ' +
        'datos de Kore para que corrija el estatus manualmente antes de poder continuar.',
      );
    } else if (err instanceof koreCaja.KoreCajaError) {
      throw new BadRequestError(`No se pudo notificar el estatus a Kore: ${err.message}`);
    } else {
      throw err;
    }
  }

  // Guard atómico repetido a propósito: entre el findOne de arriba y este
  // update pudo haberse identificado la solicitud desde otra sesión — el
  // filtro { status: { $ne: 'identificada' } } evita pisar ese resultado.
  const actualizada = await CollectionRequest.findOneAndUpdate(
    { _id: id, status: { $ne: 'identificada' } },
    {
      status:            'rechazada',
      motivoRechazo:     motivo || null,
      resueltoPorUserId: user._id,
      resueltoPorNombre: user.nombre ?? null,
      resueltoAt:        new Date(),
    },
    { new: true },
  );
  if (!actualizada) throw new NotFoundError('Solicitud no encontrada o ya identificada');

  emitToAll('collection-request:updated', _eventoActualizacion(actualizada, null));

  return _toSafeJSON(actualizada);
}

// Kore cancela la CxC de su lado (ej. CAC) mientras la solicitud sigue
// 'pendiente' en Numo — Kore avisa este endpoint DESPUÉS de que su propio
// usuario confirmó la cancelación, sabiendo que ya existía una solicitud
// previa en Numo (ver memoria "Solicitudes de Cobro ERP-Kore" para el caso
// real que originó esto). No hay aviso de vuelta a Kore (a diferencia de
// identificar/rechazar) — es Kore quien inicia esta acción, no Numo.
// canceladoPorUserId/canceladoPorNombre viajan tal cual los manda Kore en el
// body — no son necesariamente un usuario que Numo pueda resolver por su
// cuenta, se guardan para mostrar "Cancelado por el usuario X" en la bandeja.
async function cancelarPorErp(solicitudIdErp, { canceladoPorUserId, canceladoPorNombre } = {}) {
  const cr = await CollectionRequest.findOne({ solicitudIdErp: String(solicitudIdErp).trim() });
  if (!cr) throw new NotFoundError('Solicitud');
  if (cr.status !== 'pendiente') {
    throw new BadRequestError(`La solicitud ya fue resuelta (status: ${cr.status}), no se puede cancelar.`);
  }

  // Guard atómico repetido a propósito (mismo criterio que rechazar()): entre
  // el findOne de arriba y este update, un revisor pudo haber identificado o
  // rechazado la solicitud desde la bandeja — el filtro evita pisar ese resultado.
  const actualizada = await CollectionRequest.findOneAndUpdate(
    { _id: cr._id, status: 'pendiente' },
    {
      status:              'cancelada',
      canceladoPorUserId:  canceladoPorUserId || null,
      canceladoPorNombre:  canceladoPorNombre || null,
      canceladoAt:         new Date(),
    },
    { new: true },
  );
  if (!actualizada) throw new BadRequestError('La solicitud ya fue resuelta, no se puede cancelar.');

  // Tiempo real: si alguien tiene la bandeja abierta, la fila debe desaparecer
  // de "Pendientes" (o pasar a "Canceladas" si esa es la pestaña activa) sin
  // que nadie tenga que recargar — mismo mecanismo que identificar()/rechazar().
  emitToAll('collection-request:updated', _eventoActualizacion(actualizada, null));

  return _toSafeJSON(actualizada);
}

// ── Reporte Excel de Solicitudes de Cobro (2026-07-29) ──────────────────────────
// Solo cubre solicitudes RESUELTAS (Autorizadas = identificada, Rechazadas =
// rechazada) — nunca pendiente, sin importar qué pestaña esté activa en el
// frontend (el botón vive en la barra de filtros compartida, no dentro de una
// sola pestaña). El status va HARDCODEADO al armar el filtro: nunca se lee
// filters.status aquí, para que no haya forma de que un query param lo cambie.
const XLSX_HEADER_FILL = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF6D28D9' } };
const XLSX_HEADER_FONT = { bold: true, color: { argb: 'FFFFFFFF' }, size: 10 };

// 2026-08-28 — Columnas "Minutos totales"/"Franja" (pedido explícito del usuario, tras
// el histograma "Distribución por franja de tiempo" del dashboard): el promedio/mediana
// no bastan para revisar CUÁLES solicitudes puntuales están demorando — este reporte
// ahora expone, por fila, en cuál franja cayó cada solicitud identificada, para poder
// filtrarlas/revisarlas una por una. Mismos cortes ([30,60,120] min) y mismo formato de
// etiqueta que `distLabel()` en bank-indicadores-panel.component.ts — replicado acá como
// función pura (no se importa del frontend, ni tiene sentido requerir Angular desde el
// backend). Solo aplica a solicitudes `identificada` con `resueltoAt` — una `rechazada`
// no tiene "tiempo de identificación", el concepto no existe para ese status.
const FRANJA_CORTES_MIN = [30, 60, 120];

function _franjaLabel(totalMin) {
  for (let i = 0; i < FRANJA_CORTES_MIN.length; i++) {
    const corte = FRANJA_CORTES_MIN[i];
    if (totalMin < corte) {
      const desde = i === 0 ? 0 : FRANJA_CORTES_MIN[i - 1];
      return `${desde}-${corte} min`;
    }
  }
  return `Más de ${FRANJA_CORTES_MIN[FRANJA_CORTES_MIN.length - 1]} min`;
}

function _xlsxFormatFecha(d) {
  if (!d) return '';
  const dt = d instanceof Date ? d : new Date(d);
  if (isNaN(dt.getTime())) return '';
  return dt.toLocaleDateString('es-MX', { day: '2-digit', month: '2-digit', year: 'numeric' });
}

function _xlsxStyleHeader(ws) {
  ws.getRow(1).eachCell(cell => {
    cell.fill = XLSX_HEADER_FILL;
    cell.font = XLSX_HEADER_FONT;
    cell.alignment = { vertical: 'middle', horizontal: 'center' };
  });
  ws.getRow(1).height = 20;
}

// Mismo criterio de resumen que folioLabel() en collection-request.component.ts:
// una sola CxC se muestra directo (serie-folio), varias se resumen a "N CxC" —
// el detalle completo de cada una solo aparece en la columna "CxC detalle" del
// reporte rico (RICH).
function _cxcResumen(cxcs) {
  if (!cxcs || cxcs.length === 0) return '';
  if (cxcs.length === 1) {
    const c = cxcs[0];
    return c.serie && c.folioExterno ? `${c.serie}-${c.folioExterno}` : (c.folioExterno || c.erpId);
  }
  return `${cxcs.length} CxC`;
}

// Detalle por CxC (solo reporte rico) — Modo 2 (varias CxC) es el caso que más
// aporta acá, ya que el resumen de arriba las colapsa a "N CxC"; se incluye
// también en Modo 1 por consistencia de columna entre filas.
function _cxcDetalle(cxcs) {
  if (!cxcs || cxcs.length === 0) return '';
  return cxcs.map(c => {
    const folio = c.serie && c.folioExterno ? `${c.serie}-${c.folioExterno}` : (c.folioExterno || c.erpId);
    const monto = c.montoAsignado ?? c.total ?? 0;
    return `${c.nombrePersona || '—'} (${folio}, ${c.tipoPago || '—'}, ${monto.toFixed(2)})`;
  }).join('; ');
}

function _formaPagoDetalle(formasPago) {
  return (formasPago || [])
    .map(f => `${f.bancoDescripcion || ''} ${f.referencia || ''}`.trim())
    .filter(Boolean)
    .join('; ');
}

// multi-bank-movement (D7): 1 movimiento -> valor tal cual (numérico para
// deposito/retiro, string para el resto — comportamiento SIN cambios); 2+ ->
// valores concatenados con "; " (Excel ignora numFmt en celdas de texto —
// aceptado, es la única forma de mantener 1 fila por solicitud con N
// movimientos). `movs` ya viene deduplicado por movimientosDe().
function _celdaMultiMovimiento(movs, valorDe) {
  if (!movs || movs.length === 0) return '';
  if (movs.length === 1) return valorDe(movs[0]) ?? '';
  return movs
    .map(m => valorDe(m))
    .filter(v => v != null && v !== '')
    .map(String)
    .join('; ');
}

function _columnasReporte(rico) {
  const base = [
    { header: 'Folio de solicitud',     key: 'folio',            width: 16 },
    { header: 'Fecha de solicitud',      key: 'fechaSolicitud',    width: 14 },
    { header: 'Estatus',                 key: 'estatus',           width: 12 },
    { header: 'Monto',                   key: 'monto',             width: 14 },
    { header: 'CxC',                     key: 'cxc',               width: 20 },
    { header: 'Forma de pago',           key: 'formaPago',         width: 20 },
    { header: 'Fecha de resolución',     key: 'fechaResolucion',   width: 16 },
    { header: 'Motivo de rechazo',       key: 'motivoRechazo',     width: 30 },
  ];
  if (!rico) return base;
  return [
    ...base,
    { header: 'Solicitó',                key: 'solicito',            width: 20 },
    { header: 'Banco',                   key: 'banco',               width: 14 },
    { header: 'Fecha del depósito',      key: 'fechaDeposito',       width: 16 },
    { header: 'Concepto',                key: 'concepto',            width: 26 },
    { header: 'Depósito',                key: 'deposito',            width: 14 },
    { header: 'Retiro',                  key: 'retiro',              width: 14 },
    { header: 'Autorización bancaria',   key: 'autorizacionBancaria', width: 20 },
    { header: 'Autorizó/Rechazó',        key: 'resolvio',            width: 20 },
    { header: 'Cobro aplicado',          key: 'cobroAplicado',       width: 14 },
    { header: 'Fecha cobro aplicado',    key: 'fechaCobroAplicado',  width: 16 },
    { header: 'CxC detalle',             key: 'cxcDetalle',          width: 40 },
    { header: 'Forma de pago detalle',   key: 'formaPagoDetalle',    width: 30 },
    // 2026-08-28: ver comentario en FRANJA_CORTES_MIN/_franjaLabel más arriba.
    { header: 'Minutos totales',         key: 'minutosTotales',      width: 16 },
    { header: 'Franja',                  key: 'franja',              width: 16 },
  ];
}

function _filaReporte(cr, rico) {
  const fila = {
    folio:           cr.solicitudIdErp || '',
    fechaSolicitud:  _xlsxFormatFecha(cr.createdAt),
    estatus:         cr.status === 'identificada' ? 'Autorizada' : 'Rechazada',
    monto:           cr.monto ?? 0,
    cxc:             _cxcResumen(cr.cxcs),
    formaPago:       (cr.formasPago || []).map(f => f.formaPagoDescripcion).join(', '),
    fechaResolucion: _xlsxFormatFecha(cr.resueltoAt),
    motivoRechazo:   cr.motivoRechazo || '',
  };
  if (!rico) return fila;
  // multi-bank-movement (D7): movimientosDe() ya trae los DISTINTOS movimientos
  // (post-backfill vía formasPago[].bankMovementId, o el campo raíz deprecado
  // como único fallback para documentos pre-backfill).
  const movs = movimientosDe(cr);
  // 2026-08-28: solo aplica a identificada+resueltoAt — ver comentario en
  // FRANJA_CORTES_MIN más arriba (una rechazada no tiene "tiempo de identificación").
  const aplicaFranja = cr.status === 'identificada' && cr.resueltoAt && cr.createdAt;
  const totalMin     = aplicaFranja ? Math.round(horasReloj(cr.createdAt, cr.resueltoAt) * 60) : null;
  return {
    ...fila,
    solicito:             cr.solicitanteNombre || '',
    banco:                _celdaMultiMovimiento(movs, m => m?.banco),
    fechaDeposito:        _celdaMultiMovimiento(movs, m => _xlsxFormatFecha(m?.fecha)),
    concepto:             _celdaMultiMovimiento(movs, m => m?.concepto),
    deposito:             _celdaMultiMovimiento(movs, m => m?.deposito),
    retiro:               _celdaMultiMovimiento(movs, m => m?.retiro),
    autorizacionBancaria: _celdaMultiMovimiento(movs, m => m?.numeroAutorizacion),
    resolvio:             cr.resueltoPorNombre || '',
    cobroAplicado:        cr.cobroAplicado ? 'Sí' : 'No',
    fechaCobroAplicado:   _xlsxFormatFecha(cr.cobroAplicadoAt),
    cxcDetalle:           _cxcDetalle(cr.cxcs),
    formaPagoDetalle:     _formaPagoDetalle(cr.formasPago),
    minutosTotales:       totalMin ?? '',
    franja:               totalMin !== null ? _franjaLabel(totalMin) : '',
  };
}

// Dos hojas fijas (Autorizadas/Rechazadas) sobre el mismo arreglo `data` (ya
// viene acotado a solo esos dos status desde buildReport/buildReportMine) — se
// reparte por status al llenar cada hoja, no con dos queries separadas.
async function _generarExcelSolicitudes(data, { rico }) {
  const wb = new ExcelJS.Workbook();
  wb.creator = 'Numo — Solicitudes de Cobro';
  wb.created = new Date();

  const columnas    = _columnasReporte(rico);
  const currencyKeys = rico ? ['monto', 'deposito', 'retiro'] : ['monto'];

  const wsAut = wb.addWorksheet('Autorizadas');
  wsAut.columns = columnas;
  _xlsxStyleHeader(wsAut);
  for (const cr of data.filter(d => d.status === 'identificada')) wsAut.addRow(_filaReporte(cr, rico));
  currencyKeys.forEach(k => { wsAut.getColumn(k).numFmt = '#,##0.00'; });
  if (wsAut.lastColumn) wsAut.autoFilter = { from: 'A1', to: wsAut.lastColumn.letter + '1' };

  const wsRec = wb.addWorksheet('Rechazadas');
  wsRec.columns = columnas;
  _xlsxStyleHeader(wsRec);
  for (const cr of data.filter(d => d.status === 'rechazada')) wsRec.addRow(_filaReporte(cr, rico));
  currencyKeys.forEach(k => { wsRec.getColumn(k).numFmt = '#,##0.00'; });
  if (wsRec.lastColumn) wsRec.autoFilter = { from: 'A1', to: wsRec.lastColumn.letter + '1' };

  return wb.xlsx.writeBuffer();
}

// Reporte completo (cobranza/contabilidad/admin, collections:write) — mismo
// filtro de búsqueda/fecha que list(), pero el status queda FIJO a resueltas
// (nunca se acepta filters.status: si se leyera, un query ?status=pendiente
// podría colar solicitudes pendientes al reporte). Columnas RICAS: incluye el
// movimiento bancario vinculado y quién resolvió — información que tienda no
// necesita ver de solicitudes ajenas.
async function buildReport(filters) {
  const { search, fechaInicio, fechaFin, desdeMin, hastaMin } = filters;
  const filter = {
    ..._buildBusquedaFilter({ search, fechaInicio, fechaFin }),
    status: { $in: ['identificada', 'rechazada'] },
  };
  let data = await CollectionRequest.find(filter)
    .sort({ createdAt: 1 })
    .select('-comprobante.data')
    .populate('bankMovementId', 'banco fecha concepto deposito retiro numeroAutorizacion referenciaNumerica')
    .populate('formasPago.bankMovementId', 'banco fecha concepto deposito retiro numeroAutorizacion referenciaNumerica')
    .lean();

  // 2026-08-28 — Filtro opcional por franja (pedido explícito del usuario, botón
  // "descargar esta franja" en el histograma del dashboard): se filtra en JS, no en
  // Mongo — mismo criterio que ya usa getIndicadoresSolicitudesCobro para calcular la
  // distribución, evita duplicar una agregación de Mongo para un volumen que hoy no la
  // necesita. Si NO viene `desdeMin`, `data` queda EXACTAMENTE igual que antes (reporte
  // general/concentrado, ambas hojas, sin recorte) — las columnas "Minutos totales"/
  // "Franja" ya vienen pobladas en toda fila `identificada`, así que ese caso general
  // sigue pudiéndose filtrar a mano con el autoFilter que el Excel ya trae.
  if (desdeMin !== undefined && desdeMin !== null && desdeMin !== '') {
    const desde = Number(desdeMin);
    const hasta = (hastaMin !== undefined && hastaMin !== null && hastaMin !== '') ? Number(hastaMin) : null;
    // Una rechazada no tiene "tiempo de identificación" — no aplica ninguna franja,
    // se excluye por completo del reporte puntual (no solo se deja en blanco).
    data = data.filter((cr) => {
      if (cr.status !== 'identificada' || !cr.resueltoAt || !cr.createdAt) return false;
      const totalMin = Math.round(horasReloj(cr.createdAt, cr.resueltoAt) * 60);
      return totalMin >= desde && (hasta === null || totalMin < hasta);
    });
  }

  return _generarExcelSolicitudes(data, { rico: true });
}

// Reporte acotado (rol tienda, collections:read) — mismas solicitudes propias
// que listMine(), solo resueltas. Columnas MÍNIMAS: sin movimiento bancario ni
// quién resolvió — tienda no necesita ese detalle interno, solo el resultado.
async function buildReportMine(userId, filters) {
  const { search, fechaInicio, fechaFin } = filters;
  const filter = {
    ..._buildBusquedaFilter({ search, fechaInicio, fechaFin }),
    status: { $in: ['identificada', 'rechazada'] },
    solicitanteUserId: userId,
  };
  const data = await CollectionRequest.find(filter)
    .sort({ createdAt: 1 })
    .select('-comprobante.data')
    .lean();
  return _generarExcelSolicitudes(data, { rico: false });
}

module.exports = {
  analyzeReceipt, create, list, listMine, getById, getByErpId, getComprobante, analyzeStoredComprobantes,
  identificar, rechazar, cancelarPorErp, stats, statsMine, buildReport, buildReportMine,
  // Re-expuestas para pruebas standalone (mismo patrón que erp.routes.js) — funciones
  // puras, sin I/O, seguras de probar aisladas.
  _buildBusquedaFilter, _filaReporte,
};
