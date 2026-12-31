'use strict';

/**
 * domains/ledger/loyalty-ledger.service.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — único punto de escritura de puntos (D4). Toda mutación
 * pasa por `_aplicarMovimiento`, que corre dentro de la transacción abierta
 * por el caller con la tarjeta ya bloqueada (`LOCK.UPDATE`), igual que
 * `poliza.repository.js#setEstado`. El CHECK `saldo_puntos >= 0` en Postgres
 * (PR1) es el respaldo de última línea si algún día algo escribe fuera de acá.
 *
 * Toda la aritmética de puntos vive en centavos enteros (D3, ver
 * `shared/puntos.util.js`) — el modelo guarda/lee DECIMAL como string.
 */

const { Transaction, Op } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');
const {
  LoyaltyCard, LoyaltyPointsLedger, LoyaltyTierHistory, LoyaltyAdjustmentReason, CentroCosto,
} = require('../../../shared/models/postgres');
const { BadRequestError, ConflictError, UnprocessableError, NotFoundError } = require('../../../shared/errors/AppError');
const { toCents, fromCents, calcularPuntos } = require('../../shared/puntos.util');
// Sin require circular: loyalty-config.service.js no importa nada de este
// archivo (verificado), así que un require normal al tope basta — no hace
// falta el patrón de require perezoso que usa p.ej. shared/middleware/auth.js.
const configService = require('../config/loyalty-config.service');
// Reutilizado (vía require, nunca copiando lógica — mismo criterio que
// cfdi-poliza-generator.service.js/cobranza-poliza-generator.service.js) para
// resolver la serie de un Serie-Folio de Kore (p.ej. "A0" en "A0-260605320")
// a un centro de costo, sin que el cajero tenga que elegir sucursal a mano.
const centrosCostoService = require('../../../banks/domains/centros-costo/centros-costo.service');
// Reutilizado (vía require) para consultar la CxC real en Kore a partir del
// Serie-Folio de la venta (ACUMULACION, 2026-10-21) — misma función ya usada
// por Bancos/Pólizas para /cuentas-pendientes, con su propio reintento/backoff
// contra 429/timeout ya resuelto ahí (ver erp-sync.service.js).
const erpSyncService = require('../../../banks/domains/erp/erp-sync.service');
// Reutilizado (vía require) para dejar rastro de auditoría de cada reimpresión del comprobante de
// Pago de comisiones (2026-12-04, pedido explícito del usuario) — sin require circular: ese
// servicio solo importa el modelo, nunca nada de este archivo (verificado).
const cardAuditService = require('../cards/loyalty-card-audit.service');

// Formato Kore: "SERIE-FOLIO" (p.ej. "A0-260605320"). La serie es alfanumérica
// corta (clave de sucursal/almacén); el folio es el consecutivo de venta.
const SERIE_FOLIO_RE = /^([A-Za-z0-9]{1,10})-(\d{1,20})$/;

async function _resolverCentroCostoIdPorSerie(serie) {
  const ccBySerieMap = await centrosCostoService.resolveBySerieMap();
  const entry = Object.entries(ccBySerieMap).find(([s]) => s.toUpperCase() === serie);
  if (!entry) {
    throw new BadRequestError(
      `No se encontró ninguna sucursal con la serie "${serie}". Verifica la serie o configúrala en Centros de Costo.`,
    );
  }
  return entry[1].id;
}

/**
 * ACUMULACION (2026-10-21, pedido explícito del usuario): el select manual de
 * sucursal se reemplaza por el Serie-Folio real de la venta en Kore. La serie
 * se resuelve contra `CentroCosto.serieFacturacion` — el mismo mapa que ya usa
 * el generador de pólizas para asignar centro de costo desde un CFDI
 * (`resolveBySerieMap`) — y el Serie-Folio completo (normalizado) se guarda
 * como `referenciaExterna`, que ya tiene un índice único parcial
 * `(origen, referencia_externa)` en el modelo: dos acumulaciones con el MISMO
 * folio chocan ahí (ver `registrarAcumulacion`), lo cual es el comportamiento
 * correcto — un folio de Kore solo debe generar puntos una vez.
 */
async function _resolverCentroCostoPorSerieFolio(serieFolioRaw) {
  const serieFolio = String(serieFolioRaw ?? '').trim();
  const match = SERIE_FOLIO_RE.exec(serieFolio);
  if (!match) {
    throw new BadRequestError('El Serie-Folio debe tener el formato SERIE-FOLIO (ej. A0-260605320).');
  }
  const [, serieRaw, folio] = match;
  const serie = serieRaw.toUpperCase();
  const centroCostoId = await _resolverCentroCostoIdPorSerie(serie);
  return { serie, folio, centroCostoId, referenciaExterna: `${serie}-${folio}` };
}

// Kore folios encode YYMMxxxxx (ej. "260600250" → año=2026, mes=06) — mismo
// encoding que erp.routes.js#_rangoDesdeFollo/_rangoSpilloverSiguienteMes,
// DUPLICADO a propósito acá: esas funciones son privadas de ese router (no
// exportadas) y Lealtad necesita el mismo rango para consultarle a Kore la
// CxC de UN Serie-Folio sin pedirle una fecha al cajero. Si Kore cambia el
// encoding del folio, actualizar AMBAS copias. Kore exige un rango máximo de
// un mes (responde 400 si se excede), por eso el rango nunca es más amplio
// que el mes calendario exacto del folio.
function _rangoDesdeFollo(folioExterno) {
  const str = String(folioExterno).trim();
  if (str.length < 4) return null;
  const yy = parseInt(str.slice(0, 2), 10);
  const mm = parseInt(str.slice(2, 4), 10);
  if (isNaN(yy) || isNaN(mm) || mm < 1 || mm > 12) return null;
  const year    = 2000 + yy;
  const mmStr   = String(mm).padStart(2, '0');
  const lastDay = new Date(Date.UTC(year, mm, 0)).getUTCDate();
  const lastStr = String(lastDay).padStart(2, '0');
  return {
    fechaDesde: `${year}-${mmStr}-01T00:00:00Z`,
    fechaHasta: `${year}-${mmStr}-${lastStr}T23:59:59Z`,
  };
}

// Ventana de "rescate" de fin de mes (mismo motivo que la copia en
// erp.routes.js: el reloj del ERP puede adelantar una venta de último día de
// mes al día 1 del mes siguiente) — solo se usa como segundo intento si la
// consulta normal no encuentra nada.
function _rangoSpilloverSiguienteMes(folioExterno) {
  const str = String(folioExterno).trim();
  if (str.length < 4) return null;
  const yy = parseInt(str.slice(0, 2), 10);
  const mm = parseInt(str.slice(2, 4), 10);
  if (isNaN(yy) || isNaN(mm) || mm < 1 || mm > 12) return null;
  const year = 2000 + yy;
  const desde = new Date(Date.UTC(year, mm, 1, 0, 0, 0));
  const hasta = new Date(Date.UTC(year, mm, 1, 23, 59, 59));
  return { fechaDesde: desde.toISOString(), fechaHasta: hasta.toISOString() };
}

/**
 * Consulta la CxC real en Kore para UN Serie-Folio (ACUMULACION, 2026-10-21):
 * evita que el cajero capture un monto de venta con libertad total — el monto
 * siempre sale de la venta real. El cálculo de puntos usa `subtotal` (antes de
 * impuesto, pedido explícito del usuario); `total` se guarda solo para
 * auditoría (nunca se muestra en la UI, ver `registrarAcumulacion`).
 */
async function _obtenerCuentaKorePorSerieFolio(serie, folio) {
  const rango = _rangoDesdeFollo(folio);
  if (!rango) {
    throw new BadRequestError('No se pudo determinar el periodo del folio. Verifica el Serie-Folio.');
  }

  let raw;
  try {
    ({ raw } = await erpSyncService.sincronizarCuentasPendientes({
      serieExterna: serie, folioExterno: folio, fechaDesde: rango.fechaDesde, fechaHasta: rango.fechaHasta,
    }));
    if (!raw.length) {
      const spillover = _rangoSpilloverSiguienteMes(folio);
      if (spillover) {
        ({ raw } = await erpSyncService.sincronizarCuentasPendientes({
          serieExterna: serie, folioExterno: folio, fechaDesde: spillover.fechaDesde, fechaHasta: spillover.fechaHasta,
        }));
      }
    }
  } catch (err) {
    const { logger } = require('../../../shared/utils/logger');
    logger.error(`[loyalty-ledger] Fallo al consultar /cuentas-pendientes en Kore para ${serie}-${folio}: ${err.message}`);
    throw new UnprocessableError('No se pudo consultar la venta en Kore. Intenta de nuevo.');
  }

  const cuenta = (raw || []).find(
    (c) => String(c.folioExterno) === String(folio) && String(c.serieExterna) === serie,
  );
  if (!cuenta) {
    throw new BadRequestError(
      `No se encontró la venta con Serie-Folio "${serie}-${folio}" en Kore. Verifica el folio e intenta de nuevo.`,
    );
  }
  if (!(Number(cuenta.subtotal) > 0)) {
    throw new UnprocessableError('La venta encontrada en Kore no tiene un subtotal válido.');
  }
  return cuenta;
}

function _userLabel(user) {
  return {
    usuarioId:     user?.dbId != null ? String(user.dbId) : (user?._id != null ? String(user._id) : null),
    usuarioNombre: user?.nombre ?? null,
  };
}

/**
 * Único escritor del ledger (D4). Recibe la tarjeta YA bloqueada
 * (`findByPk(..., {lock: LOCK.UPDATE})`) dentro de la transacción `t` del
 * caller. Inserta la fila y actualiza el saldo denormalizado en la misma
 * transacción — nunca hay un momento en que uno exista sin el otro.
 */
async function _aplicarMovimiento(t, card, mov) {
  if (!card.activa) {
    throw new UnprocessableError('La tarjeta está inactiva.');
  }

  const saldoActualCents = toCents(card.saldoPuntos);
  const puntosCents = toCents(mov.puntos);
  const saldoResultanteCents = saldoActualCents + puntosCents;

  const entry = await LoyaltyPointsLedger.create({
    cardId:             card.id,
    tipo:               mov.tipo,
    puntos:             fromCents(puntosCents),
    saldoResultante:    fromCents(saldoResultanteCents),
    montoVenta:          mov.montoVenta ?? null,
    // Monto exacto multiplicado por porcentajeAplicado (2026-10-27) — casi siempre igual a
    // montoVenta, salvo el webhook con formas de pago mixtas (ver loyalty-kore-venta.service.js).
    montoBaseCalculo:    mov.montoBaseCalculo ?? null,
    // Total de la venta en Kore (CON impuesto) — solo auditoría, nunca se
    // expone en la UI (2026-10-21, pedido explícito del usuario). El cálculo
    // de puntos usa SIEMPRE `montoVenta` (subtotal), nunca este campo.
    montoVentaTotal:     mov.montoVentaTotal ?? null,
    montoAsociado:       mov.montoAsociado ?? null,
    // Firmantes del comprobante de Pago de comisiones (2026-12-03) — solo se usan en
    // COMISION_EFECTIVO, null en el resto (ver LoyaltyPointsLedger.js).
    agente:              mov.agente ?? null,
    recibe:              mov.recibe ?? null,
    elabora:             mov.elabora ?? null,
    autoriza:            mov.autoriza ?? null,
    folioComprobante:    mov.folioComprobante ?? null,
    porcentajeAplicado:  mov.porcentajeAplicado ?? null,
    nivelAplicado:       mov.nivelAplicado ?? null,
    promocionNombre:     mov.promocionNombre ?? null,
    promocionPorcentaje: mov.promocionPorcentaje ?? null,
    centroCostoId:      mov.centroCostoId ?? null,
    reasonId:           mov.reasonId ?? null,
    justificacion:      mov.justificacion ?? null,
    origen:             mov.origen ?? 'manual',
    referenciaExterna:  mov.referenciaExterna ?? null,
    usuarioId:          mov.usuarioId ?? null,
    usuarioNombre:      mov.usuarioNombre ?? null,
    centroCobrado:      mov.centroCobrado ?? null,
  }, { transaction: t });

  await card.update({ saldoPuntos: fromCents(saldoResultanteCents) }, { transaction: t });

  return entry;
}

async function _obtenerCentroCosto(centroCostoId) {
  const centroCosto = await CentroCosto.findByPk(centroCostoId);
  if (!centroCosto || !centroCosto.isActive) {
    throw new UnprocessableError('El centro de costo no existe o está inactivo.');
  }
  return centroCosto;
}

/**
 * ACUMULACION: `puntos = montoVenta × %nivel`, tomado como snapshot (D5) — el
 * % se congela en la fila y una config futura nunca lo recalcula. Falla
 * cerrado (D11) si el % del nivel no está configurado: nunca acumula al 0%.
 *
 * `montoVenta` (2026-10-21, pedido explícito del usuario) YA NO viene del
 * body — se resuelve consultando la CxC real en Kore a partir del
 * Serie-Folio, usando su `subtotal` (antes de impuesto). Esto evita que el
 * cajero capture un importe con libertad total; `total` se guarda aparte
 * solo para auditoría.
 */
async function registrarAcumulacion({ cardId, serieFolio }, user) {
  const { serie, folio, centroCostoId, referenciaExterna } = await _resolverCentroCostoPorSerieFolio(serieFolio);

  const centroCosto = await _obtenerCentroCosto(centroCostoId);
  if (!centroCosto.participaLealtad) {
    throw new UnprocessableError('Esta sucursal no participa en el programa de lealtad.');
  }

  // Blindaje (2026-10-27, pedido explícito del usuario): el índice único es por
  // (origen, referencia_externa) — 'manual' y 'kore' NO chocan entre sí a propósito
  // (ver comentario del modelo), así que sin este chequeo el mismo Serie-Folio que
  // el webhook de Kore YA acreditó podría volver a capturarse a mano sin que la base
  // lo bloquee, duplicando el punto. Se revisa ANTES de consultar a Kore (falla
  // rápido, sin gastar la llamada externa) con un LIKE sobre el prefijo porque el
  // webhook siempre sufija la referencia (`:ACUMULACION`/`:CANJE`/`:PROMOCION`, ver
  // loyalty-kore-venta.service.js#_refAcumulacion/_refCanje/_refPromocion) — alcanza
  // con que el webhook haya tocado esta venta en CUALQUIER movimiento para
  // considerarla ya procesada por el sistema automático.
  const yaProcesadaPorKore = await LoyaltyPointsLedger.findOne({
    where: { origen: 'kore', referenciaExterna: { [Op.like]: `${referenciaExterna}%` } },
  });
  if (yaProcesadaPorKore) {
    throw new ConflictError(
      `Esta venta ya fue utilizada: el folio "${referenciaExterna}" ya fue acreditado automáticamente por Kore. No se puede registrar de nuevo de forma manual.`,
    );
  }

  const cuentaKore = await _obtenerCuentaKorePorSerieFolio(serie, folio);
  const montoVenta = cuentaKore.subtotal;
  const montoVentaTotal = cuentaKore.total ?? null;

  try {
    return await sequelize.transaction(async (t) => {
      const card = await LoyaltyCard.findByPk(cardId, { transaction: t, lock: Transaction.LOCK.UPDATE });
      if (!card) throw new NotFoundError('Tarjeta');
      if (!card.activa) throw new UnprocessableError('La tarjeta está inactiva.');

      // % de nivel (2026-11-06, pedido explícito del usuario): fuente única `LoyaltyKoreNivel.porcentaje`
      // (autoritativo de Kore) en vez de `GlobalConfig.lealtad.PORCENTAJE_<NIVEL>` — ver
      // configService#obtenerPorcentajeNivel, reusada también por loyalty-kore-venta.service.js.
      const pct = await configService.obtenerPorcentajeNivel(card.nivel);
      if (pct == null) {
        throw new UnprocessableError(
          `El nivel "${card.nivel}" no tiene un % de acumulación configurado en el catálogo de niveles de Kore.`,
        );
      }

      // Promoción vigente (2026-10-20, ajustado 2026-10-27, pedido explícito del usuario): el bono
      // de la promoción YA NO se suma al % del nivel en un solo cálculo — cada uno genera su propio
      // movimiento en el ledger, para que el detalle de movimientos muestre el registro del nivel y
      // el de la promoción por separado (antes era una sola fila con el % combinado, que no dejaba
      // ver cuánto vino de cada fuente sin derivarlo y reconciliar redondeos de centavos después).
      const promoVigente = await configService.obtenerPromocionVigente();
      const montoCents = toCents(montoVenta);
      const puntosNivelCents = calcularPuntos(montoCents, pct);
      const puntosPromoCents = promoVigente ? calcularPuntos(montoCents, Number(promoVigente.porcentajeBono)) : 0;
      if (puntosNivelCents === 0 && puntosPromoCents === 0) {
        throw new BadRequestError('El monto de venta no genera puntos con el % configurado.');
      }

      const { usuarioId, usuarioNombre } = _userLabel(user);

      let entry = null;
      if (puntosNivelCents !== 0) {
        entry = await _aplicarMovimiento(t, card, {
          tipo:               'ACUMULACION',
          puntos:             fromCents(puntosNivelCents),
          montoVenta,
          // Manual: nunca hay prorrateo, el monto base del cálculo siempre es montoVenta tal cual
          // (a diferencia del webhook con formas de pago mixtas — ver loyalty-kore-venta.service.js).
          montoBaseCalculo:   montoVenta,
          montoVentaTotal,
          porcentajeAplicado: pct,
          nivelAplicado:      card.nivel,
          centroCostoId,
          referenciaExterna,
          origen: 'manual',
          usuarioId,
          usuarioNombre,
        });
      }

      // Fila separada de la promoción (sufijo `:PROMOCION` en referenciaExterna, mismo patrón ya
      // usado por el webhook para que ACUMULACION/CANJE convivan bajo el mismo índice único — ver
      // loyalty-kore-venta.service.js#_refAcumulacion/_refCanje).
      let entryPromocion = null;
      if (puntosPromoCents !== 0) {
        entryPromocion = await _aplicarMovimiento(t, card, {
          tipo:                'ACUMULACION',
          puntos:              fromCents(puntosPromoCents),
          montoVenta,
          montoBaseCalculo:    montoVenta,
          montoVentaTotal,
          porcentajeAplicado:  Number(promoVigente.porcentajeBono),
          promocionNombre:     promoVigente.nombre,
          promocionPorcentaje: promoVigente.porcentajeBono,
          centroCostoId,
          referenciaExterna: `${referenciaExterna}:PROMOCION`,
          origen: 'manual',
          usuarioId,
          usuarioNombre,
        });
      }

      const saldoPuntos = (entryPromocion ?? entry).saldoResultante;
      return { movimiento: entry, movimientoPromocion: entryPromocion, saldoPuntos };
    });
  } catch (err) {
    // Índice único parcial (origen, referencia_externa) — el mismo folio ya
    // generó puntos antes. No se reintenta ni se recalcula (misma filosofía
    // que inconsistenciaPostKore en collection-requests): si el monto estaba
    // mal, se corrige con un AJUSTE, nunca reenviando el mismo folio.
    if (err?.name === 'SequelizeUniqueConstraintError') {
      throw new ConflictError(
        `Ya se registró una acumulación con el folio "${referenciaExterna}". Si el monto estaba mal, corrígelo con un ajuste.`,
      );
    }
    throw err;
  }
}

/**
 * CANJE: debita a 1 punto = $1.00 MXN. El tope contra el saldo se valida
 * DESPUÉS de bloquear la fila (evita TOCTOU entre dos canjes concurrentes).
 *
 * BLINDAJE 2026-10-27 (pedido explícito del usuario, mismo criterio que ya
 * tiene ACUMULACION): `serie` suelta se reemplaza por `serieFolio` — el canje
 * ya NO acepta una sucursal a secas, exige el Serie-Folio de una venta REAL
 * en Kore (se consulta su CxC igual que en ACUMULACION) y tope los puntos a
 * canjear al `total` de esa venta — nunca se inventa un folio ni se canjea
 * más de lo que la venta vale.
 */
async function registrarCanje({ cardId, serieFolio, puntos }, user) {
  if (!(Number(puntos) > 0)) {
    throw new BadRequestError('puntos debe ser mayor a 0.');
  }

  const { serie, folio, centroCostoId, referenciaExterna } = await _resolverCentroCostoPorSerieFolio(serieFolio);

  const centroCosto = await _obtenerCentroCosto(centroCostoId);
  if (!centroCosto.permiteCanjeLealtad) {
    throw new UnprocessableError('Esta sucursal no permite canjes de lealtad.');
  }

  // Blindaje cruzado (mismo patrón que ACUMULACION): si el webhook de Kore ya
  // aplicó un canje para esta venta, no se vuelve a capturar a mano.
  const yaProcesadaPorKore = await LoyaltyPointsLedger.findOne({
    where: { origen: 'kore', referenciaExterna: `${referenciaExterna}:CANJE` },
  });
  if (yaProcesadaPorKore) {
    throw new ConflictError(
      'Esta venta ya tiene un canje de puntos aplicado por Kore. No se puede registrar de nuevo de forma manual.',
    );
  }

  // Confirma que el folio es una venta real en Kore — nunca se inventa un folio de la nada
  // (mismo _obtenerCuentaKorePorSerieFolio que usa ACUMULACION).
  const cuentaKore = await _obtenerCuentaKorePorSerieFolio(serie, folio);
  const puntosCents = toCents(puntos);
  if (puntosCents > toCents(cuentaKore.total)) {
    throw new BadRequestError(
      `Los puntos a canjear no pueden superar el total de la venta ($${cuentaKore.total}).`,
    );
  }

  try {
    return await sequelize.transaction(async (t) => {
      const card = await LoyaltyCard.findByPk(cardId, { transaction: t, lock: Transaction.LOCK.UPDATE });
      if (!card) throw new NotFoundError('Tarjeta');
      if (!card.activa) throw new UnprocessableError('La tarjeta está inactiva.');

      const saldoCents = toCents(card.saldoPuntos);
      if (puntosCents > saldoCents) {
        throw new ConflictError('El canje excede el saldo de puntos disponible.');
      }

      const { usuarioId, usuarioNombre } = _userLabel(user);
      const entry = await _aplicarMovimiento(t, card, {
        tipo:   'CANJE',
        puntos: fromCents(-puntosCents),
        centroCostoId,
        referenciaExterna: `${referenciaExterna}:CANJE`,
        origen: 'manual',
        usuarioId,
        usuarioNombre,
      });

      return { movimiento: entry, saldoPuntos: entry.saldoResultante };
    });
  } catch (err) {
    // Índice único parcial (origen, referencia_externa) — el mismo folio ya tuvo un canje antes.
    if (err?.name === 'SequelizeUniqueConstraintError') {
      throw new ConflictError(
        `Ya se registró un canje con el folio "${referenciaExterna}". Si el monto estaba mal, corrígelo con un ajuste.`,
      );
    }
    throw err;
  }
}

/**
 * AJUSTE: requiere un motivo activo y una justificación no trivial.
 *
 * REDISEÑO 2026-10-23 (reemplaza `signoPermitido`/el camino de % sobre
 * `montoBase` — ninguno de los dos tenía datos reales configurados):
 *   - `reason.puntosFijos` seteado: aplica EXACTAMENTE ese valor (puede ser
 *     negativo), ignorando cualquier `puntos` que venga en el body.
 *   - `reason.puntosFijos` null: camino manual de siempre, `puntos` viene
 *     directo del body, cualquier signo — ya no hay validación de signo
 *     contra el motivo (no existe más `signoPermitido`).
 */
async function registrarAjuste({ cardId, puntos, reasonId, justificacion }, user) {
  const justificacionTrim = String(justificacion ?? '').trim();
  if (justificacionTrim.length < 5) {
    throw new BadRequestError('justificacion es requerida (mínimo 5 caracteres).');
  }

  const reason = await LoyaltyAdjustmentReason.findByPk(reasonId);
  if (!reason || !reason.activo) {
    throw new BadRequestError('El motivo de ajuste no existe o está inactivo.');
  }

  let puntosCents;
  if (reason.puntosFijos != null) {
    puntosCents = toCents(reason.puntosFijos);
  } else {
    // Camino manual, igual que siempre: `puntos` viene directo del body.
    const puntosNum = Number(puntos);
    if (!Number.isFinite(puntosNum) || puntosNum === 0) {
      throw new BadRequestError('puntos debe ser un número distinto de 0.');
    }
    puntosCents = toCents(puntosNum);
  }

  return sequelize.transaction(async (t) => {
    const card = await LoyaltyCard.findByPk(cardId, { transaction: t, lock: Transaction.LOCK.UPDATE });
    if (!card) throw new NotFoundError('Tarjeta');
    if (!card.activa) throw new UnprocessableError('La tarjeta está inactiva.');

    const saldoCents = toCents(card.saldoPuntos);
    if (saldoCents + puntosCents < 0) {
      throw new ConflictError('El ajuste dejaría el saldo de puntos en negativo.');
    }

    const { usuarioId, usuarioNombre } = _userLabel(user);
    const entry = await _aplicarMovimiento(t, card, {
      tipo:   'AJUSTE',
      puntos: fromCents(puntosCents),
      reasonId,
      justificacion: justificacionTrim,
      origen: 'manual',
      usuarioId,
      usuarioNombre,
    });

    return { movimiento: entry, saldoPuntos: entry.saldoResultante };
  });
}

// ── PAGO DE COMISIONES (2026-12-03, pedido explícito del usuario) ───────────
// Pantalla nueva (modal, lista de tarjetas): el cajero ya conoce la tarjeta Y el Serie-Folio por
// separado (no hay cruce automático CxC↔tarjeta — decisión de diseño explícita, ver revisión: el
// único precedente, ACUMULACION, tampoco deriva el cliente desde la CxC). Dos cálculos sobre el
// SUBTOTAL de la venta real en Kore (misma fuente/criterio "antes de impuesto" que ACUMULACION):
//   - 2% → BONIFICACIÓN de puntos: fila AJUSTE normal (reason 'comision_puntos', categoria
//     bonificacion, ver seed-lealtad.js), SÍ toca el saldo.
//   - 8% → COMISIÓN EN EFECTIVO: fila `COMISION_EFECTIVO` nueva, `puntos=0` (NO toca el saldo —
//     es dinero que ya salió de caja, no puntos: por eso NO es un CANJE, que restaría puntos que
//     el cliente nunca tuvo por este concepto). El monto vive en `montoAsociado` (columna propia,
//     nunca solo en `justificacion` texto libre, para que un reporte pueda sumarlo sin parsear
//     texto) y `justificacion` es OBLIGATORIA (única diferencia de validación respecto al leg de
//     puntos: ese es un ajuste normal, el efectivo es el que necesita el rastro de auditoría).
// Ambas filas comparten el mismo folio pero `referenciaExterna` distinta (sufijos
// `:COMISION_PUNTOS`/`:COMISION_EFECTIVO`, mismo patrón que `:PROMOCION` en ACUMULACION), cada una
// protegida por el mismo índice único parcial (origen, referencia_externa) — el mismo folio no
// puede pagar la comisión dos veces. Ambos inserts van en UNA sola transacción (atomicidad): si
// cualquiera falla, no queda nada aplicado a medias.
const REASON_CLAVE_COMISION_PUNTOS  = 'comision_puntos';
// Tolerancia de punto flotante para "saldo en $0" -- mismo criterio ya usado en
// erp-sync.service.js (`Math.abs(saldoActual) >= 0.005`) para la misma decisión de negocio.
const TOLERANCIA_SALDO_CERO = 0.005;

function _parseSerieFolio(serieFolioRaw) {
  const serieFolio = String(serieFolioRaw ?? '').trim();
  const match = SERIE_FOLIO_RE.exec(serieFolio);
  if (!match) {
    throw new BadRequestError('El Serie-Folio debe tener el formato SERIE-FOLIO (ej. A0-260605320).');
  }
  const [, serieRaw, folio] = match;
  return { serie: serieRaw.toUpperCase(), folio, referenciaExterna: `${serieRaw.toUpperCase()}-${folio}` };
}

/**
 * Pago de comisiones (2026-12-24, pedido explícito del usuario): la CxC de la venta debe estar
 * completamente cobrada en Kore antes de poder pagar la comisión -- si queda saldo pendiente, no
 * se continúa. Validado SOLO en los 2 call-sites de Pago de comisiones (preview/registrar), nunca
 * dentro de `_obtenerCuentaKorePorSerieFolio`: ACUMULACION/CANJE (los otros 2 callers de esa
 * función) no deben exigir saldo cero.
 */
function _validarCxcCompletamenteCobrada(cuentaKore) {
  const saldoActual = Number(cuentaKore.saldoActual) || 0;
  if (Math.abs(saldoActual) >= TOLERANCIA_SALDO_CERO) {
    throw new UnprocessableError(
      `La venta todavía tiene saldo pendiente de $${saldoActual.toFixed(2)} en Kore. No se puede pagar la comisión hasta que esté completamente cobrada.`,
    );
  }
}

function _esReversionKore(referenciaExterna) {
  return !!referenciaExterna?.includes(':REVERSION:');
}

/**
 * Retiro de los puntos que Kore ya haya acreditado sobre esta venta (2026-12-24, pedido explícito
 * del usuario: "si la CxC acumuló puntos al cliente deberán retirarse... al momento de liquidar").
 * MISMO cálculo de "retiro total" que ya usa
 * loyalty-kore-venta-retiro.service.js#procesarVentaRetiroKore (rama tipoRetiro:'total') --
 * DUPLICADO a propósito, NO reusado vía require: ese archivo ya importa `_aplicarMovimiento` DE
 * ESTE archivo, un require en sentido contrario sería circular. Mismo criterio de duplicación
 * intencional ya aplicado en este archivo (ver SERIE_FOLIO_RE arriba) para evitar acoplamiento
 * entre dominios por una pieza chica de lógica.
 *
 * Misma convención de referencia (`:REVERSION:<id>`, ver `_refReversion` del otro archivo) para
 * que un futuro webhook de retiro de Kore sobre el MISMO folio calcule bien el remanente (vea esta
 * fila como una reversión previa, no como un nuevo acreditado) -- el id sintético 'COMISION'
 * identifica que el retiro se disparó desde este flujo, no desde un aviso real de Kore.
 *
 * Devuelve `null` si Kore nunca acreditó nada sobre este folio (nada que retirar).
 */
async function _calcularRemanentePuntosVenta(referenciaExterna, { transaction } = {}) {
  const filas = await LoyaltyPointsLedger.findAll({
    where: { origen: 'kore', referenciaExterna: { [Op.like]: `${referenciaExterna}:%` } },
    transaction,
  });
  const originales = filas.filter((f) => !_esReversionKore(f.referenciaExterna));
  if (!originales.length) return null;

  const reversionesPrevias = filas.filter((f) => _esReversionKore(f.referenciaExterna));
  const netoOriginalCents = originales.reduce((acc, f) => acc + toCents(f.puntos), 0);
  const yaRevertidoCents = reversionesPrevias.reduce((acc, f) => acc + toCents(f.puntos), 0);

  return { cardId: originales[0].cardId, remanenteCents: netoOriginalCents + yaRevertidoCents };
}

/**
 * Opción de bonificación elegida por el cajero al pagar la comisión (2026-12-24, pedido explícito
 * del usuario): solo 2 combinaciones posibles, configurables en Configuración de Tuberos
 * (`loyalty-config.service.js#obtenerComisionBonificacionConfig`) -- nunca un valor intermedio.
 */
async function _resolverBonificacionComision(opcionBonificacion) {
  if (opcionBonificacion !== 'A' && opcionBonificacion !== 'B') {
    throw new BadRequestError('opcionBonificacion debe ser "A" o "B".');
  }
  const config = await configService.obtenerComisionBonificacionConfig();
  return opcionBonificacion === 'A'
    ? { porcentajePuntos: config.opcionAPuntos, porcentajeEfectivo: config.opcionAEfectivo }
    : { porcentajePuntos: config.opcionBPuntos, porcentajeEfectivo: config.opcionBEfectivo };
}

/**
 * Blindaje de idempotencia (mismo criterio que ACUMULACION/CANJE): si ya se pagó una comisión
 * manual sobre este folio antes, no se vuelve a capturar. Se revisa ANTES de consultar a Kore
 * (falla rápido).
 *
 * AJUSTE 2026-12-24 (pedido explícito del usuario): antes esta función TAMBIÉN bloqueaba por
 * completo si Kore ya había acreditado puntos automáticamente sobre el folio -- ahora ese caso ya
 * no se bloquea: esos puntos se retiran al confirmar el pago (ver _calcularRemanentePuntosVenta,
 * usado dentro de registrarPagoComisiones).
 */
async function _validarFolioLibreDeComision(referenciaExterna) {
  const yaTieneComision = await LoyaltyPointsLedger.findOne({
    where: { origen: 'manual', referenciaExterna: { [Op.like]: `${referenciaExterna}:COMISION\\_%` } },
  });
  if (yaTieneComision) {
    throw new ConflictError(`Ya se pagó una comisión sobre el folio "${referenciaExterna}".`);
  }
}

/**
 * Preview de solo lectura (sin precedente en ACUMULACION/CANJE, que no muestran el monto hasta
 * confirmar — divergencia deliberada pedida por el usuario para esta pantalla): no escribe nada,
 * solo resuelve la CxC real en Kore y devuelve los dos montos ya calculados, para que el cajero
 * confirme ANTES de aplicar nada. El backend nunca confía en estos números de vuelta — al
 * confirmar, registrarPagoComisiones() los recalcula desde cero.
 */
async function previewPagoComisiones({ serieFolio, opcionBonificacion }) {
  const { serie, folio, referenciaExterna } = _parseSerieFolio(serieFolio);
  const { porcentajePuntos, porcentajeEfectivo } = await _resolverBonificacionComision(opcionBonificacion);
  await _validarFolioLibreDeComision(referenciaExterna);

  // Resuelto también acá (no solo en registrarPagoComisiones) para que el preview del comprobante
  // (generarComprobantePreview) pueda mostrar "GASTO CON CARGO A: {sucursal}" sin una segunda
  // consulta — mismo mecanismo que ya usa ACUMULACION, nunca un centro elegido a mano.
  const centroCostoId = await _resolverCentroCostoIdPorSerie(serie);
  const centroCosto = await _obtenerCentroCosto(centroCostoId);

  const cuentaKore = await _obtenerCuentaKorePorSerieFolio(serie, folio);
  _validarCxcCompletamenteCobrada(cuentaKore);
  const subtotalCents = toCents(cuentaKore.subtotal);

  // Informativo (2026-12-24, pedido explícito del usuario): si Kore ya acreditó puntos sobre esta
  // venta, se le avisa al cajero ANTES de confirmar que se van a retirar al liquidar.
  const remanenteVenta = await _calcularRemanentePuntosVenta(referenciaExterna);
  const puntosARetirar = remanenteVenta && remanenteVenta.remanenteCents > 0
    ? fromCents(remanenteVenta.remanenteCents) : null;

  return {
    serieFolio:         referenciaExterna,
    subtotal:           cuentaKore.subtotal,
    total:              cuentaKore.total ?? null,
    bonificacionPuntos: fromCents(calcularPuntos(subtotalCents, porcentajePuntos)),
    efectivo:           fromCents(calcularPuntos(subtotalCents, porcentajeEfectivo)),
    // Se devuelven también los % crudos (2026-12-28, fix de bug real: generarComprobantePreview
    // los necesita para que la columna "%" del PDF refleje la Opción A/B elegida — antes solo
    // viajaban los montos ya calculados y el PDF los mostraba hardcodeados a 8%/2%).
    porcentajePuntos,
    porcentajeEfectivo,
    centroCostoId,
    centroCostoNombre:  centroCosto.sucursal,
    puntosARetirar,
  };
}

async function registrarPagoComisiones({
  cardId, serieFolio, opcionBonificacion, justificacionEfectivo, agente, recibe,
}, user) {
  const { serie, folio, referenciaExterna } = _parseSerieFolio(serieFolio);
  const { porcentajePuntos, porcentajeEfectivo } = await _resolverBonificacionComision(opcionBonificacion);

  const justificacionTrim = String(justificacionEfectivo ?? '').trim();
  if (justificacionTrim.length < 5) {
    throw new BadRequestError('La justificación del pago en efectivo es requerida (mínimo 5 caracteres).');
  }
  // Campo libre que manda el cliente (2026-12-28: el frontend lo precarga desde
  // `LoyaltyCard.vendedorNombre`, pero el cajero puede corregirlo) — opcional acá a nivel de dato
  // (la UI sí lo exige antes de confirmar), nunca bloquea el registro del pago si llegara vacío por
  // otra vía.
  const agenteTrim = String(agente ?? '').trim() || null;
  // "Elaboró"/"Autoriza" (2026-12-03, pedido explícito del usuario: "debe vivir en Configuración de
  // Tuberos") — YA NO se aceptan desde el cliente (ni el modal los manda más): se resuelven 100%
  // server-side desde GlobalConfig, snapshot al momento de confirmar (mismo criterio que
  // porcentajeAplicado/nivelAplicado) para que un comprobante ya emitido no cambie si el default se
  // edita después. `recibe` SÍ sigue viniendo del cliente (editable en el modal), con último
  // fallback al nombre de la tarjeta si llegara vacío.
  const empresaConfig = await configService.obtenerComprobanteComisionesConfig();
  const elaboraTrim  = String(empresaConfig.elabora ?? '').trim() || null;
  const autorizaTrim = String(empresaConfig.autoriza ?? '').trim() || null;

  const reason = await LoyaltyAdjustmentReason.findOne({ where: { clave: REASON_CLAVE_COMISION_PUNTOS } });
  if (!reason || !reason.activo) {
    throw new UnprocessableError(
      'El motivo de bonificación "Comisión por pago (2% puntos)" no existe o está inactivo. Revísalo en Configuración de Tuberos → Catálogo de bonificaciones.',
    );
  }

  await _validarFolioLibreDeComision(referenciaExterna);

  // Mismo mecanismo que ACUMULACION (serie → centro de costo, nunca elegido a mano) — se guarda en
  // ambas filas para que un futuro reporte pueda filtrar/agrupar por sucursal, y para que el
  // comprobante oficial (generarComprobanteOficial) no tenga que volver a resolverlo.
  const centroCostoId = await _resolverCentroCostoIdPorSerie(serie);

  const cuentaKore = await _obtenerCuentaKorePorSerieFolio(serie, folio);
  _validarCxcCompletamenteCobrada(cuentaKore);
  const subtotalCents = toCents(cuentaKore.subtotal);
  const puntosBonificacionCents = calcularPuntos(subtotalCents, porcentajePuntos);
  const montoEfectivoCents = calcularPuntos(subtotalCents, porcentajeEfectivo);

  const { usuarioId, usuarioNombre } = _userLabel(user);

  try {
    return await sequelize.transaction(async (t) => {
      const card = await LoyaltyCard.findByPk(cardId, { transaction: t, lock: Transaction.LOCK.UPDATE });
      if (!card) throw new NotFoundError('Tarjeta');
      if (!card.activa) throw new UnprocessableError('La tarjeta está inactiva.');

      const recibeTrim = String(recibe ?? '').trim() || card.nombre;

      // Bonificación (2%, AJUSTE normal — SÍ toca el saldo). Se omite si redondea a 0 (venta
      // demasiado pequeña), mismo criterio que ACUMULACION con puntosNivelCents.
      let movimientoPuntos = null;
      if (puntosBonificacionCents !== 0) {
        movimientoPuntos = await _aplicarMovimiento(t, card, {
          tipo:              'AJUSTE',
          puntos:            fromCents(puntosBonificacionCents),
          montoVenta:        cuentaKore.subtotal,
          montoVentaTotal:   cuentaKore.total ?? null,
          // Snapshot del % realmente aplicado (2026-12-24, mismo campo/criterio que ACUMULACION) --
          // sin esto, el gotcha ya conocido de caché de GlobalConfig por-worker (ver
          // loyalty-config.service.js#obtenerComisionBonificacionConfig) dejaría sin forma de
          // auditar después qué porcentaje se cobró realmente si preview y confirmar tomaron
          // config distinta en workers distintos.
          porcentajeAplicado: porcentajePuntos,
          reasonId:          reason.id,
          centroCostoId,
          referenciaExterna: `${referenciaExterna}:COMISION_PUNTOS`,
          origen:            'manual',
          usuarioId,
          usuarioNombre,
        });
      }

      // Folio propio y dedicado (2026-12-03, pedido explícito del usuario: "arrancando con el
      // folio 0001") — `nextval()` es atómico por definición en Postgres, no hace falta lockear
      // nada; se pide DENTRO de esta transacción para que, si la transacción falla después (ej.
      // choque de índice único concurrente), el folio "gastado" nunca quede asociado a ninguna fila
      // visible (comportamiento ya existente en cualquier PK serial — un salto, nunca un duplicado).
      const [folioRows] = await sequelize.query(
        "SELECT nextval('pago_comisiones_folio_seq') AS folio", { transaction: t },
      );
      const folioComprobante = Number(folioRows[0].folio);

      // Efectivo (8%, COMISION_EFECTIVO — puntos=0, NO toca el saldo). Siempre se registra,
      // incluso si el monto fuera 0: es el movimiento que carga la justificación obligatoria y la
      // protección de idempotencia de este leg.
      const movimientoEfectivo = await _aplicarMovimiento(t, card, {
        tipo:              'COMISION_EFECTIVO',
        puntos:             fromCents(0),
        montoAsociado:      fromCents(montoEfectivoCents),
        montoVenta:         cuentaKore.subtotal,
        montoVentaTotal:    cuentaKore.total ?? null,
        // Snapshot del % realmente aplicado (2026-12-24) -- ver comentario análogo en
        // movimientoPuntos arriba.
        porcentajeAplicado: porcentajeEfectivo,
        justificacion:      justificacionTrim,
        agente:             agenteTrim,
        recibe:             recibeTrim,
        elabora:            elaboraTrim,
        autoriza:           autorizaTrim,
        folioComprobante,
        centroCostoId,
        referenciaExterna: `${referenciaExterna}:COMISION_EFECTIVO`,
        origen:            'manual',
        usuarioId,
        usuarioNombre,
      });

      // Retiro de los puntos que Kore ya haya acreditado sobre esta venta (2026-12-24, pedido
      // explícito del usuario). Decisión de negocio confirmada: si el saldo no alcanza para
      // retirar el remanente completo (el cliente ya gastó parte), se retira lo que haya
      // disponible y la comisión se paga igual -- nunca bloquea (mismo criterio que
      // procesarVentaRetiroKore usa para sus propios retiros).
      let movimientoRetiroPuntos = null;
      let puntosRetirados = fromCents(0);
      let remanentePuntosNoRecuperado = fromCents(0);
      const remanenteVenta = await _calcularRemanentePuntosVenta(referenciaExterna, { transaction: t });
      if (remanenteVenta && remanenteVenta.remanenteCents > 0) {
        const saldoActualCents = toCents(card.saldoPuntos);
        const deseadoRetirarCents = -remanenteVenta.remanenteCents;
        const faltanteCents = (saldoActualCents + deseadoRetirarCents) < 0
          ? -(saldoActualCents + deseadoRetirarCents) : 0;
        const montoRetirarCents = deseadoRetirarCents + faltanteCents;

        if (montoRetirarCents !== 0) {
          movimientoRetiroPuntos = await _aplicarMovimiento(t, card, {
            tipo:              'AJUSTE',
            puntos:            fromCents(montoRetirarCents),
            justificacion:     `Retiro de puntos acreditados por Kore sobre ${referenciaExterna} al liquidar Pago de comisiones.`,
            centroCostoId,
            referenciaExterna: `${referenciaExterna}:REVERSION:COMISION`,
            origen:            'kore',
            usuarioId,
            usuarioNombre,
          });
          puntosRetirados = fromCents(-montoRetirarCents);
        }
        remanentePuntosNoRecuperado = fromCents(faltanteCents);
      }

      return {
        movimientoPuntos,
        movimientoEfectivo,
        movimientoRetiroPuntos,
        puntosRetirados,
        remanentePuntosNoRecuperado,
        saldoPuntos: (movimientoRetiroPuntos ?? movimientoPuntos ?? movimientoEfectivo).saldoResultante,
      };
    });
  } catch (err) {
    // Índice único parcial (origen, referencia_externa) — respaldo final si dos requests
    // concurrentes chocan (mismo criterio que ACUMULACION/CANJE/AJUSTE).
    if (err?.name === 'SequelizeUniqueConstraintError') {
      throw new ConflictError(`Ya se pagó una comisión sobre el folio "${referenciaExterna}".`);
    }
    throw err;
  }
}

/**
 * Comprobante de VISTA PREVIA (2026-12-03, pedido explícito del usuario: evitar generar folios
 * huérfanos por aperturas sin confirmar) — de solo lectura, NUNCA escribe nada. Recalcula todo
 * desde cero igual que previewPagoComisiones (nunca confía en lo que el frontend ya mostró), y
 * arma el mismo PDF que el comprobante oficial salvo el folio (siempre "VISTA PREVIA") y la marca
 * de agua — misma función de armado (`renderComprobantePagoComisiones`), para que preview y
 * oficial nunca puedan divergir visualmente con el tiempo.
 *
 * El header de empresa (marca/nombre/domicilio) sigue ESTÁTICO en
 * pago-comisiones-comprobante.pdf.js (nunca se pidió hacerlos configurables) — la única entidad
 * fiscal que calza con el PDF de referencia del usuario ya existe en `Entity` (ver seed-entities.js,
 * "Empresa principal"), pero se siembra con `isOwn: false` y `domicilioFiscal: {}` (vacío): no hay
 * ningún registro real con `isOwn: true` ni domicilio cargado hoy en este ambiente (confirmado
 * antes de escribir esto), así que pedirle este dato a `Entity` habría hecho fallar el comprobante.
 * RFC/teléfono/fax/correo SÍ son configurables (2026-12-03, pedido explícito del usuario) — se leen
 * EN VIVO de GlobalConfig en cada generación (nunca snapshot: es dato de la empresa, no de la
 * operación — si cambia, debe reflejarse incluso al reimprimir un comprobante viejo).
 */
async function generarComprobantePreview({ cardId, serieFolio, opcionBonificacion, agente, recibe }, user) {
  // Require perezoso (mismo criterio que shared/middleware/auth.js, ver comentario de arriba):
  // `pdfkit` arrastra `fontkit`, que distribuye un archivo ESM (`import` top-level) que Jest no
  // puede parsear sin transformIgnorePatterns — un require top-level acá rompía CUALQUIER test que
  // importe este servicio (confirmado: loyalty-ledger.service.test.js fallaba por esto, sin que
  // ninguno de sus tests llamara nunca a esta función). Perezoso: pdfkit solo se carga de verdad
  // cuando alguien realmente pide un comprobante.
  const { renderComprobantePagoComisiones } = require('./pago-comisiones-comprobante.pdf');

  const card = await LoyaltyCard.findByPk(cardId);
  if (!card) throw new NotFoundError('Tarjeta');

  const preview = await previewPagoComisiones({ serieFolio, opcionBonificacion });
  const empresaConfig = await configService.obtenerComprobanteComisionesConfig();

  return renderComprobantePagoComisiones({
    fecha:              new Date(),
    folio:              'VISTA PREVIA',
    esPreview:           true,
    centroCostoNombre:  preview.centroCostoNombre,
    clienteNombre:      card.nombre,
    agente:             String(agente ?? '').trim() || null,
    monedero:           card.telefono,
    serieFolio:         preview.serieFolio,
    importeVenta:       preview.total ?? preview.subtotal,
    subtotalVenta:      preview.subtotal,
    bonificacionPuntos: preview.bonificacionPuntos,
    efectivo:           preview.efectivo,
    // Fix de bug real (2026-12-28): faltaban acá, el PDF mostraba "8%"/"2%" hardcodeado sin
    // importar la opción elegida (ver pago-comisiones-comprobante.pdf.js).
    porcentajeEfectivo: preview.porcentajeEfectivo,
    porcentajePuntos:   preview.porcentajePuntos,
    recibe:             String(recibe ?? '').trim() || card.nombre,
    // "Elaboró"/"Autoriza" (2026-12-03, pedido explícito del usuario: "debe vivir en Configuración
    // de Tuberos") — YA NO vienen del cliente, se leen de `empresaConfig` (spread abajo), igual que
    // RFC/teléfono/fax/correo. El preview nunca escribe nada, así que no hace falta "congelarlos":
    // siempre muestra el valor configurado AHORA, igual que el resto del header de empresa.
    ...empresaConfig,
  });
}

/**
 * Comprobante OFICIAL (2026-12-03) — a diferencia del preview, NO recalcula nada: lee la fila
 * `COMISION_EFECTIVO` ya persistida y su `folioComprobante` (columna propia, poblada con la
 * secuencia dedicada `pago_comisiones_folio_seq` — nunca existe un folio sin una operación
 * realmente confirmada detrás, ver registrarPagoComisiones) y, si existe, la fila hermana
 * `:COMISION_PUNTOS` (puede faltar si el 2% redondeó a $0 y se omitió, ver arriba).
 */
async function generarComprobanteOficial({ cardId, movimientoId }) {
  // Require perezoso — ver comentario idéntico en generarComprobantePreview arriba.
  const { renderComprobantePagoComisiones } = require('./pago-comisiones-comprobante.pdf');

  const movimientoEfectivo = await LoyaltyPointsLedger.findOne({
    where: { id: movimientoId, cardId, tipo: 'COMISION_EFECTIVO' },
  });
  if (!movimientoEfectivo) throw new NotFoundError('Comprobante de pago de comisión');

  const card = await LoyaltyCard.findByPk(cardId);
  if (!card) throw new NotFoundError('Tarjeta');

  const base = movimientoEfectivo.referenciaExterna.replace(/:COMISION_EFECTIVO$/, '');
  const movimientoPuntos = await LoyaltyPointsLedger.findOne({
    where: { cardId, origen: movimientoEfectivo.origen, referenciaExterna: `${base}:COMISION_PUNTOS` },
  });

  const centroCosto = movimientoEfectivo.centroCostoId
    ? await _obtenerCentroCosto(movimientoEfectivo.centroCostoId).catch(() => null)
    : null;
  const empresaConfig = await configService.obtenerComprobanteComisionesConfig();

  // Folio propio y dedicado (2026-12-03) — formateado a 4 dígitos ("0001", "0002"...; nunca trunca
  // si algún día supera 4). Fallback defensivo a `id` SOLO por si alguna fila quedó sin
  // `folioComprobante` (nunca debería pasar desde que existe la secuencia dedicada): mejor mostrar
  // algo que reventar un comprobante ya emitido.
  const folio = movimientoEfectivo.folioComprobante != null
    ? String(movimientoEfectivo.folioComprobante).padStart(4, '0')
    : String(movimientoEfectivo.id);

  return renderComprobantePagoComisiones({
    fecha:              movimientoEfectivo.createdAt,
    folio,
    esPreview:           false,
    centroCostoNombre:  centroCosto?.sucursal ?? '—',
    clienteNombre:      card.nombre,
    agente:             movimientoEfectivo.agente,
    monedero:           card.telefono,
    serieFolio:         base,
    importeVenta:       movimientoEfectivo.montoVentaTotal ?? movimientoEfectivo.montoVenta,
    subtotalVenta:      movimientoEfectivo.montoVenta,
    bonificacionPuntos: movimientoPuntos?.puntos ?? 0,
    efectivo:           movimientoEfectivo.montoAsociado,
    // Fix de bug real (2026-12-28): mismo problema que generarComprobantePreview, acá leído del
    // snapshot persistido por fila (`porcentajeAplicado`, agregado 2026-12-24 para auditoría) en
    // vez de recalcular — un comprobante ya emitido nunca debe cambiar si la config por defecto
    // cambia después. `movimientoPuntos` puede faltar (2% redondeó a $0, ver arriba) → '—' en el PDF.
    porcentajeEfectivo: movimientoEfectivo.porcentajeAplicado,
    porcentajePuntos:   movimientoPuntos?.porcentajeAplicado ?? null,
    // `...empresaConfig` primero (trae rfc/telefono/fax/correo EN VIVO, deseado) y recibe/elabora/
    // autoriza DESPUÉS, pisándolo a propósito: son snapshot (2026-12-03) — nunca recalculados ni
    // releídos de config, lo que se confirmó en su momento es lo que el comprobante oficial
    // siempre muestra, aunque el default cambie después. Invertir este orden reintroduce un bug
    // real (detectado en este mismo cambio): el spread pisaría el snapshot con el valor vigente.
    ...empresaConfig,
    recibe:             movimientoEfectivo.recibe ?? card.nombre,
    elabora:            movimientoEfectivo.elabora,
    autoriza:           movimientoEfectivo.autoriza,
  });
}

/**
 * Reimpresión MANUAL del comprobante oficial (2026-12-04, pedido explícito del usuario: botón
 * "Reimprimir comprobante" en el historial) — reusa `generarComprobanteOficial()` para el PDF
 * (nunca duplica esa lógica: misma fila persistida, nunca recalcula nada), pero además deja
 * rastro de auditoría (quién/cuándo + contador de veces) vía `registrarReimpresionComprobante()`.
 * Deliberadamente NO es la misma función que usa la descarga automática al confirmar el pago
 * (`generarComprobanteOficial`, llamada directo desde `GET .../comprobante`): esa primera descarga
 * es la EMISIÓN original, no una reimpresión — si ambas pasaran por acá, el contador arrancaría
 * en 1 con la descarga automática y nunca en 0 con el primer click real de "Reimprimir".
 */
async function reimprimirComprobante({ cardId, movimientoId }, user) {
  const movimientoEfectivo = await LoyaltyPointsLedger.findOne({
    where: { id: movimientoId, cardId, tipo: 'COMISION_EFECTIVO' },
    attributes: ['folioComprobante'],
  });
  if (!movimientoEfectivo) throw new NotFoundError('Comprobante de pago de comisión');

  const { usuarioId, usuarioNombre } = _userLabel(user);
  await cardAuditService.registrarReimpresionComprobante({
    cardId, folioComprobante: movimientoEfectivo.folioComprobante, usuarioId, usuarioNombre,
  });

  return generarComprobanteOficial({ cardId, movimientoId });
}

/**
 * Etiqueta amigable de `tipo` (usada por el admin — tarjeta-detail.component.ts ya tiene su
 * propio TIPO_LABELS para ACUMULACION/CANJE/MIGRACION, esto solo cubre AJUSTE según la categoria
 * del reason) y por la consulta pública (listarMovimientosPublicos, que no repite el enum crudo).
 * `AJUSTE` sin reason resuelto (motivo borrado — nunca debería pasar, D4, pero defensivo) cae a
 * 'Ajuste' por default, nunca revienta.
 */
const TIPO_LABELS_PUBLICOS = {
  ACUMULACION: 'Acumulación de puntos',
  CANJE:       'Canje',
  MIGRACION:   'Migración',
};

function _tipoLabel(mov) {
  if (mov.tipo === 'AJUSTE') {
    return mov.reason?.categoria === 'bonificacion' ? 'Bonificación' : 'Ajuste';
  }
  return TIPO_LABELS_PUBLICOS[mov.tipo] ?? mov.tipo;
}

/**
 * `saldoAnterior`/`saldoActual` (2026-11-03, pedido explícito del usuario): CALCULADOS, nunca
 * persistidos — no existe columna `saldoAnterior` en el modelo (ver LoyaltyPointsLedger.js).
 * `saldoActual` es un alias explícito de `saldoResultante` (se mantiene este último también, por
 * compatibilidad con cualquier consumidor existente del contrato). Aritmética en centavos enteros
 * (D3, mismo criterio que el resto de este servicio) para no arrastrar error de IEEE-754.
 *
 * Defensivo (`try/catch`): si `saldoResultante`/`puntos` vinieran ausentes (fila cruda de un test
 * con mocks mínimos, nunca el caso real), devuelve `null` en vez de reventar — nunca debe tronar
 * un listado completo por una fila con datos incompletos.
 */
function _conSaldoDetalle(row) {
  const json = typeof row.toJSON === 'function' ? row.toJSON() : { ...row };
  let saldoAnterior = null;
  if (json.saldoResultante != null && json.puntos != null) {
    try {
      saldoAnterior = fromCents(toCents(json.saldoResultante) - toCents(json.puntos));
    } catch { /* fila incompleta (solo en tests con mocks mínimos) — se deja null */ }
  }
  return { ...json, saldoActual: json.saldoResultante ?? null, saldoAnterior };
}

/**
 * Puntos de la fila hermana `:COMISION_PUNTOS` para cada fila `COMISION_EFECTIVO` de un lote —
 * mismo criterio de correlación exacto que `generarComprobanteOficial` (referenciaExterna
 * compartido, solo cambia el sufijo), pero resuelto en UN SOLO query para todo el lote (nunca
 * N+1): `listarMovimientos` pagina un historial completo, no una fila suelta como el comprobante.
 *
 * Bug real corregido (2026-12-04, reportado por el usuario): el detalle de `COMISION_EFECTIVO`
 * en `tarjeta-detail.component.html` mostraba folio/efectivo/agente pero nada de los puntos del
 * 2% — esa información SÍ existe (fila `COMISION_PUNTOS` hermana), solo nunca viajaba junto a la
 * fila de efectivo en la respuesta de este endpoint.
 *
 * Puede faltar la hermana (el 2% redondeó a $0 y se omitió al confirmar, ver
 * `registrarPagoComisiones`) — en ese caso el Map simplemente no trae esa clave, el caller cae al
 * default 0 (consistente con "no hubo bonificación", no con un dato faltante).
 */
async function _resolverPuntosComisionPorLote(cardId, rows) {
  const efectivos = rows.filter((r) => r.tipo === 'COMISION_EFECTIVO' && r.referenciaExterna);
  if (!efectivos.length) return new Map();

  // Clave = referenciaExterna de la hermana a buscar, valor = id de la fila COMISION_EFECTIVO que
  // la pidió — permite resolver el Map final sin volver a tocar la cadena de texto después.
  const idPorReferenciaHermana = new Map(
    efectivos.map((r) => [`${r.referenciaExterna.replace(/:COMISION_EFECTIVO$/, '')}:COMISION_PUNTOS`, r.id]),
  );

  const hermanas = await LoyaltyPointsLedger.findAll({
    where: {
      cardId,
      tipo: 'AJUSTE',
      referenciaExterna: { [Op.in]: [...idPorReferenciaHermana.keys()] },
    },
    attributes: ['referenciaExterna', 'puntos'],
  });

  const puntosPorEfectivoId = new Map();
  for (const hermana of hermanas) {
    const efectivoId = idPorReferenciaHermana.get(hermana.referenciaExterna);
    if (efectivoId != null) puntosPorEfectivoId.set(efectivoId, hermana.puntos);
  }
  return puntosPorEfectivoId;
}

/**
 * Variante de `_resolverPuntosComisionPorLote()` para el reporte global de Movimientos
 * (`listarMovimientosGlobal`) — ese lote puede traer filas de MÁS DE UNA tarjeta, así que no hay
 * un `cardId` único por el que filtrar la hermana. El índice único real (`loyalty_ledger_origen_ref_uq`,
 * ver LoyaltyPointsLedger.js) es (origen, referencia_externa) — GLOBAL, no por tarjeta — así que
 * basta resolver por ese par para que la hermana nunca se cruce entre tarjetas distintas. Mismo
 * query de un solo `findAll` para todo el lote (nunca N+1).
 *
 * Bug real corregido (2026-12-04, reportado por el usuario): el Excel de "Movimientos" mostraba
 * `puntos: 0` en toda fila `COMISION_EFECTIVO` (correcto por diseño — ese leg nunca toca el saldo),
 * pero sin ningún rastro del 2% bonificado en la fila hermana `:COMISION_PUNTOS`. Mismo bug ya
 * corregido en `listarMovimientos` (ver `_resolverPuntosComisionPorLote` arriba), que a este
 * endpoint nunca llegó.
 */
async function _resolverPuntosComisionGlobalPorLote(rows) {
  const efectivos = rows.filter((r) => r.tipo === 'COMISION_EFECTIVO' && r.referenciaExterna);
  if (!efectivos.length) return new Map();

  const idPorReferenciaHermana = new Map(
    efectivos.map((r) => [`${r.referenciaExterna.replace(/:COMISION_EFECTIVO$/, '')}:COMISION_PUNTOS`, r.id]),
  );

  const hermanas = await LoyaltyPointsLedger.findAll({
    where: {
      origen: 'manual',
      tipo: 'AJUSTE',
      referenciaExterna: { [Op.in]: [...idPorReferenciaHermana.keys()] },
    },
    attributes: ['referenciaExterna', 'puntos'],
  });

  const puntosPorEfectivoId = new Map();
  for (const hermana of hermanas) {
    const efectivoId = idPorReferenciaHermana.get(hermana.referenciaExterna);
    if (efectivoId != null) puntosPorEfectivoId.set(efectivoId, hermana.puntos);
  }
  return puntosPorEfectivoId;
}

async function listarMovimientos(cardId, { page = 1, limit = 50 } = {}) {
  const p = Math.max(1, Number(page) || 1);
  const l = Math.min(100, Number(limit) || 50);

  const { count, rows } = await LoyaltyPointsLedger.findAndCountAll({
    where:  { cardId },
    // Motivo resuelto (2026-11-03): la categoria del reason distingue "Ajuste" de "Bonificación"
    // en el detalle del historial (tarjeta-detail.component.html); el nombre ya lo resolvía el
    // frontend aparte vía listarReasons() — se trae acá también para no duplicar esa llamada.
    include: [{ model: LoyaltyAdjustmentReason, as: 'reason', attributes: ['id', 'nombre', 'categoria'] }],
    order:  [['createdAt', 'DESC']],
    limit:  l,
    offset: (p - 1) * l,
  });

  const puntosComisionPorEfectivoId = await _resolverPuntosComisionPorLote(cardId, rows);

  const movimientos = rows.map((row) => {
    const conSaldo = _conSaldoDetalle(row);
    if (conSaldo.tipo === 'COMISION_EFECTIVO') {
      conSaldo.puntosComisionAbonados = puntosComisionPorEfectivoId.get(conSaldo.id) ?? 0;
    }
    return conSaldo;
  });

  return { total: count, page: p, limit: l, pages: Math.ceil(count / l), movimientos };
}

/**
 * Historial para la consulta pública (2026-11-03, pedido explícito del usuario) — payload
 * reducido a propósito (D6-D8, mismo threat model que loyalty-public.service.js): NUNCA expone
 * reasonId/usuarioId/justificacion/referenciaExterna ni ningún otro campo interno, solo lo que el
 * cliente final necesita ver de su propio historial. `limit` por default 20 (decisión de producto
 * sin spec exacto — 20 movimientos recientes es suficiente para el caso de uso de "¿qué pasó con
 * mis puntos últimamente?" sin convertir la respuesta anónima en un reporte completo).
 */
async function listarMovimientosPublicos(cardId, { limit = 20 } = {}) {
  const rows = await LoyaltyPointsLedger.findAll({
    where:   { cardId },
    include: [{ model: LoyaltyAdjustmentReason, as: 'reason', attributes: ['categoria'] }],
    order:   [['createdAt', 'DESC']],
    limit,
  });

  return rows.map((row) => {
    const conSaldo = _conSaldoDetalle(row);
    return {
      fecha:         conSaldo.createdAt,
      tipoLabel:     _tipoLabel(conSaldo),
      puntos:        conSaldo.puntos,
      saldoAnterior: conSaldo.saldoAnterior,
      saldoActual:   conSaldo.saldoActual,
    };
  });
}

async function listarNiveles(cardId) {
  return LoyaltyTierHistory.findAll({ where: { cardId }, order: [['at', 'DESC']] });
}

/**
 * Reporte "Movimientos" (2026-10-29, pedido explícito del usuario): ledger GLOBAL del programa
 * (todas las tarjetas), sin paginar — mismo criterio que `listarPendientes({exportar:true})` en
 * loyalty-import-apply.service.js: es un reporte completo para exportar/auditar, no una vista
 * paginada de UI.
 *
 * `origen` acá es la columna PROPIA de `LoyaltyPointsLedger` ('manual'|'migracion'|'kore',
 * resuelta en `_aplicarMovimiento`) — NO confundir con el `origen` DERIVADO ('kore'|'numo' vía
 * `createdById`) de `loyalty-card.service.js#listar()`: mismos nombres de valor, columnas y
 * semánticas completamente distintas sobre modelos distintos.
 */
async function listarMovimientosGlobal(filtros = {}) {
  const {
    fechaInicio, fechaFin, tipo, nivelAplicado, origen, reasonId, usuarioNombre, puntosMin, puntosMax, telefono,
    centroCostoId,
  } = filtros;

  const where = {};

  // Filtro real por centro (2026-12-29, reporte "Movimientos por centro" mejorado) — antes este
  // endpoint siempre traía TODOS los centros y el frontend agrupaba/filtraba en memoria; un
  // gerente de sucursal que solo quiere ver su propio centro no necesita bajarse el ledger
  // completo de la empresa al navegador. `if (centroCostoId)` (no `!= null`): '' del query string
  // sin seleccionar nada ("Todos") debe comportarse igual que no mandar el filtro.
  if (centroCostoId) where.centroCostoId = centroCostoId;

  if (fechaInicio || fechaFin) {
    where.createdAt = {};
    // Mismo criterio que loyalty-card.service.js#listar (fechaAltaInicio/Fin): sin helper de
    // rango de fechas compartido en el backend, Op.gte/Op.lte directos sobre createdAt,
    // fechaFin como fin de día UTC para no cortar movimientos del mismo día.
    if (fechaInicio) where.createdAt[Op.gte] = new Date(fechaInicio);
    if (fechaFin)    where.createdAt[Op.lte] = new Date(`${fechaFin}T23:59:59.999Z`);
  }

  if (tipo) {
    // Comma-separated: "ACUMULACION,CANJE" → Op.in. Valores fuera del enum del modelo
    // (ACUMULACION/CANJE/AJUSTE/MIGRACION) simplemente no matchean ninguna fila.
    const tipos = String(tipo).split(',').map((t) => t.trim()).filter(Boolean);
    if (tipos.length) where.tipo = { [Op.in]: tipos };
  }

  if (nivelAplicado) where.nivelAplicado = nivelAplicado;
  if (origen) where.origen = origen;
  if (reasonId) where.reasonId = reasonId;

  if (usuarioNombre) {
    // Mismo criterio que `search` en loyalty-card.service.js#listar: ILIKE de substring.
    where.usuarioNombre = { [Op.iLike]: `%${String(usuarioNombre).trim()}%` };
  }

  // `puntos` es columna CON SIGNO (+ abona, - descuenta — ver comentario del modelo
  // LoyaltyPointsLedger#puntos). puntosMin/puntosMax filtran sobre ese valor firmado tal cual,
  // nunca sobre su valor absoluto (ej. puntosMin=-50 incluye ajustes negativos desde -50 en
  // adelante, no "al menos 50 puntos en cualquier dirección").
  if (puntosMin !== undefined && puntosMin !== null && puntosMin !== '') {
    where.puntos = { ...(where.puntos ?? {}), [Op.gte]: Number(puntosMin) };
  }
  if (puntosMax !== undefined && puntosMax !== null && puntosMax !== '') {
    where.puntos = { ...(where.puntos ?? {}), [Op.lte]: Number(puntosMax) };
  }

  // Filtro por teléfono de la tarjeta del CLIENTE (2026-11-20, pedido explícito del usuario) —
  // distinto de `usuarioNombre` arriba (ese es el OPERADOR/staff que registró el movimiento). El
  // include de `card` NO lleva `where` cuando no hay filtro: agregar un `where` vacío convertiría
  // el join en `required: true` por default de Sequelize, cambiando el comportamiento sin filtro
  // (hoy el include es opcional). Mismo criterio que la búsqueda de tarjetas en
  // loyalty-card.service.js#listar (`telefono: { [Op.like]: 'prefijo%' }`) — prefijo, no substring
  // (a diferencia de `nombre`/`usuarioNombre`, que usan Op.iLike de substring).
  // Trim ANTES de checar truthiness (fix 2026-11-20): un valor solo-espacios (ej. ' ') es truthy
  // crudo pero recorta a '' — sin este orden, cardInclude.where quedaba seteado con un LIKE '%'
  // que no filtra nada pero SÍ fuerza required:true en el include (el mismo problema que el
  // comentario de arriba evita para el caso sin telefono en absoluto).
  const telefonoTrim = String(telefono ?? '').trim();
  const cardInclude = { model: LoyaltyCard, as: 'card', attributes: ['telefono', 'nombre'] };
  if (telefonoTrim) {
    cardInclude.where = { telefono: { [Op.like]: `${telefonoTrim}%` } };
  }

  const rows = await LoyaltyPointsLedger.findAll({
    where,
    include: [
      cardInclude,
      // `categoria` (2026-12-29): el reporte "Movimientos por centro" mejorado separa los AJUSTE
      // en secciones "Bonos" (categoria='bonificacion') vs "Cargos" (categoria='ajuste' o sin
      // motivo resuelto) — ver _categoriaReporte en el frontend.
      { model: LoyaltyAdjustmentReason, as: 'reason', attributes: ['nombre', 'categoria'] },
      // Discrepancia con el enunciado: CentroCosto NO tiene columna `nombre` (ver
      // shared/models/postgres/CentroCosto.js) — el nombre de la sucursal vive en `sucursal`.
      // `attributes: ['nombre']` tal cual rompería contra Postgres real (columna inexistente);
      // se trae la columna real `sucursal` pero se alias-ea como `nombre` en el resultado para
      // no romper el contrato de API ya acordado con el frontend (`centroCosto.nombre`).
      // `serieFacturacion` (2026-11-20, pedido explícito del usuario): código del centro tal cual
      // lo usa Kore (A0, B0, etc.) — para el reporte "Movimientos por centro", que agrupa por este
      // código en vez de por el nombre de sucursal.
      { model: CentroCosto, as: 'centroCosto', attributes: [['sucursal', 'nombre'], 'serieFacturacion'] },
    ],
    // Tiebreaker `id` ASC (2026-11-20): `createdAt` solo no es determinista entre dos filas con el
    // mismo timestamp — el reporte "Movimientos por centro" asigna color a cada centro en el orden
    // de PRIMERA aparición de estas filas, así que sin este segundo criterio el orden (y por tanto
    // el color asignado a cada centro) podía variar entre dos exportaciones de los mismos datos.
    order: [['createdAt', 'DESC'], ['id', 'ASC']],
  });

  // Puntos del 2% bonificado (fila hermana :COMISION_PUNTOS) sobre cada fila COMISION_EFECTIVO —
  // mismo bug/fix que listarMovimientos (ver _resolverPuntosComisionGlobalPorLote arriba). Se pasa
  // por `.toJSON()` explícito (si existe — un mock de test plano no lo tiene) porque `res.json()`
  // serializa instancias Sequelize vía su propio `toJSON()`, que solo conoce `dataValues`: una
  // propiedad agregada directo sobre la instancia (sin este paso) se perdería en la respuesta real.
  const puntosComisionPorEfectivoId = await _resolverPuntosComisionGlobalPorLote(rows);
  return rows.map((row) => {
    const json = typeof row.toJSON === 'function' ? row.toJSON() : { ...row };
    if (json.tipo === 'COMISION_EFECTIVO') {
      json.puntosComisionAbonados = puntosComisionPorEfectivoId.get(json.id) ?? 0;
    }
    return json;
  });
}

module.exports = {
  registrarAcumulacion,
  registrarCanje,
  registrarAjuste,
  previewPagoComisiones,
  registrarPagoComisiones,
  generarComprobantePreview,
  generarComprobanteOficial,
  reimprimirComprobante,
  listarMovimientos,
  listarMovimientosPublicos,
  listarNiveles,
  listarMovimientosGlobal,
  _aplicarMovimiento,
  // Exportados para loyalty-kore-venta.service.js (webhook Kore de venta, 2026-10-26) — mismo
  // mecanismo de resolución de sucursal por Serie-Folio, sin duplicar la lógica.
  _resolverCentroCostoPorSerieFolio,
  _obtenerCentroCosto,
};
