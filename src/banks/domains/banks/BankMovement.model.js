const mongoose = require('mongoose');
const { MATCH_LAYER } = require('./bank-match.predicates');

const bankMovementSchema = new mongoose.Schema({
  banco: {
    type: String,
    enum: [
      'Banamex', 'BBVA', 'Santander', 'Azteca',
      'Banorte', 'HSBC', 'Inbursa', 'Scotiabank',
      'BanBajío', 'Afirme', 'Intercam', 'Nu',
      'Spin', 'Hey Banco', 'Albo',
    ],
    required: true,
    index: true,
  },

  fecha: { type: Date, required: true, index: true },

  // Concepto completo (concatenación de todas las sub-filas donde aplique)
  concepto: { type: String, trim: true },
  // 2026-12-16: quién pagó según el estado de cuenta en PDF (nombre, cuenta / CLABE, RFC, concepto).
  // Lo usa Reportes › Cuentas y clientes (rastro y sugerencia); no cambia el concepto del banco.
  // runId (2026-12-18): copiado de Bancos › Conciliación real (cuentas-clientes/estado-cuenta-real.sync.js);
  // sin runId = cargado a mano (PDF de octubre).
  ordenantePdf: { nombre: String, cuenta: String, rfc: String, concepto: String, fuente: String, clave: String, runId: String },

  // Montos
  deposito: { type: Number, default: null },
  retiro:   { type: Number, default: null },
  saldo:    { type: Number, default: null },

  // Identificadores del movimiento
  numeroAutorizacion: { type: String, trim: true, default: null },
  referenciaNumerica: { type: String, trim: true, default: null },

  // Estado de conciliación del movimiento.
  status: {
    type:    String,
    enum:    ['no_identificado', 'identificado', 'otros', 'reclasificado'],
    default: 'no_identificado',
    index:   true,
  },

  // Categoría inferida del concepto
  categoria: {
    type:    String,
    default: null,
    index:   true,
  },

  // Folio auto-incremental de 6 dígitos (000001, 000002…)
  folio: { type: String, default: null },

  // UUID del CFDI; sólo se gestiona automáticamente vía folioFiscal del ERP
  uuidXML: { type: String, default: null },

  // IDs de CxC provenientes del ERP externo (N por movimiento)
  erpIds: { type: [String], default: [] },

  // Snapshot por cada CxC vinculada: saldoActual, folioFiscal, serie y folioExterno al momento de la vinculación
  erpLinks: {
    type: [{
      erpId:            { type: String, required: true },
      saldoActual:      { type: Number, default: 0 },
      // Acumulado cobrado por transferencia/depósito en efectivo (forma "bancaria") —
      // alimenta el badge/dropdown "CxC vinculadas" en la tabla de movimientos.
      saldoPagado:      { type: Number, default: null },
      // Acumulado cobrado por TODAS las formas de pago (transferencia, efectivo, cheque,
      // tarjeta, etc.) — es la fuente de saldoErp/status en aplicarLogicaErp. Ver
      // bank.service.js. Deliberadamente separado de saldoPagado: ese sigue siendo
      // bancario-only para no inflar el dropdown de CxC vinculadas con formas no bancarias.
      saldoPagadoTotal: { type: Number, default: null },
      folioFiscal:    { type: String, default: null },
      total:          { type: Number, default: null },
      serie:          { type: String, default: null },
      folioExterno:   { type: String, default: null },
      tieneRetencion: { type: Boolean, default: false },
      // Suma de movimientosKore[] con serie 'RET' (valor absoluto) — cuánto tiene retenido
      // esta CxC ahora mismo, sin tener que recorrer movimientosKore para calcularlo. Lo
      // refresca el sync junto con tieneRetencion; null cuando no hay ninguna retención.
      montoRetenido:  { type: Number, default: null },
      tipoPago:       { type: String, default: null },
      // Marca de procedencia de la CxC: 'cfdi_liquidado' cuando se resolvió vía el buscador
      // de CFDI sin verificación en vivo contra Kore (ver erp.routes.js,
      // _resolverCuentaDesdeCfdiLiquidado). Persistido para que la regla de negocio "una CxC
      // de origen CFDI nunca es cobrable" sobreviva a cerrar y reabrir el modal ERP.
      origen:         { type: String, default: null },
      // Snapshot de movimientos Kore para esta CxC (todos menos el primero — el primero
      // es el cargo original, no aporta al rastreo de conciliación). Lo llena y refresca
      // el job "Sync ERP-Kore" en cada corrida mientras la CxC siga abierta.
      movimientosKore: {
        type: [{
          serie:         { type: String, default: null },
          folio:         { type: String, default: null },
          serieOrigen:   { type: String, default: null },
          folioOrigen:   { type: String, default: null },
          fecha:         { type: Date,   default: null },
          saldoAnterior: { type: Number, default: null },
          saldoActual:   { type: Number, default: null },
          subtotal:      { type: Number, default: null },
          impuesto:      { type: Number, default: null },
          total:         { type: Number, default: null },
          // Desglose por forma de pago que Kore reporta para ESTE movimiento — información
          // adicional para análisis futuro (nunca se usa hoy para calcular saldoErpAportado
          // ni ningún otro campo; ver _montoSaldoLink en erp.routes.js, que sigue basándose
          // solo en `total`). Se pisa completo en cada corrida junto con el resto de
          // movimientosKore — no es una bitácora acumulativa como desglosePorFormaPago.
          // koreId — conciliacion-manual-cxc-tags-identidad (2026-11-27): `movimientos[].id`
          // crudo de Kore para esta línea del kardex (disponible desde 2026-09-10, ver
          // _aportesPorErpIdCronologico). Aditivo — se llena desde _movimientosKoreDesde junto
          // con el resto de movimientosKore; sirve de `key` estable para que el frontend
          // premarque la selección manual guardada en abonosSeleccionadosKore (más abajo) al
          // reabrir el modal "Vincular CxC". String(m.id) — null si Kore no trae `id` para
          // esta línea (kardex antiguo).
          koreId: { type: String, default: null },
          formasPago: {
            type: [{
              formaPagoId:          { type: String, default: null },
              formaPagoDescripcion: { type: String, default: null },
              monto:                { type: Number, default: null },
              adicionales: {
                type: [{
                  nombre: { type: String, default: null },
                  valor:  { type: String, default: null },
                }],
                default: [],
              },
            }],
            default: [],
          },
        }],
        default: [],
      },
      // Monto real aportado por esta CxC a saldoErp. Para vínculos de motor automático
      // (origen distinto de humano) se calcula por autorización bancaria (ver
      // _montoSaldoLinkPorAutorizacion); para vínculos humanos, por _montoSaldoLinkPorMovimiento
      // una vez que Kore confirma saldoActual===0 (CxC saldada) — ver conciliacionFinalizadaAt.
      // Corrección (2026-11-27): este campo suma TODAS las formas de pago (transferencia,
      // efectivo, cheque, tarjeta, etc.), igual que saldoPagadoTotal — el comentario anterior
      // ("solo formas de pago bancarias, nunca formasPago[].monto") describía el criterio
      // bancario-only que tenía el _montoSaldoLink original ANTES del cambio del 2026-07-17,
      // ya deprecado (ver _montoSaldoLinkBancario en erp.routes.js). Desde la feature de
      // vinculación manual con tags de identidad configurables, también puede llegar
      // directamente del PUT /movements/:id/erp-ids (client-supplied, sanitizado en
      // bank.service.js#cleanLinks) cuando aporteFuente es 'kore-tag' o 'seleccion-manual'.
      saldoErpAportado: { type: Number, default: null },
      // Selección de pagos Kore confirmada para este link — conciliacion-manual-cxc-tags-
      // identidad (2026-11-27). Guarda las `key` (ver movimientosKore[].koreId, con fallback
      // `${serie}-${folio}`) de las entradas de movimientosKore que el usuario eligió (o que
      // la inferencia por tag preseleccionó y el usuario confirmó) al vincular manualmente
      // esta CxC — permite premarcar esa misma selección si se reabre el modal más adelante.
      // Nunca se usa para RECALCULAR saldoErpAportado/saldoPagadoTotal (esos siguen viniendo
      // del PUT ya sanitizado) — es solo el rastro de qué líneas eligió el usuario.
      abonosSeleccionadosKore: { type: [String], default: [] },
      // Procedencia del monto confirmado en este link — conciliacion-manual-cxc-tags-identidad
      // (2026-11-27): 'kore-tag' cuando el PUT llegó con el resultado de la inferencia
      // automática por tag de identidad (confirmada o editada por el usuario); 'seleccion-
      // manual' cuando el usuario eligió los pagos a mano (sin match confiable). null para
      // links que nunca pasaron por este flujo (vínculos preexistentes, o resueltos por un
      // motor automático). bank.service.js#cleanLinks solo acepta saldoErpAportado/
      // abonosSeleccionadosKore del PUT cuando aporteFuente es uno de estos 2 valores.
      aporteFuente: { type: String, enum: ['kore-tag', 'seleccion-manual', null], default: null },
      // Checkpoint de conciliación por CxC (job "Sync ERP-Kore"): se marca SOLO cuando Kore
      // confirma que la CxC ya está saldada (saldoActual===0) — ya no hay nada más que Kore
      // pueda reportar para ella, así que deja de reconsultarse. Mientras sea null (CxC
      // todavía abierta), toda corrida futura —manual o el cron diario, sin límite de
      // antigüedad— vuelve a intentarla.
      conciliacionFinalizadaAt: { type: Date, default: null },
      // jobId de la corrida que finalizó este link — permite revertir selectivamente.
      conciliacionRunId: { type: String, default: null },
      // Checkpoint del job "Recalcular saldo ERP" (backfill+recompute unificado, ver
      // erp.routes.js#_recomputeErpKoreJob): se marca cuando este link YA finalizado
      // recibió el backfill de movimientosKore Y (si es humano) la revisión de
      // saldoErpAportado con el criterio de todas las formas de pago — sin importar si
      // hubo cambios. Evita volver a pegarle a Kore por este link en corridas futuras
      // del mismo job. Se limpia al revertir la corrida que lo puso (mismo criterio que
      // conciliacionRunId), para que un link reabierto por el revert vuelva a ser
      // candidato cuando el sync normal lo re-finalice.
      recomputedFormasPagoAt: { type: Date, default: null },
      // Bitácora de auditoría: una entrada por cada forma de pago usada en cada cobro
      // aplicado a esta CxC. Se ACUMULA a través de varios cobros parciales (PPD) sobre
      // la misma CxC — nunca se sobreescribe, solo crece. saldoPagado/saldoPagadoTotal
      // siguen siendo los acumulados rápidos; esto es el detalle que los respalda (de
      // dónde salió cada peso: cuánto en efectivo, transferencia, cheque, etc.).
      desglosePorFormaPago: {
        type: [{
          formaPagoId:          { type: String, default: null },
          formaPagoDescripcion: { type: String, default: null },
          monto:                { type: Number, required: true },
          fecha:                { type: Date, default: Date.now },
        }],
        default: [],
      },
    }],
    default: [],
  },

  // IDs de Fichas de efectivo (reportes-por-facturar, feature de Daniel) vinculadas a este
  // movimiento — arquitectura-erp-modal-fichas-efectivo (2026-12-17). Deliberadamente separado
  // de erpIds/erpLinks (CxC): coexisten y ambos suman al mismo saldoErp (ver aplicarLogicaErp en
  // bank.service.js). NO confundir con `ficha`/`fichaBy`/etc. más abajo — eso es la ficha FÍSICA
  // (ticket/comprobante del depósito), un concepto totalmente distinto al de FichaEfectivo.model.js.
  fichaEfectivoIds: { type: [mongoose.Schema.Types.ObjectId], ref: 'FichaEfectivo', default: [] },

  // Snapshot por cada Ficha de efectivo vinculada: folio+año (el folio de FichaEfectivo es único
  // solo por {anio,folio}, no global — hay que guardar ambos para no ambigüar), sucursal y el
  // importe (FichaEfectivo.totales.totalEntregar) al momento de la vinculación. Este `importe`
  // es lo que aplicarLogicaErp() suma a saldoErp, igual que erpLinks[].saldoPagadoTotal.
  fichaEfectivoLinks: {
    type: [{
      fichaEfectivoId: { type: mongoose.Schema.Types.ObjectId, ref: 'FichaEfectivo', required: true },
      folio:           { type: Number, default: null },
      anio:            { type: Number, default: null },
      sucursal:        { type: String, default: null },
      centroCostoId:   { type: Number, default: null },
      importe:         { type: Number, default: null },
    }],
    default: [],
  },

  // arquitectura-erp-modal-fichas-efectivo (2026-12-17): eje SEPARADO de `status` (mismo
  // criterio que conciliacionReal, arriba) — indica que las Fichas de efectivo vinculadas,
  // por sí solas, cuadran con el depósito. NO reemplaza ni toca `status`/STATUS_VALIDOS
  // (72 archivos del backend dependen de ese enum con solo sus 4 valores actuales — decisión
  // explícita del usuario de no tocarlo). Lo calculan setFichaEfectivoIds()/
  // updateFichaEfectivoIds() (bank.service.js), las únicas 2 funciones que tocan
  // fichaEfectivoLinks.
  fichaEfectivoEstado: {
    type: {
      estado:      { type: String, enum: ['vinculado', null], default: null },
      vinculadoEn: { type: Date, default: null },
    },
    default: null,
  },

  // Snapshot de la contraparte cuando este movimiento es un lado de un traspaso entre
  // cuentas propias (ej. BBVA categorizado "Traspaso entre cuentas propias" con retiro
  // espejo real en Banamex mismo día/monto). Lo llena traspasos-internos.service.js al
  // confirmar un par 1:1; apunta al OTRO BankMovement del par, nunca a sí mismo.
  traspasoInterno: {
    type: {
      movimientoId: { type: mongoose.Schema.Types.ObjectId, ref: 'BankMovement', default: null },
      banco:        { type: String, default: null },
      folio:        { type: String, default: null },
      fecha:        { type: Date,   default: null },
      monto:        { type: Number, default: null },
      runId:        { type: String, default: null },
    },
    default: null,
  },

  // Output de aplicarLogicaErp (bank.service.js) — por link: saldoPagadoTotal ?? saldoPagado
  // ?? (saldoActual>0 ? saldoActual : total). _syncErpKoreJob/_recomputeErpKoreJob
  // (erp.routes.js) lo sobreescriben con la suma de saldoErpAportado ?? saldoPagadoTotal de
  // todos los links cuando alguno tiene una contribución determinada. null = sin vínculos.
  saldoErp: { type: Number, default: null },

  // Última vez que saldoErp se sincronizó contra el ERP externo
  saldoErpSyncedAt: { type: Date, default: null },

  // Roles a los que este movimiento se les oculta (visibilidad selectiva),
  // independiente del flag general `oculto`.
  ocultoRoles: { type: [String], default: [] },

  // Nombre del cliente identificado mediante el catálogo auxiliar
  auxNombre: { type: String, default: null, index: true },

  // Hash de deduplicación: SHA-256 de campos clave, evita duplicados al
  // volver a cargar el mismo archivo.
  hash: { type: String },

  // Historial de usuarios que han relacionado una CxC a este movimiento.
  // Cada entrada representa una asociación (userId + CxC específica).
  // Se añade al vincular una CxC nueva y se elimina al desvincularla.
  identificadoPor: {
    type: [{
      userId:  { type: String, default: null },
      nombre:  { type: String, default: null },
      fechaId: { type: Date,   default: null },
      erpId:   { type: String, default: null },  // CxC que este usuario asoció
      // Ficha de efectivo que este usuario asoció — arquitectura-erp-modal-fichas-efectivo
      // (2026-12-17). Mutuamente exclusivo con erpId en la práctica (cada entrada viene de
      // vincular UNA CxC o UNA ficha), pero no se valida a nivel de schema — lo hace el
      // servicio (setFichaEfectivoIds/setErpIds nunca escriben ambos en la misma entrada).
      fichaEfectivoId: { type: mongoose.Schema.Types.ObjectId, ref: 'FichaEfectivo', default: null },
      source:  { type: String, default: null },  // 'conciliacion-import' para bulk imports por Excel
      runId:   { type: String, default: null },  // ID único de la operación bulk (permite revert selectivo)
    }],
    default: [],
  },

  // Ficha física (ticket de depósito): folio del comprobante físico
  ficha:       { type: String, default: null },
  fichaBy:     { type: String, default: null },   // userId que registró la ficha
  fichaNombre: { type: String, default: null },   // nombre display del usuario
  fichaAt:     { type: Date,   default: null },
  fichaDriveFileId:      { type: String, default: null },
  fichaDriveWebViewLink: { type: String, default: null },
  fichaDriveMimeType:    { type: String, default: null },

  // Justificación manual (pedido explícito del usuario, 2026-12-22): nota de auditoría
  // libre para un retiro que YA es "conciliado" en Fase A (ver conciliacion-matching.pure.js,
  // `cand.retiro > 0` siempre da 'conciliado' sin mirar erpLinks/ficha) pero que no tiene
  // ninguna CxC ni ficha que lo respalde -- el equipo lo revisó contra sus registros físicos
  // y deja constancia de contra qué lo identificó. NO cambia `status` ni `resultado` de
  // ninguna manera: es puramente aditiva, igual que `ficha` pero sin implicar vínculo real.
  justificacionManual:        { type: String, default: null },
  justificacionManualBy:      { type: String, default: null },   // userId que la registró
  justificacionManualNombre:  { type: String, default: null },   // nombre display del usuario
  justificacionManualAt:      { type: Date,   default: null },

  // Ajuste de centavos (diseño acordado 2026-12-24, Engram #977; retomado
  // 2026-12-29): los contadores generan una póliza de ajuste DIARIA (cubre
  // varios movimientos) para diferencias por centavos que no requieren CxC/ficha
  // -- esa póliza es un asiento entre cuentas del mayor en CONTPAQ que NUNCA
  // toca el saldo de la CxC en Kore, así que erpDiferencia()/saldoErp jamás
  // reflejan la resolución por sí solos. Este subdocumento es el flag explícito
  // que lo marca -- sin esto, el movimiento reaparecería en 'diferencia' para
  // siempre. Lo lee el 3er override de `resultado` en conciliacion-real.service.js
  // (obtenerCruceConPolizas/obtenerCruceSinEstadoCuenta), mismo criterio que los
  // otros 2 overrides que ya viven ahí (downgrade por pólizas CONTPAQ, cap
  // incondicional sin estado de cuenta). Lo escribe bank.service.js#setAjusteCentavos
  // -- deliberadamente separado de generarAjusteCentavosExcel() (conciliacion-
  // ajuste-centavos.service.js): generar el borrador de la póliza NO implica que
  // ya esté contabilizada, así que no se marca `aplicado` automáticamente al
  // generar el Excel.
  ajusteCentavos: {
    type: {
      aplicado:    { type: Boolean, default: false },
      folioPoliza: { type: String,  default: null },
      monto:       { type: Number,  default: null },
      usuario: {
        userId: { type: String, default: null },
        nombre: { type: String, default: null },
      },
      fecha: { type: Date, default: null },
    },
    default: null,
  },

  // Timestamp INMUTABLE: se setea una sola vez, la primera vez que status pasa de
  // no_identificado a identificado (ver resolvePrimeraIdentificacion(), llamado desde
  // todos los call-sites que pueden hacer esa transición). NUNCA se sobreescribe ni se
  // limpia después — ni al desvincular una CxC, ni al revertir, ni al reclasificar.
  // null = sin dato (doc anterior al deploy de esta feature, o transicionado por el
  // motor histórico identificarAnterioresAMayo, excluido a propósito — ver ese archivo).
  primeraIdentificacionAt: { type: Date, default: null },
  primeraIdentificacionPor: {
    type: {
      userId: { type: String, default: null },
      nombre: { type: String, default: null },
    },
    default: null,
  },

  // Timestamp del ÚLTIMO cambio de status hecho por updateStatus() (override manual/admin) o
  // reclasifyMovements() (reclasificación masiva, bank.service.js). NO es un historial
  // completo — solo la marca de tiempo del último cambio — pensado para que
  // getCorteConciliacion() (bank-indicadores.service.js) pueda detectar, en un corte
  // histórico personalizado, que un movimiento tuvo un cambio de status DESPUÉS del cierre
  // elegido y por lo tanto su estatus reconstruido es una aproximación, no un hecho certero.
  // null = sin cambios registrados por estos 2 caminos todavía (doc preexistente al deploy
  // de esta feature, o nunca tocado por ellos).
  // reclasifyMovements() SÍ deja rastro en _changelog desde el 2026-10-15 (bug real: pisaba
  // un 'identificado' real sin dejar ningún registro de quién lo hizo) — updateStatus() sigue
  // sin tocar _changelog, queda fuera del alcance de ese fix.
  ultimoCambioStatusAt: { type: Date, default: null },

  // Dejó de leerse en bank-indicadores.service.js desde el cutoff de fecha (2026-08-17,
  // INDICADORES_DESDE) — el dashboard ahora filtra directo por `createdAt`, sin distinguir
  // histórico/nuevo. Campo conservado por compatibilidad con documentos existentes; pendiente
  // decidir si se remueve del todo junto con scripts/migrate-backlog-preexistente.js.
  backlogPreExistente: { type: Boolean, default: false },

  // Oculto por regla — el movimiento existe pero no aparece en vistas normales
  oculto: { type: Boolean, default: false, index: true },

  // Oculto solo para estos roles (regla 'ocultar' con ocultarRoles). Independiente de `oculto`.
  ocultoRoles: { type: [String], default: [] },

  // Auditoría
  uploadedBy: { type: String, default: null },
  isActive:   { type: Boolean, default: true, index: true },

  // Registro de cambios automáticos durante importación/enriquecimiento.
  // Cada entrada es inmutable: documenta qué se modificó, por qué capa y desde qué archivo.
  _changelog: {
    type: [{
      at:         { type: Date,   required: true },
      via:        { type: String, required: true },  // 'capa1e' | 'enrich-capa1a' | …
      campo:      { type: String, default: null },   // campo modificado, o null si son varios
      campos:     { type: [String], default: [] },   // lista de campos (para enriquecimientos)
      de:         { type: mongoose.Schema.Types.Mixed, default: null },
      a:          { type: mongoose.Schema.Types.Mixed, default: null },
      importFile: { type: String, default: null },
      runId:      { type: String, default: null },   // ID de la corrida bulk que generó este cambio (permite revert selectivo)
      revertedAt: { type: Date,   default: null },    // se marca al revertir, la entrada nunca se borra (rastro de auditoría)
    }],
    default: [],
  },

  // 2026-09-01 (pedido explícito del usuario) — historial de vinculación/desvinculación
  // de CxC contra este movimiento: antes de este campo, desvincular (updateErpIds/
  // setErpIds en bank.service.js) borraba la entrada de erpLinks[] sin dejar rastro —
  // la trazabilidad se perdía apenas alguien desvinculaba. Distinto de `_changelog`
  // (arriba, scopeado a import/enriquecimiento automático) y de ErpReversion
  // (erp_reversiones, colección aparte que guarda snapshots para poder "revertir la
  // reversión") — este es el registro PROPIO del movimiento, alimentado por los 3
  // caminos que tocan erpLinks: updateErpIds/setErpIds (manual) y erp-reversion.service.js
  // (avisos de Kore, que además siguen escribiendo su propio ErpReversion como ya
  // hacían). Entradas inmutables, nunca se borran ni editan.
  historialVinculacion: {
    type: [{
      at:         { type: Date,   required: true },
      accion:     { type: String, enum: ['vinculado', 'desvinculado', 'ajustado'], required: true },
      // erpId YA NO es required (arquitectura-erp-modal-fichas-efectivo, 2026-12-17): una
      // entrada trae erpId (CxC) O fichaEfectivoId (ficha de efectivo), nunca ambos — lo
      // exige el servicio (setErpIds/setFichaEfectivoIds), no el schema.
      erpId:      { type: String, default: null },
      fichaEfectivoId: { type: mongoose.Schema.Types.ObjectId, ref: 'FichaEfectivo', default: null },
      // 'manual' = updateErpIds/setErpIds (usuario con banks:erp:unlink o quien vinculó);
      // 'ficha-efectivo-manual' = updateFichaEfectivoIds/setFichaEfectivoIds (mismo criterio,
      // para vínculos de Ficha de efectivo en vez de CxC);
      // 'kore-reversion' = Kore avisó una reversión/cancelación (erp-reversion.service.js);
      // 'transferencia-caja-reversion' = reservado para un futuro registro de auditoría
      // cuando desvincular un erpId sintético CAJA-<koreId> revierte la CajaTransferencia
      // asociada (ver caja-transferencia-revert.service.js) — hoy esa reversión ocurre en
      // CajaTransferencia, no agrega una entrada propia acá todavía.
      origen:     { type: String, enum: ['manual', 'ficha-efectivo-manual', 'kore-reversion', 'transferencia-caja-reversion'], required: true },
      userId:     { type: String, default: null }, // null cuando origen es 'kore-reversion'
      userNombre: { type: String, default: null },
      motivo:     { type: String, default: null }, // ej. el motivo que mandó Kore en la reversión
      // El erpLink completo tal cual estaba ANTES de esta acción (para 'desvinculado'/
      // 'ajustado') o el link nuevo (para 'vinculado') — mismo espíritu que
      // erpLinkRemovido/erpLinkAjustado en ErpReversion.model.js.
      snapshot:   { type: mongoose.Schema.Types.Mixed, default: null },
    }],
    default: [],
  },

  // conciliacion-bancaria-estado-cuenta-real (Fase 2, 2026-12-08): eje de conciliación
  // SEPARADO de `status` — `status` nunca se toca por este flujo. Lo llena/limpia
  // conciliacion-real.service.js (Fase 4) una vez por línea de estado de cuenta real
  // matcheada (Capa A) a este movimiento. `estado===null` significa "nunca evaluado por
  // este flujo" (doc preexistente, o movimiento fuera del banco+mes de cualquier corrida).
  // Reemplazado completo (no acumulativo) en cada re-corrida del mismo banco+mes — ver
  // "Progressive Re-upload" en spec.md: la corrida más reciente siempre gana.
  conciliacionReal: {
    type: {
      // 'conciliado'   — Capa A matcheó Y (retiro, o diferencia===0 exacto Y TODAS las
      //                  CxC vinculadas en erpLinks[] tienen folioFiscal — facturado)
      // 'registrado'   — igual que 'conciliado' (retiro no aplica, diferencia===0,
      //                  identificado) pero AL MENOS UNA CxC vinculada no tiene
      //                  folioFiscal todavía (no facturado) — cruce con pólizas CONTPAQ
      //                  (Fase A, 2026-12-15, clasificador contable)
      // 'diferencia'   — Capa A matcheó pero diferencia!=0 (visible-no-conciliado,
      //                  "por conciliar" — el folioFiscal no rescata este caso)
      // 'ambiguo'      — Capa A encontró 2+ candidatos, o este movimiento fue reclamado
      //                  por 2+ líneas del estado de cuenta
      // 'sobra'        — este movimiento está en el banco+mes de la corrida pero ninguna
      //                  línea del estado de cuenta lo referencia ("extra en Numo")
      estado: {
        type:    String,
        enum:    ['conciliado', 'registrado', 'diferencia', 'ambiguo', 'sobra', null],
        default: null,
      },
      // true ÚNICAMENTE cuando estado==='conciliado'. Tolerancia $0 exacta (ver
      // erpDiferencia(mov)===0 en conciliacion-real.service.js) — MÁS ESTRICTA que
      // erpCuadra()/ERP_TOLERANCE=1.00, que sigue intacto para `identificado` en el resto
      // del sistema. NO confundir ambos criterios.
      conciliado:   { type: Boolean, default: false },
      conciliadoEn: { type: Date,    default: null },
      // Corrida (ConciliacionRealRun.runId) que dejó este resultado — permite revertir
      // selectivamente (mismo patrón que _changelog.runId/identificadoPor.runId).
      runId: { type: String, default: null },
      // Capa de match (bank-match.predicates.js#MATCH_LAYER) que resolvió esta línea
      // contra este movimiento — null cuando no hubo match (p. ej. 'sobra').
      capa: {
        type:    String,
        enum:    [...Object.values(MATCH_LAYER), null],
        default: null,
      },
      // Snapshot de erpDiferencia(mov) al momento de esta corrida (con signo).
      diferencia: { type: Number, default: null },
      // Índice(s) de la línea del estado de cuenta (ConciliacionRealRun.lineas[].idx) que
      // matcheó(ron) este movimiento — 1 elemento en el caso normal, 2+ cuando
      // estado==='ambiguo' por 2+ líneas reclamando el mismo movimiento, [] cuando no aplica
      // (p. ej. 'sobra'). Mismo patrón que ConciliacionRealRun.lineas[].movementIds (array,
      // default []) para el lado simétrico de esta misma relación.
      lineaIdx: { type: [Number], default: [] },
    },
    // Sin default propio a propósito: queda `undefined` hasta que conciliacion-real.service.js
    // evalúe este movimiento por primera vez (ver "Migration / Rollout" en design.md —
    // undefined se lee como "nunca evaluado", igual que los docs preexistentes al deploy).
  },
}, {
  timestamps: true,
  collection: 'bank_movements',
});

// Índice único sobre el hash — garantiza que el mismo movimiento no se duplique
bankMovementSchema.index({ hash:  1 }, { unique: true, sparse: true });
bankMovementSchema.index({ folio: 1 }, { unique: true, sparse: true });

// Índices compuestos para consultas comunes
bankMovementSchema.index({ banco: 1, fecha: -1 });
bankMovementSchema.index({ fecha: -1, banco: 1 });
bankMovementSchema.index({ numeroAutorizacion: 1, banco: 1 });
bankMovementSchema.index({ banco: 1, status: 1 });
bankMovementSchema.index({ banco: 1, categoria: 1 });
// 2026-12-02: este índice apoyaba la agregación de porCategoria en getCards() (bank.service.js),
// eliminada junto con la columna "Categoría"/el motor de reglas en el frontend (Conciliación
// Bancaria). Código de aplicación YA NO la usa — se deja el índice en su lugar (dropearlo es una
// migración aparte, no un cambio de código) por si otra consulta futura se beneficia del mismo
// par de campos; si nunca se reusa, candidato a eliminar en una limpieza de índices.
bankMovementSchema.index({ categoria: 1, isActive: 1 });
// Índices para el motor Match ERP
bankMovementSchema.index({ isActive: 1, status: 1, deposito: 1 });
bankMovementSchema.index({ 'identificadoPor.userId': 1 });
// Soporta bank-indicadores.service.js: promedio de tiempo de identificación.
bankMovementSchema.index({ status: 1, primeraIdentificacionAt: 1 });
// Soporta bank-indicadores.service.js tras el cutoff de fecha (2026-08-17): ambos pipelines
// (tiempo y backlog) ahora filtran status + createdAt >= INDICADORES_DESDE.
bankMovementSchema.index({ status: 1, createdAt: 1 });
bankMovementSchema.index({ erpIds: 1, isActive: 1 });
// (2026-12-31) Buscar el depósito por serie+folio ligado ($elemMatch en erpLinks,
// p. ej. cuentas-clientes) recorría la colección completa.
bankMovementSchema.index({ 'erpLinks.serie': 1, 'erpLinks.folioExterno': 1 });
bankMovementSchema.index({ fichaEfectivoIds: 1, isActive: 1 });
// Soporta getCorteConciliacion() (bank-indicadores.service.js): filtra `status` + `fecha` para
// `rezagados`/`identificadosEnPeriodo` — ninguno de los índices de arriba cubre `fecha` junto a
// `status` (son sobre `createdAt`/`primeraIdentificacionAt`, campos distintos). Agregado
// 2026-10-30 pensando en getCorteAntiguedadBacklog() (que en esa fecha agrupaba por `fecha`),
// pero esa función pasó a agrupar por `createdAt` el mismo día (ya cubierta por el índice
// `{status:1, createdAt:1}` de arriba) — este índice se queda porque getCorteConciliacion() SÍ
// lo necesita, no porque lo siga usando la de antigüedad.
bankMovementSchema.index({ status: 1, fecha: 1 });
// conciliacion-bancaria-estado-cuenta-real (Fase 2): soporta revertirCorrida() (Fase 4) —
// "traeme todos los movimientos que esta corrida tocó" sin escanear todo `banco`.
bankMovementSchema.index({ banco: 1, 'conciliacionReal.runId': 1 });

// Índice de texto para el buscador
bankMovementSchema.index({
  concepto:           'text',
  numeroAutorizacion: 'text',
  referenciaNumerica: 'text',
}, { default_language: 'spanish' });

module.exports = mongoose.model('BankMovement', bankMovementSchema);
