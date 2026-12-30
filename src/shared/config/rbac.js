'use strict';

/**
 * shared/config/rbac.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de control de acceso basado en roles y permisos (RBAC).
 *
 * Cómo agregar un nuevo rol:
 *   1. Añade una entrada en ROLES con su label y array de permissions.
 *   2. Listo — sin tocar ningún archivo de rutas.
 *
 * Cómo agregar un nuevo permiso:
 *   1. Define la constante en PERMISSIONS.
 *   2. Asígnala a los roles correspondientes en ROLES.
 *   3. Usa permit('nuevo:permiso') en la ruta que quieras proteger.
 *
 * Wildcard '*' en permissions concede acceso total (solo admin).
 */

// ── Alcance de visibilidad de movimientos (para roles restringidos) ───────────

/**
 * Define cómo ve los movimientos identificados un rol sin banks:config.
 * OWN  → solo los que él mismo identificó (identificadoPorUsuario = userId)
 * ALL  → todos los identificados, sin importar quién los identificó
 *
 * Asignar en la definición del rol como `movementScope`. Si un rol no declara
 * este campo, el comportamiento por defecto es OWN (retrocompatibilidad).
 */
const MOVEMENT_SCOPE = Object.freeze({
  OWN: 'own',
  ALL: 'all',
});

// ── Catálogo de permisos ──────────────────────────────────────────────────────

const PERMISSIONS = Object.freeze({
  // Banks — movimientos bancarios
  BANKS_READ:          'banks:read',
  BANKS_IMPORT:        'banks:import',
  BANKS_UPDATE:        'banks:update',
  BANKS_MOVEMENT_EDIT: 'banks:movement:edit',
  BANKS_MOVEMENT_CATEGORIA: 'banks:movement:categoria',
  BANKS_CONFIG:        'banks:config',
  BANKS_RULES:         'banks:rules',

  // Ver métricas de TODO el equipo en el dashboard de Cobranza (banks:indicadores), no solo
  // las propias — igual que banks:config, pero sin desbloquear el resto de lo que banks:config
  // permite (configurar bancos, reglas, etc.). Permiso nuevo, sin asignar a ningún rol todavía
  // — el usuario lo asigna por persona vía extraPermissions (pantalla Usuarios).
  BANKS_COBRANZA_ALL:  'banks:cobranza:all',

  // Ver TODOS los movimientos con status 'identificado' en la tabla de Bancos (scope ALL en
  // vez de OWN), sin tocar 'otros' (sigue bloqueado salvo banks:config) ni desbloquear el
  // resto de banks:config. Deliberadamente SEPARADO de BANKS_COBRANZA_ALL (decisión explícita
  // del usuario, 2026-09-30: "todo debe estar descentralizado") — alguien puede tener uno sin
  // el otro. Permiso nuevo, sin asignar a ningún rol todavía — se asigna por persona vía
  // extraPermissions (pantalla Usuarios), mismo mecanismo que BANKS_COBRANZA_ALL.
  BANKS_COBRANZA_IDENTIFICADOS_ALL: 'banks:cobranza:identificados:all',

  // Ver la columna "Categoría" de la tabla de movimientos y el botón "Reglas" (frontend,
  // banks.component.html). 2026-12-02: con Conciliación Bancaria (estatus 'nuevo'/'conciliado',
  // ver architecture_conciliacion_bancaria_nuevo_conciliado) la categorización manual deja de
  // ser necesaria — se oculta por defecto para que no se le siga dando uso, SIN atarlo a
  // role==='admin' (quien lo necesite durante la transición lo recibe vía extraPermissions,
  // igual que BANKS_COBRANZA_ALL). No reemplaza BANKS_MOVEMENT_CATEGORIA (edición inline) ni
  // BANKS_RULES (backend de banks/rules) — es solo visibilidad de UI, ambos permisos de abajo
  // siguen siendo los que protegen las rutas reales. Permiso nuevo, sin asignar a ningún rol.
  BANKS_CATEGORIZACION: 'banks:categorizacion',

  // Conciliación contra el estado de cuenta real (Fase 5, ver bank.routes.js
  // "Conciliación contra el estado de cuenta real" y conciliacion-real.service.js) — correr una
  // corrida, ver el historial/detalle, revertir y exportar no-matcheados. Permiso propio y
  // exclusivo (2026-12-15, mismo criterio que BANKS_SHOPIFY/BANKS_NETPAY/
  // BANKS_TRANSFERENCIAS_CAJA): sin asignar a ningún rol todavía, admin lo tiene por el
  // wildcard '*'. Se exige ADEMÁS de banks:import/banks:read/banks:admin en cada ruta (no los
  // reemplaza) — gatea la sección completa como un segundo candado, sin perder la distinción
  // fina ya existente entre correr/revertir/leer.
  BANKS_CONCILIACION_REAL: 'banks:conciliacion-real',

  // Catálogo de cuentas contables
  ACCOUNT_PLAN_READ:   'account-plan:read',
  ACCOUNT_PLAN_WRITE:  'account-plan:write',

  // Pólizas contables
  POLIZAS_READ:        'polizas:read',
  POLIZAS_WRITE:       'polizas:write',
  POLIZAS_ADMIN:       'polizas:admin',

  // Solicitudes de cobranza
  COLLECTIONS_READ:    'collections:read',
  COLLECTIONS_WRITE:   'collections:write',
  // Acceso de solo lectura, ACOTADO a solicitudes en status 'identificada' — para un rol
  // que necesita ver la bandeja de Solicitudes de Cobro sin poder gestionarla
  // (collections:write) ni ver pendientes/rechazadas/canceladas. 2026-09-15, pedido
  // explícito del usuario. Requiere SIEMPRE collections:read además (permit() en las
  // rutas exige ambos) — este permiso por sí solo no habilita nada. Con
  // collections:write, este permiso queda irrelevante (acceso completo gana).
  COLLECTIONS_READ_IDENTIFICADAS: 'collections:read:identificadas',

  // Ver métricas de TODO el equipo en el dashboard "Solicitudes de Cobro" (indicadores de
  // tiempo de identificación), no solo las propias. Reemplaza un chequeo que hoy está
  // hardcodeado a role==='admin' en _resolveScopeUserId (collection-request.routes.js) — con
  // este permiso, cualquier usuario puede desbloquearlo vía extraPermissions, sin depender de
  // tener el rol admin literal. Permiso nuevo, sin asignar a ningún rol todavía.
  COLLECTIONS_INDICADORES_ALL: 'collections:indicadores:all',

  // Integración ERP
  ERP_MANAGE:          'erp:manage',

  // Visor — CFDIs, comparaciones, discrepancias
  VISOR_READ:          'visor:read',
  VISOR_WRITE:         'visor:write',
  VISOR_SAT:           'visor:sat',
  VISOR_REPORTS:       'visor:reports',
  // Restringido — nadie más puede reabrir un mes ya cerrado sin este permiso explícito
  VISOR_CIERRE_MES_REVERTIR: 'visor:cierre-mes:revertir',

  // Google Drive
  DRIVE_READ:          'drive:read',
  DRIVE_IMPORT:        'drive:import',

  // Entidades fiscales
  ENTITIES_READ:       'entities:read',
  ENTITIES_WRITE:      'entities:write',   // acceso amplio heredado (también usado por schedule.js) — no confundir con los permisos finos de abajo
  ENTITIES_EDIT:       'entities:edit',    // crear/editar datos de la entidad (razón social, config de sync, activar/desactivar)
  ENTITIES_MESSAGE:    'entities:message', // enviar manualmente la alerta de credenciales SAT por correo

  // Administración de usuarios
  USERS_MANAGE:        'users:manage',

  // Operaciones exclusivas de administrador en bancos
  BANKS_ADMIN:         'banks:admin',

  // Ver movimientos ocultos-por-rol (regla 'ocultar' con ocultarRoles, ej. categoría
  // "SOLO COBRANZA" oculta para contabilidad), SIN el resto de banks:admin (CRUD de
  // reglas, operaciones de sync ERP-Kore, desvincular CxC, etc.). Permiso angosto
  // (2026-10-02, pedido explícito del usuario) para asignar por persona vía
  // extraPermissions sin regalar control operativo que no pidió.
  BANKS_OCULTAR_ROLES_BYPASS: 'banks:ocultar-roles:bypass',

  // Registro y eliminación de fichas bancarias (solo contabilidad y admin)
  BANKS_FICHA:         'banks:ficha',

  // Exportar movimientos a Excel (reporte personalizado y vista detalle)
  BANKS_EXPORT:        'banks:export',

  // Exportar movimientos de CUALQUIER usuario (sin restricción de identificadoPor).
  // Roles con este permiso ven todos los depósitos identificados, no solo los propios.
  // Úsalo para roles tipo "jefe de cobranza" que supervisan a su equipo.
  BANKS_EXPORT_ALL:    'banks:export:all',

  // Vincular CxC del ERP directamente a un movimiento bancario (sin flujo de cobro).
  // Permite al área de contabilidad registrar la conciliación sin generar un cobro.
  BANKS_ERP_LINK:      'banks:erp:link',

  // Aplicar cobro bancario desde el modal ERP (genera el recibo de pago en Kore).
  // Exclusivo del área de cobranza; contabilidad usa banks:erp:link en su lugar.
  BANKS_COBRO:         'banks:cobro',

  // Desvincular una CxC ya asociada a un movimiento bancario.
  // Restringido a admin — ningún otro rol puede eliminar una vinculación existente.
  BANKS_ERP_UNLINK:    'banks:erp:unlink',

  // Ver/buscar CxC pendientes del ERP desde el modal "Vincular CxC del ERP"
  // (GET /erp/cuentas-pendientes). Sin este permiso, ningún dato del ERP
  // (montos, folios, clientes) debe ser visible.
  BANKS_ERP_READ:       'banks:erp:read',

  // Usar el switch "Solo anticipos" del modal ERP (filtra por origen=anticipo).
  BANKS_ERP_ANTICIPOS:  'banks:erp:anticipos',

  // Desmarcar "Solo pendientes" en el modal ERP (ver TODAS las CxC, no solo las de saldo
  // pendiente) y usar el selector manual de abonos (ajustar a mano qué movimientos de Kore
  // componen el saldoPagado/saldoPagadoTotal). Permiso nuevo (2026-11-30, pedido explícito
  // del usuario), reemplaza el hardcode `hasRole('admin')` que tenía antes — sin asignar a
  // ningún otro rol todavía, admin lo tiene por el wildcard '*'.
  BANKS_ERP_SOLO_PENDIENTES: 'banks:erp:solo-pendientes',

  // Buscar CFDIs (colección cfdis, solo source='ERP') por serie-folio desde el
  // modal ERP. Permiso nuevo, sin asignar a ningún rol todavía — decisión
  // pendiente del usuario, admin lo tiene por el wildcard '*'.
  BANKS_CFDI_READ:      'banks:cfdi:read',

  // Buscar y vincular Fichas de efectivo (reportes-por-facturar, feature de Daniel) desde
  // el modal ERP (botón "Ficha de efectivo +"/panel de candidatas) — permiso propio y
  // exclusivo (2026-12-17, pedido explícito del usuario, mismo criterio que
  // BANKS_CFDI_READ/BANKS_TRANSFERENCIAS_CAJA): antes usaba banks:erp:read, que también
  // da acceso a todo lo demás del modal ajeno a este feature. Sin asignar a ningún rol
  // todavía, admin lo tiene por el wildcard '*'. Gatea solo la BÚSQUEDA/panel — los chips
  // de fichas YA vinculadas siguen visibles con banks:erp:read, sin cambios.
  BANKS_FICHA_EFECTIVO_BUSCAR: 'banks:ficha-efectivo:buscar',

  // Ver la bandeja de auditoría (bitácora, solo lectura) de reversiones de CxC aplicadas por
  // el webhook de Kore. Permiso nuevo, sin asignar a ningún rol todavía — mismo criterio que
  // BANKS_CFDI_READ: decisión pendiente del usuario, admin lo tiene por el wildcard '*'.
  BANKS_ERP_REVERSIONES: 'banks:erp:reversiones',

  // Transferencias entre cajas — matching de "Depósito en efectivo" huérfanos contra
  // transferencias internas de Kore (ver caja-transferencia-*.service.js). Permiso propio
  // y exclusivo (2026-09-03, pedido explícito del usuario): la sección todavía no debe ser
  // visible para nadie más que admin — sin asignar a contabilidad/cobranza todavía, admin
  // lo tiene por el wildcard '*'. Gatea el botón/panel completo (listar, bandeja,
  // sincronizar manual, confirmar match).
  BANKS_TRANSFERENCIAS_CAJA: 'banks:transferencias-caja',

  // Consulta en vivo de transacciones Netpay (GET /transactions/search de Kore,
  // ver netpay-transacciones.service.js) — Fase 1, solo consulta/trazabilidad,
  // sin persistencia ni matching contra BankMovement. Permiso propio y exclusivo
  // (2026-09-08, mismo criterio que BANKS_TRANSFERENCIAS_CAJA): la sección
  // todavía no debe ser visible para nadie más que admin — sin asignar a
  // contabilidad/cobranza todavía, admin lo tiene por el wildcard '*'. Gatea el
  // botón/panel completo de la sección Netpay.
  BANKS_NETPAY: 'banks:netpay',

  // Conciliación de payouts de Shopify Payments (ver banks/domains/erp/shopify-reporte.*) —
  // carga del CSV exportado, matching 1:1 contra BankMovement, resolución/rechazo manual.
  // Permiso propio y exclusivo (2026-12-10, mismo criterio que BANKS_NETPAY/
  // BANKS_TRANSFERENCIAS_CAJA): sin asignar a ningún rol todavía, admin lo tiene por el
  // wildcard '*'. Gatea el panel completo (carga, listado, candidatos, resolver, descartar,
  // eliminar, restaurar) y la fuente "Shopify" dentro de la pestaña Reportes.
  BANKS_SHOPIFY: 'banks:shopify',

  // Solicitudes de cobro Shopify Payments registradas DESDE Numo (bandeja propia,
  // independiente de collections:write/collections:read — spec.md "Permissions",
  // solicitud-cobro-numo-shopify, 2026-12-11). Dos permisos, mismo criterio de split que
  // banks:erp:link/cobro/unlink: WRITE es la acción rutinaria de mostrador (crear, ver
  // propias vía /mias, cancelar propia, prender revisionManual); CONFIRM es la única que
  // vincula de verdad un BankMovement (ver numo-collection-request.service.js#confirm) y la
  // única con visibilidad de TODA la bandeja (GET /, no solo /mias). Default: tienda -> solo
  // write; cobranza y contabilidad -> ambos; admin -> '*'.
  COLLECTIONS_SHOPIFY_WRITE:   'collections:shopify:write',
  COLLECTIONS_SHOPIFY_CONFIRM: 'collections:shopify:confirm',

  // Configuraciones Globales (runtime, ver global-config.service.js) — dos niveles a propósito,
  // mismo patrón que banks:erp:read/link/unlink. CONFIG_MANAGE: ver/crear secciones, ver
  // valores (secretos enmascarados), editar cualquier valor. CONFIG_SECRETS_REVEAL: además,
  // desenmascarar el valor real de un secreto puntual. Permisos nuevos, sin asignar a ningún
  // rol todavía — admin los tiene por el wildcard '*'.
  CONFIG_MANAGE:         'config:manage',
  CONFIG_SECRETS_REVEAL: 'config:secrets:reveal',

  // Panel de Tráfico del Sistema (ver src/system-monitor/) — requests/min, tasa de
  // error, tiempo de respuesta, salud de Mongo/Postgres, alerta de caída. Exclusivo
  // de admin por diseño (2026-09-24, pedido explícito del usuario) — sin asignar a
  // ningún otro rol, admin lo tiene por el wildcard '*', mismo criterio que
  // BANKS_TRANSFERENCIAS_CAJA/BANKS_NETPAY.
  SYSTEM_MONITOR_READ: 'system:monitor:read',

  // Monitor de pólizas (ver banks/domains/polizas/poliza-audit.*) — quién crea,
  // contabiliza, cancela, revierte y exporta. Exclusivo de admin (2026-10-15, pedido
  // explícito del usuario), mismo criterio que SYSTEM_MONITOR_READ: sin rol asignado.
  POLIZAS_AUDIT_READ:  'polizas:audit:read',

  // Reporte "Por facturar" (Reportes, ver banks/domains/reportes-por-facturar) —
  // permiso propio para asignar por rol (2026-10-23, pedido del usuario): solo
  // quien lo tenga puede ver la vista, generar, descargar y eliminar. Sin rol
  // asignado de inicio (admin lo tiene por '*'); se asigna desde Usuarios y Roles.
  REPORTES_POR_FACTURAR: 'reportes:por-facturar',

  // Fichas de efectivo (Reportes, 2026-11-04, ver reportes-por-facturar.fichas.js) —
  // efectivo de la caja del día por sucursal. Permiso propio que SOLO un administrador
  // puede dar o quitar (pedido del usuario): ver users/permisos-solo-admin.js. Sin rol
  // asignado de inicio (admin lo tiene por '*').
  REPORTES_FICHAS_EFECTIVO: 'reportes:fichas-efectivo',
  // Anexo de la ficha (detalle de cada venta, cliente, factura / global) — 2026-11-05:
  // solo administrador o quien tenga este permiso; también solo lo asigna el administrador.
  REPORTES_FICHAS_EFECTIVO_ANEXO: 'reportes:fichas-efectivo:anexo',
  // Botón "Ventas" de la ficha (2026-12-17, pedido del usuario: permiso propio): quitar ventas con su
  // motivo y agregar las quitadas a otra ficha. También solo lo asigna el administrador.
  REPORTES_FICHAS_EFECTIVO_VENTAS: 'reportes:fichas-efectivo:ventas',
  // Fuera de plazo (2026-12-17, pedido del usuario): ver la sección "Fuera de plazo" y autorizar (desbloquear)
  // las ventas retiradas que vencieron el periodo de Alertas de efectivo. También solo lo asigna el administrador.
  REPORTES_FICHAS_EFECTIVO_FUERA_PLAZO: 'reportes:fichas-efectivo:fuera-plazo',
  // Mover ventas de categoría en la ficha (2026-12-22, pedido del usuario): solo lo asigna el administrador.
  REPORTES_FICHAS_EFECTIVO_MOVER: 'reportes:fichas-efectivo:mover',
  // Mover ventas de una ficha guardada a otra de la misma sucursal (2026-12-28, pedido del usuario): solo lo
  // asigna el administrador.
  REPORTES_FICHAS_EFECTIVO_MOVER_FICHA: 'reportes:fichas-efectivo:mover-ficha',
  // Depósitos de cada ficha (2026-12-18, pedido del usuario): pestaña "Depósitos" con las fichas que tienen
  // movimientos de Bancos relacionados (folio en el campo Ficha o ligados) y cuánto cubren. Solo lo asigna el administrador.
  REPORTES_FICHAS_EFECTIVO_DEPOSITOS: 'reportes:fichas-efectivo:depositos',
  // Conciliar a mano una ficha a la que le falta o le sobra depósito (2026-12-30, pedido del usuario), con su
  // motivo. Solo lo asigna el administrador.
  REPORTES_FICHAS_EFECTIVO_CONCILIAR: 'reportes:fichas-efectivo:conciliar',

  // Cuentas y clientes (Reportes, 2026-12-10): rastro cuenta/CLABE/emisor → cliente y
  // sugerencias para los depósitos no identificados. Sin rol asignado de inicio (admin por '*').
  REPORTES_CUENTAS_CLIENTES: 'reportes:cuentas-clientes',

  // Sistema de Lealtad (ver src/loyalty/) — ocho permisos finos, cada uno gatea
  // SOLO su propia acción (openspec/changes/sistema-lealtad/specs/loyalty-permissions).
  // El split sigue el riesgo: trabajo rutinario de mostrador (crear, editar, acumular,
  // canjear) está separado de acciones que crean valor o cambian tarifa (ajustes,
  // cambio de nivel, configuración) — mismo criterio que banks:erp:link/cobro/unlink.
  // loyalty:read (2026-12-29, pedido explícito del usuario — separar responsabilidades): acotado
  // a LISTAR/ver tarjetas (GET /cards, /cards/:id, niveles, historial de cambios, catálogos de
  // apoyo). Antes también gateaba ver los movimientos de una tarjeta Y generar cualquier reporte —
  // ambos se separaron en permisos propios abajo. Roles que ya tenían loyalty:read en una base de
  // datos real NO reciben los nuevos automáticamente (seed.js solo hace bulkCreate con ON CONFLICT
  // DO NOTHING sobre la tabla de permisos; un rol ya existente conserva sus permisos actuales) —
  // hay que asignarlos a mano vía /users → Roles tras desplegar esto.
  LOYALTY_READ:            'loyalty:read',
  LOYALTY_TARJETAS_CREAR:  'loyalty:tarjetas:crear',
  LOYALTY_TARJETAS_EDITAR: 'loyalty:tarjetas:editar',
  LOYALTY_MOVIMIENTOS:     'loyalty:movimientos',
  // Ver el historial de movimientos de UNA tarjeta (2026-12-29) — GET /cards/:id/movimientos,
  // antes bajo loyalty:read. Distinto de LOYALTY_MOVIMIENTOS (ese es REGISTRAR acumulación/canje,
  // una acción de escritura; este es solo lectura del historial ya registrado).
  LOYALTY_MOVIMIENTOS_VER: 'loyalty:movimientos:ver',
  // Generar los reportes de Tuberos que NO son "Movimientos por centro" (2026-12-29): Movimientos,
  // Transacciones por tarjeta, Tarjetas, Saldos totales, Clientes con saldo 0, Puntos que se
  // vencieron. Antes bajo loyalty:read (GET /ledger/export y GET /cards?exportar=true).
  LOYALTY_REPORTES:        'loyalty:reportes',
  // Generar específicamente "Movimientos por centro" (2026-12-29) — permiso PROPIO y separado de
  // LOYALTY_REPORTES a propósito: un gerente de sucursal puede necesitar ver el detalle de SU
  // centro sin que eso implique acceso a los reportes de toda la empresa. Ruta propia
  // (GET /reportes/movimientos-por-centro, nunca GET /ledger/export) — mismo criterio que
  // LOYALTY_REPORTES_ANOMALIAS (su propia ruta /reportes/anomalias, nunca mezclada con el resto).
  LOYALTY_REPORTES_POR_CENTRO: 'loyalty:reportes:por-centro',
  // Ajustes discrecionales (crean/quitan valor) y cambio manual de nivel (cambia la
  // tarifa de acumulación) quedan exclusivos de admin — extendibles por persona vía
  // extraPermissions (pantalla Usuarios), nunca por rol completo.
  LOYALTY_AJUSTES:         'loyalty:ajustes',
  LOYALTY_TARJETAS_NIVEL:  'loyalty:tarjetas:nivel',
  LOYALTY_CONFIG:          'loyalty:config',
  // Migración de clientes legados ("Club Tuberos") — subir clientes.csv/puntos.pdf y
  // generar el concentrado de revisión (cruce por Tarjeta). Exclusivo de admin a
  // propósito (2026-10-19, mismo criterio que LOYALTY_AJUSTES/LOYALTY_CONFIG): es
  // lectura pura (ningún dato se escribe en base de datos todavía), pero expone datos
  // sensibles (teléfonos/saldos de TODA la cartera legada) sin acotar por rol. No se
  // asigna a contabilidad/cobranza/tienda.
  LOYALTY_IMPORTAR:        'loyalty:importar',

  // Auditoría de Lealtad (2026-11-13, pedido explícito del usuario) — pantalla de
  // concentrado que lee LoyaltySecurityEvent (eventos OTP: consulta pública y canje con
  // Kore), ventas fallidas y ventas canceladas con depósito. Permiso PROPIO y exclusivo
  // de admin a propósito (mismo criterio que LOYALTY_AJUSTES/LOYALTY_TARJETAS_NIVEL/
  // LOYALTY_IMPORTAR): expone teléfonos completos y patrones de intentos fallidos de
  // clientes reales, más sensible que el trabajo rutinario de mostrador — no se asigna a
  // contabilidad/cobranza/tienda. Admin lo tiene por el wildcard '*'; se extiende por
  // persona vía extraPermissions (pantalla Usuarios) si alguien más lo necesita.
  LOYALTY_AUDITORIA:       'loyalty:auditoria',

  // Pago de comisiones (2026-12-03, pedido explícito del usuario) — flujo nuevo que mezcla DOS
  // riesgos a la vez (acredita puntos Y libera efectivo real de caja sobre una venta), más
  // sensible que LOYALTY_MOVIMIENTOS (acumulación/canje rutinarios de mostrador). Mismo criterio
  // que LOYALTY_AJUSTES/LOYALTY_TARJETAS_NIVEL/LOYALTY_CONFIG/LOYALTY_AUDITORIA: exclusivo de
  // admin a propósito, NUNCA asignado a un rol completo — admin lo tiene por el wildcard '*'; se
  // extiende por persona vía extraPermissions (pantalla Usuarios) si alguien más lo necesita.
  LOYALTY_COMISIONES:      'loyalty:comisiones',

  // Reporte "Anomalías" (2026-12-21, pedido explícito del usuario, Reportes de Tuberos) — cruza
  // ledger + eventos de seguridad para señalar patrones de abuso, incluyendo de STAFF (ajustes
  // manuales desproporcionados). Permiso PROPIO, nunca loyalty:read (mismo criterio que
  // LOYALTY_AUDITORIA/LOYALTY_COMISIONES): expone patrones sensibles, exclusivo de admin a
  // propósito — se extiende por persona vía extraPermissions si alguien más lo necesita.
  LOYALTY_REPORTES_ANOMALIAS: 'loyalty:reportes:anomalias',

  // Kiosco de facturación (2026-10-26) — muestra el espacio "Kiosco de facturación" en
  // "Espacios de NUMO" y permite pedir el pase con el que se entra a su panel de
  // administración (ver shared/services/kiosco-pase.service.js). Solo abre la puerta:
  // lo que la persona puede hacer adentro lo decide el rol que tenga en el kiosco
  // (entra la primera vez como AUDITOR, solo ver). Sin rol asignado de inicio (admin lo
  // tiene por '*'); se asigna por persona o por rol desde Usuarios y Roles.
  KIOSCO_ADMIN:            'kiosco:admin',
});

// ── Roles y sus permisos ──────────────────────────────────────────────────────

const ROLES = Object.freeze({
  admin: {
    label:       'Administrador',
    permissions: ['*'],                // acceso total (incluye banks:admin y cualquier otro permiso)
  },

  contabilidad: {
    label: 'Contabilidad',
    // Nota: seed.js NO sincroniza permisos nuevos a roles que ya existen en Postgres —
    // tras desplegar BANKS_ERP_READ/BANKS_ERP_ANTICIPOS hay que asignarlos a mano vía
    // /users → Roles, o este rol queda con 403 en /erp/cuentas-pendientes.
    permissions: [
      PERMISSIONS.BANKS_READ,
      PERMISSIONS.BANKS_IMPORT,
      PERMISSIONS.BANKS_UPDATE,
      PERMISSIONS.BANKS_MOVEMENT_EDIT,
      PERMISSIONS.BANKS_MOVEMENT_CATEGORIA,
      PERMISSIONS.BANKS_CONFIG,
      PERMISSIONS.BANKS_RULES,
      PERMISSIONS.BANKS_FICHA,
      PERMISSIONS.BANKS_EXPORT,
      PERMISSIONS.BANKS_EXPORT_ALL,
      PERMISSIONS.BANKS_ERP_LINK,
      PERMISSIONS.BANKS_ERP_READ,
      PERMISSIONS.BANKS_ERP_ANTICIPOS,
      PERMISSIONS.ACCOUNT_PLAN_READ,
      PERMISSIONS.ACCOUNT_PLAN_WRITE,
      PERMISSIONS.POLIZAS_READ,
      PERMISSIONS.POLIZAS_WRITE,
      PERMISSIONS.COLLECTIONS_READ,
      PERMISSIONS.COLLECTIONS_WRITE,
      PERMISSIONS.ERP_MANAGE,
      PERMISSIONS.VISOR_READ,
      PERMISSIONS.VISOR_WRITE,
      PERMISSIONS.VISOR_SAT,
      PERMISSIONS.VISOR_REPORTS,
      PERMISSIONS.DRIVE_READ,
      PERMISSIONS.DRIVE_IMPORT,
      PERMISSIONS.ENTITIES_READ,
      // Lealtad — trabajo rutinario (sistema-lealtad/specs/loyalty-permissions: Default
      // Role Assignment). ajustes/tarjetas:nivel/config quedan exclusivos de admin.
      PERMISSIONS.LOYALTY_READ,
      PERMISSIONS.LOYALTY_TARJETAS_CREAR,
      PERMISSIONS.LOYALTY_TARJETAS_EDITAR,
      PERMISSIONS.LOYALTY_MOVIMIENTOS,
      // Separación de responsabilidades (2026-12-29, pedido explícito del usuario): ver
      // movimientos de una tarjeta y generar reportes eran parte de loyalty:read, ahora
      // permisos propios — se agregan acá para no quitarle alcance a este rol de base.
      PERMISSIONS.LOYALTY_MOVIMIENTOS_VER,
      PERMISSIONS.LOYALTY_REPORTES,
      // solicitud-cobro-numo-shopify (2026-12-11): ambos permisos del feature — spec.md
      // "Permissions" default role grants.
      PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE,
      PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM,
    ],
  },

  cobranza: {
    label: 'Cobranza',
    movementScope: MOVEMENT_SCOPE.OWN, // cambia a ALL para ver todos los identificados
    // Nota: seed.js NO sincroniza permisos nuevos a roles que ya existen en Postgres —
    // tras desplegar BANKS_ERP_READ/BANKS_ERP_ANTICIPOS hay que asignarlos a mano vía
    // /users → Roles, o este rol queda con 403 en /erp/cuentas-pendientes.
    permissions: [
      PERMISSIONS.BANKS_READ,
      PERMISSIONS.BANKS_UPDATE,        // puede cambiar estado de movimientos
      PERMISSIONS.BANKS_EXPORT,        // puede exportar Excel (con vista restringida)
      PERMISSIONS.BANKS_FICHA,         // puede identificar movimientos a partir de una ficha
      // PERMISSIONS.BANKS_COBRO,         // aplica cobros desde el modal ERP (genera recibo en Kore)
      PERMISSIONS.BANKS_ERP_LINK,
      PERMISSIONS.BANKS_ERP_READ,
      PERMISSIONS.BANKS_ERP_ANTICIPOS,
      PERMISSIONS.COLLECTIONS_READ,
      PERMISSIONS.COLLECTIONS_WRITE,
      // Lealtad — trabajo rutinario (sistema-lealtad/specs/loyalty-permissions: Default
      // Role Assignment). ajustes/tarjetas:nivel/config quedan exclusivos de admin.
      PERMISSIONS.LOYALTY_READ,
      PERMISSIONS.LOYALTY_TARJETAS_CREAR,
      PERMISSIONS.LOYALTY_TARJETAS_EDITAR,
      PERMISSIONS.LOYALTY_MOVIMIENTOS,
      // Separación de responsabilidades (2026-12-29, pedido explícito del usuario): ver
      // movimientos de una tarjeta y generar reportes eran parte de loyalty:read, ahora
      // permisos propios — se agregan acá para no quitarle alcance a este rol de base.
      PERMISSIONS.LOYALTY_MOVIMIENTOS_VER,
      PERMISSIONS.LOYALTY_REPORTES,
      // solicitud-cobro-numo-shopify (2026-12-11): ambos permisos del feature — spec.md
      // "Permissions" default role grants.
      PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE,
      PERMISSIONS.COLLECTIONS_SHOPIFY_CONFIRM,
    ],
  },

  tienda: {
    label: 'Tienda',
    permissions: [
      PERMISSIONS.ACCOUNT_PLAN_READ,
      PERMISSIONS.VISOR_READ,
      PERMISSIONS.COLLECTIONS_READ,
      // solicitud-cobro-numo-shopify (2026-12-11): solo WRITE (crear, ver propias, cancelar
      // propia, prender el flag) — spec.md "Store role creates, cannot confirm". Nunca CONFIRM.
      PERMISSIONS.COLLECTIONS_SHOPIFY_WRITE,
    ],
  },
});

// ── Helpers ───────────────────────────────────────────────────────────────────

/**
 * Devuelve true si el rol tiene el permiso indicado.
 * Roles con wildcard '*' siempre devuelven true.
 * @param {string} role
 * @param {string} permission
 * @returns {boolean}
 */
function hasPermission(role, permission) {
  const roleConfig = ROLES[role];
  if (!roleConfig) return false;
  const { permissions } = roleConfig;
  return permissions.includes('*') || permissions.includes(permission);
}

/**
 * Devuelve true si el rol tiene TODOS los permisos indicados.
 * @param {string} role
 * @param {string[]} permissions
 * @returns {boolean}
 */
function hasAllPermissions(role, permissions) {
  return permissions.every((p) => hasPermission(role, p));
}

/**
 * Lista todos los roles disponibles (sin exponer permisos internos).
 * @returns {{ value: string, label: string }[]}
 */
function listRoles() {
  return Object.entries(ROLES).map(([value, { label }]) => ({ value, label }));
}

/**
 * Lista todos los roles con sus permisos (para la interfaz de administración).
 * @returns {{ value: string, label: string, permissions: string[] }[]}
 */
function listRolesWithPermissions() {
  return Object.entries(ROLES).map(([value, { label, permissions }]) => ({
    value,
    label,
    permissions: [...permissions],
  }));
}

/**
 * Devuelve el alcance de visibilidad de movimientos para un rol restringido.
 * Roles sin `movementScope` definido usan OWN como comportamiento por defecto.
 * @param {string} role
 * @returns {'own' | 'all'}
 */
function getMovementScope(role) {
  return ROLES[role]?.movementScope ?? MOVEMENT_SCOPE.OWN;
}

module.exports = {
  PERMISSIONS,
  ROLES,
  MOVEMENT_SCOPE,
  hasPermission,
  hasAllPermissions,
  listRoles,
  listRolesWithPermissions,
  getMovementScope,
};
