'use strict';

/**
 * shared/models/postgres/LoyaltyCard.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Sistema de Lealtad — tarjeta de puntos identificada por teléfono (D1: el
 * teléfono es la única llave de identidad; la UI la sigue llamando "tarjeta").
 * Ver openspec/changes/sistema-lealtad/design.md "Data Model".
 */

const { DataTypes } = require('sequelize');
const { sequelize } = require('../../../config/database.postgres');

const LoyaltyCard = sequelize.define('LoyaltyCard', {
  // UUID (2026-10-29, pedido explícito del usuario, confirmado sin datos reales en ningún
  // ambiente todavía) — ver migración idempotente en shared/models/postgres/index.js, que
  // recrea esta tabla y sus 3 FKs entrantes desde cero si encuentra el tipo viejo (integer) y
  // las 4 tablas relacionadas vacías.
  id: {
    type:         DataTypes.UUID,
    primaryKey:   true,
    defaultValue: DataTypes.UUIDV4,
  },
  telefono: {
    type:      DataTypes.STRING(10),
    allowNull: false,
    unique:    true,
    validate:  { is: /^\d{10}$/ },
    comment:   'Única llave de identidad de la tarjeta (D1). 10 dígitos, sin lada ni símbolos.',
  },
  nipHash: {
    type:      DataTypes.STRING(100),
    allowNull: false,
    comment:   'Hash bcrypt del NIP (D6). El texto plano nunca se persiste.',
  },
  nombre: {
    type:      DataTypes.STRING(200),
    allowNull: false,
    comment:   'Nombre del cliente dueño de la tarjeta.',
  },
  nivel: {
    type:         DataTypes.STRING(10),
    allowNull:    false,
    defaultValue: 'Bronce',
    // 2026-11-17: se quitó el `isIn` estático que vivía acá (candado duplicado del catálogo
    // dinámico). Kore gestiona el catálogo completo de niveles y puede agregar nombres nuevos en
    // cualquier momento (ej. "Esmeralda") — un array fijo en el modelo queda desincronizado tarde
    // o temprano y rompe altas/cambios de nivel válidos con SequelizeValidationError, como ya pasó.
    // ÚNICA fuente de verdad: LoyaltyKoreNivel (catálogo real) vía
    // loyalty-card.service.js#nivelEsValido(), que ya se consulta antes de cualquier
    // .create()/.update() que toque este campo. No volver a agregar un isIn fijo acá.
    comment:      'Nivel actual de la tarjeta (D2: STRING, no ENUM — ver rationale en design.md). Validado contra el catálogo dinámico LoyaltyKoreNivel, no acá.',
  },
  saldoPuntos: {
    type:         DataTypes.DECIMAL(12, 2),
    allowNull:    false,
    defaultValue: 0,
    comment:      'Saldo denormalizado de puntos. Puede quedar negativo si PERMITIR_SALDO_NEGATIVO_CANJE está activo (2026-11-20) — el CHECK >= 0 (D4) se eliminó a propósito, el control es 100% de la app (ver loyalty-kore-venta.service.js).',
  },
  activa: {
    type:         DataTypes.BOOLEAN,
    allowNull:    false,
    defaultValue: true,
  },
  nipIntentosFallidos: {
    type:         DataTypes.INTEGER,
    allowNull:    false,
    defaultValue: 0,
    comment:      'Contador de intentos fallidos consecutivos del NIP en la consulta pública (D7).',
  },
  nipBloqueadoHasta: {
    type:      DataTypes.DATE,
    allowNull: true,
    comment:   'Bloqueo temporal tras 5 intentos fallidos (D7): 15 min desde el 5to fallo.',
  },
  recuperacionCodigoHash: {
    type:      DataTypes.STRING(100),
    allowNull: true,
    comment:   'Hash bcrypt del código de verificación de 6 dígitos (recuperación de NIP en 2 pasos). El texto plano nunca se persiste. Null cuando no hay recuperación en curso.',
  },
  recuperacionExpiraEn: {
    type:      DataTypes.DATE,
    allowNull: true,
    comment:   'Vencimiento del código de recuperación (10 min desde que se solicitó).',
  },
  recuperacionIntentosFallidos: {
    type:         DataTypes.INTEGER,
    allowNull:    false,
    defaultValue: 0,
    comment:      'Contador de intentos fallidos consecutivos del código de recuperación. Independiente del contador de NIP.',
  },
  recuperacionBloqueadaHasta: {
    type:      DataTypes.DATE,
    allowNull: true,
    comment:   'Bloqueo temporal tras 5 intentos fallidos del código de recuperación: 15 min desde el 5to fallo.',
  },
  // ── Backoff incremental al REGENERAR el código (2026-12-02, pedido explícito del usuario) ──────
  // Distinto de recuperacionIntentosFallidos/recuperacionBloqueadaHasta (ESE es el lockout por
  // ADIVINAR mal el código, ya existente) — este es el lockout por pedir un código NUEVO muchas
  // veces seguidas, que antes no tenía ningún freno (y de paso, pedir un código nuevo borraba
  // cualquier lockout existente de recuperacionBloqueadaHasta — ver solicitarCodigo() en
  // loyalty-recovery.service.js, bug real cerrado junto con este feature).
  recuperacionSolicitudesContador: {
    type:         DataTypes.INTEGER,
    allowNull:    false,
    defaultValue: 0,
    comment:      'Solicitudes de código consecutivas en la ventana activa (ver recuperacionUltimaSolicitudEn) — reset perezoso tras 24h sin solicitudes, mismo criterio de lectura que consultaCodigoMesContador.',
  },
  recuperacionUltimaSolicitudEn: {
    type:      DataTypes.DATE,
    allowNull: true,
    comment:   'Timestamp de la última solicitud de código real (no de un intento bloqueado por backoff). Si pasaron más de 24h, recuperacionSolicitudesContador se trata como 0 sin importar su valor guardado.',
  },
  createdById: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  createdByNombre: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  updatedById: {
    type:      DataTypes.STRING(200),
    allowNull: true,
    comment:   'Quién hizo la última edición de teléfono/nombre/activa. Alcanza con quién/cuándo (decisión confirmada, ver design.md), sin tabla de historial completo.',
  },
  updatedByNombre: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  // ── Match de clientes con Kore (monedero externo), ver kore-match/ ─────────
  tarjetaLegada: {
    // STRING(50), no 20: `normalizarTarjeta()` devuelve valores cortos (numéricos o "CF-####")
    // para el formato esperado, pero su propio fallback documentado preserva tal cual cualquier
    // Tarjeta que no matchee ninguno de los dos patrones ("nunca se descartan") — un valor de
    // origen inesperadamente largo no debe tronar el import. Ensanchado 2026-10-23 junto con el
    // resto de columnas de enriquecimiento, mismo incidente real (ver numExterior más abajo).
    type:      DataTypes.STRING(50),
    allowNull: true,
    comment:   'Número de Tarjeta del CSV legado ("Club Tuberos"), normalizado con normalizarTarjeta() — llave de cruce contra el `monedero` de Kore (GET /clientes/monedero). Null para tarjetas creadas sin ese dato (gap histórico ya corregido en el import).',
  },
  koreClienteId: {
    type:      DataTypes.STRING(50),
    allowNull: true,
    comment:   'Id interno de Kore (GET /clientes/monedero → Data.clientes[].id), tal cual, nunca reconstruido — mismo criterio que erpId en Solicitudes de Cobro. Null hasta que el match de kore-match/ encuentra una coincidencia.',
  },
  koreMonedero: {
    // STRING(50), no 20 — mismo margen de seguridad que tarjetaLegada (ensanchado 2026-10-23),
    // aunque el `monedero` real de Kore observado hasta ahora siempre es corto.
    type:      DataTypes.STRING(50),
    allowNull: true,
    comment:   'monedero de Kore tal cual (solo auditoría/trazabilidad del match — nunca se usa para lógica de negocio).',
  },
  // Vendedor asociado al cliente (2026-12-04, pedido explícito del usuario) — dos fuentes posibles,
  // nunca en conflicto porque escriben el mismo par de columnas: 1) el webhook `POST
  // /api/loyalty/kore/clientes` (campo opcional `vendedor: {id, nombre}`, ver
  // loyalty-kore-cliente.service.js), "último valor gana" igual que nivel/tarjetaLegada; 2) el
  // import de `reporteClientesPorVendedor.xlsx` (columna "Vendedor", hasta ahora descartada — ver
  // loyalty-import.parser.js), que solo trae el NOMBRE (nunca un id), y solo ENRIQUECE
  // `vendedorNombre` si viene vacío (nunca pisa un valor real ya cargado por el webhook).
  // Ambas opcionales a propósito: ya existen tarjetas reales sin este dato.
  vendedorId: {
    type:      DataTypes.STRING(50),
    allowNull: true,
    comment:   'Id del vendedor en Kore, tal cual (nunca reconstruido) — mismo criterio que koreClienteId. Solo lo trae el webhook de catálogo; el import de Excel no tiene id, solo nombre.',
  },
  vendedorNombre: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  // Apellidos (2026-10-23) — enfoque ADITIVO: `nombre` sigue siendo el combinado "Nombre
  // Apellidos" que usa TODO el sistema (listados/NIP/WhatsApp/búsqueda/Excel/kore-match), esta
  // columna es solo para granularidad estructurada (ej. reportes, alta/edición manual). Visible
  // por defaultScope (no PII más sensible que `nombre`, que ya es visible).
  apellidos: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  // ── Enriquecimiento del import de clientes.csv (2026-10-23) — registro histórico simple, nunca
  // usado para lógica de negocio (nivel/puntos/identidad siguen siendo teléfono+categoría). Ver
  // loyalty-import.parser.js para las columnas reales del CSV.
  apodo: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  sexo: {
    // STRING(50), no 20 — ensanchado 2026-10-23 (ver numExterior más abajo), por si el CSV trae
    // un valor largo ("Prefiero no decir", etc.) en vez de M/F.
    type:      DataTypes.STRING(50),
    allowNull: true,
  },
  // STRING y no DATEONLY a propósito: el formato real de "Fecha nacimiento" en clientes.csv no
  // está confirmado consistente (ver loyalty-import.parser.js, que tampoco la parsea) — persistir
  // el texto crudo evita introducir un bug de parseo de fecha sobre un dato que hoy es solo
  // historial, nunca usado para lógica de negocio.
  fechaNacimiento: {
    // STRING(50), no 20 — mismo criterio: texto crudo sin formato garantizado, ensanchado
    // 2026-10-23 junto con numExterior tras el incidente real de import.
    type:      DataTypes.STRING(50),
    allowNull: true,
  },
  // Catálogo configurable (Configuraciones Globales, sección `lealtad`, clave ESPECIALIDADES) —
  // el valor del CSV se persiste tal cual, sin validar contra el catálogo (ver
  // loyalty-import.service.js). El catálogo es de referencia, no bloqueante.
  especialidades: {
    type:      DataTypes.STRING(300),
    allowNull: true,
  },
  sucursal: {
    type:      DataTypes.STRING(100),
    allowNull: true,
  },
  calle: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  // STRING(100), no 20 — INCIDENTE REAL 2026-10-23: cliente con Num exterior "CASA 13
  // CONDOMINIO 26" (21 caracteres) reventó el import con VARCHAR(20) ("el valor es demasiado
  // largo para el tipo character varying(20)"). Las direcciones reales de este CSV mezclan
  // casa/condominio/manzana en este campo, no son solo un número de puerta.
  numExterior: {
    type:      DataTypes.STRING(100),
    allowNull: true,
  },
  numInterior: {
    // Mismo criterio que numExterior — ensanchado preventivamente, mismo patrón de datos.
    type:      DataTypes.STRING(100),
    allowNull: true,
  },
  colonia: {
    type:      DataTypes.STRING(150),
    allowNull: true,
  },
  municipio: {
    type:      DataTypes.STRING(150),
    allowNull: true,
  },
  estado: {
    type:      DataTypes.STRING(100),
    allowNull: true,
  },
  cp: {
    type:      DataTypes.STRING(10),
    allowNull: true,
  },
  comentarios: {
    type:      DataTypes.TEXT,
    allowNull: true,
  },
  // Foto del cliente (2026-10-29) — tomada con la cámara del dispositivo del staff al crear o
  // editar la tarjeta, 100% capturada en Numo (nunca viene de Kore). Mismo patrón que
  // BankMovement.fichaDriveWebViewLink: el binario vive en Google Drive (ver
  // drive-loyalty-foto.service.js), acá solo se guarda el link devuelto por Drive.
  fotoUrl: {
    type:      DataTypes.STRING,
    allowNull: true,
  },
  // Bug real corregido (2026-10-29): `fotoUrl` es el `webViewLink` de Drive — un link a la PÁGINA
  // VISOR, nunca embebible en un `<img src>`. Estas dos columnas nuevas permiten descargar el
  // binario real vía GET /cards/:id/foto (ver loyalty-card.service.js#obtenerFoto,
  // drive-loyalty-foto.service.js#descargarFotoCliente) y servirlo con el Content-Type correcto —
  // mismo patrón que BankMovement.fichaDriveFileId/fichaDriveMimeType. `fotoUrl` se deja tal cual,
  // sigue sirviendo como link "Abrir en Drive" para ver el archivo en tamaño completo.
  fotoDriveFileId: {
    type:      DataTypes.STRING,
    allowNull: true,
  },
  fotoMimeType: {
    type:      DataTypes.STRING(100),
    allowNull: true,
    comment:   'Mimetype real del archivo subido (ej. image/png), persistido en el upload — mismo criterio que BankMovement.fichaDriveMimeType, para no tener que inferirlo al servir el binario.',
  },
  // Revisión pendiente de altas creadas por el webhook de catálogo de clientes de Kore
  // (2026-10-29) — `_procesarAlta` marca `revisionPendiente: true` SOLO en el camino de creación
  // (nunca en el de actualización), para que staff confirme/complete el registro a mano. Ver
  // loyalty-card.service.js#listarPendientesRevisionKore/marcarRevisada.
  revisionPendiente: {
    type:         DataTypes.BOOLEAN,
    allowNull:    false,
    defaultValue: false,
  },
  revisadoPorId: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  revisadoPorNombre: {
    type:      DataTypes.STRING(200),
    allowNull: true,
  },
  revisadoAt: {
    type:      DataTypes.DATE,
    allowNull: true,
  },
  // ── Sesión corta post-código + email de contacto + contadores (2026-11-09, consulta pública) ──
  // Tras confirmar el código OTP (ver loyalty-recovery.service.js#confirmarCodigoConsulta), se
  // habilita un token de sesión que permite "ver de nuevo" el saldo unas pocas veces sin pedir un
  // código nuevo — nunca el código OTP en sí (ese ya se consume al confirmar).
  consultaSesionTokenHash: {
    type:      DataTypes.STRING(100),
    allowNull: true,
    comment:   'Hash SHA-256 (hex) del token de sesión de consulta — alta entropía (32 bytes random), no bcrypt (ver nip.util.js). Null cuando no hay sesión vigente.',
  },
  consultaSesionUsosRestantes: {
    type:      DataTypes.INTEGER,
    allowNull: true,
    comment:   'Vistas restantes sin pedir código nuevo (arranca en 3 al confirmar el código; la vista del propio código no cuenta contra este número). Null cuando no hay sesión vigente.',
  },
  consultaSesionExpiraEn: {
    type:      DataTypes.DATE,
    allowNull: true,
    comment:   'Vencimiento de la sesión de consulta (15 min desde que se confirmó el código).',
  },
  emailContacto: {
    type:      DataTypes.STRING(200),
    allowNull: true,
    comment:   'Email que el cliente deja desde la consulta pública para contacto futuro. Sin flujo de verificación — se persiste tal cual, validado solo en formato.',
  },
  // Fecha de nacimiento CERTIFICADA por el propio cliente desde la consulta pública (2026-11-23,
  // pedido explícito del usuario) — columna NUEVA, deliberadamente separada de `fechaNacimiento`
  // (legado, STRING(50) sin formato garantizado, importado de clientes.csv, ver comentario
  // arriba): mezclar ambas perdería la garantía de que ESTA es una fecha real, validada, con fin
  // operativo (ej. promociones de cumpleaños). DATEONLY real (no texto libre) — formato
  // "YYYY-MM-DD", validado en guardarFechaNacimientoConsulta (loyalty-recovery.service.js): fecha
  // real, no futura, no mayor a ~120 años. Visible en el defaultScope (a diferencia del campo
  // legado): es un dato que el cliente certifica él mismo, mismo criterio que emailContacto.
  fechaNacimientoCliente: {
    type:      DataTypes.DATEONLY,
    allowNull: true,
    comment:   'Fecha de nacimiento certificada por el propio cliente desde la consulta pública (2026-11-23) — distinta de fechaNacimiento (legado, texto libre sin formato garantizado). Validada (fecha real, no futura, no > ~120 años) en guardarFechaNacimientoConsulta.',
  },
  ultimaConsultaAt: {
    type:      DataTypes.DATE,
    allowNull: true,
    comment:   'Timestamp de la vista de saldo más reciente (vía código o vía sesión) en la consulta pública.',
  },
  totalConsultas: {
    type:         DataTypes.INTEGER,
    allowNull:    false,
    defaultValue: 0,
    comment:      'Contador histórico de vistas de saldo en la consulta pública — nunca decrementa, independiente de consultaSesionUsosRestantes.',
  },
  // ── Límite mensual de consultas CON CÓDIGO (2026-11-09, pedido explícito del usuario) ──
  // Blindaje adicional sobre la consulta pública: cuántos ciclos de código (solicitarCodigo +
  // confirmarCodigoConsulta exitoso) lleva ESTA tarjeta en el mes vigente — tope configurable en
  // Configuración de Tuberos (CONSULTA_CODIGO_MAX_MES, ver loyalty-config.service.js). NO cuenta
  // las vistas de sesión (consultaSesionUsosRestantes) — esas son parte del mismo ciclo ya contado.
  consultaCodigoMesPeriodo: {
    type:      DataTypes.STRING(7),
    allowNull: true,
    comment:   'Período "YYYY-MM" (zona America/Mexico_City) al que corresponde consultaCodigoMesContador. Null = nunca se usó este mecanismo.',
  },
  consultaCodigoMesContador: {
    type:         DataTypes.INTEGER,
    allowNull:    false,
    defaultValue: 0,
    comment:      'Ciclos de código exitosos en el período consultaCodigoMesPeriodo. Se reinicia solo (lectura perezosa) cuando el mes actual ya no coincide con el período guardado.',
  },
  // ── Código de autorización de canje de puntos en venta (2026-11-13, webhook Kore) ──────────
  // Columnas PROPIAS, separadas de recuperacionCodigoHash/consultaSesionTokenHash — un cliente
  // puede tener una consulta pública en curso (desde su casa) al mismo tiempo que un cajero le
  // dispara un canje en caja, sin que un flujo pise al otro. A diferencia de la consulta pública
  // (que abre una sesión de varios usos), este código es de UN SOLO USO, consumido de inmediato
  // al validarse con éxito — ver loyalty-kore-canje.service.js.
  canjeCodigoHash: {
    type:      DataTypes.STRING(100),
    allowNull: true,
    comment:   'Hash bcrypt del código de autorización de canje (6 dígitos). El texto plano nunca se persiste. Null cuando no hay canje en curso.',
  },
  canjeCodigoExpiraEn: {
    type:      DataTypes.DATE,
    allowNull: true,
    comment:   'Vencimiento del código de canje — minutos configurables, ver loyalty-config.service.js#obtenerCanjeCodigoVigenciaMin (default 5).',
  },
  canjeIntentosFallidos: {
    type:         DataTypes.INTEGER,
    allowNull:    false,
    defaultValue: 0,
    comment:      'Contador de intentos fallidos consecutivos del código de canje. Independiente del contador de recuperación/NIP.',
  },
  canjeBloqueadaHasta: {
    type:      DataTypes.DATE,
    allowNull: true,
    comment:   'Bloqueo temporal tras 5 intentos fallidos del código de canje: 15 min desde el 5to fallo.',
  },
}, {
  tableName:   'loyalty_cards',
  underscored: true,
  defaultScope: {
    // CRÍTICO (hallazgo de revisión 2026-10-23): `loyalty-card.service.js#listar/obtener` —
    // detrás de `GET /cards`/`GET /cards/:id`, permiso `loyalty:read` que tienen contabilidad y
    // cobranza como trabajo rutinario — no aplicaba NINGÚN whitelist de columnas. Antes del
    // enriquecimiento del import (2026-10-23) eso exponía solo teléfono/nombre/saldo/nivel; con
    // las 13 columnas nuevas hubiera expuesto fecha de nacimiento y domicilio completo a esos
    // roles sin querer. Se excluyen acá, a nivel de modelo, para que CUALQUIER lectura futura que
    // no pase explícitamente por un scope quede protegida por default (fail-safe), no solo las dos
    // rutas ya conocidas. `especialidades`/`sucursal` quedan visibles — son dato de catálogo/
    // negocio, no PII sensible.
    attributes: {
      exclude: [
        'nipHash', 'recuperacionCodigoHash', 'consultaSesionTokenHash', 'canjeCodigoHash',
        'apodo', 'sexo', 'fechaNacimiento', 'calle', 'numExterior', 'numInterior',
        'colonia', 'municipio', 'estado', 'cp', 'comentarios',
      ],
    },
  },
  scopes: {
    withNipHash: {
      attributes: { include: ['nipHash'] },
    },
    withRecuperacionCodigoHash: {
      attributes: { include: ['recuperacionCodigoHash'] },
    },
    withConsultaSesionTokenHash: {
      attributes: { include: ['consultaSesionTokenHash'] },
    },
    withCanjeCodigoHash: {
      attributes: { include: ['canjeCodigoHash'] },
    },
    // Uso interno del propio dominio loyalty (ej. backfill de enriquecimiento en
    // loyalty-import-apply.service.js) — nunca para servir una respuesta HTTP directa.
    withDatosPersonales: {
      attributes: {
        include: [
          'apodo', 'sexo', 'fechaNacimiento', 'calle', 'numExterior', 'numInterior',
          'colonia', 'municipio', 'estado', 'cp', 'comentarios',
        ],
      },
    },
  },
});

module.exports = LoyaltyCard;
