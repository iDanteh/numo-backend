'use strict';

/**
 * loyalty/scripts/seed-lealtad.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Seed idempotente del Sistema de Lealtad. Dos piezas, ambas seguras de
 * correr múltiples veces:
 *
 *   1. ConfigSection 'lealtad' en Configuraciones Globales — se asegura que
 *      EXISTA (findOrCreate), igual que `seed-global-config-banks.js`. A
 *      propósito NO siembra `PORCENTAJE_BRONCE/PLATA/ORO`: esos valores
 *      dependen del dueño del negocio (D11 — fallar cerrado es mejor que
 *      inventar un %, acumular con un valor adivinado costaría dinero real).
 *      Se configuran a mano desde Lealtad → Configuración una vez que el
 *      dueño del negocio los define.
 *   2. Catálogo de motivos de ajuste (`loyalty_adjustment_reasons`):
 *      bono/regalo/correccion, vía `findOrCreate` por `clave` — un re-run
 *      nunca duplica ni pisa ediciones que un admin ya haya hecho desde la UI
 *      (a diferencia de `_asegurarSeccion` de seed-banks, acá no hay campos
 *      que el seed deba sobrescribir siempre).
 *
 * Uso:
 *   node src/loyalty/scripts/seed-lealtad.js
 *   npm run seed:lealtad
 */

require('dotenv').config();

const { ConfigSection, LoyaltyAdjustmentReason, LoyaltyKoreNivel } = require('../../shared/models/postgres');
const svc = require('../../shared/services/global-config.service');

// puntosFijos: undefined → quedan en modo manual (rediseño 2026-10-23, reemplaza
// signoPermitido) — ninguno de los 3 motivos originales tenía un valor fijo real
// pedido por el negocio, así que no se inventa uno acá.
// categoria (split 2026-11-03): 'bono'/'regalo' son el catálogo de bonificaciones,
// 'correccion' es un motivo de ajuste — mismo criterio de backfill aplicado en
// shared/models/postgres/index.js#syncModels para datos ya existentes.
// 'congelamiento_inactividad' (2026-11-03, reemplazado 2026-11-26): motivo usado por la
// cancelación de puntos del webhook Kore de congelamiento (ver
// loyalty/domains/ledger/loyalty-kore-congelamiento.service.js) — ya NO es un job diario interno,
// Kore controla la cadencia y Numo solo aplica el evento. puntosFijos queda en modo manual
// (undefined → null) a propósito, igual que 'correccion': el monto a restar es el saldo completo
// de CADA tarjeta al momento de la cancelación, nunca un valor fijo.
// 'comision_puntos' (2026-12-03, pedido explícito del usuario) — motivo fijo que usa
// registrarPagoComisiones() (loyalty-ledger.service.js) para la mitad en puntos (2%) del flujo
// "Pago de comisiones". puntosFijos queda en modo manual (undefined → null) a propósito: el valor
// real lo calcula el servicio sobre el subtotal de cada venta, nunca es un número fijo.
const REASONS = [
  { clave: 'bono',       nombre: 'Bono',       categoria: 'bonificacion' },
  { clave: 'regalo',     nombre: 'Regalo',     categoria: 'bonificacion' },
  { clave: 'correccion', nombre: 'Corrección', categoria: 'ajuste' },
  { clave: 'congelamiento_inactividad', nombre: 'Congelamiento por inactividad', categoria: 'ajuste' },
  { clave: 'comision_puntos', nombre: 'Comisión por pago (2% puntos)', categoria: 'bonificacion' },
];

async function _asegurarSeccionLealtad() {
  const [section, creada] = await ConfigSection.findOrCreate({
    where: { clave: 'lealtad' },
    defaults: {
      nombre: 'Lealtad',
      descripcion: 'Porcentaje de puntos por nivel del Sistema de Lealtad (phone-as-card). Sin valor por defecto: acumular debe fallar hasta que el dueño del negocio los configure (ver loyalty-ledger.service.js, D11).',
      modulosAfectados: [
        'PORCENTAJE_BRONCE — % de puntos acumulados en ventas de tarjetas nivel Bronce. Sin valor hasta que se configure acá.',
        'PORCENTAJE_PLATA — % de puntos acumulados en ventas de tarjetas nivel Plata. Sin valor hasta que se configure acá.',
        'PORCENTAJE_ORO — % de puntos acumulados en ventas de tarjetas nivel Oro. Sin valor hasta que se configure acá.',
        'ESPECIALIDADES — Catálogo de referencia (lista editable desde la UI) de las especialidades válidas para altas futuras de clientes. Informativo: el valor que trae cada cliente del CSV de import se persiste tal cual, sin validar contra este catálogo.',
        // 2026-10-29: NO se siembra con un valor acá a propósito — mismo criterio que
        // FICHAS_IMAGEN_FOLDER_ID en seed-global-config-banks.js (bancos): un folder ID de Drive
        // no es algo que este script pueda adivinar, el usuario lo declara él mismo desde la UI de
        // Configuraciones Globales una vez que crea/comparte la carpeta con la cuenta de servicio.
        'FOTO_CLIENTE_FOLDER_ID — Carpeta de Drive para la foto del cliente de una tarjeta de Lealtad (misma cuenta que FICHAS_IMAGEN_FOLDER_ID en Bancos, GOOGLE_SERVICE_ACCOUNT_KEY2). Declarado desde la UI.',
      ],
    },
  });
  console.log(`[seed-lealtad] Sección 'lealtad' ${creada ? 'creada' : 'ya existía'} (id=${section.id}). % de nivel NO sembrados a propósito (D11) — configurar desde Lealtad → Configuración.`);
  return section;
}

/**
 * ESPECIALIDADES (2026-10-23, enriquecimiento del import de clientes.csv) — catálogo de
 * referencia. `tipo: 'lista'` (igual que bancos.NOMBRE_TIPO_TRANSFERENCIA_PERMITIDOS /
 * NOMBRE_CAJA_DESTINO_PERMITIDAS en seed-global-config-banks.js) para que Configuraciones
 * Globales la muestre con el editor de chips (agregar/quitar valores), no como texto libre — sin
 * esto el admin no tiene forma de dar de alta especialidades nuevas para clientes futuros.
 * Mismo criterio "solo si no existe": un re-run de este seed nunca debe pisar un catálogo que el
 * admin ya haya personalizado desde la UI. Default `[]` — sin especialidades conocidas todavía.
 */
async function _asegurarEspecialidadesDefault() {
  const yaExiste = await svc.getValue('lealtad', 'ESPECIALIDADES').then(() => true).catch(() => false);
  if (yaExiste) {
    console.log('[seed-lealtad] lealtad.ESPECIALIDADES ya existe — no se pisa.');
    return;
  }
  await svc.setValue('lealtad', 'ESPECIALIDADES', '[]', {
    esSecreto: false, tipo: 'lista',
    descripcion: 'Catálogo de especialidades válidas, editable como lista desde la UI — informativo, no bloquea el import.',
    usuarioNombre: 'seed-script',
  });
  console.log('[seed-lealtad] lealtad.ESPECIALIDADES = [] (default vacío — agregar valores desde la UI)');
}

/**
 * Datos de contacto del comprobante de Pago de comisiones (2026-12-03, pedido explícito del
 * usuario: "hazlo configurable") — sembramos solo RFC/teléfono/fax, los 3 valores que YA estaban
 * hardcodeados en pago-comisiones-comprobante.pdf.js y verificados reales contra el PDF de
 * referencia del usuario ("PAGO DE COMISIÓN.pdf"). `correo` y los 3 defaults de firmantes
 * (recibe/elabora/autoriza) NO se siembran: nunca existieron como dato real conocido, y D11
 * prohíbe inventar un default — quedan vacíos hasta que un admin los cargue desde Configuración
 * de Tuberos. Mismo criterio "solo si no existe" que _asegurarEspecialidadesDefault arriba.
 */
const COMPROBANTE_COMISIONES_SEED = {
  COMPROBANTE_COMISION_RFC:      'CCO011113663',
  COMPROBANTE_COMISION_TELEFONO: 'TEL. 514 1111',
  COMPROBANTE_COMISION_FAX:      'FAX 516 6150',
};

async function _asegurarComprobanteComisionesDefaults() {
  for (const [clave, valor] of Object.entries(COMPROBANTE_COMISIONES_SEED)) {
    // eslint-disable-next-line no-await-in-loop -- 3 claves, secuencial sin problema.
    const yaExiste = await svc.getValue('lealtad', clave).then(() => true).catch(() => false);
    if (yaExiste) {
      console.log(`[seed-lealtad] lealtad.${clave} ya existe — no se pisa.`);
      continue;
    }
    // eslint-disable-next-line no-await-in-loop
    await svc.setValue('lealtad', clave, valor, {
      esSecreto: false, tipo: 'texto', usuarioNombre: 'seed-script',
      descripcion: 'Dato de contacto impreso en el comprobante de Pago de comisiones.',
    });
    console.log(`[seed-lealtad] lealtad.${clave} = '${valor}' (valor real verificado contra el PDF de referencia)`);
  }
}

async function _asegurarReasons() {
  for (const reasonDef of REASONS) {
    // eslint-disable-next-line no-await-in-loop
    const [reason, creado] = await LoyaltyAdjustmentReason.findOrCreate({
      where:    { clave: reasonDef.clave },
      defaults: { ...reasonDef, activo: true },
    });
    console.log(`[seed-lealtad] Motivo '${reasonDef.clave}' ${creado ? 'creado' : 'ya existía'} (id=${reason.id}).`);
  }
}

/**
 * Catálogo de niveles gestionado por Kore (2026-11-06, ver LoyaltyKoreNivel.js) — bootstrap
 * TRANSICIONAL: siembra Bronce/Plata/Oro con `koreId: null` (identidad real todavía no llega de
 * Kore) para que el alta/cambio de nivel no se rompa mientras el catálogo real no existe. El
 * `porcentaje` se backfillea desde `lealtad.PORCENTAJE_<NIVEL>` si el dueño del negocio ya lo
 * había configurado antes de este cambio; si no, queda `null` (sin inventar un valor — mismo
 * criterio D11 que ya aplicaba a esas claves). `esInicial:true` SOLO en Bronce (criterio ya vigente
 * antes de este cambio: toda tarjeta nueva arranca en el nivel más bajo). Mismo criterio
 * "findOrCreate, nunca pisa" que `_asegurarReasons` — un re-run no duplica ni resetea ediciones que
 * ya hizo un sync/webhook real de Kore (que ADOPTA estas filas por nombre, ver
 * loyalty-config.service.js#_buscarOAdoptarNivelKore).
 */
const NIVELES_BOOTSTRAP = [
  { nombre: 'Bronce', claveGlobalConfig: 'PORCENTAJE_BRONCE', esInicial: true },
  { nombre: 'Plata', claveGlobalConfig: 'PORCENTAJE_PLATA', esInicial: false },
  { nombre: 'Oro', claveGlobalConfig: 'PORCENTAJE_ORO', esInicial: false },
  // 2026-11-12: "Azul" es una categoría nueva propia de Numo (clientes del import CSV con
  // Categoria "Profesionales"/"Público en general" — ver loyalty-import.service.js), no
  // gestionada por Kore ni configurada antes en Configuraciones Globales — no hay valor viejo
  // que backfillear acá, el 1% es un dato de negocio fijo confirmado explícitamente por el
  // usuario (a diferencia de Bronce/Plata/Oro, que sí pueden quedar `porcentaje:null` si nunca
  // se configuraron).
  { nombre: 'Azul', claveGlobalConfig: null, porcentajeFijo: 1, esInicial: false },
];

async function _asegurarNivelesBootstrap() {
  for (const { nombre, claveGlobalConfig, porcentajeFijo, esInicial } of NIVELES_BOOTSTRAP) {
    // eslint-disable-next-line no-await-in-loop
    const existente = await LoyaltyKoreNivel.findOne({ where: { nombre } });
    if (existente) {
      console.log(`[seed-lealtad] Nivel '${nombre}' ya existe (id=${existente.id}, koreId=${existente.koreId ?? 'transicional'}) — no se pisa.`);
      continue; // eslint-disable-line no-continue
    }
    let porcentaje = porcentajeFijo ?? null;
    if (porcentaje == null && claveGlobalConfig) {
      // eslint-disable-next-line no-await-in-loop
      const porcentajeViejo = await svc.getValue('lealtad', claveGlobalConfig).catch(() => null);
      porcentaje = porcentajeViejo != null ? Number(porcentajeViejo) : null;
    }
    // eslint-disable-next-line no-await-in-loop
    const fila = await LoyaltyKoreNivel.create({
      koreId: null,
      nombre,
      porcentaje,
      esInicial,
      activo: true,
    });
    console.log(`[seed-lealtad] Nivel '${nombre}' creado (id=${fila.id}, transicional, porcentaje=${fila.porcentaje ?? 'sin configurar'}).`);
  }
}

async function seedLealtad() {
  await _asegurarSeccionLealtad();
  await _asegurarReasons();
  await _asegurarEspecialidadesDefault();
  await _asegurarComprobanteComisionesDefaults();
  await _asegurarNivelesBootstrap();
  console.log('[seed-lealtad] Listo — sección lealtad, catálogo de motivos, catálogo de especialidades y catálogo de niveles (bootstrap) sembrados correctamente.');
}

// ── Ejecución directa: node src/loyalty/scripts/seed-lealtad.js ────────────
if (require.main === module) {
  const { connectPostgres, disconnectPostgres } = require('../../config/database.postgres');

  connectPostgres()
    .then(async () => {
      await seedLealtad();
      await disconnectPostgres();
      process.exit(0);
    })
    .catch((err) => {
      console.error('[seed-lealtad] Error:', err.message);
      process.exit(1);
    });
}

module.exports = seedLealtad;
