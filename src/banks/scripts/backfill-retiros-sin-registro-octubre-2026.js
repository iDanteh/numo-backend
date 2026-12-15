'use strict';

/**
 * banks/scripts/backfill-retiros-sin-registro-octubre-2026.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Backfill de UNA SOLA CORRIDA: inserta en BankMovement los movimientos BBVA de
 * octubre 2026 que el estado de cuenta oficial confirma reales pero que nunca
 * se registraron en Numo — pérdida de datos causada por el bug de dedup Capa 1b
 * (colisión auth+monto sin ventana de fecha, corregido 2026-12-02 pero no
 * retroactivo — ver project_bbva_dedup_sicoco_tpv_refbntc.md).
 *
 * Fuente: un Excel oficial completo de octubre (formato posicional estándar
 * BBVA Fecha|Concepto|Cargo|Abono|Saldo), NO el Excel de import original (nunca
 * recuperado). Se parsea con el parser REAL de producción (bank.parser.js
 * #parseBankFile), inyectándole en memoria la hoja de firma de plantilla que
 * ese parser exige — así se reusa el 100% de la lógica real (derivarIdsBBVA,
 * makeHash, isOtros, clasificar) sin duplicar nada.
 *
 * Por qué NO es un reimport normal por la pantalla de "Importar Movimientos":
 * verificado con un dry-run real que de los ~3800 movimientos del archivo, 532
 * no matchean por hash contra lo ya existente — pero 499 de esos 532 son la
 * MISMA transacción real (mismo banco+fecha+monto), solo que este archivo trae
 * el concepto con más texto (incluye "Ref."/folio) que el import original nunca
 * capturó. El hash de BankMovement incluye el texto de concepto, así que un
 * reimport directo crearía 499 duplicados reales. Por eso este script decide
 * insertar/saltar por banco+fecha(día)+monto, NUNCA por hash.
 *
 * Guard de IDENTIDAD (no solo conteo): EXPECTED_CANDIDATOS lista las 33 tuplas
 * exactas (fecha, monto) confirmadas por DOS métodos independientes antes de
 * escribir este script (colisión de dedup intra-BD + este mismo archivo
 * externo). El script exige que los candidatos encontrados sean EXACTAMENTE
 * ese conjunto — no solo el mismo número. Un conteo igual pero con una tupla
 * distinta (ej. un movimiento legítimo nuevo que por casualidad comparte
 * banco+día+monto con uno de los 33 y "roba" su lugar en el conteo) se detecta
 * y aborta. Si algo no calza, el script ABORTA sin escribir nada; no hay
 * bandera para forzarlo.
 *
 * Trazabilidad: cada documento insertado lleva una entrada en `_changelog` con
 * `via:'backfill-retiros-sin-registro-octubre-2026'`, `importFile` y un
 * `runId` (uuid) compartido por toda la corrida — permite revertir en bloque.
 * El `runId` se imprime ANTES de escribir (no solo al final) para que quede
 * disponible aunque la corrida falle a la mitad. `createdAt` se deja en la
 * fecha REAL de la corrida (hoy), nunca falseado al pasado — mismo criterio
 * que migrate-backlog-preexistente.js: una marca explícita es preferible a una
 * fecha falsa (se corrompe con reimportaciones y con revisiones posteriores).
 *
 * `folio`: parseBankFile no lo asigna (lo hace bank.service.js en el import
 * normal, vía Counter.nextBatchSeq('bankMovement', n) + generarFolio). Este
 * script reserva el mismo bloque de secuenciales con el mismo Counter, para
 * que estos 33 documentos no se distingan del resto por tener folio null.
 * generarFolio se duplica aquí tal cual (función pura de 4 líneas, no
 * exportada desde bank.service.js) — ver esa función para la versión canónica.
 *
 * Escritura NO atómica (Mongoose no soporta transacciones multi-doc sin un
 * replica set configurado para esto, y el proyecto no las usa en otro lado de
 * este módulo): si `BankMovement.create()` falla a la mitad del lote, los
 * documentos previos al que falló ya quedaron escritos, cada uno con el mismo
 * `runId` en su `_changelog`. Por eso el `runId` se imprime antes de escribir,
 * y el catch de la corrida vuelve a consultar por ese `runId` para reportar
 * EXACTAMENTE cuáles de los 33 quedaron escritos antes de abortar — nunca se
 * reintenta solo, y nunca se corre con `--run` dos veces seguidas a ciegas:
 * ver la salida de ese reporte antes de decidir el siguiente paso manual.
 *
 * Efectos conocidos que esta corrida NO resuelve por sí sola (documentados y
 * verificados con el usuario antes de escribir este script):
 *  - Cortes de conciliación de OCTUBRE se autocorrigen solos (se calculan en
 *    vivo contra BankMovement). El corte de DICIEMBRE (el actual al momento de
 *    correr esto) va a contar estos 33 documentos como "nuevos" porque esa
 *    clasificación lee `createdAt`, no `fecha` — distorsión real y esperada,
 *    avisar a quien revise el corte de diciembre.
 *  - Reportes de octubre ya exportados (PDF/Excel) quedan desactualizados;
 *    decisión aparte si se reenvían.
 *  - Los 2 "TRASPASO ENTRE CUENTAS PROPIAS" ($2,550,000 y $2,600,000, status
 *    'otros') quedan insertados pero NO disparan automáticamente la
 *    generación de póliza CONTPAQ — eso corre bajo demanda en
 *    traspasos-internos.service.js. Confirmar con contabilidad ANTES de correr
 *    ese matching después de este backfill, para no duplicar una póliza que
 *    ya se haya registrado por otra vía.
 *
 * Uso — local (lee .env del repo vía dotenv):
 *   node src/banks/scripts/backfill-retiros-sin-registro-octubre-2026.js --file="ruta/al/archivo.xlsx"
 *     (dry-run, no escribe nada — imprime los 33 candidatos)
 *   node src/banks/scripts/backfill-retiros-sin-registro-octubre-2026.js --file="ruta/al/archivo.xlsx" --run
 *     (escribe de verdad)
 *
 * Uso — producción (contenedor Docker "numo-backend", mismo patrón que el
 * resto de scripts de este directorio): copiar el .xlsx al contenedor primero
 * (docker cp), luego:
 *   docker exec numo-backend node src/banks/scripts/backfill-retiros-sin-registro-octubre-2026.js --file="/ruta/en/contenedor.xlsx"
 *   docker exec numo-backend node src/banks/scripts/backfill-retiros-sin-registro-octubre-2026.js --file="/ruta/en/contenedor.xlsx" --run
 *
 * Variable de entorno requerida: MONGODB_URI (vía database.mongo)
 *
 * Idempotente en el sentido de "no destructivo si se corre 2 veces seguidas":
 * tras una corrida exitosa, los 33 ya existen por banco+fecha+monto, así que
 * una segunda corrida encuentra 0 candidatos y el guard de identidad aborta
 * (no hace falta una bandera "ya corrido" aparte, a diferencia de
 * migrate-backlog-preexistente.js).
 */

require('dotenv').config();

const crypto   = require('crypto');
const ExcelJS  = require('exceljs');
const {
  parseBankFile,
  TEMPLATE_SIGNATURE_SHEET,
  TEMPLATE_SIGNATURE_VALUE,
} = require('../domains/banks/bank.parser');
const BankMovement                      = require('../domains/banks/BankMovement.model');
const Counter                            = require('../shared/models/Counter');
const { connectMongo, disconnectMongo } = require('../../config/database.mongo');

const BANCO            = 'BBVA';
const TOLERANCIA_MONTO = 0.02; // centavos de redondeo entre fuentes

// Las 33 tuplas (fecha, monto absoluto de retiro) confirmadas por 2 métodos
// independientes (colisión de dedup intra-BD + cruce contra este mismo
// archivo) antes de escribir este script. Todos son retiros — ninguno de los
// 33 es un depósito. Ver sdd/conciliacion-bancaria-estado-cuenta-real/
// retiros-sin-registro-numo en memoria para el detalle de cada caso.
const EXPECTED_CANDIDATOS = [
  { fecha: '2026-10-29', monto: 2600000 },
  { fecha: '2026-10-27', monto: 145000 },
  { fecha: '2026-10-26', monto: 9500 },
  { fecha: '2026-10-26', monto: 83520 },
  { fecha: '2026-10-22', monto: 9500 },
  { fecha: '2026-10-22', monto: 23920.94 },
  { fecha: '2026-10-22', monto: 2900 },
  { fecha: '2026-10-22', monto: 10150 },
  { fecha: '2026-10-20', monto: 61900.29 },
  { fecha: '2026-10-19', monto: 4500 },
  { fecha: '2026-10-19', monto: 9629.02 },
  { fecha: '2026-10-19', monto: 31881.09 },
  { fecha: '2026-10-19', monto: 142762.17 },
  { fecha: '2026-10-15', monto: 4000 },
  { fecha: '2026-10-15', monto: 100000 },
  { fecha: '2026-10-14', monto: 2550000 },
  { fecha: '2026-10-14', monto: 19.72 },
  { fecha: '2026-10-13', monto: 353800 },
  { fecha: '2026-10-08', monto: 291600.43 },
  { fecha: '2026-10-08', monto: 10800 },
  { fecha: '2026-10-07', monto: 130244.35 },
  { fecha: '2026-10-07', monto: 85799.97 },
  { fecha: '2026-10-07', monto: 400 },
  { fecha: '2026-10-07', monto: 5800 },
  { fecha: '2026-10-06', monto: 5800 },
  { fecha: '2026-10-05', monto: 10962 },
  { fecha: '2026-10-05', monto: 2.61 },
  { fecha: '2026-10-05', monto: 16.33 },
  { fecha: '2026-10-02', monto: 132.8 },
  { fecha: '2026-10-02', monto: 830 },
  { fecha: '2026-10-01', monto: 99575.63 },
  { fecha: '2026-10-01', monto: 7642.5 },
  { fecha: '2026-10-01', monto: 3617 },
];

function argValue(flag) {
  const prefix = `--${flag}=`;
  const hit = process.argv.find(a => a.startsWith(prefix));
  return hit ? hit.slice(prefix.length) : null;
}

/** Duplicado a propósito de bank.service.js#generarFolio (función pura, no
 * exportada) — ver ese archivo para la versión canónica. */
function generarFolio(seq) {
  const longitudBase = 6;
  const longitudSeq = seq.toString().length;
  const longitud = Math.max(longitudBase, longitudSeq);
  return seq.toString().padStart(longitud, '0');
}

function claveTupla(fechaIso, monto) {
  return `${fechaIso}|${monto.toFixed(2)}`;
}

/** Carga el .xlsx fuente y le inyecta la hoja de firma que parseBankFile exige,
 * para reusar el parser real sin tocarlo. */
async function leerYParsear(archivoPath) {
  const wb = new ExcelJS.Workbook();
  await wb.xlsx.readFile(archivoPath);
  const sig = wb.addWorksheet(TEMPLATE_SIGNATURE_SHEET);
  sig.getCell('A1').value = TEMPLATE_SIGNATURE_VALUE;
  const buffer = await wb.xlsx.writeBuffer();
  return parseBankFile(buffer, BANCO);
}

/** true si existe AL MENOS UN BankMovement que matchea banco+día+monto. Un
 * mes real tiene abundante multiplicidad legítima (2+ depósitos de efectivo
 * el mismo día por el mismo monto, varios "COMP SPEI" del mismo monto el
 * mismo día, etc.) — cuántos existan no importa para decidir "ya está
 * registrado", así que esto NO se trata como ambiguo. La protección real
 * contra un falso "ya existe" que le robe el lugar a uno de los 33 genuinos
 * es el guard de identidad contra EXPECTED_CANDIDATOS más abajo: si eso
 * pasara, uno de los 33 esperados faltaría del conjunto de candidatos y el
 * guard aborta con un mensaje explícito. */
async function existeEquivalente(mov) {
  const dia0 = new Date(mov.fecha); dia0.setUTCHours(0, 0, 0, 0);
  const dia1 = new Date(dia0);      dia1.setUTCDate(dia1.getUTCDate() + 1);
  const campo = mov.deposito != null ? 'deposito' : 'retiro';
  const monto = mov.deposito != null ? mov.deposito : mov.retiro;
  if (monto == null) return true; // sin importe en ningún lado: no es candidato

  const existente = await BankMovement.findOne({
    banco: BANCO,
    fecha: { $gte: dia0, $lt: dia1 },
    [campo]: { $gte: monto - TOLERANCIA_MONTO, $lte: monto + TOLERANCIA_MONTO },
  }, { _id: 1 }).lean();
  return !!existente;
}

async function run({
  dryRun      = !process.argv.includes('--run'),
  archivoPath = argValue('file'),
} = {}) {
  if (!archivoPath) {
    console.error('ERROR: falta --file="ruta/al/archivo.xlsx" (estado de cuenta oficial de octubre).');
    process.exit(1);
    return;
  }

  await connectMongo();
  try {
    console.log(`Conectado a MongoDB. Modo: ${dryRun ? 'DRY-RUN (no escribe nada)' : 'RUN (escribe de verdad)'}`);

    const { movements, errors } = await leerYParsear(archivoPath);
    if (errors.length > 0) {
      console.error('ERROR: el parser reportó errores, abortando:', errors);
      process.exit(1);
      return;
    }
    console.log(`Movimientos parseados del archivo: ${movements.length}`);

    const candidatos = [];
    for (const mov of movements) {
      const yaExiste = await existeEquivalente(mov);
      if (!yaExiste) candidatos.push(mov);
    }

    console.log(`Candidatos a insertar (sin equivalente por banco+fecha+monto): ${candidatos.length}`);
    for (const mov of candidatos) {
      console.log(
        ` - ${mov.fecha.toISOString().slice(0, 10)} | ${mov.concepto} | ` +
        `retiro:${mov.retiro ?? '-'} deposito:${mov.deposito ?? '-'} | status:${mov.status}`,
      );
    }

    // Guard de IDENTIDAD: los candidatos deben ser EXACTAMENTE el conjunto
    // EXPECTED_CANDIDATOS — no solo el mismo número (ver cabecera).
    const candidatosClaves = new Set(candidatos.map(m => {
      const monto = m.deposito != null ? m.deposito : m.retiro;
      return claveTupla(m.fecha.toISOString().slice(0, 10), monto ?? 0);
    }));
    const esperadasClaves = new Set(EXPECTED_CANDIDATOS.map(e => claveTupla(e.fecha, e.monto)));

    const faltanDeLoEsperado = [...esperadasClaves].filter(k => !candidatosClaves.has(k));
    const sobranNoEsperados  = [...candidatosClaves].filter(k => !esperadasClaves.has(k));

    if (faltanDeLoEsperado.length > 0 || sobranNoEsperados.length > 0) {
      console.error('\nERROR: los candidatos encontrados NO coinciden exactamente con EXPECTED_CANDIDATOS.');
      if (faltanDeLoEsperado.length > 0) console.error('  Esperados pero NO encontrados:', faltanDeLoEsperado);
      if (sobranNoEsperados.length > 0)  console.error('  Encontrados pero NO esperados:', sobranNoEsperados);
      console.error(
        'Abortando sin escribir nada. El archivo puede no ser el esperado, o el estado de la ' +
        'BD cambió desde la verificación previa. Investigar antes de continuar.',
      );
      process.exit(1);
      return;
    }

    if (dryRun) {
      console.log(`\nDry-run completado. ${candidatos.length} documentos SE CREARÍAN con --run.`);
      return;
    }

    // Pre-flight defensivo: ningún hash de los candidatos debe repetirse entre
    // sí ni coincidir con uno ya existente (el índice único de BankMovement.hash
    // lo impediría de todas formas, pero fallar ACÁ, antes de escribir nada,
    // da un mensaje claro en vez de un error crudo de Mongo a mitad del lote).
    const hashesCandidatos = candidatos.map(m => m.hash);
    const hashesDuplicadosEntreSi = hashesCandidatos.filter((h, i) => hashesCandidatos.indexOf(h) !== i);
    if (hashesDuplicadosEntreSi.length > 0) {
      console.error('ERROR: hashes duplicados ENTRE los propios candidatos:', [...new Set(hashesDuplicadosEntreSi)]);
      process.exit(1);
      return;
    }
    const hashesYaExistentes = await BankMovement.find({ hash: { $in: hashesCandidatos } }, { hash: 1 }).lean();
    if (hashesYaExistentes.length > 0) {
      console.error('ERROR: hash ya existente en BD para un candidato (inesperado):', hashesYaExistentes.map(d => d.hash));
      process.exit(1);
      return;
    }

    const runId = crypto.randomUUID();
    console.log(`\nrunId de esta corrida (anotar ANTES de escribir, para localizar/revertir ante cualquier falla): ${runId}`);

    const startSeq = await Counter.nextBatchSeq('bankMovement', candidatos.length);
    const ahora = new Date();
    const docs = candidatos.map((mov, i) => ({
      ...mov,
      folio:       generarFolio(startSeq + i),
      isActive:    true,
      oculto:      false,
      ocultoRoles: [],
      erpIds:      [],
      _changelog: [{
        at:         ahora,
        via:        'backfill-retiros-sin-registro-octubre-2026',
        campos:     ['*'],
        importFile: archivoPath,
        runId,
      }],
    }));

    try {
      const creados = await BankMovement.create(docs);
      console.log(`\nBackfill completado. ${creados.length} documentos creados. runId=${runId}`);
    } catch (err) {
      const yaEscritos = await BankMovement.find({ '_changelog.runId': runId }, { folio: 1, fecha: 1, concepto: 1, retiro: 1, deposito: 1 }).lean();
      console.error(
        `\nERROR durante la escritura (lote NO atómico). Documentos que SÍ quedaron escritos ` +
        `con runId=${runId} antes de la falla: ${yaEscritos.length} de ${docs.length}.`,
      );
      for (const d of yaEscritos) {
        console.error(`  - folio ${d.folio} | ${d.fecha.toISOString().slice(0, 10)} | ${d.concepto}`);
      }
      console.error('Revisar manualmente antes de reintentar — NO volver a correr --run a ciegas.');
      throw err;
    }

    console.log(
      'Para revertir en bloque: BankMovement.updateMany(' +
      `{ '_changelog.runId': '${runId}' }, { $set: { isActive: false, '_changelog.$[e].revertedAt': new Date() } }, ` +
      '{ arrayFilters: [{ "e.runId": \'' + runId + '\' }] })',
    );
  } finally {
    await disconnectMongo();
  }
}

if (require.main === module) {
  run().catch(err => {
    console.error('Error en el backfill:', err);
    process.exit(1);
  });
}

module.exports = { run };
