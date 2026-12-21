'use strict';

/**
 * banks/scripts/backfill-retiros-sin-registro-noviembre-2026.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Backfill de UNA SOLA CORRIDA: inserta en BankMovement los 7 movimientos BBVA
 * de noviembre 2026 que el estado de cuenta oficial confirma reales pero que
 * nunca se registraron en Numo — mismo patrón de pérdida que
 * backfill-retiros-sin-registro-octubre-2026.js (33 candidatos, ya corrido
 * 2026-12-16, runId ae3a1281-5d6d-46f7-89fa-747419399eab), pero con una
 * diferencia IMPORTANTE de procedencia de los datos (ver abajo).
 *
 * DIFERENCIA CLAVE vs. el backfill de octubre: ese script tenía un Excel
 * OFICIAL completo de octubre y reusaba parseBankFile() contra ESE archivo
 * real. Para noviembre el Excel de import original nunca se recuperó. Los 7
 * movimientos de este script se reconstruyeron así:
 *   1. fecha, monto (retiro) y saldo: extraídos con el parser REAL de
 *      "estado de cuenta real" (parseEstadoCuentaReal/bbva.estado-cuenta.js,
 *      posicional por x/y, NO lectura secuencial de texto plano) contra el PDF
 *      oficial `11_2026 Bancomer.pdf` — estos 3 campos son 100% extraídos, no
 *      inventados.
 *   2. concepto: RECONSTRUIDO en el formato real que exporta el Excel de BBVA
 *      ("<TIPO> / <REF> <DESCRIPCION>"), siguiendo el patrón EXACTO confirmado
 *      en los 4 documentos hermanos reales del mismo lote REFBNTC00500224 que
 *      el backfill de octubre ya insertó (folios 065552/065582/065583/065584)
 *      — ej. ese folio 065584 real es "TRASPASO A TERCEROS / REFBNTC00500224
 *      PAGO 237 BMRCASH". NO es una copia byte-exacta de un archivo original
 *      (no existe), es una reconstrucción de texto con alta confianza pero sin
 *      garantía de espaciado/puntuación idéntica al Excel real perdido.
 *
 * Por este motivo, a diferencia de octubre, este script NO llama a
 * parseBankFile() contra un archivo externo (no hay --file) — arma un
 * workbook sintético EN MEMORIA con los 7 renglones en el formato posicional
 * real de BBVA (Fecha|Concepto|Cargo|Abono|Saldo, cargo negativo) y lo pasa
 * por parseBankFile() de todas formas, para heredar el 100% de la lógica real
 * (derivarIdsBBVA, makeHash, isOtros, clasificar) sin duplicarla a mano — igual
 * que el espíritu del script de octubre, aplicado a datos reconstruidos en vez
 * de a un archivo recuperado.
 *
 * Guard de IDENTIDAD: EXPECTED_CANDIDATOS lista las 7 tuplas exactas (fecha,
 * monto) confirmadas por el parser real + verificación cruzada en Mongo de
 * producción (0 documentos existentes para los 7). Si el conjunto de
 * candidatos no calza EXACTO, el script aborta sin escribir nada.
 *
 * Guard EXTRA (no existía en el de octubre, acá hace falta porque el
 * concepto es reconstruido, no leído de un archivo real): tras pasar los 7
 * renglones por parseBankFile(), se verifica que derivarIdsBBVA() haya
 * derivado numeroAutorizacion==='REFBNTC00500224' y referenciaNumerica===null
 * para los 7 — EXACTAMENTE lo que tienen los 4 hermanos reales ya insertados.
 * Si la reconstrucción del concepto tuviera un typo que rompiera ese parseo,
 * este guard lo detecta y aborta ANTES de escribir.
 *
 * `folio`/`Counter.nextBatchSeq`, `_changelog`, `runId`, modo dry-run/--run,
 * reversión en bloque: idéntico patrón que backfill-retiros-sin-registro-
 * octubre-2026.js — ver ese archivo para el razonamiento completo de cada
 * decisión (no se repite acá).
 *
 * Uso — producción (contenedor Docker "numo-backend"):
 *   docker exec numo-backend node src/banks/scripts/backfill-retiros-sin-registro-noviembre-2026.js
 *     (dry-run, no escribe nada — imprime los 7 candidatos + folios que se reservarían)
 *   docker exec numo-backend node src/banks/scripts/backfill-retiros-sin-registro-noviembre-2026.js --run
 *     (escribe de verdad)
 *
 * Variable de entorno requerida: MONGODB_URI (vía database.mongo)
 */

require('dotenv').config();

const crypto  = require('crypto');
const ExcelJS = require('exceljs');
const {
  parseBankFile,
  TEMPLATE_SIGNATURE_SHEET,
  TEMPLATE_SIGNATURE_VALUE,
} = require('../domains/banks/bank.parser');
const BankMovement                      = require('../domains/banks/BankMovement.model');
const Counter                            = require('../shared/models/Counter');
const { connectMongo, disconnectMongo } = require('../../config/database.mongo');

const BANCO            = 'BBVA';
const TOLERANCIA_MONTO = 0.02;

// Los 7 movimientos reconstruidos — ver docstring para la procedencia exacta
// de cada campo. `concepto` seguido EXACTO del formato real confirmado en los
// 4 hermanos del mismo lote (backfill de octubre).
const MOVIMIENTOS_FUENTE = [
  { fecha: '2026-11-03', retiro: 3617.00,     saldo: 2822805.11, concepto: 'TRASPASO A TERCEROS / REFBNTC00500224 PAGO 237 BMRCASH' },
  { fecha: '2026-11-03', retiro: 7642.50,     saldo: 2822805.11, concepto: 'TRASPASO A TERCEROS / REFBNTC00500224 PAGO FACT 816 TEHUA BMRCASH' },
  { fecha: '2026-11-03', retiro: 99575.63,    saldo: 2822805.11, concepto: 'TRASPASO A TERCEROS / REFBNTC00500224 RENTA PUERTO FACT 809 BMRCASH' },
  { fecha: '2026-11-05', retiro: 8352.00,     saldo: 4426934.65, concepto: 'TRASPASO A TERCEROS / REFBNTC00500224 PAGO 274 BMRCASH' },
  { fecha: '2026-11-11', retiro: 119433.69,   saldo: 6519854.73, concepto: 'TRASPASO A TERCEROS / REFBNTC00500224 PAGO 1775 A 1777 BMRCASH' },
  { fecha: '2026-11-18', retiro: 33825.62,    saldo: 6621891.49, concepto: 'TRASPASO A TERCEROS / REFBNTC00500224 PAGO CTE 51224 BMRCASH' },
  { fecha: '2026-11-28', retiro: 2600000.00,  saldo: 9541213.09, concepto: 'TRASPASO ENTRE CUENTAS / REFBNTC00500224 TRASPASO ENTRE CUENTAS PROPIASBMRCASH' },
];

const EXPECTED_CANDIDATOS = MOVIMIENTOS_FUENTE.map(m => ({ fecha: m.fecha, monto: m.retiro }));

// Identificador y saldo reales confirmados en los 4 hermanos ya insertados
// (folios 065552/065582/065583/065584) — guard de consistencia, ver docstring.
const NUMERO_AUTORIZACION_ESPERADO = 'REFBNTC00500224';

function claveTupla(fechaIso, monto) {
  return `${fechaIso}|${monto.toFixed(2)}`;
}

/** Duplicado a propósito de bank.service.js#generarFolio (función pura, no
 * exportada) — ver ese archivo para la versión canónica. */
function generarFolio(seq) {
  const longitudBase = 6;
  const longitudSeq = seq.toString().length;
  const longitud = Math.max(longitudBase, longitudSeq);
  return seq.toString().padStart(longitud, '0');
}

/** Arma un workbook BBVA sintético (posicional, sin encabezado) en memoria con
 * los 7 renglones de MOVIMIENTOS_FUENTE, e inyecta la hoja de firma que
 * parseBankFile exige — así se reusa el 100% de la lógica real sin tocarla. */
async function construirYParsear() {
  const wb = new ExcelJS.Workbook();
  const sheet = wb.addWorksheet('BBVA');
  for (const m of MOVIMIENTOS_FUENTE) {
    const [y, mo, d] = m.fecha.split('-').map(Number);
    sheet.addRow([
      new Date(Date.UTC(y, mo - 1, d, 12)), // mismo mediodía UTC que usan los hermanos reales
      m.concepto,
      -Math.abs(m.retiro), // BBVA exporta cargos como negativos
      null,                // abono: ninguno de los 7 es depósito
      m.saldo,
    ]);
  }
  const sig = wb.addWorksheet(TEMPLATE_SIGNATURE_SHEET);
  sig.getCell('A1').value = TEMPLATE_SIGNATURE_VALUE;
  const buffer = await wb.xlsx.writeBuffer();
  return parseBankFile(buffer, BANCO);
}

/** true si existe AL MENOS UN BankMovement que matchea banco+día+monto — mismo
 * criterio (y misma justificación) que el script de octubre. */
async function existeEquivalente(mov) {
  const dia0 = new Date(mov.fecha); dia0.setUTCHours(0, 0, 0, 0);
  const dia1 = new Date(dia0);      dia1.setUTCDate(dia1.getUTCDate() + 1);
  const campo = mov.deposito != null ? 'deposito' : 'retiro';
  const monto = mov.deposito != null ? mov.deposito : mov.retiro;
  if (monto == null) return true;

  const existente = await BankMovement.findOne({
    banco: BANCO,
    fecha: { $gte: dia0, $lt: dia1 },
    [campo]: { $gte: monto - TOLERANCIA_MONTO, $lte: monto + TOLERANCIA_MONTO },
  }, { _id: 1 }).lean();
  return !!existente;
}

async function run({ dryRun = !process.argv.includes('--run') } = {}) {
  await connectMongo();
  try {
    console.log(`Conectado a MongoDB. Modo: ${dryRun ? 'DRY-RUN (no escribe nada)' : 'RUN (escribe de verdad)'}`);

    const { movements, errors } = await construirYParsear();
    if (errors.length > 0) {
      console.error('ERROR: el parser reportó errores, abortando:', errors);
      process.exit(1);
      return;
    }
    console.log(`Movimientos parseados (sintéticos, reconstruidos): ${movements.length}`);

    // Guard de consistencia de reconstrucción: numeroAutorizacion/referenciaNumerica
    // derivados por el parser real deben calzar con el patrón real de los hermanos.
    const idsInconsistentes = movements.filter(m =>
      m.numeroAutorizacion !== NUMERO_AUTORIZACION_ESPERADO || m.referenciaNumerica !== null,
    );
    if (idsInconsistentes.length > 0) {
      console.error('ERROR: derivarIdsBBVA() no derivó los identificadores esperados para algún candidato:');
      console.error(JSON.stringify(idsInconsistentes.map(m => ({
        fecha: m.fecha, retiro: m.retiro, concepto: m.concepto,
        numeroAutorizacion: m.numeroAutorizacion, referenciaNumerica: m.referenciaNumerica,
      })), null, 2));
      console.error('Esto indica un typo en el concepto reconstruido (MOVIMIENTOS_FUENTE). Abortando.');
      process.exit(1);
      return;
    }

    const candidatos = [];
    for (const mov of movements) {
      const yaExiste = await existeEquivalente(mov);
      if (!yaExiste) candidatos.push(mov);
    }

    console.log(`Candidatos a insertar (sin equivalente por banco+fecha+monto): ${candidatos.length}`);
    for (const mov of candidatos) {
      console.log(
        ` - ${mov.fecha.toISOString().slice(0, 10)} | ${mov.concepto} | ` +
        `retiro:${mov.retiro ?? '-'} deposito:${mov.deposito ?? '-'} saldo:${mov.saldo} | ` +
        `status:${mov.status} | auth:${mov.numeroAutorizacion} | hash:${mov.hash}`,
      );
    }

    // Guard de IDENTIDAD: EXACTAMENTE el conjunto EXPECTED_CANDIDATOS.
    const candidatosClaves = new Set(candidatos.map(m => claveTupla(m.fecha.toISOString().slice(0, 10), m.retiro ?? m.deposito ?? 0)));
    const esperadasClaves  = new Set(EXPECTED_CANDIDATOS.map(e => claveTupla(e.fecha, e.monto)));

    const faltanDeLoEsperado = [...esperadasClaves].filter(k => !candidatosClaves.has(k));
    const sobranNoEsperados  = [...candidatosClaves].filter(k => !esperadasClaves.has(k));

    if (faltanDeLoEsperado.length > 0 || sobranNoEsperados.length > 0) {
      console.error('\nERROR: los candidatos encontrados NO coinciden exactamente con EXPECTED_CANDIDATOS.');
      if (faltanDeLoEsperado.length > 0) console.error('  Esperados pero NO encontrados:', faltanDeLoEsperado);
      if (sobranNoEsperados.length > 0)  console.error('  Encontrados pero NO esperados:', sobranNoEsperados);
      console.error('Abortando sin escribir nada. Investigar antes de continuar.');
      process.exit(1);
      return;
    }

    // Pre-flight: ningún hash repetido entre sí ni ya existente en BD.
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

    if (dryRun) {
      // Muestra el PRÓXIMO folio disponible sin reservarlo (solo lectura del
      // contador) — el bloque real se reserva recién en el --run.
      const counterDoc = await Counter.findOne({ _id: 'bankMovement' }).lean();
      const proximoSeq = (counterDoc?.seq ?? 0) + 1;
      console.log(
        `\nDry-run completado. ${candidatos.length} documentos SE CREARÍAN con --run.`,
        `\nFolios que se reservarían (a partir del contador actual, sin tocarlo): ` +
        `${generarFolio(proximoSeq)}..${generarFolio(proximoSeq + candidatos.length - 1)}`,
      );
      return;
    }

    const runId = crypto.randomUUID();
    console.log(`\nrunId de esta corrida: ${runId}`);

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
        via:        'backfill-retiros-sin-registro-noviembre-2026',
        campos:     ['*'],
        importFile: 'reconstruido desde parseEstadoCuentaReal + patron real de hermanos REFBNTC00500224 (ver docstring del script)',
        runId,
      }],
    }));

    try {
      const creados = await BankMovement.create(docs);
      console.log(`\nBackfill completado. ${creados.length} documentos creados. runId=${runId}`);
    } catch (err) {
      const yaEscritos = await BankMovement.find({ '_changelog.runId': runId }, { folio: 1, fecha: 1, concepto: 1, retiro: 1, deposito: 1 }).lean();
      console.error(
        `\nERROR durante la escritura. Documentos que SÍ quedaron escritos con runId=${runId}: ${yaEscritos.length} de ${docs.length}.`,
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
