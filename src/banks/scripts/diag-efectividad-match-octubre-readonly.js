'use strict';

// Script de SOLO LECTURA. Lee la corrida ConciliacionRealRun 'aplicada' de
// BBVA/2026/10 (resumen real con el código VIEJO) y recalcula el mismo
// conjunto de líneas con el código de HOY (3 fixes de esta sesión) usando
// calcularMatching (función pura, sin persistencia) para medir la mejora
// real de % de efectividad. No llama correrConciliacion/persistir: no
// escribe nada en ConciliacionRealRun ni en BankMovement.

require('dotenv').config();

const { connectMongo, disconnectMongo } = require('../../config/database.mongo');
const ConciliacionRealRun = require('../domains/banks/ConciliacionRealRun.model');
const BankMovement = require('../domains/banks/BankMovement.model');
const { _rangoAnioMesMexico } = require('../domains/banks/bank.service');
const { CROSS_DATE_WINDOW_MS } = require('../domains/banks/bank-match.predicates');
const { calcularMatching } = require('../domains/banks/conciliacion-matching.pure');

function pct(n, d) { return d > 0 ? ((n / d) * 100).toFixed(2) : 'n/a'; }

async function main() {
  await connectMongo();

  const run = await ConciliacionRealRun.findOne(
    { banco: 'BBVA', year: 2026, month: 10, estado: 'aplicada' },
  ).lean();

  if (!run) {
    console.log('No se encontró corrida aplicada BBVA/2026/10. Corridas existentes:');
    const todas = await ConciliacionRealRun.find({ banco: 'BBVA', year: 2026, month: 10 }, 'runId estado createdAt').lean();
    console.log(todas);
    await disconnectMongo();
    return process.exit(1);
  }

  const totalLineas = run.lineas.length;
  const r0 = run.resumen;
  console.log('=== ANTES (resumen real de la corrida aplicada, código viejo) ===');
  console.log(r0);
  console.log('Total líneas en el archivo:', totalLineas);

  const noFueraMes = totalLineas - (r0.fueraDeMes || 0);
  const matchedAntes = (r0.conciliado || 0) + (r0.diferencia || 0) + (r0.ambiguo || 0);
  console.log(`Efectividad ANTES (conciliado+diferencia+ambiguo / líneas-dentro-del-mes): ${pct(matchedAntes, noFueraMes)}% (${matchedAntes}/${noFueraMes})`);
  console.log(`  De las cuales resueltas automáticamente (conciliado+diferencia, sin ambigüedad): ${pct((r0.conciliado||0)+(r0.diferencia||0), noFueraMes)}%`);

  // Recalcular con el código de HOY
  const rangoMes = _rangoAnioMesMexico(2026, 10);
  const rangoAmpliado = {
    $gte: new Date(rangoMes.$gte.getTime() - CROSS_DATE_WINDOW_MS),
    $lt: new Date(rangoMes.$lt.getTime() + CROSS_DATE_WINDOW_MS),
  };
  const candidatos = await BankMovement.find({ banco: 'BBVA', isActive: true, fecha: rangoAmpliado }).lean();
  const candidatosParaMatching = candidatos.map((c) => ({ ...c, _id: String(c._id) }));

  const lineasInput = run.lineas.map((l) => ({
    idx: l.idx, fecha: l.fecha, concepto: l.concepto, deposito: l.deposito, retiro: l.retiro,
    saldo: l.saldo, numeroAutorizacion: l.numeroAutorizacion, referenciaNumerica: l.referenciaNumerica,
  }));

  const { resumen: r1 } = calcularMatching({
    lineas: lineasInput, candidatos: candidatosParaMatching, rangoMes, banco: 'BBVA', runId: 'audit-readonly',
  });

  console.log('\n=== DESPUÉS (recalculado con el código de HOY, 3 fixes de esta sesión) ===');
  console.log(r1);
  const matchedDespues = (r1.conciliado || 0) + (r1.diferencia || 0) + (r1.ambiguo || 0);
  console.log(`Efectividad DESPUÉS: ${pct(matchedDespues, noFueraMes)}% (${matchedDespues}/${noFueraMes})`);
  console.log(`  De las cuales resueltas automáticamente (sin ambigüedad): ${pct((r1.conciliado||0)+(r1.diferencia||0), noFueraMes)}%`);

  console.log(`\nMejora: +${matchedDespues - matchedAntes} líneas resueltas (de ${r0.falta} 'falta' originales a ${r1.falta})`);

  await disconnectMongo();
  process.exit(0);
}

main().catch((err) => { console.error('ERROR:', err.message, err.stack); process.exit(1); });
