'use strict';

// Script de SOLO LECTURA (find/aggregate únicamente). Dimensiona el alcance
// COMPLETO (todos los meses, no solo octubre 2026) del bug de dedup Capa 1b
// (auth+monto, sin ventana de fecha) para las 4 familias de tokens fijos BBVA
// ya conocidas: BMRCASH (REFBNTC00500224), SICOCO (00500224), TERMINALES
// PUNTO DE VENTA (terminal codes 1750921xx/1450921xx) y FUNDACION BBVA MEXIC.
//
// LIMITACION EXPLICITA: esto solo cuenta colisiones entre registros que YA
// SOBREVIVIERON en BankMovement. Los registros efectivamente perdidos no
// existen en ningun lado para contarlos directo -- esto es un PISO MINIMO
// (cuantos grupos de auth+monto se repiten, en cuantos meses), no el total
// exacto en pesos. Un conteo exacto requeriria el estado de cuenta oficial de
// cada mes para diferenciar contra BankMovement, como se hizo con octubre.

require('dotenv').config();

const { connectMongo, disconnectMongo } = require('../../config/database.mongo');
const BankMovement = require('../domains/banks/BankMovement.model');

const FAMILIAS = [
  { nombre: 'BMRCASH (REFBNTC00500224)', regex: /REFBNTC00500224/i },
  { nombre: 'SICOCO (00500224)', regex: /SICOCO/i },
  { nombre: 'TERMINALES PUNTO DE VENTA', regex: /TERMINALES PUNTO DE VENTA/i },
  { nombre: 'FUNDACION BBVA MEXIC', regex: /FUNDACION\s+BBVA\s+MEXIC/i },
];

async function main() {
  await connectMongo();

  let totalGruposColision = 0;
  let totalMesesInvolucrados = new Set();

  for (const familia of FAMILIAS) {
    const docs = await BankMovement.find({
      isActive: true,
      banco: 'BBVA',
      concepto: { $regex: familia.regex },
    }, 'folio fecha concepto deposito retiro numeroAutorizacion').lean();

    const byAuthMonto = new Map();
    for (const d of docs) {
      const monto = d.deposito ?? d.retiro ?? 0;
      const k = `${d.numeroAutorizacion}|${monto}`;
      if (!byAuthMonto.has(k)) byAuthMonto.set(k, []);
      byAuthMonto.get(k).push(d);
    }

    let gruposConColision = 0;
    let mesesTocados = new Set();
    for (const [k, grupo] of byAuthMonto) {
      const meses = [...new Set(grupo.map(d => new Date(d.fecha).toISOString().slice(0, 7)))];
      if (meses.length < 2) continue; // mismo mes repetido no cuenta como colisión entre periodos distintos
      gruposConColision += 1;
      meses.forEach(m => mesesTocados.add(m));
    }

    console.log(`\n=== ${familia.nombre} ===`);
    console.log(`  Total documentos en BD: ${docs.length}`);
    console.log(`  Grupos auth+monto que colisionan entre 2+ meses distintos: ${gruposConColision}`);
    console.log(`  Meses involucrados en al menos una colisión: ${[...mesesTocados].sort().join(', ') || '(ninguno)'}`);

    totalGruposColision += gruposConColision;
    mesesTocados.forEach(m => totalMesesInvolucrados.add(m));
  }

  console.log('\n\n=== RESUMEN GLOBAL (piso mínimo, no total exacto) ===');
  console.log(`Total grupos de colisión auth+monto encontrados: ${totalGruposColision}`);
  console.log(`Meses con al menos un grupo de colisión: ${[...totalMesesInvolucrados].sort().join(', ')}`);
  console.log('\nCada grupo de colisión implica AL MENOS 1 registro real potencialmente perdido');
  console.log('(el import "extra" que compartió auth+monto con uno ya existente y fue descartado).');
  console.log('El total en pesos exacto requiere el estado de cuenta oficial de cada mes.');

  await disconnectMongo();
  process.exit(0);
}

main().catch((err) => { console.error('ERROR:', err.message); process.exit(1); });
