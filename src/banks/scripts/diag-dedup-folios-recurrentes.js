'use strict';

/**
 * diag-dedup-folios-recurrentes.js
 *
 * Diagnostico de solo lectura: busca, para TODOS los movimientos BBVA con
 * numeroAutorizacion no nulo, combinaciones (numeroAutorizacion + monto) que
 * aparecen en 2 o mas meses calendario distintos. Esa es la firma exacta del
 * bug ya corregido 3 veces (FUNDACION BBVA MEXIC, TERMINALES PUNTO DE VENTA,
 * SICOCO/TPV): un folio de contrato/cliente FIJO, reutilizado como si fuera
 * un numero de autorizacion por transaccion, que colisiona en la Capa 1b del
 * dedup (banco+numeroAutorizacion+monto, SIN ventana de fecha) contra un
 * cargo recurrente de monto identico en otro mes.
 *
 * No modifica nada. Solo reporta candidatos para que un humano decida si
 * amerita un guard nuevo en bank.parser.js#parseBBVA.
 *
 * Uso:
 *   node src/banks/scripts/diag-dedup-folios-recurrentes.js
 */

require('dotenv').config();

const { connectMongo, disconnectMongo } = require('../../config/database.mongo');
const BankMovement = require('../domains/banks/BankMovement.model');
const { isBBVAPseudoAuth } = require('../domains/banks/bank.service');

async function main() {
  await connectMongo();

  const pipeline = [
    { $match: { isActive: true, banco: 'BBVA', numeroAutorizacion: { $ne: null } } },
    {
      $project: {
        numeroAutorizacion: 1,
        retiro: 1,
        deposito: 1,
        concepto: 1,
        fecha: 1,
        mes: { $dateToString: { format: '%Y-%m', date: '$fecha' } },
      },
    },
    {
      $group: {
        _id: { auth: '$numeroAutorizacion', retiro: '$retiro', deposito: '$deposito' },
        meses: { $addToSet: '$mes' },
        conceptos: { $addToSet: '$concepto' },
        count: { $sum: 1 },
      },
    },
    { $match: { $expr: { $gte: [{ $size: '$meses' }, 2] } } },
    { $sort: { count: -1 } },
  ];

  const candidatos = await BankMovement.aggregate(pipeline);

  // Filtrar los ya conocidos como pseudo-auth explícitos (BNET/REFBNTC/COMPENSACION/
  // cuenta enmascarada) — esos ya se tratan como null en imports nuevos, el ruido
  // que queda en BD es historico y no representa riesgo futuro.
  const relevantes = candidatos.filter(c => !isBBVAPseudoAuth('BBVA', c._id.auth));

  console.log(`Combinaciones (auth+monto) en 2+ meses distintos: ${relevantes.length}\n`);

  for (const c of relevantes) {
    console.log(`auth=${c._id.auth} | retiro=${c._id.retiro} deposito=${c._id.deposito} | ${c.count} ocurrencias en ${c.meses.length} meses (${c.meses.sort().join(', ')})`);
    for (const concepto of c.conceptos) {
      console.log(`    - ${concepto}`);
    }
  }

  await disconnectMongo();
  process.exit(0);
}

main().catch((err) => { console.error(err); process.exit(1); });
