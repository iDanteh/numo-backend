'use strict';

// santander.estado-cuenta.test.js — smoke test acotado (ver nota del usuario:
// no se construye la suite exhaustiva que tienen BBVA/Banamex/Azteca para
// este banco por ahora). Cobertura real contra los 4 PDFs reales del usuario
// (ago/sep/oct/nov-2026) ya se corrió manualmente con self-check limpio
// (totales y saldo corrido cuadran en los 4 meses) — ver cabecera de
// santander.estado-cuenta.js. Este archivo solo cubre, con datos mínimos
// construidos a mano, los 2 hallazgos estructurales propios de Santander: la
// deduplicación de tokens y la columna depósito/retiro por posición.

const { parseEstadoCuentaSantander } = require('./santander.estado-cuenta');

function tok(str, x, xEnd) {
  return { str, x, xEnd: xEnd !== undefined ? xEnd : x + str.length * 3 };
}

function linea(page, y, tokens) {
  return { page, y, tokens, text: tokens.map((t) => t.str).join(' ') };
}

function preambulo({ saldoAnterior = '180,911.92' } = {}) {
  return [
    linea(2, 669, [tok('PERIODO DEL 01-AGO-2026 AL 31-AGO-2026', 30)]),
    linea(2, 528, [tok('Detalle de movimientos cuenta de cheques.', 30)]),
    linea(2, 501, [tok(`SALDO FINAL DEL PERIODO ANTERIOR: ${saldoAnterior}`, 30)]),
    linea(2, 488, [
      tok('FECHA', 42, 65.6), tok('FOLIO', 83.9, 105.7), tok('DESCRIPCION', 118.6, 168),
      tok('DEPOSITO', 376.1, 413.4), tok('RETIRO', 449.3, 475.7), tok('SALDO', 526.2, 550.4),
    ]),
  ];
}

function movimientoDeposito({ y, fecha, folio, descripcion, monto, saldo, duplicar = false }) {
  const textoDescriptivo = `${fecha} ${folio} ${descripcion}`;
  const tokens = [tok(textoDescriptivo, 31.4, 31.4 + textoDescriptivo.length * 3)];
  if (duplicar) tokens.push(tok(textoDescriptivo, 31.4, 31.4 + textoDescriptivo.length * 3));
  tokens.push(tok(monto, 376, 413.4));
  if (duplicar) tokens.push(tok(monto, 376, 413.4));
  tokens.push(tok(saldo, 541, 579.8));
  if (duplicar) tokens.push(tok(saldo, 541, 579.8));
  return linea(2, y, tokens);
}

function movimientoRetiro({ y, fecha, folio, descripcion, monto, saldo }) {
  const textoDescriptivo = `${fecha} ${folio} ${descripcion}`;
  return linea(2, y, [
    tok(textoDescriptivo, 31.4, 31.4 + textoDescriptivo.length * 3),
    tok(monto, 451, 495.7),
    tok(saldo, 556, 580.3),
  ]);
}

function cierre({ depositosMonto, retirosMonto, saldoFinal, y = 400 } = {}) {
  return [
    linea(2, y, [tok(`TOTAL ${depositosMonto} ${retirosMonto}`, 124)]),
    linea(2, y - 14, [tok(`SALDO FINAL DEL PERIODO: ${saldoFinal}`, 366)]),
  ];
}

describe('parseEstadoCuentaSantander', () => {
  test('camino feliz: 1 depósito (duplicado por el PDF) + 1 retiro, self-check limpio', () => {
    const lineas = [
      ...preambulo(),
      movimientoDeposito({
        y: 473, fecha: '03-AGO-2026', folio: '7486560', descripcion: 'DEPOSITO EN EFECTIVO',
        monto: '39,787.00', saldo: '220,698.92', duplicar: true,
      }),
      movimientoRetiro({
        y: 464, fecha: '04-AGO-2026', folio: '9645066', descripcion: 'PAGO TRANSFERENCIA SPEI HORA 12:35:40',
        monto: '200,000.00', saldo: '20,698.92',
      }),
      ...cierre({ depositosMonto: '39,787.00', retirosMonto: '200,000.00', saldoFinal: '20,698.92' }),
    ];

    const { lineas: movimientos, periodo } = parseEstadoCuentaSantander(lineas);

    expect(periodo).toEqual({ desde: { dia: 1, mes: 8, anio: 2026 }, hasta: { dia: 31, mes: 8, anio: 2026 } });
    expect(movimientos).toHaveLength(2);
    expect(movimientos[0]).toMatchObject({ deposito: 39787, retiro: null, saldo: 220698.92 });
    expect(movimientos[0].numeroAutorizacion).toBe('7486560'); // fallback a FOLIO (sin CLAVE DE RASTREO)
    expect(movimientos[1]).toMatchObject({ deposito: null, retiro: 200000, saldo: 20698.92 });
  });

  test('FOLIO tiene prioridad sobre CLAVE DE RASTREO (SPEI) como identificador', () => {
    const lineas = [
      ...preambulo(),
      movimientoDeposito({
        y: 473, fecha: '03-AGO-2026', folio: '4727662', descripcion: 'ABONO TRANSFERENCIA SPEI HORA 10:34:21',
        monto: '13,094.47', saldo: '194,006.39',
      }),
      linea(2, 464, [tok('CLAVE DE RASTREO 7875APR1202608035611089563', 32)]),
      linea(2, 455, [tok('REF 999999', 32)]),
      ...cierre({ depositosMonto: '13,094.47', retirosMonto: '0.00', saldoFinal: '194,006.39' }),
    ];

    const { lineas: movimientos } = parseEstadoCuentaSantander(lineas);

    expect(movimientos[0].numeroAutorizacion).toBe('4727662'); // el import legado guarda el FOLIO, no la clave de rastreo
    expect(movimientos[0].referenciaNumerica).toBeNull(); // "999999" es placeholder conocido, no identificador real
  });

  test('saldo corrido inconsistente lanza ESTADO_CUENTA_INCONSISTENTE', () => {
    const lineas = [
      ...preambulo(),
      movimientoDeposito({
        y: 473, fecha: '03-AGO-2026', folio: '0000001', descripcion: 'DEPOSITO EN EFECTIVO',
        monto: '100.00', saldo: '999,999.99', // saldo inconsistente a propósito
      }),
      ...cierre({ depositosMonto: '100.00', retirosMonto: '0.00', saldoFinal: '999,999.99' }),
    ];

    expect(() => parseEstadoCuentaSantander(lineas)).toThrow(/ESTADO_CUENTA_INCONSISTENTE|no cuadra/);
  });
});
