'use strict';

// azteca.estado-cuenta.test.js — Fase 3 (PR3g) de "Conciliación Bancaria
// contra Estado de Cuenta Real" (sdd/conciliacion-bancaria-estado-cuenta-real).
//
// Cubre la máquina de estados Azteca (azteca.estado-cuenta.js) con
// `VisualLine[]` armadas a partir de texto/posiciones REALES (extraídas con
// pdf-lines.js contra los 3 PDFs del usuario, ago/sep/oct-2026 — ver cabecera
// de azteca.estado-cuenta.js para el detalle de la verificación empírica),
// nunca inventadas por analogía con BBVA/Banamex. Acotado a lo indispensable
// para los casos reales encontrados (código opcional, folio fijo descartado,
// referencia vacía, self-check con saldo en cada línea) — no reescribe la
// suite completa del dominio.

const { parseEstadoCuentaAzteca } = require('./azteca.estado-cuenta');

// ── Helpers de construcción de VisualLine[] (mismo patrón que banamex.estado-cuenta.test.js) ──

function tok(str, x, xEnd) {
  return { str, x, xEnd: xEnd !== undefined ? xEnd : x + str.length * 6 };
}

function linea(page, y, tokens) {
  return { page, y, tokens, text: tokens.map((t) => t.str).join(' ') };
}

function lineaPreambulo({
  dDesde = '01', dHasta = '31', mesNombre = 'AGOSTO', anio = '2026',
  saldoInicial = '81,534.24', saldoFinal = '30,634.38',
  depositosMonto = '2,402,304.91', retirosMonto = '2,453,204.77',
} = {}) {
  return [
    linea(1, 786, [tok(`PERIODO:`, 200), tok('DEL', 250), tok(dDesde, 280), tok('AL', 310), tok(dHasta, 340), tok('DE', 370), tok(mesNombre, 400), tok(anio, 460)]),
    linea(1, 586, [tok(`SALDO`, 10), tok('INICIAL', 60), tok('DEL', 110), tok(`PERIODO:`, 140), tok(saldoInicial, 200)]),
    linea(1, 573, [tok(`DEPOSITOS`, 10), tok('/', 90), tok('ABONOS', 100), tok('(+):', 160), tok(depositosMonto, 200)]),
    linea(1, 546, [tok(`RETIROS`, 10), tok('/', 80), tok('CARGOS', 90), tok('(-):', 150), tok(retirosMonto, 200)]),
    linea(1, 496, [tok(`SALDO`, 10), tok('FINAL:', 60), tok(saldoFinal, 110), tok('TOTAL', 200), tok('DE', 250), tok('IMPUESTOS', 280), tok('RETENIDOS:', 340), tok('0.00', 420)]),
    linea(1, 180, [
      tok('Fecha', 11, 50), tok('Op.', 55, 58), tok('Fecha', 62, 102), tok('Val.', 103, 109),
      tok('No.', 119, 130), tok('Mov.', 131, 153), tok('C', 172.8, 178.6), tok('ó', 178.6, 183.5), tok('digo', 183.5, 200.4),
      tok('Concepto', 271.7, 308.6), tok('Cargo', 394.8, 417.9), tok('Abono', 468.1, 493.4), tok('Saldo', 542.7, 564.5),
    ]),
  ];
}

/**
 * Línea principal de movimiento: 2 fechas ISO + No.Mov + [código opcional] +
 * concepto (puede venir como 1+ tokens) + Cargo + Abono + Saldo. `codigo:
 * null` reproduce el caso real confirmado (ej. "DEPOSITO CORRESPONSALES",
 * "IVA DE LA COMISION") donde el token de código está simplemente ausente —
 * el primer token de concepto SIEMPRE arranca en x≈212.9 exista o no código
 * (ver UMBRAL_X_CODIGO_MAX en azteca.estado-cuenta.js).
 */
function movimiento({
  page = 2, y = 700, fecha, movNo, codigo = null, concepto, cargo = '0.00', abono = '0.00', saldo,
}) {
  const tokens = [tok(fecha, 9.8, 50.7), tok(fecha, 58.6, 99.5), tok(movNo, 112.9, 135.2)];
  if (codigo !== null) {
    tokens.push(tok(codigo, 167.3, 167.3 + codigo.length * 4.5));
  }
  tokens.push(tok(concepto, 212.9, 212.9 + concepto.length * 5));
  tokens.push(tok(cargo, 405, 436.7));
  tokens.push(tok(abono, 479.1, 514.7));
  tokens.push(tok(saldo, 542.4, 582.4));
  return linea(page, y, tokens);
}

function continuacion(page, y, texto) {
  return linea(page, y, [tok(texto, 55, 55 + texto.length * 5)]);
}

function lineaGlosario(page = 30, y = 806.4) {
  return linea(page, y, [tok('Glosario', 10)]);
}

// ── Casos reales ────────────────────────────────────────────────────────────

describe('parseEstadoCuentaAzteca — SPEI recibido (código 213), caso real Banamex-6971/Azteca ago-2026', () => {
  test('arma concepto con TODAS las continuaciones y extrae RASTREO/REFERENCIA reales', () => {
    const lineas = [
      ...lineaPreambulo({ saldoFinal: '82,434.50', depositosMonto: '900.26', retirosMonto: '0.00' }),
      movimiento({
        fecha: '2026-08-01', movNo: '13056', codigo: '213',
        concepto: 'TRANSFERENCIA SPEI A SU FAVO', abono: '900.26', saldo: '82,434.50',
      }),
      continuacion(2, 655, 'R'),
      continuacion(2, 645, 'EMISOR: Mercado Pago W'),
      continuacion(2, 635, 'CUENTA: 722969010205005552'),
      continuacion(2, 625, 'NOMBRE ORIGEN: DANNA SACRSXIL S'),
      continuacion(2, 615, 'ANCHEZ GUERRERO'),
      continuacion(2, 605, 'RASTREO: CPO170713791151'),
      continuacion(2, 595, 'REFERENCIA: 3791151'),
      continuacion(2, 585, 'CONCEPTO: MERCADO*PAGO'),
      lineaGlosario(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaAzteca(lineas);

    expect(movimientos).toHaveLength(1);
    const [m] = movimientos;
    expect(m.fecha.toISOString()).toBe('2026-08-01T12:00:00.000Z');
    expect(m.deposito).toBe(900.26);
    expect(m.retiro).toBeNull();
    expect(m.saldo).toBe(82434.50);
    expect(m.numeroAutorizacion).toBe('CPO170713791151'); // RASTREO, alfanumérico, SIN normalizeAuthNum
    expect(m.referenciaNumerica).toBe('3791151');
    expect(m.concepto).toContain('TRANSFERENCIA SPEI A SU FAVO');
    expect(m.concepto).toContain('EMISOR: Mercado Pago W');
  });
});

describe('parseEstadoCuentaAzteca — traspaso interno (código 160): FOLIO descartado a propósito', () => {
  test('FOLIO repetido entre traspasos distintos NUNCA alimenta numeroAutorizacion/referenciaNumerica', () => {
    const lineas = [
      ...lineaPreambulo({ saldoInicial: '84,791.49', saldoFinal: '92,146.79', depositosMonto: '7,355.30', retirosMonto: '0.00' }),
      movimiento({
        fecha: '2026-08-03', movNo: '13060', codigo: '160',
        concepto: 'TRASPASO BANCA EMPRESARIA', abono: '5,116.56', saldo: '89,908.05',
      }),
      continuacion(2, 496, 'L AZTECA TERCEROS'),
      continuacion(2, 487, 'CANAL: BANCA DIGITAL'),
      continuacion(2, 477, 'CUENTA: 45140110955604'),
      continuacion(2, 468, 'CLIENTE: AARON PEÑA JOAQUIN'),
      continuacion(2, 459, 'FOLIO: 9346985'), // mismo folio que OTRO traspaso real a un destinatario distinto
      continuacion(2, 450, 'TRASPASO 45140110955604'),
      movimiento({
        fecha: '2026-08-03', movNo: '13061', codigo: '160',
        concepto: 'TRASPASO ENTRE CUENTAS', abono: '2,238.74', saldo: '92,146.79',
      }),
      continuacion(2, 420, 'CUENTA: 19731301971556'),
      continuacion(2, 410, 'CLIENTE: OTRA PERSONA DISTINTA'),
      continuacion(2, 400, 'FOLIO: 9346985'), // mismo folio, destinatario distinto, mismo día
      continuacion(2, 390, 'TRASPASO 19731301971556'),
      lineaGlosario(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaAzteca(lineas);

    expect(movimientos).toHaveLength(2);
    for (const m of movimientos) {
      expect(m.numeroAutorizacion).toBeNull();
      expect(m.referenciaNumerica).toBeNull();
    }
  });
});

describe('parseEstadoCuentaAzteca — depósito en efectivo (código 000): sin rastreo/referencia, no debe crashear', () => {
  test('ids quedan null, concepto incluye la continuación de sucursal/hora', () => {
    const lineas = [
      ...lineaPreambulo({ saldoInicial: '83,334.76', saldoFinal: '84,790.49', depositosMonto: '1,455.73', retirosMonto: '0.00' }),
      movimiento({
        fecha: '2026-08-02', movNo: '13058', codigo: '000',
        concepto: 'DEPOSITO EN EFECTIVO SUCURS', abono: '1,455.73', saldo: '84,790.49',
      }),
      continuacion(2, 629, 'AL 351L 15:30:51 GMT-6'),
      lineaGlosario(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaAzteca(lineas);

    expect(movimientos).toHaveLength(1);
    const [m] = movimientos;
    expect(m.numeroAutorizacion).toBeNull();
    expect(m.referenciaNumerica).toBeNull();
    expect(m.concepto).toBe('DEPOSITO EN EFECTIVO SUCURS | AL 351L 15:30:51 GMT-6');
  });
});

describe('parseEstadoCuentaAzteca — código de movimiento OPCIONAL (hallazgo real no anticipado)', () => {
  test('movimiento sin ningún token de código ("IVA DE LA COMISION") se parsea igual que uno con código', () => {
    const lineas = [
      ...lineaPreambulo({ saldoInicial: '18,268.67', saldoFinal: '17,345.37', depositosMonto: '0.00', retirosMonto: '923.30' }),
      movimiento({
        fecha: '2026-08-04', movNo: '13085', codigo: null,
        concepto: 'IVA DE LA COMISION', cargo: '923.30', saldo: '17,345.37',
      }),
      lineaGlosario(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaAzteca(lineas);

    expect(movimientos).toHaveLength(1);
    const [m] = movimientos;
    expect(m.concepto).toBe('IVA DE LA COMISION');
    expect(m.retiro).toBe(923.30);
    expect(m.deposito).toBeNull();
  });
});

describe('parseEstadoCuentaAzteca — self-check de saldo corrido (cada línea trae su propio saldo, no solo el cierre del día)', () => {
  test('encadena 3 movimientos consistentes sin lanzar ESTADO_CUENTA_INCONSISTENTE', () => {
    const lineas = [
      ...lineaPreambulo({ saldoInicial: '100.00', saldoFinal: '130.00', depositosMonto: '50.00', retirosMonto: '20.00' }),
      movimiento({ fecha: '2026-08-01', movNo: '1', codigo: '213', concepto: 'UNO', abono: '30.00', saldo: '130.00' }),
      movimiento({ fecha: '2026-08-02', movNo: '2', codigo: '160', concepto: 'DOS', abono: '20.00', saldo: '150.00' }),
      movimiento({ fecha: '2026-08-03', movNo: '3', codigo: '000', concepto: 'TRES', cargo: '20.00', saldo: '130.00' }),
      lineaGlosario(),
    ];

    expect(() => parseEstadoCuentaAzteca(lineas)).not.toThrow();
  });

  test('saldo corrido inconsistente lanza ESTADO_CUENTA_INCONSISTENTE', () => {
    const lineas = [
      ...lineaPreambulo({ saldoInicial: '100.00' }),
      movimiento({ fecha: '2026-08-01', movNo: '1', codigo: '213', concepto: 'UNO', abono: '30.00', saldo: '999.00' }), // no cuadra: 100+30 != 999
      lineaGlosario(),
    ];

    expect(() => parseEstadoCuentaAzteca(lineas)).toThrow(/no cuadra/i);
  });

  test('"SALDO FINAL" declarado que no coincide con el último movimiento lanza ESTADO_CUENTA_INCONSISTENTE', () => {
    const lineas = [
      ...lineaPreambulo({ saldoInicial: '100.00', saldoFinal: '999.00', depositosMonto: '30.00', retirosMonto: '0.00' }), // declarado no coincide con el real de abajo
      movimiento({ fecha: '2026-08-01', movNo: '1', codigo: '213', concepto: 'UNO', abono: '30.00', saldo: '130.00' }),
      lineaGlosario(),
    ];

    expect(() => parseEstadoCuentaAzteca(lineas)).toThrow(/SALDO FINAL/i);
  });

  test('suma de depósitos declarada que no coincide con los movimientos parseados lanza ESTADO_CUENTA_INCONSISTENTE', () => {
    const lineas = [
      ...lineaPreambulo({ saldoInicial: '100.00', saldoFinal: '130.00', depositosMonto: '999.00' }),
      movimiento({ fecha: '2026-08-01', movNo: '1', codigo: '213', concepto: 'UNO', abono: '30.00', saldo: '130.00' }),
      lineaGlosario(),
    ];

    expect(() => parseEstadoCuentaAzteca(lineas)).toThrow(/suma de depósitos no cuadra/i);
  });
});

describe('parseEstadoCuentaAzteca — layout no reconocido', () => {
  test('cargo Y abono simultáneos en el mismo movimiento lanza LAYOUT_NO_RECONOCIDO', () => {
    const lineas = [
      ...lineaPreambulo(),
      movimiento({ fecha: '2026-08-01', movNo: '1', codigo: '213', concepto: 'UNO', cargo: '10.00', abono: '20.00', saldo: '110.00' }),
      lineaGlosario(),
    ];

    expect(() => parseEstadoCuentaAzteca(lineas)).toThrow(/Cargo Y Abono simultáneos/);
  });

  test('sin encabezado de columnas en todo el documento lanza LAYOUT_NO_RECONOCIDO', () => {
    const lineas = [linea(1, 786, [tok('nada', 10)])];

    expect(() => parseEstadoCuentaAzteca(lineas)).toThrow(/encabezado de columnas/);
  });
});

describe('parseEstadoCuentaAzteca — Glosario descarta todo lo posterior (catálogo de códigos, nunca movimientos)', () => {
  test('filas del glosario después de "Glosario" no se interpretan como movimientos', () => {
    const lineas = [
      ...lineaPreambulo({ saldoInicial: '100.00', saldoFinal: '130.00', depositosMonto: '30.00', retirosMonto: '0.00' }),
      movimiento({ fecha: '2026-08-01', movNo: '1', codigo: '213', concepto: 'UNO', abono: '30.00', saldo: '130.00' }),
      lineaGlosario(),
      linea(30, 770, [tok('483', 10), tok('__', 60), tok('Deposito', 100), tok('préstamo', 160), tok('Chedraui', 220), tok('__', 280)]),
    ];

    const { lineas: movimientos } = parseEstadoCuentaAzteca(lineas);
    expect(movimientos).toHaveLength(1);
  });
});
