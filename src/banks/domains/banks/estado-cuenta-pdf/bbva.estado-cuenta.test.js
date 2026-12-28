'use strict';

// bbva.estado-cuenta.test.js — Fase 3 (PR3c) de "Conciliación Bancaria contra
// Estado de Cuenta Real" (sdd/conciliacion-bancaria-estado-cuenta-real),
// tareas 3.6-3.7 de tasks.md.
//
// Cubre la máquina de estados BBVA (bbva.estado-cuenta.js) con `VisualLine[]`
// armadas A MANO (design.md "Testing Strategy": fixtures ficticias que imitan
// la forma real del layout, NUNCA los PDF reales del usuario). NO cubre
// pdf-lines.js (ya probado en PR3b) ni el self-check compartido de totales/
// saldo (tarea 3.10, todavía no existe — ver el test "totalesDeclarados" más
// abajo para el límite exacto de responsabilidad de ESTE módulo).

const { parseEstadoCuentaBBVA } = require('./bbva.estado-cuenta');

// ── Helpers de construcción de VisualLine[] ─────────────────────────────────

function tok(str, x, xEnd) {
  return { str, x, xEnd: xEnd !== undefined ? xEnd : x + str.length * 6 };
}

function linea(page, y, tokens) {
  return { page, y, tokens, text: tokens.map((t) => t.str).join(' ') };
}

// Bandas de columna por defecto reusadas en toda la suite: CARGOS a la
// izquierda (xEnd=366), ABONOS a la derecha (xEnd=456) — mismo patrón de
// pdf-lines.test.js.
const X_FECHA = 50;
const X_CARGOS_END = 366;
const X_ABONOS_END = 456;

function lineaPeriodo(desde, hasta) {
  return linea(1, 800, [
    tok('Periodo', 50), tok('DEL', 110), tok(desde, 140), tok('AL', 210), tok(hasta, 240),
  ]);
}

function lineaEncabezadoColumnas(page = 1, y = 790) {
  return linea(page, y, [
    tok('FECHA', X_FECHA), tok('COD.', 150), tok('DESCRIPCIÓN', 200),
    tok('REFERENCIA', 280), tok('CARGOS', 300, X_CARGOS_END), tok('ABONOS', 420, X_ABONOS_END),
  ]);
}

// Simula el "drift" de tokenización (CRITICAL #1, revisión de risk/
// resilience/reliability): el texto concatenado SÍ contiene las 3 subcadenas
// (FECHA/CARGOS/ABONOS), así que `_esEncabezadoColumnas` da `true`, pero el
// token de ABONOS viene pegado a otro símbolo ("ABONOS:") y por eso nunca
// matchea el patrón exacto `^ABONOS$` de `derivarBandasColumna` -> solo se
// deriva la banda de CARGOS.
function lineaEncabezadoColumnasDrift(page = 1, y = 790) {
  return linea(page, y, [
    tok('FECHA', X_FECHA), tok('COD.', 150), tok('DESCRIPCIÓN', 200),
    tok('REFERENCIA', 280), tok('CARGOS', 300, X_CARGOS_END), tok('ABONOS:', 420, X_ABONOS_END),
  ]);
}

function preambulo(desde = '01/12/2026', hasta = '31/12/2026') {
  return [lineaPeriodo(desde, hasta), lineaEncabezadoColumnas()];
}

function pieDePagina(page = 1, y = 100) {
  return linea(page, y, 'BBVA MEXICO, S.A., INSTITUCION DE BANCA MULTIPLE'.split(' ').map((p, i) => tok(p, 50 + i * 60)));
}

function aviso(page, y, texto) {
  // Deliberadamente a la izquierda del borde de FECHA (x=50) — simula el
  // aviso interleaved de la página 1 (design.md D.1/D.2 punto 3: "lines
  // outside the description band").
  let x = 5;
  const tokens = texto.split(' ').map((palabra) => {
    const t = tok(palabra, x);
    x += palabra.length * 7 + 10;
    return t;
  });
  return linea(page, y, tokens);
}

// Bloque de encabezado repetido de página (verificación empírica 2026-12-22
// contra el PDF real, 244/244 páginas, ver comentario "Encabezado repetido de
// página" en bbva.estado-cuenta.js): título + alias de cuenta (texto libre,
// distinto por cliente) + "PAGINA n / m" + "No. Cuenta" + "No. Cliente", todo
// con X a la derecha de la banda de descripción (x>300 en el documento real).
function encabezadoRepetidoDePagina(page, yInicio = 773) {
  return [
    linea(page, yInicio, [tok('Estado', 496), tok('de', 530), tok('Cuenta', 550)]),
    linea(page, yInicio - 12, [tok('ALIAS', 411), tok('DE', 460), tok('CUENTA', 480)]),
    linea(page, yInicio - 23, [tok(`PAGINA ${page} / 244`, 523)]),
    linea(page, yInicio - 61, [tok('No.', 338), tok('Cuenta', 360), tok('0109031014', 400)]),
    linea(page, yInicio - 78, [tok('No.', 338), tok('Cliente', 360), tok('B7022027', 400)]),
  ];
}

// Aviso transitorio de cambio de formato (verificación empírica 2026-12-22,
// ver RE_AVISO_INICIO/RE_AVISO_FIN en bbva.estado-cuenta.js): párrafo de 5
// líneas, con X DENTRO de la banda de descripción (a diferencia de `aviso()`
// de arriba, que simula el caso YA cubierto por el filtro de banda-X).
function avisoModificacion(page, yInicio) {
  const PARRAFO = [
    'Estimado Cliente,',
    'Su Estado de Cuenta ha sido modificado.',
    'También le informamos que su Contrato ha sido modificado,',
    'el cual puede consultarlo en cualquier sucursal.',
    'Con BBVA adelante.',
  ];
  return PARRAFO.map((texto, i) => continuacion(page, yInicio - i * 14, texto));
}

function continuacion(page, y, texto) {
  let x = 55;
  const tokens = texto.split(' ').map((palabra) => {
    const t = tok(palabra, x);
    x += palabra.length * 7 + 10;
    return t;
  });
  return linea(page, y, tokens);
}

/**
 * Línea de INICIO de movimiento: `DD/MMM DD/MMM COD DESCRIPCION <importe>
 * [saldoOperacion] [saldoLiquidacion]` (design.md D.1 + verificación empírica
 * de 2 saldos por día, ver cabecera de bbva.estado-cuenta.js). `montoXEnd`
 * decide la columna (cargo/abono) vía la banda más cercana.
 *
 * `saldoStr` (legado, mantenido por los fixtures existentes) imprime un
 * ÚNICO token de saldo (caso OPER=LIQ colapsado). Para el caso real con 2
 * saldos distintos, usar `saldoOperacionStr`+`saldoLiquidacionStr`.
 */
function inicioMovimiento({
  page = 1, y, fecha, cod = 'N06', descripcion, montoStr, montoXEnd,
  saldoStr = null, saldoOperacionStr = null, saldoLiquidacionStr = null,
}) {
  const tokens = [tok(fecha, 50), tok(fecha, 100), tok(cod, 150)];
  let x = 200;
  for (const palabra of descripcion.split(' ')) {
    tokens.push(tok(palabra, x));
    x += palabra.length * 7 + 10;
  }
  tokens.push(tok(montoStr, x, montoXEnd));
  if (saldoOperacionStr && saldoLiquidacionStr) {
    let xSaldo = montoXEnd + 60;
    tokens.push(tok(saldoOperacionStr, xSaldo, xSaldo + saldoOperacionStr.length * 6));
    xSaldo += saldoOperacionStr.length * 6 + 20;
    tokens.push(tok(saldoLiquidacionStr, xSaldo, xSaldo + saldoLiquidacionStr.length * 6));
  } else if (saldoStr) {
    const xSaldo = montoXEnd + 60;
    tokens.push(tok(saldoStr, xSaldo, xSaldo + saldoStr.length * 6));
  }
  return linea(page, y, tokens);
}

function lineaFin(cCant, cMonto, aCant, aMonto, page = 1, y = 50) {
  return linea(page, y, [
    tok('TOTAL', 50), tok('DE', 90), tok('MOVIMIENTOS', 110),
    tok('CARGOS', 200), tok(String(cCant), 260), tok(`$${cMonto}`, 280),
    tok('ABONOS', 360), tok(String(aCant), 420), tok(`$${aMonto}`, 440),
  ]);
}

describe('parseEstadoCuentaBBVA', () => {
  test('agrupa de 1 a 4 líneas de continuación en un único movimiento', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'PAGO SERVICIO LUZ', montoStr: '1,234.56', montoXEnd: X_CARGOS_END,
      }),
      continuacion(1, 730, 'BNET 0000000001 texto'),
      continuacion(1, 720, 'Ref. 0000045678'),
      continuacion(1, 710, 'CLABE 012180001234567890'),
      continuacion(1, 700, 'RASTREO ABC123XYZ'),
      lineaFin(1, '1,234.56', 0, '0.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(1);
    const [mov] = movimientos;
    expect(mov.idx).toBe(1);
    expect(mov.concepto).toBe(
      'PAGO SERVICIO LUZ | BNET 0000000001 texto | Ref. 0000045678 | CLABE 012180001234567890 | RASTREO ABC123XYZ',
    );
    expect(mov.retiro).toBe(1234.56);
    expect(mov.deposito).toBeNull();
    expect(mov.saldo).toBeNull();
    expect(mov.saldoOperacion).toBeNull();
  });

  test('mantiene un movimiento abierto cuando sus líneas de continuación cruzan un salto de página', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        page: 1, y: 740, fecha: '05/DIC', descripcion: 'TRANSFERENCIA SPEI', montoStr: '500.00', montoXEnd: X_ABONOS_END,
      }),
      continuacion(1, 730, 'Ref. 0000099999'),
      // Página 2: BBVA repite el encabezado de columnas ANTES de que reanude
      // el detalle (verificación empírica 2026-12-22 contra el PDF real,
      // 244/244 páginas) — el fixture original (PR3c, sintético, nunca
      // probado contra un PDF real) omitía este repetido y saltaba directo a
      // la continuación, algo que nunca ocurre en el documento real. Sigue el
      // MISMO movimiento (sin línea de inicio nueva) antes de cerrarse con el
      // marcador de fin.
      lineaEncabezadoColumnas(2, 790),
      continuacion(2, 770, 'CLAVE RASTREO XYZ987'),
      lineaFin(0, '0.00', 1, '500.00', 2, 700),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(1);
    expect(movimientos[0].concepto).toBe(
      'TRANSFERENCIA SPEI | Ref. 0000099999 | CLAVE RASTREO XYZ987',
    );
    expect(movimientos[0].deposito).toBe(500.00);
  });

  test('aviso transitorio de cambio de formato ("Estimado Cliente,"..."Con BBVA adelante.") no se absorbe como concepto (Caso real 2026-12-22, estado BBVA 10/2026)', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '01/DIC', descripcion: 'INTERESES GANADOS', montoStr: '54.37', montoXEnd: X_ABONOS_END,
      }),
      ...avisoModificacion(1, 700),
      lineaFin(0, '0.00', 1, '54.37'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(1);
    expect(movimientos[0].concepto).toBe('INTERESES GANADOS');
    expect(movimientos[0].deposito).toBe(54.37);
  });

  test('encabezado repetido de página (título/alias de cuenta/No. de página/No. Cuenta/No. Cliente) no se absorbe como concepto al cruzar un salto de página (Caso real 2026-12-22, estado BBVA 10/2026)', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        page: 1, y: 740, fecha: '01/DIC', descripcion: 'DEPOSITO EN EFECTIVO', montoStr: '1,192.00', montoXEnd: X_ABONOS_END,
      }),
      ...encabezadoRepetidoDePagina(2),
      lineaEncabezadoColumnas(2, 661),
      inicioMovimiento({
        page: 2, y: 635, fecha: '02/DIC', descripcion: 'OTRO MOVIMIENTO', montoStr: '10.00', montoXEnd: X_CARGOS_END,
      }),
      lineaFin(1, '10.00', 1, '1,192.00', 2, 600),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(2);
    expect(movimientos[0].concepto).toBe('DEPOSITO EN EFECTIVO');
    expect(movimientos[0].deposito).toBe(1192.00);
    expect(movimientos[1].concepto).toBe('OTRO MOVIMIENTO');
  });

  test('el saldo solo se imprime en el último movimiento del día y se propaga hacia atrás, sin cruzar a otro día', () => {
    const lineas = [
      ...preambulo(),
      // Día 1: 3 movimientos, solo el último trae saldo impreso.
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'CARGO UNO', montoStr: '100.00', montoXEnd: X_CARGOS_END,
      }),
      inicioMovimiento({
        y: 730, fecha: '05/DIC', descripcion: 'CARGO DOS', montoStr: '200.00', montoXEnd: X_CARGOS_END,
      }),
      inicioMovimiento({
        y: 720, fecha: '05/DIC', descripcion: 'CARGO TRES', montoStr: '300.00', montoXEnd: X_CARGOS_END, saldoStr: '9,400.00',
      }),
      // Día 2: un movimiento con su propio saldo — no debe heredar nada del día 1.
      inicioMovimiento({
        y: 710, fecha: '06/DIC', descripcion: 'ABONO CUATRO', montoStr: '50.00', montoXEnd: X_ABONOS_END, saldoStr: '9,450.00',
      }),
      lineaFin(3, '600.00', 1, '50.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(4);
    const [uno, dos, tres, cuatro] = movimientos;
    expect(uno.saldo).toBe(9400.00);
    expect(dos.saldo).toBe(9400.00);
    expect(tres.saldo).toBe(9400.00);
    expect(cuatro.saldo).toBe(9450.00);
    // Un único token de saldo impreso -> colapso OPER=LIQ (ver cabecera del
    // archivo fuente): saldoOperacion queda igual a saldo, nunca null.
    expect(uno.saldoOperacion).toBe(9400.00);
    expect(dos.saldoOperacion).toBe(9400.00);
    expect(tres.saldoOperacion).toBe(9400.00);
    expect(cuatro.saldoOperacion).toBe(9450.00);
  });

  test('BBVA imprime 2 saldos por día (OPERACIÓN y LIQUIDACIÓN); saldo=LIQUIDACIÓN y saldoOperacion se propagan por separado', () => {
    const lineas = [
      ...preambulo(),
      // Día 1: fecha OPER != fecha LIQ -> ambos saldos difieren. Solo el
      // último movimiento del día trae los 2 saldos impresos.
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'CARGO UNO', montoStr: '100.00', montoXEnd: X_CARGOS_END,
      }),
      inicioMovimiento({
        y: 730,
        fecha: '05/DIC',
        descripcion: 'CARGO DOS',
        montoStr: '200.00',
        montoXEnd: X_CARGOS_END,
        saldoOperacionStr: '8,500.00',
        saldoLiquidacionStr: '9,200.00',
      }),
      // Día 2: también con los 2 saldos, para confirmar que no se cruzan.
      // saldoOperacionStr = 8,500.00 + 50.00 (abono) = 8,550.00 — a
      // diferencia de saldoLiquidacionStr (deliberadamente NO correlativo:
      // hallazgo empírico real post-apply, ver self-check en
      // bbva.estado-cuenta.js, validarSaldoCorrido corre contra
      // `saldoOperacion`, NUNCA contra `saldo`/LIQUIDACIÓN, porque la fecha de
      // liquidación puede ir desfasada de la fecha de operación y rompe la
      // suma secuencial simple que exige el self-check compartido).
      inicioMovimiento({
        y: 720,
        fecha: '06/DIC',
        descripcion: 'ABONO TRES',
        montoStr: '50.00',
        montoXEnd: X_ABONOS_END,
        saldoOperacionStr: '8,550.00',
        saldoLiquidacionStr: '9,250.00',
      }),
      lineaFin(2, '300.00', 1, '50.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(3);
    const [uno, dos, tres] = movimientos;

    // Día 1: ambos movimientos heredan los 2 saldos del cierre del día 1.
    expect(uno.saldo).toBe(9200.00);
    expect(uno.saldoOperacion).toBe(8500.00);
    expect(dos.saldo).toBe(9200.00);
    expect(dos.saldoOperacion).toBe(8500.00);

    // Día 2: no hereda nada del día 1.
    expect(tres.saldo).toBe(9250.00);
    expect(tres.saldoOperacion).toBe(8550.00);
  });

  test('descarta el aviso interleaved de la página 1 (fuera de la banda de descripción), incluso entre 2 movimientos', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'CARGO UNO', montoStr: '100.00', montoXEnd: X_CARGOS_END,
      }),
      aviso(1, 735, 'Estimado Cliente a partir de enero cambian condiciones'),
      inicioMovimiento({
        y: 730, fecha: '05/DIC', descripcion: 'ABONO DOS', montoStr: '200.00', montoXEnd: X_ABONOS_END, saldoStr: '9,900.00',
      }),
      lineaFin(1, '100.00', 1, '200.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(2);
    expect(movimientos[0].concepto).toBe('CARGO UNO');
    expect(movimientos[1].concepto).toBe('ABONO DOS');
    expect(movimientos.some((m) => m.concepto.includes('Estimado'))).toBe(false);
  });

  test('descarta encabezado y pie de página repetidos sin cortar el movimiento abierto', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        page: 1, y: 740, fecha: '05/DIC', descripcion: 'CARGO UNO', montoStr: '100.00', montoXEnd: X_CARGOS_END,
      }),
      pieDePagina(1, 100),
      lineaEncabezadoColumnas(2, 790),
      inicioMovimiento({
        page: 2, y: 740, fecha: '06/DIC', descripcion: 'ABONO DOS', montoStr: '200.00', montoXEnd: X_ABONOS_END, saldoStr: '9,900.00',
      }),
      lineaFin(1, '100.00', 1, '200.00', 2, 50),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(2);
    expect(movimientos[0].concepto).toBe('CARGO UNO');
    expect(movimientos[1].concepto).toBe('ABONO DOS');
  });

  test('distingue depósito de retiro únicamente por la posición X del monto bajo CARGOS/ABONOS', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'COMISION COBRADA', montoStr: '7,097.50', montoXEnd: X_CARGOS_END,
      }),
      inicioMovimiento({
        y: 730, fecha: '05/DIC', descripcion: 'COMISION COBRADA', montoStr: '7,097.50', montoXEnd: X_ABONOS_END, saldoStr: '1,000.00',
      }),
      lineaFin(1, '7,097.50', 1, '7,097.50'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(2);
    expect(movimientos[0].retiro).toBe(7097.50);
    expect(movimientos[0].deposito).toBeNull();
    expect(movimientos[1].deposito).toBe(7097.50);
    expect(movimientos[1].retiro).toBeNull();
  });

  test("'Ref. COMP SPEI' no numérico -> referenciaNumerica null", () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'MORA SPEI NORMABANXICO', montoStr: '500.00', montoXEnd: X_ABONOS_END,
      }),
      continuacion(1, 730, 'Ref. COMP SPEI'),
      lineaFin(0, '0.00', 1, '500.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos[0].referenciaNumerica).toBeNull();
  });

  test('un Ref. numérico se normaliza (ceros a la izquierda fuera) y todo-ceros da null', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'DEPOSITO UNO', montoStr: '500.00', montoXEnd: X_ABONOS_END,
      }),
      continuacion(1, 730, 'Ref. 0000045678'),
      inicioMovimiento({
        y: 720, fecha: '05/DIC', descripcion: 'DEPOSITO DOS', montoStr: '600.00', montoXEnd: X_ABONOS_END, saldoStr: '1,100.00',
      }),
      continuacion(1, 710, 'Ref. 0000000000'),
      lineaFin(0, '0.00', 2, '1,100.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos[0].referenciaNumerica).toBe('45678');
    expect(movimientos[1].referenciaNumerica).toBeNull();
  });

  test('reusa las guardas de bank-ids.js (cuenta enmascarada) para numeroAutorizacion, sin usar su referenciaNumerica inferida', () => {
    // Caso real documentado en bank-ids.js: "DEPOSITO EFECTIVO PRACTIC /
    // ******1014 MATELECTRICO 4908 FOLIO:0097" — el token tras '/' es una
    // cuenta enmascarada (no una autorización real) y debe anularse a null.
    // El PDF real NO trae un campo "Ref." propio en este movimiento, así que
    // referenciaNumerica debe quedar null aunque "FOLIO:0097" esté en el
    // concepto (ver comentario de diseño en bbva.estado-cuenta.js).
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'DEPOSITO EFECTIVO PRACTIC', montoStr: '500.00', montoXEnd: X_ABONOS_END,
      }),
      continuacion(1, 730, '/ ******1014 MATELECTRICO 4908 FOLIO:0097'),
      lineaFin(0, '0.00', 1, '500.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos[0].numeroAutorizacion).toBeNull();
    expect(movimientos[0].referenciaNumerica).toBeNull();
  });

  test('resuelve el año con rollover diciembre->enero usando el FIN del período como corte', () => {
    const lineas = [
      ...preambulo('26/12/2026', '25/01/2027'),
      inicioMovimiento({
        y: 740, fecha: '30/DIC', descripcion: 'CARGO FIN DE AÑO', montoStr: '100.00', montoXEnd: X_CARGOS_END,
      }),
      inicioMovimiento({
        y: 730, fecha: '05/ENE', descripcion: 'ABONO AÑO NUEVO', montoStr: '200.00', montoXEnd: X_ABONOS_END,
      }),
      lineaFin(1, '100.00', 1, '200.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos[0].fecha).toEqual(new Date(Date.UTC(2026, 11, 30, 12)));
    expect(movimientos[1].fecha).toEqual(new Date(Date.UTC(2027, 0, 5, 12)));
  });

  test('totalesDeclarados que no cuadran con los movimientos reales -> 422 ESTADO_CUENTA_INCONSISTENTE (self-check, tarea 3.10)', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'UNICO MOVIMIENTO', montoStr: '100.00', montoXEnd: X_CARGOS_END,
      }),
      // Totales deliberadamente INCONSISTENTES con el único movimiento real
      // de arriba — el self-check compartido (self-check.js, wireado en esta
      // unidad) debe fallar ruidosamente en vez de devolver `lineas` parcial.
      lineaFin(99, '99,999.99', 50, '50,000.00'),
    ];

    expect(() => parseEstadoCuentaBBVA(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });

  test('totalesDeclarados que SÍ cuadran con los movimientos reales no lanza (self-check, tarea 3.10)', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'UNICO MOVIMIENTO', montoStr: '100.00', montoXEnd: X_CARGOS_END,
      }),
      lineaFin(1, '100.00', 0, '0.00'),
    ];

    expect(() => parseEstadoCuentaBBVA(lineas)).not.toThrow();
  });

  test('saldo corrido que no cuadra con el saldo impreso del día siguiente -> 422 ESTADO_CUENTA_INCONSISTENTE (self-check, tarea 3.10), aunque los totales declarados sí cuadren', () => {
    const lineas = [
      ...preambulo(),
      // Día 1: cierra con saldo impreso 9,000.00 — primer saldo impreso del
      // documento, se usa como ancla (BBVA no declara un saldo de apertura
      // separado, ver self-check.js). Nada que comparar todavía.
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'CARGO UNO', montoStr: '100.00', montoXEnd: X_CARGOS_END, saldoStr: '9,000.00',
      }),
      // Día 2: el saldo corrido real sería 9,000.00 + 50.00 = 9,050.00, pero
      // el PDF (ficticio) imprime 50,000.00 — una divergencia real que el
      // self-check debe detectar.
      inicioMovimiento({
        y: 730, fecha: '06/DIC', descripcion: 'ABONO DOS', montoStr: '50.00', montoXEnd: X_ABONOS_END, saldoStr: '50,000.00',
      }),
      lineaFin(1, '100.00', 1, '50.00'), // totales declarados SÍ cuadran con los movimientos reales
    ];

    expect(() => parseEstadoCuentaBBVA(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });

  test('sin encabezado de columnas reconocible (FECHA/CARGOS/ABONOS) -> 422 LAYOUT_NO_RECONOCIDO', () => {
    const lineas = [
      lineaPeriodo('01/12/2026', '31/12/2026'),
      continuacion(1, 700, 'texto que nunca forma el encabezado de columnas esperado'),
    ];

    expect(() => parseEstadoCuentaBBVA(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });

  test('encabezado con drift de tokenización que solo deriva UNA banda de columna -> 422 LAYOUT_NO_RECONOCIDO (CRITICAL #1)', () => {
    const lineas = [
      lineaPeriodo('01/12/2026', '31/12/2026'),
      lineaEncabezadoColumnasDrift(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'CARGO UNO', montoStr: '100.00', montoXEnd: X_CARGOS_END,
      }),
      lineaFin(1, '100.00', 0, '0.00'),
    ];

    expect(() => parseEstadoCuentaBBVA(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });

  test('abreviatura de mes no reconocida -> 422 LAYOUT_NO_RECONOCIDO, nunca Invalid Date silencioso (CRITICAL #2)', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/XXX', descripcion: 'CARGO MES INVENTADO', montoStr: '100.00', montoXEnd: X_CARGOS_END,
      }),
      lineaFin(1, '100.00', 0, '0.00'),
    ];

    expect(() => parseEstadoCuentaBBVA(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });

  test('reconoce la granularidad REAL de pdfjs (verificación empírica 2026-12-09 contra el PDF real de BBVA): encabezado repartido en 2 líneas ("FECHA SALDO" + "OPER LIQ COD...CARGOS ABONOS...") y movimiento con fecha LIQ+COD+descripción fundidos en 1 solo TextItem, a diferencia del patrón "1 token por palabra" que asumían los fixtures de arriba', () => {
    const lineas = [
      lineaPeriodo('01/10/2026', '31/10/2026'),
      // Encabezado REAL: NUNCA las 3 subcadenas (FECHA/CARGOS/ABONOS) juntas
      // en 1 sola línea, siempre repartidas en 2 líneas consecutivas de la
      // misma página (≈12pt de Y).
      linea(1, 212.1, [tok('FECHA', 32.5, 60.7), tok('SALDO', 522.0, 550.7)]),
      linea(1, 199.9, [
        tok('OPER', 18.1, 41.3), tok('LIQ', 50.7, 64.4), tok('COD. DESCRIPCIÓN', 85.7, 165.5),
        tok('REFERENCIA', 230.1, 283.4), tok('CARGOS', 377.2, X_CARGOS_END), tok('ABONOS', 434.4, X_ABONOS_END),
        tok('OPERACIÓN', 485.2, 534.8), tok('LIQUIDACIÓN', 548.0, 602.3),
      ]),
      // Movimiento REAL (3 tokens, no "1 por palabra"): fecha OPER sola,
      // luego "fecha LIQ + COD + descripción completa" fundidos en 1 token,
      // luego el importe.
      linea(1, 186.4, [
        tok('01/OCT', 9.8, 38.5),
        tok('01/OCT N06 PAGO CUENTA DE TERCERO', 52.2, 218.8),
        tok('4,775.36', 437.0, X_CARGOS_END),
      ]),
      lineaFin(1, '4,775.36', 0, '0.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(1);
    expect(movimientos[0].concepto).toBe('PAGO CUENTA DE TERCERO'); // COD "N06" descartado, igual que en formato legado
    expect(movimientos[0].retiro).toBe(4775.36);
    expect(movimientos[0].deposito).toBeNull();
  });

  test('un día completo sin ningún movimiento con saldo impreso deja mov.saldo en null (no hereda del día siguiente)', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({
        y: 740, fecha: '05/DIC', descripcion: 'CARGO SIN SALDO UNO', montoStr: '10.00', montoXEnd: X_CARGOS_END,
      }),
      inicioMovimiento({
        y: 730, fecha: '05/DIC', descripcion: 'CARGO SIN SALDO DOS', montoStr: '20.00', montoXEnd: X_CARGOS_END,
      }),
      inicioMovimiento({
        y: 720, fecha: '06/DIC', descripcion: 'ABONO CON SALDO', montoStr: '50.00', montoXEnd: X_ABONOS_END, saldoStr: '9,450.00',
      }),
      lineaFin(2, '30.00', 1, '50.00'),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBBVA(lineas);

    expect(movimientos).toHaveLength(3);
    expect(movimientos[0].saldo).toBeNull();
    expect(movimientos[1].saldo).toBeNull();
    expect(movimientos[2].saldo).toBe(9450.00);
  });
});
