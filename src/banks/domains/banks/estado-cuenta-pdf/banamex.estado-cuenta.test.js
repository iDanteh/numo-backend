'use strict';

// banamex.estado-cuenta.test.js — Fase 3 (PR3d) de "Conciliación Bancaria
// contra Estado de Cuenta Real" (sdd/conciliacion-bancaria-estado-cuenta-real),
// tareas 3.8-3.9 de tasks.md.
//
// Cubre la máquina de estados Banamex (banamex.estado-cuenta.js) con
// `VisualLine[]` armadas A MANO (design.md "Testing Strategy": fixtures
// ficticias que imitan la forma real del layout, NUNCA los PDF reales del
// usuario). NO cubre pdf-lines.js (ya probado en PR3b) ni el self-check
// compartido de totales/saldo (tarea 3.10, todavía no existe — mismo límite
// de responsabilidad que bbva.estado-cuenta.test.js, ver ese archivo).
//
// A diferencia de BBVA, el layout real de Banamex (verificado empíricamente
// con pdfplumber contra el PDF real del usuario, 2026-12-09, ANTES de
// implementar este módulo — ver apply-progress para el detalle de la
// verificación) tiene fecha+importe en líneas DISTINTAS: la línea de
// INICIO solo trae fecha+descripción (sin importe), y el importe (+ saldo
// opcional) llega recién en la línea `HORA hh:mm SUC nnnn <importe>
// [saldo]`, que es también la que CIERRA el movimiento (a diferencia de
// BBVA, que cierra al ver la SIGUIENTE línea de inicio).

const { parseEstadoCuentaBanamex } = require('./banamex.estado-cuenta');

// ── Helpers de construcción de VisualLine[] ─────────────────────────────────

function tok(str, x, xEnd) {
  return { str, x, xEnd: xEnd !== undefined ? xEnd : x + str.length * 6 };
}

function linea(page, y, tokens) {
  return { page, y, tokens, text: tokens.map((t) => t.str).join(' ') };
}

// Bandas de columna por defecto reusadas en toda la suite: RETIROS a la
// izquierda (xEnd=300), DEPOSITOS a la derecha (xEnd=383) — mismo orden que
// el real (FECHA CONCEPTO RETIROS DEPOSITOS SALDO).
const X_FECHA = 17;
const X_RETIROS_END = 300;
const X_DEPOSITOS_END = 383;

function lineaCorte(dia = '31', mesNombre = 'OCTUBRE', anio = '2026') {
  return linea(1, 820, [
    tok('ESTADO', 10), tok('DE', 60), tok('CUENTA', 90), tok('AL', 140),
    tok(dia, 170), tok('DE', 190), tok(mesNombre, 220), tok('DE', 280), tok(anio, 310),
  ]);
}

function lineaEncabezadoColumnas(page = 1, y = 790) {
  return linea(page, y, [
    tok('FECHA', X_FECHA), tok('CONCEPTO', 100),
    tok('RETIROS', 260, X_RETIROS_END), tok('DEPOSITOS', 330, X_DEPOSITOS_END), tok('SALDO', 420, 452),
  ]);
}

function lineaTotales(depositosCant = 1737, depositosMonto = '24,035,880.17', retirosCant = 25, retirosMonto = '23,718,233.10') {
  return [
    linea(1, 700, [tok('(', 50), tok('+', 60), tok(')', 70), tok(String(depositosCant), 90), tok('Depositos', 130), tok(`$${depositosMonto}`, 200)]),
    linea(1, 690, [tok('(', 50), tok('-', 60), tok(')', 70), tok(String(retirosCant), 90), tok('Retiros', 130), tok(`$${retirosMonto}`, 200)]),
  ];
}

function lineaSaldoAnteriorResumen(monto = '128,091.01') {
  return linea(1, 710, [tok('Saldo', 50), tok('Anterior', 90), tok(`$${monto}`, 150)]);
}

// `totales`/`saldoAnterior` son override explícitos para que cada test pueda
// declarar cifras que CUADREN con sus propios movimientos ficticios — desde
// que el self-check compartido (self-check.js, PR3e, tasks.md 3.10) quedó
// wireado acá, los defaults de `lineaTotales()`/`lineaSaldoAnteriorResumen()`
// (cifras reales de muestra, deliberadamente grandes) ya NO sirven como
// relleno inerte para tests que no verifican el self-check: wirear sin
// ajustar cada caso haría que CUALQUIER test con movimientos ficticios
// pequeños fallara por `ESTADO_CUENTA_INCONSISTENTE` sin que ese fuera su
// propósito. Los tests que SÍ throwean antes de llegar al self-check (guardas
// de LAYOUT_NO_RECONOCIDO) no necesitan pasar overrides.
function preambulo({
  depositosCant = 1737, depositosMonto = '24,035,880.17', retirosCant = 25, retirosMonto = '23,718,233.10', saldoAnteriorMonto = '128,091.01',
} = {}) {
  return [
    lineaCorte(),
    lineaSaldoAnteriorResumen(saldoAnteriorMonto),
    ...lineaTotales(depositosCant, depositosMonto, retirosCant, retirosMonto),
    lineaEncabezadoColumnas(),
  ];
}

// "SALDO ANTERIOR 128,091.01" sin signo $, tal como aparece justo DESPUÉS del
// encabezado de columnas en el PDF real (redundante con el de arriba, que
// SÍ trae signo $ y vive en PREAMBULO, antes del encabezado) — debe
// descartarse como ruido (no hay movimiento abierto todavía).
function lineaSaldoAnteriorDetalle(page = 1, y = 780, monto = '128,091.01') {
  return linea(page, y, [tok('SALDO', X_FECHA), tok('ANTERIOR', 90), tok(monto, 200)]);
}

/**
 * Línea de INICIO de movimiento Banamex: SOLO `DD MMM <descripción...>`, SIN
 * importe (a diferencia de BBVA). El primer token debe caer en la banda de
 * la columna FECHA (x≈17) para distinguirse de texto narrativo que
 * coincidentemente empieza con un patrón "NN XXX" (ver test de falso
 * positivo más abajo, hallazgo empírico real).
 */
function inicioMovimiento({ page = 1, y, fecha, descripcion, xFecha = X_FECHA }) {
  const tokens = [tok(fecha.split(' ')[0], xFecha), tok(fecha.split(' ')[1], xFecha + 25)];
  let x = xFecha + 55;
  for (const palabra of descripcion.split(' ')) {
    tokens.push(tok(palabra, x));
    x += palabra.length * 7 + 10;
  }
  return linea(page, y, tokens);
}

function continuacion(page, y, texto, x0 = 55) {
  let x = x0;
  const tokens = texto.split(' ').map((palabra) => {
    const t = tok(palabra, x);
    x += palabra.length * 7 + 10;
    return t;
  });
  return linea(page, y, tokens);
}

/**
 * Línea `HORA hh:mm SUC nnnn <importe> [saldo]` — CIERRA el movimiento
 * abierto en Banamex (a diferencia de BBVA, que cierra al ver la siguiente
 * línea de inicio). `montoXEnd` decide la columna (retiro/depósito) vía la
 * banda más cercana.
 */
function lineaHora({ page = 1, y, hora = '10:00', suc = '0859', montoStr, montoXEnd, saldoStr = null }) {
  const tokens = [tok('HORA', 55), tok(hora, 100), tok('SUC', 140), tok(suc, 170)];
  tokens.push(tok(montoStr, 360, montoXEnd));
  if (saldoStr) {
    tokens.push(tok(saldoStr, 430, 460));
  }
  return linea(page, y, tokens);
}

function lineaFin(page = 1, y = 50) {
  return linea(page, y, [tok('SALDO', 50), tok('MINIMO', 100), tok('REQUERIDO', 160)]);
}

// Pie de página real: `^\d{6}\.[A-Z0-9]+\.OD\.\d{4}\.\d{2}$` (verificado
// empíricamente contra el PDF real: "000180.B09CHDA013.OD.1031.01" en las
// 237 páginas de la muestra).
function pieControl(page, y = 20) {
  return linea(page, y, [tok('000180.B09CHDA013.OD.1031.01', 50)]);
}

/**
 * Bloque de encabezado repetido por página (verificado empíricamente: se
 * repite COMPLETO en cada página del PDF real, incluyendo una línea de
 * nombre/dirección de cliente que es texto libre arbitrario — por eso el
 * parser no puede descartarlo por contenido, solo por "todo lo que viene
 * antes de que el encabezado de columnas reaparezca en una página nueva").
 */
function encabezadoPaginaRepetido(page, y = 820) {
  return [
    linea(page, y, [tok('ESTADO', 10), tok('DE', 60), tok('CUENTA', 90), tok('AL', 140), tok('31', 170), tok('DE', 190), tok('OCTUBRE', 220), tok('DE', 280), tok('2026', 310)]),
    linea(page, y - 10, [tok('CLIENTE:', 10), tok('62582345', 90)]),
    linea(page, y - 20, [tok('Pagina:', 10), tok(`${page + 1}`, 90), tok('de', 110), tok('237', 130)]),
    linea(page, y - 30, [tok('NOMBRE', 10), tok('DE', 70), tok('CLIENTE', 90), tok('DE', 150), tok('PRUEBA', 170)]),
    linea(page, y - 40, [tok('DETALLE', 10), tok('DE', 80), tok('OPERACIONES', 110)]),
    lineaEncabezadoColumnas(page, y - 50),
  ];
}

describe('parseEstadoCuentaBanamex', () => {
  test('cierra el movimiento en la línea HORA, concepto armado con las líneas de continuación', () => {
    const lineas = [
      ...preambulo({ depositosCant: 1, depositosMonto: '13,547.92', retirosCant: 0, retirosMonto: '0.00' }),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'PAGO RECIBIDO DE BANORTE POR' }),
      continuacion(1, 730, 'ORDEN DE ANA ISABEL CRUZ PEREZ'),
      continuacion(1, 720, 'CTA.ORDENANTE'),
      continuacion(1, 710, '072610005607841166 REF.0260930'),
      continuacion(1, 700, 'RASTREO: 38432P05202609305835479698'),
      continuacion(1, 690, 'CAJA 0078 AUT 00000000'),
      lineaHora({ y: 680, montoStr: '13,547.92', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos).toHaveLength(1);
    const [mov] = movimientos;
    expect(mov.idx).toBe(1);
    expect(mov.concepto).toBe(
      'PAGO RECIBIDO DE BANORTE POR | ORDEN DE ANA ISABEL CRUZ PEREZ | CTA.ORDENANTE | 072610005607841166 REF.0260930 | RASTREO: 38432P05202609305835479698 | CAJA 0078 AUT 00000000',
    );
    expect(mov.deposito).toBe(13547.92);
    expect(mov.retiro).toBeNull();
    expect(mov.referenciaNumerica).toBe('260930');
    expect(mov.numeroAutorizacion).toBeNull(); // AUT 00000000 -> null
  });

  test('un movimiento que cruza un salto de página descarta el bloque de encabezado repetido (incluye texto libre de cliente)', () => {
    const lineas = [
      ...preambulo({ depositosCant: 1, depositosMonto: '2,738.93', retirosCant: 0, retirosMonto: '0.00' }),
      inicioMovimiento({ y: 100, fecha: '01 OCT', descripcion: 'PAGO RECIBIDO DE BANCOPPEL POR' }),
      continuacion(1, 90, 'ORDEN DE URIEL MENDOZA'),
      ...encabezadoPaginaRepetido(2),
      // Tras descartar el bloque de encabezado de la página 2, retoma el
      // MISMO movimiento (sin nueva línea de inicio) y lo cierra con HORA.
      continuacion(2, 700, 'HERNANDEZ CTA.ORDENANTE'),
      continuacion(2, 690, '137610104681562757 REF.0110260'),
      continuacion(2, 680, 'CAJA 0078 AUT 00000000'),
      lineaHora({ page: 2, y: 670, montoStr: '2,738.93', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(2, 50),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos).toHaveLength(1);
    expect(movimientos[0].concepto).toBe(
      'PAGO RECIBIDO DE BANCOPPEL POR | ORDEN DE URIEL MENDOZA | HERNANDEZ CTA.ORDENANTE | 137610104681562757 REF.0110260 | CAJA 0078 AUT 00000000',
    );
    expect(movimientos[0].concepto).not.toMatch(/CLIENTE|DETALLE DE OPERACIONES|NOMBRE DE CLIENTE/);
    expect(movimientos[0].deposito).toBe(2738.93);
  });

  test('un movimiento que empieza inmediatamente tras el bloque repetido de una página nueva (línea HORA primero) también cierra bien', () => {
    // Caso real verificado: la página 2 del PDF real empieza con el bloque de
    // encabezado y LUEGO, inmediatamente, la línea HORA que cierra el
    // movimiento abierto desde la página anterior (sin más continuaciones).
    const lineas = [
      ...preambulo({ depositosCant: 1, depositosMonto: '48,758.16', retirosCant: 0, retirosMonto: '0.00' }),
      inicioMovimiento({ y: 100, fecha: '01 OCT', descripcion: 'DEPOSITO EFECTIVO SUC OAXACA' }),
      ...encabezadoPaginaRepetido(2),
      lineaHora({ page: 2, y: 700, montoStr: '48,758.16', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(2, 50),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos).toHaveLength(1);
    expect(movimientos[0].concepto).toBe('DEPOSITO EFECTIVO SUC OAXACA');
    expect(movimientos[0].deposito).toBe(48758.16);
  });

  test('extrae AUT y REF. numéricos normalizados desde las líneas CAJA/AUT y REF.', () => {
    const lineas = [
      ...preambulo({ depositosCant: 1, depositosMonto: '3,099.72', retirosCant: 0, retirosMonto: '0.00' }),
      inicioMovimiento({ y: 740, fecha: '13 OCT', descripcion: 'PAGO RECIBIDO DE SANTANDER POR' }),
      continuacion(1, 730, 'ORDEN DE RESPALDO Y ESTRATEGIA'),
      continuacion(1, 720, 'REF.6769814'),
      continuacion(1, 710, 'CAJA 0078 AUT 04940474'),
      lineaHora({ y: 700, montoStr: '3,099.72', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos[0].referenciaNumerica).toBe('6769814');
    expect(movimientos[0].numeroAutorizacion).toBe('4940474');
  });

  test('todo-ceros en AUT y en REF. normaliza a null (caso más frecuente en la muestra real)', () => {
    const lineas = [
      ...preambulo({ depositosCant: 0, depositosMonto: '0.00', retirosCant: 1, retirosMonto: '1,135.60' }),
      inicioMovimiento({ y: 740, fecha: '13 OCT', descripcion: 'IVA POR COMISION COBRADA' }),
      continuacion(1, 730, 'CAJA 0095 AUT 00000000'),
      lineaHora({ y: 720, montoStr: '1,135.60', montoXEnd: X_RETIROS_END }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos[0].numeroAutorizacion).toBeNull();
    expect(movimientos[0].referenciaNumerica).toBeNull();
  });

  test('"SALDO ANTERIOR" sin signo $ justo después del encabezado de columnas se descarta como ruido (sin movimiento abierto)', () => {
    const lineas = [
      ...preambulo({ depositosCant: 1, depositosMonto: '500.00', retirosCant: 0, retirosMonto: '0.00' }),
      lineaSaldoAnteriorDetalle(),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'PRIMER MOVIMIENTO' }),
      lineaHora({ y: 730, montoStr: '500.00', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos).toHaveLength(1);
    expect(movimientos[0].concepto).toBe('PRIMER MOVIMIENTO');
  });

  test('descarta el código de control de pie de página sin cortar el movimiento abierto', () => {
    const lineas = [
      ...preambulo({ depositosCant: 1, depositosMonto: '4,358.41', retirosCant: 0, retirosMonto: '0.00' }),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'PAGO RECIBIDO DE INBURSA' }),
      continuacion(1, 730, 'REF.2026100'),
      pieControl(1, 720),
      lineaHora({ y: 710, montoStr: '4,358.41', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos).toHaveLength(1);
    expect(movimientos[0].concepto).not.toMatch(/000180/);
    expect(movimientos[0].deposito).toBe(4358.41);
  });

  test('distingue depósito de retiro únicamente por la posición X del importe bajo RETIROS/DEPOSITOS, mismo monto en ambas columnas', () => {
    const lineas = [
      ...preambulo({ depositosCant: 1, depositosMonto: '7,097.50', retirosCant: 1, retirosMonto: '7,097.50' }),
      inicioMovimiento({ y: 740, fecha: '13 OCT', descripcion: 'COMISION COBRADA' }),
      lineaHora({ y: 730, montoStr: '7,097.50', montoXEnd: X_RETIROS_END }),
      inicioMovimiento({ y: 720, fecha: '13 OCT', descripcion: 'PAGO RECIBIDO' }),
      lineaHora({ y: 710, montoStr: '7,097.50', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos).toHaveLength(2);
    expect(movimientos[0].retiro).toBe(7097.50);
    expect(movimientos[0].deposito).toBeNull();
    expect(movimientos[1].deposito).toBe(7097.50);
    expect(movimientos[1].retiro).toBeNull();
  });

  test('saldo solo se captura cuando la línea HORA trae un segundo token numérico (día sin ningún saldo impreso deja null, sin heredar de OTRO día)', () => {
    const lineas = [
      // saldoAnteriorMonto=9,450.00 cuadra con el saldo corrido real (self-check,
      // tarea 3.10): día 1 retiro 100.00 (sin saldo impreso) -> 9450-100=9350;
      // día 2 depósito 50.00 con saldo impreso 9,400.00 -> 9350+50=9400, cuadra.
      ...preambulo({
        depositosCant: 1, depositosMonto: '50.00', retirosCant: 1, retirosMonto: '100.00', saldoAnteriorMonto: '9,450.00',
      }),
      // Día 1 (01 OCT): ningún movimiento trae saldo impreso -> debe quedar null.
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'SIN SALDO IMPRESO' }),
      lineaHora({ y: 730, montoStr: '100.00', montoXEnd: X_RETIROS_END }),
      // Día 2 (02 OCT): sí trae saldo impreso -> NO debe filtrarse hacia el día 1.
      inicioMovimiento({ y: 720, fecha: '02 OCT', descripcion: 'CON SALDO IMPRESO' }),
      lineaHora({ y: 710, montoStr: '50.00', montoXEnd: X_DEPOSITOS_END, saldoStr: '9,400.00' }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos[0].saldo).toBeNull();
    expect(movimientos[1].saldo).toBe(9400.00);
  });

  test('rollover diciembre->enero usando el corte (ESTADO DE CUENTA AL) como referencia de año', () => {
    const lineas = [
      lineaCorte('25', 'ENERO', '2027'),
      lineaSaldoAnteriorResumen(),
      ...lineaTotales(1, '200.00', 1, '100.00'),
      lineaEncabezadoColumnas(),
      inicioMovimiento({ y: 740, fecha: '30 DIC', descripcion: 'CARGO FIN DE AÑO' }),
      lineaHora({ y: 730, montoStr: '100.00', montoXEnd: X_RETIROS_END }),
      inicioMovimiento({ y: 720, fecha: '05 ENE', descripcion: 'ABONO AÑO NUEVO' }),
      lineaHora({ y: 710, montoStr: '200.00', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos[0].fecha).toEqual(new Date(Date.UTC(2026, 11, 30, 12)));
    expect(movimientos[1].fecha).toEqual(new Date(Date.UTC(2027, 0, 5, 12)));
  });

  test('totalesDeclarados que no cuadran con los movimientos reales -> 422 ESTADO_CUENTA_INCONSISTENTE (self-check, tarea 3.10)', () => {
    const lineas = [
      lineaCorte(),
      lineaSaldoAnteriorResumen(),
      // Totales deliberadamente inconsistentes con el único movimiento real
      // de abajo — el self-check compartido (self-check.js, wireado en esta
      // unidad) debe fallar ruidosamente en vez de devolver `lineas` parcial.
      ...lineaTotales(99, '99,999.99', 50, '50,000.00'),
      lineaEncabezadoColumnas(),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'UNICO MOVIMIENTO' }),
      lineaHora({ y: 730, montoStr: '100.00', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });

  test('totalesDeclarados que SÍ cuadran con el único movimiento real no lanza (self-check, tarea 3.10)', () => {
    const lineas = [
      lineaCorte(),
      lineaSaldoAnteriorResumen(),
      ...lineaTotales(1, '100.00', 0, '0.00'),
      lineaEncabezadoColumnas(),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'UNICO MOVIMIENTO' }),
      lineaHora({ y: 730, montoStr: '100.00', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).not.toThrow();
  });

  test('saldo corrido que no cuadra contra "Saldo Anterior" + movimientos reales -> 422 ESTADO_CUENTA_INCONSISTENTE (self-check, tarea 3.10), aunque los totales declarados sí cuadren', () => {
    const lineas = [
      lineaCorte(),
      lineaSaldoAnteriorResumen('1,000.00'), // saldoInicial declarado = 1000.00
      ...lineaTotales(1, '100.00', 0, '0.00'), // totales SÍ cuadran con el único movimiento real
      lineaEncabezadoColumnas(),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'UNICO DEPOSITO' }),
      // El saldo corrido real sería 1,000.00 + 100.00 = 1,100.00, pero el PDF
      // (ficticio) imprime 9,999.00 — una divergencia real que el self-check
      // debe detectar usando saldoAnterior como ancla (a diferencia de BBVA,
      // que no tiene un saldo de apertura declarado).
      lineaHora({ y: 730, montoStr: '100.00', montoXEnd: X_DEPOSITOS_END, saldoStr: '9,999.00' }),
      lineaFin(),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });

  test('texto narrativo envuelto que imita un patrón de fecha ("72 SIN INFORM") NO se confunde con un inicio de movimiento (hallazgo empírico real, se distingue por posición X)', () => {
    const lineas = [
      ...preambulo({ depositosCant: 1, depositosMonto: '6,372.25', retirosCant: 0, retirosMonto: '0.00' }),
      inicioMovimiento({ y: 740, fecha: '19 OCT', descripcion: 'PAGO RECIBIDO DE BBVA MEXICO' }),
      continuacion(1, 730, 'POR ORDEN DE CTA.ORDENANTE'),
      continuacion(1, 720, '000000000000000000 REF.1905689'),
      // Texto narrativo envuelto que, LEÍDO COMO TEXTO, luce como "72 SIN" (2
      // dígitos + 3 letras) — pero su primer token NO está en la banda de la
      // columna FECHA (x≈17), así que no debe disparar un nuevo movimiento.
      continuacion(1, 710, 'Instruye INGBNL2AXXX CAMPO'),
      continuacion(1, 700, '72 SIN INFORM RASTREO:'),
      continuacion(1, 690, 'VOS-05002610190000205689'),
      continuacion(1, 680, 'CAJA 0078 AUT 00000000'),
      lineaHora({ y: 670, montoStr: '6,372.25', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos).toHaveLength(1);
    expect(movimientos[0].concepto).toContain('72 SIN INFORM RASTREO:');
  });

  test('salto de página SIN que el encabezado de columnas se repita (contenido real de movimientos directo) -> 422 LAYOUT_NO_RECONOCIDO, nunca un resultado truncado en silencio', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'MOVIMIENTO ANTES DEL SALTO' }),
      lineaHora({ y: 730, montoStr: '100.00', montoXEnd: X_DEPOSITOS_END }),
      // Página 2 arranca DIRECTO con contenido real de movimientos (inicio +
      // HORA de cierre), SIN que el bloque de encabezado repetido (y por lo
      // tanto el encabezado de columnas) vuelva a aparecer — el caso que
      // design.md asume que nunca pasa (verificado empíricamente contra 237
      // páginas reales) pero que el parser debe detectar si pasara.
      inicioMovimiento({ page: 2, y: 740, fecha: '02 OCT', descripcion: 'MOVIMIENTO SIN ENCABEZADO NUEVO' }),
      lineaHora({ page: 2, y: 730, montoStr: '200.00', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(2, 50),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });

  test('una línea de inicio nueva mientras hay un movimiento abierto (sin HORA de cierre previa) -> 422 LAYOUT_NO_RECONOCIDO', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'MOVIMIENTO UNO' }),
      continuacion(1, 730, 'REF.0000011'),
      // Nunca llega su línea HORA de cierre: en cambio arranca OTRO
      // movimiento directamente, algo que design.md garantiza que no pasa.
      inicioMovimiento({ y: 720, fecha: '01 OCT', descripcion: 'MOVIMIENTO DOS' }),
      lineaHora({ y: 710, montoStr: '100.00', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });

  test('el documento termina (FIN o EOF) con un movimiento abierto sin su línea HORA de cierre -> 422 LAYOUT_NO_RECONOCIDO', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'MOVIMIENTO SIN CIERRE' }),
      continuacion(1, 730, 'REF.0000011'),
      lineaFin(),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });

  test('una línea HORA sin ningún movimiento abierto -> 422 LAYOUT_NO_RECONOCIDO (dato corrupto, nunca se descarta en silencio)', () => {
    const lineas = [
      ...preambulo(),
      lineaHora({ y: 740, montoStr: '100.00', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });

  test('ruido no reconocido en una página nueva seguido directo del fin de sección, sin que el encabezado reaparezca -> 422 LAYOUT_NO_RECONOCIDO (nunca retorna exitosamente)', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'MOVIMIENTO ANTES DEL SALTO' }),
      lineaHora({ y: 730, montoStr: '100.00', montoXEnd: X_DEPOSITOS_END }),
      // Página 2: una línea de ruido que no matchea ni encabezado, ni HORA,
      // ni inicio de movimiento, seguida DIRECTO del fin de sección — el
      // encabezado de columnas nunca se volvió a reconocer en esta página.
      continuacion(2, 700, 'texto de ruido no reconocido'),
      lineaFin(2, 50),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });

  test('el documento termina (EOF puro) en modo "saltando encabezado" sin llegar siquiera al fin de sección -> 422 LAYOUT_NO_RECONOCIDO', () => {
    const lineas = [
      ...preambulo(),
      inicioMovimiento({ y: 740, fecha: '01 OCT', descripcion: 'MOVIMIENTO ANTES DEL SALTO' }),
      lineaHora({ y: 730, montoStr: '100.00', montoXEnd: X_DEPOSITOS_END }),
      // Página 2 arranca y el documento simplemente TERMINA ahí: nunca
      // reaparece el encabezado de columnas y nunca se llega a RE_FIN_SECCION.
      continuacion(2, 700, 'texto de ruido no reconocido'),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });

  test('reconoce la granularidad REAL de pdfjs (verificación empírica 2026-12-09 contra el PDF real de Banamex): "DD MES" fundidos en 1 solo TextItem (ej. "01 OCT"), a diferencia del patrón "1 token por palabra" (2 tokens separados) que asumían los fixtures de arriba', () => {
    const lineas = [
      ...preambulo({ depositosCant: 1, depositosMonto: '13,547.92', retirosCant: 0, retirosMonto: '0.00' }),
      // Movimiento REAL: "01 OCT" como 1 solo token (no "01" y "OCT" separados).
      linea(1, 122.7, [
        tok('01 OCT', 17.7, 45.7),
        tok('PAGO RECIBIDO DE BANORTE POR', 54.9, 192.7),
      ]),
      continuacion(1, 112.5, 'ORDEN DE ANA ISABEL CRUZ PEREZ'),
      lineaHora({ y: 100, montoStr: '13,547.92', montoXEnd: X_DEPOSITOS_END }),
      lineaFin(),
    ];

    const { lineas: movimientos } = parseEstadoCuentaBanamex(lineas);

    expect(movimientos).toHaveLength(1);
    expect(movimientos[0].concepto).toBe('PAGO RECIBIDO DE BANORTE POR | ORDEN DE ANA ISABEL CRUZ PEREZ');
    expect(movimientos[0].deposito).toBe(13547.92);
  });

  test('sin encabezado de columnas reconocible (FECHA/CONCEPTO/RETIROS/DEPOSITOS/SALDO) -> 422 LAYOUT_NO_RECONOCIDO', () => {
    const lineas = [
      lineaCorte(),
      continuacion(1, 700, 'texto que nunca forma el encabezado de columnas esperado'),
    ];

    expect(() => parseEstadoCuentaBanamex(lineas)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    }));
  });
});
