'use strict';

// bank.parser.test.js — primer test de este parser. Cobertura puntual del guard
// agregado el 2026-10-02 para "FUNDACION BBVA MEXIC... / FBB######..." (débito
// periódico del programa de redondeo/donación de BBVA). Caso real: se cargó
// "plantilla-bancos (93).xlsx" (51 BBVA + 3 Banamex + 4 Santander) y el sistema
// reportó "0 movimientos importados · 58 ya existían" — un retiro real de BBVA de
// $4000 (01-oct-2026) nunca se insertó porque ya existía un cargo de $4000 con el
// MISMO token "FBB921214" en junio (Capa 1b del dedup, bank.service.js, deduplica
// por banco+numeroAutorizacion+monto SIN ventana de fecha). Confirmado contra datos
// reales: el token se repite idéntico en cargos de marzo y 3 cargos distintos del
// mismo día en junio, con montos y saldos distintos cada vez — no es un
// identificador de transacción, es un código de programa fijo.
const ExcelJS = require('exceljs');
const {
  parseBankFile, TEMPLATE_SIGNATURE_SHEET, TEMPLATE_SIGNATURE_VALUE,
} = require('./bank.parser');

async function bufferConFilasBBVA(filas) {
  const wb = new ExcelJS.Workbook();
  // Modo individual (banco explícito): parseBankFile toma SIEMPRE worksheets[0] —
  // la hoja de datos debe ir primero, la de firma después (igual que el archivo real).
  const ws = wb.addWorksheet('BBVA');
  for (const [fecha, concepto, cargo, abono, saldo] of filas) {
    ws.addRow([fecha, concepto, cargo, abono, saldo]);
  }

  const sig = wb.addWorksheet(TEMPLATE_SIGNATURE_SHEET);
  sig.getCell('A1').value = TEMPLATE_SIGNATURE_VALUE;

  return wb.xlsx.writeBuffer();
}

describe('parseBankFile — BBVA', () => {
  test('FUNDACION BBVA MEXIC / FBB###### (débito periódico): numeroAutorizacion sale null, status \'otros\' y categoría propia', async () => {
    const buffer = await bufferConFilasBBVA([
      [
        new Date('2026-10-01T00:00:00.000Z'),
        'FUNDACION BBVA MEXIC08323 / FBB921214 9F3 0000034984CCO011113663',
        4000, null, 2425985.38,
      ],
    ]);
    const { movements } = await parseBankFile(buffer, 'BBVA');

    expect(movements).toHaveLength(1);
    expect(movements[0].numeroAutorizacion).toBeNull();
    expect(movements[0].retiro).toBe(4000);
    // 2026-12-07 (pedido explícito del usuario): antes de este fix quedaba en
    // 'no_identificado' con categoria null — ahora 'otros' + etiqueta propia.
    expect(movements[0].status).toBe('otros');
    expect(movements[0].categoria).toBe('Programa bancario (donativo/redondeo)');
  });

  test('control: una transferencia SPEI normal con número de autorización real NO se ve afectada', async () => {
    const buffer = await bufferConFilasBBVA([
      [
        new Date('2026-10-01T00:00:00.000Z'),
        'SPEI RECIBIDOBANAMEX / 1234567 002 xyz',
        null, 1500, 500000,
      ],
    ]);
    const { movements } = await parseBankFile(buffer, 'BBVA');

    expect(movements).toHaveLength(1);
    expect(movements[0].numeroAutorizacion).toBe('1234567');
  });

  test('comisiones/IVA/ventas de TERMINALES PUNTO DE VENTA: numeroAutorizacion sale null y status \'otros\'', async () => {
    const buffer = await bufferConFilasBBVA([
      [
        new Date('2026-10-19T00:00:00.000Z'),
        'IVA TASA DE DESC CREDITO / 175092773 TERMINALES PUNTO DE VENTA',
        21.96, null, 8559242.66,
      ],
      [
        new Date('2026-10-19T00:00:00.000Z'),
        'APLI TASA DE DES CREDITO / 175092773 TERMINALES PUNTO DE VENTA',
        137.24, null, 8559264.62,
      ],
      [
        new Date('2026-10-19T00:00:00.000Z'),
        'VENTAS CREDITO / 145092773 TERMINALES PUNTO DE VENTA',
        null, 8911.73, 8559401.86,
      ],
      [
        new Date('2026-10-19T00:00:00.000Z'),
        'APLI TASA DE DES CREDITO / 175092781 TERMINALES PUNTO DE VENTA',
        1.70, null, 8550490.40,
      ],
    ]);
    const { movements } = await parseBankFile(buffer, 'BBVA');

    expect(movements).toHaveLength(4);
    for (const m of movements) {
      expect(m.numeroAutorizacion).toBeNull();
      expect(m.status).toBe('otros');
    }
  });

  test('comisiones mensuales SICOCO: numeroAutorizacion sale null', async () => {
    // Caso real 2026-12-02: "plantilla-bancos - 2026-12-02T082529.435.xlsx" — 2 de 6
    // movimientos no se importaron. Confirmado contra BD: el token "00500224" se
    // repite idéntico en cargos de dic-2025, mar, may, jun, jul, ago y sep 2026, con
    // los dos cargos recurrentes ($830 y $132.80) de monto IDÉNTICO cada mes. Capa 1b
    // del dedup (banco+numeroAutorizacion+monto, SIN ventana de fecha) comparó el
    // cargo de noviembre contra el de un mes anterior y lo descartó como "ya existía".
    const buffer = await bufferConFilasBBVA([
      [
        new Date('2026-12-02T00:00:00.000Z'),
        'IVA COM SERVICIOS BNTC / 00500224 SICOCO NOV 2026',
        132.80, null, 3450832.78,
      ],
      [
        new Date('2026-12-02T00:00:00.000Z'),
        'COM SERV BBVA NET CAS / 00500224 SICOCO NOV 2026',
        830, null, 3450965.58,
      ],
      [
        new Date('2026-12-02T00:00:00.000Z'),
        'IVA COM TRANSACCIONE BNTC / 00500224 SICOCO NOV 2026',
        1111.54, null, 3451795.58,
      ],
      [
        new Date('2026-12-02T00:00:00.000Z'),
        'COM TRANSACCIONES BNTC / 00500224 SICOCO NOV 2026',
        6947.15, null, 3452907.12,
      ],
    ]);
    const { movements } = await parseBankFile(buffer, 'BBVA');

    expect(movements).toHaveLength(4);
    for (const m of movements) {
      expect(m.numeroAutorizacion).toBeNull();
    }
  });

  test('comisiones del contrato de recepción de tarjetas (TPV): numeroAutorizacion sale null', async () => {
    // Caso real 2026-12-02, mismo archivo que el test de SICOCO. Confirmado contra
    // BD: el token "005092781" se repite en cargos del mismo contrato TPV.
    const buffer = await bufferConFilasBBVA([
      [
        new Date('2026-12-02T00:00:00.000Z'),
        'IVA PENA BAJA FACTURACION / 005092781 TARJETAS BANCARIAS (TPV) MES ANTERIOR',
        57.44, null, 3459854.27,
      ],
      [
        new Date('2026-12-02T00:00:00.000Z'),
        'PENA BAJA FACTURACION / 005092781 TARJETAS BANCARIAS (TPV) MES ANTERIOR',
        359, null, 3459911.71,
      ],
      [
        new Date('2026-08-05T00:00:00.000Z'),
        'CONTRATACI-AFI COMER FIS / 005092781 CONTRATO RECEPCION TARJETAS BANCARIAS',
        300, null, 1495395.96,
      ],
    ]);
    const { movements } = await parseBankFile(buffer, 'BBVA');

    expect(movements).toHaveLength(3);
    for (const m of movements) {
      expect(m.numeroAutorizacion).toBeNull();
    }
  });
});

// bank.parser.BBVA_OTROS.test.js inline — regresión 2026-12-07 (pedido explícito del
// usuario): patrones migrados de bank_rules (reglas 'categorizar' con
// estadoDestino:'otros', banco BBVA/Banamex) hacia el parser, porque bank_rules deja
// de tener funcionalidad real (ver comentario junto a BBVA_OTROS/BANAMEX_OTROS en
// bank.parser.js). No migrado: la regla "MOVER OTROS" (condición "CUENTRAS PROPIAS",
// probable typo de "CUENTAS PROPIAS") — no se replica tal cual.
describe('parseBankFile — status \'otros\' migrado de bank_rules', () => {
  test.each([
    ['COMP SPEI', 'COMP SPEI / COMP SPEI 1234567890', 'Compensación bancaria'],
    ['COMPENSACION POR RETRASO', 'COMPENSACION POR RETRASO / REF123456', 'Compensación bancaria'],
    ['MORA SPEI NORMABANXICO', 'MORA SPEI NORMABANXICO / COMPENSACION DE 8846APR1202605085280762645', 'Compensación bancaria'],
    ['INTERESES GANADOS', 'INTERESES GANADOS', 'Intereses bancarios'],
  ])('BBVA: concepto con "%s" sale con status \'otros\' y su categoría propia', async (_label, concepto, categoriaEsperada) => {
    const buffer = await bufferConFilasBBVA([
      [new Date('2026-10-01T00:00:00.000Z'), concepto, null, 54.37, 1000000],
    ]);
    const { movements } = await parseBankFile(buffer, 'BBVA');

    expect(movements).toHaveLength(1);
    expect(movements[0].status).toBe('otros');
    expect(movements[0].categoria).toBe(categoriaEsperada);
  });

  test('BBVA: un concepto normal (sin ningún patrón de \'otros\') sigue en \'no_identificado\'', async () => {
    const buffer = await bufferConFilasBBVA([
      [new Date('2026-10-01T00:00:00.000Z'), 'SPEI RECIBIDOBANORTE / 1234567 Ref. cliente real', null, 5000, 1000000],
    ]);
    const { movements } = await parseBankFile(buffer, 'BBVA');

    expect(movements).toHaveLength(1);
    expect(movements[0].status).toBe('no_identificado');
  });
});

// saldoWarnings — advertencia NO bloqueante de integridad de saldo, agregada
// tras el bug real de 7 movimientos BBVA de noviembre 2026 perdidos en import
// sin que nada lo detectara (saldo_inicial + movimientos != saldo_final, y
// ningún chequeo existente lo cubría). Ver computeSaldoWarnings en
// bank.parser.js para el razonamiento de por qué es advertencia y no rechazo.
describe('parseBankFile — saldoWarnings (integridad de saldo encadenado)', () => {
  test('cadena de saldos consistente: no reporta ninguna advertencia', async () => {
    const buffer = await bufferConFilasBBVA([
      [new Date('2026-11-01T00:00:00.000Z'), 'RETIRO', 100, null, 900],
      [new Date('2026-11-02T00:00:00.000Z'), 'DEPOSITO', null, 200, 1100],
      [new Date('2026-11-03T00:00:00.000Z'), 'RETIRO', 50, null, 1050],
    ]);
    const { saldoWarnings } = await parseBankFile(buffer, 'BBVA');

    expect(saldoWarnings).toEqual([]);
  });

  test('salto de saldo no explicado entre dos filas del mismo archivo: reporta advertencia con los montos reales', async () => {
    const buffer = await bufferConFilasBBVA([
      [new Date('2026-11-01T00:00:00.000Z'), 'RETIRO', 100, null, 900],
      [new Date('2026-11-02T00:00:00.000Z'), 'DEPOSITO', null, 200, 1100],
      // Debería dar 1100 - 50 = 1050, pero el archivo trae 900 → hueco de $150
      // sin explicar (ej. filas omitidas entre estas dos, como el caso real).
      [new Date('2026-11-03T00:00:00.000Z'), 'RETIRO', 50, null, 900],
    ]);
    const { saldoWarnings } = await parseBankFile(buffer, 'BBVA');

    expect(saldoWarnings).toHaveLength(1);
    expect(saldoWarnings[0]).toMatchObject({
      banco:         'BBVA',
      saldoAnterior: 1100,
      saldoEsperado: 1050,
      saldoReal:     900,
      diferencia:    -150,
    });
  });

  test('fila sin saldo declarado: no revienta y no genera advertencia alrededor del hueco', async () => {
    const buffer = await bufferConFilasBBVA([
      [new Date('2026-11-01T00:00:00.000Z'), 'RETIRO', 100, null, 900],
      [new Date('2026-11-02T00:00:00.000Z'), 'SIN SALDO', 50, null, null],
      [new Date('2026-11-03T00:00:00.000Z'), 'RETIRO', 50, null, 850],
    ]);
    const { saldoWarnings } = await parseBankFile(buffer, 'BBVA');

    expect(saldoWarnings).toEqual([]);
  });

  test('no bloquea el import: movements sigue devolviendo las filas aunque haya advertencias', async () => {
    const buffer = await bufferConFilasBBVA([
      [new Date('2026-11-01T00:00:00.000Z'), 'RETIRO', 100, null, 900],
      [new Date('2026-11-02T00:00:00.000Z'), 'RETIRO', 50, null, 500], // hueco deliberado
    ]);
    const { movements, saldoWarnings } = await parseBankFile(buffer, 'BBVA');

    expect(movements).toHaveLength(2);
    expect(saldoWarnings).toHaveLength(1);
  });
});

// Movidos desde bank.parser.estado-cuenta-real.test.js (Fase 3, PR3a — el parser
// Excel de estado de cuenta real se eliminó; decisión de diseño documentada en
// Engram, topic sdd/conciliacion-bancaria-estado-cuenta-real/design, sección
// Fase 3: "Excel `parseEstadoCuentaReal` (commit 0b12f429)": REPLACE).
// parseBankFile (plantilla oficial) es independiente de ese parser eliminado
// y debe seguir exigiendo la hoja de firma sin cambios.
describe('regresión: parseBankFile (plantilla oficial) no depende del parser de estado de cuenta real', () => {
  test('parseBankFile sigue exigiendo la hoja de firma y rechaza un archivo sin ella', async () => {
    const wb = new ExcelJS.Workbook();
    const ws = wb.addWorksheet('BBVA');
    ws.addRow([new Date('2026-10-01T00:00:00.000Z'), 'X', null, 100, 100]);
    const buffer = await wb.xlsx.writeBuffer();

    await expect(parseBankFile(buffer, 'BBVA')).rejects.toMatchObject({
      statusCode: 422,
      code: 'INVALID_TEMPLATE',
    });
  });

  test('parseBankFile sigue funcionando con la hoja de firma presente', async () => {
    const wb = new ExcelJS.Workbook();
    const ws = wb.addWorksheet('BBVA');
    ws.addRow([new Date('2026-10-01T00:00:00.000Z'), 'X', null, 100, 100]);
    const sig = wb.addWorksheet(TEMPLATE_SIGNATURE_SHEET);
    sig.getCell('A1').value = TEMPLATE_SIGNATURE_VALUE;
    const buffer = await wb.xlsx.writeBuffer();

    const { movements } = await parseBankFile(buffer, 'BBVA');
    expect(movements).toHaveLength(1);
  });
});

// ── Santander / Azteca — placeholder "0000000" de numeroAutorizacion ─────────
// Bug real encontrado en auditoría de dedup (2026-12-30): a diferencia de
// buildBanamex/derivarIdsSantander/derivarIdsAzteca (bank-ids.js), parseSantander
// y parseAzteca normalizaban numeroAutorizacion SIN el guard "=== '0' ? null".
// normalizeAuthNum('0000000') devuelve '0' (truthy), nunca null por sí sola. Sin
// el guard, dos movimientos reales distintos con el mismo placeholder y el mismo
// monto (ej. ISR/intereses recurrentes, confirmado como placeholder real de
// Santander) calzan en Capa 1b del dedup (bank.service.js: banco+numeroAutorizacion
// +monto SIN ventana de fecha) y el segundo nunca se inserta.
async function bufferSantanderPosicional(filas) {
  const wb = new ExcelJS.Workbook();
  const ws = wb.addWorksheet('Santander');
  // [fecha, hora, sucursal, concepto, signo, monto, saldo, autorizacion, extra]
  for (const [fecha, concepto, signo, monto, saldo, autorizacion] of filas) {
    ws.addRow([fecha, '', '', concepto, signo, monto, saldo, autorizacion, '']);
  }
  const sig = wb.addWorksheet(TEMPLATE_SIGNATURE_SHEET);
  sig.getCell('A1').value = TEMPLATE_SIGNATURE_VALUE;
  return wb.xlsx.writeBuffer();
}

async function bufferAztecaPosicional(filas) {
  const wb = new ExcelJS.Workbook();
  const ws = wb.addWorksheet('Azteca');
  // [fecha, fecha_dup, concepto, deposito, retiro, saldo, autorizacion]
  for (const [fecha, concepto, deposito, retiro, saldo, autorizacion] of filas) {
    ws.addRow([fecha, fecha, concepto, deposito, retiro, saldo, autorizacion]);
  }
  const sig = wb.addWorksheet(TEMPLATE_SIGNATURE_SHEET);
  sig.getCell('A1').value = TEMPLATE_SIGNATURE_VALUE;
  return wb.xlsx.writeBuffer();
}

describe('parseBankFile — Santander', () => {
  test('placeholder "0000000" en ID Autorización sale null, no "0" (evita falso positivo de Capa 1b)', async () => {
    const buffer = await bufferSantanderPosicional([
      [new Date('2026-01-31T00:00:00.000Z'), 'ISR RETENIDO', '-', 50, 1000, '0000000'],
      [new Date('2026-02-28T00:00:00.000Z'), 'ISR RETENIDO', '-', 50, 2000, '0000000'],
    ]);

    const { movements } = await parseBankFile(buffer, 'Santander');

    expect(movements).toHaveLength(2);
    expect(movements[0].numeroAutorizacion).toBeNull();
    expect(movements[1].numeroAutorizacion).toBeNull();
  });

  test('ID Autorización real (no placeholder) se conserva normalizado', async () => {
    const buffer = await bufferSantanderPosicional([
      [new Date('2026-01-31T00:00:00.000Z'), 'SPEI RECIBIDO', '+', 500, 1500, '00199480'],
    ]);

    const { movements } = await parseBankFile(buffer, 'Santander');

    expect(movements[0].numeroAutorizacion).toBe('199480');
  });
});

describe('parseBankFile — Azteca', () => {
  test('mismo guard que Santander: placeholder "0000000" sale null, no "0"', async () => {
    const buffer = await bufferAztecaPosicional([
      [new Date('2026-01-31T00:00:00.000Z'), 'CARGO RECURRENTE', null, -50, 1000, '0000000'],
      [new Date('2026-02-28T00:00:00.000Z'), 'CARGO RECURRENTE', null, -50, 2000, '0000000'],
    ]);

    const { movements } = await parseBankFile(buffer, 'Azteca');

    expect(movements).toHaveLength(2);
    expect(movements[0].numeroAutorizacion).toBeNull();
    expect(movements[1].numeroAutorizacion).toBeNull();
  });
});
