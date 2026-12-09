'use strict';

// bank.parser.estado-cuenta-real.test.js — Fase 3 ("parser") de
// "Conciliación Bancaria contra Estado de Cuenta Real" (ver spec.md/design.md/
// tasks.md, topic sdd/conciliacion-bancaria-estado-cuenta-real).
//
// Cubre `parseEstadoCuentaReal(buffer, banco)`, SOLO BBVA y Banamex (decisión
// cerrada y no negociable del alcance de esta fase — Azteca/Santander quedan
// diferidos). A diferencia de `parseBankFile` (plantilla oficial del sistema,
// requiere hoja `_numo_sig_`), este parser consume el estado de cuenta REAL tal
// cual lo entrega el banco: sin hoja de firma, con encabezado propio del banco en
// vez de columnas fijas, y potencialmente con hojas adicionales (resumen,
// carátula) que no son la hoja de movimientos.
//
// Fixtures sintéticas (3.1): construidas a mano con ExcelJS, con encabezados
// reales de cada banco (BBVA: Fecha/Concepto/Cargo/Abono/Saldo; Banamex:
// Fecha/Concepto/Depósito/Retiro/Saldo), filas normales, una fila sin importe
// (ni depósito ni retiro) y una fila sin fecha — ambas deben quedar fuera de
// `movements` igual que en `parseBankFile`.
//
// NOTA (bloqueante, ver apply-progress): los 2 archivos reales que el usuario
// proveyó para 3.4/3.5 (BBVA "10_2026 Bancomer.pdf", Banamex "10_2026 Banamex
// 6971.pdf") son PDFs de texto nativo (244 y 237 páginas, formato narrativo de
// estado de cuenta), NO workbooks .xlsx. `parseEstadoCuentaReal` fue diseñado
// para recibir un buffer de Excel vía ExcelJS — hay una contradicción real entre
// el diseño (asume .xlsx) y el formato real de producción (PDF). 3.4/3.5 NO se
// implementan en esta corrida por esa razón; ver el reporte de apply para el
// detalle completo. Este archivo cubre ÚNICAMENTE 3.1-3.3 (fixtures sintéticas +
// implementación + tests unitarios), que no dependen de los archivos reales.

const ExcelJS = require('exceljs');
const { parseEstadoCuentaReal, parseBankFile, TEMPLATE_SIGNATURE_SHEET, TEMPLATE_SIGNATURE_VALUE } = require('./bank.parser');

async function bufferEstadoCuenta({ nombreHoja, encabezado, filas, hojasExtra = [] }) {
  const wb = new ExcelJS.Workbook();
  const ws = wb.addWorksheet(nombreHoja);
  if (encabezado) ws.addRow(encabezado);
  for (const fila of filas) ws.addRow(fila);
  for (const extra of hojasExtra) {
    const s = wb.addWorksheet(extra.nombreHoja);
    if (extra.encabezado) s.addRow(extra.encabezado);
    for (const fila of extra.filas) s.addRow(fila);
  }
  return wb.xlsx.writeBuffer();
}

describe('parseEstadoCuentaReal — BBVA', () => {
  const ENCABEZADO_BBVA = ['Fecha', 'Concepto', 'Cargo', 'Abono', 'Saldo'];

  test('camino feliz: filas normales de depósito y retiro se parsean con fecha, montos y banco correctos', async () => {
    const buffer = await bufferEstadoCuenta({
      nombreHoja: 'Hoja1',
      encabezado: ENCABEZADO_BBVA,
      filas: [
        [new Date('2026-10-01T00:00:00.000Z'), 'SPEI RECIBIDOBANAMEX / 1234567 002 xyz', null, 1500, 500000],
        [new Date('2026-10-02T00:00:00.000Z'), 'PAGO CUENTA DE TERCERO / 0043734272', 4775.36, null, 495224.64],
      ],
    });

    const { movements } = await parseEstadoCuentaReal(buffer, 'BBVA');

    expect(movements).toHaveLength(2);
    expect(movements[0].banco).toBe('BBVA');
    expect(movements[0].deposito).toBe(1500);
    expect(movements[0].numeroAutorizacion).toBe('1234567');
    expect(movements[1].retiro).toBe(4775.36);
    expect(movements[0].hash).toEqual(expect.any(String));
  });

  test('fila sin importe (ni depósito ni retiro) se excluye de movements', async () => {
    const buffer = await bufferEstadoCuenta({
      nombreHoja: 'Hoja1',
      encabezado: ENCABEZADO_BBVA,
      filas: [
        [new Date('2026-10-01T00:00:00.000Z'), 'SALDO INICIAL INFORMATIVO', null, null, 500000],
        [new Date('2026-10-02T00:00:00.000Z'), 'SPEI RECIBIDO', null, 1000, 501000],
      ],
    });

    const { movements, sinImporte } = await parseEstadoCuentaReal(buffer, 'BBVA');

    expect(movements).toHaveLength(1);
    expect(movements[0].deposito).toBe(1000);
    expect(sinImporte).toHaveLength(1);
  });

  test('fila sin fecha se excluye de movements y se reporta en sinFecha', async () => {
    const buffer = await bufferEstadoCuenta({
      nombreHoja: 'Hoja1',
      encabezado: ENCABEZADO_BBVA,
      filas: [
        [null, 'NOTA SIN FECHA', null, 1000, 501000],
        [new Date('2026-10-02T00:00:00.000Z'), 'SPEI RECIBIDO', null, 2000, 503000],
      ],
    });

    const { movements, sinFecha } = await parseEstadoCuentaReal(buffer, 'BBVA');

    expect(movements).toHaveLength(1);
    expect(sinFecha).toHaveLength(1);
  });

  test('hoja de movimientos se detecta aunque haya una hoja extra de resumen/carátula antes', async () => {
    const buffer = await bufferEstadoCuenta({
      nombreHoja: 'Caratula',
      encabezado: ['Cliente', 'Cuenta', 'Periodo'],
      filas: [['CAR COMERCIALIZADORA', '0109031014', 'OCT 2026']],
      hojasExtra: [
        {
          nombreHoja: 'Movimientos',
          encabezado: ENCABEZADO_BBVA,
          filas: [
            [new Date('2026-10-01T00:00:00.000Z'), 'DEPOSITO EFECTIVO', null, 90000, 316148.68],
          ],
        },
      ],
    });

    const { movements } = await parseEstadoCuentaReal(buffer, 'BBVA');

    expect(movements).toHaveLength(1);
    expect(movements[0].deposito).toBe(90000);
  });
});

describe('parseEstadoCuentaReal — Banamex', () => {
  const ENCABEZADO_BANAMEX = ['Fecha', 'Concepto', 'Depósito', 'Retiro', 'Saldo'];

  test('camino feliz: filas normales de depósito y retiro se parsean con fecha, montos y banco correctos', async () => {
    const buffer = await bufferEstadoCuenta({
      nombreHoja: 'Hoja1',
      encabezado: ENCABEZADO_BANAMEX,
      filas: [
        [new Date('2026-10-01T00:00:00.000Z'), 'PAGO RECIBIDO DE BANORTE', 24035880.17, null, 445738.08],
        [new Date('2026-10-02T00:00:00.000Z'), 'CHEQUE PAGADO', null, 23718233.10, 422019.98],
      ],
    });

    const { movements } = await parseEstadoCuentaReal(buffer, 'Banamex');

    expect(movements).toHaveLength(2);
    expect(movements[0].banco).toBe('Banamex');
    expect(movements[0].deposito).toBe(24035880.17);
    expect(movements[1].retiro).toBe(23718233.10);
  });

  test('fila sin importe se excluye de movements', async () => {
    const buffer = await bufferEstadoCuenta({
      nombreHoja: 'Hoja1',
      encabezado: ENCABEZADO_BANAMEX,
      filas: [
        [new Date('2026-10-01T00:00:00.000Z'), 'SALDO ANTERIOR INFORMATIVO', null, null, 128091.01],
        [new Date('2026-10-02T00:00:00.000Z'), 'DEPOSITO', 5000, null, 133091.01],
      ],
    });

    const { movements, sinImporte } = await parseEstadoCuentaReal(buffer, 'Banamex');

    expect(movements).toHaveLength(1);
    expect(sinImporte).toHaveLength(1);
  });
});

describe('parseEstadoCuentaReal — layout no reconocido (422)', () => {
  test('workbook sin ninguna hoja cuyo encabezado matchee los aliases del banco → 422 LAYOUT_NO_RECONOCIDO', async () => {
    const buffer = await bufferEstadoCuenta({
      nombreHoja: 'DatosRaros',
      encabezado: ['ColumnaX', 'ColumnaY', 'ColumnaZ'],
      filas: [['a', 'b', 'c']],
    });

    await expect(parseEstadoCuentaReal(buffer, 'BBVA')).rejects.toMatchObject({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    });
  });

  test('banco no soportado en esta fase (ej. Azteca) → error explícito, no silencioso', async () => {
    const buffer = await bufferEstadoCuenta({
      nombreHoja: 'Hoja1',
      encabezado: ['Fecha', 'Concepto', 'Cargo', 'Abono', 'Saldo'],
      filas: [[new Date('2026-10-01T00:00:00.000Z'), 'X', null, 100, 100]],
    });

    await expect(parseEstadoCuentaReal(buffer, 'Azteca')).rejects.toMatchObject({
      statusCode: 400,
      code: 'BANCO_NO_SOPORTADO',
    });
  });
});

describe('regresión: parseBankFile (plantilla oficial) no se ve afectado por parseEstadoCuentaReal', () => {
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
