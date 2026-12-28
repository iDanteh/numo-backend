'use strict';

jest.mock('./conciliacion-real.service');

const ExcelJS = require('exceljs');
const conciliacionRealService = require('./conciliacion-real.service');
const dni = require('./conciliacion-manual-poliza-ni.service');

function cruceFixture(overrides = {}) {
  return {
    runId: 'r1', banco: 'BBVA', year: 2026, month: 12,
    lineas: [
      {
        idx: 0, resultado: 'conciliado', fecha: new Date('2026-12-05T12:00:00Z'),
        concepto: 'DEPOSITO EN EFECTIVO', deposito: 1000, retiro: null, diferencia: 0,
        movimientos: [{ movementId: 'm1', folioNumo: '050001', ficha: null, fichaEfectivoLinks: [], saldoErp: 1000, justificacionManual: null, cxcs: [] }],
      },
      {
        idx: 1, resultado: 'registrado', fecha: new Date('2026-12-10T12:00:00Z'),
        concepto: 'ABONO TRANSFERENCIA SPEI', deposito: 15000, retiro: null, diferencia: 15000,
        movimientos: [{ movementId: 'm2', folioNumo: '050002', ficha: null, fichaEfectivoLinks: [], saldoErp: null, justificacionManual: null, cxcs: [] }],
      },
      {
        // Línea 'falta': sin BankMovement/folioNumo -- solo existe en el estado de cuenta.
        idx: 2, resultado: 'falta', fecha: new Date('2026-12-12T12:00:00Z'),
        concepto: 'DEPOSITO EN EFECTIVO ATM', deposito: 500, retiro: null, diferencia: null,
        movimientos: [],
      },
      {
        // Retiro: nunca debe entrar a ninguna pestaña (deposito null).
        idx: 3, resultado: 'conciliado', fecha: new Date('2026-12-15T12:00:00Z'),
        concepto: 'PAGO PROVEEDOR', deposito: null, retiro: 2000, diferencia: 0,
        movimientos: [{ movementId: 'm4', folioNumo: '050004', ficha: null, fichaEfectivoLinks: [], saldoErp: 2000, justificacionManual: null, cxcs: [] }],
      },
    ],
    ...overrides,
  };
}

function runFixture(overrides = {}) {
  return {
    runId: 'r1', banco: 'BBVA', year: 2026, month: 12,
    lineas: [
      { idx: 0, numeroAutorizacion: null, referenciaNumerica: null },
      { idx: 1, numeroAutorizacion: null, referenciaNumerica: null },
      { idx: 2, numeroAutorizacion: '301314', referenciaNumerica: 'REF301314' },
      { idx: 3, numeroAutorizacion: null, referenciaNumerica: null },
    ],
    ...overrides,
  };
}

async function workbookDesde(buffer) {
  const wb = new ExcelJS.Workbook();
  await wb.xlsx.load(buffer);
  return wb;
}

function filasDe(sheet) {
  const filas = [];
  sheet.eachRow((r) => filas.push(r.values.slice(1)));
  return filas;
}

beforeEach(() => {
  conciliacionRealService.obtenerCruceConPolizas.mockResolvedValue(cruceFixture());
  conciliacionRealService.obtenerCorrida.mockResolvedValue(runFixture());
});

describe('_desgloseIva', () => {
  test('desglosa NI/IVA al 16%, igual que el Excel real de referencia', () => {
    expect(dni._desgloseIva(15000)).toEqual({ ni: 12931.03, iva: 2068.97 });
    expect(dni._desgloseIva(1500)).toEqual({ ni: 1293.1, iva: 206.9 });
  });
});

describe('generarPolizaNiExcel', () => {
  test('pestaña Poliza: encabezado P (tipo Diario, folio, concepto) y solo las líneas con depósito y resultado != conciliado', async () => {
    const { buffer, nombre, banco, year, month, folio } = await dni.generarPolizaNiExcel({ runId: 'r1', folioInicial: 198 });
    expect({ banco, year, month, folio }).toEqual({ banco: 'BBVA', year: 2026, month: 12, folio: 198 });
    expect(nombre).toBe('Poliza_NI_BBVA_198_202612_CONTPAQ.xlsx');

    const wb = await workbookDesde(buffer);
    const filas = filasDe(wb.getWorksheet('Poliza'));
    // Encabezado P: fecha=31/12/2026 (último día del mes), tipo '3' (Diario), folio 198.
    expect(filas[0].slice(0, 7)).toEqual(['P', new Date(Date.UTC(2026, 11, 31)), '3', 198, '1', '0', 'DEPOSITOS NO IDENTIFICADOS BBVA DICIEMBRE 2026']);

    // Solo 2 líneas entran: idx 1 (registrado, $15,000) e idx 2 (falta, $500) -- idx 0
    // (conciliado) e idx 3 (retiro) quedan fuera. 3 renglones M1 por línea (banco/NI/IVA).
    expect(filas).toHaveLength(1 + 6);
    expect(filas[1]).toEqual(['M1', 1102011001, 'REF.', 0, 15000, 22, 0, 'ABONO TRANSFERENCIA SPEI / 050002', 1, '']);
    expect(filas[2]).toEqual(['M1', 2103030001, 'NI', 1, 12931.03, 0, 0, 'ABONO TRANSFERENCIA SPEI / 050002', 1, '']);
    expect(filas[3]).toEqual(['M1', 2104010002, 'IVA', 1, 2068.97, 0, 0, 'ABONO TRANSFERENCIA SPEI / 050002', 1, '']);
    // Línea 'falta' (idx 2): sin folioNumo -- usa la referencia cruda del estado de cuenta.
    expect(filas[4]).toEqual(['M1', 1102011001, 'REF.', 0, 500, 22, 0, 'DEPOSITO EN EFECTIVO ATM / REF301314', 1, '']);
  });

  test('pestaña Conciliados: solo depósitos con resultado conciliado, formato detalle (no CONTPAQ)', async () => {
    const { buffer } = await dni.generarPolizaNiExcel({ runId: 'r1', folioInicial: 198 });
    const wb = await workbookDesde(buffer);
    const filas = filasDe(wb.getWorksheet('Conciliados'));
    expect(filas).toHaveLength(2); // encabezado + 1 fila (idx 0)
    expect(filas[1][0]).toBe('05/12/2026');
    expect(filas[1][2]).toBe(1000); // Depósito
    expect(filas[1][3]).toBe('Conciliado'); // Resultado
    expect(filas[1][4]).toBe('050001'); // Folio NUMO
  });

  test('pestaña Sin conciliar: mismo conjunto que entra a la póliza, con columnas de detalle', async () => {
    const { buffer } = await dni.generarPolizaNiExcel({ runId: 'r1', folioInicial: 198 });
    const wb = await workbookDesde(buffer);
    const filas = filasDe(wb.getWorksheet('Sin conciliar'));
    expect(filas).toHaveLength(3); // encabezado + 2 filas (idx 1 y 2)
    expect(filas[1][3]).toBe('Registrado');
    expect(filas[2][3]).toBe('Falta en Numo');
    // ExcelJS no guarda celdas null: row.values las deja como hueco (undefined), no null.
    expect(filas[2][4]).toBeUndefined(); // sin folioNumo
  });

  test('folioInicial inválido (vacío, cero o no entero) rechaza con BadRequestError', async () => {
    await expect(dni.generarPolizaNiExcel({ runId: 'r1', folioInicial: undefined })).rejects.toThrow(/folio/i);
    await expect(dni.generarPolizaNiExcel({ runId: 'r1', folioInicial: 0 })).rejects.toThrow(/folio/i);
    await expect(dni.generarPolizaNiExcel({ runId: 'r1', folioInicial: '12.5' })).rejects.toThrow(/folio/i);
  });

  test('banco sin cuenta contable mapeada rechaza con BadRequestError', async () => {
    conciliacionRealService.obtenerCruceConPolizas.mockResolvedValue(cruceFixture({ banco: 'Desconocido' }));
    conciliacionRealService.obtenerCorrida.mockResolvedValue(runFixture({ banco: 'Desconocido' }));
    await expect(dni.generarPolizaNiExcel({ runId: 'r1', folioInicial: 1 })).rejects.toThrow(/cuenta contable/i);
  });

  test('sin depósitos pendientes (todo conciliado) rechaza con BadRequestError en vez de generar una póliza vacía', async () => {
    conciliacionRealService.obtenerCruceConPolizas.mockResolvedValue(cruceFixture({
      lineas: [cruceFixture().lineas[0]], // solo la línea 'conciliado'
    }));
    await expect(dni.generarPolizaNiExcel({ runId: 'r1', folioInicial: 1 })).rejects.toThrow(/no hay depósitos pendientes/i);
  });
});
