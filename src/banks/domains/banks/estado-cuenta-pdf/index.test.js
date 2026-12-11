'use strict';

// index.test.js — Fase 3 (PR3e) de "Conciliación Bancaria contra Estado de
// Cuenta Real" (sdd/conciliacion-bancaria-estado-cuenta-real), tareas
// 3.11-3.12 de tasks.md.
//
// Integración END-TO-END de `parseEstadoCuentaReal(buffer, banco)`: pdf-lines.js
// -> máquina de estados del banco -> self-check. Cubre los 6 casos de error de
// la tabla de design.md D.4 (`BANCO_NO_SOPORTADO`, `FORMATO_NO_SOPORTADO`,
// `PDF_ILEGIBLE`, `PDF_SIN_TEXTO`, `LAYOUT_NO_RECONOCIDO`,
// `ESTADO_CUENTA_INCONSISTENTE`) MÁS un PDF sintético de camino feliz por
// banco (BBVA y Banamex), construido EN EL TEST como un literal ASCII de PDF
// — mismo criterio que pdf-lines.test.js (PR3b): `pdfkit` se descarta a
// propósito (su dependencia `fontkit@3` es ESM-only y revienta bajo Jest).
// Los PDFs NUNCA se guardan en disco ni se commitean (ver tasks.md 3.13 / el
// `.gitignore` agregado en esta misma unidad).

const { parseEstadoCuentaReal } = require('./index');

// ── Helpers de construcción de PDF (duplicados de pdf-lines.test.js a
// propósito — mismo criterio de autocontención que ya usan
// bbva.estado-cuenta.test.js/banamex.estado-cuenta.test.js con sus propios
// helpers de VisualLine[]: cada archivo de test arma sus propios fixtures sin
// depender de imports cruzados entre archivos de test). ────────────────────

function buildPdf(pagesContent) {
  let nextId = 1;
  const catalogId = nextId++;
  const pagesId = nextId++;
  const fontId = nextId++;

  const pageIds = [];
  const contentIds = [];
  for (let i = 0; i < pagesContent.length; i++) {
    pageIds.push(nextId++);
    contentIds.push(nextId++);
  }

  const objects = {};
  objects[catalogId] = `<< /Type /Catalog /Pages ${pagesId} 0 R >>`;
  objects[pagesId] =
    `<< /Type /Pages /Kids [${pageIds.map((id) => `${id} 0 R`).join(' ')}] /Count ${pageIds.length} >>`;
  objects[fontId] = '<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>';

  for (let i = 0; i < pagesContent.length; i++) {
    const pageId = pageIds[i];
    const contentId = contentIds[i];
    objects[pageId] =
      `<< /Type /Page /Parent ${pagesId} 0 R /MediaBox [0 0 612 792] `
      + `/Resources << /Font << /F1 ${fontId} 0 R >> >> /Contents ${contentId} 0 R >>`;
    const stream = pagesContent[i];
    objects[contentId] = `<< /Length ${Buffer.byteLength(stream, 'latin1')} >>\nstream\n${stream}\nendstream`;
  }

  const maxId = nextId - 1;
  let body = '%PDF-1.4\n';
  const offsets = new Array(maxId + 1).fill(0);
  for (let id = 1; id <= maxId; id++) {
    offsets[id] = Buffer.byteLength(body, 'latin1');
    body += `${id} 0 obj\n${objects[id]}\nendobj\n`;
  }
  const xrefOffset = Buffer.byteLength(body, 'latin1');
  let xref = `xref\n0 ${maxId + 1}\n0000000000 65535 f \n`;
  for (let id = 1; id <= maxId; id++) {
    xref += `${String(offsets[id]).padStart(10, '0')} 00000 n \n`;
  }
  body += xref;
  body += `trailer\n<< /Size ${maxId + 1} /Root ${catalogId} 0 R >>\nstartxref\n${xrefOffset}\n%%EOF`;

  return Buffer.from(body, 'latin1');
}

// Escapa '\', '(' y ')' — en un PDF real, un literal de texto `(...)` usa esos
// 2 caracteres como delimitadores de anidamiento; sin escapar, un token como
// '(' o ')' sueltos (el Banamex real imprime "( + ) N Depósitos") corrompen el
// content stream (confirmado al depurar: el resto del stream quedaba
// atrapado dentro de un único literal de texto gigante).
function _escaparTextoPdf(texto) {
  return texto.replace(/\\/g, '\\\\').replace(/\(/g, '\\(').replace(/\)/g, '\\)');
}

function tj(x, y, texto) {
  return `BT /F1 10 Tf ${x} ${y} Td (${_escaparTextoPdf(texto)}) Tj ET`;
}

describe('parseEstadoCuentaReal', () => {
  test('banco no reconocido -> 400 BANCO_NO_SOPORTADO (no llega a tocar el buffer)', async () => {
    await expect(parseEstadoCuentaReal(Buffer.from('cualquier cosa'), 'Santander')).rejects.toMatchObject({
      statusCode: 400,
      code: 'BANCO_NO_SOPORTADO',
    });
  });

  test('buffer que no es un PDF -> 422 FORMATO_NO_SOPORTADO', async () => {
    const buffer = Buffer.from('PK\x03\x04 esto es un xlsx, no un pdf');
    await expect(parseEstadoCuentaReal(buffer, 'BBVA')).rejects.toMatchObject({
      statusCode: 422,
      code: 'FORMATO_NO_SOPORTADO',
    });
  });

  test('PDF corrupto (estructura inválida tras la firma %PDF-) -> 422 PDF_ILEGIBLE', async () => {
    const buffer = Buffer.from(`%PDF-1.4\n${'esto no es un pdf real, son solo bytes de relleno. '.repeat(20)}`);
    await expect(parseEstadoCuentaReal(buffer, 'BBVA')).rejects.toMatchObject({
      statusCode: 422,
      code: 'PDF_ILEGIBLE',
    });
  });

  test('PDF sin texto extraíble -> 422 PDF_SIN_TEXTO', async () => {
    const buffer = buildPdf(['']);
    await expect(parseEstadoCuentaReal(buffer, 'BBVA')).rejects.toMatchObject({
      statusCode: 422,
      code: 'PDF_SIN_TEXTO',
    });
  });

  test('sin encabezado de columnas reconocible -> 422 LAYOUT_NO_RECONOCIDO', async () => {
    const page = [
      tj(50, 750, 'PERIODO'), tj(110, 750, 'DEL'), tj(140, 750, '01/12/2026'), tj(210, 750, 'AL'), tj(240, 750, '31/12/2026'),
      tj(50, 700, 'texto'), tj(100, 700, 'que'), tj(140, 700, 'nunca'), tj(180, 700, 'forma'), tj(220, 700, 'el'), tj(250, 700, 'encabezado'), tj(320, 700, 'esperado'),
    ].join('\n');
    const buffer = buildPdf([page]);

    await expect(parseEstadoCuentaReal(buffer, 'BBVA')).rejects.toMatchObject({
      statusCode: 422,
      code: 'LAYOUT_NO_RECONOCIDO',
    });
  });

  test('totalesDeclarados que no cuadran con los movimientos reales -> 422 ESTADO_CUENTA_INCONSISTENTE', async () => {
    const page = [
      tj(50, 750, 'PERIODO'), tj(110, 750, 'DEL'), tj(140, 750, '01/12/2026'), tj(210, 750, 'AL'), tj(240, 750, '31/12/2026'),
      tj(50, 730, 'FECHA'), tj(150, 730, 'COD.'), tj(200, 730, 'DESCRIPCIÓN'), tj(280, 730, 'REFERENCIA'), tj(300, 730, 'CARGOS'), tj(450, 730, 'ABONOS'),
      tj(50, 710, '05/DIC'), tj(100, 710, '05/DIC'), tj(150, 710, 'N06'), tj(200, 710, 'MOVIMIENTO'), tj(300, 710, '100.00'),
      // Totales deliberadamente inconsistentes con el único movimiento real de arriba.
      tj(50, 670, 'TOTAL'), tj(90, 670, 'DE'), tj(130, 670, 'MOVIMIENTOS'), tj(220, 670, 'CARGOS'), tj(290, 670, '99'), tj(330, 670, '$99,999.99'), tj(440, 670, 'ABONOS'), tj(500, 670, '50'), tj(540, 670, '$50,000.00'),
    ].join('\n');
    const buffer = buildPdf([page]);

    await expect(parseEstadoCuentaReal(buffer, 'BBVA')).rejects.toMatchObject({
      statusCode: 422,
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    });
  });

  test('camino feliz BBVA: PDF sintético completo -> lineas + meta correctos, self-check pasa', async () => {
    const page = [
      tj(50, 750, 'PERIODO'), tj(110, 750, 'DEL'), tj(140, 750, '01/12/2026'), tj(210, 750, 'AL'), tj(240, 750, '31/12/2026'),
      tj(50, 730, 'FECHA'), tj(150, 730, 'COD.'), tj(200, 730, 'DESCRIPCIÓN'), tj(280, 730, 'REFERENCIA'), tj(300, 730, 'CARGOS'), tj(450, 730, 'ABONOS'),
      // Movimiento 1: retiro 100.00 (monto cerca de la banda CARGOS, xEnd≈330
      // vs CARGOS xEnd≈343/ABONOS xEnd≈493). Palabras separadas por un gap
      // amplio (no solo el espacio natural del texto) — un gap chico entre
      // tokens hace que pdfjs los funda en UN solo item de texto (confirmado
      // al depurar: "SERVICIO" + "100.00" con solo 50pt de separación se
      // fusionaban en "SERVICIO 100.00", un único token, rompiendo la
      // detección del monto).
      tj(50, 710, '05/DIC'), tj(100, 710, '05/DIC'), tj(150, 710, 'N06'), tj(200, 710, 'CARGO'), tj(300, 710, '100.00'),
      // Movimiento 2: depósito 50.00 (monto cerca de la banda ABONOS,
      // xEnd≈475), cierra con un saldo impreso (único token -> colapso OPER=LIQ).
      tj(50, 690, '06/DIC'), tj(100, 690, '06/DIC'), tj(150, 690, 'N06'), tj(200, 690, 'ABONO'), tj(450, 690, '50.00'), tj(540, 690, '9,950.00'),
      // Fin de sección + totales declarados (cuadran: 1 cargo $100.00, 1 abono $50.00).
      tj(50, 670, 'TOTAL'), tj(90, 670, 'DE'), tj(130, 670, 'MOVIMIENTOS'), tj(220, 670, 'CARGOS'), tj(290, 670, '1'), tj(320, 670, '$100.00'), tj(410, 670, 'ABONOS'), tj(480, 670, '1'), tj(510, 670, '$50.00'),
    ].join('\n');
    const buffer = buildPdf([page]);

    const resultado = await parseEstadoCuentaReal(buffer, 'BBVA');

    expect(resultado.lineas).toHaveLength(2);
    expect(resultado.lineas[0].retiro).toBe(100.00);
    expect(resultado.lineas[0].deposito).toBeNull();
    expect(resultado.lineas[1].deposito).toBe(50.00);
    expect(resultado.lineas[1].retiro).toBeNull();

    expect(resultado.meta.banco).toBe('BBVA');
    expect(resultado.meta.paginas).toBe(1);
    expect(resultado.meta.cuentaUltimos4).toBeNull(); // gap conocido, ver index.js
    expect(resultado.meta.periodo).toEqual({
      desde: { dia: 1, mes: 12, anio: 2026 },
      hasta: { dia: 31, mes: 12, anio: 2026 },
    });
    expect(resultado.meta.totalesDeclarados).toEqual({
      cargos: { cantidad: 1, monto: 100.00 },
      abonos: { cantidad: 1, monto: 50.00 },
    });
  });

  test('camino feliz Banamex: PDF sintético completo -> lineas + meta correctos, self-check pasa', async () => {
    const page = [
      // MediaBox es [0 0 612 792] (design.md usa carta/letter) — y debe
      // quedar DENTRO de los 792pt de alto; un Td con y=800 queda fuera de la
      // página y pdfjs simplemente no extrae ese texto (confirmado al
      // depurar: la línea entera desaparecía de `lineas`, sin error).
      tj(10, 780, 'ESTADO'), tj(60, 780, 'DE'), tj(90, 780, 'CUENTA'), tj(140, 780, 'AL'), tj(170, 780, '31'), tj(190, 780, 'DE'), tj(220, 780, 'OCTUBRE'), tj(280, 780, 'DE'), tj(310, 780, '2026'),
      tj(50, 770, 'Saldo'), tj(90, 770, 'Anterior'), tj(150, 770, '$1,000.00'),
      tj(50, 760, '('), tj(60, 760, '+'), tj(70, 760, ')'), tj(90, 760, '1'), tj(130, 760, 'Depositos'), tj(200, 760, '$50.00'),
      tj(50, 750, '('), tj(60, 750, '-'), tj(70, 750, ')'), tj(90, 750, '1'), tj(130, 750, 'Retiros'), tj(200, 750, '$100.00'),
      tj(17, 740, 'FECHA'), tj(100, 740, 'CONCEPTO'), tj(260, 740, 'RETIROS'), tj(400, 740, 'DEPOSITOS'), tj(520, 740, 'SALDO'),
      // Movimiento 1 (01 OCT): retiro 100.00, sin saldo impreso (no es el cierre del día).
      tj(17, 720, '01'), tj(42, 720, 'OCT'), tj(100, 720, 'PAGO'), tj(150, 720, 'RECIBIDO'),
      tj(55, 710, 'HORA'), tj(100, 710, '10:00'), tj(140, 710, 'SUC'), tj(170, 710, '0859'), tj(250, 710, '100.00'),
      // Movimiento 2 (02 OCT): depósito 50.00, con saldo impreso (cierre de día: 1000-100+50=950, cuadra).
      tj(17, 700, '02'), tj(42, 700, 'OCT'), tj(100, 700, 'DEPOSITO'), tj(160, 700, 'VARIOS'),
      tj(55, 690, 'HORA'), tj(100, 690, '11:00'), tj(140, 690, 'SUC'), tj(170, 690, '0859'), tj(390, 690, '50.00'), tj(460, 690, '950.00'),
      tj(50, 680, 'SALDO'), tj(100, 680, 'MINIMO'), tj(160, 680, 'REQUERIDO'),
    ].join('\n');
    const buffer = buildPdf([page]);

    const resultado = await parseEstadoCuentaReal(buffer, 'Banamex');

    expect(resultado.lineas).toHaveLength(2);
    expect(resultado.lineas[0].retiro).toBe(100.00);
    expect(resultado.lineas[0].deposito).toBeNull();
    expect(resultado.lineas[1].deposito).toBe(50.00);
    expect(resultado.lineas[1].retiro).toBeNull();
    expect(resultado.lineas[1].saldo).toBe(950.00);

    expect(resultado.meta.banco).toBe('Banamex');
    expect(resultado.meta.paginas).toBe(1);
    expect(resultado.meta.cuentaUltimos4).toBeNull();
    expect(resultado.meta.periodo).toEqual({ desde: null, hasta: { dia: 31, mes: 10, anio: 2026 } });
    expect(resultado.meta.totalesDeclarados).toEqual({
      depositos: { cantidad: 1, monto: 50.00 },
      retiros: { cantidad: 1, monto: 100.00 },
    });
  });
});
