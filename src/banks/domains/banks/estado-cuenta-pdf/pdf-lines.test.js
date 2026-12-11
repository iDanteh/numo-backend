'use strict';

// pdf-lines.test.js — Fase 3 (PR3b) de "Conciliación Bancaria contra Estado de
// Cuenta Real" (sdd/conciliacion-bancaria-estado-cuenta-real), tareas 3.3-3.5
// de tasks.md.
//
// Cubre el módulo base de extracción posicional de texto de un PDF
// (pdf-lines.js), ÚNICA parte impura del pipeline de Fase 3. NO cubre las
// máquinas de estado por banco (bbva.estado-cuenta.js/banamex.estado-cuenta.js,
// PR3c/PR3d) ni el wiring de index.js (PR3e) — ver tasks.md para ese alcance.
//
// Los PDFs de prueba se construyen EN EL TEST como un literal ASCII de PDF
// (design.md "Testing Strategy": "a tiny PDF generated in-test") — NUNCA los
// PDFs reales del usuario. `pdfkit` (ya dependencia del proyecto) se descartó
// a propósito acá: su dependencia `fontkit@3` es ESM-only y revienta bajo
// Jest ("Cannot use import statement outside a module" en
// fontkit/dist/node/index.js) aunque funciona en Node plano (Node 22+ sí
// soporta `require(esm)` nativo, Jest no) — confirmado al intentarlo. Construir
// el PDF a mano evita esa dependencia por completo y es justo lo que pide el
// diseño.

const {
  extraerLineasPdf,
  derivarBandasColumna,
  asignarColumnaPorX,
} = require('./pdf-lines');

// Capturado UNA vez, fuera de cualquier test/doMock — las fábricas de mock de
// abajo lo reusan por clausura en vez de volver a llamar jest.requireActual()
// dentro de la fábrica (eso producía `real.PasswordException is not a
// constructor`: la fábrica se evalúa de forma perezosa dentro del require
// anidado que dispara el propio código bajo prueba, y un requireActual()
// ejecutado en ESE punto no resuelve al módulo real de forma confiable).
const pdfjsLibReal = jest.requireActual('pdfjs-dist/legacy/build/pdf.js');

/**
 * Arma un PDF mínimo válido (xref/trailer reales, offsets calculados) con 1
 * fuente estándar (Helvetica, sin embeber) y N páginas, cada una con su
 * propio content stream de operadores `BT ... Tj ET` ya armados por el
 * caller. Cada string de `pagesContent[i]` es el cuerpo completo del content
 * stream de esa página (puede ser '' para una página en blanco sin texto).
 */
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

function tj(fuente, tamano, x, y, texto) {
  return `BT /${fuente} ${tamano} Tf ${x} ${y} Td (${texto}) Tj ET`;
}

// PDF sintético de 2 páginas que imita, en miniatura, la forma real de un
// encabezado de estado de cuenta (2 columnas de monto) + una fila de
// movimiento en la página 1, y una sola línea en la página 2 (para probar que
// el agrupamiento por página nunca mezcla líneas de páginas distintas aunque
// caigan en la misma Y).
function buildHappyPathPdf() {
  const page1 = [
    tj('F1', 10, 50, 700, 'FECHA'),
    tj('F1', 10, 300, 700, 'CARGOS'),
    tj('F1', 10, 400, 700, 'ABONOS'),
    tj('F1', 10, 50, 680, '01/ENE'),
    // xEnd de este token cae mucho más cerca del borde derecho de CARGOS
    // que del de ABONOS — ver test de asignarColumnaPorX más abajo.
    tj('F1', 10, 290, 680, '150.00'),
  ].join('\n');
  const page2 = tj('F1', 10, 50, 700, 'PAGINA 2');

  return buildPdf([page1, page2]);
}

function buildBlankPdf() {
  return buildPdf(['']);
}

describe('extraerLineasPdf', () => {
  test('camino feliz: agrupa tokens por línea (±2pt), por página, en orden arriba->abajo', async () => {
    const buffer = buildHappyPathPdf();
    const { lineas, numPaginas } = await extraerLineasPdf(buffer);

    expect(numPaginas).toBe(2);

    const lineasPagina1 = lineas.filter((l) => l.page === 1);
    const lineasPagina2 = lineas.filter((l) => l.page === 2);

    expect(lineasPagina1).toHaveLength(2);
    expect(lineasPagina2).toHaveLength(1);

    // Orden arriba->abajo: el encabezado (y mayor) va antes que la fila de
    // movimiento (y menor), ya que en PDF el origen es abajo-izquierda.
    const [encabezado, fila] = lineasPagina1;
    expect(encabezado.y).toBeGreaterThan(fila.y);
    expect(encabezado.text).toBe('FECHA CARGOS ABONOS');
    expect(fila.text).toBe('01/ENE 150.00');

    // Tokens ordenados izquierda->derecha dentro de la línea, con x/xEnd reales
    // (ningún item de espacio-en-blanco sintético de pdfjs queda como token).
    expect(encabezado.tokens.map((t) => t.str)).toEqual(['FECHA', 'CARGOS', 'ABONOS']);
    const cargosTok = encabezado.tokens.find((t) => t.str === 'CARGOS');
    expect(cargosTok.x).toBeCloseTo(300, 1);
    expect(cargosTok.xEnd).toBeGreaterThan(cargosTok.x);

    expect(lineasPagina2[0].text).toBe('PAGINA 2');
    expect(lineasPagina2[0].page).toBe(2);
  });

  test('PDF sin texto extraíble (página en blanco) -> 422 PDF_SIN_TEXTO', async () => {
    const buffer = buildBlankPdf();
    await expect(extraerLineasPdf(buffer)).rejects.toMatchObject({
      statusCode: 422,
      code: 'PDF_SIN_TEXTO',
    });
  });

  test('buffer que no es un PDF (falta la firma %PDF-) -> 422 FORMATO_NO_SOPORTADO', async () => {
    const buffer = Buffer.from('PK\x03\x04 esto es un xlsx, no un pdf');
    await expect(extraerLineasPdf(buffer)).rejects.toMatchObject({
      statusCode: 422,
      code: 'FORMATO_NO_SOPORTADO',
    });
  });

  test('PDF corrupto (estructura inválida tras la firma %PDF-) -> 422 PDF_ILEGIBLE', async () => {
    const buffer = Buffer.from(`%PDF-1.4\n${'esto no es un pdf real, son solo bytes de relleno. '.repeat(20)}`);
    await expect(extraerLineasPdf(buffer)).rejects.toMatchObject({
      statusCode: 422,
      code: 'PDF_ILEGIBLE',
    });
  });

  // Los siguientes 3 tests mockean `getDocument` de pdfjs-dist. `jest.spyOn`
  // directo no sirve acá: el bundle de pdfjs-dist exporta sus funciones con
  // `Object.defineProperty(..., {enumerable:true, configurable:false})`, así
  // que `spyOn` (que redefine la propiedad) tira "Cannot redefine property"
  // (confirmado al intentarlo). `jest.doMock` + `jest.resetModules()` evita el
  // problema: reemplaza el MÓDULO completo que ve `require()` en vez de mutar
  // el objeto ya congelado. `jest.doMock` NO queda aislado por `isolateModules`
  // (la fábrica de mock persiste a nivel del runtime de Jest, no del registro
  // de módulos) — confirmado al intentarlo sin este cleanup: el mock se
  // filtraba a los tests siguientes, incluso a los que usan el
  // `extraerLineasPdf` real importado arriba (cada llamada hace
  // `require('pdfjs-dist/...')` de nuevo adentro de la función). Por eso cada
  // uno de estos 3 tests deshace el mock en un `finally`.
  test('PDF protegido con contraseña (PasswordException de pdfjs-dist) -> 422 PDF_ILEGIBLE', async () => {
    // pdfjs-dist NO exporta la clase `PasswordException` públicamente desde
    // este build (confirmado: `Object.keys(lib)` no la incluye, a diferencia
    // de `InvalidPDFException` que sí) — igual que ocr-engine.js, nuestro
    // código solo distingue por `.name` (string), nunca por `instanceof`, así
    // que un Error plano con `.name = 'PasswordException'` es una simulación
    // fiel de lo que pdfjs realmente lanza quando el PDF trae contraseña.
    const fakePasswordException = new Error('No password given');
    fakePasswordException.name = 'PasswordException';

    let extraerConMock;
    jest.isolateModules(() => {
      jest.doMock('pdfjs-dist/legacy/build/pdf.js', () => ({
        ...pdfjsLibReal,
        getDocument: jest.fn(() => ({
          promise: Promise.reject(fakePasswordException),
        })),
      }));
      ({ extraerLineasPdf: extraerConMock } = require('./pdf-lines'));
    });

    try {
      await expect(extraerConMock(buildHappyPathPdf())).rejects.toMatchObject({
        statusCode: 422,
        code: 'PDF_ILEGIBLE',
      });
    } finally {
      jest.dontMock('pdfjs-dist/legacy/build/pdf.js');
      jest.resetModules();
    }
  });

  test('PDF de más de 1000 páginas -> 422, se rechaza ANTES de procesar ninguna página', async () => {
    const getPageSpy = jest.fn(() => {
      throw new Error('no debería llamarse getPage si ya se rechazó por el tope de páginas');
    });

    let extraerConMock;
    jest.isolateModules(() => {
      jest.doMock('pdfjs-dist/legacy/build/pdf.js', () => ({
        ...pdfjsLibReal,
        getDocument: jest.fn(() => ({
          promise: Promise.resolve({ numPages: 1001, getPage: getPageSpy }),
        })),
      }));
      ({ extraerLineasPdf: extraerConMock } = require('./pdf-lines'));
    });

    try {
      await expect(extraerConMock(buildHappyPathPdf())).rejects.toMatchObject({ statusCode: 422 });
      expect(getPageSpy).not.toHaveBeenCalled();
    } finally {
      jest.dontMock('pdfjs-dist/legacy/build/pdf.js');
      jest.resetModules();
    }
  });

  test('llama a getDocument con isEvalSupported:false y disableFontFace:true (CVE-2024-4367, mismo patrón que ocr-engine.js)', async () => {
    let extraerConMock;
    let getDocumentSpy;
    jest.isolateModules(() => {
      jest.doMock('pdfjs-dist/legacy/build/pdf.js', () => {
        getDocumentSpy = jest.fn((...args) => pdfjsLibReal.getDocument(...args));
        return { ...pdfjsLibReal, getDocument: getDocumentSpy };
      });
      ({ extraerLineasPdf: extraerConMock } = require('./pdf-lines'));
    });

    try {
      await extraerConMock(buildHappyPathPdf());

      expect(getDocumentSpy).toHaveBeenCalledWith(
        expect.objectContaining({ isEvalSupported: false, disableFontFace: true, verbosity: 0 }),
      );
    } finally {
      jest.dontMock('pdfjs-dist/legacy/build/pdf.js');
      jest.resetModules();
    }
  });
});

describe('derivarBandasColumna / asignarColumnaPorX', () => {
  const columnas = [
    { nombre: 'cargos', patron: /^CARGOS$/i },
    { nombre: 'abonos', patron: /^ABONOS$/i },
  ];

  test('deriva el borde derecho (xEnd) de cada columna a partir del encabezado real extraído del PDF', async () => {
    const { lineas } = await extraerLineasPdf(buildHappyPathPdf());
    const encabezado = lineas.find((l) => l.page === 1 && l.text === 'FECHA CARGOS ABONOS');

    const bandas = derivarBandasColumna(encabezado, columnas);

    expect(Object.keys(bandas).sort()).toEqual(['abonos', 'cargos']);
    expect(bandas.cargos).toBeLessThan(bandas.abonos);
  });

  test('asigna un monto a la columna más cercana por xEnd, aun sin alinear exacto con el encabezado', async () => {
    const { lineas } = await extraerLineasPdf(buildHappyPathPdf());
    const encabezado = lineas.find((l) => l.page === 1 && l.text === 'FECHA CARGOS ABONOS');
    const fila = lineas.find((l) => l.page === 1 && l.text === '01/ENE 150.00');

    const bandas = derivarBandasColumna(encabezado, columnas);
    const montoToken = fila.tokens.find((t) => t.str === '150.00');

    // El token "150.00" se escribió deliberadamente desalineado del borde
    // izquierdo de CARGOS (x=290 vs x=300 del encabezado) — su xEnd cae
    // dentro de la banda de CARGOS, muy lejos de la de ABONOS.
    expect(asignarColumnaPorX(montoToken.xEnd, bandas)).toBe('cargos');
  });

  test('un xEnd a medio camino exacto entre 2 bandas resuelve de forma determinista (gana la banda de menor xEdge)', () => {
    const bandas = { cargos: 100, abonos: 200 };
    // Exactamente a 50pt de cada una -> empate exacto.
    expect(asignarColumnaPorX(150, bandas)).toBe('cargos');
  });

  test('un xEnd claramente más cercano a una columna se asigna a esa columna', () => {
    const bandas = { cargos: 100, abonos: 200 };
    expect(asignarColumnaPorX(195, bandas)).toBe('abonos');
  });

  test('bandas vacío devuelve null', () => {
    expect(asignarColumnaPorX(150, {})).toBeNull();
  });
});
