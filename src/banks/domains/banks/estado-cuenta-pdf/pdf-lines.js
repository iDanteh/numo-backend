'use strict';

// pdf-lines.js — Fase 3 (PR3b) de "Conciliación Bancaria contra Estado de
// Cuenta Real" (ver design.md sección D.2, punto 1, topic
// sdd/conciliacion-bancaria-estado-cuenta-real).
//
// ÚNICA parte impura del pipeline de parseo de estados de cuenta PDF (BBVA/
// Banamex, ver bbva.estado-cuenta.js/banamex.estado-cuenta.js, PR3c/PR3d,
// corridas futuras). Este módulo NO sabe nada de bancos: solo abre el PDF,
// extrae cada fragmento de texto con su posición x/y vía pdfjs-dist, y agrupa
// esos fragmentos en líneas visuales (misma fila ≈ misma Y) por página. Las
// máquinas de estado por banco son quienes interpretan esas líneas.
//
// Deposito vs retiro NO está en el texto — solo la posición x bajo la columna
// correcta lo distingue (ver design.md D.1), por eso `derivarBandasColumna`/
// `asignarColumnaPorX` viven acá: son infraestructura genérica de "columna
// por posición", reusada por ambos bancos sin duplicar la lógica de bandas.

const { UnprocessableError } = require('../../../shared/errors/AppError');

const PDF_MAGIC = Buffer.from('%PDF-', 'latin1');

// Un estado de cuenta real nunca se acerca a esto (BBVA: 244 páginas; Banamex:
// 237, ver design.md D.1) — protege contra un PDF anormalmente grande que
// forzaría a procesar miles de páginas de forma síncrona.
const MAX_PAGINAS = 1000;

// Tolerancia vertical para considerar que 2 fragmentos de texto están en la
// MISMA línea visual (design.md: "±2pt"). Se compara siempre contra la Y del
// PRIMER fragmento de la línea (el "ancla"), nunca contra el último agregado,
// para no acumular drift fragmento a fragmento dentro de una misma fila larga.
const Y_TOLERANCIA = 2;

// Umbral de "PDF escaneado sin texto" (design.md D.4): promedio de caracteres
// por página, medido SOLO sobre las primeras páginas (barato, corta rápido
// antes de procesar un documento entero de 1000 páginas sin texto real).
const MIN_CHARS_PROMEDIO_TEXTO = 20;
const PAGINAS_MUESTRA_TEXTO = 3;

function _esBufferPdf(buffer) {
  return Buffer.isBuffer(buffer)
    && buffer.length >= PDF_MAGIC.length
    && buffer.subarray(0, PDF_MAGIC.length).equals(PDF_MAGIC);
}

/**
 * Agrupa los TextItem crudos de pdfjs-dist (`page.getTextContent()`) en
 * líneas visuales por posición Y, para una sola página.
 *
 * Cada TextItem trae su posición en `transform` ([a,b,c,d,e,f], donde e=x,
 * f=y en espacio de página — el origen de un PDF es abajo-izquierda, Y crece
 * hacia arriba) y su ancho en `width`. Fragmentos puramente de espacio en
 * blanco (pdfjs a veces sintetiza un item " " para rellenar el hueco visual
 * entre 2 bloques de texto en la misma línea) se descartan: no son datos,
 * solo ruido de layout que ya queda representado por el espacio que separa
 * los tokens reales en `VisualLine.text`.
 */
function _agruparPorY(items, numeroPagina) {
  const lineas = [];

  for (const item of items) {
    const texto = item.str;
    if (!texto || !texto.trim()) continue;

    const x = item.transform[4];
    const y = item.transform[5];

    let linea = lineas.find((l) => Math.abs(l.y - y) <= Y_TOLERANCIA);
    if (!linea) {
      linea = { page: numeroPagina, y, tokens: [] };
      lineas.push(linea);
    }
    linea.tokens.push({ str: texto, x, xEnd: x + (item.width || 0) });
  }

  // Arriba -> abajo (Y descendente, ya que el origen PDF es abajo-izquierda).
  lineas.sort((a, b) => b.y - a.y);
  for (const linea of lineas) {
    linea.tokens.sort((a, b) => a.x - b.x);
    linea.text = linea.tokens.map((t) => t.str).join(' ');
  }
  return lineas;
}

/**
 * Extrae, de un buffer PDF, el texto posicional de cada página agrupado en
 * líneas visuales (`VisualLine {page,y,text,tokens:[{str,x,xEnd}]}`, ver
 * design.md D.2). ÚNICO punto de entrada impuro del pipeline de Fase 3 — las
 * máquinas de estado por banco (PR3c/PR3d) consumen `lineas` en orden de
 * aparición (página y luego Y descendente) sin volver a tocar pdfjs-dist.
 *
 * Errores (design.md D.4, los que le corresponden a ESTE módulo — ver
 * tasks.md 3.3): PDF cifrado/corrupto -> 422 `PDF_ILEGIBLE`; buffer que no es
 * un PDF -> 422 `FORMATO_NO_SOPORTADO`; PDF sin texto extraíble (escaneado) ->
 * 422 `PDF_SIN_TEXTO`; más de `MAX_PAGINAS` páginas -> 422 (mismo código que
 * PDF_SIN_TEXTO le serviría de poco al llamador — se usa un mensaje propio,
 * ver `error.code`). El resto de la tabla de errores de design.md
 * (`BANCO_NO_SOPORTADO`, `LAYOUT_NO_RECONOCIDO`, `ESTADO_CUENTA_INCONSISTENTE`)
 * es responsabilidad de capas más arriba (bbva/banamex.estado-cuenta.js,
 * estado-cuenta-pdf/index.js — PR3c/PR3d/PR3e), no de este módulo.
 *
 * @param {Buffer} buffer
 * @returns {Promise<{ lineas: Array, numPaginas: number }>}
 */
async function extraerLineasPdf(buffer) {
  if (!_esBufferPdf(buffer)) {
    const err = new UnprocessableError('El archivo no es un PDF (falta la firma %PDF-).');
    err.code = 'FORMATO_NO_SOPORTADO';
    throw err;
  }

  const pdfjsLib = require('pdfjs-dist/legacy/build/pdf.js');
  pdfjsLib.GlobalWorkerOptions.workerSrc =
    require.resolve('pdfjs-dist/legacy/build/pdf.worker.js');

  const data = new Uint8Array(buffer);
  let pdf;
  try {
    // isEvalSupported:false (defensa en profundidad, CVE-2024-4367, MISMO
    // patrón que ocr-engine.js#renderPdfToImages): desactiva el intérprete JS
    // de fuentes de pdfjs. disableFontFace:true adicional acá (no en
    // ocr-engine.js): este módulo nunca renderiza a canvas, solo extrae
    // texto, así que cargar fuentes reales nunca hace falta.
    pdf = await pdfjsLib.getDocument({
      data,
      verbosity: 0,
      isEvalSupported: false,
      disableFontFace: true,
    }).promise;
  } catch (openErr) {
    // Errores nombrados por pdfjs-dist (ver PasswordException/
    // InvalidPDFException en pdfjs-dist/legacy/build/pdf.js) — mismo criterio
    // de distinción por .name que ya usa ocr-engine.js.
    if (openErr.name === 'PasswordException') {
      const err = new UnprocessableError(
        'El PDF está protegido con contraseña — no se puede leer automáticamente.',
      );
      err.code = 'PDF_ILEGIBLE';
      throw err;
    }
    if (openErr.name === 'InvalidPDFException') {
      const err = new UnprocessableError('El archivo no es un PDF válido o está corrupto.');
      err.code = 'PDF_ILEGIBLE';
      throw err;
    }
    throw openErr;
  }

  if (pdf.numPages > MAX_PAGINAS) {
    const err = new UnprocessableError(
      `El PDF tiene ${pdf.numPages} páginas, excede el límite de ${MAX_PAGINAS}.`,
    );
    err.code = 'PDF_DEMASIADO_GRANDE';
    throw err;
  }

  const lineas = [];
  let charsMuestra = 0;

  for (let numero = 1; numero <= pdf.numPages; numero++) {
    const page = await pdf.getPage(numero);
    const content = await page.getTextContent();
    const lineasPagina = _agruparPorY(content.items, numero);
    lineas.push(...lineasPagina);

    if (numero <= PAGINAS_MUESTRA_TEXTO) {
      charsMuestra += lineasPagina.reduce((acc, l) => acc + l.text.length, 0);
    }

    page.cleanup();

    // Corta ANTES de procesar el resto del documento si ya es evidente que es
    // un PDF escaneado sin texto — barato (solo 1-3 páginas) y evita extraer
    // las 1000 páginas de un documento que de todos modos se va a rechazar.
    const esUltimaPaginaDeMuestra = numero === Math.min(PAGINAS_MUESTRA_TEXTO, pdf.numPages);
    if (esUltimaPaginaDeMuestra) {
      const promedio = charsMuestra / numero;
      if (promedio < MIN_CHARS_PROMEDIO_TEXTO) {
        const err = new UnprocessableError(
          'El PDF no tiene texto extraíble (parece un documento escaneado como imagen).',
        );
        err.code = 'PDF_SIN_TEXTO';
        throw err;
      }
    }
  }

  return { lineas, numPaginas: pdf.numPages };
}

/**
 * Deriva el borde derecho (xEnd) de cada columna a partir de los tokens de
 * una línea de encabezado (`VisualLine`). `columnas` es `[{nombre, patron}]`
 * donde `patron` es un RegExp que debe matchear el texto de un token del
 * encabezado. Si más de un token matchea la misma columna (encabezados de
 * 2+ palabras tokenizados por separado), gana el ÚLTIMO match en orden
 * izquierda->derecha — el borde derecho real de la columna es el de su
 * token más a la derecha.
 *
 * @param {{tokens: Array<{str:string,x:number,xEnd:number}>}} lineaEncabezado
 * @param {Array<{nombre:string,patron:RegExp}>} columnas
 * @returns {Object<string,number>} nombre de columna -> xEnd
 */
function derivarBandasColumna(lineaEncabezado, columnas) {
  const bandas = {};
  for (const token of lineaEncabezado.tokens) {
    for (const { nombre, patron } of columnas) {
      if (patron.test(token.str)) {
        bandas[nombre] = token.xEnd;
      }
    }
  }
  return bandas;
}

/**
 * Asigna un xEnd (ej. el de un token de monto) a la banda de columna más
 * cercana. Ante un empate exacto de distancia entre 2+ bandas, gana la de
 * menor xEdge (la columna más a la izquierda) — decisión determinista y
 * documentada; en la práctica un estado de cuenta real nunca produce un
 * empate exacto (design.md D.1: el monto siempre cae dentro de SU columna).
 *
 * @param {number} xEnd
 * @param {Object<string,number>} bandas
 * @returns {string|null} nombre de la columna más cercana, o null si `bandas` está vacío
 */
function asignarColumnaPorX(xEnd, bandas) {
  const entradas = Object.entries(bandas).sort((a, b) => a[1] - b[1]);

  let mejorNombre = null;
  let mejorDistancia = Infinity;
  for (const [nombre, xEdge] of entradas) {
    const distancia = Math.abs(xEdge - xEnd);
    if (distancia < mejorDistancia) {
      mejorDistancia = distancia;
      mejorNombre = nombre;
    }
  }
  return mejorNombre;
}

module.exports = {
  extraerLineasPdf,
  derivarBandasColumna,
  asignarColumnaPorX,
};
