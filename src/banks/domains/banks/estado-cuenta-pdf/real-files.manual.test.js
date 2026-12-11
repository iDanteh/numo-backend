'use strict';

// real-files.manual.test.js — tarea 3.14 de tasks.md
// (sdd/conciliacion-bancaria-estado-cuenta-real, PR3f).
//
// Test OPT-IN: solo corre cuando la variable de entorno
// `ESTADO_CUENTA_REAL_DIR` apunta a una carpeta local con los 2 estados de
// cuenta reales del usuario (BBVA/Bancomer y Banamex). Nunca entra a CI ni a
// `npm test` por defecto. El nombre del env var ya estaba fijado por
// design.md (sección "Testing Strategy (Phase 3)", fila "Opt-in real") y
// tasks.md 3.14 — no se inventó acá. Criterio de skip condicional igual al ya
// usado por `netpay-reporte-parser.service.test.js` (`testSiExiste`): archivos
// reales que viven FUERA del repo (nunca commiteados, nunca leídos desde una
// ruta fija dentro del repo) se saltean limpio en vez de fallar cuando no
// están presentes.
//
// Qué verifica: que `parseEstadoCuentaReal` (dispatcher de index.js, PR3e)
// corre de punta a punta contra los 2 archivos reales de octubre 2026 SIN
// lanzar `ESTADO_CUENTA_INCONSISTENTE` — es decir, que el self-check
// obligatorio de totales/saldo (tarea 3.10) pasa contra datos reales, no solo
// contra los fixtures sintéticos de `index.test.js`. Si el self-check FALLA
// contra un archivo real, este test DEBE fallar: es exactamente la señal que
// el diseño pide detectar (columna cargo/abono mal asignada, movimiento
// perdido/duplicado, etc. — ver design.md D.2 punto 6), nunca algo a silenciar
// ni a forzar para que pase.
//
// Reporta (no asume) cantidades: líneas parseadas, páginas, período y
// totales declarados por cada banco — design.md Testing Strategy dice
// explícitamente "reports counts without asserting exact numbers (real files
// never enter the repo)", así que estas cifras no se fijan como aserción.

const fs = require('fs');
const path = require('path');
const { parseEstadoCuentaReal } = require('./index');

const REAL_DIR = process.env.ESTADO_CUENTA_REAL_DIR;

// banco -> nombre de archivo exacto (confirmado por el encargo de esta
// unidad). "Bancomer" es el nombre comercial histórico de BBVA México, el
// banco real que entrega este estado de cuenta sigue siendo BBVA.
const ARCHIVOS = [
  { banco: 'BBVA', archivo: '10_2026 Bancomer.pdf' },
  { banco: 'Banamex', archivo: '10_2026 Banamex 6971.pdf' },
];

// Páginas reales: BBVA ~244, Banamex ~237 (ver design.md D.1, "both real
// files, Oct-2026, inspected line by line"). Un timeout generoso evita un
// falso NEGATIVO por lentitud de máquina, no por un bug real.
const TIMEOUT_MS = 120000;

function testSiHayArchivoReal(nombre, filePath, fn) {
  if (!REAL_DIR) {
    test.skip(`[saltado: ESTADO_CUENTA_REAL_DIR no está seteado] ${nombre}`, fn);
    return;
  }
  if (!fs.existsSync(filePath)) {
    // eslint-disable-next-line no-console
    console.warn(`[real-files.manual.test.js] saltado: no existe ${filePath}`);
    test.skip(nombre, fn);
    return;
  }
  test(nombre, fn, TIMEOUT_MS);
}

describe('parseEstadoCuentaReal — archivos reales del usuario (opt-in, ESTADO_CUENTA_REAL_DIR)', () => {
  for (const { banco, archivo } of ARCHIVOS) {
    const filePath = REAL_DIR ? path.join(REAL_DIR, archivo) : null;

    testSiHayArchivoReal(
      `${banco} (${archivo}): self-check de totales/saldo pasa contra el archivo real completo`,
      filePath,
      async () => {
        const buffer = fs.readFileSync(filePath);

        const resultado = await parseEstadoCuentaReal(buffer, banco);

        expect(resultado.lineas.length).toBeGreaterThan(0);
        expect(resultado.meta.banco).toBe(banco);

        // eslint-disable-next-line no-console
        console.log(
          `[real-files.manual] ${banco}: ${resultado.lineas.length} movimientos, `
          + `${resultado.meta.paginas} páginas, periodo=${JSON.stringify(resultado.meta.periodo)}, `
          + `totalesDeclarados=${JSON.stringify(resultado.meta.totalesDeclarados)}`,
        );
      },
    );
  }
});
