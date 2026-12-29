'use strict';

// conciliacion-matching.pure.test.js — Capa 1f ("orden del día", fallback de
// "Conciliación Bancaria contra Estado de Cuenta Real").
//
// Bug real diagnosticado contra un estado de cuenta BBVA real: el PDF solo
// imprime saldo en el ÚLTIMO movimiento de cada día
// (estado-cuenta-pdf/bbva.estado-cuenta.js#_propagarSaldoDiario lo propaga
// hacia atrás), así que cualquier línea de un día con 2+ movimientos que
// además no traiga numeroAutorizacion/referenciaNumerica/BNET real nunca
// matchea por Capa 1d/1e (ambas exigen saldo EXACTO para BBVA). Reconstruir el
// saldo por aritmética inversa se probó y se descartó (ver comentario de
// cabecera de _sinIdentificadorReal en conciliacion-matching.pure.js):
// funciona para SALDO OPERACIÓN pero no para SALDO LIQUIDACIÓN, la columna
// que de hecho usa el matching. Capa 1f es la última red: agrupa por (día
// calendario, depósito/retiro, monto) y empareja por ORDEN de aparición
// (idx de línea, folio de candidato) solo cuando el conteo de ambos lados
// coincide exactamente 1 a 1; si no coincide, marca 'ambiguo' en vez de
// adivinar.

const {
  calcularMatching, _clasificarCandidato, _aplicarFallbackOrdenDia, _snapshotLinea,
  MAX_PARES_CAPA_1H,
} = require('./conciliacion-matching.pure');

const RANGO_MES = {
  $gte: new Date('2026-11-01T06:00:00.000Z'),
  $lt: new Date('2026-12-01T06:00:00.000Z'),
};

const RANGO_OCTUBRE = {
  $gte: new Date('2026-10-01T06:00:00.000Z'),
  $lt: new Date('2026-11-01T06:00:00.000Z'),
};

function fakeLinea(overrides = {}) {
  return {
    idx: 0,
    fecha: new Date('2026-11-15T12:00:00.000Z'),
    concepto: 'PAGO X',
    deposito: null,
    retiro: 100,
    saldo: 1000,
    numeroAutorizacion: null,
    referenciaNumerica: null,
    hash: null,
    ...overrides,
  };
}

function fakeCand(overrides = {}) {
  return {
    _id: 'mov-1',
    banco: 'BBVA',
    fecha: new Date('2026-11-15T12:00:00.000Z'),
    concepto: 'PAGO X',
    deposito: null,
    retiro: 100,
    saldo: 999999, // deliberadamente distinto: simula el saldo propagado roto
    numeroAutorizacion: null,
    referenciaNumerica: null,
    status: 'no_identificado',
    saldoErp: null,
    erpLinks: [],
    hash: null,
    folio: '000001',
    ...overrides,
  };
}

function matchear(lineas, candidatos, overrides = {}) {
  return calcularMatching({
    lineas, candidatos, rangoMes: RANGO_MES, banco: 'BBVA', runId: 'run-1', ...overrides,
  });
}

describe('Capa 1f — fallback "orden del día" (1 linea : 1 candidato)', () => {
  test('retiro sin identificador, único en su bucket día+tipo+monto: concilia por Capa 1f', () => {
    const linea = fakeLinea({ idx: 0 });
    const cand = fakeCand({ _id: 'mov-A', folio: '000007' });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [cand]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1f');
    expect(lineasFinal[0].movementIds).toEqual(['mov-A']);
    expect(resumen).toMatchObject({
      conciliado: 1, falta: 0, ambiguo: 0, diferencia: 0,
    });
    expect(movUpdates.get('mov-A')).toMatchObject({ estado: 'conciliado', capa: '1f', lineaIdx: [0] });
  });

  test('depósito sin identificador: la clasificación de Capa B (status+erpDiferencia) sigue aplicando bajo 1f', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 500, retiro: null,
    });
    const cand = fakeCand({
      _id: 'mov-B', deposito: 500, retiro: null, status: 'no_identificado', saldoErp: null, erpLinks: [],
    });

    const { lineasFinal, resumen } = matchear([linea], [cand]);

    expect(lineasFinal[0].resultado).toBe('diferencia'); // no identificado en ERP -> NO conciliado
    expect(lineasFinal[0].capa).toBe('1f');
    expect(resumen.diferencia).toBe(1);
    expect(resumen.falta).toBe(0);
  });
});

describe('Capa 1f — múltiples candidatos en el mismo bucket: emparejado por orden', () => {
  test('2 lineas : 2 candidatos, mismo bucket, conteo exacto: empareja por idx asc <-> folio asc', () => {
    const linea0 = fakeLinea({ idx: 0, retiro: 100 });
    const linea1 = fakeLinea({ idx: 1, retiro: 100 });
    // folios a propósito en orden inverso a como se insertan, para probar el sort.
    const candFolio9 = fakeCand({ _id: 'mov-folio-9', folio: '000009', retiro: 100 });
    const candFolio2 = fakeCand({ _id: 'mov-folio-2', folio: '000002', retiro: 100 });

    const { lineasFinal, resumen } = matchear([linea0, linea1], [candFolio9, candFolio2]);

    // idx 0 (el menor) debe emparejar con folio 000002 (el menor), no con el primero del array de entrada.
    expect(lineasFinal[0].movementIds).toEqual(['mov-folio-2']);
    expect(lineasFinal[1].movementIds).toEqual(['mov-folio-9']);
    expect(lineasFinal[0].capa).toBe('1f');
    expect(lineasFinal[1].capa).toBe('1f');
    expect(resumen.conciliado).toBe(2);
    expect(resumen.falta).toBe(0);
  });
});

describe('Capa 1f — conteo no coincide: ambigüedad real, nunca se adivina', () => {
  test('2 lineas : 1 candidato en el mismo bucket -> ambas lineas quedan ambiguas', () => {
    const linea0 = fakeLinea({ idx: 0, retiro: 100 });
    const linea1 = fakeLinea({ idx: 1, retiro: 100 });
    const cand = fakeCand({ _id: 'mov-unico', folio: '000001', retiro: 100 });

    const { lineasFinal, resumen, movUpdates } = matchear([linea0, linea1], [cand]);

    expect(lineasFinal[0].resultado).toBe('ambiguo');
    expect(lineasFinal[1].resultado).toBe('ambiguo');
    expect(lineasFinal[0].movementIds).toEqual(['mov-unico']);
    expect(lineasFinal[0].capa).toBeNull();
    expect(resumen).toMatchObject({ ambiguo: 2, falta: 0, conciliado: 0 });
    // El candidato también queda marcado ambiguo (mismo helper marcarAmbiguo que ya usa Pass 3),
    // reclamado por las 2 líneas.
    expect(movUpdates.get('mov-unico')).toMatchObject({ estado: 'ambiguo' });
    expect(movUpdates.get('mov-unico').lineaIdx.sort()).toEqual([0, 1]);
  });

  test('1 linea : 2 candidatos en el mismo bucket -> la linea queda ambigua, ambos candidatos reclamados', () => {
    const linea = fakeLinea({ idx: 0, retiro: 100 });
    const candA = fakeCand({ _id: 'mov-dup-a', folio: '000001', retiro: 100 });
    const candB = fakeCand({ _id: 'mov-dup-b', folio: '000002', retiro: 100 });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [candA, candB]);

    expect(lineasFinal[0].resultado).toBe('ambiguo');
    expect(lineasFinal[0].movementIds.sort()).toEqual(['mov-dup-a', 'mov-dup-b']);
    expect(resumen.ambiguo).toBe(1);
    expect(movUpdates.get('mov-dup-a')).toMatchObject({ estado: 'ambiguo' });
    expect(movUpdates.get('mov-dup-b')).toMatchObject({ estado: 'ambiguo' });
  });
});

describe('Capa 1f — elegibilidad: solo líneas realmente sin identificador', () => {
  test('linea con numeroAutorizacion real: NO entra al fallback, sigue en falta aunque exista candidato huérfano en su bucket', () => {
    const linea = fakeLinea({ idx: 0, retiro: 100, numeroAutorizacion: '123456' });
    const candHuerfano = fakeCand({ _id: 'mov-huerfano', folio: '000001', retiro: 100 });

    const { lineasFinal, resumen } = matchear([linea], [candHuerfano]);

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
    expect(resumen.conciliado).toBe(0);
  });

  test('linea con referenciaNumerica real: NO entra al fallback', () => {
    const linea = fakeLinea({ idx: 0, retiro: 100, referenciaNumerica: '999' });
    const candHuerfano = fakeCand({ _id: 'mov-huerfano', folio: '000001', retiro: 100 });

    const { lineasFinal, resumen } = matchear([linea], [candHuerfano]);

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
  });

  test('DEPOSITO EN EFECTIVO BBVA con referenciaNumerica (Ref. del banco, slip de caja que Numo nunca registra): SI entra al fallback', () => {
    // Diagnóstico real (Conciliacion-BBVA-2026-10-NoMatcheados.xlsx, octubre 2026):
    // 386/386 depósitos en efectivo sin matchear tenían su gemelo exacto fecha+monto
    // del lado Numo. El único motivo por el que no matcheaban era esta Ref. bancaria
    // (asignada por BBVA al procesar el depósito físico, jamás capturada por Numo al
    // registrar el depósito con fecha+monto nomás) marcándolos como "con identificador".
    const linea = fakeLinea({
      idx: 0, deposito: 500, retiro: null, concepto: 'DEPOSITO EN EFECTIVO | Ref. 297677', referenciaNumerica: '297677',
    });
    const cand = fakeCand({
      _id: 'mov-dep-efectivo', folio: '000001', deposito: 500, retiro: null, referenciaNumerica: null,
    });

    const { lineasFinal, resumen } = matchear([linea], [cand]);

    expect(lineasFinal[0].capa).toBe('1f');
    expect(lineasFinal[0].movementIds).toEqual(['mov-dep-efectivo']);
    expect(resumen.falta).toBe(0);
  });

  test('DEPOSITO EFECTIVO Banamex con numeroAutorizacion real (AUT de caja que Numo nunca puede conocer): SI entra al fallback (Caso real 2026-12-16)', () => {
    // Diagnóstico real contra el estado de cuenta Banamex de octubre 2026
    // (PDF "10_2026 Banamex 6971.pdf" + Conciliacion-Banamex-2026-10-NoMatcheados.xlsx):
    // el depósito "DEPOSITO EFECTIVO SUC. OCOTLAN | ... | CAJA 0005 AUT
    // 04940474" ($10,792.00, SUC 0753, 01/10/2026) es la MISMA transacción
    // que el BankMovement real de Numo (concepto "Depósito de efectivo |
    // Sucursal: 753", mismo monto, misma fecha, mismo código de sucursal),
    // pero Numo guardaba numeroAutorizacion="189543", sin ninguna relación
    // con el AUT real del banco ("4940474") -- a diferencia de BBVA (donde
    // este slip cae en referenciaNumerica y numeroAutorizacion queda null),
    // Banamex SI puebla numeroAutorizacion con un valor que pasa
    // tieneAuthReal() sin problema, así que _sinIdentificadorReal() debe
    // reconocer el patrón ANTES de ese chequeo genérico. 134/169 líneas
    // "Solo banco" de ese extracto (79%) tenían su gemelo exacto
    // fecha+tipo+monto del lado Numo, bloqueadas por esta misma causa.
    const linea = fakeLinea({
      idx: 0, deposito: 10792, retiro: null,
      concepto: 'DEPOSITO EFECTIVO SUC. OCOTLAN | MORELOS,OAX | CAJA 0005 AUT 04940474',
      numeroAutorizacion: '4940474',
    });
    const cand = fakeCand({
      _id: 'mov-deposito-banamex', folio: '050249', banco: 'Banamex', deposito: 10792, retiro: null,
      concepto: 'Depósito de efectivo | Sucursal: 753 | Referencia Numérica: 0',
      numeroAutorizacion: '189543',
    });

    const { lineasFinal, resumen } = matchear([linea], [cand], { banco: 'Banamex' });

    expect(lineasFinal[0].capa).toBe('1f');
    expect(lineasFinal[0].movementIds).toEqual(['mov-deposito-banamex']);
    expect(resumen.falta).toBe(0);
  });

  test('DEPOSITO Banamex con numeroAutorizacion real pero SIN candidato huérfano: sigue en falta (no inventa un match)', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 10792, retiro: null,
      concepto: 'DEPOSITO EFECTIVO SUC. OCOTLAN | MORELOS,OAX | CAJA 0005 AUT 04940474',
      numeroAutorizacion: '4940474',
    });

    const { lineasFinal, resumen } = matchear([linea], [], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
  });

  test('PAGO RECIBIDO Banamex (transferencia, no depósito) con numeroAutorizacion real: NO entra al fallback', () => {
    // Control negativo: la excepción es específica de conceptos que EMPIEZAN
    // con "DEPOSITO" -- una transferencia Banamex con un AUT real sigue
    // siendo un identificador comparable y debe seguir exigiendo matching
    // normal, no el fallback por orden del día.
    const linea = fakeLinea({
      idx: 0, retiro: 100,
      concepto: 'PAGO RECIBIDO DE BANCOPPEL POR ORDEN DE URIEL MENDOZA REF.0110260',
      numeroAutorizacion: '123456',
    });
    const candHuerfano = fakeCand({ _id: 'mov-huerfano', banco: 'Banamex', folio: '000001', retiro: 100 });

    const { lineasFinal, resumen } = matchear([linea], [candHuerfano], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
  });

  test.each([
    ['TERMINALES PUNTO DE VENTA', 'APLI TASA DE DES CREDITO | TERMINALES PUNTO DE VENTA Ref. 175092773', '175092773'],
    ['SICOCO', 'COM SERV BBVA NET CAS | SICOCO SEP 2026 Ref. 500224', '500224'],
    ['TARJETAS BANCARIAS', 'PENA BAJA FACTURACION | TARJETAS BANCARIAS (TPV) MES ANTERIOR Ref. 5092781', '5092781'],
    ['FUNDACION BBVA MEXIC', 'FUNDACION BBVA MEXIC08323 | Ref. 921214', '921214'],
  ])('%s BBVA con referenciaNumerica (folio de contrato/terminal fijo que Numo nunca comparte): SI entra al fallback', (_nombre, concepto, referenciaNumerica) => {
    // Mismo diagnóstico que DEPOSITO EN EFECTIVO, generalizado: bank-ids.js YA
    // reconoce estos conceptos como "el token tras '/' es un folio fijo, no una
    // transacción" para numeroAutorizacion (ver CONCEPTO_FOLIO_FIJO_RE), pero
    // referenciaNumerica se parsea aparte (RE_REF en bbva.estado-cuenta.js) y
    // nunca pasaba por esa guarda — confirmado contra un estado de cuenta BBVA
    // real (octubre 2026): 56/57 movimientos "deberían matchear pero no matchean"
    // eran TERMINALES PUNTO DE VENTA bloqueados por esta misma causa.
    const linea = fakeLinea({
      idx: 0, deposito: null, retiro: 50, concepto, referenciaNumerica,
    });
    const cand = fakeCand({
      _id: 'mov-folio-fijo', folio: '000001', deposito: null, retiro: 50, referenciaNumerica: null,
    });

    const { lineasFinal, resumen } = matchear([linea], [cand]);

    expect(lineasFinal[0].capa).toBe('1f');
    expect(lineasFinal[0].movementIds).toEqual(['mov-folio-fijo']);
    expect(resumen.falta).toBe(0);
  });

  test('referenciaNumerica de 1-2 dígitos BBVA ("29", mismo patrón pseudo que numeroAutorizacion): SI entra al fallback', () => {
    // Bug real diagnosticado contra un estado de cuenta BBVA real (octubre 2026, archivo
    // Conciliacion-BBVA-2026-10-NoMatcheados.xlsx): "TRANSFER BBVA 00742112 L | MAB0101138L5
    // FACTURA 900130 Ref. 29 0142953528" — RE_REF (bbva.estado-cuenta.js) captura solo el
    // primer token tras "Ref." ("29"), un fragmento de 1-2 dígitos que precede al verdadero
    // número de rastreo (10 dígitos), exactamente el mismo patrón ya reconocido como pseudo
    // para numeroAutorizacion (ver isBBVAPseudoAuth, caso "TRANSFER BBVA .../29 014...").
    // El check `if (linea.referenciaNumerica) return false` era ciego a esto: cualquier valor
    // truthy, aunque fuera "29", se consideraba "identificador real" y excluía la línea del
    // fallback — 19/19 movimientos de este patrón quedaban en "Solo banco"/"Solo Numo" aunque
    // su gemelo exacto por fecha+monto existiera del otro lado.
    const linea = fakeLinea({
      idx: 0, deposito: 1425.68, retiro: null,
      concepto: 'TRANSFER BBVA 00742112 L | MAB0101138L5 FACTURA 900130 Ref. 29 0142953528',
      referenciaNumerica: '29',
    });
    const cand = fakeCand({
      _id: 'mov-transfer-bbva', folio: '000001', deposito: 1425.68, retiro: null,
      numeroAutorizacion: '29', referenciaNumerica: null,
    });

    const { lineasFinal, resumen } = matchear([linea], [cand]);

    expect(lineasFinal[0].capa).toBe('1f');
    expect(lineasFinal[0].movementIds).toEqual(['mov-transfer-bbva']);
    expect(resumen.falta).toBe(0);
  });

  test('linea BBVA con BNET real en el concepto: NO entra al fallback aunque no haya numeroAutorizacion/referenciaNumerica parseados', () => {
    const linea = fakeLinea({
      idx: 0, retiro: 100, concepto: 'TRASPASO A TERCEROS / BNET 0012345678 PAGO',
    });
    const candHuerfano = fakeCand({ _id: 'mov-huerfano', folio: '000001', retiro: 100 });

    const { lineasFinal, resumen } = matchear([linea], [candHuerfano]);

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
  });

  test('pseudo-auth BBVA (BNET como numeroAutorizacion): SIGUE siendo elegible para el fallback', () => {
    const linea = fakeLinea({ idx: 0, retiro: 100, numeroAutorizacion: 'BNET' });
    const cand = fakeCand({ _id: 'mov-A', folio: '000001', retiro: 100 });

    const { lineasFinal } = matchear([linea], [cand]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1f');
  });
});

describe('Capa 1f — Azteca: bank-wide "sin identificador comparable" (bug real confirmado 2026-12, Conciliacion-Azteca-2026-9-NoMatcheados.xlsx)', () => {
  // Diagnóstico real: la corrida completa de septiembre 2026 dio 0 conciliados
  // (268 líneas reales, 404 candidatos, resumen antes del fix: falta=sobra=~50
  // en la muestra exportada). Causa raíz confirmada contra Mongo real + código:
  // el import regular (Excel, bank.parser.js#parseAzteca/AZTECA_ALIASES) solo
  // captura la columna "MOVIMIENTO" (ID interno secuencial, ej. "13330") como
  // numeroAutorizacion y NUNCA puebla referenciaNumerica (siempre null) —
  // mientras que la línea del estado de cuenta real (azteca.estado-cuenta.js)
  // SÍ trae el RASTREO/REFERENCIA real de la transferencia. A diferencia de
  // BBVA/Banamex (donde la excepción es por TIPO de concepto, depósito en
  // efectivo), acá es estructural a TODO movimiento de Azteca — por eso la
  // excepción en _sinIdentificadorReal es bank-wide, no por regex de concepto.
  // Tras el fix, la corrida real completa de septiembre dio 0 falta/0 sobra/0
  // ambiguo (209 conciliado + 20 registrado + 39 diferencia, 244 pares vía
  // Capa 1f) — verificado corriendo calcularMatching contra el PDF real +
  // Mongo real, no solo contra estos fixtures.
  test('depósito SPEI Azteca con RASTREO+REFERENCIA reales (folio 044401, 02/09/2026): SI entra al fallback pese al numeroAutorizacion real', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 1500, retiro: null,
      concepto: 'TRANSFERENCIA SPEI A SU FAVOR | EMISOR: BANCOPPEL | NOMBRE ORIGEN: GLORIA MARTINEZ RAMIREZ | REFERENCIA: 209260',
      numeroAutorizacion: '50117441TRANSBPI1209580',
      referenciaNumerica: '209260',
    });
    const cand = fakeCand({
      _id: 'mov-azteca-044401', banco: 'Azteca', folio: '044401', deposito: 1500, retiro: null,
      concepto: 'Transf. a Car Comercializadora',
      numeroAutorizacion: '13330', referenciaNumerica: null,
    });

    const { lineasFinal, resumen } = matchear([linea], [cand], { banco: 'Azteca' });

    expect(lineasFinal[0].capa).toBe('1f');
    expect(lineasFinal[0].movementIds).toEqual(['mov-azteca-044401']);
    expect(resumen.falta).toBe(0);
  });

  test('retiro (traspaso entre cuentas propias) Azteca con RASTREO real (folio 044509, 02/09/2026): SI entra al fallback', () => {
    // Control de tipo: la excepción de Azteca aplica a RETIROS también (no solo
    // depósitos, a diferencia de Capa 1h/1i que son solo-depósito) porque la
    // causa es la ausencia estructural de identificador comparable, no un
    // patrón de depósito en efectivo puntual.
    const linea = fakeLinea({
      idx: 0, deposito: null, retiro: 190000,
      concepto: 'ENVIO SPEI | RECEPTOR: BBVA MEXICO | NOMBRE BENEFICIARIO: CAR COMERCIALIZADORA SA DE CV | CONCEPTO: TRASPASO ENTRE CUENTAS PROPIAS',
      numeroAutorizacion: '2609020909394483652H',
      referenciaNumerica: null,
    });
    const cand = fakeCand({
      _id: 'mov-azteca-044509', banco: 'Azteca', folio: '044509', deposito: null, retiro: 190000,
      concepto: 'TRASPASO ENTRE CUENTAS PROPIAS',
      numeroAutorizacion: '13332', referenciaNumerica: null,
    });

    const { lineasFinal, resumen } = matchear([linea], [cand], { banco: 'Azteca' });

    expect(lineasFinal[0].capa).toBe('1f');
    expect(lineasFinal[0].movementIds).toEqual(['mov-azteca-044509']);
    expect(resumen.falta).toBe(0);
  });

  test('control negativo: la excepción de Azteca NO se filtra a otros bancos (BBVA con el mismo numeroAutorizacion real sigue bloqueado)', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 1500, retiro: null, numeroAutorizacion: '50117441TRANSBPI1209580', referenciaNumerica: '209260',
    });
    const cand = fakeCand({
      _id: 'mov-bbva-control', banco: 'BBVA', folio: '044401', deposito: 1500, retiro: null, numeroAutorizacion: '13330',
    });

    const { lineasFinal, resumen } = matchear([linea], [cand], { banco: 'BBVA' });

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
  });
});

describe('Santander — fix prioridad FOLIO + excepción ENLACE (bug real confirmado 2026-12, Conciliacion-Santander-2026-9-NoMatcheados.xlsx)', () => {
  // Diagnóstico real: 90/91 líneas "Solo banco"/"Solo Numo" de septiembre 2026
  // cruzaban por fecha+monto+saldo pero no por identificador. 65/90 eran SPEI/
  // PAGO (derivarIdsSantander priorizaba la CLAVE DE RASTREO, que el import
  // legado nunca guarda — el FOLIO sí coincide exacto). Las 25/90 restantes
  // eran "ABONO TRANSFERENCIA ENLACE": el import legado guardó un
  // numeroAutorizacion de 9-10 dígitos que NO es el FOLIO (lo contiene como
  // substring en 25/25 casos reales, con prefijo/sufijo variables — no
  // reconstruible desde el PDF). Tras ambos fixes, la corrida real completa de
  // septiembre dio falta=0/ambiguo=0/sobra=4 (los 4 "sobra" son movimientos del
  // 1/oct que entran a la ventana ampliada ±7 días pero pertenecen a la corrida
  // de octubre, no un bug) — verificado contra el PDF real + Mongo real.
  test('SPEI con CLAVE DE RASTREO: matchea EXACTO por FOLIO (Capa 1b), no necesita el fallback', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 6027.82, retiro: null,
      concepto: 'FOLIO:6976118 | ABONO TRANSFERENCIA SPEI HORA 12:24:27 | RECIBIDO DE BANORTE | '
        + 'CLAVE DE RASTREO 38432P04202609025726504084 | REF 0260902',
      numeroAutorizacion: '6976118',
      referenciaNumerica: '260902',
    });
    const cand = fakeCand({
      _id: 'mov-santander-044514', banco: 'Santander', folio: '044514', deposito: 6027.82, retiro: null,
      concepto: 'ABONO TRANSFERENCIA SPEI | pago',
      numeroAutorizacion: '6976118', referenciaNumerica: null,
    });

    const { lineasFinal, resumen } = matchear([linea], [cand], { banco: 'Santander' });

    expect(lineasFinal[0].capa).toBe('1b');
    expect(lineasFinal[0].movementIds).toEqual(['mov-santander-044514']);
    expect(resumen.falta).toBe(0);
  });

  test('ABONO TRANSFERENCIA ENLACE: numeroAutorizacion de Numo no reconstruible desde el PDF, pero SI entra al fallback (Capa 1f)', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 4127.62, retiro: null,
      concepto: 'FOLIO:5958470 | ABONO TRANSFERENCIA ENLACE 67542',
      numeroAutorizacion: '5958470',
      referenciaNumerica: null,
    });
    const cand = fakeCand({
      _id: 'mov-santander-044513', banco: 'Santander', folio: '044513', deposito: 4127.62, retiro: null,
      concepto: 'ABONO TRANSFERENCIA ENLACE | 67542',
      numeroAutorizacion: '2959584709', referenciaNumerica: null,
    });

    const { lineasFinal, resumen } = matchear([linea], [cand], { banco: 'Santander' });

    expect(lineasFinal[0].capa).toBe('1f');
    expect(lineasFinal[0].movementIds).toEqual(['mov-santander-044513']);
    expect(resumen.falta).toBe(0);
  });

  test('control negativo: la excepción ENLACE no se filtra a otros bancos', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 4127.62, retiro: null,
      concepto: 'ABONO TRANSFERENCIA ENLACE 67542',
      numeroAutorizacion: '5958470',
      referenciaNumerica: null,
    });
    const cand = fakeCand({
      _id: 'mov-bbva-control-enlace', banco: 'BBVA', folio: '044513', deposito: 4127.62, retiro: null,
      numeroAutorizacion: '2959584709',
    });

    const { lineasFinal, resumen } = matchear([linea], [cand], { banco: 'BBVA' });

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
  });
});

describe('Capa 1f — separación de bucket por día / tipo / monto, y folio no numérico', () => {
  test('mismo monto, día distinto: Capa 1f NO los agrupa (día calendario exacto), pero Capa 1h los rescata (1 día, dentro de CROSS_DATE_WINDOW_DIAS, sin referencia real de ningún lado)', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 100, retiro: null, fecha: new Date('2026-11-15T12:00:00.000Z'),
    });
    const candOtroDia = fakeCand({
      _id: 'mov-otro-dia', folio: '000001', deposito: 100, retiro: null, fecha: new Date('2026-11-16T12:00:00.000Z'),
      status: 'identificado', saldoErp: 100, erpLinks: [{ folioFiscal: 'FAC-1H-001' }],
    });

    const { lineasFinal, resumen } = matchear([linea], [candOtroDia]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1h'); // NO '1f': 1 día de diferencia, Capa 1h es quien lo resuelve
    expect(resumen.falta).toBe(0);
  });

  test('RETIRO con mismo tipo+monto+fecha cercana que un candidato: NUNCA resuelve por Capa 1h (solo depósitos, fix CRITICAL)', () => {
    // Mismo escenario que el test anterior (1 día de diferencia, dentro de
    // CROSS_DATE_WINDOW_DIAS, sin referencia real de ningún lado) pero con
    // retiro en vez de depósito: Capa 1h debe ignorarlo por completo -- un
    // retiro resuelto por esta capa débil (solo tipo+monto+fecha cercana)
    // quedaría 'conciliado' sin chequeo de ERP (_clasificarCandidato exime a
    // los retiros), sin ninguna red de seguridad posterior.
    const linea = fakeLinea({ idx: 0, retiro: 100, deposito: null, fecha: new Date('2026-11-15T12:00:00.000Z') });
    const candOtroDia = fakeCand({
      _id: 'mov-retiro-otro-dia', folio: '000001', retiro: 100, deposito: null, fecha: new Date('2026-11-16T12:00:00.000Z'),
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [candOtroDia]);

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(lineasFinal[0].capa).toBeNull();
    expect(resumen.falta).toBe(1);
    expect(movUpdates.get('mov-retiro-otro-dia')).toMatchObject({ estado: 'sobra' });
  });

  test('mismo día y monto, pero tipo distinto (depósito vs retiro): NO se agrupan', () => {
    const linea = fakeLinea({
      idx: 0, retiro: 100, deposito: null,
    });
    const candDeposito = fakeCand({
      _id: 'mov-deposito', folio: '000001', retiro: null, deposito: 100,
    });

    const { lineasFinal, resumen } = matchear([linea], [candDeposito]);

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
  });

  test('candidato sin folio numérico: excluido de Capa 1f por completo, pero Capa 1h lo resuelve (no exige folio, solo tipo+monto+fecha cercana)', () => {
    const linea = fakeLinea({ idx: 0, deposito: 100, retiro: null });
    const candSinFolio = fakeCand({
      _id: 'mov-sin-folio', folio: null, deposito: 100, retiro: null,
      status: 'identificado', saldoErp: 100, erpLinks: [{ folioFiscal: 'FAC-1H-002' }],
    });

    const { lineasFinal, resumen } = matchear([linea], [candSinFolio]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1h');
    expect(resumen.falta).toBe(0);
    expect(resumen.ambiguo).toBe(0);
  });
});

describe('Capa 1f — no interfiere con el cascade normal (regresión)', () => {
  test('hash exacto (Capa 1a) sigue matcheando igual, sin pasar por el fallback', () => {
    const linea = fakeLinea({ idx: 0, retiro: 100, hash: 'HASH-X' });
    const cand = fakeCand({
      _id: 'mov-hash', folio: '000001', retiro: 100, hash: 'HASH-X',
    });

    const { lineasFinal, resumen } = matchear([linea], [cand]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1a'); // NO '1f': ya resuelto por Pass 1/3 normal
    expect(resumen.falta).toBe(0);
  });

  test('candidato ya reclamado por match normal no es robado por el fallback de otra línea del mismo bucket', () => {
    // linea0 matchea por numeroAutorizacion real (Capa 1b) contra cand0.
    const linea0 = fakeLinea({ idx: 0, retiro: 100, numeroAutorizacion: '555555' });
    const cand0 = fakeCand({
      _id: 'mov-reclamado', folio: '000001', retiro: 100, numeroAutorizacion: '555555',
    });
    // linea1: mismo día/tipo/monto, SIN identificador -> candidata al fallback, pero no hay
    // ningún candidato libre en su bucket (cand0 ya fue reclamado por linea0).
    const linea1 = fakeLinea({ idx: 1, retiro: 100 });

    const { lineasFinal, resumen } = matchear([linea0, linea1], [cand0]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1b');
    expect(lineasFinal[1].resultado).toBe('falta'); // sigue sin candidato: no hay sobrante que robarle a linea0
    expect(resumen).toMatchObject({ conciliado: 1, falta: 1, ambiguo: 0 });
  });

  test('línea fuera del mes exacto: nunca entra al fallback (ya descartada en dentroDeMes)', () => {
    const lineaFueraDeMes = fakeLinea({ idx: 0, retiro: 100, fecha: new Date('2026-10-15T12:00:00.000Z') });
    const cand = fakeCand({ _id: 'mov-A', folio: '000001', retiro: 100 });

    const { lineasFinal, resumen } = matchear([lineaFueraDeMes], [cand]);

    expect(lineasFinal[0].resultado).toBe('fuera_mes');
    expect(resumen.fueraDeMes).toBe(1);
    expect(resumen.falta).toBe(0);
    // el candidato libre no reclamado por nadie termina como 'sobra', no 'conciliado'.
    expect(resumen.sobra).toBe(1);
  });
});

// Capa 1g — fallback "referencia numérica recurrente" (pagos recurrentes de un
// mismo pagador reutilizan la MISMA referenciaNumerica en días distintos; Capa
// 1c los deja a todos 'ambiguo' porque matchea por referencia+monto sin
// ventana de fecha, y Capa 1f no los rescata porque agrupa por DÍA calendario).
// Datos SINTÉTICOS: empresa y folios ficticios, no el caso real diagnosticado.
// Bug real confirmado 2026-12 (Conciliación-No-Matcheados, auditoría Banamex): el bloque
// "sobra" marcaba 'sobra' INCONDICIONALMENTE a todo candidato sin reclamar dentro del mes
// exacto, sin mirar si YA estaba resuelto por la corrida de OTRO mes (vecino, vía Capa 1h).
// Caso real: 22 folios Banamex con fecha 31/10 (SPEI de fin de semana que Banamex liquida y
// reimprime en el PDF como "03 NOV") quedaron bien 'conciliado' por la corrida de noviembre —
// y la corrida de octubre, ejecutada después, les pisó el estado a 'sobra' porque sus propias
// líneas (el PDF de octubre) nunca los mencionan. Fix: el bloque "sobra" ahora respeta
// cualquier `cand.conciliacionReal.estado` ya resuelto (conciliado/registrado/diferencia/
// ambiguo) dejado por OTRA corrida, y no lo agrega a `movUpdates` (así que
// conciliacion-real.service.js no lo persiste ni lo toca).
describe('Bloque "sobra" — no sobreescribe un estado ya resuelto por la corrida de OTRO mes (bug real Banamex 31-oct/03-nov)', () => {
  test('candidato ya "conciliado" por la corrida del mes vecino: la corrida actual no lo reclama y lo deja intacto, no lo pisa a "sobra"', () => {
    const candResueltoPorNoviembre = fakeCand({
      _id: 'mov-31-oct',
      folio: '056211',
      fecha: new Date('2026-10-31T20:00:00.000Z'), // dentro del rango exacto de octubre
      conciliacionReal: {
        estado: 'conciliado', conciliado: true, conciliadoEn: new Date(), runId: 'run-noviembre', capa: '1f', diferencia: 0, lineaIdx: [3],
      },
    });

    // El PDF de octubre no trae ninguna línea para este movimiento (su contraparte real
    // está en el PDF de noviembre) — lineas vacío reproduce eso fielmente. rangoMes debe
    // ser el de OCTUBRE (la corrida que corre después y no debe pisarlo).
    const { resumen, sobraIds, movUpdates } = matchear([], [candResueltoPorNoviembre], {
      rangoMes: RANGO_OCTUBRE, banco: 'Banamex', runId: 'run-octubre',
    });

    expect(resumen.sobra).toBe(0);
    expect(sobraIds).not.toContain('mov-31-oct');
    expect(movUpdates.has('mov-31-oct')).toBe(false); // sin entrada: el servicio no lo toca al persistir
  });

  test('mismo caso con estado previo "registrado" o "diferencia": también se preserva (no solo "conciliado")', () => {
    for (const estadoPrevio of ['registrado', 'diferencia', 'ambiguo']) {
      const cand = fakeCand({
        _id: `mov-${estadoPrevio}`,
        folio: '056212',
        fecha: new Date('2026-10-31T20:00:00.000Z'),
        conciliacionReal: { estado: estadoPrevio, conciliado: false, conciliadoEn: null, runId: 'run-noviembre', capa: null, diferencia: null, lineaIdx: [] },
      });

      const { resumen, movUpdates } = matchear([], [cand], {
        rangoMes: RANGO_OCTUBRE, banco: 'Banamex', runId: 'run-octubre',
      });

      expect(resumen.sobra).toBe(0);
      expect(movUpdates.has(`mov-${estadoPrevio}`)).toBe(false);
    }
  });

  test('regresión: candidato genuinamente huérfano (sin estado previo, o ya "sobra"/"falta") sigue marcándose "sobra" normalmente', () => {
    const huerfanoSinHistorial = fakeCand({ _id: 'mov-huerfano-1', folio: '000099' });
    const huerfanoYaSobra = fakeCand({
      _id: 'mov-huerfano-2',
      folio: '000098',
      conciliacionReal: {
        estado: 'sobra', conciliado: false, conciliadoEn: null, runId: 'run-anterior', capa: null, diferencia: null, lineaIdx: [],
      },
    });

    const { resumen, sobraIds, movUpdates } = matchear([], [huerfanoSinHistorial, huerfanoYaSobra]);

    expect(resumen.sobra).toBe(2);
    expect(sobraIds).toEqual(expect.arrayContaining(['mov-huerfano-1', 'mov-huerfano-2']));
    expect(movUpdates.get('mov-huerfano-1').estado).toBe('sobra');
    expect(movUpdates.get('mov-huerfano-2').estado).toBe('sobra');
  });
});

describe('Capa 1g — fallback "referencia numérica recurrente"', () => {
  test('2 líneas : 2 candidatos, misma referencia+tipo+monto, fechas distintas: empareja posicional por fecha ascendente', () => {
    const linea0 = fakeLinea({
      idx: 0, deposito: 5045.73, retiro: null, fecha: new Date('2026-11-06T12:00:00.000Z'), referenciaNumerica: '7001234',
    });
    const linea1 = fakeLinea({
      idx: 1, deposito: 5045.73, retiro: null, fecha: new Date('2026-11-21T12:00:00.000Z'), referenciaNumerica: '7001234',
    });
    const candVieja = fakeCand({
      _id: 'mov-prov-ejemplo-vieja', folio: '000050', deposito: 5045.73, retiro: null,
      fecha: new Date('2026-11-06T12:00:00.000Z'), referenciaNumerica: '7001234',
      status: 'identificado', saldoErp: 5045.73, erpLinks: [{ folioFiscal: 'FAC-PE-001' }],
    });
    const candNueva = fakeCand({
      _id: 'mov-prov-ejemplo-nueva', folio: '000051', deposito: 5045.73, retiro: null,
      fecha: new Date('2026-11-21T12:00:00.000Z'), referenciaNumerica: '7001234',
      status: 'identificado', saldoErp: 5045.73, erpLinks: [{ folioFiscal: 'FAC-PE-002' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea0, linea1], [candVieja, candNueva]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1g');
    expect(lineasFinal[0].movementIds).toEqual(['mov-prov-ejemplo-vieja']);
    expect(lineasFinal[1].resultado).toBe('conciliado');
    expect(lineasFinal[1].capa).toBe('1g');
    expect(lineasFinal[1].movementIds).toEqual(['mov-prov-ejemplo-nueva']);
    expect(resumen).toMatchObject({ conciliado: 2, ambiguo: 0, falta: 0 });
    expect(movUpdates.get('mov-prov-ejemplo-vieja')).toMatchObject({ estado: 'conciliado', capa: '1g' });
    expect(movUpdates.get('mov-prov-ejemplo-nueva')).toMatchObject({ estado: 'conciliado', capa: '1g' });
  });

  test('Tarea 1 (fix): conteo igual (2 líneas : 2 candidatos) con UN par fuera de tolerancia: ese par queda ambiguo, el otro par (dentro de tolerancia) sí se resuelve', () => {
    // Antes del fix, la rama "conteo igual" emparejaba posicionalmente por
    // fecha SIN chequear la distancia -- este caso habría resuelto (lineaB,
    // candB) aunque estén a 50 días, solo porque el conteo cuadraba 1 a 1.
    const lineaA = fakeLinea({
      idx: 0, deposito: 2500, retiro: null, fecha: new Date('2026-11-01T12:00:00.000Z'), referenciaNumerica: '8001234',
    });
    const lineaB = fakeLinea({
      idx: 1, deposito: 2500, retiro: null, fecha: new Date('2026-11-05T12:00:00.000Z'), referenciaNumerica: '8001234',
    });
    // Cercano a lineaA (1 día): dentro de tolerancia.
    const candA = fakeCand({
      _id: 'mov-A', folio: '000050', deposito: 2500, retiro: null,
      fecha: new Date('2026-11-02T12:00:00.000Z'), referenciaNumerica: '8001234',
      status: 'identificado', saldoErp: 2500, erpLinks: [{ folioFiscal: 'FAC-X' }],
    });
    // Lejano de lineaB (50 días): fuera de tolerancia, aunque el conteo global sea 2:2.
    const candB = fakeCand({
      _id: 'mov-B', folio: '000051', deposito: 2500, retiro: null,
      fecha: new Date('2026-12-25T12:00:00.000Z'), referenciaNumerica: '8001234',
    });

    const { lineasFinal, resumen, movUpdates } = matchear([lineaA, lineaB], [candA, candB]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1g');
    expect(lineasFinal[0].movementIds).toEqual(['mov-A']);
    // El par (lineaB, candB) excede la tolerancia: lineaB sigue ambigua, tal cual la dejó Pass 3.
    expect(lineasFinal[1].resultado).toBe('ambiguo');
    expect(lineasFinal[1].capa).toBeNull();
    expect(lineasFinal[1].movementIds.sort()).toEqual(['mov-A', 'mov-B']);
    expect(resumen).toMatchObject({ conciliado: 1, ambiguo: 1, falta: 0 });
    expect(movUpdates.get('mov-A')).toMatchObject({ estado: 'conciliado', capa: '1g' });
    expect(movUpdates.get('mov-B')).toMatchObject({ estado: 'ambiguo' });
  });

  test('1 línea : 2 candidatos (uno a 8 días, dentro de tolerancia; otro a 39 días, fuera): resuelve SOLO el más cercano, el lejano queda disponible', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 5802.93, retiro: null, fecha: new Date('2026-11-06T12:00:00.000Z'), referenciaNumerica: '7002000',
    });
    const candCercano = fakeCand({
      _id: 'mov-prov-ejemplo-cercano', folio: '000060', deposito: 5802.93, retiro: null,
      fecha: new Date('2026-11-14T12:00:00.000Z'), referenciaNumerica: '7002000',
      status: 'identificado', saldoErp: 5802.93, erpLinks: [{ folioFiscal: 'FAC-PE-003' }],
    });
    const candLejano = fakeCand({
      _id: 'mov-prov-ejemplo-lejano', folio: '000061', deposito: 5802.93, retiro: null,
      fecha: new Date('2026-09-28T12:00:00.000Z'), referenciaNumerica: '7002000',
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [candCercano, candLejano]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1g');
    expect(lineasFinal[0].movementIds).toEqual(['mov-prov-ejemplo-cercano']);
    expect(resumen).toMatchObject({ conciliado: 1, ambiguo: 0, falta: 0 });
    // El candidato lejano (fuera de tolerancia) queda intacto/disponible: sigue 'ambiguo', no se descarta ni se fuerza.
    expect(movUpdates.get('mov-prov-ejemplo-lejano')).toMatchObject({ estado: 'ambiguo' });
  });

  test('1 línea : 2 candidatos EQUIDISTANTES (empate exacto, 5 días cada uno): no resuelve, queda ambiguo', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 999.50, retiro: null, fecha: new Date('2026-11-15T12:00:00.000Z'), referenciaNumerica: '7003000',
    });
    const candAntes = fakeCand({
      _id: 'mov-prov-ejemplo-antes', folio: '000070', deposito: 999.50, retiro: null,
      fecha: new Date('2026-11-10T12:00:00.000Z'), referenciaNumerica: '7003000',
    });
    const candDespues = fakeCand({
      _id: 'mov-prov-ejemplo-despues', folio: '000071', deposito: 999.50, retiro: null,
      fecha: new Date('2026-11-20T12:00:00.000Z'), referenciaNumerica: '7003000',
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [candAntes, candDespues]);

    expect(lineasFinal[0].resultado).toBe('ambiguo');
    expect(lineasFinal[0].capa).toBeNull();
    expect(lineasFinal[0].movementIds.sort()).toEqual(['mov-prov-ejemplo-antes', 'mov-prov-ejemplo-despues']);
    expect(resumen.ambiguo).toBe(1);
    expect(resumen.conciliado).toBe(0);
    expect(movUpdates.get('mov-prov-ejemplo-antes')).toMatchObject({ estado: 'ambiguo' });
    expect(movUpdates.get('mov-prov-ejemplo-despues')).toMatchObject({ estado: 'ambiguo' });
  });

  test('BLOCKER: candidato que llega a movementIds por OTRA capa (mismo monto, sin referencia propia) no se usa en 1g', () => {
    const linea0 = fakeLinea({
      idx: 0, deposito: 1200, retiro: null, fecha: new Date('2026-11-05T12:00:00.000Z'), referenciaNumerica: '9001234', saldo: 1000,
    });
    const linea1 = fakeLinea({
      idx: 1, deposito: 1200, retiro: null, fecha: new Date('2026-11-20T12:00:00.000Z'), referenciaNumerica: '9001234', saldo: 5000,
    });
    const candRefA = fakeCand({
      _id: 'mov-prov-ejemplo-refA', folio: '000080', deposito: 1200, retiro: null,
      fecha: new Date('2026-11-05T12:00:00.000Z'), referenciaNumerica: '9001234',
      status: 'identificado', saldoErp: 1200, erpLinks: [{ folioFiscal: 'FAC-PE-010' }],
    });
    const candRefB = fakeCand({
      _id: 'mov-prov-ejemplo-refB', folio: '000081', deposito: 1200, retiro: null,
      fecha: new Date('2026-11-20T12:00:00.000Z'), referenciaNumerica: '9001234',
      status: 'identificado', saldoErp: 1200, erpLinks: [{ folioFiscal: 'FAC-PE-011' }],
    });
    // Mismo monto y mismo saldo que linea0 (matchea por Capa 1d, saldo exacto BBVA,
    // mismo día) pero SIN referenciaNumerica propia -- llega a movementIds de
    // linea0 por una capa distinta a 1c, sin compartir realmente su referencia.
    const candOtraCapa = fakeCand({
      _id: 'mov-prov-ejemplo-otracapa', folio: '000082', deposito: 1200, retiro: null,
      fecha: new Date('2026-11-05T12:00:00.000Z'), referenciaNumerica: null, saldo: 1000,
    });

    const { lineasFinal, resumen, movUpdates } = matchear(
      [linea0, linea1],
      [candRefA, candRefB, candOtraCapa],
    );

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1g');
    expect(lineasFinal[0].movementIds).toEqual(['mov-prov-ejemplo-refA']);
    expect(lineasFinal[1].resultado).toBe('conciliado');
    expect(lineasFinal[1].capa).toBe('1g');
    expect(lineasFinal[1].movementIds).toEqual(['mov-prov-ejemplo-refB']);
    expect(resumen).toMatchObject({ conciliado: 2, ambiguo: 0, falta: 0 });
    expect(movUpdates.get('mov-prov-ejemplo-refA')).toMatchObject({ estado: 'conciliado', capa: '1g' });
    expect(movUpdates.get('mov-prov-ejemplo-refB')).toMatchObject({ estado: 'conciliado', capa: '1g' });
    // El candidato de otra capa NUNCA se usa para resolver 1g: sigue 'ambiguo', sin capa.
    expect(movUpdates.get('mov-prov-ejemplo-otracapa')).toMatchObject({ estado: 'ambiguo', capa: null });
  });

  test('CRITICAL: empate entre 2 líneas por el mismo candidato (conteo desigual): ninguna se resuelve, no gana la más temprana', () => {
    const lineaA = fakeLinea({
      idx: 0, deposito: 777.77, retiro: null, fecha: new Date('2026-11-01T12:00:00.000Z'), referenciaNumerica: '9002000',
    });
    const lineaB = fakeLinea({
      idx: 1, deposito: 777.77, retiro: null, fecha: new Date('2026-11-03T12:00:00.000Z'), referenciaNumerica: '9002000',
    });
    // Equidistante de ambas líneas (1 día de cada una).
    const candEmpate = fakeCand({
      _id: 'mov-prov-ejemplo-empate', folio: '000090', deposito: 777.77, retiro: null,
      fecha: new Date('2026-11-02T12:00:00.000Z'), referenciaNumerica: '9002000',
    });
    // 2 candidatos fuera de tolerancia para ambas líneas -- solo para que el conteo
    // línea/candidato NO coincida 1 a 1 y el grupo entre por la rama de "conteo
    // desigual" (donde aplica el desempate global por nivel de distancia).
    const candLejano1 = fakeCand({
      _id: 'mov-prov-ejemplo-lejano1', folio: '000091', deposito: 777.77, retiro: null,
      fecha: new Date('2027-02-10T12:00:00.000Z'), referenciaNumerica: '9002000',
    });
    const candLejano2 = fakeCand({
      _id: 'mov-prov-ejemplo-lejano2', folio: '000092', deposito: 777.77, retiro: null,
      fecha: new Date('2027-03-10T12:00:00.000Z'), referenciaNumerica: '9002000',
    });

    const { lineasFinal, resumen, movUpdates } = matchear(
      [lineaA, lineaB],
      [candEmpate, candLejano1, candLejano2],
    );

    expect(lineasFinal[0].resultado).toBe('ambiguo');
    expect(lineasFinal[1].resultado).toBe('ambiguo');
    expect(resumen.ambiguo).toBe(2);
    expect(resumen.conciliado).toBe(0);
    expect(resumen.falta).toBe(0);
    expect(movUpdates.get('mov-prov-ejemplo-empate')).toMatchObject({ estado: 'ambiguo' });
  });

  test('CRITICAL: 3 candidatos, empate parcial (2 empatados + 1 a distancia única): solo el único se resuelve', () => {
    const linea1 = fakeLinea({
      idx: 0, deposito: 555.55, retiro: null, fecha: new Date('2026-11-10T12:00:00.000Z'), referenciaNumerica: '9003000',
    });
    const linea2 = fakeLinea({
      idx: 1, deposito: 555.55, retiro: null, fecha: new Date('2026-11-30T12:00:00.000Z'), referenciaNumerica: '9003000',
    });
    // Empatados a 3 días de linea1 (uno antes, uno después); ninguno cae dentro de
    // tolerancia de linea2 (17 y 23 días).
    const candEmpateCercano = fakeCand({
      _id: 'mov-prov-ejemplo-empate-cercano', folio: '000100', deposito: 555.55, retiro: null,
      fecha: new Date('2026-11-13T12:00:00.000Z'), referenciaNumerica: '9003000',
    });
    const candEmpateLejano = fakeCand({
      _id: 'mov-prov-ejemplo-empate-lejano', folio: '000101', deposito: 555.55, retiro: null,
      fecha: new Date('2026-11-07T12:00:00.000Z'), referenciaNumerica: '9003000',
    });
    // Único candidato a distancia resoluble de linea2 (5 días); fuera de tolerancia
    // de linea1 (25 días).
    const candUnico = fakeCand({
      _id: 'mov-prov-ejemplo-unico', folio: '000102', deposito: 555.55, retiro: null,
      fecha: new Date('2026-12-05T12:00:00.000Z'), referenciaNumerica: '9003000',
      status: 'identificado', saldoErp: 555.55, erpLinks: [{ folioFiscal: 'FAC-PE-020' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear(
      [linea1, linea2],
      [candEmpateCercano, candEmpateLejano, candUnico],
    );

    expect(lineasFinal[0].resultado).toBe('ambiguo');
    expect(lineasFinal[0].capa).toBeNull();
    expect(lineasFinal[0].movementIds.sort()).toEqual([
      'mov-prov-ejemplo-empate-cercano', 'mov-prov-ejemplo-empate-lejano', 'mov-prov-ejemplo-unico',
    ]);
    expect(lineasFinal[1].resultado).toBe('conciliado');
    expect(lineasFinal[1].capa).toBe('1g');
    expect(lineasFinal[1].movementIds).toEqual(['mov-prov-ejemplo-unico']);
    expect(resumen).toMatchObject({ ambiguo: 1, conciliado: 1, falta: 0 });
    expect(movUpdates.get('mov-prov-ejemplo-empate-cercano')).toMatchObject({ estado: 'ambiguo' });
    expect(movUpdates.get('mov-prov-ejemplo-empate-lejano')).toMatchObject({ estado: 'ambiguo' });
    expect(movUpdates.get('mov-prov-ejemplo-unico')).toMatchObject({ estado: 'conciliado', capa: '1g' });
  });

  test('frontera exacta de tolerancia (diffDias === 15): SÍ se incluye (límite <=, no se cambia)', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 333.33, retiro: null, fecha: new Date('2026-11-01T12:00:00.000Z'), referenciaNumerica: '9004000',
    });
    // Exactamente 15 días de diferencia (límite inclusivo).
    const candExacto = fakeCand({
      _id: 'mov-prov-ejemplo-frontera-exacta', folio: '000110', deposito: 333.33, retiro: null,
      fecha: new Date('2026-11-16T12:00:00.000Z'), referenciaNumerica: '9004000',
      status: 'identificado', saldoErp: 333.33, erpLinks: [{ folioFiscal: 'FAC-PE-030' }],
    });
    const candLejano = fakeCand({
      _id: 'mov-prov-ejemplo-frontera-lejano', folio: '000111', deposito: 333.33, retiro: null,
      fecha: new Date('2026-08-01T12:00:00.000Z'), referenciaNumerica: '9004000',
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [candExacto, candLejano]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1g');
    expect(lineasFinal[0].movementIds).toEqual(['mov-prov-ejemplo-frontera-exacta']);
    expect(resumen).toMatchObject({ conciliado: 1, ambiguo: 0, falta: 0 });
    expect(movUpdates.get('mov-prov-ejemplo-frontera-exacta')).toMatchObject({ estado: 'conciliado', capa: '1g' });
    expect(movUpdates.get('mov-prov-ejemplo-frontera-lejano')).toMatchObject({ estado: 'ambiguo' });
  });
});

// Capa 1h — fallback final "depósito en efectivo sin referencia real" (ver
// comentario de cabecera de _aplicarFallbackDepositoEfectivoSinReferencia,
// conciliacion-matching.pure.js, para el diagnóstico completo). Opera sobre
// 'falta'/'sobra' definitivos tras TODAS las capas anteriores (1a-1g), agrupa
// por (tipo, monto) exacto -- sin día -- y resuelve por fecha más cercana
// dentro de CROSS_DATE_WINDOW_DIAS (7 días), con el MISMO helper de niveles de
// distancia que ya usa Capa 1g. Datos SINTÉTICOS: sucursales y folios
// ficticios, no el caso real diagnosticado.
describe('Capa 1h — fallback final "depósito en efectivo sin referencia real"', () => {
  test('caso básico: depósito en efectivo BBVA sin referencia real de ningún lado, 2 días de diferencia: resuelve por 1h', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 1200, retiro: null, fecha: new Date('2026-11-05T12:00:00.000Z'),
      concepto: 'DEPOSITO EN EFECTIVO | Ref. 150001', referenciaNumerica: '150001',
    });
    const cand = fakeCand({
      _id: 'mov-dep-basico', folio: '000001', deposito: 1200, retiro: null,
      concepto: 'DEPOSITO EN EFECTIVO SUC 55', referenciaNumerica: null,
      fecha: new Date('2026-11-07T12:00:00.000Z'),
      status: 'identificado', saldoErp: 1200, erpLinks: [{ folioFiscal: 'FAC-DEP-001' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [cand]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1h');
    expect(lineasFinal[0].movementIds).toEqual(['mov-dep-basico']);
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0, sobra: 0 });
    expect(movUpdates.get('mov-dep-basico')).toMatchObject({ estado: 'conciliado', capa: '1h' });
  });

  test('asimetría de concepto línea/candidato: línea Banamex con regex de depósito, candidato con concepto interno Numo distinto ("Abono por cobranza") pero sin referencia real: SI resuelve', () => {
    // Diagnóstico real: el BankMovement propio de Numo no necesariamente usa
    // la misma nomenclatura que el extracto bancario -- exigirle la misma
    // regex de depósito al candidato excluiría al candidato real que sí
    // corresponde a la transacción.
    const linea = fakeLinea({
      idx: 0, deposito: 10792, retiro: null, fecha: new Date('2026-11-01T12:00:00.000Z'),
      concepto: 'DEPOSITO EFECTIVO SUC. OCOTLAN | MORELOS,OAX | CAJA 0005 AUT 04940474',
      numeroAutorizacion: '4940474',
    });
    const cand = fakeCand({
      _id: 'mov-dep-asimetria', folio: '050249', banco: 'Banamex', deposito: 10792, retiro: null,
      concepto: 'Abono por cobranza | Sucursal: 913 | Referencia Numérica: 0',
      numeroAutorizacion: '189543', referenciaNumerica: '0',
      fecha: new Date('2026-11-03T12:00:00.000Z'),
      status: 'identificado', saldoErp: 10792, erpLinks: [{ folioFiscal: 'FAC-DEP-002' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [cand], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1h');
    expect(lineasFinal[0].movementIds).toEqual(['mov-dep-asimetria']);
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0 });
    expect(movUpdates.get('mov-dep-asimetria')).toMatchObject({ estado: 'conciliado', capa: '1h' });
  });

  test('monto duplicado, fechas distintas (conteo desigual): resuelve el candidato más cercano (greedy por niveles), el más lejano (aún dentro de 7 días) sigue sobra', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 650, retiro: null, fecha: new Date('2026-11-10T12:00:00.000Z'),
      concepto: 'DEPOSITO EN EFECTIVO | Ref. 400001', referenciaNumerica: '400001',
    });
    const candCercano = fakeCand({
      _id: 'mov-dep-cercano', folio: '000010', deposito: 650, retiro: null,
      concepto: 'DEPOSITO EN EFECTIVO SUC 10', referenciaNumerica: null,
      fecha: new Date('2026-11-12T12:00:00.000Z'), // 2 días de diferencia
      status: 'identificado', saldoErp: 650, erpLinks: [{ folioFiscal: 'FAC-DEP-003' }],
    });
    const candLejano = fakeCand({
      _id: 'mov-dep-lejano', folio: '000011', deposito: 650, retiro: null,
      concepto: 'DEPOSITO EN EFECTIVO SUC 20', referenciaNumerica: null,
      fecha: new Date('2026-11-16T12:00:00.000Z'), // 6 días de diferencia -- más lejos, pero igual dentro de 7 días
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [candCercano, candLejano]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1h');
    expect(lineasFinal[0].movementIds).toEqual(['mov-dep-cercano']);
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0 });
    expect(movUpdates.get('mov-dep-cercano')).toMatchObject({ estado: 'conciliado', capa: '1h' });
    // El más lejano no se toca -- sigue disponible como 'sobra', no se descarta ni se fuerza.
    expect(movUpdates.get('mov-dep-lejano')).toMatchObject({ estado: 'sobra' });
  });

  test('fuera de la ventana de 7 días: NO resuelve, la línea sigue en falta y el candidato sigue en sobra', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 777, retiro: null, fecha: new Date('2026-11-01T12:00:00.000Z'),
      concepto: 'DEPOSITO EN EFECTIVO | Ref. 500001', referenciaNumerica: '500001',
    });
    const candFueraDeVentana = fakeCand({
      _id: 'mov-dep-fuera-ventana', folio: '000020', deposito: 777, retiro: null,
      concepto: 'DEPOSITO EN EFECTIVO SUC 30', referenciaNumerica: null,
      fecha: new Date('2026-11-20T12:00:00.000Z'), // 19 días de diferencia, excede CROSS_DATE_WINDOW_DIAS (7)
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [candFueraDeVentana]);

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
    expect(movUpdates.get('mov-dep-fuera-ventana')).toMatchObject({ estado: 'sobra' });
  });

  test('frontera exacta de CROSS_DATE_WINDOW_DIAS (diffDias === 7): SÍ se incluye (límite <=, no se cambia)', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 444.44, retiro: null, fecha: new Date('2026-11-01T12:00:00.000Z'),
      concepto: 'DEPOSITO EN EFECTIVO | Ref. 600001', referenciaNumerica: '600001',
    });
    // Exactamente 7 días de diferencia (límite inclusivo).
    const candExacto = fakeCand({
      _id: 'mov-dep-frontera-exacta', folio: '000030', deposito: 444.44, retiro: null,
      concepto: 'DEPOSITO EN EFECTIVO SUC 40', referenciaNumerica: null,
      fecha: new Date('2026-11-08T12:00:00.000Z'),
      status: 'identificado', saldoErp: 444.44, erpLinks: [{ folioFiscal: 'FAC-1H-003' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [candExacto]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1h');
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0 });
    expect(movUpdates.get('mov-dep-frontera-exacta')).toMatchObject({ estado: 'conciliado', capa: '1h' });
  });

  test('CRITICAL: bucket (tipo+monto) con más pares que MAX_PARES_CAPA_1H: se salta entero, ninguno resuelve', () => {
    // MAX_PARES_CAPA_1H es sobre lineas.length * candidatos.length del bucket.
    // n líneas y n candidatos -> n² pares; el menor n entero con n² > MAX_PARES_CAPA_1H.
    const n = Math.floor(Math.sqrt(MAX_PARES_CAPA_1H)) + 1;

    const lineas = [];
    const candidatos = [];
    for (let i = 0; i < n; i++) {
      lineas.push(fakeLinea({
        idx: i, deposito: 88, retiro: null, fecha: new Date('2026-11-15T12:00:00.000Z'),
        concepto: 'DEPOSITO EN EFECTIVO | Ref. 700000', referenciaNumerica: '700000',
      }));
      candidatos.push(fakeCand({
        _id: `mov-dep-bucket-${i}`, folio: null, deposito: 88, retiro: null,
        concepto: 'DEPOSITO EN EFECTIVO SUC 50', referenciaNumerica: null,
        fecha: new Date('2026-11-15T12:00:00.000Z'),
      }));
    }

    expect(n * n).toBeGreaterThan(MAX_PARES_CAPA_1H);

    const { lineasFinal, resumen } = matchear(lineas, candidatos);

    for (let i = 0; i < n; i++) {
      expect(lineasFinal[i].resultado).toBe('falta');
    }
    expect(resumen.falta).toBe(n);
    expect(resumen.conciliado).toBe(0);
  });

  // FIX "hueco de frontera de mes" (confirmado con 5 casos reales Banamex
  // nov-2026, gap real de 3 días): antes, el pool de esta capa se acotaba al
  // mes exacto de la corrida (`sobraCandidatos`) -- un candidato de la
  // ventana ampliada ±7d (ej. fin del mes anterior) nunca entraba al pool de
  // NINGUNA corrida mensual, aunque el dato existiera de los 2 lados.
  test('REGRESIÓN fix hueco de frontera de mes: candidato fuera del mes exacto (ventana ampliada ±7d) SÍ resuelve por Capa 1h, sin contarse en resumen.sobra', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 1200, retiro: null, fecha: new Date('2026-11-03T12:00:00.000Z'),
      concepto: 'DEPOSITO EN EFECTIVO | Ref. 150002', referenciaNumerica: '150002',
    });
    // Candidato con fecha en el mes ANTERIOR (fuera de RANGO_MES, pero dentro
    // de CROSS_DATE_WINDOW_DIAS=7 de su frontera).
    const cand = fakeCand({
      _id: 'mov-dep-frontera-mes', folio: '000002', deposito: 1200, retiro: null,
      concepto: 'DEPOSITO EN EFECTIVO SUC 60', referenciaNumerica: null,
      fecha: new Date('2026-10-31T12:00:00.000Z'),
      status: 'identificado', saldoErp: 1200, erpLinks: [{ folioFiscal: 'FAC-DEP-FRONTERA' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [cand]);

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1h');
    // `resumen.sobra` NO se cuenta: el candidato nunca perteneció al "sobra"
    // de ESTA corrida (es de otro mes) -- decrementarlo igual lo dejaría
    // negativo/incorrecto.
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0, sobra: 0 });
    expect(movUpdates.get('mov-dep-frontera-mes')).toMatchObject({ estado: 'conciliado', capa: '1h' });
  });

  test('regresión (no romper el acotado existente): candidato fuera del mes exacto que NO matchea ninguna línea no se le asigna ningún estado ni se cuenta en sobra', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 999, retiro: null, fecha: new Date('2026-11-03T12:00:00.000Z'),
      concepto: 'DEPOSITO EN EFECTIVO | Ref. 150003', referenciaNumerica: '150003',
    });
    const candFueraDeMesSinMatch = fakeCand({
      _id: 'mov-dep-otro-mes-sin-match', folio: '000003', deposito: 555, retiro: null, // monto distinto: no matchea
      concepto: 'DEPOSITO EN EFECTIVO SUC 70', referenciaNumerica: null,
      fecha: new Date('2026-10-30T12:00:00.000Z'),
    });

    const { resumen, movUpdates } = matchear([linea], [candFueraDeMesSinMatch]);

    expect(resumen.falta).toBe(1);
    expect(resumen.sobra).toBe(0);
    expect(movUpdates.has('mov-dep-otro-mes-sin-match')).toBe(false);
  });
});

// Capa 1i (ver comentario de cabecera de _aplicarFallbackPorNombreOrdenante,
// conciliacion-matching.pure.js, para el diagnóstico completo). Opera sobre lo
// que sigue 'falta'/'sobra' tras Capa 1h, agrupa por (nombre de ordenante
// normalizado, tipo, monto, DÍA EXACTO -- sin ventana) y resuelve con el mismo
// helper de niveles de distancia que ya usan 1g/1h, con toleranciaDias=0.
// Datos SINTÉTICOS (nombres ficticios), no el caso real diagnosticado.
describe('Capa 1i — fallback final "nombre del ordenante" (abonos interbancarios Banamex)', () => {
  test('caso básico: "Nombre del Emisor" presente en ambos lados, mismo día y monto: resuelve por 1i', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 6000, retiro: null, fecha: new Date('2026-11-06T12:00:00.000Z'),
      concepto: 'PAGO RECIBIDO DE | PEDRO,GOMEZ/LUNA SU | REF.0000111222 PEDRO GOMEZ | LUNA | CAJA 0071 AUT 00000000',
      referenciaNumerica: '111222',
    });
    const cand = fakeCand({
      _id: 'mov-ordenante-basico', folio: '051420', banco: 'Banamex', deposito: 6000, retiro: null,
      concepto: 'Abono Interbancario | Sucursal: 870 | Referencia Numérica: 61026 | Referencia alfanumérica: PEDRO GOMEZ LUNA | Nombre del Emisor: PEDRO,GOMEZ/LUNA',
      referenciaNumerica: '61026',
      fecha: new Date('2026-11-06T12:00:00.000Z'),
      status: 'identificado', saldoErp: 6000, erpLinks: [{ folioFiscal: 'FAC-1I-001' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [cand], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1i');
    expect(lineasFinal[0].movementIds).toEqual(['mov-ordenante-basico']);
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0, sobra: 0 });
    expect(movUpdates.get('mov-ordenante-basico')).toMatchObject({ estado: 'conciliado', capa: '1i' });
  });

  test('fallback: candidato sin "Nombre del Emisor", solo "Referencia alfanumérica": resuelve igual por 1i', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 38942.04, retiro: null, fecha: new Date('2026-11-30T12:00:00.000Z'),
      concepto: 'PAGO RECIBIDO DE ACME SA DE | CV SU REF.0000333444 ACME SA | DE CV | CAJA 0062 AUT 00000000',
      referenciaNumerica: '333444',
    });
    const cand = fakeCand({
      _id: 'mov-ordenante-fallback', folio: '056183', banco: 'Banamex', deposito: 38942.04, retiro: null,
      concepto: 'Abono Interbancario | Sucursal: 870 | Referencia alfanumérica: ACME SA DE CV',
      referenciaNumerica: null,
      fecha: new Date('2026-11-30T12:00:00.000Z'),
      status: 'identificado', saldoErp: 38942.04, erpLinks: [{ folioFiscal: 'FAC-1I-002' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [cand], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1i');
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0 });
    expect(movUpdates.get('mov-ordenante-fallback')).toMatchObject({ estado: 'conciliado', capa: '1i' });
  });

  test('normalización: coma/slash/acento de un lado vs espacios del otro: resuelve pese al formato distinto', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 1500, retiro: null, fecha: new Date('2026-11-09T12:00:00.000Z'),
      concepto: 'PAGO RECIBIDO DE | MARIA,DE/LA CRUZ SU | REF.0000555666 MARIA DE LA | CRUZ | CAJA 0083 AUT 00000000',
      referenciaNumerica: '555666',
    });
    const cand = fakeCand({
      _id: 'mov-ordenante-normaliza', folio: '052000', banco: 'Banamex', deposito: 1500, retiro: null,
      concepto: 'Abono Interbancario | Sucursal: 870 | Referencia Numérica: 91126 | Nombre del Emisor: MARÍA,DE/LA CRUZ',
      referenciaNumerica: '91126',
      fecha: new Date('2026-11-09T12:00:00.000Z'),
      status: 'identificado', saldoErp: 1500, erpLinks: [{ folioFiscal: 'FAC-1I-003' }],
    });

    const { lineasFinal, resumen } = matchear([linea], [cand], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1i');
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0 });
  });

  test('ausencia total de nombre del lado candidato: no crashea, no resuelve (sigue falta/sobra)', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 900, retiro: null, fecha: new Date('2026-11-12T12:00:00.000Z'),
      concepto: 'PAGO RECIBIDO DE | JUAN,PEREZ/RUIZ SU | REF.0000777888 JUAN PEREZ | RUIZ | CAJA 0090 AUT 00000000',
      referenciaNumerica: '777888',
    });
    const cand = fakeCand({
      _id: 'mov-ordenante-sin-nombre', folio: '052500', banco: 'Banamex', deposito: 900, retiro: null,
      concepto: 'Abono Interbancario | Sucursal: 870',
      referenciaNumerica: null,
      fecha: new Date('2026-11-12T12:00:00.000Z'),
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [cand], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
    expect(movUpdates.get('mov-ordenante-sin-nombre')).toMatchObject({ estado: 'sobra' });
  });

  test('ambigüedad: 2 candidatos con mismo nombre+monto+fecha: queda sin resolver, no se fuerza el match', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 2200, retiro: null, fecha: new Date('2026-11-14T12:00:00.000Z'),
      concepto: 'PAGO RECIBIDO DE | LUIS,TORRES/VEGA SU | REF.0000999000 LUIS TORRES | VEGA | CAJA 0071 AUT 00000000',
      referenciaNumerica: '999000',
    });
    const candA = fakeCand({
      _id: 'mov-ordenante-ambiguo-a', folio: '053100', banco: 'Banamex', deposito: 2200, retiro: null,
      concepto: 'Abono Interbancario | Sucursal: 870 | Nombre del Emisor: LUIS,TORRES/VEGA',
      referenciaNumerica: null,
      fecha: new Date('2026-11-14T12:00:00.000Z'),
    });
    const candB = fakeCand({
      _id: 'mov-ordenante-ambiguo-b', folio: '053101', banco: 'Banamex', deposito: 2200, retiro: null,
      concepto: 'Abono Interbancario | Sucursal: 913 | Nombre del Emisor: LUIS,TORRES/VEGA',
      referenciaNumerica: null,
      fecha: new Date('2026-11-14T12:00:00.000Z'),
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [candA, candB], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
    expect(movUpdates.get('mov-ordenante-ambiguo-a')).toMatchObject({ estado: 'sobra' });
    expect(movUpdates.get('mov-ordenante-ambiguo-b')).toMatchObject({ estado: 'sobra' });
  });

  // FIX "candidato con 2 campos a la vez" (confirmado con 2 casos reales
  // Banamex nov-2026, tras ampliar Capa 1h): el concepto síntético de Numo
  // puede traer "Nombre del Emisor" Y "Referencia alfanumérica" a la vez, con
  // textos DISTINTOS -- la línea del banco puede coincidir con cualquiera de
  // los 2, no solo con el preferido ("Nombre del Emisor"). Strings EXACTOS de
  // producción (no sintéticos), ver memoria Engram del diagnóstico.
  test('REGRESIÓN real (MEZCAL BENEVA): la línea coincide con "Referencia alfanumérica", el candidato también trae "Nombre del Emisor" distinto -- igual resuelve', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 8868.34, retiro: null, fecha: new Date('2026-11-23T12:00:00.000Z'),
      concepto: 'PAGO RECIBIDO DE MEZCAL BENEVA | SA DE CV SU REF.0000222697 | PAGO BENEVA | CAJA 0062 AUT 00000000',
      referenciaNumerica: '222697',
    });
    const cand = fakeCand({
      _id: 'mov-mezcal-beneva', folio: '059999', banco: 'Banamex', deposito: 8868.34, retiro: null,
      concepto: 'Abono Interbancario | Sucursal: 870 | Referencia Numérica: 1 | Referencia alfanumérica: PAGO BENEVA | Nombre del Emisor: MEZCAL BENEVA SA DE CV',
      referenciaNumerica: '1',
      fecha: new Date('2026-11-23T12:00:00.000Z'),
      status: 'identificado', saldoErp: 8868.34, erpLinks: [{ folioFiscal: 'FAC-1I-MEZCAL' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [cand], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1i');
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0, sobra: 0 });
    expect(movUpdates.get('mov-mezcal-beneva')).toMatchObject({ estado: 'conciliado', capa: '1i' });
  });

  test('REGRESIÓN real (VICTOR MANUEL,HERNANDEZ/SANTIA): mismo caso, con los 2 campos en el orden inverso en el concepto', () => {
    const linea = fakeLinea({
      idx: 0, deposito: 5995.50, retiro: null, fecha: new Date('2026-11-20T12:00:00.000Z'),
      concepto: 'PAGO RECIBIDO DE VICTOR | MANUEL,HERNANDEZ/SANTIA SU | REF.0000830263 CCO011113663 | CAJA 0062 AUT 00000000',
      referenciaNumerica: '830263',
    });
    const cand = fakeCand({
      _id: 'mov-victor-manuel', folio: '059998', banco: 'Banamex', deposito: 5995.50, retiro: null,
      concepto: 'Abono Interbancario | Sucursal: 519 | Referencia Numérica: 3919 | Referencia alfanumérica: CCO011113663 | Nombre del Emisor: VICTOR MANUEL,HERNANDEZ/SANTIA',
      referenciaNumerica: '3919',
      fecha: new Date('2026-11-20T12:00:00.000Z'),
      status: 'identificado', saldoErp: 5995.50, erpLinks: [{ folioFiscal: 'FAC-1I-VICTOR' }],
    });

    const { lineasFinal, resumen, movUpdates } = matchear([linea], [cand], { banco: 'Banamex' });

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1i');
    expect(resumen).toMatchObject({ conciliado: 1, falta: 0, sobra: 0 });
    expect(movUpdates.get('mov-victor-manuel')).toMatchObject({ estado: 'conciliado', capa: '1i' });
  });

  test('guard anti-doble-consumo: un candidato cuyos 2 nombres (emisor/refAlfa) matchean 2 líneas DISTINTAS -- solo resuelve la primera, la 2da queda sin candidato (nunca 2 líneas comparten 1 candidato)', () => {
    const lineaA = fakeLinea({
      idx: 0, deposito: 300, retiro: null, fecha: new Date('2026-11-18T12:00:00.000Z'),
      concepto: 'PAGO RECIBIDO DE | ALFA SU | REF.0000001111 ALFA NOMBRE | CAJA 0001 AUT 00000000',
      referenciaNumerica: '1111',
    });
    const lineaB = fakeLinea({
      idx: 1, deposito: 300, retiro: null, fecha: new Date('2026-11-18T12:00:00.000Z'),
      concepto: 'PAGO RECIBIDO DE | BETA SU | REF.0000002222 ALFA REFALFA | CAJA 0001 AUT 00000000',
      referenciaNumerica: '2222',
    });
    const cand = fakeCand({
      _id: 'mov-doble-clave', folio: '059997', banco: 'Banamex', deposito: 300, retiro: null,
      concepto: 'Abono Interbancario | Referencia alfanumérica: ALFA REFALFA | Nombre del Emisor: ALFA NOMBRE',
      referenciaNumerica: null,
      fecha: new Date('2026-11-18T12:00:00.000Z'),
      status: 'identificado', saldoErp: 300, erpLinks: [{ folioFiscal: 'FAC-1I-DOBLE' }],
    });

    const { lineasFinal, resumen } = matchear([lineaA, lineaB], [cand], { banco: 'Banamex' });

    const resueltas = lineasFinal.filter((l) => l.resultado !== 'falta');
    expect(resueltas).toHaveLength(1); // el candidato solo puede resolver UNA línea, no las 2
    expect(resumen.falta).toBe(1);
  });
});

describe('resumen.porCapa (WARNING de resiliencia, revisión 4R) — desglose de líneas conciliado/diferencia por capa de match', () => {
  test('cuenta por capa solo líneas conciliado/diferencia con capa no-null; ambiguo/falta no participan', () => {
    const lineaHash = fakeLinea({ idx: 0, retiro: 50, hash: 'H1' });
    const candHash = fakeCand({ _id: 'mov-hash', retiro: 50, hash: 'H1', folio: '000001' });

    const lineaFallback = fakeLinea({ idx: 1, retiro: 200 });
    const candFallback = fakeCand({ _id: 'mov-fallback', retiro: 200, folio: '000002' });

    const lineaAmbigua0 = fakeLinea({ idx: 2, retiro: 300 });
    const lineaAmbigua1 = fakeLinea({ idx: 3, retiro: 300 });
    const candAmbiguo = fakeCand({ _id: 'mov-ambiguo', retiro: 300, folio: '000003' });

    const { resumen } = matchear(
      [lineaHash, lineaFallback, lineaAmbigua0, lineaAmbigua1],
      [candHash, candFallback, candAmbiguo],
    );

    expect(resumen.porCapa).toEqual({ '1a': 1, '1f': 1 });
    // la ambigüedad (candAmbiguo reclamado por 2 líneas del mismo bucket, Capa 1f) nunca entra a porCapa.
    expect(resumen.ambiguo).toBe(2);
  });

  test('sin ninguna línea conciliado/diferencia con capa: porCapa queda como objeto vacío', () => {
    const linea = fakeLinea({ idx: 0, retiro: 999, numeroAutorizacion: '000' });
    const { resumen } = matchear([linea], []);

    expect(resumen.porCapa).toEqual({});
    expect(resumen.falta).toBe(1);
  });
});

// `_aplicarFallbackOrdenDia` extraída de calcularMatching (WARNING de legibilidad,
// revisión 4R) — mismos escenarios de Capa 1f de arriba, testeados en aislamiento
// sobre la función pura directamente, sin pasar por el pipeline completo (Pass 1-3).
describe('_aplicarFallbackOrdenDia (función extraída, testeada en aislamiento)', () => {
  function marcarAmbiguoFactory(movUpdates, runId) {
    return function marcarAmbiguo(cand, lineaIdx) {
      const id = String(cand._id);
      const prev = movUpdates.get(id);
      const prevIdxs = prev?.estado === 'ambiguo' ? prev.lineaIdx : [];
      const nuevos = Array.from(new Set([...prevIdxs, lineaIdx])).sort((a, b) => a - b);
      movUpdates.set(id, {
        estado: 'ambiguo', conciliado: false, conciliadoEn: null, runId, capa: null, diferencia: null, lineaIdx: nuevos,
      });
    };
  }

  function construir({ lineas, candidatos }) {
    const lineasProcesadas = lineas.map((l) => ({ ...l, banco: 'BBVA', dentroDeMes: true }));
    const lineasFinal = lineasProcesadas.map((l) => _snapshotLinea(l, 'falta', [], null, null));
    const movUpdates = new Map();
    const resumen = {
      conciliado: 0, diferencia: 0, ambiguo: 0, falta: lineasProcesadas.length,
    };
    const marcarAmbiguo = marcarAmbiguoFactory(movUpdates, 'run-1');
    _aplicarFallbackOrdenDia({
      lineasProcesadas,
      lineasFinal,
      candidatos,
      movUpdates,
      resumen,
      rangoMesDates: RANGO_MES,
      runId: 'run-1',
      now: new Date(),
      marcarAmbiguo,
    });
    return { lineasFinal, resumen, movUpdates };
  }

  test('1 línea : 1 candidato, único en su bucket: concilia por Capa 1f', () => {
    const linea = fakeLinea({ idx: 0 });
    const cand = fakeCand({ _id: 'mov-A', folio: '000007' });

    const { lineasFinal, resumen, movUpdates } = construir({ lineas: [linea], candidatos: [cand] });

    expect(lineasFinal[0].resultado).toBe('conciliado');
    expect(lineasFinal[0].capa).toBe('1f');
    expect(resumen.falta).toBe(0);
    expect(resumen.conciliado).toBe(1);
    expect(movUpdates.get('mov-A')).toMatchObject({ estado: 'conciliado', capa: '1f' });
  });

  test('conteo no coincide (2 líneas : 1 candidato): ambas quedan ambiguas, resumen.falta decrementado', () => {
    const linea0 = fakeLinea({ idx: 0 });
    const linea1 = fakeLinea({ idx: 1 });
    const cand = fakeCand({ _id: 'mov-unico', folio: '000001' });

    const { lineasFinal, resumen, movUpdates } = construir({ lineas: [linea0, linea1], candidatos: [cand] });

    expect(lineasFinal[0].resultado).toBe('ambiguo');
    expect(lineasFinal[1].resultado).toBe('ambiguo');
    expect(resumen.falta).toBe(0);
    expect(resumen.ambiguo).toBe(2);
    expect(movUpdates.get('mov-unico').lineaIdx.sort()).toEqual([0, 1]);
  });

  test('línea elegible pero sin candidato en su bucket: no toca resumen.falta ni lineasFinal', () => {
    const linea = fakeLinea({ idx: 0 });

    const { lineasFinal, resumen } = construir({ lineas: [linea], candidatos: [] });

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
  });

  test('línea con numeroAutorizacion real: nunca entra al bucket aunque haya candidato huérfano', () => {
    const linea = fakeLinea({ idx: 0, numeroAutorizacion: '123456' });
    const candHuerfano = fakeCand({ _id: 'mov-huerfano', folio: '000001' });

    const { lineasFinal, resumen } = construir({ lineas: [linea], candidatos: [candHuerfano] });

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
  });
});

describe('_clasificarCandidato (paridad, ya existente — se re-verifica acá por el import compartido)', () => {
  test('retiro siempre conciliado sin importar status/erpDiferencia', () => {
    expect(_clasificarCandidato(fakeCand({ retiro: 50, deposito: null, status: 'no_identificado' })))
      .toEqual({ resultado: 'conciliado', conciliado: true, diferencia: null });
  });
});

describe('_clasificarCandidato — casos especiales (Traspasos internos/Compensaciones/Netpay) -> conciliado directo', () => {
  test('identificado por traspaso-interno (sin erpLinks, sin saldoErp) -> conciliado, no diferencia', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: null, erpLinks: [],
      identificadoPor: [{ userId: null, source: 'traspaso-interno' }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: null });
  });

  test('identificado por compensacion-interes-bancario (sin erpLinks) -> conciliado, no diferencia', () => {
    const cand = fakeCand({
      retiro: null, deposito: 50, status: 'identificado', saldoErp: null, erpLinks: [],
      identificadoPor: [{ userId: null, source: 'compensacion-interes-bancario' }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: null });
  });

  test('erpLink sintético netpay-matching (diferencia=0 pero sin folioFiscal) -> conciliado, no registrado', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: 1000,
      erpLinks: [{ erpId: 'CAJA-123', origen: 'netpay-matching', folioFiscal: null }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: 0 });
  });

  test('status no identificado con source especial -> NO aplica el bypass (sigue el flujo normal)', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'no_identificado', saldoErp: null, erpLinks: [],
      identificadoPor: [{ userId: null, source: 'traspaso-interno' }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'diferencia', conciliado: false, diferencia: null });
  });

  test('regresión: identificado normal vía CxC real (sin marcadores especiales) sigue el camino de siempre', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: 1000,
      erpLinks: [{ folioFiscal: 'UUID-1' }],
      identificadoPor: [{ userId: 'u1', source: null }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: 0 });
  });
});

describe('_clasificarCandidato — split conciliado/registrado por folioFiscal (Fase A, clasificador contable)', () => {
  test('diferencia=0, TODAS las CxC vinculadas con folioFiscal -> conciliado (facturado)', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: 1000,
      erpLinks: [{ folioFiscal: 'UUID-1' }, { folioFiscal: 'UUID-2' }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: 0 });
  });

  test('diferencia=0, NINGUNA CxC vinculada tiene folioFiscal -> registrado (no facturado)', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: 1000,
      erpLinks: [{ folioFiscal: null }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'registrado', conciliado: false, diferencia: 0 });
  });

  test('diferencia=0, CxC MIXTAS (algunas con folioFiscal, algunas sin) -> registrado (no basta con una facturada)', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: 1000,
      erpLinks: [{ folioFiscal: 'UUID-1' }, { folioFiscal: null }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'registrado', conciliado: false, diferencia: 0 });
  });

  test('diferencia!=0 con TODAS las CxC facturadas -> diferencia (por conciliar), el folioFiscal no rescata', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: 900,
      erpLinks: [{ folioFiscal: 'UUID-1' }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'diferencia', conciliado: false, diferencia: 100 });
  });

  test('status no identificado (sin CxC real) -> diferencia (por conciliar), nunca registrado', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'no_identificado', saldoErp: null, erpLinks: [],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'diferencia', conciliado: false, diferencia: null });
  });
});

describe('_clasificarCandidato — identificado por ficha, sin CxC (Caso real 2026-12-16, Ref. 297530)', () => {
  test('identificado por ficha, sin erpLinks -> registrado (nunca facturado, pero sí identificado)', () => {
    const cand = fakeCand({
      retiro: null, deposito: 35149.50, status: 'identificado', saldoErp: null,
      erpLinks: [], ficha: '297530 30/09 GLOBAL CEDIS',
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'registrado', conciliado: false, diferencia: null });
  });

  test('identificado pero SIN ficha y SIN erpLinks -> sigue siendo diferencia (no inventar identificación)', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: null,
      erpLinks: [], ficha: null,
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'diferencia', conciliado: false, diferencia: null });
  });

  test('ficha presente pero erpLinks NO vacío -> el flujo normal de CxC manda, no se trata como ficha', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: 1000,
      erpLinks: [{ folioFiscal: 'UUID-1' }], ficha: '297530 30/09 GLOBAL CEDIS',
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: 0 });
  });
});

describe('_clasificarCandidato — identificado por fichaEfectivoLinks, sin CxC (Caso real 2026-12-22, Ref. 301314)', () => {
  test('identificado por fichaEfectivoLinks con diferencia dentro de ERP_TOLERANCE ($1) -> registrado, no diferencia', () => {
    const cand = fakeCand({
      retiro: null, deposito: 5667.96, status: 'identificado', saldoErp: 5667.46,
      erpLinks: [], fichaEfectivoLinks: [{ fichaEfectivoId: 'f1', importe: 5667.46 }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'registrado', conciliado: false, diferencia: 0.5 });
  });

  test('identificado por fichaEfectivoLinks con diferencia exacta cero -> registrado', () => {
    const cand = fakeCand({
      retiro: null, deposito: 5667.96, status: 'identificado', saldoErp: 5667.96,
      erpLinks: [], fichaEfectivoLinks: [{ fichaEfectivoId: 'f1', importe: 5667.96 }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'registrado', conciliado: false, diferencia: 0 });
  });

  test('fichaEfectivoLinks vacío y sin ficha legacy -> sigue siendo diferencia (no inventar identificación)', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: null,
      erpLinks: [], ficha: null, fichaEfectivoLinks: [],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'diferencia', conciliado: false, diferencia: null });
  });

  test('fichaEfectivoLinks presente pero erpLinks NO vacío -> el flujo normal de CxC manda', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000, status: 'identificado', saldoErp: 1000,
      erpLinks: [{ folioFiscal: 'UUID-1' }], fichaEfectivoLinks: [{ fichaEfectivoId: 'f1', importe: 1000 }],
    });
    expect(_clasificarCandidato(cand)).toEqual({ resultado: 'conciliado', conciliado: true, diferencia: 0 });
  });
});

describe('_clasificarCandidato — tolerancia epsilon para ruido de punto flotante (Caso real 2026-12-16, Ref. 0019663012)', () => {
  test('diferencia prácticamente cero por redondeo (-3.6e-12) con CxC facturadas -> conciliado, NO diferencia', () => {
    const cand = fakeCand({
      retiro: null, deposito: 26459.03, status: 'identificado', saldoErp: 26459.030000000002,
      erpLinks: [{ folioFiscal: 'UUID-1' }],
    });
    const r = _clasificarCandidato(cand);
    expect(r.resultado).toBe('conciliado');
    expect(r.conciliado).toBe(true);
  });

  test('diferencia real de 1 centavo NO se absorbe por el epsilon -> sigue siendo diferencia', () => {
    const cand = fakeCand({
      retiro: null, deposito: 1000.01, status: 'identificado', saldoErp: 1000,
      erpLinks: [{ folioFiscal: 'UUID-1' }],
    });
    const r = _clasificarCandidato(cand);
    expect(r.resultado).toBe('diferencia');
    expect(r.conciliado).toBe(false);
    expect(r.diferencia).toBeCloseTo(0.01, 5);
  });
});
