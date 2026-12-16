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
} = require('./conciliacion-matching.pure');

const RANGO_MES = {
  $gte: new Date('2026-11-01T06:00:00.000Z'),
  $lt: new Date('2026-12-01T06:00:00.000Z'),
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

describe('Capa 1f — separación de bucket por día / tipo / monto, y folio no numérico', () => {
  test('mismo monto, día distinto: NO se agrupan en el mismo bucket (ambas quedan en falta)', () => {
    const linea = fakeLinea({ idx: 0, retiro: 100, fecha: new Date('2026-11-15T12:00:00.000Z') });
    const candOtroDia = fakeCand({ _id: 'mov-otro-dia', folio: '000001', retiro: 100, fecha: new Date('2026-11-16T12:00:00.000Z') });

    const { lineasFinal, resumen } = matchear([linea], [candOtroDia]);

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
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

  test('candidato sin folio numérico: excluido del fallback por completo (linea queda en falta, no en ambiguo)', () => {
    const linea = fakeLinea({ idx: 0, retiro: 100 });
    const candSinFolio = fakeCand({ _id: 'mov-sin-folio', folio: null, retiro: 100 });

    const { lineasFinal, resumen } = matchear([linea], [candSinFolio]);

    expect(lineasFinal[0].resultado).toBe('falta');
    expect(resumen.falta).toBe(1);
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
