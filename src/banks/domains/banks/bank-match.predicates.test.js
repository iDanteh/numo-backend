'use strict';

// bank-match.predicates.test.js — Fase 1 (refactor puro) de "Conciliación
// Bancaria contra Estado de Cuenta Real". Cubre los predicados extraídos de
// bank.service.js#importFile() (Capas 1a-1e) con paridad de comportamiento
// (ver bank.service.isBBVAPseudoAuth.test.js / bank.service.importFile.
// statusOtros.test.js / bank.service.exportMovements.test.js para la línea
// base de regresión del propio bank.service.js) + el cascade unificado
// evaluarCandidato() pensado para el futuro orquestador (Fase 4).

const {
  MATCH_LAYER,
  isBBVAPseudoAuth,
  authMatch,
  buildSoftEnrich,
  montoIgual,
  conceptoComparte,
  matchPorAuth,
  matchPorReferencia,
  matchSoft,
  matchCrossDate,
  evaluarCandidato,
  nombreOrdenanteDeLinea,
  nombreOrdenanteDeCandidato,
  nombresOrdenanteDeCandidato,
  normalizarNombreOrdenante,
} = require('./bank-match.predicates');

describe('isBBVAPseudoAuth / authMatch / buildSoftEnrich (movidas verbatim)', () => {
  test('isBBVAPseudoAuth sigue exportada y con el mismo comportamiento', () => {
    expect(isBBVAPseudoAuth('BBVA', 'BNET')).toBe(true);
    expect(isBBVAPseudoAuth('Banamex', 'BNET')).toBe(false);
    expect(isBBVAPseudoAuth('BBVA', '1234567')).toBe(false);
  });

  test('isBBVAPseudoAuth: token puramente numérico de 1-2 dígitos es pseudo-auth (fragmento de corte, no folio real)', () => {
    // Caso real confirmado contra producción (2026-12-15): "TRANSFER BBVA 00742112 L /
    // 29 0142953528 MAB0101138L5 FACTURA ..." — el extractor genérico (primer token tras
    // '/') agarra "29", un fragmento de 2 dígitos que precede al verdadero número de
    // rastreo de 10 dígitos. En TODA la base BBVA (37k+ docs) el mínimo real confirmado
    // de un numeroAutorizacion genuino es 4 dígitos — ningún caso legítimo de 1-3
    // dígitos existe. Sin este guard, "29" colisiona en Capa 1b del dedup (banco+auth+
    // monto, sin ventana de fecha) entre transacciones TRANSFER BBVA distintas que
    // comparten monto — mismo riesgo ya corregido para BMRCASH/SICOCO/TPV.
    expect(isBBVAPseudoAuth('BBVA', '29')).toBe(true);
    expect(isBBVAPseudoAuth('BBVA', '5')).toBe(true);
    // No debe afectar auth reales de 4+ dígitos (el mínimo real observado)
    expect(isBBVAPseudoAuth('BBVA', '1234')).toBe(false);
  });

  test('authMatch compara numérico ignorando ceros iniciales y alfanumérico exacto', () => {
    expect(authMatch('0067446012', '67446012')).toBe(true);
    expect(authMatch('ALPHA', 'ALPHA')).toBe(true);
    expect(authMatch('ALPHA', 'BETA')).toBe(false);
    expect(authMatch(null, '123')).toBe(false);
  });

  test('buildSoftEnrich solo propaga campos que el candidato no tiene', () => {
    const inc = { banco: 'BBVA', numeroAutorizacion: '123', referenciaNumerica: 'REF1' };
    const cand = { banco: 'BBVA', numeroAutorizacion: null, referenciaNumerica: null };
    expect(buildSoftEnrich(inc, cand)).toEqual({ numeroAutorizacion: '123', referenciaNumerica: 'REF1' });
  });

  test('buildSoftEnrich retorna null si no hay nada que enriquecer', () => {
    const inc = { banco: 'BBVA', numeroAutorizacion: null, referenciaNumerica: null };
    const cand = { banco: 'BBVA', numeroAutorizacion: '999', referenciaNumerica: 'REFX' };
    expect(buildSoftEnrich(inc, cand)).toBeNull();
  });

  test('buildSoftEnrich no enriquece numeroAutorizacion si el entrante es pseudo-auth', () => {
    const inc = { banco: 'BBVA', numeroAutorizacion: 'BNET', referenciaNumerica: null };
    const cand = { banco: 'BBVA', numeroAutorizacion: null, referenciaNumerica: null };
    expect(buildSoftEnrich(inc, cand)).toBeNull();
  });

  test('buildSoftEnrich sobrescribe pseudo-auth existente (BNET) con el auth real del entrante', () => {
    const inc = { banco: 'BBVA', numeroAutorizacion: '1234567', referenciaNumerica: null };
    const cand = { banco: 'BBVA', numeroAutorizacion: 'BNET', referenciaNumerica: null };
    expect(buildSoftEnrich(inc, cand)).toEqual({ numeroAutorizacion: '1234567' });
  });
});

describe('montoIgual', () => {
  test('match exacto por depósito', () => {
    expect(montoIgual({ deposito: 100 }, { deposito: 100.005 })).toBe(true);
  });

  test('match exacto por retiro', () => {
    expect(montoIgual({ retiro: 50 }, { retiro: 50 })).toBe(true);
  });

  test('sin tolerancia extra: no coincide por defecto si el candidato no tiene importe', () => {
    expect(montoIgual({ deposito: 100 }, { deposito: null, retiro: null })).toBe(false);
  });

  test('permitirExistenteSinMonto acepta al candidato sin importe', () => {
    expect(montoIgual({ deposito: 100 }, { deposito: null, retiro: null }, { permitirExistenteSinMonto: true })).toBe(true);
  });

  test('permitirExistenteSinMonto no afecta cuando el entrante tampoco trae importe', () => {
    expect(montoIgual({ deposito: null, retiro: null }, { deposito: null, retiro: null }, { permitirExistenteSinMonto: true })).toBe(false);
  });

  test('montos distintos no coinciden', () => {
    expect(montoIgual({ deposito: 100 }, { deposito: 100.02 })).toBe(false);
  });
});

describe('conceptoComparte', () => {
  // La comparación es por CONTENCIÓN literal: el string más corto debe ser
  // exactamente el prefijo o el sufijo del más largo (no "comparten algo de
  // texto en algún punto") — `cA.substring(0,minL) === cB.substring(0,minL)`
  // compara los primeros minL=min(len) caracteres de AMBOS strings completos.
  test('prefijo común >= minLen: el corto es EXACTAMENTE el inicio del largo', () => {
    expect(conceptoComparte(
      'deposito efectivo practic 0199480',
      'deposito efectivo practic', // prefijo exacto del primero, 26 chars >= 20
      20,
    )).toBe(true);
  });

  test('sufijo común >= minLen: el corto es EXACTAMENTE el final del largo', () => {
    expect(conceptoComparte(
      'deposito efectivo practic / ******1014 pagos multiples enero',
      '******1014 pagos multiples enero', // sufijo exacto del primero, 33 chars >= 20
      20,
    )).toBe(true);
  });

  test('bajo el umbral minLen no coincide', () => {
    expect(conceptoComparte('AB', 'ABC', 20)).toBe(false);
  });

  test('normaliza espacios y mayúsculas antes de comparar', () => {
    expect(conceptoComparte('DEPOSITO   EN EFECTIVO', 'deposito en efectivo', 20)).toBe(true);
  });

  test('conceptos sin relación no coinciden', () => {
    expect(conceptoComparte('PAGO DE SERVICIOS AGUA POTABLE', 'RETIRO CAJERO AUTOMATICO SUCURSAL', 20)).toBe(false);
  });
});

describe('matchPorAuth (Capa 1b)', () => {
  test('mismo banco + auth + monto -> match', () => {
    const inc = { banco: 'Banamex', numeroAutorizacion: '00199480', deposito: 500 };
    const ex  = { banco: 'Banamex', numeroAutorizacion: '199480',   deposito: 500 };
    expect(matchPorAuth(inc, ex)).toBe(true);
  });

  test('distinto banco -> no match aunque auth+monto coincidan', () => {
    const inc = { banco: 'Banamex', numeroAutorizacion: '199480', deposito: 500 };
    const ex  = { banco: 'BBVA',    numeroAutorizacion: '199480', deposito: 500 };
    expect(matchPorAuth(inc, ex)).toBe(false);
  });

  test('auth no coincide -> no match', () => {
    const inc = { banco: 'Banamex', numeroAutorizacion: '111', deposito: 500 };
    const ex  = { banco: 'Banamex', numeroAutorizacion: '222', deposito: 500 };
    expect(matchPorAuth(inc, ex)).toBe(false);
  });

  test('existente sin importe (bug histórico DEP EN EFECTIVO Banamex) se acepta y enriquece', () => {
    const inc = { banco: 'Banamex', numeroAutorizacion: '555', deposito: 300 };
    const ex  = { banco: 'Banamex', numeroAutorizacion: '555', deposito: null, retiro: null };
    expect(matchPorAuth(inc, ex)).toBe(true);
  });
});

describe('matchPorReferencia (Capa 1c)', () => {
  test('mismo banco + referenciaNumerica + monto, sin auth en ninguno -> match', () => {
    const inc = { banco: 'Banamex', referenciaNumerica: '12345', deposito: 100 };
    const ex  = { banco: 'Banamex', referenciaNumerica: '12345', deposito: 100 };
    expect(matchPorReferencia(inc, ex)).toBe(true);
  });

  test('ambos con auth real distinto -> no match (referencia es código de ruta, no de transacción)', () => {
    const inc = { banco: 'Banamex', referenciaNumerica: '12345', deposito: 100, numeroAutorizacion: '111' };
    const ex  = { banco: 'Banamex', referenciaNumerica: '12345', deposito: 100, numeroAutorizacion: '222' };
    expect(matchPorReferencia(inc, ex)).toBe(false);
  });

  test('ambos con el mismo auth real -> match', () => {
    const inc = { banco: 'Banamex', referenciaNumerica: '12345', deposito: 100, numeroAutorizacion: '111' };
    const ex  = { banco: 'Banamex', referenciaNumerica: '12345', deposito: 100, numeroAutorizacion: '111' };
    expect(matchPorReferencia(inc, ex)).toBe(true);
  });

  test('candidato sin referenciaNumerica -> no match', () => {
    const inc = { banco: 'Banamex', referenciaNumerica: '12345', deposito: 100 };
    const ex  = { banco: 'Banamex', referenciaNumerica: null, deposito: 100 };
    expect(matchPorReferencia(inc, ex)).toBe(false);
  });

  test('monto no coincide -> no match', () => {
    const inc = { banco: 'Banamex', referenciaNumerica: '12345', deposito: 100 };
    const ex  = { banco: 'Banamex', referenciaNumerica: '12345', deposito: 999 };
    expect(matchPorReferencia(inc, ex)).toBe(false);
  });
});

describe('matchPorReferencia (Capa 1c) — cruce específico BBVA: Ref. real en numeroAutorizacion', () => {
  // Diagnóstico confirmado: el import histórico por Excel de BBVA guardó el
  // valor real de la columna "Ref." del estado de cuenta en `numeroAutorizacion`
  // (no en `referenciaNumerica`). El parser PDF real (bbva.estado-cuenta.js)
  // extrae ese mismo valor de "Ref." pero lo coloca en `referenciaNumerica`.
  // Sin este cruce, estos pares nunca matchean por Capa 1c (0% medido contra
  // un estado de cuenta real; con el cruce: 77.6%, 2917/3760).

  test('BBVA: inc.referenciaNumerica === ex.numeroAutorizacion (ex sin referenciaNumerica), mismo monto -> match', () => {
    const inc = { banco: 'BBVA', referenciaNumerica: '154927272', deposito: 1000 };
    const ex  = { banco: 'BBVA', referenciaNumerica: null, numeroAutorizacion: '0154927272', deposito: 1000 };
    expect(matchPorReferencia(inc, ex)).toBe(true);
  });

  test('distinto banco (uno BBVA, otro no) -> no match aunque los valores crudos coincidirían', () => {
    const inc = { banco: 'BBVA', referenciaNumerica: '154927272', deposito: 1000 };
    const ex  = { banco: 'Banamex', referenciaNumerica: null, numeroAutorizacion: '154927272', deposito: 1000 };
    expect(matchPorReferencia(inc, ex)).toBe(false);
  });

  test('monto distinto -> no match', () => {
    const inc = { banco: 'BBVA', referenciaNumerica: '154927272', deposito: 1000 };
    const ex  = { banco: 'BBVA', referenciaNumerica: null, numeroAutorizacion: '154927272', deposito: 9999 };
    expect(matchPorReferencia(inc, ex)).toBe(false);
  });

  test('ex.numeroAutorizacion es pseudo-auth BBVA (BNET) -> no cruza (no es identificador real)', () => {
    const inc = { banco: 'BBVA', referenciaNumerica: '154927272', deposito: 1000 };
    const ex  = { banco: 'BBVA', referenciaNumerica: null, numeroAutorizacion: 'BNET', deposito: 1000 };
    expect(matchPorReferencia(inc, ex)).toBe(false);
  });

  test('ambos bancos Banamex (no BBVA) con los mismos valores crudos -> la rama de cruce NO se activa', () => {
    const inc = { banco: 'Banamex', referenciaNumerica: '154927272', deposito: 1000 };
    const ex  = { banco: 'Banamex', referenciaNumerica: null, numeroAutorizacion: '154927272', deposito: 1000 };
    expect(matchPorReferencia(inc, ex)).toBe(false);
  });

  // BUG CRITICAL 1 (revisión 4R, falso positivo confirmado): la rama de cruce
  // BBVA arriba solo debe aplicar a `ex` LEGACY que nunca tuvo su propio campo
  // "Ref." real (ex.referenciaNumerica vacío). Sin ese guard, un `ex` que SÍ
  // tiene su propia referenciaNumerica real (pero DISTINTA de la de `inc`)
  // igual matcheaba si su numeroAutorizacion coincidía por casualidad con
  // inc.referenciaNumerica -- dos transacciones DISTINTAS tratadas como la misma.
  test('REGRESIÓN: ex con su propia referenciaNumerica real y DISTINTA de inc, pero ex.numeroAutorizacion coincide por casualidad con inc.referenciaNumerica -> NO debe matchear', () => {
    const inc = { banco: 'BBVA', referenciaNumerica: '154927272', deposito: 1000 };
    const ex  = { banco: 'BBVA', referenciaNumerica: '999999999', numeroAutorizacion: '154927272', deposito: 1000 };
    expect(matchPorReferencia(inc, ex)).toBe(false);
  });

  test('REGRESIÓN: en un lote con 2+ candidatos, solo el candidato con la MISMA referenciaNumerica real debe matchear; el que coincide por casualidad en numeroAutorizacion no debe colar como duplicado', () => {
    const inc = { banco: 'BBVA', referenciaNumerica: '154927272', deposito: 1000 };
    const exCorrecto = { banco: 'BBVA', referenciaNumerica: '154927272', deposito: 1000 }; // mismo movimiento real
    const exFalsoPositivo = { banco: 'BBVA', referenciaNumerica: '888888888', numeroAutorizacion: '154927272', deposito: 1000 }; // movimiento DISTINTO
    expect(matchPorReferencia(inc, exCorrecto)).toBe(true);
    expect(matchPorReferencia(inc, exFalsoPositivo)).toBe(false);
  });

  // BUG real (octubre 2026, Ambiguos de la conciliación real): "175092781" es el
  // número de TERMINAL/CONTRATO fijo de TERMINALES PUNTO DE VENTA, IDÉNTICO en
  // CADA comisión de ese terminal (confirmado contra BD: 111 documentos distintos
  // comparten ese mismo valor) — no es un identificador único de transacción,
  // aunque pase el chequeo de "suficientes dígitos" de tieneAuthReal (9 dígitos).
  // El cruce específico de arriba trataba CUALQUIER valor con suficientes dígitos
  // como real, así que dos comisiones GENUINAMENTE distintas del mismo terminal
  // (días distintos) que coinciden por casualidad en el monto exacto (centavos de
  // IVA/comisión, rango muy angosto) cruzaban como si fueran la misma transacción.
  // Mismo criterio que ya usa _sinIdentificadorReal (conciliacion-matching.pure.js)
  // para excluir estos conceptos del fallback de Capa 1f.
  test('BUG real: concepto de folio fijo BBVA (TERMINALES PUNTO DE VENTA) con el mismo monto en dos fechas distintas -> NO debe cruzar (no es la misma transacción)', () => {
    const inc = {
      banco: 'BBVA', referenciaNumerica: '175092781', deposito: null, retiro: 1.70,
      concepto: 'APLI TASA DE DES CREDITO | TERMINALES PUNTO DE VENTA Ref. 175092781',
    };
    const ex = {
      banco: 'BBVA', referenciaNumerica: null, numeroAutorizacion: '175092781', deposito: null, retiro: 1.70,
      concepto: 'IVA TASA DE DESC DEBITO / 175092781 TERMINALES PUNTO DE VENTA',
    };
    expect(matchPorReferencia(inc, ex)).toBe(false);
  });
});

describe('Integración ligera — call site de bank.service.js (~línea 907, dedup de import en vivo)', () => {
  // Documenta que el cruce BBVA agregado arriba es intencionalmente INALCANZABLE
  // en el dedup de import en vivo (bank.service.js#importFile(), Capa 1c): el
  // query a Mongo que construye los candidatos (`refConditions`, ~líneas 889-897)
  // filtra exclusivamente por `referenciaNumerica` del lado existente, y el loop
  // que lo consume tiene además un guard explícito (~línea 902:
  // `if (!existing.referenciaNumerica) continue;`). No se mockea Mongo completo
  // (no existe un harness para eso en este módulo): se replica la condición de
  // filtrado real, mismo patrón ya usado en bank.service.isBBVAPseudoAuth.test.js
  // para probar lógica inline de importFile sin extraerla a una función propia.
  function existingSeriaCandidato(existing, refNumMovs) {
    if (!existing.referenciaNumerica) return false; // Mongo $regex/igualdad nunca matchea null
    const uniqueRefNums = [...new Set(refNumMovs.map((m) => m.referenciaNumerica))];
    return uniqueRefNums.some((n) =>
      /^\d+$/.test(n)
        ? new RegExp(`^0*${n}$`).test(existing.referenciaNumerica)
        : existing.referenciaNumerica === n,
    );
  }

  test('BBVA: existente con Ref. real en numeroAutorizacion (sin referenciaNumerica) nunca es candidato del query -> comportamiento del import en vivo SIN CAMBIOS', () => {
    const incoming = { hash: 'h1', banco: 'BBVA', referenciaNumerica: '154927272', deposito: 1000 };
    const existing = { banco: 'BBVA', referenciaNumerica: null, numeroAutorizacion: '0154927272', deposito: 1000 };

    // 1. El query de Mongo (refConditions) jamás traería a `existing` como candidato.
    expect(existingSeriaCandidato(existing, [incoming])).toBe(false);

    // 2. matchPorReferencia en sí SÍ detecta el match (por diseño: beneficia a
    //    conciliacion-real.service.js, que fetchea candidatos sin este filtro
    //    de campo — ver evaluarCandidato()/conciliacion-real.service.js).
    expect(matchPorReferencia(incoming, existing)).toBe(true);
  });
});

describe('matchSoft (Capa 1d)', () => {
  test('BNET guard: mismo número BNET y sin auth real distinto -> "bnet"', () => {
    const inc  = { banco: 'BBVA', deposito: 1000, concepto: 'PAGO / BNET 0476156782 ABC' };
    const cand = { banco: 'BBVA', deposito: 1000, concepto: 'PAGO / BNET 0476156782 XYZ', saldo: 999999 };
    expect(matchSoft(inc, cand)).toBe('bnet');
  });

  test('BNET guard: mismo número BNET pero auth real distinto en ambos lados -> NO matchea por bnet (es cuenta destino)', () => {
    const inc  = { banco: 'BBVA', deposito: 1000, concepto: 'PAGO / BNET 0476156782 ABC', numeroAutorizacion: '111' };
    const cand = { banco: 'BBVA', deposito: 1000, concepto: 'PAGO / BNET 0476156782 XYZ', numeroAutorizacion: '222', saldo: 50000 };
    // Cae al chequeo de saldo; si tampoco coincide, no hay match.
    expect(matchSoft(inc, cand)).toBeNull();
  });

  test('BNET guard: mismo número BNET, auth real distinto, pero saldo SÍ coincide -> "bbva-saldo"', () => {
    const inc  = { banco: 'BBVA', deposito: 1000, concepto: 'PAGO / BNET 0476156782 ABC', numeroAutorizacion: '111', saldo: 50000 };
    const cand = { banco: 'BBVA', deposito: 1000, concepto: 'PAGO / BNET 0476156782 XYZ', numeroAutorizacion: '222', saldo: 50000 };
    expect(matchSoft(inc, cand)).toBe('bbva-saldo');
  });

  test('BNET guard: inc SIN numeroAutorizacion pero CON referenciaNumerica real (caso PDF real), cand con numeroAutorizacion real DISTINTO -> NO matchea por bnet (son transacciones distintas al mismo beneficiario)', () => {
    // Bug real diagnosticado contra un estado de cuenta BBVA real (octubre 2026):
    // "PAGO CUENTA DE TERCERO | BNET 0113353788 PAGO Ref. 0096149015/0076935026/
    // 0054980015" — 3 depósitos DISTINTOS y reales al mismo beneficiario (mismo
    // BNET), mismo monto exacto ($5,629.41), cada uno con su propio Ref. real.
    // El parser PDF (bbva.estado-cuenta.js) no extrae numeroAutorizacion para este
    // concepto (no tiene '/'): el valor real de Ref. SOLO vive en inc.referenciaNumerica.
    // El guard de arriba (authsDiffer) solo miraba inc.numeroAutorizacion — como
    // siempre era null del lado PDF, incRealAuth era SIEMPRE false y el guard nunca
    // se activaba para este par, así que las 3 transacciones distintas colisionaban
    // por el mismo BNET+monto -> "ambiguo" en la conciliación real, aunque cada una
    // ya tenía su gemelo exacto e inequívoco vía Capa 1c (matchPorReferencia, cruce
    // específico BBVA, línea.referenciaNumerica === cand.numeroAutorizacion).
    const inc  = { banco: 'BBVA', deposito: 5629.41, concepto: 'PAGO CUENTA DE TERCERO | BNET 0113353788 PAGO Ref. 0096149015', referenciaNumerica: '96149015' };
    const cand = { banco: 'BBVA', deposito: 5629.41, concepto: 'PAGO CUENTA DE TERCERO / 0076935026 BNET 0113353788 PAGO', numeroAutorizacion: '76935026', saldo: 50000 };
    expect(matchSoft(inc, cand)).toBeNull();
  });

  test('Banamex saldo=null + auth coincidente (no pseudo) -> "banamex-auth"', () => {
    const inc  = { banco: 'Banamex', deposito: 200, saldo: null, numeroAutorizacion: '777' };
    const cand = { banco: 'Banamex', deposito: 200, saldo: 123456, numeroAutorizacion: '777' };
    expect(matchSoft(inc, cand)).toBe('banamex-auth');
  });

  test('Banamex saldo=null SIN auth coincidente -> null (nunca cae al chequeo de saldo)', () => {
    const inc  = { banco: 'Banamex', deposito: 200, saldo: null, numeroAutorizacion: null };
    const cand = { banco: 'Banamex', deposito: 200, saldo: 123456, numeroAutorizacion: '777' };
    expect(matchSoft(inc, cand)).toBeNull();
  });

  test('BBVA con saldo igual (sin BNET) -> "bbva-saldo" sin importar el concepto', () => {
    const inc  = { banco: 'BBVA', deposito: 500, saldo: 10000, concepto: 'DEPOSITO CHEQUE BBVA' };
    const cand = { banco: 'BBVA', deposito: 500, saldo: 10000, concepto: 'BBV0002829120109031014' };
    expect(matchSoft(inc, cand)).toBe('bbva-saldo');
  });

  test('no-BBVA con saldo+concepto compartido (min 20, prefijo exacto) -> "concepto"', () => {
    const inc  = { banco: 'Santander', deposito: 300, saldo: 7000, concepto: 'transferencia spei recibida de juan perez 002' };
    const cand = { banco: 'Santander', deposito: 300, saldo: 7000, concepto: 'transferencia spei recibida' }; // prefijo exacto, 28 chars
    expect(matchSoft(inc, cand)).toBe('concepto');
  });

  test('saldo coincide pero concepto no comparte prefijo/sufijo (min 20) -> null', () => {
    const inc  = { banco: 'Santander', deposito: 300, saldo: 7000, concepto: 'PAGO DE NOMINA QUINCENAL EMPRESA XYZ' };
    const cand = { banco: 'Santander', deposito: 300, saldo: 7000, concepto: 'RETIRO CAJERO AUTOMATICO SUCURSAL CENTRO' };
    expect(matchSoft(inc, cand)).toBeNull();
  });

  test('importe distinto -> null sin evaluar nada más', () => {
    const inc  = { banco: 'BBVA', deposito: 100, saldo: 500 };
    const cand = { banco: 'BBVA', deposito: 999, saldo: 500 };
    expect(matchSoft(inc, cand)).toBeNull();
  });
});

describe('matchCrossDate (Capa 1e)', () => {
  test('BBVA: saldo+monto coinciden -> true sin verificar concepto', () => {
    const inc = { banco: 'BBVA', saldo: 1000, deposito: 50, concepto: 'A' };
    const ex  = { banco: 'BBVA', saldo: 1000, deposito: 50, concepto: 'B TOTALMENTE DISTINTO' };
    expect(matchCrossDate(inc, ex)).toBe(true);
  });

  test('no-BBVA: requiere concepto compartido (min 10)', () => {
    const inc = { banco: 'Banamex', saldo: 1000, deposito: 50, concepto: 'DEPOSITO EN EFECTIVO' };
    const ex  = { banco: 'Banamex', saldo: 1000, deposito: 50, concepto: 'DEPOSITO EN EFECTIVO SUCURSAL 02' };
    expect(matchCrossDate(inc, ex)).toBe(true);
  });

  test('no-BBVA sin concepto compartido -> false', () => {
    const inc = { banco: 'Banamex', saldo: 1000, deposito: 50, concepto: 'ABC' };
    const ex  = { banco: 'Banamex', saldo: 1000, deposito: 50, concepto: 'XYZ DISTINTO TOTALMENTE' };
    expect(matchCrossDate(inc, ex)).toBe(false);
  });

  test('distinto banco -> false', () => {
    const inc = { banco: 'BBVA', saldo: 1000, deposito: 50 };
    const ex  = { banco: 'Banamex', saldo: 1000, deposito: 50 };
    expect(matchCrossDate(inc, ex)).toBe(false);
  });

  test('saldo distinto -> false', () => {
    const inc = { banco: 'BBVA', saldo: 1000, deposito: 50 };
    const ex  = { banco: 'BBVA', saldo: 2000, deposito: 50 };
    expect(matchCrossDate(inc, ex)).toBe(false);
  });
});

describe('evaluarCandidato (cascade unificado 1a-1e, Fase 4)', () => {
  test('hash idéntico -> MATCH_LAYER.HASH aunque también calificaría para otra capa', () => {
    const linea = { hash: 'abc', banco: 'BBVA', numeroAutorizacion: '111', deposito: 100 };
    const cand  = { hash: 'abc', banco: 'BBVA', numeroAutorizacion: '111', deposito: 100 };
    expect(evaluarCandidato(linea, cand)).toBe(MATCH_LAYER.HASH);
  });

  test('sin hash compartido, con auth real coincidente -> MATCH_LAYER.AUTH', () => {
    const linea = { hash: 'x', banco: 'BBVA', numeroAutorizacion: '111', deposito: 100 };
    const cand  = { hash: 'y', banco: 'BBVA', numeroAutorizacion: '111', deposito: 100 };
    expect(evaluarCandidato(linea, cand)).toBe(MATCH_LAYER.AUTH);
  });

  test('auth pseudo (BNET) no habilita 1b -> cae a capas siguientes', () => {
    const linea = { hash: 'x', banco: 'BBVA', numeroAutorizacion: 'BNET', referenciaNumerica: '999', deposito: 100 };
    const cand  = { hash: 'y', banco: 'BBVA', numeroAutorizacion: 'BNET', referenciaNumerica: '999', deposito: 100 };
    expect(evaluarCandidato(linea, cand)).toBe(MATCH_LAYER.REFERENCIA);
  });

  test('sin auth, con referenciaNumerica coincidente -> MATCH_LAYER.REFERENCIA', () => {
    const linea = { hash: 'x', banco: 'Banamex', referenciaNumerica: '12345', deposito: 100 };
    const cand  = { hash: 'y', banco: 'Banamex', referenciaNumerica: '12345', deposito: 100 };
    expect(evaluarCandidato(linea, cand)).toBe(MATCH_LAYER.REFERENCIA);
  });

  test('referenciaNumerica "0" (placeholder) no habilita 1c -> cae a 1d/1e', () => {
    const linea = { hash: 'x', banco: 'BBVA', referenciaNumerica: '0', deposito: 100, saldo: 500, concepto: 'DEPOSITO EFECTIVO PRACTIC XYZ' };
    const cand  = { hash: 'y', banco: 'BBVA', referenciaNumerica: '0', deposito: 100, saldo: 500, concepto: 'DEPOSITO EFECTIVO PRACTIC ABC' };
    expect(evaluarCandidato(linea, cand)).toBe(MATCH_LAYER.SOFT);
  });

  test('sin auth ni referencia, match por saldo+concepto -> MATCH_LAYER.SOFT', () => {
    const linea = { hash: 'x', banco: 'BBVA', deposito: 100, saldo: 500 };
    const cand  = { hash: 'y', banco: 'BBVA', deposito: 100, saldo: 500 };
    expect(evaluarCandidato(linea, cand)).toBe(MATCH_LAYER.SOFT);
  });

  test('sin auth, sin referencia, sin match de saldo exacto (1d y 1e fallan por tolerancia) -> null', () => {
    const linea = { hash: 'x', banco: 'BBVA', deposito: 100, saldo: 500 };
    const cand  = { hash: 'y', banco: 'BBVA', deposito: 100, saldo: 500.5 };
    // 1d exige saldo ±0.01 exacto (500 vs 500.5 no coincide) y matchCrossDate
    // tampoco (misma tolerancia de saldo) -> termina en null, no en 1e.
    expect(evaluarCandidato(linea, cand)).toBeNull();
  });

  test('sin auth, sin referencia, saldo exacto, concepto entre 10-19 chars (falla 1d, cumple 1e) -> MATCH_LAYER.CROSS_DATE', () => {
    const linea = { hash: 'x', banco: 'Banamex', deposito: 100, saldo: 500, concepto: 'DEPOSITO EFECTIVO SUCURSAL CENTRO MX' };
    const cand  = { hash: 'y', banco: 'Banamex', deposito: 100, saldo: 500, concepto: 'DEPOSITO EFECTIVO' };
    // Concepto compartido (prefijo exacto, 17 chars): < 20 (umbral de 1d,
    // matchSoft falla) pero >= 10 (umbral de 1e, matchCrossDate pasa).
    expect(evaluarCandidato(linea, cand)).toBe(MATCH_LAYER.CROSS_DATE);
  });

  test('ningún candidato matchea -> null', () => {
    const linea = { hash: 'x', banco: 'BBVA', deposito: 100, saldo: 500 };
    const cand  = { hash: 'y', banco: 'Banamex', deposito: 999, saldo: 999 };
    expect(evaluarCandidato(linea, cand)).toBeNull();
  });
});

describe('nombreOrdenanteDeLinea / nombreOrdenanteDeCandidato / normalizarNombreOrdenante (Capa 1i)', () => {
  describe('nombreOrdenanteDeLinea', () => {
    test('banco distinto de Banamex -> null aunque el concepto matchee "REF....CAJA"', () => {
      const linea = {
        banco: 'BBVA',
        concepto: 'PAGO RECIBIDO DE REF.0000123456 PEDRO GOMEZ | CAJA 0005 AUT 04940474',
      };
      expect(nombreOrdenanteDeLinea(linea)).toBeNull();
    });

    test('formato no reconocido: "caja" en minúsculas pegado a otra palabra (sin límite de palabra) -> null', () => {
      // "cajero" contiene "caja" como substring pero `\bCAJA\b` exige que termine
      // ahí la palabra -- no matchea, a diferencia de "caja" sola (que sí matchea
      // igual que "CAJA", por el flag /i del regex).
      const linea = {
        banco: 'Banamex',
        concepto: 'PAGO RECIBIDO DE REF.0000123456 PEDRO GOMEZ | cajero 0005 AUT 04940474',
      };
      expect(nombreOrdenanteDeLinea(linea)).toBeNull();
    });

    test('formato no reconocido: falta el pipe antes de CAJA -> null', () => {
      const linea = {
        banco: 'Banamex',
        concepto: 'PAGO RECIBIDO DE REF.0000123456 PEDRO GOMEZ CAJA 0005 AUT 04940474',
      };
      expect(nombreOrdenanteDeLinea(linea)).toBeNull();
    });

    test('formato no reconocido: "CAJA" aparece ANTES de "REF." en el concepto -> null', () => {
      const linea = {
        banco: 'Banamex',
        concepto: 'PAGO RECIBIDO DE CAJA 0005 | REF.0000123456 PEDRO GOMEZ AUT 04940474',
      };
      expect(nombreOrdenanteDeLinea(linea)).toBeNull();
    });

    test('formato no reconocido: concepto sin nada de esta estructura -> null', () => {
      const linea = { banco: 'Banamex', concepto: 'DEPOSITO EN EFECTIVO SUCURSAL CENTRO' };
      expect(nombreOrdenanteDeLinea(linea)).toBeNull();
    });

    test('REGRESIÓN (fix guard numérico): token de referencia NO puramente numérico (residuo pegado sin espacio) -> null', () => {
      // Antes del fix, `\d+` cortaba en "123456" y el residuo "A7" quedaba
      // absorbido dentro del nombre capturado ("A7PEDRO GOMEZ") en vez de
      // rechazar el formato.
      const linea = {
        banco: 'Banamex',
        concepto: 'PAGO RECIBIDO DE REF.123456A7PEDRO GOMEZ | CAJA 0005 AUT 04940474',
      };
      expect(nombreOrdenanteDeLinea(linea)).toBeNull();
    });
  });

  describe('nombreOrdenanteDeCandidato', () => {
    test('con "Nombre del Emisor" presente -> se prefiere ese campo', () => {
      const cand = {
        concepto: 'Abono Interbancario | Referencia alfanumérica: 111222 | Nombre del Emisor: PEDRO GOMEZ',
      };
      expect(nombreOrdenanteDeCandidato(cand)).toBe('PEDRO GOMEZ');
    });

    test('solo "Referencia alfanumérica" presente (sin "Nombre del Emisor") -> fallback (caso real NESYU SA DE CV)', () => {
      const cand = { concepto: 'Abono Interbancario | Referencia alfanumérica: NESYU SA DE CV' };
      expect(nombreOrdenanteDeCandidato(cand)).toBe('NESYU SA DE CV');
    });

    test('ninguno de los dos campos presente -> null', () => {
      const cand = { concepto: 'Abono Interbancario | Sin más datos' };
      expect(nombreOrdenanteDeCandidato(cand)).toBeNull();
    });
  });

  describe('nombresOrdenanteDeCandidato (plural, fix real Banamex nov-2026)', () => {
    test('REGRESIÓN caso real MEZCAL BENEVA: "Nombre del Emisor" y "Referencia alfanumérica" presentes con textos DISTINTOS -> devuelve AMBOS', () => {
      const cand = {
        concepto: 'Abono Interbancario | Sucursal: 870 | Referencia Numérica: 1 | Referencia alfanumérica: PAGO BENEVA | Nombre del Emisor: MEZCAL BENEVA SA DE CV',
      };
      expect(nombresOrdenanteDeCandidato(cand)).toEqual(['MEZCAL BENEVA SA DE CV', 'PAGO BENEVA']);
    });

    test('REGRESIÓN caso real VICTOR MANUEL,HERNANDEZ/SANTIA: la línea del banco capturaba "Referencia alfanumérica", no "Nombre del Emisor"', () => {
      const cand = {
        concepto: 'Abono Interbancario | Sucursal: 519 | Referencia Numérica: 3919 | Referencia alfanumérica: CCO011113663 | Nombre del Emisor: VICTOR MANUEL,HERNANDEZ/SANTIA',
      };
      expect(nombresOrdenanteDeCandidato(cand)).toEqual(['VICTOR MANUEL,HERNANDEZ/SANTIA', 'CCO011113663']);
    });

    test('solo "Nombre del Emisor" presente -> array de 1 elemento', () => {
      const cand = { concepto: 'Abono Interbancario | Nombre del Emisor: PEDRO GOMEZ' };
      expect(nombresOrdenanteDeCandidato(cand)).toEqual(['PEDRO GOMEZ']);
    });

    test('mismo texto en los 2 campos -> no duplica', () => {
      const cand = {
        concepto: 'Abono Interbancario | Referencia alfanumérica: NESYU SA DE CV | Nombre del Emisor: NESYU SA DE CV',
      };
      expect(nombresOrdenanteDeCandidato(cand)).toEqual(['NESYU SA DE CV']);
    });

    test('ninguno de los dos campos presente -> array vacío', () => {
      const cand = { concepto: 'Abono Interbancario | Sin más datos' };
      expect(nombresOrdenanteDeCandidato(cand)).toEqual([]);
    });
  });

  describe('normalizarNombreOrdenante', () => {
    test('resultado normalizado de exactamente 3 caracteres -> null (bajo el umbral mínimo)', () => {
      expect(normalizarNombreOrdenante('ABC')).toBeNull();
    });

    test('resultado normalizado de exactamente 4 caracteres -> se acepta (umbral mínimo)', () => {
      expect(normalizarNombreOrdenante('ABCD')).toBe('ABCD');
    });
  });
});
