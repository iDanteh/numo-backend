'use strict';

// bank-ids.test.js — Fase 3 (PR3a, refactor puro) de "Conciliación Bancaria
// contra Estado de Cuenta Real" (sdd/conciliacion-bancaria-estado-cuenta-real).
//
// Extrae VERBATIM las guardas de No. de Autorización/Referencia que ya vivían
// inline en bank.parser.js#parseBBVA hacia derivarIdsBBVA(concepto), para que
// el futuro parser de PDF (Fase 3c, bbva.estado-cuenta.js) pueda reusarlas sin
// duplicar lógica. Cero cambio de comportamiento — ver bank.parser.test.js
// para la paridad end-to-end vía parseBankFile.

const {
  derivarIdsBBVA, derivarIdsBanamex, derivarIdsSantander, normalizeAuthNum,
} = require('./bank-ids');

describe('derivarIdsBBVA', () => {
  test('extrae numeroAutorizacion del primer token numérico tras el "/"', () => {
    const { numeroAutorizacion } = derivarIdsBBVA('SPEI RECIBIDOBANAMEX / 1234567 002 xyz');
    expect(numeroAutorizacion).toBe('1234567');
  });

  test('token compuesto sin espacio "04711358/7607235" toma solo la parte numérica inicial', () => {
    const { numeroAutorizacion } = derivarIdsBBVA('PAGO X / 04711358/7607235');
    expect(numeroAutorizacion).toBe('04711358');
  });

  test('fallback "CH-{numero}" cuando no hay "/" en el concepto', () => {
    const { numeroAutorizacion } = derivarIdsBBVA('CH-0003264 0109031014');
    expect(numeroAutorizacion).toBe('3264');
  });

  test('guard cuenta/terminal enmascarada ("******1014"): numeroAutorizacion sale null', () => {
    const { numeroAutorizacion } = derivarIdsBBVA(
      'DEPOSITO EFECTIVO PRACTIC / ******1014 MATELECTRICO 4908 FOLIO:0097',
    );
    expect(numeroAutorizacion).toBeNull();
  });

  test('guard FUNDACION BBVA MEXIC (débito periódico): numeroAutorizacion sale null', () => {
    const { numeroAutorizacion } = derivarIdsBBVA(
      'FUNDACION BBVA MEXIC08323 / FBB921214 9F3 0000034984CCO011113663',
    );
    expect(numeroAutorizacion).toBeNull();
  });

  test('guard TERMINALES PUNTO DE VENTA (comisiones/IVA/ventas TPV): numeroAutorizacion sale null', () => {
    const { numeroAutorizacion } = derivarIdsBBVA(
      'IVA TASA DE DESC CREDITO / 175092773 TERMINALES PUNTO DE VENTA',
    );
    expect(numeroAutorizacion).toBeNull();
  });

  test('guard SICOCO (comisiones mensuales de servicio): numeroAutorizacion sale null', () => {
    const { numeroAutorizacion } = derivarIdsBBVA(
      'COM SERV BBVA NET CAS / 00500224 SICOCO NOV 2026',
    );
    expect(numeroAutorizacion).toBeNull();
  });

  test('guard TARJETAS BANCARIAS / CONTRATO RECEPCION TARJETAS (contrato TPV): numeroAutorizacion sale null', () => {
    const { numeroAutorizacion: a } = derivarIdsBBVA(
      'PENA BAJA FACTURACION / 005092781 TARJETAS BANCARIAS (TPV) MES ANTERIOR',
    );
    const { numeroAutorizacion: b } = derivarIdsBBVA(
      'CONTRATACI-AFI COMER FIS / 005092781 CONTRATO RECEPCION TARJETAS BANCARIAS',
    );
    expect(a).toBeNull();
    expect(b).toBeNull();
  });

  test('guard PAGINA N / M (boilerplate de pie de página en salto de página): numeroAutorizacion sale null', () => {
    // Diagnóstico real (Conciliacion-BBVA-2026-10-NoMatcheados.xlsx, octubre 2026):
    // bbva.estado-cuenta.js concatena el texto de pie de página "Estado de Cuenta |
    // CENTRALIZADORA DEBITO EMPR C I | PAGINA N / 244 | No. Cuenta... | No. Cliente..."
    // al concepto de la primera línea de cada página nueva. El '/' de "PAGINA N / 244"
    // es el ÚNICO '/' del concepto en estos casos, así que la extracción genérica de
    // arriba capturaba "244" (total de páginas del documento, fijo para TODO el
    // estado de cuenta) como si fuera un número de autorización real — 22 depósitos
    // en efectivo distintos (cada uno primera línea de una página nueva) quedaban con
    // el mismo numeroAutorizacion="244" idéntico, bloqueando Capa 1f
    // (conciliacion-matching.pure.js) para todos ellos.
    const { numeroAutorizacion } = derivarIdsBBVA(
      'DEPOSITO EN EFECTIVO | Ref. 297677 | Estado de Cuenta | CENTRALIZADORA DEBITO EMPR C I | PAGINA 11 / 244 | No. Cuenta 0109031014 | No. Cliente B7022027',
    );
    expect(numeroAutorizacion).toBeNull();
  });

  test('guard PAGINA N / M no anula un numeroAutorizacion real que aparece ANTES en el concepto', () => {
    // El guard compara el valor YA EXTRAÍDO contra el denominador de "PAGINA N / M",
    // no la sola presencia del texto — si el primer '/' del concepto es uno real
    // (auth genuina antes del bloque de pie de página), el guard no debe tocarlo.
    const { numeroAutorizacion } = derivarIdsBBVA(
      'SPEI RECIBIDO / 1234567 PAGINA 11 / 244 Estado de Cuenta',
    );
    expect(numeroAutorizacion).toBe('1234567');
  });

  test('referenciaNumerica: clave de rastreo SPEI tras "COMPENSACION DE" (MORA SPEI NORMABANXICO)', () => {
    const { referenciaNumerica } = derivarIdsBBVA(
      'MORA SPEI NORMABANXICO / COMPENSACION DE 8846APR1202605085280762645',
    );
    expect(referenciaNumerica).toBe('8846APR1202605085280762645');
  });

  test('referenciaNumerica: folio real del depósito en efectivo ("FOLIO:nnnn")', () => {
    const { referenciaNumerica } = derivarIdsBBVA(
      'DEPOSITO EFECTIVO PRACTIC / ******1014 MATELECTRICO 4908 FOLIO:0097',
    );
    expect(referenciaNumerica).toBe('0097');
  });

  test('sin "/" ni patrones conocidos: ambos salen null', () => {
    const { numeroAutorizacion, referenciaNumerica } = derivarIdsBBVA('INTERESES GANADOS');
    expect(numeroAutorizacion).toBeNull();
    expect(referenciaNumerica).toBeNull();
  });
});

describe('normalizeAuthNum', () => {
  test('elimina ceros a la izquierda', () => {
    expect(normalizeAuthNum('00199480')).toBe('199480');
  });

  test('elimina apóstrofe inicial de texto de Excel', () => {
    expect(normalizeAuthNum("'000000337041")).toBe('337041');
  });

  test('null/undefined/cadena vacía retornan null', () => {
    expect(normalizeAuthNum(null)).toBeNull();
    expect(normalizeAuthNum(undefined)).toBeNull();
    expect(normalizeAuthNum('')).toBeNull();
  });

  test('valor alfanumérico sin ceros iniciales queda igual', () => {
    expect(normalizeAuthNum('FBB921214')).toBe('FBB921214');
  });
});

describe('derivarIdsBanamex', () => {
  test('extrae numeroAutorizacion de "CAJA nnnn AUT nnnnnnnn"', () => {
    const { numeroAutorizacion } = derivarIdsBanamex(
      '01 OCT PAGO RECIBIDO DE AZTECA POR ORDEN DE RAMIREZ CRUZ RENATA | CTA.ORDENANTE 127630013083574233 REF.7469717 | CAJA 0078 AUT 04940474',
    );
    expect(numeroAutorizacion).toBe('4940474');
  });

  test('AUT todo-ceros normaliza a null (caso más frecuente en la muestra real: 1599/1762)', () => {
    const { numeroAutorizacion } = derivarIdsBanamex(
      'PAGO RECIBIDO DE BANORTE | CAJA 0078 AUT 00000000',
    );
    expect(numeroAutorizacion).toBeNull();
  });

  test('extrae referenciaNumerica de "REF.nnnnnnn" (numérico)', () => {
    const { referenciaNumerica } = derivarIdsBanamex(
      'PAGO RECIBIDO DE BANORTE | CTA.ORDENANTE 072610005607841166 REF.0260930 | CAJA 0078 AUT 00000000',
    );
    expect(referenciaNumerica).toBe('260930');
  });

  test('REF. todo-ceros normaliza a null', () => {
    const { referenciaNumerica } = derivarIdsBanamex(
      'PAGO RECIBIDO | REF.0000000000 EMPRESA | CAJA 0078 AUT 00000000',
    );
    expect(referenciaNumerica).toBeNull();
  });

  test('REF. no numérico (nunca observado en la muestra real, pero defensivo) -> null', () => {
    const { referenciaNumerica } = derivarIdsBanamex(
      'ALGUN CONCEPTO | REF.COMP SPEI | CAJA 0078 AUT 00000000',
    );
    expect(referenciaNumerica).toBeNull();
  });

  test('sin "CAJA/AUT" ni "REF." en el concepto: ambos salen null', () => {
    const { numeroAutorizacion, referenciaNumerica } = derivarIdsBanamex('INTERESES GANADOS');
    expect(numeroAutorizacion).toBeNull();
    expect(referenciaNumerica).toBeNull();
  });
});

// Regresión (bug real confirmado 2026-12 contra Mongo real, sep-2026): con la
// prioridad invertida (CLAVE DE RASTREO antes que FOLIO), 65/90 líneas "Solo
// banco" no matcheaban porque el import legado siempre guarda el FOLIO como
// numeroAutorizacion, nunca la CLAVE DE RASTREO. Ver comentario de cabecera
// de derivarIdsSantander (bank-ids.js) para el detalle completo.
describe('derivarIdsSantander', () => {
  test('FOLIO gana sobre CLAVE DE RASTREO cuando ambos están presentes (caso real SPEI)', () => {
    const { numeroAutorizacion } = derivarIdsSantander(
      'FOLIO:6976118 | ABONO TRANSFERENCIA SPEI HORA 12:24:27 | RECIBIDO DE BANORTE | '
      + 'CLAVE DE RASTREO 38432P04202609025726504084 | REF 0260902',
    );
    expect(numeroAutorizacion).toBe('6976118');
  });

  test('FOLIO con ceros a la izquierda normaliza igual que el valor guardado en Numo', () => {
    const { numeroAutorizacion } = derivarIdsSantander(
      'FOLIO:0257159 | ABONO TRANSFERENCIA SPEI HORA 15:48:55 | CLAVE DE RASTREO 085900787770324564 | REF 20926',
    );
    expect(numeroAutorizacion).toBe('257159');
  });

  test('sin CLAVE DE RASTREO (transferencia ENLACE): usa el FOLIO igual', () => {
    const { numeroAutorizacion } = derivarIdsSantander('FOLIO:5958470 | ABONO TRANSFERENCIA ENLACE 67542');
    expect(numeroAutorizacion).toBe('5958470');
  });

  test('FOLIO todo-ceros normaliza a null, cae a CLAVE DE RASTREO si existe', () => {
    const { numeroAutorizacion } = derivarIdsSantander(
      'FOLIO:0000000 | ABONO TRANSFERENCIA SPEI | CLAVE DE RASTREO 7875APR1202608035611089563 | REF 20926',
    );
    expect(numeroAutorizacion).toBe('7875APR1202608035611089563');
  });
});
