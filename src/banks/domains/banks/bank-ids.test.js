'use strict';

// bank-ids.test.js — Fase 3 (PR3a, refactor puro) de "Conciliación Bancaria
// contra Estado de Cuenta Real" (sdd/conciliacion-bancaria-estado-cuenta-real).
//
// Extrae VERBATIM las guardas de No. de Autorización/Referencia que ya vivían
// inline en bank.parser.js#parseBBVA hacia derivarIdsBBVA(concepto), para que
// el futuro parser de PDF (Fase 3c, bbva.estado-cuenta.js) pueda reusarlas sin
// duplicar lógica. Cero cambio de comportamiento — ver bank.parser.test.js
// para la paridad end-to-end vía parseBankFile.

const { derivarIdsBBVA, normalizeAuthNum } = require('./bank-ids');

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
