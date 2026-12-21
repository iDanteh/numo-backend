'use strict';

// Conciliación real → Cuentas y clientes (2026-12-18): quién pagó, leído del concepto del estado de
// cuenta real (textos tal como los arma el lector de PDF de BBVA / Banamex, octubre 2026).
const { ordenanteDeConcepto } = require('./estado-cuenta-real.sync');

describe('ordenanteDeConcepto', () => {
  test('BBVA SPEI recibido: nombre al final y CLABE de 20 dígitos', () => {
    expect(ordenanteDeConcepto('BBVA', 'SPEI RECIBIDOBANORTE | 0261001Boca del monte Ref. 0154341791 072 | 00072610013570246990 | 3843CP04202610015836790896 | NAOMI PACHECO RESENDIZ'))
      .toEqual({ nombre: 'NAOMI PACHECO RESENDIZ', cuenta: '00072610013570246990' });
  });

  test('BBVA: ignora el encabezado de página pegado en medio del concepto', () => {
    expect(ordenanteDeConcepto('BBVA', 'SPEI RECIBIDOBANORTE | 3389108BN NTS034257 SQ 6482 Ref. 0154927272 072 | Estado de Cuenta | CENTRALIZADORA DEBITO EMPR C I | PAGINA 3 / 244 | No. Cuenta 0109031014 | No. Cliente B7022027 | 00072580008983521790 | 42644264202610015837153269 | NET PAY SAPI DE CV'))
      .toEqual({ nombre: 'NET PAY SAPI DE CV', cuenta: '00072580008983521790' });
  });

  test('BBVA: SPEI de STP sin nombre ni CLABE → null; otros depósitos no se leen', () => {
    expect(ordenanteDeConcepto('BBVA', 'SPEI RECIBIDOSTP | 1234567 Ref. 0100382192 646')).toBeNull();
    expect(ordenanteDeConcepto('BBVA', 'PAGO CUENTA DE TERCERO / 0097064014 BNET 0195218861')).toBeNull();
  });

  test('Banamex: nombre partido en dos renglones y cuenta del ordenante', () => {
    expect(ordenanteDeConcepto('Banamex', 'PAGO RECIBIDO DE BANCOPPEL POR | ORDEN DE URIEL MENDOZA | HERNANDEZ CTA.ORDENANTE | 137610104681562757 REF.0110260 | Transf. a TUBOS RASTREO: | 50112757TRANSBPI71276663 | CAJA 0078 AUT 00000000'))
      .toEqual({ nombre: 'URIEL MENDOZA HERNANDEZ', cuenta: '137610104681562757' });
  });

  test('Banamex: sin nombre del ordenante → null; CLABE en ceros no sirve', () => {
    expect(ordenanteDeConcepto('Banamex', 'PAGO RECIBIDO DE BBVA MEXICO | POR ORDEN DE CTA.ORDENANTE | 000000000000000000 REF.1905689 | RASTREO: | VOS-05002610190000205689')).toBeNull();
    expect(ordenanteDeConcepto('Banamex', 'PAGO RECIBIDO DE BBVA MEXICO | POR ORDEN DE JUAN PEREZ | CTA.ORDENANTE | 000000000000000000 REF.1'))
      .toEqual({ nombre: 'JUAN PEREZ', cuenta: null });
  });

  test('Otros bancos o concepto vacío → null', () => {
    expect(ordenanteDeConcepto('Santander', 'SPEI RECIBIDO | X | JUAN PEREZ')).toBeNull();
    expect(ordenanteDeConcepto('BBVA', '')).toBeNull();
  });
});
