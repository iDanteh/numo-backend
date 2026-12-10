'use strict';

// Formatos de concepto de cada banco (datos inventados, misma forma que los reales).
const { extraerHuella, mismoCliente, palabraBusqueda } = require('./huella-ordenante');

test('BBVA pago de tercero: cuenta BNET de 10 dígitos', () => {
  expect(extraerHuella('BBVA', 'PAGO CUENTA DE TERCERO / 0012345678 BNET 0123456789 A0260300001'))
    .toEqual({ tipo: 'cuenta', valor: '0123456789', clave: 'BBVA-CTA:0123456789' });
});

test('Santander SPEI: CLABE de 18 dígitos al final', () => {
  expect(extraerHuella('Santander', 'ABONO TRANSFERENCIA SPEI | pago material                            002180000000000001'))
    .toEqual({ tipo: 'clabe', valor: '002180000000000001', clave: 'CLABE:002180000000000001' });
});

test('Banamex: nombre del emisor normalizado (comas, diagonales, acentos)', () => {
  expect(extraerHuella('Banamex', 'Abono Interbancario | Sucursal: 870 | Referencia Numérica: 100001 | Nombre del Emisor: JUAN PÉREZ,LÓPEZ/RUIZ | Institucion: x'))
    .toEqual({ tipo: 'emisor', valor: 'JUAN PEREZ LOPEZ RUIZ', clave: 'EMISOR:JUAN PEREZ LOPEZ RUIZ' });
});

test('sin huella: SPEI BBVA, Santander ENLACE, Azteca, efectivo', () => {
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOBANORTE / 0110000001 072 0260330Material')).toBeNull();
  expect(extraerHuella('Santander', 'ABONO TRANSFERENCIA ENLACE | pago material')).toBeNull();
  expect(extraerHuella('Azteca', 'Transf. a comercializadora')).toBeNull();
  expect(extraerHuella('Santander', 'DEPOSITO EN EFECTIVO')).toBeNull();
  expect(extraerHuella('Banamex', 'ABONO INTERBANCARIO | Concepto del Pago: PAGO PROVEEDOR | Referencia numérica: D INT 0000001')).toBeNull();
});

test('mismoCliente: ignora régimen y exige todas las palabras del nombre corto', () => {
  expect(mismoCliente('CONSTRUCTORA EJEMPLO SA DE CV', 'CONSTRUCTORA EJEMPLO')).toBe(true);
  expect(mismoCliente('CONSTRUCTORA EJEMPLO', 'CONSTRUCTORA OTRA')).toBe(false);
  expect(mismoCliente('MUNICIPIO DE SAN EJEMPLO  ', 'Municipio de San Ejemplo')).toBe(true);
});

test('palabraBusqueda: la palabra más distintiva (la más larga)', () => {
  expect(palabraBusqueda('CONSTRUCTORA EJEMPLO SA DE CV')).toBe('CONSTRUCTORA');
  expect(palabraBusqueda('EDIFICACIONES XY')).toBe('EDIFICACIONES');
});

test('participación: el habitual es el que tiene 80 % o más de los pagos de la cuenta', () => {
  const { _marcarParticipacion } = require('./cuentas-clientes.service');
  const cl = _marcarParticipacion([{ rfc: 'B', depositos: 1 }, { rfc: 'A', depositos: 9 }]);
  expect(cl.map(c => [c.rfc, c.participacion, c.principal])).toEqual([['A', 90, true], ['B', 10, false]]);
  const parejo = _marcarParticipacion([{ rfc: 'A', depositos: 2 }, { rfc: 'B', depositos: 2 }]);
  expect(parejo.every(c => !c.principal)).toBe(true);
  expect(_marcarParticipacion([{ rfc: 'A', depositos: 1 }])[0].principal).toBe(true);
});
