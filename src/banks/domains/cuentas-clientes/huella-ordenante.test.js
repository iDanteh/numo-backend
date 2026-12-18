'use strict';

// Formatos de concepto de cada banco (datos inventados, misma forma que los reales).
const { extraerHuella, huellasDe, mismoCliente, palabraBusqueda } = require('./huella-ordenante');

test('BBVA pago de tercero: cuenta BNET de 10 dígitos', () => {
  expect(extraerHuella('BBVA', 'PAGO CUENTA DE TERCERO / 0012345678 BNET 0123456789 A0260300001'))
    .toEqual({ tipo: 'cuenta', valor: '0123456789', clave: 'BBVA-CTA:0123456789' });
});

// 2026-12-14: BBVA Net Cash — la referencia BNTC es de la empresa que paga.
test('BBVA Net Cash: referencia BNTC; OpenPay (OPENMX) sin huella', () => {
  expect(extraerHuella('BBVA', 'DEPOSITO DE TERCERO / REFBNTC00357405 PANIFICADORA BMRCASH'))
    .toEqual({ tipo: 'netcash', valor: 'BNTC00357405', clave: 'NETCASH:BNTC00357405' });
  expect(extraerHuella('BBVA', 'DEPOSITO DE TERCERO / REFBNTC00439509 PAGO OPENMX WWVSS95T1 7877CO4BBMRCASH')).toBeNull();
});

test('Santander SPEI: CLABE de 18 dígitos al final', () => {
  expect(extraerHuella('Santander', 'ABONO TRANSFERENCIA SPEI | pago material                            002180000000000001'))
    .toEqual({ tipo: 'clabe', valor: '002180000000000001', clave: 'CLABE:002180000000000001' });
});

test('Banamex: nombre del emisor normalizado (comas, diagonales, acentos)', () => {
  expect(extraerHuella('Banamex', 'Abono Interbancario | Sucursal: 870 | Referencia Numérica: 100001 | Nombre del Emisor: JUAN PÉREZ,LÓPEZ/RUIZ | Institucion: x'))
    .toEqual({ tipo: 'emisor', valor: 'JUAN PEREZ LOPEZ RUIZ', clave: 'EMISOR:JUAN PEREZ LOPEZ RUIZ' });
});

// 2026-12-14: SPEI de BBVA → rastro débil por banco de origen + referencia + concepto.
test('BBVA SPEI: banco de origen + referencia + concepto', () => {
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOAZTECA / 0155450025 127 0310145pag de material'))
    .toEqual({ tipo: 'referencia', valor: 'AZTECA 0310145 PAG DE MATERIAL', clave: 'SPEI:AZTECA 0310145 PAG DE MATERIAL' });
  // La autorización (10 dígitos) cambia en cada SPEI; la huella no.
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOBANORTE / 0148343761 072 0000001MATERIAL ELECTRICO').clave)
    .toBe(extraerHuella('BBVA', 'SPEI RECIBIDOBANORTE / 0148343758 072 0000001MATERIAL ELECTRICO').clave);
  // La referencia es la fecha del SPEI (BANORTE 0AAMMDD, BANAMEX 0DDMMAA): la comparten todos ese día.
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOBANORTE / 0164678724 072 0261002pago de material')).toBeNull();
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOBANAMEX / 0147469079 002 0121226Pago fact AO 5735')).toBeNull();
  // Referencia trivial sin concepto, o plataformas: sin huella.
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOBANORTE / 0148343761 072 0000001PAGO')).toBeNull();
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOCITI MEXICO / 0154348895 124 0430729STRIPE')).toBeNull();
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOMercado Pago / 0142490134 722 1429709MERCADO*PAGO')).toBeNull();
});

test('sin huella: Santander ENLACE, Azteca, efectivo', () => {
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

describe('venta sugerida: qué cuenta por cobrar cuadra con el depósito', () => {
  const { _mejorCoincidencia } = require('./cuentas-clientes.service');
  const cta = (id, total, saldo) => ({ id, total, saldo });

  test('primero el saldo exacto (±5 centavos)', () => {
    const r = _mejorCoincidencia([cta('A', 5000, 1200.03), cta('B', 1200, 1200)], 1200);
    expect(r.tipo).toBe('saldo');
    expect(r.cuentas.map(c => c.id)).toEqual(['A']);
    expect(r.alternativas).toBe(1);
  });

  test('si no, el total exacto', () => {
    const r = _mejorCoincidencia([cta('A', 900, 300), cta('B', 5000, 5000)], 900);
    expect([r.tipo, r.cuentas[0].id]).toEqual(['total', 'A']);
  });

  test('si no, la suma de 2 a 4 saldos (la de menos facturas)', () => {
    const r = _mejorCoincidencia([cta('A', 100, 100), cta('B', 250.5, 250.5), cta('C', 400, 400), cta('D', 999, 999)], 750.5);
    expect(r.tipo).toBe('suma');
    expect(r.cuentas.map(c => c.id).sort()).toEqual(['A', 'B', 'C']);
  });

  test('ninguna cuadra', () => {
    expect(_mejorCoincidencia([cta('A', 3349.74, 3349.74), cta('B', 15167.16, 15167.16)], 3513.76).tipo).toBeNull();
  });
});

describe('aproximadas: sin coincidencia exacta, siempre las 3 más cercanas', () => {
  const { _mejorCoincidencia } = require('./cuentas-clientes.service');
  const cta = (id, saldo) => ({ id, total: saldo, saldo });

  test('ordena por cercanía y da la diferencia', () => {
    const r = _mejorCoincidencia([cta('A', 3349.74), cta('B', 15167.16), cta('C', 3600)], 3513.76);
    expect(r.tipo).toBeNull();
    // 2026-12-14: sin tope — la lejana (B) también entra, al final.
    expect(r.aproximadas.map(a => [a.cuenta.id, a.dif])).toEqual([['C', -86.24], ['A', 164.02], ['B', -11653.4]]);
  });

  test('aunque estén lejos se sugieren (máx. 3, las más cercanas primero; sin saldo no)', () => {
    const r = _mejorCoincidencia([cta('A', 300), cta('B', 47000), cta('C', 20000), cta('D', 0), cta('E', 1200)], 50000);
    expect(r.aproximadas.map(a => a.cuenta.id)).toEqual(['B', 'C', 'E']);
  });

  test('con coincidencia exacta no hay aproximadas', () => {
    expect(_mejorCoincidencia([cta('A', 100)], 100).aproximadas).toBeUndefined();
  });
});

test('depósito ya ligado en parte: lo aplicado y lo que resta', () => {
  const { _yaLigado } = require('./cuentas-clientes.service');
  expect(_yaLigado({ deposito: 19989.58, erpLinks: [{ serie: 'B0', folioExterno: '261101949', saldoPagado: 19982.62 }] }))
    .toEqual({ facturas: ['B0-261101949'], detalle: [{ erpId: null, remision: 'B0-261101949', total: null, liquidaCon: 19982.62 }],
      aplicado: 19982.62, resta: 6.96, variacion: true, sobranteDe: null });
  // Sobrante grande: no es variación, es algo por aplicar.
  expect(_yaLigado({ deposito: 195671.48, erpLinks: [{ serie: 'B0', folioExterno: '1', saldoPagado: 194162.97, total: 194162.97 }] }).variacion).toBe(false);
  expect(_yaLigado({ deposito: 100, erpLinks: [] })).toBeNull();
});

test('banco de origen aunque no haya cuenta', () => {
  const { bancoOrigen } = require('./huella-ordenante');
  expect(bancoOrigen('BBVA', 'SPEI RECIBIDOBANCOPPEL / 0119253737 137 0912260Transf. a tubos')).toBe('BANCOPPEL');
  expect(bancoOrigen('BBVA', 'SPEI RECIBIDOMercado Pago / 0125759573 722 8552332MERCADO*PAGO')).toBe('MERCADO PAGO');
  expect(bancoOrigen('Banamex', 'Abono | Nombre del Emisor: JUAN | Institución Emisora: BANCOPPEL')).toBe('BANCOPPEL');
  expect(bancoOrigen('Santander', 'ABONO TRANSFERENCIA SPEI | x   137180000000000001')).toBe('BANCOPPEL');
  expect(bancoOrigen('Azteca', 'MERCADO*PAGO')).toBe('MERCADO PAGO');
  expect(bancoOrigen('Azteca', 'Pago Alan')).toBeNull();
  expect(bancoOrigen('Banamex', 'x | Institución Emisora: Mercado Pago W')).toBe('MERCADO PAGO');
});

test('pronto pago: saldo con descuento, coincidencia y liquidación (pagos vs bonificación)', () => {
  const { _descuentoDeCuenta, _liquidacionDeCuenta, _mejorCoincidencia } = require('./cuentas-clientes.service');
  const raw = { SaldoActual: 1467.47, SaldoActualCalculado: 1408.77, Descuentos: [{ Porcentaje: 4, NombrePolitica: '4%' }] };
  const d = _descuentoDeCuenta(raw);
  expect(d).toEqual({ saldo: 1408.77, monto: 58.7, porcentaje: 4, politica: '4%' });
  // Pagada: SaldoActualCalculado negativo no es descuento vigente
  expect(_descuentoDeCuenta({ SaldoActual: 0, SaldoActualCalculado: -89.09 })).toBeNull();
  const m = _mejorCoincidencia([{ id: 'x', saldo: 1467.47, total: 1467.47, conDescuento: d }], 1408.77);
  expect(m.tipo).toBe('descuento');
  expect(_liquidacionDeCuenta({ Total: 2320, SaldoActual: 0, Movimientos: [
    { Serie: 'A0', Total: 2320 }, { Serie: 'ABO', Total: -2227.2 }, { Serie: 'RET', SerieOrigen: 'BON', Total: -92.8 }] }))
    .toEqual({ total: 2320, pagos: 2227.2, bonificaciones: 92.8, otros: 0, saldo: 0 });
});

test('folios en el concepto: 9 dígitos con año y mes, con o sin serie; cotizaciones de 6 no', () => {
  const { extraerFolios } = require('./huella-ordenante');
  expect(extraerFolios('Abono | Concepto del Pago: 260912926 | Nombre del Emisor: X')).toEqual([{ serie: null, folio: '260912926' }]);
  expect(extraerFolios('SPEI RECIBIDOBANORTE / 0116430517 072 0261208A0261202542')).toEqual([{ serie: 'A0', folio: '261202542' }]);
  expect(extraerFolios('pago facts 260608436 608256')).toEqual([{ serie: null, folio: '260608436' }]);
  expect(extraerFolios('COT D0 427479')).toEqual([]);
  expect(extraerFolios('SPEI RECIBIDOBANORTE / 0194823518 072 0051226C0 433321')).toEqual([]);
  expect(extraerFolios('Referencia Numérica: 2707260 | 0119253737')).toEqual([]);
});

test('emisor de Banamex contra el catálogo (cortado a 30 caracteres, nombre al revés)', () => {
  const { coincideEmisor, palabrasEmisor } = require('./huella-ordenante');
  expect(coincideEmisor('ALTA TECNOLOGIA EN EQUIPO MEDI', 'ALTA TECNOLOGIA EN EQUIPO MEDICO ISAGEI')).toBe(true);
  expect(coincideEmisor('PEREZ GOMEZ ANA LUISA', 'ANA LUISA PEREZ GOMEZ')).toBe(true);
  expect(coincideEmisor('ANA LUISA,PEREZ/GOMEZ', 'ANA LUISA PEREZ GOMEZ')).toBe(true);
  expect(coincideEmisor('TEXTILES DEL NORTE SA DE', 'TEXTILES DEL SUR')).toBe(false);
  expect(coincideEmisor('ORLANDO FLORES FLORES', 'ORLANDO FLORES HERNANDEZ')).toBe(false);
  expect(coincideEmisor('DELFINO CASTELLANOS CASTELLANO', 'DELFINO JESUS ORDAZ CASTELLANOS')).toBe(false);
  expect(coincideEmisor('DELFINO CASTELLANOS CASTELLANO', 'DELFINO CASTELLANOS CASTELLANOS')).toBe(true);
  expect(palabrasEmisor('ALTA TECNOLOGIA EN EQUIPO MEDI')).toEqual(['TECNOLOGIA', 'EQUIPO']);
});

test('catálogo: RFC válido y sin genéricos', () => {
  const { _rfc } = require('./catalogo-clientes.service');
  expect(_rfc(' sadj8103094h2 ')).toBe('SADJ8103094H2');
  expect(_rfc('XAXX010101000')).toBeNull();
  expect(_rfc('123')).toBeNull();
});

test('clase del no identificado: variación, otros, plataforma, efectivo, cliente', () => {
  const { clasificar } = require('./cuentas-clientes.service');
  expect(clasificar({ concepto: 'x', deposito: 4945.14, yaLigado: { variacion: true, resta: 3.31 } }).clase).toBe('variacion');
  expect(clasificar({ concepto: 'INTERESES GANADOS', deposito: 40.19 })).toEqual({ clase: 'otros', claseDetalle: 'Intereses del banco' });
  expect(clasificar({ concepto: 'ABONO TRANSFERENCIA SPEI | PRUEBA', deposito: 0.01 }).clase).toBe('otros');
  expect(clasificar({ concepto: 'Envio', deposito: 0.16 }).claseDetalle).toBe('Centavos');
  expect(clasificar({ concepto: 'SPEI RECIBIDOCITI MEXICO / 0118820581 124 9520891SHOPIFY', deposito: 11785.82 })).toEqual({ clase: 'plataforma', claseDetalle: 'Shopify' });
  // AMEX y Mercado Pago regresan a "de cliente" (2026-12-11); solo Shopify / Stripe son plataforma.
  expect(clasificar({ concepto: 'VENTA NAL. AMEX / 145092169 145092169', deposito: 2474.18 }).clase).toBe('cliente');
  expect(clasificar({ concepto: 'MERCADO*PAGO', deposito: 306.17 }).clase).toBe('cliente');
  expect(clasificar({ concepto: 'SPEI RECIBIDOSANTANDER / 0193484934 014 5011283STRIPE', deposito: 270.38 })).toEqual({ clase: 'plataforma', claseDetalle: 'Stripe' });
  expect(clasificar({ concepto: 'Abono | Nombre del Emisor: JUAN PEREZ | Institución Emisora: Mercado Pago W', deposito: 3681 }).clase).toBe('cliente');
  expect(clasificar({ concepto: 'Depósito de efectivo | Sucursal: 913', deposito: 50000, candidatos: [] })).toEqual({ clase: 'efectivo', claseDetalle: 'Ventanilla' });
  expect(clasificar({ concepto: 'SPEI RECIBIDOBANORTE / 0164678724 072 0261002pago', deposito: 11564.23 }).clase).toBe('cliente');
});

test('catálogo: nombres que no identifican a nadie', () => {
  const { _nombreInvalido } = require('./catalogo-clientes.service');
  for (const n of ['0 0', 'X X', 'CC C', '. .', 'X XX XX', 'AA']) expect(_nombreInvalido(n)).toBe(true);
  for (const n of ['SR JESUS', 'JOSE MANUEL GARCIA', 'ALTURATH']) expect(_nombreInvalido(n)).toBe(false);
});

test('hora de cálculo: la más reciente por fecha, no por texto', () => {
  const { _masReciente } = require('./cuentas-clientes.service');
  const r = _masReciente([new Date('2026-12-10T23:15:40Z'), null, new Date('2026-12-11T18:26:41Z'), '2026-12-09T10:00:00Z']);
  expect(r.toISOString()).toBe('2026-12-11T18:26:41.000Z');
  expect(_masReciente([null, undefined])).toBeNull();
});

// 2026-12-14: los cálculos de antes (sin ventas sugeridas ni posible anticipo) se rehacen de día con lo guardado.
test('_ventaVieja: solo el cálculo que no cuadró y no trae sugeridas, anticipo ni aviso', () => {
  const { _ventaVieja } = require('./cuentas-clientes.service');
  expect(_ventaVieja({ tipo: null, aproximadas: [] })).toBe(true);
  expect(_ventaVieja({ tipo: null })).toBe(true);
  expect(_ventaVieja(null)).toBe(false);
  expect(_ventaVieja({ tipo: 'saldo', aproximadas: [] })).toBe(false);
  expect(_ventaVieja({ tipo: null, aproximadas: [{ dif: 1 }] })).toBe(false);
  expect(_ventaVieja({ tipo: null, aproximadas: [], sinPendientes: true })).toBe(false);
  expect(_ventaVieja({ tipo: null, aproximadas: [], advertencia: 'Kore no respondió' })).toBe(false);
});

// 2026-12-14: folio corto "AO 5735" (letra O en vez de cero, solo la terminación).
test('extraerFoliosCortos: serie con O o 0 y 3 a 5 dígitos', () => {
  const { extraerFoliosCortos } = require('./huella-ordenante');
  expect(extraerFoliosCortos('SPEI RECIBIDOBANAMEX / 0147469079 002 0121226Pago fact AO 5735')).toEqual([{ serie: 'A0', terminacion: '5735' }]);
  expect(extraerFoliosCortos('pago factura B0-123')).toEqual([{ serie: 'B0', terminacion: '123' }]);
  expect(extraerFoliosCortos('PAGO A0261205735')).toEqual([]); // folio completo: lo toma extraerFolios
  expect(extraerFoliosCortos('PAGO MATERIAL 12')).toEqual([]);
  // Varias de la misma serie (BBVA 064915).
  expect(extraerFoliosCortos('SPEI RECIBIDOBANAMEX / 0140810098 002 0111226Pago fact AO 5706 5728'))
    .toEqual([{ serie: 'A0', terminacion: '5706' }, { serie: 'A0', terminacion: '5728' }]);
  expect(extraerFoliosCortos('fact A0 5706, 5728 y 5730').map(x => x.terminacion)).toEqual(['5706', '5728', '5730']);
});

// 2026-12-14: dos cuentas pagadas cada una con su pronto pago (A0-261205706 + A0-261205728 = 5,712.24).
test('_mejorCoincidencia: suma de varias cuentas con descuento de pronto pago', () => {
  const { _mejorCoincidencia } = require('./cuentas-clientes.service');
  const c = (r, saldo, desc) => ({ id: r, remision: r, factura: r, total: saldo, saldo, conDescuento: desc ? { saldo: desc, porcentaje: 4.96 } : null });
  const r = _mejorCoincidencia([c('A0-261205706', 2779.79, 2641.91), c('A0-261205728', 3230.57, 3070.33), c('A0-261207159', 6731.26, 6397.39)], 5712.24);
  expect(r.tipo).toBe('descuento');
  expect(r.cuentas.map(x => x.factura).sort()).toEqual(['A0-261205706', 'A0-261205728']);
  expect(r.cuentas[0].saldo).toBeGreaterThan(2700); // se devuelven las cuentas originales (saldo sin descuento)
});

// 2026-12-14: "Pago dif AO 4312" $73.10 = saldo con pronto pago $72.39 (saldo $498.04) → dif 0.71.
test('_mejorCoincidencia: la venta sugerida compara también contra el saldo con pronto pago', () => {
  const { _mejorCoincidencia } = require('./cuentas-clientes.service');
  const r = _mejorCoincidencia([{ id: '1', remision: 'A0-261201381', factura: 'A0-261204312', total: 8581.6, saldo: 498.04, conDescuento: { saldo: 72.39, porcentaje: 4.96 } }], 73.1);
  expect(r.tipo).toBeNull();
  expect(r.aproximadas[0]).toMatchObject({ dif: 0.71, porDescuento: true });
});

// 2026-12-14: "PAGO VARIAS FACT" GAS MILENIUM $33,439.73 = 8 remisiones.
test('_mejorCoincidencia: suma de hasta 8 cuentas, la de menos cuentas primero', () => {
  const { _mejorCoincidencia } = require('./cuentas-clientes.service');
  const c = (r, saldo) => ({ id: r, remision: r, factura: r, total: saldo, saldo, conDescuento: null });
  const cs = [c('386', 8150.97), c('377', 1454.01), c('266', 2751.36), c('751', 2556.42), c('750', 1269.54), c('748', 212.14), c('703', 11762.28),
    c('689', 5210.59), c('688', 3117.31), c('687', 3667.39), c('686', 2336.69), c('685', 927.93), c('676', 4228.78), c('646', 1269.54),
    c('645', 2174.48), c('644', 2573.9), c('381', 4133.03), c('201', 8085.69), c('200', 7181.33), c('031', 2811.17)];
  const r = _mejorCoincidencia(cs, 33439.73);
  expect(r.tipo).toBe('suma');
  expect(Math.round(r.cuentas.reduce((s, x) => s + x.saldo, 0) * 100) / 100).toBe(33439.73);
  expect(r.alternativas).toBeGreaterThanOrEqual(0);
  // Con 2 que cuadran no busca de más.
  expect(_mejorCoincidencia([c('a', 100), c('b', 200), c('c', 50), c('d', 250)], 300).cuentas).toHaveLength(2);
});

// 2026-12-14: con 3+ cuentas no entran las creadas después del depósito (sumas por casualidad).
test('_mejorCoincidencia: sumas de 3+ cuentas solo con cuentas que ya existían al depositar', () => {
  const { _mejorCoincidencia } = require('./cuentas-clientes.service');
  const c = (r, saldo, fecha) => ({ id: r, remision: r, factura: r, total: saldo, saldo, fecha, conDescuento: null });
  const cs = [c('a', 100, '2026-11-20'), c('b', 200, '2026-11-21'), c('x', 300, '2026-12-05')];
  expect(_mejorCoincidencia(cs, 600, { fechaDeposito: '2026-11-28T12:00:00Z' }).tipo).toBeNull();
  expect(_mejorCoincidencia(cs, 600, { fechaDeposito: '2026-12-06T12:00:00Z' }).tipo).toBe('suma');
});

// 2026-12-14: BBVA "TRANSFER BBVA <n> L / <clave> <cuenta 10> <RFC> <texto>" (063439 MINI ABASTOS).
test('extraerHuella: TRANSFER BBVA trae la cuenta que paga', () => {
  const { extraerHuella } = require('./huella-ordenante');
  expect(extraerHuella('BBVA', 'TRANSFER BBVA 00742112 L / 29 0142953528 MAB0101138L5 FACTURAS VARIAS'))
    .toEqual({ tipo: 'cuenta', valor: '0142953528', clave: 'BBVA-CTA:0142953528' });
  expect(extraerHuella('BBVA', 'TRANSFER BBVA 00742112 L / NC 0142953528 PAGO').valor).toBe('0142953528');
  expect(extraerHuella('Santander', 'TRANSFER BBVA 00742112 L / 29 0142953528 X')).toBeNull();
});

// 2026-12-15: BanCoppel pone la fecha + un dígito como referencia; queda el texto si distingue a alguien.
test('BBVA SPEI con referencia-fecha: rastro por banco de origen + texto distintivo', () => {
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOBANCOPPEL / 0165044898 137 1512260Material Vicaf'))
    .toEqual({ tipo: 'referencia', valor: 'BANCOPPEL MATERIAL VICAF', clave: 'SPEI:BANCOPPEL MATERIAL VICAF' });
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOBANCOPPEL / 0137221441 137 2711261Material VICAF').clave).toBe('SPEI:BANCOPPEL MATERIAL VICAF');
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOBANCOPPEL / 0137221441 137 2711261pago de material')).toBeNull();
  expect(extraerHuella('BBVA', 'SPEI RECIBIDOBANORTE / 0164678724 072 0261002pago de material')).toBeNull();
});

// 2026-12-15: BBVA "SITC… / <número> <NOMBRE> PROMO…" (transferencias en lote de GRUPO CHILI GUAJILI).
test('BBVA SITC: nombre del ordenante', () => {
  const h = extraerHuella('BBVA', 'SITC2C1 / 540739606357750 GRUPO CHILI GUAJILI S A PROMO2182246');
  expect(h).toEqual({ tipo: 'ordenante', valor: 'GRUPO CHILI GUAJILI S A PROMO2182246', clave: 'ORDENANTE:GRUPO CHILI GUAJILI S A PROMO2182246' });
  expect(extraerHuella('BBVA', 'SITC2CAR4 / 532690367368060 GRUPO CHILI GUAJILI S A PROMO2182246').clave).toBe(h.clave);
});

test('estado de cuenta en PDF: CLABE de quien pagó cuando el concepto no la trae', () => {
  const spei = 'SPEI RECIBIDOBANORTE / 0164678724 072 0261002pago de material';
  // BBVA trae la CLABE con "00" adelante (20 dígitos)
  expect(extraerHuella('BBVA', spei, { nombre: 'JOSE LUIS MARTINEZ DOLORES', cuenta: '00072610011679023252' }))
    .toEqual({ tipo: 'clabe', valor: '072610011679023252', clave: 'CLABE:072610011679023252', dePdf: true });
  // Sin PDF sigue igual (la referencia que es fecha no da huella)
  expect(extraerHuella('BBVA', spei)).toBeNull();
  // Si el concepto ya trae cuenta / emisor, se queda la del concepto
  expect(extraerHuella('BBVA', 'PAGO CUENTA DE TERCERO / 0012345 BNET 0479381945 PAGO', { cuenta: '012610001090310145' }).clave).toBe('BBVA-CTA:0479381945');
  // Cuenta Azteca de 14 dígitos; cuentas raras no
  expect(extraerHuella('Azteca', 'Envio', { cuenta: '58241389897484' }).clave).toBe('CLABE:58241389897484');
  expect(extraerHuella('Azteca', 'Envio', { cuenta: '1234' })).toBeNull();
});

test('huellasDe: la referencia SPEI se conserva junto a la CLABE del PDF', () => {
  const c = 'SPEI RECIBIDOBANORTE / 0164678724 072 0123456pago';
  const hs = huellasDe('BBVA', c, { cuenta: '00072610011679023252' }).map(h => h.clave);
  expect(hs[0]).toBe('CLABE:072610011679023252');
  expect(hs).toContain(extraerHuella('BBVA', c).clave);
  expect(huellasDe('BBVA', c).map(h => h.clave)).toEqual([extraerHuella('BBVA', c).clave]);
});

test('_mejorCoincidencia: pronto pago a todas, también a las vencidas (FERREMAT GARCIA BBVA 065849)', () => {
  const { _mejorCoincidencia } = require('./cuentas-clientes.service');
  const c = (f, saldo, fecha, conDesc = true) => ({ id: f, remision: f, factura: f, total: saldo, saldo, fecha,
    conDescuento: conDesc ? { saldo: Math.round(saldo * 96) / 100, monto: Math.round(saldo * 4) / 100, porcentaje: 4, politica: null } : null });
  const cs = [
    c('13400', 1261.18, '2026-11-26'), c('12634', 2196.26, '2026-11-24'), c('10271', 7608.63, '2026-11-20'),
    c('06943', 1454.36, '2026-11-16'), c('05171', 507.13, '2026-11-13'), c('02718', 4842.11, '2026-11-09'),
    c('02406', 22873.09, '2026-11-07'), c('02404', 1402.73, '2026-11-07'), c('02383', 44802.2, '2026-11-07'),
    c('14269', 1353.56, '2026-10-28'), c('12435', 7798.09, '2026-10-25', false), c('12255', 1774.09, '2026-10-24', false),
  ];
  const r = _mejorCoincidencia(cs, 89339.77, { fechaDeposito: '2026-12-16T12:00:00Z' });
  expect(r.tipo).toBe('descuento_vencido');
  expect(r.cuentas.map(x => x.factura).sort()).toEqual(['02383', '02404', '02406', '02718', '05171', '06943', '10271', '12255', '12435']);
  expect(r.cuentas.filter(x => x.conDescuento.vencido).map(x => x.factura).sort()).toEqual(['12255', '12435']);
  expect(r.cuentas.find(x => x.factura === '12435').conDescuento.saldo).toBe(7486.17);
  // Sin ninguna cuenta con pronto pago vigente no se sabe el %: no se inventa.
  expect(_mejorCoincidencia(cs.map(x => ({ ...x, conDescuento: null })), 89339.77).tipo).toBeNull();
});
