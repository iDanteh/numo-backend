'use strict';

jest.mock('../cfdi-mapping/mostrador.service', () => ({ formaDeNombre: n => (/dep[oó]sito/i.test(n) ? 'depositoEfectivo' : /transfer/i.test(n) ? 'transferencia' : /efectivo/i.test(n) ? 'efectivo' : 'otras') }));

const { separarFormas } = require('./reportes-por-facturar.formas-deposito');
const { armarSecciones, formaPagoDe } = require('./reportes-por-facturar.secciones');
const { filasResumen } = require('./reportes-por-facturar.resumen');

const ab = (movimiento, importe, forma, saldo = 0, extra = {}) => ({ fecha: '2026-09-30T18:00:00.000Z', movimiento, importe, forma, saldo, idNumo: null, ...extra });
const h = (remision, ...abonos) => ({ remision, abonos, saldo: 0, saldadaEl: '2026-09-30T18:00:00.000Z' });
const dep = (idNumo, importe, historialAbonos, extra = {}) => ({
  fecha: '2026-09-29T00:00:00.000Z', descripcion: 'SPEI', importe, aplicado: importe, banco: 'BBVA', idNumo, cliente: 'ABRAHAM',
  remisiones: historialAbonos.map(x => x.remision), historialAbonos, formasPago: { transferencia: 13000, efectivo: 5586.72 }, ...extra,
});
const caso = () => dep('049722', 13000, [
  h('A0-260802533', ab('ABO-473', 12213.93, 'TRANSFERENCIA', 508.91), ab('RET-369', 508.91, 'DE BON-318866')),
  h('A0-260802551', ab('ABO-471', 684.59, 'TRANSFERENCIA', 28.52), ab('RET-371', 28.52, 'DE BON-318868')),
  h('A0-260803088', ab('ABO-472', 101.48, 'TRANSFERENCIA', 5823.74), ab('CPF-279', 5586.72, 'EFECTIVO', 237.02), ab('RET-370', 237.02, 'DE BON-318867')),
]);
const separar = (...ds) => separarFormas([ds], { conEfectivo: true })[0];
const caja = filas => filas.filter(f => f.efectivoDeVenta);

describe('separarFormas', () => {
  test('caso 049722: el depósito es solo transferencia y el efectivo de caja va aparte', () => {
    const [d, e, ...resto] = separar(caso());
    expect(resto).toEqual([]);
    expect(d).toMatchObject({ importe: 13000, formasPago: { transferencia: 13000 } });
    expect(e).toMatchObject({ importe: 5586.72, formasPago: { efectivo: 5586.72 }, remisiones: ['A0-260803088'], idNumo: 'S/R', cliente: 'ABRAHAM' });
  });

  test('Kore trae la referencia del banco en vez del folio de Numo, esté o no en el concepto', () => {
    for (const descripcion of ['SPEI RECIBIDOBANCOPPEL / 0140204436 137', 'SPEI']) {
      const d = { ...caso(), descripcion };
      d.historialAbonos = d.historialAbonos.map(x => ({ ...x, abonos: x.abonos.map(a => (a.forma === 'TRANSFERENCIA' ? { ...a, idNumo: '140204436' } : a)) }));
      expect(separar(d).map(f => f.formasPago)).toEqual([{ transferencia: 13000 }, { efectivo: 5586.72 }]);
    }
  });

  test('una venta con dos depósitos lleva su efectivo una sola vez, aunque estén en secciones distintas', () => {
    const hs = [h('A0-1', ab('ABO-1', 100, 'TRANSFERENCIA'), ab('ABO-2', 200, 'TRANSFERENCIA'), ab('CPF-1', 50, 'EFECTIVO'))];
    const [a, b] = separarFormas([[dep('1', 100, hs)], [dep('2', 200, hs)]], { conEfectivo: true });
    expect(caja([...a, ...b]).map(f => f.importe)).toEqual([50]);
  });

  test('un depósito registrado como efectivo en Kore con su ID NUMO no se repite como caja', () => {
    const filas = separar(dep('7', 300, [h('A0-1', ab('ABO-1', 300, 'EFECTIVO', 0, { idNumo: '7' }), ab('ABO-2', 90, 'EFECTIVO', 0, { idNumo: '8' }))]));
    expect(filas).toHaveLength(1);
    expect(filas[0].formasPago).toEqual({ abonos: 300 });
  });

  test('sin poder saber de quién es cada movimiento, se queda como estaba', () => {
    const noSuma = dep('9', 5000, [h('A0-1', ab('ABO-1', 10, 'TRANSFERENCIA'), ab('CPF-1', 20, 'EFECTIVO'))]);
    const juntas = dep('9', 5000, [h('A0-1', ab('CBT-1', 5000, 'EFECTIVO + TRANSFERENCIA'))]);
    const sinHistorial = { ...dep('9', 5000, []), remisiones: ['A0-1'] };
    for (const d of [noSuma, juntas, sinHistorial]) expect(separar(d)).toEqual([d]);
  });

  test('un cobro con dos formas se separa con las formas de la venta', () => {
    const filas = separar(dep('2', 3000, [h('A0-1', ab('CPF-1', 3465, 'EFECTIVO + TRANSFERENCIA'))], { formasPago: { efectivo: 465, transferencia: 3000 } }));
    expect(filas.map(f => f.formasPago)).toEqual([{ transferencia: 3000 }, { efectivo: 465 }]);
  });

  test('dos depósitos que Kore registró en un solo cobro', () => {
    const hs = [h('A0-1', ab('CPF-1', 19800, 'DEPOSITO EN EFECTIVO'), ab('CPF-2', 1500, 'TRANSFERENCIA'))];
    expect(separar(dep('1', 3300, hs), dep('2', 16500, hs), dep('3', 1500, hs)).map(f => f.formasPago))
      .toEqual([{ depositoEfectivo: 3300 }, { depositoEfectivo: 16500 }, { transferencia: 1500 }]);
  });

  test('un cobro cancelado no cuenta y un cargo resta del efectivo', () => {
    const filas = separar(dep('1', 100, [h('A0-1', ab('ABO-1', 100, 'TRANSFERENCIA'), ab('CPF-1', 50, 'EFECTIVO'), ab('CPF-1', -50, 'EFECTIVO'), ab('CPF-2', 80, 'EFECTIVO'), ab('APA-1', -30, null), ab('RET-1', 20, 'DE BON-1'), ab('ABO-9', -20, 'DE BON-1'))]));
    expect(caja(filas).map(f => f.importe)).toEqual([50]);
  });

  test('no repite el efectivo si la venta ya tiene su renglón de Kore; sin conEfectivo no lo agrega', () => {
    const sr = { importe: 5586.72, idNumo: 'S/R', deKore: true, remisiones: ['A0-260803088'], formasPago: { efectivo: 5586.72 } };
    expect(caja(separar(caso(), sr))).toEqual([]);
    expect(separarFormas([[caso()]])[0]).toHaveLength(1);
  });
});

test('Resumen por facturar: 03 $13,000, 01 $5,586.72 y el total de la venta una sola vez', () => {
  const s = armarSecciones({ depositosPendientesFactura: [caso()] }, () => null, { fechaFin: '2026-12-28' });
  const filas = filasResumen(s, formaPagoDe);
  expect(filas.map(f => [f.forma, f.importe, f.abonosAnteriores, f.totalVenta, f.estatus]).sort())
    .toEqual([['01', 5586.72, 0, null, 'SALDADA'], ['03', 13000, 0, 19361.17, 'SALDADA']]);
  expect(s.mostrador[0].bloques[0]).toMatchObject({ total: 18586.72, formas: { efectivo: 5586.72, transferencia: 13000 } });
});

test('Resumen: el efectivo solo trae su cobro; el historial completo sale una vez, en el depósito', () => {
  const d = caso();
  const filas = filasResumen(armarSecciones({ depositosPendientesFactura: [d] }), formaPagoDe);
  const [efectivo, banco] = ['01', '03'].map(c => filas.find(f => f.forma === c));
  expect(efectivo.movimientos.map(m => [m.tipo, m.importe])).toEqual([['PAGO INICIAL', 5586.72]]);
  expect(banco.movimientos).toHaveLength(d.historialAbonos.flatMap(x => x.abonos).length);
});

test('Resumen: efectivo y abono en caja, cada renglón con el suyo y sin el cobro cancelado', () => {
  const d = dep('1', 100, [h('A0-1', ab('ABO-1', 100, 'TRANSFERENCIA'), ab('CPF-1', 50, 'EFECTIVO'), ab('RAB-1', -50, 'EFECTIVO'), ab('CPF-2', 50, 'EFECTIVO'), ab('ABO-2', 30, 'EFECTIVO'))]);
  const filas = filasResumen(armarSecciones({ depositosPendientesFactura: [d] }), formaPagoDe).filter(f => f.forma === '01');
  expect(filas.map(f => [f.importe, f.movimientos.map(m => m.movimiento)]).sort()).toEqual([[30, ['ABO-2']], [50, ['CPF-2']]]);
});

test('el pago de otro depósito del reporte no se suma como abono anterior', () => {
  const hs = [h('A0-1', { ...ab('ABO-1', 100, 'TRANSFERENCIA'), fecha: '2026-09-01T18:00:00.000Z' }, ab('ABO-2', 200, 'TRANSFERENCIA'))];
  const filas = filasResumen(armarSecciones({ depositosPendientesFactura: [dep('1', 100, hs), dep('2', 200, hs)] }), formaPagoDe);
  expect(filas.reduce((s, f) => s + f.importe + f.abonosAnteriores, 0)).toBe(300);
});

test('un cobro cancelado de días antes no cuenta como abono anterior', () => {
  const antes = { fecha: '2026-09-01T18:00:00.000Z' };
  const d = dep('1', 100, [h('A0-1', { ...ab('CPF-1', 70, 'EFECTIVO'), ...antes }, { ...ab('RAB-1', -70, 'EFECTIVO'), ...antes }, ab('ABO-1', 100, 'TRANSFERENCIA'))]);
  const filas = filasResumen(armarSecciones({ depositosPendientesFactura: [d] }), formaPagoDe);
  expect(filas.map(f => [f.importe, f.abonosAnteriores])).toEqual([[100, 0]]);
});

test('efectivo cobrado antes del depósito: en su renglón, no además como abono anterior', () => {
  const d = dep('1', 100, [h('A0-1', { ...ab('CPF-1', 50, 'EFECTIVO'), fecha: '2026-09-01T18:00:00.000Z' }, ab('ABO-1', 100, 'TRANSFERENCIA'))]);
  const filas = filasResumen(armarSecciones({ depositosPendientesFactura: [d] }), formaPagoDe);
  expect(filas.reduce((s, f) => s + f.importe + f.abonosAnteriores, 0)).toBe(150);
});
