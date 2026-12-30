'use strict';

jest.mock('./FichaEfectivo.model', () => ({ find: jest.fn(), findOneAndUpdate: jest.fn() }));
jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));

const FichaEfectivo = require('./FichaEfectivo.model');
const BankMovement = require('../banks/BankMovement.model');
const { foliosDelCampo, enVentana, resumir, listar, conciliar, deshacerConciliacion } = require('./reportes-por-facturar.fichas-depositos');

const consulta = docs => {
  const q = { sort: () => q, limit: () => q, select: () => q, lean: async () => docs };
  return q;
};

// Datos reales de producción (18-dic-2026): fichas CEDIS 12004 / 12007 / 12012.
const F12004 = { _id: 'f4', folio: 12004, anio: 2026, sucursal: 'CEDIS', centroCostoId: 1, fechaInicio: '2026-12-15', fechaFin: '2026-12-15', estado: 'vigente', totales: { totalEntregar: 426225.58 }, createdAt: '2026-12-16T23:14:20Z' };
const F12007 = { _id: 'f7', folio: 12007, anio: 2026, sucursal: 'CEDIS', centroCostoId: 1, fechaInicio: '2026-12-16', fechaFin: '2026-12-16', estado: 'vigente', totales: { totalEntregar: 403025.27 }, createdAt: '2026-12-17T17:46:14Z' };
const F12012 = { _id: 'f12', folio: 12012, anio: 2026, sucursal: 'CEDIS', centroCostoId: 1, fechaInicio: '2026-12-17', fechaFin: '2026-12-17', estado: 'vigente', totales: { totalEntregar: 563074.53 }, createdAt: '2026-12-18T16:28:59Z' };
const mv = (id, ficha, fecha, deposito, retiro = null, extra = {}) => ({ _id: id, banco: 'BBVA', fecha: `${fecha}T12:00:00Z`, folio: id, concepto: retiro ? 'CHEQUE PAGADO' : 'DEPOSITO EN EFECTIVO', deposito, retiro, status: 'identificado', ficha, fichaNombre: 'jorgecruz', ...extra });
const MOVS = [
  mv('065426', '12004', '2026-12-15', 17815.01), mv('065639', '12004', '2026-12-16', 1145.26), mv('065640', '12004', '2026-12-16', 10813.67),
  mv('065641', '12004', '2026-12-16', 276.75), mv('065642', '12004', '2026-12-16', 68031.35), mv('065643', '12004', '2026-12-16', 119732.97),
  mv('066095', '12007', '2026-12-17', 203025.27, null, { banco: 'Santander' }), mv('065894', '12007', '2026-12-17', 161391.08), mv('065895', '12007', '2026-12-17', 4336.07),
  mv('065896', '12007', '2026-12-17', 1583.77), mv('065897', '12007', '2026-12-17', 5936.42), mv('065898', '12007', '2026-12-17', 26752.66),
  mv('066187', '12012', '2026-12-18', 17002.83), mv('066188', '12012', '2026-12-18', 1218.05), mv('066189', '12012', '2026-12-18', 113356.9),
  mv('066190', '12012', '2026-12-18', 118422.22), mv('066274', '12012', '2026-12-18', 6174.89), mv('066275', '12012', '2026-12-18', 221067.23),
  mv('066265', '12012', '2026-12-18', null, 28067.85), mv('066267', '12012', '2026-12-18', null, 24863.83),
  mv('066269', '12012', '2026-12-18', null, 3150), mv('066272', '12012', '2026-12-18', null, 29751),
];

describe('foliosDelCampo', () => {
  test('lee uno o varios folios de ficha (MM + 3 dígitos)', () => {
    expect(foliosDelCampo('12004')).toEqual([12004]);
    expect(foliosDelCampo(' 12004 / 12007 ')).toEqual([12004, 12007]);
    expect(foliosDelCampo('Ficha 01015')).toEqual([1015]);
  });
  test('ignora números que no son folio (mes 13+, más dígitos, vacío)', () => {
    expect(foliosDelCampo('13004')).toEqual([]);
    expect(foliosDelCampo('120045')).toEqual([]);
    expect(foliosDelCampo(null)).toEqual([]);
  });
});

describe('enVentana', () => {
  test('acepta del inicio −3 días al fin +45 días; rechaza el mismo folio de otro año', () => {
    expect(enVentana(F12004, '2026-12-16T12:00:00Z')).toBe(true);
    expect(enVentana(F12004, '2026-12-12T12:00:00Z')).toBe(true);
    expect(enVentana(F12004, '2027-01-28T12:00:00Z')).toBe(true);
    expect(enVentana(F12004, '2027-12-16T12:00:00Z')).toBe(false);
    expect(enVentana(F12004, '2026-12-01T12:00:00Z')).toBe(false);
  });
});

describe('resumir', () => {
  test('12012: depósitos + cheques pagados cubren la ficha (dif −0.27 → cuadra)', () => {
    const r = resumir(F12012, MOVS.filter(m => m.ficha === '12012').map(m => ({ ...m, como: 'campo' })));
    expect(r.sumaDepositos).toBe(477242.12);
    expect(r.sumaCargos).toBe(85832.68);
    expect(r.diferencia).toBe(-0.27);
    expect(r.cuadre).toBe('cuadra');
    expect([r.numDepositos, r.numCargos]).toEqual([6, 4]);
  });
  test('sin movimientos → sin', () => {
    expect(resumir(F12004, []).cuadre).toBe('sin');
  });
});

describe('listar', () => {
  beforeEach(() => {
    FichaEfectivo.find.mockReset();
    BankMovement.find.mockReset();
  });

  test('las 3 fichas CEDIS con sus depósitos: 12004 falta, 12007 cuadra, 12012 cuadra', async () => {
    const sinDeps = { ...F12004, _id: 'fx', folio: 12020, fechaInicio: '2026-12-18', fechaFin: '2026-12-18', createdAt: '2026-12-19T10:00:00Z' };
    FichaEfectivo.find.mockReturnValue(consulta([F12012, F12007, F12004, sinDeps]));
    BankMovement.find
      .mockReturnValueOnce(consulta(MOVS))   // por campo Ficha
      .mockReturnValueOnce(consulta([]));    // ligados
    const r = await listar({ rfc: 'X', estado: 'vigente' });
    expect(r.total).toBe(3);
    expect(r.conteo).toMatchObject({ con: 3, sin: 1, cuadra: 2, falta: 1, sobra: 0 });
    const by = Object.fromEntries(r.items.map(i => [i.folio, i]));
    expect(by[12004]).toMatchObject({ numDepositos: 6, sumaDepositos: 217815.01, diferencia: 208410.57, cuadre: 'falta' });
    expect(by[12007]).toMatchObject({ numDepositos: 6, sumaDepositos: 403025.27, diferencia: 0, cuadre: 'cuadra' });
    expect(by[12012]).toMatchObject({ numDepositos: 6, numCargos: 4, cuadre: 'cuadra' });
    expect(by[12004].depositos.every(d => d.como === 'campo')).toBe(true);
  });

  test('relación sin depósitos y búsqueda por folio del depósito', async () => {
    const sinDeps = { ...F12004, _id: 'fx', folio: 12020, fechaInicio: '2026-12-18', fechaFin: '2026-12-18', createdAt: '2026-12-19T10:00:00Z' };
    FichaEfectivo.find.mockReturnValue(consulta([F12007, F12004, sinDeps]));
    BankMovement.find.mockReturnValueOnce(consulta(MOVS)).mockReturnValueOnce(consulta([]));
    const sin = await listar({ rfc: 'X', relacion: 'sin' });
    expect(sin.items.map(i => i.folio)).toEqual([12020]);

    FichaEfectivo.find.mockReturnValue(consulta([F12007, F12004]));
    BankMovement.find.mockReturnValueOnce(consulta(MOVS)).mockReturnValueOnce(consulta([]));
    const dep = await listar({ rfc: 'X', q: '065639' });
    expect(dep.items.map(i => i.folio)).toEqual([12004]);
  });

  test('ligado con "Ficha de efectivo +" y además con el folio escrito → ambos (sin duplicar)', async () => {
    const m = mv('070001', '12007', '2026-12-17', 100, null, { fichaEfectivoLinks: [{ fichaEfectivoId: 'f7' }] });
    const solo = mv('070002', null, '2026-12-17', 50, null, { fichaEfectivoLinks: [{ fichaEfectivoId: 'f7' }] });
    FichaEfectivo.find.mockReturnValue(consulta([F12007]));
    BankMovement.find.mockReturnValueOnce(consulta([m])).mockReturnValueOnce(consulta([m, solo]));
    const r = await listar({ rfc: 'X' });
    expect(r.items[0].depositos.map(d => [d.folio, d.como])).toEqual([['070001', 'ambos'], ['070002', 'ligado']]);
  });
});

test('resumir: el efectivo con factura cancelada sale aparte aunque la ficha cuadre (2026-12-28)', () => {
  const { resumir } = require('./reportes-por-facturar.fichas-depositos');
  const r = resumir({ _id: '1', folio: 12003, totales: { totalEntregar: 100, facturaCancelada: 11684.49 } }, [{ deposito: 100, fecha: '2026-12-14', folio: '1' }]);
  expect(r).toMatchObject({ cuadre: 'cuadra', diferencia: 0, facturaCancelada: 11684.49 });
});

describe('deFicha: depósitos de una ficha al darle Ver (2026-12-29)', () => {
  const { deFicha } = require('./reportes-por-facturar.fichas-depositos');
  test('12007: trae los movimientos de sus dos bancos', async () => {
    BankMovement.find.mockReturnValueOnce(consulta(MOVS.filter(m => m.ficha === '12007'))).mockReturnValueOnce(consulta([]));
    const r = await deFicha(F12007);
    expect(r.id).toBe('f7');
    expect(r.numDepositos).toBe(6);
    expect(new Set(r.depositos.map(d => d.banco))).toEqual(new Set(['BBVA', 'Santander']));
    expect(r.cuadre).toBe('cuadra');
  });
  test('folio de enero: 1015 se busca también como "01015"', async () => {
    const ene = { ...F12007, _id: 'e1', folio: 1015, fechaInicio: '2027-01-15', fechaFin: '2027-01-15' };
    BankMovement.find.mockClear();
    BankMovement.find.mockReturnValueOnce(consulta([mv('9', '01015', '2027-01-16', 10)])).mockReturnValueOnce(consulta([]));
    const r = await deFicha(ene);
    const rx = BankMovement.find.mock.calls[0][0].ficha;
    expect(rx.test('01015')).toBe(true);
    expect(rx.test('11015')).toBe(false);
    expect(r.numDepositos).toBe(1);
  });
});

describe('conciliación manual del faltante (2026-12-30)', () => {
  const con = (cm, ficha = F12004) => ({ ...ficha, conciliacionManual: cm });
  const suyos = () => MOVS.filter(m => m.ficha === '12004').map(m => ({ ...m, como: 'campo' }));
  const FALTA = 208410.57; // 426,225.58 − 217,815.01
  const usuario = { _id: 'u1', nombre: 'cristian' };
  let guardado;
  beforeEach(() => {
    BankMovement.find.mockReset().mockImplementation(f => consulta(f.ficha ? MOVS.filter(m => m.ficha === '12004') : []));
    FichaEfectivo.findOneAndUpdate.mockReset().mockImplementation((filtro, cambio) => {
      guardado = { filtro, cambio };
      return { lean: async () => ({ ...F12004, ...cambio.$set, conciliacionHistorial: [cambio.$push.conciliacionHistorial] }) };
    });
  });

  test('aceptada la diferencia queda manual; si la ficha o los depósitos cambian deja de valer', () => {
    expect(resumir(F12004, suyos())).toMatchObject({ diferencia: FALTA, cuadre: 'falta', conciliacionVencida: false });
    expect(resumir(con({ diferencia: FALTA }), suyos())).toMatchObject({ diferencia: FALTA, cuadre: 'manual', conciliacionVencida: false });
    expect(resumir(con({ diferencia: FALTA - 500 }), suyos())).toMatchObject({ cuadre: 'falta', conciliacionVencida: true });
    expect(resumir(con({ diferencia: FALTA }), []).cuadre).toBe('sin');
  });

  test('si después cuadra con sus depósitos, dice cuadra', () => {
    const movs = [...suyos(), { ...mv('1', '12004', '2026-12-17', FALTA), como: 'campo' }];
    expect(resumir(con({ diferencia: FALTA }), movs)).toMatchObject({ cuadre: 'cuadra', conciliacionVencida: false });
  });

  test('conciliar guarda motivo, quién y la diferencia, y no toca los totales', async () => {
    const r = await conciliar({ ficha: F12004, motivo: '  Caja lo depositó en enero ', diferencia: FALTA }, usuario);
    expect(r).toMatchObject({ cuadre: 'manual', total: 426225.58, diferencia: FALTA });
    expect(guardado.cambio.$set.conciliacionManual).toMatchObject({ motivo: 'Caja lo depositó en enero', diferencia: FALTA, por: { id: 'u1', nombre: 'cristian' } });
    expect(Object.keys(guardado.cambio.$set)).toEqual(['conciliacionManual']);
    expect(guardado.cambio.$push.conciliacionHistorial.accion).toBe('conciliar');
    expect(guardado.filtro).toMatchObject({ estado: 'vigente', 'totales.totalEntregar': 426225.58 });
  });

  test('no concilia sin motivo, cancelada, con otra diferencia, ya conciliada o sin depósitos', async () => {
    const ok = { ficha: F12004, motivo: 'motivo bueno', diferencia: FALTA };
    await expect(conciliar({ ...ok, motivo: ' a ' }, usuario)).rejects.toThrow(/motivo/);
    await expect(conciliar({ ...ok, ficha: { ...F12004, estado: 'cancelada' } }, usuario)).rejects.toThrow(/cancelada/);
    await expect(conciliar({ ...ok, diferencia: FALTA - 10 }, usuario)).rejects.toThrow(/cambiaron/);
    await expect(conciliar({ ...ok, diferencia: undefined }, usuario)).rejects.toThrow(/diferencia/);
    await expect(conciliar({ ...ok, ficha: con({ diferencia: FALTA }) }, usuario)).rejects.toThrow(/ya está conciliada/);
    BankMovement.find.mockImplementation(() => consulta([]));
    await expect(conciliar(ok, usuario)).rejects.toThrow(/no tiene depósitos/);
    expect(FichaEfectivo.findOneAndUpdate).not.toHaveBeenCalled();
  });

  test('si alguien más la cambió, avisa y no guarda encima', async () => {
    FichaEfectivo.findOneAndUpdate.mockReturnValue({ lean: async () => null });
    await expect(conciliar({ ficha: F12004, motivo: 'motivo bueno', diferencia: FALTA }, usuario)).rejects.toThrow(/cambió/);
  });

  test('deshacer regresa la ficha a faltante y deja historial', async () => {
    const r = await deshacerConciliacion({ ficha: con({ diferencia: FALTA, en: 'x' }), motivo: 'fue un error' }, usuario);
    expect(r.cuadre).toBe('falta');
    expect(guardado.cambio.$set.conciliacionManual).toBeNull();
    expect(guardado.cambio.$push.conciliacionHistorial).toMatchObject({ accion: 'deshacer', diferencia: FALTA, motivo: 'fue un error' });
    await expect(deshacerConciliacion({ ficha: F12004, motivo: 'fue un error' }, usuario)).rejects.toThrow(/no está conciliada/);
  });
});
