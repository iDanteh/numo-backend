'use strict';

// Mover ventas entre fichas guardadas (2026-12-28). Fichas y ventas retiradas en memoria; el cálculo de
// ↻ Actualizar (_aplicarAjustes) es el real: lo movido debe quedar igual después de actualizar.
const mockFichas = new Map();
const mockVentas = new Map();
const mockCopia = v => structuredClone(v);
const mockCadena = v => { const c = { sort: () => c, limit: () => c, select: () => c, lean: async () => mockCopia(v) }; return c; };
const mockCumple = (d, f) => Object.entries(f).every(([k, v]) => {
  if (k === '$or') return v.some(x => mockCumple(d, x));
  const x = d[k];
  if (v && typeof v === 'object' && '$in' in v) return v.$in.map(String).includes(String(x));
  if (v && typeof v === 'object' && '$ne' in v) return k.includes('.') || String(x) !== String(v.$ne);
  return String(x) === String(v);
});
jest.mock('./FichaEfectivo.model', () => ({
  find: jest.fn(f => mockCadena([...mockFichas.values()].filter(d => mockCumple(d, f)))),
  findOne: jest.fn(f => mockCadena([...mockFichas.values()].find(d => mockCumple(d, f)) ?? null)),
  updateOne: jest.fn(async (f, u) => {
    const d = [...mockFichas.values()].find(x => mockCumple(x, f));
    if (!d) return { matchedCount: 0 };
    Object.assign(d, mockCopia(u.$set), { updatedAt: new Date(d.updatedAt.getTime() + 1) });
    (d.actualizaciones ??= []).push(u.$push.actualizaciones);
    return { matchedCount: 1 };
  }),
  collection: { replaceOne: jest.fn(async (f, d) => { mockFichas.set(String(f._id), mockCopia(d)); }) },
}));
jest.mock('./VentaQuitadaFicha.model', () => ({
  find: jest.fn(f => mockCadena([...mockVentas.values()].filter(d => mockCumple(d, f)))),
  insertMany: jest.fn(async docs => { for (const d of docs) mockVentas.set(String(d._id), mockCopia({ ...d, _id: String(d._id) })); }),
  deleteMany: jest.fn(async f => { for (const id of f._id.$in) mockVentas.delete(String(id)); }),
  bulkWrite: jest.fn(async ops => {
    for (const o of ops) {
      if (o.updateOne) Object.assign(mockVentas.get(String(o.updateOne.filter._id)), mockCopia(o.updateOne.update.$set));
      if (o.deleteOne) mockVentas.delete(String(o.deleteOne.filter._id));
      if (o.replaceOne) mockVentas.set(String(o.replaceOne.filter._id), mockCopia(o.replaceOne.replacement));
    }
  }),
}));
jest.mock('./reportes-por-facturar.fichas-historial', () => ({ registrar: jest.fn(async () => {}), registrarRegreso: jest.fn(async () => {}) }));
jest.mock('./reportes-por-facturar.fichas-alertas', () => ({ notificarAjustes: jest.fn(async () => false) }));
jest.mock('./reportes-por-facturar.fichas-depositos', () => ({ ...jest.requireActual('./reportes-por-facturar.fichas-depositos'), movimientosDe: jest.fn(async () => new Map()) }));

const FichaEfectivo = require('./FichaEfectivo.model');
const VentaQuitada = require('./VentaQuitadaFicha.model');
const historial = require('./reportes-por-facturar.fichas-historial');
const alertas = require('./reportes-por-facturar.fichas-alertas');
const depositos = require('./reportes-por-facturar.fichas-depositos');
const { _aplicarAjustes } = require('./reportes-por-facturar.fichas');
const svc = require('./reportes-por-facturar.fichas-mover');

const [A, B, C] = ['a', 'b', 'c'].map(x => x.repeat(24));
const venta = (dia, concepto, n, importe, extra = {}) => ({ dia, serie: 'A0', concepto, remision: `A0-${n}`, factura: `F-${n}`, cobro: `CPF-${n}`, cliente: `CLIENTE ${n}`, importe, facturado: importe, ...extra });
const ficha = (id, folio, dia, detalle, extra = {}) => {
  const suma = k => detalle.filter(d => d.concepto === k).reduce((s, d) => s + d.facturado, 0);
  const cob = detalle.filter(d => d.recibi === 'recibidoCobranza').reduce((s, d) => s + d.importe, 0);
  const montos = { efectivoFacturado: suma('efectivoFacturado'), consignacionFacturada: 0, cobranzaEfectivo: suma('cobranzaEfectivo'), abonosEfectivo: suma('abonosEfectivo'),
    recibidoCobranza: cob, ventaQuitada: 0, ventaAgregada: 0, totalEntregar: detalle.reduce((s, d) => s + d.facturado, 0) };
  return { _id: id, rfc: 'R', folio, centroCostoId: 1, sucursal: 'CEDIS', series: ['A0'], fechaInicio: dia, fechaFin: dia, cajas: [`A0|${dia}`], estado: 'vigente',
    updatedAt: new Date('2026-12-26T00:00:00Z'), totales: { ...montos }, cortes: [{ serie: 'A0', dia, ...montos }], detalle, movidas: [], ...extra };
};
const f = id => mockFichas.get(id);
const sumaDetalle = x => Math.round(x.detalle.filter(d => ['efectivoFacturado', 'consignacionFacturada', 'cobranzaEfectivo', 'abonosEfectivo', 'miscelaneaEfectivo', 'cobroOtraSucursal', 'ventaAgregada'].includes(d.concepto)).reduce((s, d) => s + d.facturado, 0) * 100) / 100;
const cuadra = x => { expect(x.totales.totalEntregar).toBe(sumaDetalle(x)); expect(x.cortes.reduce((s, c) => s + c.totalEntregar, 0)).toBeCloseTo(x.totales.totalEntregar, 2); expect(x.deposito.total).toBe(x.totales.totalEntregar); };
const clave = (id, remision) => svc.ventasMovibles(f(id)).find(v => v.remision === remision).clave;
const mover = (de, a, remisiones, extra = {}) => svc.mover({ rfc: 'R', id: de, destinoId: a, ventas: remisiones.map(r => clave(de, r)), motivo: 'Se depositó con la otra', ...extra }, { dbId: '7', nombre: 'Ana' });

let originales;
beforeEach(() => {
  jest.clearAllMocks();
  mockFichas.clear(); mockVentas.clear();
  originales = {
    [A]: [venta('2026-12-22', 'efectivoFacturado', 1, 100.1), venta('2026-12-22', 'cobranzaEfectivo', 2, 50.25, { recibi: 'recibidoCobranza' }), venta('2026-12-22', 'abonosEfectivo', 3, 30)],
    [B]: [venta('2026-12-23', 'efectivoFacturado', 4, 200)],
    [C]: [venta('2026-12-24', 'efectivoFacturado', 5, 300)],
  };
  mockFichas.set(A, ficha(A, 12017, '2026-12-22', structuredClone(originales[A])));
  mockFichas.set(B, ficha(B, 12018, '2026-12-23', structuredClone(originales[B])));
  mockFichas.set(C, ficha(C, 12019, '2026-12-24', structuredClone(originales[C])));
});

/** ↻ Actualizar: el mismo cálculo con los renglones que volvería a traer Kore. */
async function recalcular(id) {
  const base = ficha(id, 1, f(id).fechaFin, structuredClone(originales[id]));
  const filas = base.cortes;
  filas.forEach(x => { x.recibidoOtrasSucursales = 0; });
  await _aplicarAjustes({ rfc: 'R', series: ['A0'], fechaFin: base.fechaFin, filas, detalle: base.detalle, ajustes: { fichaId: id, movidas: f(id).movidas } });
  return filas[0];
}

test('mueve: baja una ficha, sube la otra, y ↻ Actualizar da lo mismo en las dos', async () => {
  const r = await mover(A, B, ['A0-1', 'A0-2']);
  expect(r).toMatchObject({ ventas: 2, importe: 150.35, origen: { folio: '12017', totalAntes: 180.35, totalDespues: 30 }, destino: { folio: '12018', totalAntes: 200, totalDespues: 350.35 } });
  cuadra(f(A)); cuadra(f(B));
  expect(f(A).totales).toMatchObject({ efectivoFacturado: 0, cobranzaEfectivo: 0, recibidoCobranza: 0, ventaQuitada: 150.35 });
  expect(f(B).totales).toMatchObject({ efectivoFacturado: 200, ventaAgregada: 150.35, recibidoCobranza: 150.35 });
  expect(f(A).actualizaciones[0]).toMatchObject({ por: { nombre: 'Ana' }, totalAntes: 180.35, totalDespues: 30 });
  expect([...mockVentas.values()].every(v => v.estado === 'agregada' && v.fichaQuitaFolio === 12017 && v.fichaAgregaFolio === 12018 && v.motivo && v.agregadaMotivo)).toBe(true);
  for (const id of [A, B]) {
    const x = await recalcular(id);
    for (const k of ['totalEntregar', 'ventaQuitada', 'ventaAgregada', 'recibidoCobranza', 'efectivoFacturado']) expect([id, k, x[k]]).toEqual([id, k, f(id).totales[k]]);
  }
  expect(historial.registrar).toHaveBeenCalled();
  expect(alertas.notificarAjustes).toHaveBeenCalledTimes(2);
});

test('la agregada se puede pasar a otra ficha y regresar a la de su día, que queda como al principio', async () => {
  const inicio = structuredClone(f(A).totales);
  await mover(A, B, ['A0-2']);
  await mover(B, C, ['A0-2']);
  expect(f(B).totales).toMatchObject({ totalEntregar: 200, ventaAgregada: 0 });
  expect(f(C).totales.totalEntregar).toBe(350.25);
  expect([...mockVentas.values()]).toEqual([expect.objectContaining({ fichaQuitaFolio: 12017, fichaAgregaFolio: 12019 })]);
  await mover(C, A, ['A0-2']);
  expect(f(A).totales).toEqual(inicio);
  expect(f(A).detalle.find(d => d.remision === 'A0-2')).toMatchObject({ concepto: 'cobranzaEfectivo', recibi: 'recibidoCobranza' });
  expect(f(C).totales.totalEntregar).toBe(300);
  expect(mockVentas.size).toBe(0);
  expect(historial.registrarRegreso).toHaveBeenCalledWith(expect.objectContaining({ fichaFolio: 12017, usuario: 'Ana' }));
  [A, B, C].forEach(id => cuadra(f(id)));
});

test('al regresar vuelve a su renglón de "Recibí efectivo" (contado facturado)', async () => {
  f(A).detalle[0].recibi = 'contadoFacturadoEfectivo';
  for (const o of [f(A).totales, f(A).cortes[0]]) o.contadoFacturadoEfectivo = 100.1;
  await mover(A, B, ['A0-1']);
  expect(f(A).totales.contadoFacturadoEfectivo).toBe(0);
  await mover(B, A, ['A0-1']);
  expect(f(A).totales.contadoFacturadoEfectivo).toBe(100.1);
});

test('cobrada el 21 y facturada el 24: en la ficha del 21 suma al total, pero no otra vez en Recibí efectivo', async () => {
  const cobro = { serie: 'A0', remision: 'N0-1', cobro: 'CCE-1', cliente: 'X', importe: 25.03 };
  originales[A].push({ ...cobro, dia: '2026-12-22', concepto: 'cobroOtraSucursalSinFactura', factura: null, recibi: 'recibidoOtrasSucursales' });
  originales[B].push({ ...cobro, dia: '2026-12-23', concepto: 'cobroOtraSucursal', factura: 'N0-9', facturado: 25.03, cobradoEl: '2026-12-22' });
  const montar = (id, folio, dia, extra) => {
    const x = ficha(id, folio, dia, structuredClone(originales[id]).filter(d => d.facturado != null));
    x.detalle = structuredClone(originales[id]);
    for (const o of [x.totales, x.cortes[0]]) Object.assign(o, extra);
    mockFichas.set(id, x);
  };
  montar(A, 12016, '2026-12-22', { recibidoOtrasSucursales: 25.03, recibidoDiasAnteriores: 0 });
  montar(B, 12019, '2026-12-23', { recibidoOtrasSucursales: 0, recibidoDiasAnteriores: 25.03, cobroOtraSucursal: 25.03 });
  const inicio = structuredClone(f(B).totales);
  await mover(B, A, ['N0-1']);
  expect(f(A).totales).toMatchObject({ totalEntregar: 205.38, ventaAgregada: 25.03, recibidoOtrasSucursales: 25.03 });
  expect(f(A).detalle.find(d => d.concepto === 'ventaAgregada').cobradoEl).toBe('2026-12-22');
  expect(f(B).totales).toMatchObject({ totalEntregar: 200, recibidoDiasAnteriores: 0, cobroOtraSucursal: 0 });
  // ↻ Actualizar da lo mismo.
  for (const [id, extra] of [[A, { recibidoOtrasSucursales: 25.03, recibidoDiasAnteriores: 0 }], [B, { recibidoOtrasSucursales: 0, recibidoDiasAnteriores: 25.03, cobroOtraSucursal: 25.03 }]]) {
    const b = ficha(id, 1, f(id).fechaFin, structuredClone(originales[id]).filter(d => d.facturado != null));
    Object.assign(b.cortes[0], extra);
    await _aplicarAjustes({ rfc: 'R', series: ['A0'], fechaFin: b.fechaFin, filas: b.cortes, detalle: structuredClone(originales[id]), ajustes: { fichaId: id } });
    for (const k of ['totalEntregar', 'recibidoOtrasSucursales', 'recibidoDiasAnteriores']) expect([id, k, b.cortes[0][k]]).toEqual([id, k, f(id).totales[k]]);
  }
  await mover(A, B, ['N0-1']);
  expect(f(B).totales).toEqual(inicio);
});

test('venta que se había movido de categoría: se registra con la original para que ↻ la reconozca', async () => {
  const d = f(A).detalle[0];
  Object.assign(d, { concepto: 'abonosEfectivo', conceptoMovidoDe: 'efectivoFacturado' });
  for (const o of [f(A).totales, f(A).cortes[0]]) { o.efectivoFacturado -= 100.1; o.abonosEfectivo += 100.1; }
  f(A).movidas = [{ serie: 'A0', dia: '2026-12-22', remision: 'A0-1', cobro: 'CPF-1', de: 'efectivoFacturado', a: 'abonosEfectivo' }];
  await mover(A, B, ['A0-1']);
  expect([...mockVentas.values()][0].concepto).toBe('efectivoFacturado');
  expect(f(A).movidas).toEqual([]);
  expect((await recalcular(A)).totalEntregar).toBe(f(A).totales.totalEntregar);
});

test('no deja: otra sucursal, cancelada, misma ficha, sin motivo, sin ventas o venta que ya no está', async () => {
  const intento = (x = {}) => mover(A, B, ['A0-1'], x);
  f(B).centroCostoId = 2;
  await expect(intento()).rejects.toThrow(/misma sucursal/);
  Object.assign(f(B), { centroCostoId: 1, estado: 'cancelada' });
  await expect(intento()).rejects.toThrow(/cancelada/);
  f(B).estado = 'vigente';
  await expect(intento({ destinoId: A })).rejects.toThrow(/debe ser otra/);
  await expect(intento({ motivo: ' x ' })).rejects.toThrow(/por qué/);
  await expect(intento({ ventas: [] })).rejects.toThrow(/al menos una/);
  await expect(intento({ ventas: ['P|no'] })).rejects.toThrow(/ya no está/);
  expect(FichaEfectivo.updateOne).not.toHaveBeenCalled();
  expect(mockVentas.size).toBe(0);
});

test('si la otra ficha cambió o falla el registro, no se mueve nada', async () => {
  const antes = structuredClone([...mockFichas.values()]);
  FichaEfectivo.updateOne.mockImplementationOnce(FichaEfectivo.updateOne.getMockImplementation()).mockImplementationOnce(async () => ({ matchedCount: 0 }));
  await expect(mover(A, B, ['A0-1'])).rejects.toThrow(/12018 cambió/);
  expect([...mockFichas.values()]).toEqual(antes);
  VentaQuitada.insertMany.mockRejectedValueOnce(Object.assign(new Error('dup'), { code: 11000 }));
  await expect(mover(A, B, ['A0-1'])).rejects.toThrow(/ya está retirada/);
  expect([...mockFichas.values()]).toEqual(antes);
  expect(mockVentas.size).toBe(0);
});

test('vista previa: avisa si deja de cuadrar o si se cobró después, y no guarda', async () => {
  depositos.movimientosDe.mockResolvedValueOnce(new Map([[A, [{ fecha: '2026-12-24', deposito: 180.35, como: 'campo' }]], [B, []]]));
  const r = await svc.vistaPrevia({ rfc: 'R', id: A, destinoId: B, ventas: [clave(A, 'A0-1')] });
  expect(r.origen).toMatchObject({ depositado: 180.35, diferenciaAntes: 0, diferenciaDespues: -100.1, cuadreDespues: 'sobra' });
  expect(r.destino).toMatchObject({ cuadreAntes: 'sin', totalDespues: 300.1 });
  expect(r.avisos.join(' ')).toMatch(/12017 hoy cuadra/);
  const s = await svc.vistaPrevia({ rfc: 'R', id: C, destinoId: A, ventas: [clave(C, 'A0-5')] });
  expect(s.avisos.join(' ')).toMatch(/quedaría en \$0\.00.*cobraron después/);
  expect(FichaEfectivo.updateOne).not.toHaveBeenCalled();
});

test('opciones: solo ventas que suman y las otras fichas vigentes', async () => {
  f(A).detalle.push(venta('2026-12-22', 'efectivoPorFacturar', 9, 10));
  const r = await svc.opciones({ rfc: 'R', id: A });
  expect(r.ventas.map(v => v.remision)).toEqual(['A0-1', 'A0-2', 'A0-3']);
  expect(r.destinos.map(x => x.folio).sort()).toEqual(['12018', '12019']);
});
