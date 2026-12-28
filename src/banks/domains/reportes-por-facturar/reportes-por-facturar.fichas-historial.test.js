'use strict';

// Historial de ventas retiradas (2026-12-23): se deriva de la retirada, no se duplica y sobrevive a cancelar.
let mockRetiradas = [];
const mockHist = new Map();
const mockCumple = (d, q) => Object.entries(q).every(([k, v]) => {
  if (k === '$or') return v.some(s => mockCumple(d, s));
  if (v instanceof RegExp) return v.test(d[k] ?? '');
  if (v && typeof v === 'object' && v.$in) return v.$in.map(String).includes(String(d[k]));
  return String(d[k]) === String(v);
});
jest.mock('./VentaQuitadaFicha.model', () => ({
  find: jest.fn(q => { const r = mockRetiradas.filter(d => mockCumple(d, q)); const o = { sort: () => o, limit: () => o, lean: async () => r }; return o; }),
}));
jest.mock('./VentaQuitadaHistorial.model', () => ({
  bulkWrite: jest.fn(async ops => { for (const { updateOne: u } of ops) if (!mockHist.has(u.filter.huella)) mockHist.set(u.filter.huella, u.update.$setOnInsert); }),
  distinct: jest.fn(async (_, q) => [...new Set([...mockHist.values()].filter(e => mockCumple(e, q)).map(e => e.clave))]),
  find: jest.fn(q => ({ lean: async () => [...mockHist.values()].filter(e => mockCumple(e, q)) })),
}));
const Hist = require('./VentaQuitadaHistorial.model');
const h = require('./reportes-por-facturar.fichas-historial');

const ID = '64b000000000000000000001';
const base = () => ({
  _id: ID, rfc: 'R', centroCostoId: 9, sucursal: 'REFORMA', serie: 'D0', dia: '2026-11-20', concepto: 'efectivoFacturado', remision: 'D0-1',
  cobro: 'CPF-1', importe: 100, estado: 'quitada', motivo: 'NO ENTRÓ', quitadaPor: { nombre: 'Ana' }, quitadaEn: new Date('2026-11-20T20:00:00Z'), fichaQuitaFolio: 11002,
});
const tipos = r => r.ventas[0].eventos.map(e => e.tipo);
beforeEach(() => { mockRetiradas = [base()]; mockHist.clear(); jest.clearAllMocks(); });

test('retirada anterior a la función: sale aunque no haya nada guardado', async () => {
  const r = await h.consultar({ rfc: 'R', ventaId: ID });
  expect(tipos(r)).toEqual(['retirada']);
  expect(r.ventas[0]).toMatchObject({ estado: 'quitada', eventos: [{ por: 'Ana', motivo: 'NO ENTRÓ', fichaFolio: '11002' }] });
});

test('bloqueo, No agregar, revertir, Sí agregar y ficha: todo en orden y sin duplicar', async () => {
  const d = mockRetiradas[0];
  await h.registrarBloqueo([d], new Date('2026-12-21T10:00:00Z'));
  await h.registrarBloqueo([d], new Date('2026-12-21T11:00:00Z')); // segundo intento: no se repite
  const lib = { numero: 'AUT-26-0001', en: new Date('2026-12-22T10:00:00Z'), por: { nombre: 'Beto' }, destino: 'otro', responsable: 'Juan', explicacion: 'x' };
  Object.assign(d, { estado: 'liberada', liberacion: lib, fueraPlazo: { autorizadaEn: lib.en, motivo: 'NADIE REVISÓ' } });
  await h.registrar([d]);
  Object.assign(d, { estado: 'quitada', liberacion: { numero: null, en: null }, fueraPlazo: { autorizadaEn: null },
    liberacionesRevertidas: [{ ...lib, motivoPlazo: 'NADIE REVISÓ', revertidaEn: new Date('2026-12-22T11:00:00Z'), revertidaPor: { nombre: 'Carla' }, motivo: 'SÍ SE AGREGA' }] });
  await h.registrar([d]);
  await h.registrarBloqueo([d], new Date('2026-12-22T11:30:00Z')); // ciclo nuevo
  Object.assign(d, { fueraPlazo: { autorizadaEn: new Date('2026-12-22T12:00:00Z'), autorizadaPor: { nombre: 'Beto' }, motivo: 'VA' } });
  Object.assign(d, { estado: 'agregada', agregadaEn: new Date('2026-12-22T13:00:00Z'), agregadaPor: { nombre: 'Ana' }, fichaAgregaFolio: 12020 });
  await h.registrar([d]);
  const r = await h.consultar({ rfc: 'R', q: 'd0-1' });
  expect(tipos(r)).toEqual(['retirada', 'bloqueo', 'liberada', 'revertida', 'bloqueo', 'autorizada', 'agregada']);
  expect(r.ventas[0].eventos[2].autorizacion).toMatchObject({ numero: 'AUT-26-0001', destinoTexto: 'Otro', responsable: 'Juan' });
});

test('cancelar la ficha que la retiró: el rastro queda aunque se borre la retirada', async () => {
  const d = mockRetiradas[0];
  await h.registrarCancelacion({ ficha: { folio: 11002, canceladaEn: new Date('2026-11-21T10:00:00Z') }, usuario: 'Admin', motivo: 'ERROR', vuelvenASumar: [d] });
  mockRetiradas = [];
  const r = await h.consultar({ rfc: 'R', q: 'D0-1' });
  expect(r.ventas[0].estado).toBe('sin_retirar');
  expect(tipos(r)).toEqual(['retirada', 'cancelada_retiro']);
});

test('cancelar la ficha donde se agregó conserva quién la agregó', async () => {
  const d = Object.assign(mockRetiradas[0], { estado: 'agregada', agregadaEn: new Date('2026-12-01T10:00:00Z'), agregadaPor: { nombre: 'Ana' }, fichaAgregaFolio: 12001 });
  await h.registrarCancelacion({ ficha: { folio: 12001, canceladaEn: new Date('2026-12-02T10:00:00Z') }, usuario: 'Admin', motivo: 'ERROR', regresanAPendientes: [{ ...d }] });
  Object.assign(d, { estado: 'quitada', agregadaEn: null, agregadaPor: undefined, fichaAgregaFolio: null });
  const r = await h.consultar({ rfc: 'R', ventaId: ID });
  expect(tipos(r)).toEqual(['retirada', 'agregada', 'cancelada_agregado']);
  expect(r.ventas[0].eventos[1]).toMatchObject({ por: 'Ana', fichaFolio: '12001' });
});

test('solo sucursales permitidas, texto literal y mínimo 4 letras', async () => {
  expect((await h.consultar({ rfc: 'R', q: 'D0-1', centroCostoIds: new Set([1]) })).ventas).toEqual([]);
  expect((await h.consultar({ rfc: 'R', q: '....' })).ventas).toEqual([]);
  await expect(h.consultar({ rfc: 'R', q: 'D0' })).rejects.toThrow(/4 caracteres/);
  await expect(h.consultar({ rfc: 'R', ventaId: 'x' })).rejects.toThrow(/inválida/);
});

test('si el historial no se puede guardar, no detiene la operación', async () => {
  Hist.bulkWrite.mockRejectedValueOnce(new Error('mongo'));
  await expect(h.registrar(mockRetiradas)).resolves.toBeUndefined();
});
