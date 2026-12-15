'use strict';

// Candado compartido de generación de pólizas (2026-12-15, REFORMA 14-dic generada 2 veces en
// paralelo por el cluster). Se simula la colección: create choca con duplicado (11000) como Mongo.
const candado = require('./poliza-candado');
const { Candado } = candado;

const docs = new Map();
const lean = v => ({ lean: async () => v });
beforeEach(() => {
  docs.clear();
  jest.spyOn(Candado, 'create').mockImplementation(async d => {
    if (docs.has(d._id)) throw Object.assign(new Error('E11000 duplicate key'), { code: 11000 });
    docs.set(d._id, { ...d });
    return d;
  });
  jest.spyOn(Candado, 'findOneAndUpdate').mockImplementation((f, u) => {
    const d = docs.get(f._id);
    if (!d || !(d.expiraEn < f.expiraEn.$lt)) return lean(null);
    docs.set(f._id, { ...u.$set });
    return lean(docs.get(f._id));
  });
  jest.spyOn(Candado, 'findById').mockImplementation(id => lean(docs.get(id) ?? null));
  jest.spyOn(Candado, 'deleteOne').mockImplementation(async f => {
    const d = docs.get(f._id);
    if (d && d.proceso === f.proceso) docs.delete(f._id);
  });
  jest.spyOn(Candado, 'updateOne').mockImplementation(async () => {});
});
afterEach(() => jest.restoreAllMocks());

test('la misma póliza no se puede tomar dos veces mientras corre; al soltar, sí', async () => {
  const a = await candado.tomar('RFC|I|2026|12|9|2026-12-14|2026-12-14', 'mayrajuarez');
  expect(a.soltar).toEqual(expect.any(Function));
  const b = await candado.tomar('RFC|I|2026|12|9|2026-12-14|2026-12-14', 'otro');
  expect(b.soltar).toBeNull();
  expect(b.ocupadoPor).toEqual(expect.objectContaining({ usuario: 'mayrajuarez' }));
  expect(await candado.ocupado('RFC|I|2026|12|9|2026-12-14|2026-12-14')).toBeTruthy();
  await a.soltar();
  expect(await candado.ocupado('RFC|I|2026|12|9|2026-12-14|2026-12-14')).toBeNull();
  const c = await candado.tomar('RFC|I|2026|12|9|2026-12-14|2026-12-14', 'otro');
  expect(c.soltar).toEqual(expect.any(Function));
  await c.soltar();
});

test('otra sucursal u otro día no choca', async () => {
  const a = await candado.tomar('RFC|I|2026|12|9|2026-12-14|2026-12-14');
  const b = await candado.tomar('RFC|I|2026|12|2|2026-12-14|2026-12-14');
  const c = await candado.tomar('RFC|I|2026|12|9|2026-12-15|2026-12-15');
  expect([a, b, c].every(x => x.soltar)).toBe(true);
  await Promise.all([a.soltar(), b.soltar(), c.soltar()]);
});

test('un candado abandonado (vencido: el proceso se cayó) se toma', async () => {
  docs.set('K', { _id: 'K', desde: new Date(Date.now() - 600000), expiraEn: new Date(Date.now() - 1000), usuario: 'x', proceso: 'muerto:1' });
  const a = await candado.tomar('K', 'nuevo');
  expect(a.soltar).toEqual(expect.any(Function));
  expect(docs.get('K').usuario).toBe('nuevo');
  await a.soltar();
});
