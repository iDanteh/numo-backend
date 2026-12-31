'use strict';

const mockRedis = { isReady: false, datos: new Map() };
jest.mock('./redis-client', () => mockRedis);
jest.mock('./logger', () => ({ logger: { warn: jest.fn(), info: jest.fn(), error: jest.fn() } }));

const conRedis = () => {
  mockRedis.isReady = true;
  mockRedis.datos = new Map();
  mockRedis.get = jest.fn(async k => mockRedis.datos.get(k) ?? null);
  mockRedis.set = jest.fn(async (k, v) => { mockRedis.datos.set(k, v); });
  mockRedis.incr = jest.fn(async k => { mockRedis.datos.set(k, String(Number(mockRedis.datos.get(k) ?? 0) + 1)); });
};
const nuevoWorker = () => { let m; jest.isolateModules(() => { m = require('./cache-compartido'); }); return m; };

describe.each([['sin Redis', () => { mockRedis.isReady = false; }], ['con Redis', conRedis]])('cache-compartido %s', (_n, preparar) => {
  beforeEach(preparar);

  test('calcula una vez y luego devuelve lo guardado', async () => {
    const c = nuevoWorker(); const f = jest.fn(async () => ({ n: 1 }));
    expect(await c.obtener('g', 'a', 1000, f)).toEqual({ n: 1 });
    expect(await c.obtener('g', 'a', 1000, f)).toEqual({ n: 1 });
    expect(f).toHaveBeenCalledTimes(1);
  });

  test('dos peticiones simultáneas comparten el cálculo', async () => {
    const c = nuevoWorker(); const f = jest.fn(() => new Promise(r => setTimeout(() => r(7), 20)));
    expect(await Promise.all([c.obtener('g', 'a', 1000, f), c.obtener('g', 'a', 1000, f)])).toEqual([7, 7]);
    expect(f).toHaveBeenCalledTimes(1);
  });

  test('claves distintas no se mezclan', async () => {
    const c = nuevoWorker();
    expect(await c.obtener('g', 'a', 1000, async () => 1)).toBe(1);
    expect(await c.obtener('g', 'b', 1000, async () => 2)).toBe(2);
  });

  test('limpiar invalida, también un cálculo que ya venía corriendo', async () => {
    const c = nuevoWorker(); let soltar;
    const viejo = c.obtener('g', 'a', 1000, () => new Promise(r => { soltar = r; }));
    while (!soltar) await new Promise(r => setImmediate(r));
    await c.limpiar('g');
    soltar('viejo');
    expect(await viejo).toBe('viejo');
    expect(await c.obtener('g', 'a', 1000, async () => 'nuevo')).toBe('nuevo');
  });

  test('un error no se guarda', async () => {
    const c = nuevoWorker();
    await expect(c.obtener('g', 'a', 1000, async () => { throw new Error('x'); })).rejects.toThrow('x');
    expect(await c.obtener('g', 'a', 1000, async () => 'ok')).toBe('ok');
  });
});

test('con Redis, otro worker reutiliza el resultado y ve la limpieza', async () => {
  conRedis();
  const a = nuevoWorker(); const b = nuevoWorker(); const f = jest.fn(async () => 'b');
  await a.obtener('g', 'k', 1000, async () => 'a');
  expect(await b.obtener('g', 'k', 1000, f)).toBe('a');
  await a.limpiar('g');
  expect(await b.obtener('g', 'k', 1000, f)).toBe('b');
});

test('si Redis falla al leer o guardar, responde igual', async () => {
  conRedis();
  mockRedis.get = jest.fn(async () => { throw new Error('caído'); });
  mockRedis.set = jest.fn(async () => { throw new Error('caído'); });
  expect(await nuevoWorker().obtener('g', 'k', 1000, async () => 5)).toBe(5);
});

test('sin Redis, vence al pasar el tiempo', async () => {
  mockRedis.isReady = false;
  const c = nuevoWorker(); const f = jest.fn(async () => 1);
  await c.obtener('g', 'k', 5, f);
  await new Promise(r => setTimeout(r, 15));
  await c.obtener('g', 'k', 5, f);
  expect(f).toHaveBeenCalledTimes(2);
});
