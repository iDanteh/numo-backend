'use strict';

// Fuera de plazo (2026-12-17): bloqueo de la sucursal, autorización y avisos.
const docs = [];
const _match = (d, q) => Object.entries(q).every(([k, v]) => {
  if (k === '$or') return v.some(sub => _match(d, sub));
  const val = k.split('.').reduce((o, p) => (o == null ? undefined : o[p]), d);
  if (v && typeof v === 'object' && !(v instanceof Date) && !Array.isArray(v)) {
    if ('$lt' in v) return val < v.$lt;
    if ('$gte' in v) return val >= v.$gte;
    if ('$ne' in v) return val != null && val !== v.$ne;
    if ('$in' in v) return v.$in.map(String).includes(String(val));
    if ('$exists' in v) return (val !== undefined) === v.$exists;
  }
  return v === null ? val == null : String(val) === String(v);
});
const _q = q => { const r = docs.filter(d => _match(d, q)).map(d => ({ ...d })); const o = { lean: async () => r, sort: () => o, limit: () => o }; return o; };
jest.mock('./VentaQuitadaFicha.model', () => ({
  find: jest.fn(q => _q(q)),
  updateMany: jest.fn(async (q, { $set }) => {
    let n = 0;
    for (const d of docs.filter(x => _match(x, q))) { Object.assign(d, $set); n++; }
    return { modifiedCount: n };
  }),
  collection: {
    bulkWrite: jest.fn(async ops => {
      let n = 0;
      for (const { updateOne: { filter, update } } of ops) {
        for (const d of docs.filter(x => _match(x, filter))) {
          Object.assign(d, update.$set);
          for (const [k, v] of Object.entries(update.$push ?? {})) d[k] = [...(d[k] ?? []), v];
          n++;
        }
      }
      return { modifiedCount: n };
    }),
  },
}));
jest.mock('./reportes-por-facturar.fichas-alertas', () => ({
  obtenerConfig: jest.fn(async () => ({ diasAgregar: 30 })),
  diaMinimoAgregar: jest.fn(() => '2026-11-17'),
  notificarBloqueo: jest.fn(async () => true),
  notificarDesbloqueo: jest.fn(async () => true),
}));
jest.mock('./reportes-por-facturar.fichas-historial', () => ({ registrar: jest.fn(async () => {}), registrarBloqueo: jest.fn(async () => {}) }));
let mockSeqLib = 0;
jest.mock('../../shared/models/Counter', () => ({
  findById: jest.fn(() => ({ lean: async () => (mockSeqLib ? { seq: mockSeqLib } : null) })),
  nextSeq: jest.fn(async () => ({ seq: ++mockSeqLib })),
}));
const alertas = require('./reportes-por-facturar.fichas-alertas');
const fp = require('./reportes-por-facturar.fichas-fuera-plazo');

const ID1 = '64b000000000000000000001', ID2 = '64b000000000000000000002', ID3 = '64b000000000000000000003';
beforeEach(() => {
  jest.clearAllMocks();
  docs.length = 0;
  docs.push(
    { _id: ID1, rfc: 'R', centroCostoId: 5, sucursal: 'CEDIS', estado: 'quitada', dia: '2026-11-10', remision: 'A0-1', importe: 100, bloqueoAvisadoEn: null },
    { _id: ID2, rfc: 'R', centroCostoId: 5, sucursal: 'CEDIS', estado: 'quitada', dia: '2026-12-01', remision: 'A0-2', importe: 50, bloqueoAvisadoEn: null },
    { _id: ID3, rfc: 'R', centroCostoId: 7, sucursal: 'HIDALGO', estado: 'quitada', dia: '2026-11-01', remision: 'H0-1', importe: 70, bloqueoAvisadoEn: null },
  );
});

test('sucursal con venta vencida sin autorizar: no deja generar y avisa el bloqueo una sola vez', async () => {
  await expect(fp.exigirSinBloqueo({ rfc: 'R', centroCostoId: 5 })).rejects.toMatchObject({ code: 'FICHA_BLOQUEADA_FUERA_PLAZO', statusCode: 409 });
  expect(alertas.notificarBloqueo).toHaveBeenCalledTimes(1);
  expect(alertas.notificarBloqueo.mock.calls[0][0].ventas.map(v => v.remision)).toEqual(['A0-1']);
  expect(alertas.notificarBloqueo.mock.calls[0][0].ventas[0].diasVencida).toBe(7);
  await expect(fp.exigirSinBloqueo({ rfc: 'R', centroCostoId: 5 })).rejects.toThrow(/Fuera de plazo/);
  expect(alertas.notificarBloqueo).toHaveBeenCalledTimes(1);
});

test('sin límite de días no hay bloqueo', async () => {
  alertas.diaMinimoAgregar.mockReturnValueOnce(null);
  await expect(fp.exigirSinBloqueo({ rfc: 'R', centroCostoId: 5 })).resolves.toBeUndefined();
});

test('si el correo no sale, se vuelve a intentar después', async () => {
  alertas.notificarBloqueo.mockResolvedValueOnce(false);
  await expect(fp.exigirSinBloqueo({ rfc: 'R', centroCostoId: 5 })).rejects.toThrow();
  expect(docs[0].bloqueoAvisadoEn).toBeNull();
});

test('autorizar: pide motivo, solo vencidas, desbloquea y quedan obligatorias; avisa el desbloqueo', async () => {
  await expect(fp.autorizar({ rfc: 'R', ids: [ID1], motivo: 'corto' }, {})).rejects.toThrow(/venció el plazo/);
  await expect(fp.autorizar({ rfc: 'R', ids: [ID2], motivo: 'motivo suficientemente largo' }, {})).rejects.toThrow(/dentro del plazo/);
  await expect(fp.autorizar({ rfc: 'R', ids: [ID3], motivo: 'motivo suficientemente largo', centroCostoIds: new Set([5]) }, {})).rejects.toThrow(/acceso/);
  const r = await fp.autorizar({ rfc: 'R', ids: [ID1], motivo: 'EL CAJERO ESTUVO DE INCAPACIDAD' }, { nombre: 'Ana' });
  expect(r.autorizadas[0].autorizada).toMatchObject({ por: 'Ana', motivo: 'EL CAJERO ESTUVO DE INCAPACIDAD' });
  await expect(fp.exigirSinBloqueo({ rfc: 'R', centroCostoId: 5 })).resolves.toBeUndefined();
  expect((await fp.autorizadasPendientes({ rfc: 'R', centroCostoId: 5 })).map(v => v.id)).toEqual([ID1]);
  await new Promise(r2 => setImmediate(r2));
  expect(alertas.notificarDesbloqueo).toHaveBeenCalledWith(expect.objectContaining({ sucursal: 'CEDIS', usuario: 'Ana', siguenBloqueadas: 0 }));
  await expect(fp.autorizar({ rfc: 'R', ids: [ID1], motivo: 'otra vez el mismo motivo' }, {})).rejects.toThrow(/ya está autorizada/);
  // HIDALGO sigue bloqueada.
  await expect(fp.exigirSinBloqueo({ rfc: 'R', centroCostoId: 7 })).rejects.toThrow(/HIDALGO/);
});

test('listar: vencidas y autorizadas pendientes, filtradas por sucursal', async () => {
  const todas = await fp.listar({ rfc: 'R' });
  expect(todas.ventas.map(v => v.remision).sort()).toEqual(['A0-1', 'H0-1']);
  const solo5 = await fp.listar({ rfc: 'R', centroCostoIds: new Set([5]) });
  expect(solo5.ventas.map(v => v.remision)).toEqual(['A0-1']);
});

test('aviso de madrugada: solo las nuevas, una vez', async () => {
  expect(await fp.avisarBloqueosNuevos()).toBe(2);
  expect(await fp.avisarBloqueosNuevos()).toBe(0);
});

const FORMATO = { destino: 'faltante_responsable', responsable: 'Juan Pérez', explicacion: 'El cajero reconoce el faltante y se le descuenta.', confirmo: true };

test('liberar: valida el formato, asigna número, no queda pendiente ni bloquea y avisa', async () => {
  mockSeqLib = 0;
  expect((await fp.siguienteNumeroLiberacion(new Date('2026-12-17T18:00:00Z'))).numero).toBe('AUT-26-0001');
  const base = { rfc: 'R', ids: [ID1], motivo: 'Nadie revisó las retiradas a tiempo' };
  await expect(fp.liberar({ ...base, formato: { ...FORMATO, destino: 'x' } }, {})).rejects.toThrow(/qué pasó con el efectivo/);
  await expect(fp.liberar({ ...base, formato: { ...FORMATO, explicacion: 'corto' } }, {})).rejects.toThrow(/20 letras/);
  await expect(fp.liberar({ ...base, formato: { ...FORMATO, destino: 'deposito_otro_medio' } }, {})).rejects.toThrow(/referencia/);
  await expect(fp.liberar({ ...base, formato: { ...FORMATO, confirmo: false } }, {})).rejects.toThrow(/Confirma/);
  await expect(fp.liberar({ rfc: 'R', ids: [ID1, ID3], motivo: base.motivo, formato: FORMATO }, {})).rejects.toThrow(/una sola sucursal/);
  const r = await fp.liberar({ ...base, formato: FORMATO }, { nombre: 'Ana' });
  expect(r.numero).toMatch(/^AUT-\d{2}-0001$/);
  expect(r.siguenBloqueadas).toBe(0);
  expect(docs[0]).toMatchObject({ estado: 'liberada', liberacion: { numero: r.numero, responsable: 'Juan Pérez', destino: 'faltante_responsable' } });
  await expect(fp.exigirSinBloqueo({ rfc: 'R', centroCostoId: 5 })).resolves.toBeUndefined();
  expect(await fp.autorizadasPendientes({ rfc: 'R', centroCostoId: 5 })).toEqual([]);
  expect(alertas.notificarDesbloqueo.mock.calls[0][0].liberacion).toMatchObject({ numero: r.numero, destinoTexto: 'Faltante a cargo de un responsable' });
  const l = await fp.listar({ rfc: 'R' });
  expect(l.ventas.map(v => v.remision)).toEqual(['H0-1']);
  expect(l.liberadas.map(v => v.liberacion.numero)).toEqual([r.numero]);
  await expect(fp.liberar({ ...base, formato: FORMATO }, {})).rejects.toThrow(/ya se liberó/);
});

test('revertir liberación: las ventas vuelven a Por autorizar, la sucursal se vuelve a bloquear y queda el historial', async () => {
  mockSeqLib = 0;
  const r = await fp.liberar({ rfc: 'R', ids: [ID1], motivo: 'Nadie revisó las retiradas a tiempo', formato: FORMATO }, { nombre: 'daniel6' });
  await expect(fp.exigirSinBloqueo({ rfc: 'R', centroCostoId: 5 })).resolves.toBeUndefined();
  await expect(fp.revertirLiberacion({ rfc: 'R', numero: r.numero, motivo: 'corto' }, {})).rejects.toThrow(/10 letras/);
  await expect(fp.revertirLiberacion({ rfc: 'R', numero: r.numero, motivo: 'Fue una prueba controlada', centroCostoIds: [7] }, {})).rejects.toThrow(/No tienes acceso/);
  const v = await fp.revertirLiberacion({ rfc: 'R', numero: r.numero, motivo: 'Fue una prueba controlada' }, { nombre: 'saul' });
  expect(v).toMatchObject({ numero: r.numero, revertidas: 1, sucursal: 'CEDIS', bloqueada: true });
  expect(docs[0]).toMatchObject({ estado: 'quitada', bloqueoAvisadoEn: null, fueraPlazo: { autorizadaEn: null }, liberacion: { numero: null } });
  expect(docs[0].liberacionesRevertidas).toEqual([expect.objectContaining({ numero: r.numero, responsable: 'Juan Pérez', motivoPlazo: 'Nadie revisó las retiradas a tiempo', motivo: 'Fue una prueba controlada', revertidaPor: expect.objectContaining({ nombre: 'saul' }) })]);
  const l = await fp.listar({ rfc: 'R' });
  expect(l.liberadas).toEqual([]);
  expect(l.ventas.map(x => x.remision).sort()).toEqual(['A0-1', 'H0-1']);
  await expect(fp.exigirSinBloqueo({ rfc: 'R', centroCostoId: 5 })).rejects.toMatchObject({ code: 'FICHA_BLOQUEADA_FUERA_PLAZO' });
  await expect(fp.revertirLiberacion({ rfc: 'R', numero: r.numero, motivo: 'Fue una prueba controlada' }, {})).rejects.toThrow(/ya se revirtió/);
  // Se puede volver a liberar con un número nuevo (el anterior queda anulado).
  const r2 = await fp.liberar({ rfc: 'R', ids: [ID1], motivo: 'Nadie revisó las retiradas a tiempo', formato: FORMATO }, {});
  expect(r2.numero).not.toBe(r.numero);
});
