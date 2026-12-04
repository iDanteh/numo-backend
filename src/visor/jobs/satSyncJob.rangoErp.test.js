jest.mock('../../config/logger', () => ({ info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() }), { virtual: true });
const { derivarFechasERP, _mesAnteriorSiInicioDeMes } = require('./satSyncJob');

test('derivarFechasERP: fin = último día del mismo mes (el ERP filtra por día, extremos incluidos)', () => {
  expect(derivarFechasERP(2026, 11)).toEqual({ fechaInicio: '2026-11-01T06:00:00Z', fechaFin: '2026-11-30T06:00:00Z' });
  expect(derivarFechasERP(2026, 12)).toEqual({ fechaInicio: '2026-12-01T06:00:00Z', fechaFin: '2026-12-31T06:00:00Z' });
  expect(derivarFechasERP(2028, 2)).toEqual({ fechaInicio: '2028-02-01T06:00:00Z', fechaFin: '2028-02-29T06:00:00Z' });
});

test('_mesAnteriorSiInicioDeMes: días 1–5 MX repasan el mes anterior', () => {
  expect(_mesAnteriorSiInicioDeMes(new Date('2026-12-01T09:00:00Z'))).toEqual({ ejercicio: 2026, periodo: 11 });
  expect(_mesAnteriorSiInicioDeMes(new Date('2027-01-03T20:00:00Z'))).toEqual({ ejercicio: 2026, periodo: 12 });
  expect(_mesAnteriorSiInicioDeMes(new Date('2026-12-05T20:00:00Z'))).toEqual({ ejercicio: 2026, periodo: 11 });
  expect(_mesAnteriorSiInicioDeMes(new Date('2026-12-06T09:00:00Z'))).toBeNull();
  // 1-dic 03:00Z todavía es 30-nov en México
  expect(_mesAnteriorSiInicioDeMes(new Date('2026-12-01T03:00:00Z'))).toBeNull();
});

test('_periodoDeFecha: mes de la fecha propia del CFDI SAT (hora MX sin zona)', () => {
  const { _periodoDeFecha } = require('./satSyncJob');
  const def = { ejercicio: 2026, periodo: 12 };
  // Metadata SAT (texto)
  expect(_periodoDeFecha('2026-11-30 23:50:00', def)).toEqual({ ejercicio: 2026, periodo: 11 });
  // XML: parseCFDI hace new Date(attrs.Fecha) sin zona → componentes locales
  expect(_periodoDeFecha(new Date('2026-11-30T23:50:00'), def)).toEqual({ ejercicio: 2026, periodo: 11 });
  expect(_periodoDeFecha(new Date('2026-12-01T00:10:00'), def)).toEqual({ ejercicio: 2026, periodo: 12 });
  // Sin fecha válida → mes de la descarga
  expect(_periodoDeFecha('', def)).toBe(def);
  expect(_periodoDeFecha(new Date(''), def)).toBe(def);
  expect(_periodoDeFecha(undefined, def)).toBe(def);
});
