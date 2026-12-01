jest.mock('../../config/logger', () => ({ info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() }), { virtual: true });
const { derivarFechasERP, _mesAnteriorSiInicioDeMes } = require('./satSyncJob');

test('derivarFechasERP cubre el último día completo del mes (hora MX)', () => {
  expect(derivarFechasERP(2026, 11)).toEqual({ fechaInicio: '2026-11-01T06:00:00Z', fechaFin: '2026-12-01T05:59:59Z' });
  expect(derivarFechasERP(2026, 12)).toEqual({ fechaInicio: '2026-12-01T06:00:00Z', fechaFin: '2027-01-01T05:59:59Z' });
  expect(derivarFechasERP(2028, 2)).toEqual({ fechaInicio: '2028-02-01T06:00:00Z', fechaFin: '2028-03-01T05:59:59Z' });
});

test('_mesAnteriorSiInicioDeMes: días 1–3 MX repasan el mes anterior', () => {
  expect(_mesAnteriorSiInicioDeMes(new Date('2026-12-01T09:00:00Z'))).toEqual({ ejercicio: 2026, periodo: 11 });
  expect(_mesAnteriorSiInicioDeMes(new Date('2027-01-03T20:00:00Z'))).toEqual({ ejercicio: 2026, periodo: 12 });
  expect(_mesAnteriorSiInicioDeMes(new Date('2026-12-04T09:00:00Z'))).toBeNull();
  // 1-dic 03:00Z todavía es 30-nov en México
  expect(_mesAnteriorSiInicioDeMes(new Date('2026-12-01T03:00:00Z'))).toBeNull();
});
