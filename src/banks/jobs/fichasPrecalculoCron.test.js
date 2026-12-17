'use strict';

jest.mock('node-cron', () => ({ schedule: jest.fn() }));
jest.mock('../domains/reportes-por-facturar/FichaEfectivo.model', () => ({ aggregate: jest.fn() }));
jest.mock('../domains/reportes-por-facturar/reportes-por-facturar.fichas', () => ({ calcularFicha: jest.fn() }));

const cron = require('node-cron');
const FichaEfectivo = require('../domains/reportes-por-facturar/FichaEfectivo.model');
const fichas = require('../domains/reportes-por-facturar/reportes-por-facturar.fichas');
const { precalcularFichasDeAyer } = require('./fichasPrecalculoCron');

test('se programa de madrugada en hora de México', () => {
  expect(cron.schedule).toHaveBeenCalledWith('30 4 * * *', expect.any(Function), { timezone: 'America/Mexico_City' });
});

test('calcula la ficha de ayer de cada sucursal con fichas recientes, sin guardar; un error no detiene las demás', async () => {
  FichaEfectivo.aggregate.mockResolvedValue([
    { _id: { rfc: 'R', centroCostoId: 1 }, sucursal: 'CEDIS' },
    { _id: { rfc: 'R', centroCostoId: 2 }, sucursal: 'HIDALGO' },
  ]);
  fichas.calcularFicha.mockRejectedValueOnce(new Error('Kore caído')).mockResolvedValueOnce({ incompleta: false });
  const r = await precalcularFichasDeAyer({ dia: '2026-12-16' });
  expect(fichas.calcularFicha).toHaveBeenNthCalledWith(1, { rfc: 'R', centroCostoId: 1, fechaInicio: '2026-12-16', fechaFin: '2026-12-16' });
  expect(fichas.calcularFicha).toHaveBeenCalledTimes(2);
  expect(r.sucursales[0]).toEqual({ sucursal: 'CEDIS', error: 'Kore caído' });
  expect(r.sucursales[1]).toMatchObject({ sucursal: 'HIDALGO', incompleta: false });
});
