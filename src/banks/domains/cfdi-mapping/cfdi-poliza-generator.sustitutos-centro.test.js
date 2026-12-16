'use strict';

// 2026-12-16 (usuario): la hoja "CFDIs Sustitutos" de una póliza por sucursal listaba los sustitutos
// de TODAS las sucursales (M0-2612004xx y G0-261200263 en todas las pólizas del 15-dic).
const { _sustitutosDelCentro } = require('./cfdi-poliza-generator.service');

const ccBySerieMap = { M0: { id: 7 }, G0: { id: 4 }, A0: { id: 1 } };
const lista = [
  { uuid: 'a', serie: 'M0', folio: '261200473' },
  { uuid: 'b', serie: 'G0', folio: '261200263' },
  { uuid: 'c', serie: 'M0', folio: '261200462' },
];

test('póliza de una sucursal: solo sus sustitutos', () => {
  expect(_sustitutosDelCentro(lista, { centroCostoId: 7, ccBySerieMap }).map(s => s.uuid)).toEqual(['a', 'c']);
  expect(_sustitutosDelCentro(lista, { centroCostoId: '4', ccBySerieMap }).map(s => s.uuid)).toEqual(['b']);
  expect(_sustitutosDelCentro(lista, { centroCostoId: 1, ccBySerieMap })).toEqual([]);
});

test('póliza de todas las sucursales: todos', () => {
  expect(_sustitutosDelCentro(lista, { centroCostoId: null, ccBySerieMap })).toHaveLength(3);
});
