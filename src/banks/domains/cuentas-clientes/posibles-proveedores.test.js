'use strict';

const { firma, palabrasProveedor, combinacion, detalleCfdi } = require('./posibles-proveedores.service');

test('firma: el concepto sin números identifica el tipo de depósito (SPEI de Urrea)', () => {
  expect(firma('SPEI RECIBIDOCITI MEXICO / 0196261390 124 0149637 CAR CMERCIALIZADORA SA DE'))
    .toBe(firma('SPEI RECIBIDOCITI MEXICO / 0125332100 124 0143893 CAR CMERCIALIZADORA SA DE'));
  expect(firma('SPEI RECIBIDOCITI MEXICO / 0196261390 124 0149637 CAR CMERCIALIZADORA SA DE'))
    .toBe('SPEI RECIBIDOCITI MEXICO / # # # CAR CMERCIALIZADORA SA DE');
});

test('palabrasProveedor: deja la palabra que distingue al proveedor', () => {
  expect(palabrasProveedor('VALVULAS URREA')).toEqual(['VALVULAS', 'URREA']);
  expect(palabrasProveedor('GRUPO COMERCIAL ROTOPLAS')).toEqual(['ROTOPLAS']);
});

test('combinacion: una nota, o la suma de 2–3, con diferencia de centavos (051347 = 3 notas de Urrea)', () => {
  const n = (folio, total) => ({ folio, total });
  const notas = [n('0524182252', 19063.79), n('0524182249', 16156.76), n('0524182093', 4351.51), n('x', 100)];
  expect(combinacion(notas, 39572.06).map(x => x.folio).sort()).toEqual(['0524182093', '0524182249', '0524182252']);
  expect(combinacion([n('0524180250', 7661.41)], 7661.43).map(x => x.folio)).toEqual(['0524180250']); // 2 centavos
  expect(combinacion([n('a', 7661.41)], 7661.50)).toBeNull();
  expect(combinacion(notas, 19163.79).map(x => x.folio).sort()).toEqual(['0524182252', 'x']);
});

test('detalleCfdi: un UUID mal formado no consulta y regresa null', async () => {
  await expect(detalleCfdi('XYZ')).resolves.toBeNull();
  await expect(detalleCfdi('')).resolves.toBeNull();
});
