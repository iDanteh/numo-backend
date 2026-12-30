'use strict';

const mockDocs = jest.fn();
jest.mock('./ClienteCatalogo.model', () => ({
  ClienteCatalogo: { find: jest.fn(() => ({ limit: () => ({ lean: async () => mockDocs() }) })) }, CatalogoCarga: {},
}));
const { textoSpei, paresDeTexto, nombreEnTexto } = require('./huella-ordenante');
const { clientesPorConcepto } = require('./catalogo-clientes.service');

const NALDI = 'SPEI RECIBIDOBANCOPPEL / 0155734218 137 2912261pago se materialea Naldi Calle';
const T = 'pago se materialea Naldi Calle';

test('textoSpei: solo lo que escribió quien paga', () => {
  expect(textoSpei('BBVA', NALDI)).toBe(T);
  expect(textoSpei('Banamex', NALDI)).toBeNull();
  expect(textoSpei('BBVA', 'SPEI RECIBIDOSTP / 0155734218 646 2912261STRIPE PAYMENTS')).toBeNull();
});

test('nombreEnTexto: apellido cortado solo si el texto llegó a 30 caracteres', () => {
  expect(nombreEnTexto(T, 'NALDI CALLEJA')).toBe(true);
  expect(nombreEnTexto('pago Naldi Calle', 'NALDI CALLEJA')).toBe(false);
  expect(nombreEnTexto('pago Naldi Calleja', 'NALDI CALLEJA')).toBe(true);
  expect(nombreEnTexto('Pago de material-Naldi Calleja', 'NALDI CALLEJA')).toBe(true);
  expect(nombreEnTexto('Pago de material- Naldi Callej', 'NALDI CALLEJA')).toBe(true);
});

test('nombreEnTexto: no acepta nombres parciales, ajenos ni genéricos', () => {
  expect(nombreEnTexto(T, 'NALDI CALLEJA RUIZ')).toBe(false);
  expect(nombreEnTexto('Juan Perez Lopez', 'JUAN PEREZ')).toBe(false);
  expect(nombreEnTexto('Maria Juan Perez', 'JUAN PEREZ')).toBe(false);
  expect(nombreEnTexto('pago de material electrico', 'MATERIAL ELECTRICO')).toBe(false);
  expect(nombreEnTexto('pago Naldi', 'NALDI')).toBe(false);
});

test('paresDeTexto: sin palabras genéricas y con prefijo solo al final', () => {
  expect(paresDeTexto(T)).toEqual([{ a: 'NALDI', b: 'CALLE', prefijo: true }]);
  expect(paresDeTexto('pago de material')).toEqual([]);
});

test('clientesPorConcepto: uno solo sí; dos posibles, ninguno', async () => {
  mockDocs.mockReturnValueOnce([{ kid: '4667', nombre: 'NALDI CALLEJA ', rfc: 'R1' }, { kid: '1', nombre: 'NALDI CALLEJA RUIZ', rfc: 'R2' }]);
  expect(await clientesPorConcepto(T)).toEqual([{ kid: '4667', nombre: 'NALDI CALLEJA ', rfc: 'R1' }]);
  mockDocs.mockReturnValueOnce([{ kid: '1', nombre: 'ROSA CALLEJA', rfc: 'R1' }, { kid: '2', nombre: 'ROSA CALLEJAS', rfc: 'R2' }]);
  expect(await clientesPorConcepto('pago de los materiales Rosa Calle')).toEqual([]);
});
