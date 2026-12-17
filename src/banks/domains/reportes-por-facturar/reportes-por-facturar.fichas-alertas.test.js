'use strict';

jest.mock('../users/permisos-solo-admin', () => ({ esAdmin: jest.fn() }));
jest.mock('../../../shared/services/email.service', () => ({ enviarCorreo: jest.fn(async () => true) }));
jest.mock('./VentaQuitadaFicha.model', () => ({ find: jest.fn(() => ({ lean: async () => [] })) }));

const { esAdmin } = require('../users/permisos-solo-admin');
const email = require('../../../shared/services/email.service');
const VentaQuitada = require('./VentaQuitadaFicha.model');
const alertas = require('./reportes-por-facturar.fichas-alertas');
const M = alertas.FichaAlertasConfig;

beforeEach(() => {
  jest.restoreAllMocks();
  email.enviarCorreo.mockClear();
});

test('sin configuración guardada: 30 días, sin correos, avisa quitar y agregar', async () => {
  jest.spyOn(M, 'findOne').mockReturnValue({ lean: async () => null });
  expect(await alertas.obtenerConfig()).toMatchObject({ diasAgregar: 30, correos: [], notificarQuitar: true, notificarAgregar: true, notificarCancelar: true });
});

test('solo el administrador guarda; valida días y correos', async () => {
  const upd = jest.spyOn(M, 'updateOne').mockResolvedValue({});
  jest.spyOn(M, 'findOne').mockReturnValue({ lean: async () => null });
  esAdmin.mockResolvedValue(false);
  await expect(alertas.guardarConfig({ diasAgregar: 10, correos: [] }, {})).rejects.toThrow(/administrador/);
  esAdmin.mockResolvedValue(true);
  await expect(alertas.guardarConfig({ diasAgregar: -1, correos: [] }, {})).rejects.toThrow(/días/);
  await expect(alertas.guardarConfig({ diasAgregar: 5, correos: 'malo' }, {})).rejects.toThrow(/Correo inválido/);
  await alertas.guardarConfig({ diasAgregar: 15, correos: 'A@x.mx, b@x.mx; a@x.mx', notificarQuitar: true, notificarAgregar: false }, { nombre: 'Admin' });
  expect(upd).toHaveBeenCalledWith({ clave: 'fichas-efectivo' }, { $set: expect.objectContaining({ diasAgregar: 15, correos: ['a@x.mx', 'b@x.mx'], notificarAgregar: false }) }, { upsert: true });
});

test('diaMinimoAgregar: N días atrás en hora de México; 0 = sin límite', () => {
  const ahora = new Date('2026-12-17T03:00:00Z'); // 16-dic 21:00 en México
  expect(alertas.diaMinimoAgregar(30, ahora)).toBe('2026-11-16');
  expect(alertas.diaMinimoAgregar(0, ahora)).toBeNull();
});

test('correo con quitadas (motivo y usuario) y agregadas; respeta los avisos apagados', () => {
  const ficha = { folio: 12006, sucursal: 'CEDIS', fechaInicio: '2026-12-16', fechaFin: '2026-12-16', totales: { totalEntregar: 402678.92 } };
  const quitados = [{ dia: '2026-12-16', remision: 'A0-1', cobro: 'CPF-1', cliente: 'JUAN <X>', importe: 100, motivo: 'SIN EFECTIVO' }];
  const agregados = [{ dia: '2026-12-15', remision: 'A0-2', importe: 50, fichaQuitaFolio: 12000, motivo: 'otro' }];
  const base = { correos: ['a@x.mx'], notificarQuitar: true, notificarAgregar: true };
  const c = alertas.armarCorreo({ config: base, ficha, usuario: 'Ana', quitados, agregados, motivoAgregar: 'LLEGÓ EL EFECTIVO' });
  expect(c.html).toContain('LLEGÓ EL EFECTIVO');
  // borrador = guardado + quitado − agregado
  const c2 = alertas.armarCorreo({ config: base, ficha: { ...ficha, totales: { totalEntregar: 950, ventaQuitada: 100, ventaAgregada: 50 } }, usuario: 'Ana', quitados, agregados });
  expect(c2.html).toContain('Total del borrador');
  expect(c2.html).toContain('$1,000.00');
  expect(c2.html).toContain('Total de la ficha guardada');
  expect(c2.html).toContain('$950.00');
  expect(c.subject).toBe('Ficha modificada 12006 · CEDIS · retiró 1 venta ($100.00) y agregó 1 venta ($50.00)');
  expect(c.html).toContain('NUMO · Fichas generadas, canceladas o modificadas');
  expect(c.html).toContain('Se modificó la ficha 12006');
  expect(c.html).toContain('Ana');
  expect(c.html).toContain('SIN EFECTIVO');
  expect(c.html).toContain('JUAN &lt;X&gt;');
  expect(c.html).toContain('12000');
  expect(alertas.armarCorreo({ config: { ...base, notificarQuitar: false }, ficha, usuario: 'Ana', quitados, agregados: [] })).toBeNull();
  expect(alertas.armarCorreo({ config: { ...base, correos: [] }, ficha, usuario: 'Ana', quitados, agregados })).toBeNull();
});

test('notificarAjustes manda el correo a los configurados y nunca truena', async () => {
  jest.spyOn(M, 'findOne').mockReturnValue({ lean: async () => ({ correos: ['a@x.mx'], notificarQuitar: true, notificarAgregar: true, diasAgregar: 30 }) });
  VentaQuitada.find.mockReturnValue({ lean: async () => [{ dia: '2026-12-15', remision: 'A0-2', importe: 50 }] });
  const ok = await alertas.notificarAjustes({ rfc: 'R', ficha: { folio: 1, sucursal: 'C', fechaInicio: '2026-12-16', fechaFin: '2026-12-16' }, usuario: 'Ana', quitados: [], agregadosIds: ['x'] });
  expect(ok).toBe(true);
  expect(email.enviarCorreo).toHaveBeenCalledWith(expect.objectContaining({ to: ['a@x.mx'] }));
  jest.spyOn(M, 'findOne').mockImplementation(() => { throw new Error('mongo'); });
  await expect(alertas.notificarAjustes({ rfc: 'R', ficha: {}, quitados: [{ importe: 1 }] })).resolves.toBe(false);
});

test('correo de cancelación: motivo y ventas que se regresan; apagado → null', () => {
  const ficha = { folio: 12006, sucursal: 'CEDIS', fechaInicio: '2026-12-16', fechaFin: '2026-12-16', totales: { totalEntregar: 10 } };
  const base = { correos: ['a@x.mx'], notificarCancelar: true };
  const c = alertas.armarCorreoCancelacion({ config: base, ficha, usuario: 'Admin', motivo: 'SE CAPTURÓ MAL',
    vuelvenASumar: [{ dia: '2026-12-16', remision: 'A0-1', importe: 100 }], regresanAPendientes: [{ dia: '2026-12-10', remision: 'A0-9', importe: 20, fichaQuitaFolio: 11990 }] });
  expect(c.subject).toBe('Ficha cancelada 12006 · CEDIS · se regresan 2 ventas');
  expect(c.html).toContain('SE CAPTURÓ MAL');
  expect(c.html).toContain('Vuelven a sumar en su día');
  expect(c.html).toContain('Regresan a &quot;Agregar&quot;');
  expect(c.html).toContain('A0-9');
  expect(alertas.armarCorreoCancelacion({ config: { ...base, notificarCancelar: false }, ficha, motivo: 'x' })).toBeNull();
  expect(alertas.armarCorreoCancelacion({ config: base, ficha, motivo: 'x' }).subject).toBe('Ficha cancelada 12006 · CEDIS · sin ventas por regresar');
});

test('formato editable: encabezado, asunto, título y pie con variables; vacío = el de fábrica', () => {
  const ficha = { folio: 7, sucursal: 'HIDALGO', fechaInicio: '2026-12-16', fechaFin: '2026-12-16', totales: { totalEntregar: 90, ventaQuitada: 10 } };
  const config = { correos: ['a@x.mx'], notificarQuitar: true, notificarAgregar: true, notificarCancelar: true,
    formato: { encabezado: 'TUBOS · Fichas', asuntoModificada: '[{sucursal}] ficha {folio} de {usuario}: {borrador} → {guardada}', tituloModificada: 'Cambios en {folio} del {fecha}', pie: 'Línea 1\nLínea 2', asuntoCancelada: '' } };
  const c = alertas.armarCorreo({ config, ficha, usuario: 'Ana', quitados: [{ importe: 10, motivo: 'm' }] });
  expect(c.subject).toBe('[HIDALGO] ficha 00007 de Ana: $100.00 → $90.00');
  expect(c.html).toContain('TUBOS · Fichas');
  expect(c.html).toContain('Cambios en 00007 del 16/12/26');
  expect(c.html).toContain('Línea 1<br>Línea 2');
  expect(alertas.armarCorreoCancelacion({ config, ficha, usuario: 'Ana', motivo: 'x' }).subject).toBe('Ficha cancelada 00007 · HIDALGO · sin ventas por regresar');
});

test('vista previa solo para el administrador y sin enviar', async () => {
  esAdmin.mockResolvedValue(false);
  await expect(alertas.vistaPrevia({}, {})).rejects.toThrow(/administrador/);
  esAdmin.mockResolvedValue(true);
  const v = await alertas.vistaPrevia({ tipo: 'cancelada', formato: { tituloCancelada: 'Adiós {folio}' } }, { nombre: 'Admin' });
  expect(v.html).toContain('Adiós 12006');
  expect(email.enviarCorreo).not.toHaveBeenCalled();
});

test('correos de bloqueo y desbloqueo (fuera de plazo)', () => {
  const config = { correos: ['a@x.mx'], notificarBloqueo: true, notificarDesbloqueo: true };
  const ventas = [{ dia: '2026-11-10', remision: 'A0-1', importe: 100, fichaQuitaFolio: 11890, diasVencida: 7, motivo: 'no llegó' }];
  const b = alertas.armarCorreoBloqueo({ config, sucursal: 'CEDIS', ventas, desde: '2026-11-17' });
  expect(b.subject).toBe('Fichas bloqueadas · CEDIS · 1 venta fuera de plazo ($100.00)');
  expect(b.html).toContain('Se bloquearon las fichas de CEDIS');
  expect(b.html).toContain('17/11/26');
  const d = alertas.armarCorreoDesbloqueo({ config, sucursal: 'CEDIS', ventas, motivo: 'INCAPACIDAD', usuario: 'Ana', siguenBloqueadas: 2 });
  expect(d.subject).toBe('Fichas desbloqueadas · CEDIS · autorizó 1 venta fuera de plazo ($100.00)');
  expect(d.html).toContain('INCAPACIDAD');
  expect(d.html).toContain('sigue bloqueada');
  expect(alertas.armarCorreoBloqueo({ config: { ...config, notificarBloqueo: false }, sucursal: 'CEDIS', ventas })).toBeNull();
});
