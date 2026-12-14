'use strict';

// erp.routes.ultimaCorridaFolioFiscal.test.js — cubre la persistencia del documento único
// ErpFolioFiscalUltimaCorrida (2026-12-07, pedido explícito del usuario: NO quiere
// historial, solo poder consultar la última corrida sin depender de SYNC_JOBS/TTL), el
// generador de Excel propio (_generarExcelFolioFiscal) y las 2 rutas nuevas. Archivo
// separado de erp.routes.recuperarFolioFiscal.test.js por el mismo motivo que ese archivo
// ya está separado de erp.routes.test.js: mocks propios de BankMovement.model sin
// arriesgar los demás tests.
jest.mock('../../shared/middleware/auth.real', () => ({
  authenticate: (req, _res, next) => {
    req.user = { _id: 'user-test', role: 'test-role', extraPermissions: [] };
    next();
  },
  permit: () => (req, res, next) => next(),
  // permitAny (addendum solicitud-cobro-numo-shopify) — requerido porque erp.routes.js ahora
  // la usa a nivel de módulo (GET /cuenta-por-serie-folio); este archivo no ejercita esa ruta.
  permitAny: () => (req, res, next) => next(),
}));

jest.mock('../../../shared/services/rbac-store', () => ({
  hasPermission:     jest.fn(),
  hasAllPermissions: jest.fn(),
  invalidate:        jest.fn(),
  getPermissions:    jest.fn(),
  roleExists:        jest.fn(),
}));

jest.mock('./kore-caja.service', () => ({
  KoreCajaError:                 class KoreCajaError extends Error {},
  koreTokenCache:                new Map(),
  obtenerCajaBaseUrl:            jest.fn().mockResolvedValue('http://kore.test'),
  obtenerSesionCaja:             jest.fn(),
  obtenerCuentasKore:            jest.fn(),
  aplicarCobroOperacion:         jest.fn(),
  aplicarCobroOperacionMultiple: jest.fn(),
  listarBancos:                  jest.fn(),
  listarFormasPago:              jest.fn(),
  buscarTransferenciasCajas:     jest.fn(),
}));

jest.mock('./erp-sync.service', () => ({ sincronizarCuentasPendientes: jest.fn() }));
jest.mock('../../../visor/models/CFDI', () => ({ findOne: jest.fn(() => ({ lean: jest.fn() })) }));
jest.mock('./CajaTransferencia.model');
jest.mock('./caja-transferencia-match.service', () => ({ buscarCandidatosBatch: jest.fn() }));
jest.mock('./caja-transferencia-confirm.service', () => ({ confirmarMatch: jest.fn() }));
jest.mock('./caja-transferencia-descartar-manual.service', () => ({ descartarManual: jest.fn() }));
jest.mock('./caja-transferencia-sync.service', () => ({ sincronizarTransferenciasCajasManual: jest.fn(), init: jest.fn() }));
jest.mock('./netpay-transacciones.service', () => ({ consultarTransaccionesNetpay: jest.fn() }));
jest.mock('../banks/BankMovement.model');
jest.mock('./ErpFolioFiscalUltimaCorrida.model');
jest.mock('../../../shared/services/global-config.service', () => ({ getValue: jest.fn() }));

const express   = require('express');
const request   = require('supertest');
const ExcelJS   = require('exceljs');
const router    = require('./erp.routes');
const BankMovement = require('../banks/BankMovement.model');
const ErpFolioFiscalUltimaCorrida = require('./ErpFolioFiscalUltimaCorrida.model');
const { sincronizarCuentasPendientes } = require('./erp-sync.service');
const globalConfigService = require('../../../shared/services/global-config.service');

const app = express();
app.use(express.json());
app.use('/api/erp', router);

beforeEach(() => {
  jest.clearAllMocks();
  globalConfigService.getValue.mockResolvedValue(null);
  ErpFolioFiscalUltimaCorrida.findOneAndUpdate.mockResolvedValue({});
});

function mockCandidatos(docs) {
  const lean = jest.fn().mockResolvedValue(docs);
  const select = jest.fn().mockReturnValue({ lean });
  BankMovement.find.mockReturnValue({ select });
  return { select, lean };
}

describe('_recuperarFolioFiscalJob persiste ErpFolioFiscalUltimaCorrida (documento único, upsert sin filtro)', () => {
  test('corrida "done" sin candidatos: persiste status=done con conteos en 0', async () => {
    mockCandidatos([]);

    await router._recuperarFolioFiscalJob(null, 'job-1', null, null);

    expect(ErpFolioFiscalUltimaCorrida.findOneAndUpdate).toHaveBeenCalledTimes(1);
    const [filtro, resumen, opciones] = ErpFolioFiscalUltimaCorrida.findOneAndUpdate.mock.calls[0];
    expect(filtro).toEqual({}); // sin filtro — upsert pisa el único documento
    expect(opciones).toMatchObject({ upsert: true });
    expect(resumen).toMatchObject({ status: 'done', total: 0, actualizados: 0, pendientes: 0, errores: 0 });
    expect(resumen.horaInicio).toBeInstanceOf(Date);
    expect(resumen.horaFin).toBeInstanceOf(Date);
  });

  test('corrida "done" con un folioFiscal recuperado: persiste el detalle completo para poder regenerar el Excel después', async () => {
    mockCandidatos([{
      _id: 'mov-1', folio: '099999', banco: 'BBVA', concepto: 'x', deposito: 1000, fecha: new Date(),
      erpLinks: [{ erpId: 'erp-1', serie: 'A0', folioExterno: '260900001', folioFiscal: null, conciliacionFinalizadaAt: null }],
      identificadoPor: [{ erpId: 'erp-1', userId: 'user-1', fechaId: new Date() }],
    }]);
    sincronizarCuentasPendientes.mockResolvedValue({ raw: [{ folioFiscal: 'UUID-REAL-123' }] });
    BankMovement.updateOne.mockResolvedValue({});

    await router._recuperarFolioFiscalJob(null, 'job-2', null, null);

    const [, resumen] = ErpFolioFiscalUltimaCorrida.findOneAndUpdate.mock.calls[0];
    expect(resumen).toMatchObject({ status: 'done', total: 1, actualizados: 1, pendientes: 0, errores: 0 });
    expect(resumen.detalles).toHaveLength(1);
    expect(resumen.detalles[0].links[0]).toMatchObject({ estado: 'recuperado', folioFiscal: 'UUID-REAL-123' });
  });

  test('un fallo al persistir NO rompe la corrida (ya hizo su trabajo real: recuperar folioFiscal)', async () => {
    mockCandidatos([]);
    ErpFolioFiscalUltimaCorrida.findOneAndUpdate.mockRejectedValue(new Error('Mongo caído'));

    await expect(router._recuperarFolioFiscalJob(null, 'job-3', null, null)).resolves.not.toThrow();
  });

  test('corrida con error fatal: persiste status=error con el mensaje, sin conteos', async () => {
    BankMovement.find.mockImplementation(() => { throw new Error('boom'); });

    await router._recuperarFolioFiscalJob(null, 'job-4', null, null);

    const [, resumen] = ErpFolioFiscalUltimaCorrida.findOneAndUpdate.mock.calls[0];
    expect(resumen).toMatchObject({ status: 'error', error: 'boom' });
  });
});

describe('GET /sync-erp-kore/folio-fiscal/ultima-corrida', () => {
  test('sin corrida previa en este ambiente: status null y pendientesEnVivo en 0', async () => {
    ErpFolioFiscalUltimaCorrida.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(null) });
    BankMovement.countDocuments.mockResolvedValue(0);

    const res = await request(app).get('/api/erp/sync-erp-kore/folio-fiscal/ultima-corrida');

    expect(res.status).toBe(200);
    expect(res.body).toMatchObject({ status: null, pendientesEnVivo: 0, hasReporte: false });
  });

  test('con corrida previa: combina el resumen guardado con el conteo EN VIVO (no el de la corrida)', async () => {
    ErpFolioFiscalUltimaCorrida.findOne.mockReturnValue({
      lean: jest.fn().mockResolvedValue({
        horaInicio: new Date('2026-12-07T07:00:00Z'), horaFin: new Date('2026-12-07T07:05:00Z'),
        status: 'done', total: 10, actualizados: 6, pendientes: 4, errores: 0,
        detalles: [{ estado: 'actualizado', links: [] }],
      }),
    });
    // El número en vivo es DISTINTO al "pendientes:4" de la corrida — a propósito, para
    // probar que el endpoint usa el conteo fresco y no el congelado de esa mañana.
    BankMovement.countDocuments.mockResolvedValue(7);

    const res = await request(app).get('/api/erp/sync-erp-kore/folio-fiscal/ultima-corrida');

    expect(res.status).toBe(200);
    expect(res.body).toMatchObject({ status: 'done', total: 10, actualizados: 6, errores: 0, pendientesEnVivo: 7, hasReporte: true });
    expect(res.body.pendientes).toBeUndefined(); // el conteo congelado de la corrida NO se expone — solo el en vivo
  });
});

describe('GET /sync-erp-kore/folio-fiscal/ultima-corrida/report', () => {
  test('sin corrida con detalle todavía: 404', async () => {
    ErpFolioFiscalUltimaCorrida.findOne.mockReturnValue({ lean: jest.fn().mockResolvedValue(null) });

    const res = await request(app).get('/api/erp/sync-erp-kore/folio-fiscal/ultima-corrida/report');

    expect(res.status).toBe(404);
  });

  // Mismo criterio que bank.routes.test.js ("responde con headers de descarga"): superagent
  // no parsea este content-type a Buffer por default, no se testea el body binario acá — el
  // contenido real del Excel (hojas/valores) se prueba abajo llamando a
  // _generarExcelFolioFiscal() directo, sin pasar por HTTP.
  test('con corrida disponible: responde con headers de descarga correctos', async () => {
    ErpFolioFiscalUltimaCorrida.findOne.mockReturnValue({
      lean: jest.fn().mockResolvedValue({
        detalles: [
          {
            movementId: 'mov-1', folio: '099999', banco: 'BBVA', fecha: new Date(), deposito: 1000,
            estado: 'actualizado',
            links: [{ erpId: 'erp-1', serie: 'A0', folioExterno: '260900001', estado: 'recuperado', folioFiscal: 'UUID-1' }],
          },
        ],
      }),
    });

    const res = await request(app).get('/api/erp/sync-erp-kore/folio-fiscal/ultima-corrida/report');

    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toBe('application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    expect(res.headers['content-disposition']).toMatch(/^attachment; filename="recuperar-folio-fiscal-\d{4}-\d{2}-\d{2}\.xlsx"$/);
  });
});

describe('_generarExcelFolioFiscal — distingue motivo real de "pendiente" por link', () => {
  test('separa sigue_pendiente (Kore aún sin folioFiscal) de fuera_de_ventana (ventana de reintento vencida)', async () => {
    const buffer = await router._generarExcelFolioFiscal([
      {
        movementId: 'mov-2', folio: '100001', banco: 'Banamex', fecha: new Date(), deposito: 500,
        estado: 'pendiente',
        links: [
          { erpId: 'erp-a', serie: 'A0', folioExterno: '111', estado: 'sigue_pendiente' },
          { erpId: 'erp-b', serie: 'A0', folioExterno: '222', estado: 'fuera_de_ventana' },
        ],
      },
    ]);

    const wb = new ExcelJS.Workbook();
    await wb.xlsx.load(buffer);
    const cxcCell = wb.getWorksheet('Pendientes').getRow(2).getCell(5).value;
    expect(cxcCell).toContain('Kore aún sin folioFiscal');
    expect(cxcCell).toContain('Fuera de ventana de reintento');
  });

  test('hoja Recuperados: solo filas estado=actualizado, con el folioFiscal obtenido por CxC', async () => {
    const buffer = await router._generarExcelFolioFiscal([
      {
        movementId: 'mov-1', folio: '099999', banco: 'BBVA', fecha: new Date(), deposito: 1000,
        estado: 'actualizado',
        links: [{ erpId: 'erp-1', serie: 'A0', folioExterno: '260900001', estado: 'recuperado', folioFiscal: 'UUID-1' }],
      },
      {
        movementId: 'mov-3', folio: '099998', banco: 'BBVA', fecha: new Date(), deposito: 200,
        estado: 'pendiente',
        links: [{ erpId: 'erp-2', serie: 'A0', folioExterno: '260900002', estado: 'sigue_pendiente' }],
      },
    ]);

    const wb = new ExcelJS.Workbook();
    await wb.xlsx.load(buffer);
    const wsRec = wb.getWorksheet('Recuperados');
    expect(wsRec.actualRowCount).toBe(2); // header + 1 fila — "pendiente" no aparece acá
    expect(wsRec.getRow(2).getCell(1).value).toBe('099999');
    expect(wsRec.getRow(2).getCell(5).value).toContain('UUID-1');
  });
});
