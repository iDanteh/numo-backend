'use strict';

// Factura Global con tickets cobrados otro día (2026-12-08, caso CEDIS
// A0-261114493 del 27-nov: 19 tickets cobrados el 26-nov y solo salía el
// primero). Todos sus tickets deben salir el día de la global, sin duplicar
// los que ya tienen Cargo en la póliza del día del cobro y sin meter tickets
// que Kore liga a otra factura.
jest.mock('../banks/BankMovement.model', () => ({ find: jest.fn() }));
jest.mock('../../../visor/models/CFDI', () => ({
  find: jest.fn(() => ({ select: () => ({ lean: async () => [] }) })),
}));
jest.mock('../../../shared/models/postgres', () => ({
  Poliza: {}, PolizaMovimiento: {}, AccountPlan: {}, CfdiMappingRule: {}, CobroSucursalPendienteCobranza: {}, CentroCosto: {},
}));
jest.mock('../../../config/database.postgres', () => ({ sequelize: { query: jest.fn() } }));
jest.mock('../erp/erp-sync.service', () => ({
  obtenerSaldosFavor: jest.fn(), obtenerDesglosesCobroAlmacen: jest.fn(), obtenerDesglosesCobroAlmacenPorCentro: jest.fn(),
  obtenerSaldosFavorPorCentro: jest.fn(), sincronizarCuentasPendientes: jest.fn(), obtenerNombrePersonaTicket: jest.fn(), fotoEstadisticasErp: jest.fn(),
}));

const { sequelize } = require('../../../config/database.postgres');
const erp = require('../erp/erp-sync.service');
const { _prefetchAjustesFacturaPropia } = require('./cfdi-poliza-generator.service');

const RFC = 'CCO011113663';
const GLOBAL = {
  tipoDeComprobante: 'I', serie: 'A0', folio: '261114493', metodoPago: 'PUE',
  fecha: new Date('2026-11-27T20:00:00Z'), total: 400,
  receptor: { rfc: 'XAXX010101000' },
  documentosRelacionados: [
    { Serie: 'A0', Folio: '261000318' }, // ticket que ya traía ticketsPropioPorClave ([0])
    { Serie: 'A0', Folio: '261000401' }, // cobrado 26-nov, sin Cargo previo → debe salir
    { Serie: 'A0', Folio: '261000402' }, // cobrado 26-nov, YA con Cargo en la póliza del 26 → oculto
    { Serie: 'A0', Folio: '261000403' }, // Kore lo liga a OTRA factura → no entra
  ],
};
const cuenta = (folio, folioFactura, monto, nombre = 'EFECTIVO', claveSat = '01') => ({
  serieVenta: 'A0', folioVenta: folio, serieFactura: 'A0', folioFactura,
  cobros: [{
    fecha: '2026-11-26T18:00:00Z', claveCentro: 'A0', serieOrigen: 'ABO', monto,
    formasPago: [{ nombre, claveSat, monto }],
  }],
});

function preparar({ diasConCargo = [] } = {}) {
  erp.obtenerDesglosesCobroAlmacenPorCentro.mockResolvedValue([]);
  erp.obtenerSaldosFavorPorCentro.mockResolvedValue([]);
  const todas = {
    261000318: cuenta('261000318', '261114493', 100),
    261000401: cuenta('261000401', '261114493', 101, 'TARJETA', '04'),
    261000402: cuenta('261000402', '261114493', 102),
    261000403: cuenta('261000403', '261114999', 103),
  };
  erp.obtenerDesglosesCobroAlmacen.mockImplementation(async ({ folios }) => folios.map(f => todas[f]).filter(Boolean));
  erp.obtenerSaldosFavor.mockImplementation(async ({ folios }) => folios
    .filter(f => f === '261000401')
    .map(f => ({ serieVenta: 'A0', folioVenta: f, serieFactura: 'A0', folioFactura: '261114493', saldosFavorUsados: [], saldosFavorGenerados: [] })));
  sequelize.query.mockImplementation(async (sql) => (sql.includes("TO_CHAR(p.fecha, 'YYYY-MM-DD')") ? diasConCargo : []));
}

async function generar() {
  return _prefetchAjustesFacturaPropia(
    [{ cfdi: GLOBAL, rule: { cuentaCargo: '1101010003' } }],
    RFC,
    { centroPropioClave: 'A0', fechaDesde: new Date('2026-11-27T06:00:00Z'), fechaHasta: new Date('2026-11-28T05:59:59Z') },
  );
}

const porTicket = (r) => {
  const m = new Map();
  for (const fp of r.desglosePagoReal.get('A0|261114493') ?? []) {
    const arr = m.get(fp.folioVentaTicket) ?? [];
    arr.push(fp);
    m.set(fp.folioVentaTicket, arr);
  }
  return m;
};

describe('Factura Global: tickets cobrados otro día', () => {
  beforeEach(() => jest.clearAllMocks());

  test('salen todos los tickets ligados a la global, cada uno una sola vez', async () => {
    preparar();
    const m = porTicket(await generar());
    expect([...m.keys()].sort()).toEqual(['261000318', '261000401', '261000402']);
    for (const [, arr] of m) expect(arr).toHaveLength(1);
    expect(m.get('261000401')[0]).toMatchObject({ monto: 101, yaContabilizadoOtroDia: false });
    expect(m.get('261000402')[0]).toMatchObject({ monto: 102, yaContabilizadoOtroDia: false });
  });

  test('ticket que Kore liga a otra factura no entra a la global', async () => {
    preparar();
    const m = porTicket(await generar());
    expect(m.has('261000403')).toBe(false);
  });

  test('cobro que ya tiene Cargo en la póliza de su día se oculta (no duplica)', async () => {
    preparar({ diasConCargo: [{ serie: 'A0', folio: '261000402', dia: '2026-11-26' }] });
    const m = porTicket(await generar());
    expect(m.get('261000402')[0].yaContabilizadoOtroDia).toBe(true);
    expect(m.get('261000401')[0].yaContabilizadoOtroDia).toBe(false);
    const [sql, opts] = sequelize.query.mock.calls.find(([s]) => s.includes("TO_CHAR(p.fecha, 'YYYY-MM-DD')"));
    expect(sql).toContain('NOT IN (:etiquetas)');
    expect(opts.replacements.fechaInicio).toBe('2026-11-27');
    expect(opts.replacements.etiquetas).toEqual(['COBRO-PENDIENTE-FACTURA', 'COBRO-DIA-REAL']);
    expect(opts.replacements.pares.map(p => p.join('|')).sort()).toEqual(['A0|261000401', 'A0|261000402']);
  });

  test('Cargo en la póliza de OTRO día no oculta este cobro', async () => {
    preparar({ diasConCargo: [{ serie: 'A0', folio: '261000401', dia: '2026-11-20' }] });
    const m = porTicket(await generar());
    expect(m.get('261000401')[0].yaContabilizadoOtroDia).toBe(false);
  });

  test('si no se puede revisar la base, se ocultan (no se arriesga a duplicar)', async () => {
    preparar();
    sequelize.query.mockImplementation(async (sql) => {
      if (sql.includes("TO_CHAR(p.fecha, 'YYYY-MM-DD')")) throw new Error('db caída');
      return [];
    });
    const m = porTicket(await generar());
    expect(m.get('261000401')[0].yaContabilizadoOtroDia).toBe(true);
    expect(m.get('261000402')[0].yaContabilizadoOtroDia).toBe(true);
  });

  test('el Saldo a Favor de un ticket agregado se consulta una sola vez', async () => {
    preparar();
    await generar();
    const pedidos = erp.obtenerSaldosFavor.mock.calls.flatMap(([a]) => a.folios).filter(f => f === '261000401');
    expect(pedidos).toHaveLength(1);
  });
});
