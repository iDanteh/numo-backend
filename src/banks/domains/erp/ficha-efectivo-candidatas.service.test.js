'use strict';

jest.mock('../reportes-por-facturar/FichaEfectivo.model');

const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const { buscarCandidatas } = require('./ficha-efectivo-candidatas.service');

function fakeFindQuery(docs) {
  const query = {
    sort: jest.fn().mockReturnThis(),
    limit: jest.fn().mockReturnThis(),
    select: jest.fn().mockReturnThis(),
    lean: jest.fn().mockResolvedValue(docs),
  };
  return query;
}

describe('buscarCandidatas', () => {
  beforeEach(() => jest.clearAllMocks());

  it('requiere rfc', async () => {
    await expect(buscarCandidatas({})).rejects.toThrow('RFC requerido');
    expect(FichaEfectivo.find).not.toHaveBeenCalled();
  });

  it('siempre filtra estado vigente, sin filtros extra', async () => {
    FichaEfectivo.find.mockReturnValue(fakeFindQuery([]));

    await buscarCandidatas({ rfc: 'RFC123' });

    expect(FichaEfectivo.find).toHaveBeenCalledWith({ rfc: 'RFC123', estado: 'vigente' });
  });

  // Bug real (2026-12-17, reportado por el usuario: "se queda buscando" con año
  // sin folio en el buscador de erp-modal) — `anio` vivía anidado dentro del
  // `if (folio...)` y se ignoraba en silencio si llegaba sin folio.
  it('aplica el filtro anio aunque no venga folio', async () => {
    FichaEfectivo.find.mockReturnValue(fakeFindQuery([]));

    await buscarCandidatas({ rfc: 'RFC123', anio: 2026 });

    expect(FichaEfectivo.find).toHaveBeenCalledWith({ rfc: 'RFC123', estado: 'vigente', anio: 2026 });
  });

  it('folio+anio juntos siguen funcionando (comportamiento previo intacto)', async () => {
    FichaEfectivo.find.mockReturnValue(fakeFindQuery([]));

    await buscarCandidatas({ rfc: 'RFC123', folio: 42, anio: 2026 });

    expect(FichaEfectivo.find).toHaveBeenCalledWith({ rfc: 'RFC123', estado: 'vigente', folio: 42, anio: 2026 });
  });

  it('folio sin anio: filtra solo por folio (sin año no es exacto, pero no debe romper)', async () => {
    FichaEfectivo.find.mockReturnValue(fakeFindQuery([]));

    await buscarCandidatas({ rfc: 'RFC123', folio: 42 });

    expect(FichaEfectivo.find).toHaveBeenCalledWith({ rfc: 'RFC123', estado: 'vigente', folio: 42 });
  });

  it('ordena por createdAt descendente y respeta el límite por defecto (100)', async () => {
    const query = fakeFindQuery([]);
    FichaEfectivo.find.mockReturnValue(query);

    await buscarCandidatas({ rfc: 'RFC123' });

    expect(query.sort).toHaveBeenCalledWith({ createdAt: -1 });
    expect(query.limit).toHaveBeenCalledWith(100);
  });

  it('mapea los campos esperados, sin exponer detalle (ventas)', async () => {
    FichaEfectivo.find.mockReturnValue(fakeFindQuery([{
      _id: '507f1f77bcf86cd799439011',
      folio: 42, anio: 2026, sucursal: 'Centro', centroCostoId: 1,
      totales: { totalEntregar: 500 },
      fechaInicio: '2026-12-01T00:00:00Z', fechaFin: '2026-12-01T23:59:00Z',
      createdAt: '2026-12-01T00:00:00Z',
    }]));

    const res = await buscarCandidatas({ rfc: 'RFC123' });

    expect(res).toEqual([{
      id: '507f1f77bcf86cd799439011', folio: 42, anio: 2026, sucursal: 'Centro', centroCostoId: 1,
      importe: 500, fechaInicio: '2026-12-01T00:00:00Z', fechaFin: '2026-12-01T23:59:00Z',
      createdAt: '2026-12-01T00:00:00Z',
    }]);
    expect(res[0].detalle).toBeUndefined();
  });
});
