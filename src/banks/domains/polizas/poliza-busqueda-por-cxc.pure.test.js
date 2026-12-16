'use strict';

const { construirSerieFolio, elegirFolioContpaq } = require('./poliza-busqueda-por-cxc.pure');

describe('construirSerieFolio', () => {
  it('une serie y folioExterno con guion, igual que serieFolioVenta en cfdi-poliza-generator', () => {
    expect(construirSerieFolio({ serie: 'E0', folioExterno: '260700017' })).toBe('E0-260700017');
  });

  it('devuelve solo el folio si no hay serie', () => {
    expect(construirSerieFolio({ serie: null, folioExterno: '260700017' })).toBe('260700017');
  });

  it('devuelve solo la serie si no hay folioExterno', () => {
    expect(construirSerieFolio({ serie: 'E0', folioExterno: null })).toBe('E0');
  });

  it('devuelve null si no hay ni serie ni folioExterno', () => {
    expect(construirSerieFolio({ serie: null, folioExterno: null })).toBeNull();
  });
});

describe('elegirFolioContpaq', () => {
  // Devuelve { folio, tipo } (no un número pelado) para que la UI pueda aclarar si
  // el folio mostrado es de contado o de crédito -- CONTPAQ los lleva en columnas
  // separadas y un folio sin esa etiqueta es ambiguo (pedido explícito del usuario).
  it('prefiere el folio de contado si existe', () => {
    expect(elegirFolioContpaq({ contpaqFolioContado: 802, contpaqFolioCredito: 15 }))
      .toEqual({ folio: 802, tipo: 'contado' });
  });

  it('usa el de crédito si no hay de contado', () => {
    expect(elegirFolioContpaq({ contpaqFolioContado: null, contpaqFolioCredito: 15 }))
      .toEqual({ folio: 15, tipo: 'credito' });
  });

  it('devuelve null si no hay ninguno', () => {
    expect(elegirFolioContpaq({ contpaqFolioContado: null, contpaqFolioCredito: null })).toBeNull();
  });
});
