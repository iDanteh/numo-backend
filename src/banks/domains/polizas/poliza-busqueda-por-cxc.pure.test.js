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
  it('prefiere el folio de contado si existe', () => {
    expect(elegirFolioContpaq({ contpaqFolioContado: 802, contpaqFolioCredito: 15 })).toBe(802);
  });

  it('usa el de crédito si no hay de contado', () => {
    expect(elegirFolioContpaq({ contpaqFolioContado: null, contpaqFolioCredito: 15 })).toBe(15);
  });

  it('devuelve null si no hay ninguno', () => {
    expect(elegirFolioContpaq({ contpaqFolioContado: null, contpaqFolioCredito: null })).toBeNull();
  });
});
