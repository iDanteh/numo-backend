'use strict';

jest.mock('./DiferenciaUmbral.model');

const DiferenciaUmbral = require('./DiferenciaUmbral.model');
const {
  listarUmbrales, crearUmbral, actualizarUmbral, eliminarUmbral,
} = require('./diferencia-umbral.service');

beforeEach(() => jest.clearAllMocks());

describe('listarUmbrales', () => {
  test('trae solo activos, ordenados ascendente por limiteSuperior', async () => {
    const sort = jest.fn().mockReturnValue({ lean: jest.fn().mockResolvedValue([{ nombre: 'Menor' }]) });
    DiferenciaUmbral.find.mockReturnValue({ sort });

    const resultado = await listarUmbrales();

    expect(DiferenciaUmbral.find).toHaveBeenCalledWith({ isActive: true });
    expect(sort).toHaveBeenCalledWith({ limiteSuperior: 1 });
    expect(resultado).toEqual([{ nombre: 'Menor' }]);
  });
});

describe('crearUmbral', () => {
  test('crea con los datos validados y creadoPor del usuario', async () => {
    DiferenciaUmbral.create.mockResolvedValue({ _id: 'u-1', nombre: 'Centavos', limiteSuperior: 1 });

    const resultado = await crearUmbral({ nombre: '  Centavos  ', limiteSuperior: '1' }, { _id: 'user-1', nombre: 'Ana' });

    expect(DiferenciaUmbral.create).toHaveBeenCalledWith({
      nombre: 'Centavos',
      limiteSuperior: 1,
      creadoPor: { userId: 'user-1', nombre: 'Ana' },
    });
    expect(resultado).toEqual({ _id: 'u-1', nombre: 'Centavos', limiteSuperior: 1 });
  });

  test('límite superior duplicado -> error de negocio claro, no un 500 crudo', async () => {
    const err = new Error('E11000 duplicate key');
    err.code = 11000;
    DiferenciaUmbral.create.mockRejectedValue(err);

    await expect(crearUmbral({ nombre: 'Otro', limiteSuperior: 1 }, {}))
      .rejects.toMatchObject({ message: 'Ya existe un umbral con ese límite superior', statusCode: 409 });
  });

  test('límite superior <= 0 -> rechazado antes de tocar el modelo', async () => {
    await expect(crearUmbral({ nombre: 'Malo', limiteSuperior: 0 }, {}))
      .rejects.toMatchObject({ statusCode: 400 });
    expect(DiferenciaUmbral.create).not.toHaveBeenCalled();
  });

  test('nombre vacío -> rechazado antes de tocar el modelo', async () => {
    await expect(crearUmbral({ nombre: '   ', limiteSuperior: 5 }, {}))
      .rejects.toMatchObject({ statusCode: 400 });
    expect(DiferenciaUmbral.create).not.toHaveBeenCalled();
  });
});

describe('actualizarUmbral', () => {
  test('actualiza un umbral activo existente', async () => {
    DiferenciaUmbral.findOneAndUpdate.mockResolvedValue({ _id: 'u-1', nombre: 'Nuevo', limiteSuperior: 10 });

    const resultado = await actualizarUmbral('u-1', { nombre: 'Nuevo', limiteSuperior: 10 });

    expect(DiferenciaUmbral.findOneAndUpdate).toHaveBeenCalledWith(
      { _id: 'u-1', isActive: true },
      { $set: { nombre: 'Nuevo', limiteSuperior: 10 } },
      { new: true, runValidators: true },
    );
    expect(resultado).toEqual({ _id: 'u-1', nombre: 'Nuevo', limiteSuperior: 10 });
  });

  test('id inexistente o inactivo -> NotFoundError', async () => {
    DiferenciaUmbral.findOneAndUpdate.mockResolvedValue(null);
    await expect(actualizarUmbral('no-existe', { nombre: 'X', limiteSuperior: 5 }))
      .rejects.toMatchObject({ statusCode: 404 });
  });
});

describe('eliminarUmbral', () => {
  test('soft-delete: marca isActive=false, nunca borra físico', async () => {
    DiferenciaUmbral.findOneAndUpdate.mockResolvedValue({ _id: 'u-1', isActive: false });

    const resultado = await eliminarUmbral('u-1');

    expect(DiferenciaUmbral.findOneAndUpdate).toHaveBeenCalledWith(
      { _id: 'u-1', isActive: true },
      { $set: { isActive: false } },
      { new: true },
    );
    expect(resultado).toEqual({ _id: 'u-1', isActive: false });
  });

  test('id inexistente o ya inactivo -> NotFoundError', async () => {
    DiferenciaUmbral.findOneAndUpdate.mockResolvedValue(null);
    await expect(eliminarUmbral('no-existe')).rejects.toMatchObject({ statusCode: 404 });
  });
});
