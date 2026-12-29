'use strict';

// diferencia-umbral.service.js — Central de configuración › Bancos (sesión
// 2026-12-29, Tarea 4): CRUD de los umbrales configurables de la pestaña
// Diferencia de Conciliación Manual. Ver DiferenciaUmbral.model.js para el
// criterio de clasificación completo.

const DiferenciaUmbral = require('./DiferenciaUmbral.model');
const { BadRequestError, ConflictError, NotFoundError } = require('../../shared/errors/AppError');

/**
 * Umbrales activos, ordenados ascendente por limiteSuperior -- mismo orden que
 * usa clasificarPorUmbral() en el frontend para encontrar el primero que aplica.
 */
async function listarUmbrales() {
  return DiferenciaUmbral.find({ isActive: true }).sort({ limiteSuperior: 1 }).lean();
}

function _validar({ nombre, limiteSuperior }) {
  if (!nombre || !String(nombre).trim()) {
    throw new BadRequestError('El nombre del umbral es requerido');
  }
  const limite = Number(limiteSuperior);
  if (!Number.isFinite(limite) || limite <= 0) {
    throw new BadRequestError('El límite superior debe ser un número mayor a 0');
  }
  return { nombre: String(nombre).trim(), limiteSuperior: limite };
}

// Mongoose no expone el E11000 de la clave duplicada como un error de validación
// (lo lanza el driver, no el schema) -- sin este catch explícito, el usuario vería
// un 500 crudo con el mensaje interno de Mongo en vez de una razón de negocio clara.
async function _creando(fn) {
  try {
    return await fn();
  } catch (err) {
    if (err.code === 11000) {
      throw new ConflictError('Ya existe un umbral con ese límite superior');
    }
    throw err;
  }
}

async function crearUmbral(datos, user) {
  const { nombre, limiteSuperior } = _validar(datos);
  return _creando(() => DiferenciaUmbral.create({
    nombre,
    limiteSuperior,
    creadoPor: {
      userId: user?.userId ?? user?._id ?? user?.auth0Sub ?? null,
      nombre: user?.nombre ?? null,
    },
  }));
}

async function actualizarUmbral(id, datos) {
  const { nombre, limiteSuperior } = _validar(datos);
  return _creando(async () => {
    const umbral = await DiferenciaUmbral.findOneAndUpdate(
      { _id: id, isActive: true },
      { $set: { nombre, limiteSuperior } },
      { new: true, runValidators: true },
    );
    if (!umbral) throw new NotFoundError('Umbral');
    return umbral;
  });
}

async function eliminarUmbral(id) {
  const umbral = await DiferenciaUmbral.findOneAndUpdate(
    { _id: id, isActive: true },
    { $set: { isActive: false } },
    { new: true },
  );
  if (!umbral) throw new NotFoundError('Umbral');
  return umbral;
}

module.exports = {
  listarUmbrales,
  crearUmbral,
  actualizarUmbral,
  eliminarUmbral,
};
