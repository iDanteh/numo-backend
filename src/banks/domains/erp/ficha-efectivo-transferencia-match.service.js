'use strict';

// ficha-efectivo-transferencia-match.service.js — reemplazo de caja-transferencia-match.service.js
// (2026-12-17, roadmap avisado por el usuario: deprecar "Transferencias entre cajas" en favor
// de sugerencias basadas en Fichas de efectivo). Mismo algoritmo EXACTO que el original: candidato
// = BankMovement "Depósito en efectivo" (categoria normalizada), sin erpLinks, status !==
// 'identificado', monto exacto (tolerancia ERP_TOLERANCE) dentro de una ventana de días alrededor
// de una fecha ancla. Ahí donde el original anclaba en CajaTransferencia.fechaRecepcion y
// matcheaba contra CajaTransferencia.monto, acá se ancla en FichaEfectivoMatch.fechaFin y
// se matchea contra FichaEfectivoMatch.importe (totales.totalEntregar de la ficha). Deliberadamente 1:1 exacto, SIN
// combinaciones de 2+ movimientos (mismo criterio que el original, ver su comentario del
// 2026-09-08: con suficientes movimientos elegibles, las coincidencias de suma son inevitables
// y no tienen ninguna señal real de correlación).
//
// Ventana de días: clave de Configuraciones Globales PROPIA (sección 'bancos'), deliberadamente
// NO la misma que TRANSFERENCIAS_DATE_WINDOW_DAYS (transferencias de caja) ni la del motor de
// coincidencia ERP↔CxC — son procesos conceptualmente distintos, acoplarlas haría que ajustar
// uno afecte a los otros sin querer (mismo criterio que el original).
//
// CORRECCIÓN 2026-12-17 (bug real reportado por el usuario): este archivo NO necesitó cambios
// de lógica — ya era genérico contra `match.importe`/`match.fechaFin`/`match.fichaEfectivoId`.
// El fix real fue en FichaEfectivoMatch.model.js y su sync (1 match por ficha, no por banco;
// importe = totales.totalEntregar, nunca bancos[].importe que nunca se llena).

const BankMovement = require('../banks/BankMovement.model');
const { ERP_TOLERANCE } = require('../banks/bank.service');
const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const globalConfigService = require('../../../shared/services/global-config.service');

const VENTANA_DEFAULT_DIAS = 5;

async function _ventanaDias() {
  let valor;
  try {
    valor = await globalConfigService.getValue('bancos', 'FICHA_EFECTIVO_TRANSFERENCIA_DATE_WINDOW_DAYS');
  } catch (err) {
    if (err.message?.includes('No existe la configuración')) return VENTANA_DEFAULT_DIAS;
    throw err;
  }
  const dias = parseInt(valor, 10);
  return Number.isFinite(dias) && dias > 0 ? dias : VENTANA_DEFAULT_DIAS;
}

function _montosIguales(a, b) {
  return Math.abs((a ?? 0) - (b ?? 0)) <= ERP_TOLERANCE;
}

// Mismo normalizador EXACTO que caja-transferencia-match.service.js (mayúsculas + sin
// diacríticos + sin espacios de sobra) — duplicado a propósito en vez de importado: son
// servicios independientes (uno puede dejar de usarse sin arrastrar al otro) y la función
// es pura/sin estado, sin costo real de mantenerla en 2 lugares.
function _normalizarCategoria(str) {
  const sinDiacriticos = Array.from((str ?? '').normalize('NFD'))
    .filter((ch) => {
      const code = ch.codePointAt(0);
      return code < 0x0300 || code > 0x036f;
    })
    .join('');
  return sinDiacriticos.trim().toUpperCase();
}

const CATEGORIA_DEPOSITO_EFECTIVO = _normalizarCategoria('Depósito en efectivo');

// Exportada para que ficha-efectivo-transferencia-confirm.service.js re-valide con el MISMO
// criterio al confirmar (mismo motivo que el original: evitar que un candidato sugerido acá
// sea rechazado al confirmar por una comparación distinta).
function esCategoriaDepositoEfectivo(categoria) {
  return _normalizarCategoria(categoria) === CATEGORIA_DEPOSITO_EFECTIVO;
}

async function buscarCandidatos(match) {
  if (!match.fechaFin) return [];

  const ventanaDias = await _ventanaDias();
  const desde = new Date(match.fechaFin);
  desde.setDate(desde.getDate() - ventanaDias);
  const hasta = new Date(match.fechaFin);
  hasta.setDate(hasta.getDate() + ventanaDias);

  const elegibles = await BankMovement.find({
    erpLinks: { $size: 0 },
    status:   { $ne: 'identificado' },
    fecha:    { $gte: desde, $lte: hasta },
  }).lean();
  const candidatos = elegibles.filter(m => _normalizarCategoria(m.categoria) === CATEGORIA_DEPOSITO_EFECTIVO);

  const coincidencias = candidatos.filter(m => _montosIguales(m.deposito, match.importe));
  return coincidencias.map(m => [m]);
}

// Versión batch (mismo motivo que el original: 1 sola query cubriendo la unión de todas las
// ventanas individuales, en vez de N queries — ver comentario de caja-transferencia-match.service.js).
// Filtra además los matches cuya FichaEfectivo ya no esté 'vigente' (se canceló después de
// sincronizada) — no se puede confiar en que sigue vigente solo porque el FichaEfectivoMatch
// sigue 'pendiente' (cancelar una ficha es código de Daniel, no se toca para que avise acá).
async function buscarCandidatosBatch(matches) {
  const resultado = new Map(matches.map(m => [String(m._id), []]));
  const conFecha = matches.filter(m => m.fechaFin);
  if (conFecha.length === 0) return resultado;

  const fichaIds = [...new Set(conFecha.map(m => m.fichaEfectivoId))];
  const vigentesDocs = await FichaEfectivo.find({ _id: { $in: fichaIds }, estado: 'vigente' }).select('_id').lean();
  const vigentes = new Set(vigentesDocs.map(d => String(d._id)));
  const accionables = conFecha.filter(m => vigentes.has(m.fichaEfectivoId));
  if (accionables.length === 0) return resultado;

  const ventanaDias = await _ventanaDias();
  const msVentana = ventanaDias * 24 * 60 * 60 * 1000;

  const fechasMs = accionables.map(m => new Date(m.fechaFin).getTime());
  const desdeGlobal = new Date(Math.min(...fechasMs) - msVentana);
  const hastaGlobal = new Date(Math.max(...fechasMs) + msVentana);

  const elegibles = await BankMovement.find({
    erpLinks: { $size: 0 },
    status:   { $ne: 'identificado' },
    fecha:    { $gte: desdeGlobal, $lte: hastaGlobal },
  }).lean();
  const pool = elegibles.filter(m => _normalizarCategoria(m.categoria) === CATEGORIA_DEPOSITO_EFECTIVO);

  for (const m of accionables) {
    const desde = new Date(new Date(m.fechaFin).getTime() - msVentana);
    const hasta = new Date(new Date(m.fechaFin).getTime() + msVentana);
    const coincidencias = pool.filter(mov => {
      const fechaMov = new Date(mov.fecha);
      return fechaMov >= desde && fechaMov <= hasta && _montosIguales(mov.deposito, m.importe);
    });
    resultado.set(String(m._id), coincidencias.map(mov => [mov]));
  }
  return resultado;
}

module.exports = {
  buscarCandidatos,
  buscarCandidatosBatch,
  esCategoriaDepositoEfectivo,
  _ventanaDias,
  _normalizarCategoria,
  VENTANA_DEFAULT_DIAS,
};
