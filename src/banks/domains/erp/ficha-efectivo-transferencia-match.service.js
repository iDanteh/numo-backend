'use strict';

// ficha-efectivo-transferencia-match.service.js — reemplazo de caja-transferencia-match.service.js
// (2026-12-17, roadmap avisado por el usuario: deprecar "Transferencias entre cajas" en favor
// de sugerencias basadas en Fichas de efectivo). Candidato = BankMovement "Depósito en efectivo"
// (categoria normalizada), sin erpLinks, status !== 'identificado', dentro de una ventana de
// días desde fechaFin de la ficha. Ahí donde el original anclaba en CajaTransferencia.fechaRecepcion
// y matcheaba contra CajaTransferencia.monto, acá se ancla en FichaEfectivoMatch.fechaFin y
// se matchea contra FichaEfectivoMatch.importe (totales.totalEntregar de la ficha).
//
// Ventana de días: clave de Configuraciones Globales PROPIA (sección 'bancos'), deliberadamente
// NO la misma que TRANSFERENCIAS_DATE_WINDOW_DAYS (transferencias de caja) ni la del motor de
// coincidencia ERP↔CxC — son procesos conceptualmente distintos, acoplarlas haría que ajustar
// uno afecte a los otros sin querer (mismo criterio que el original).
//
// AJUSTE 2026-12-17 #1 (pedido explícito del usuario): fechaFin de una Ficha de efectivo es
// SIEMPRE anterior al depósito real (se cierra el periodo primero, el efectivo se deposita
// después) — a diferencia de caja-transferencia-match.service.js (que SÍ necesitaba ±ventana,
// porque fechaRecepcion de Kore podía caer antes o después del depósito real), acá la ventana
// es SOLO hacia adelante: [fechaFin, fechaFin + ventanaDias].
//
// AJUSTE 2026-12-17 #2 (pedido explícito del usuario, caso real: una ficha de $395,475.00 se
// depositó en 2 exhibiciones, $350,475.00 + $45,000.00, porque no entraba en una sola boleta de
// depósito): a diferencia de caja-transferencia-match.service.js y de la política 1:1 original
// de este mismo archivo (2026-09-08: "con suficientes movimientos elegibles, las coincidencias
// de suma son inevitables y no tienen ninguna señal real de correlación"), ACÁ síse buscan
// combinaciones de 2 o 3 depósitos elegibles cuya suma calce con el importe de la ficha. El
// riesgo de falsos positivos que motivó la política 1:1 original era sobre TODOS los
// movimientos "Depósito en efectivo" del banco sin acotar; acá el pool ya viene muy acotado
// (ventana corta, solo hacia adelante, por banco de la MISMA ficha) — el riesgo real de una
// coincidencia de suma espuria es bajo, y el beneficio (cubrir el caso real de depósito
// partido en 2+ exhibiciones) lo justifica. Tope MAX_COMBINACION=3: una ficha partida en más
// de 3 depósitos es un caso no visto en la práctica: pedirlo requeriría ampliar este tope.
const MAX_COMBINACION = 3;

const BankMovement = require('../banks/BankMovement.model');
const { ERP_TOLERANCE } = require('../banks/bank.service');
const FichaEfectivo = require('../reportes-por-facturar/FichaEfectivo.model');
const globalConfigService = require('../../../shared/services/global-config.service');

// AJUSTE 2026-12-17 (pedido explícito del usuario, caso real: ficha depositada el día +7
// desde el cierre del periodo, fuera del default anterior de 5) — sube a 10. Mismo valor
// sembrado en seed-global-config-banks.js para FICHA_EFECTIVO_TRANSFERENCIA_DATE_WINDOW_DAYS.
const VENTANA_DEFAULT_DIAS = 10;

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

// Busca combinaciones de 2 y 3 elegibles (ver AJUSTE #2 arriba) cuya suma calce con `importe`.
// Fuerza bruta O(n²)/O(n³) deliberada — simple de auditar, y el pool que recibe ya está acotado
// (ventana corta + 1 ficha a la vez), nunca el universo completo de depósitos del banco.
function _combinacionesSumando(elegibles, importe) {
  const resultados = [];
  const n = elegibles.length;

  for (let i = 0; i < n; i++) {
    for (let j = i + 1; j < n; j++) {
      const suma2 = (elegibles[i].deposito ?? 0) + (elegibles[j].deposito ?? 0);
      if (_montosIguales(suma2, importe)) resultados.push([elegibles[i], elegibles[j]]);

      if (MAX_COMBINACION < 3) continue;
      for (let k = j + 1; k < n; k++) {
        const suma3 = suma2 + (elegibles[k].deposito ?? 0);
        if (_montosIguales(suma3, importe)) resultados.push([elegibles[i], elegibles[j], elegibles[k]]);
      }
    }
  }
  return resultados;
}

// A partir del pool ya filtrado por categoría+ventana de UNA ficha, arma la lista completa de
// grupos candidatos: primero los matches 1:1 exactos (cada uno su propio grupo, igual que
// siempre), después las combinaciones de 2-3 que suman el importe (ver AJUSTE #2).
function _armarGrupos(elegibles, importe) {
  const individuales = elegibles.filter(m => _montosIguales(m.deposito, importe)).map(m => [m]);
  const combinados = _combinacionesSumando(elegibles, importe);
  return [...individuales, ...combinados];
}

async function buscarCandidatos(match) {
  if (!match.fechaFin) return [];

  const ventanaDias = await _ventanaDias();
  // AJUSTE #1: solo hacia adelante — fechaFin siempre es anterior al depósito real.
  const desde = new Date(match.fechaFin);
  const hasta = new Date(match.fechaFin);
  hasta.setDate(hasta.getDate() + ventanaDias);

  const elegibles = await BankMovement.find({
    erpLinks: { $size: 0 },
    status:   { $ne: 'identificado' },
    fecha:    { $gte: desde, $lte: hasta },
  }).lean();
  const candidatos = elegibles.filter(m => _normalizarCategoria(m.categoria) === CATEGORIA_DEPOSITO_EFECTIVO);

  return _armarGrupos(candidatos, match.importe);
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

  // AJUSTE #1: unión de ventanas SOLO hacia adelante — [min(fechaFin), max(fechaFin)+ventana].
  const fechasMs = accionables.map(m => new Date(m.fechaFin).getTime());
  const desdeGlobal = new Date(Math.min(...fechasMs));
  const hastaGlobal = new Date(Math.max(...fechasMs) + msVentana);

  const elegibles = await BankMovement.find({
    erpLinks: { $size: 0 },
    status:   { $ne: 'identificado' },
    fecha:    { $gte: desdeGlobal, $lte: hastaGlobal },
  }).lean();
  const pool = elegibles.filter(m => _normalizarCategoria(m.categoria) === CATEGORIA_DEPOSITO_EFECTIVO);

  for (const m of accionables) {
    const desde = new Date(m.fechaFin).getTime();
    const hasta = desde + msVentana;
    const enVentana = pool.filter(mov => {
      const fechaMs = new Date(mov.fecha).getTime();
      return fechaMs >= desde && fechaMs <= hasta;
    });
    resultado.set(String(m._id), _armarGrupos(enVentana, m.importe));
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
  MAX_COMBINACION,
};
