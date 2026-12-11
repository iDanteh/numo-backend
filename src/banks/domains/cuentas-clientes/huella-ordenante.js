'use strict';

/**
 * huella-ordenante.js
 * ─────────────────────────────────────────────────────────────────────────────
 * "Huella" de QUIÉN pagó un depósito, sacada del concepto del banco
 * (Reportes › Cuentas y clientes, 2026-12-10, pedido del usuario: "si una cuenta
 * depositó y se ligó a una factura de tal cliente quede guardado ese rastro").
 *
 * Solo lo que identifica al ordenante de forma estable (revisado con depósitos
 * reales de producción):
 *   • BBVA "PAGO CUENTA DE TERCERO / <aut> BNET <cuenta 10 dígitos> <texto>":
 *     la cuenta BBVA de quien paga.
 *   • Santander "ABONO TRANSFERENCIA SPEI | <texto>   <CLABE 18 dígitos>": la
 *     CLABE de quien paga (termina el concepto).
 *   • Banamex "... | Nombre del Emisor: <nombre> | ...": el nombre del ordenante
 *     (el banco lo corta a ~30 caracteres, siempre igual).
 * BBVA "SPEI RECIBIDO", Santander "ENLACE" y Azteca solo traen texto libre → sin
 * huella (null): con texto libre la sugerencia sería adivinanza.
 */

const _norm = s => String(s ?? '')
  .normalize('NFD').replace(/[̀-ͯ]/g, '')
  .toUpperCase()
  .replace(/[.,/\\;:"'()*]+/g, ' ')
  .replace(/\s+/g, ' ')
  .trim();

function extraerHuella(banco, concepto) {
  const t = String(concepto ?? '');
  let m;
  if (banco === 'BBVA' && (m = t.match(/\bBNET\s+(\d{10})\b/))) {
    return { tipo: 'cuenta', valor: m[1], clave: `BBVA-CTA:${m[1]}` };
  }
  if (banco === 'Santander' && (m = t.match(/(?:^|\s)(\d{18})\s*$/))) {
    return { tipo: 'clabe', valor: m[1], clave: `CLABE:${m[1]}` };
  }
  if (banco === 'Banamex' && (m = t.match(/Nombre del Emisor:\s*([^|]+)/i))) {
    const v = _norm(m[1]);
    if (v.length >= 4) return { tipo: 'emisor', valor: v, clave: `EMISOR:${v}` };
  }
  return null;
}

// Clave de banco (3 primeros dígitos de la CLABE) → nombre, para el banco de origen.
const BANCOS_CLABE = {
  '002': 'BANAMEX', '012': 'BBVA', '014': 'SANTANDER', '021': 'HSBC', '030': 'BAJIO', '036': 'INBURSA',
  '044': 'SCOTIABANK', '058': 'BANREGIO', '062': 'AFIRME', '072': 'BANORTE', '127': 'AZTECA', '137': 'BANCOPPEL',
  '638': 'NU MEXICO', '646': 'STP', '722': 'MERCADO PAGO', '728': 'SPIN BY OXXO',
};

/**
 * Banco desde el que se hizo la transferencia (aunque el concepto no traiga la
 * cuenta): BBVA "SPEI RECIBIDO<BANCO> / <referencia> <clave> …" (la referencia de
 * 10 dígitos cambia en cada SPEI, no es la cuenta), Banamex "Institución Emisora:",
 * Santander por la clave de la CLABE. Azteca "MERCADO*PAGO". null si no se sabe.
 */
function bancoOrigen(banco, concepto) {
  const o = _bancoOrigen(banco, concepto);
  return o && /^MERCADO ?PAGO/.test(o) ? 'MERCADO PAGO' : o;
}

function _bancoOrigen(banco, concepto) {
  const t = String(concepto ?? '');
  let m;
  if (banco === 'BBVA' && (m = t.match(/^SPEI RECIBIDO(.+?) \/ \d+ (\d{3}) /))) return _norm(m[1]) || BANCOS_CLABE[m[2]] || null;
  if (banco === 'Banamex' && (m = t.match(/Instituci[oó]n Emisora:\s*([^|]+)/i))) return _norm(m[1]) || null;
  if (banco === 'Santander' && (m = t.match(/(?:^|\s)(\d{3})\d{15}\s*$/))) return BANCOS_CLABE[m[1]] || null;
  if (/MERCADO\s*\*?\s*PAGO/i.test(t)) return 'MERCADO PAGO';
  return null;
}

// Palabras que no distinguen a un cliente (régimen, artículos) — para comparar
// el nombre de la factura con el de Kore y para elegir la palabra de búsqueda.
const PALABRAS_VACIAS = new Set(['S', 'A', 'C', 'V', 'SA', 'DE', 'CV', 'SC', 'RL', 'SRL', 'SAPI', 'SAB', 'AC', 'SPR', 'Y', 'LA', 'EL', 'LOS', 'LAS', 'DEL']);
const _palabras = nombre => _norm(nombre).split(' ').filter(p => p && !PALABRAS_VACIAS.has(p));

/** ¿Es el mismo cliente? Todas las palabras del nombre más corto están en el otro. */
function mismoCliente(a, b) {
  const pa = _palabras(a);
  const pb = _palabras(b);
  if (!pa.length || !pb.length) return false;
  const [corto, largo] = pa.length <= pb.length ? [pa, new Set(pb)] : [pb, new Set(pa)];
  return corto.every(p => largo.has(p));
}

/** Palabra más distintiva del nombre (la más larga) para buscar en Kore, que filtra por palabra. */
function palabraBusqueda(nombre) {
  const ps = _palabras(nombre);
  if (!ps.length) return _norm(nombre).split(' ')[0] || null;
  return ps.reduce((a, b) => (b.length > a.length ? b : a));
}

module.exports = { extraerHuella, bancoOrigen, mismoCliente, palabraBusqueda, _norm };
