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

function extraerHuella(banco, concepto, pdf = null) {
  const h = _huellaConcepto(banco, concepto);
  // 2026-12-16 (pedido del usuario): quién pagó según el estado de cuenta en PDF (m.ordenantePdf).
  // La cuenta / CLABE del PDF es más firme que la referencia SPEI; si el concepto ya trae la cuenta,
  // CLABE o emisor se queda esa (es la que traen también los meses sin PDF).
  if (h && h.tipo !== 'referencia') return h;
  return huellaDePdf(pdf) ?? h;
}

/**
 * Todas las huellas del depósito: la principal (extraerHuella) más la del concepto y la del PDF
 * cuando son distintas. El rastro aprende con todas, para que la referencia SPEI que ya se conocía
 * no se pierda al llegar la CLABE del estado de cuenta (2026-12-16).
 */
function huellasDe(banco, concepto, pdf = null) {
  const lista = [extraerHuella(banco, concepto, pdf), _huellaConcepto(banco, concepto), huellaDePdf(pdf)].filter(Boolean);
  return lista.filter((h, i) => lista.findIndex(x => x.clave === h.clave) === i);
}

/**
 * Huella desde lo leído del estado de cuenta en PDF: CLABE de 18 dígitos (BBVA la trae con "00"
 * adelante, 20 dígitos) o la cuenta Azteca de 14 dígitos (traspasos entre cuentas Azteca).
 */
function huellaDePdf(pdf) {
  const c = String(pdf?.cuenta ?? '').replace(/\D/g, '');
  if (!c) return null;
  const v = c.length === 20 && c.startsWith('00') ? c.slice(2) : c;
  if (v.length !== 18 && v.length !== 14) return null;
  return { tipo: 'clabe', valor: v, clave: `CLABE:${v}`, dePdf: true };
}

function _huellaConcepto(banco, concepto) {
  const t = String(concepto ?? '');
  let m;
  if (banco === 'BBVA' && (m = t.match(/\bBNET\s+(\d{10})\b/))) {
    return { tipo: 'cuenta', valor: m[1], clave: `BBVA-CTA:${m[1]}` };
  }
  // 2026-12-14 (pedido del usuario, 063439 MINI ABASTOS): "TRANSFER BBVA 00742112 L / 29 0142953528
  // MAB0101138L5 FACTURAS VARIAS": la cuenta BBVA de 10 dígitos que paga va después de "/ <clave>".
  if (banco === 'BBVA' && (m = t.match(/^TRANSFER BBVA\b.*?\/\s*\S{1,4}\s+(\d{10})\b/i))) {
    return { tipo: 'cuenta', valor: m[1], clave: `BBVA-CTA:${m[1]}` };
  }
  // 2026-12-14: BBVA Net Cash "DEPOSITO DE TERCERO / REFBNTC<8 dígitos> <texto> BMRCASH": la referencia
  // BNTC es fija de la empresa que paga (REFBNTC00357405 064886 = 054701 ABARROTES LA SOLEDAD).
  if (banco === 'BBVA' && (m = t.match(/\bREF(BNTC\d{6,10})\b/i)) && !RE_PLATAFORMA_SPEI.test(t)) {
    const v = m[1].toUpperCase();
    return { tipo: 'netcash', valor: v, clave: `NETCASH:${v}` };
  }
  if (banco === 'Santander' && (m = t.match(/(?:^|\s)(\d{18})\s*$/))) {
    return { tipo: 'clabe', valor: m[1], clave: `CLABE:${m[1]}` };
  }
  if (banco === 'Banamex' && (m = t.match(/Nombre del Emisor:\s*([^|]+)/i))) {
    const v = _norm(m[1]);
    if (v.length >= 4) return { tipo: 'emisor', valor: v, clave: `EMISOR:${v}` };
  }
  // 2026-12-15 (pedido del usuario): BBVA "SITC2C1 / 540739606357750 GRUPO CHILI GUAJILI S A PROMO2182246"
  // (transferencias en lote, una por nota): después del número viene el nombre de quien paga y su
  // referencia fija. 348 depósitos así, todos del mismo cliente.
  if (banco === 'BBVA' && (m = t.match(/^SITC\S* \/ \d{10,20} (.+)$/i))) {
    const v = _norm(m[1]);
    if (v.replace(/[^A-Z]/g, '').length >= 4) return { tipo: 'ordenante', valor: v, clave: `ORDENANTE:${v}` };
  }
  // 2026-12-14 (pedido del usuario): BBVA "SPEI RECIBIDO<BANCO> / <aut> <clave> <referencia 7><concepto>"
  // no trae quién pagó; el rastro (débil) es banco de origen + referencia numérica + concepto que
  // escribe el cliente (suelen repetirlos). Se aprende cuando un depósito así se liga en Bancos.
  if (banco === 'BBVA' && (m = t.match(/^SPEI RECIBIDO(.+?) \/ \d+ (\d{3}) (\d{7})(.*)$/))) {
    if (RE_PLATAFORMA_SPEI.test(t)) return null;
    const origen = _norm(m[1]) || BANCOS_CLABE[m[2]] || m[2];
    const ref = m[3];
    const texto = _norm(m[4]);
    // Referencia que es la FECHA del SPEI (BANORTE 0AAMMDD "0261002", BANAMEX 0DDMMAA "0121226",
    // BANCOPPEL DDMMAA+dígito "1512260"): la ponen igual a todos los que pagan ese día → no identifica
    // a nadie (2026-12-14, 050501). Queda solo el texto, si trae una palabra que distinga a quien paga
    // (2026-12-15, 065447 "Material Vicaf" = FELIPE DE JESUS VICENTE CASTILLO, 7 pagos así).
    if (_esFechaRef(ref)) {
      if (!_textoDistintivo(texto)) return null;
      const v = `${origen} ${texto}`;
      return { tipo: 'referencia', valor: v, clave: `SPEI:${v}` };
    }
    const refTrivial = /^0*\d?$/.test(ref);
    if (refTrivial && texto.replace(/\s/g, '').length < 6) return null;
    const v = `${origen} ${ref}${texto ? ` ${texto}` : ''}`;
    return { tipo: 'referencia', valor: v, clave: `SPEI:${v}` };
  }
  return null;
}

/** ¿La referencia de 7 dígitos es una fecha 0AAMMDD, 0DDMMAA o DDMMAA+dígito (años 2024–2029)? */
function _esFechaRef(ref) {
  const ok = (aa, mm, dd) => +aa >= 24 && +aa <= 29 && +mm >= 1 && +mm <= 12 && +dd >= 1 && +dd <= 31;
  let m = String(ref).match(/^0(\d{2})(\d{2})(\d{2})$/);
  if (m && (ok(m[1], m[2], m[3]) || ok(m[3], m[2], m[1]))) return true;
  // BANCOPPEL (2026-12-15): DDMMAA + un dígito ("1512260", "2711261").
  m = String(ref).match(/^(\d{2})(\d{2})(\d{2})\d$/);
  return !!m && ok(m[3], m[2], m[1]);
}

// Palabras que escribe cualquiera: solas no distinguen a quien paga.
const PALABRAS_GENERICAS = new Set(('PAGO PAGOS PAG FACTURA FACTURAS FACT FACTS FAC MATERIAL MATERIALES MATERIA ELECTRICO '
  + 'ELECTRICOS ELECTRICA COMPRA COMPRAS ABONO ABONOS NOTA NOTAS COTIZACION COT TRANSFERENCIA TRANSF SPEI ENVIO VARIOS '
  + 'VARIAS PEDIDO REMISION TUBERIA PLOMERIA CLIENTE MERCANCIA PRODUCTO PRODUCTOS SERVICIO DEPOSITO CUENTA PARA '
  + 'CON DEL LOS LAS UNA OBRA FOLIO TICKET VENTA RESTO SALDO TOTAL ANTICIPO LIQUIDACION FINIQUITO GRACIAS '
  // El nombre de la propia empresa y los textos que pone el banco cuando no hay concepto.
  + 'CAR COMERCIALIZADORA COMERCIALIZ TUBOS CONEXIONES TUBO INFORMACION INFORMACI INFORMADO DATO DATOS '
  + 'INTERBANCARIO INTERBANCARIA TERMINACION CABLE CONCEPTO REFERENCIA').split(' '));

/** ¿El texto trae alguna palabra (4+ letras) que no sea genérica? ("MATERIAL VICAF" sí, "PAGO DE MATERIAL" no). */
function _textoDistintivo(texto) {
  return String(texto ?? '').split(' ').some(p => /^[A-Z]{4,}$/.test(p) && !PALABRAS_GENERICAS.has(p));
}

// Plataformas / agregadores: el mismo concepto lo usan muchos clientes.
const RE_PLATAFORMA_SPEI = /STRIPE|SHOPIFY|MERCADO\s*\*?\s*PAGO|OPENMX|OPENPAY|PAYPAL|CLIP\b|CONEKTA|NETPAY/i;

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

/**
 * ¿El emisor de Banamex es este nombre del catálogo? Todas las palabras del emisor
 * están en el nombre; Banamex corta el emisor a 30 caracteres, así que la última
 * palabra puede venir incompleta (basta con que sea el inicio de una palabra).
 */
function coincideEmisor(emisor, nombre) {
  const pe = _palabras(emisor);
  const pn = _palabras(nombre);
  if (!pe.length || !pn.length) return false;
  const cortado = _norm(emisor).length >= 29;
  // Cada palabra del emisor usa una palabra distinta del nombre ("FLORES FLORES" pide dos FLORES).
  const libres = [...pn];
  const usar = i => { libres.splice(i, 1); return true; };
  const completas = pe.slice(0, cortado ? -1 : undefined);
  for (const p of completas) {
    const i = libres.indexOf(p);
    if (i < 0) return false;
    usar(i);
  }
  if (!cortado) return true;
  const ult = pe[pe.length - 1];
  const i = libres.findIndex(q => q.startsWith(ult));
  return i >= 0;
}

/** Palabras para buscar un emisor en el catálogo: las 2 más largas (sin la última si viene cortada). */
function palabrasEmisor(emisor) {
  let ps = _palabras(emisor);
  if (_norm(emisor).length >= 29 && ps.length > 1) ps = ps.slice(0, -1);
  return [...new Set(ps)].sort((a, b) => b.length - a.length).slice(0, 2);
}

/**
 * Folios de venta/factura que el cliente escribió en el concepto: 9 dígitos que empiezan
 * con año y mes (26 12 xxxxx), con serie opcional ("A0 260912926", "A0261202542",
 * "pago facts 260608436"). Los de 6 dígitos ("C0 418516", "COT D0 427479") son
 * cotizaciones/pedidos, no facturas: no se toman.
 */
function extraerFolios(concepto) {
  const t = String(concepto ?? '').toUpperCase();
  const vistos = new Map();
  for (const m of t.matchAll(/([A-Z])[0O]\s?-?\s?(2[5-9](?:0[1-9]|1[0-2])\d{5})(?!\d)/g)) {
    vistos.set(m[2], { serie: `${m[1]}0`, folio: m[2] });
  }
  for (const m of t.matchAll(/(?<![0-9A-Z])(2[5-9](?:0[1-9]|1[0-2])\d{5})(?!\d)/g)) {
    if (!vistos.has(m[1])) vistos.set(m[1], { serie: null, folio: m[1] });
  }
  return [...vistos.values()].slice(0, 5);
}

/**
 * Folio CORTO en el concepto (2026-12-14, "Pago fact AO 5735" = A0-261205735): serie (con O o 0)
 * y los últimos 3 a 5 dígitos. Solo sirve junto con el importe (ver _clientesPorTerminacion).
 * @returns {{serie: string, terminacion: string}[]}
 */
function extraerFoliosCortos(concepto) {
  const t = String(concepto ?? '').toUpperCase();
  const vistos = new Map();
  // Varias seguidas de la misma serie: "AO 5706 5728", "A0 5706, 5728 Y 5730" (2026-12-14, BBVA 064915).
  for (const m of t.matchAll(/(?<![A-Z0-9])([A-Z])[0O]\s?-?\s?(\d{3,5}(?!\d)(?:(?:\s*[,\/-]\s*|\s+(?:Y\s+)?)\d{3,5}(?!\d))*)/g)) {
    for (const d of m[2].match(/\d{3,5}/g)) {
      const k = `${m[1]}0|${d}`;
      if (!vistos.has(k)) vistos.set(k, { serie: `${m[1]}0`, terminacion: d });
    }
  }
  return [...vistos.values()].slice(0, 5);
}

/** Texto libre que escribió quien paga en un "SPEI RECIBIDO" de BBVA (null si es otro concepto o una plataforma). */
function textoSpei(banco, concepto) {
  const t = String(concepto ?? '').trim();
  if (banco !== 'BBVA' || RE_PLATAFORMA_SPEI.test(t)) return null;
  return t.match(/^SPEI RECIBIDO.+? \/ \d+ \d{3} \d{7}(.*)$/)?.[1].trim() || null;
}

// BBVA corta el texto del SPEI a 30 caracteres: solo entonces la última palabra puede venir incompleta.
const LARGO_TEXTO_SPEI = 30;
// "material-Naldi", "material_Naldi": el guion separa palabras.
const _palabrasTexto = t => _palabras(String(t ?? '').replace(/[-_]+/g, ' '));
const _generica = p => !p || !/^[A-Z]+$/.test(p) || PALABRAS_GENERICAS.has(p)
  || [...PALABRAS_GENERICAS].some(g => g.length >= 7 && p.startsWith(g)); // "MATERIALEA"

/** Pares de palabras seguidas del texto, para buscar en el catálogo; `prefijo` = la segunda puede venir cortada. */
function paresDeTexto(texto) {
  const ps = _palabrasTexto(texto);
  const cortado = String(texto ?? '').trim().length >= LARGO_TEXTO_SPEI;
  const out = [];
  for (let i = 0; i + 1 < ps.length; i++) {
    if (_generica(ps[i]) || _generica(ps[i + 1])) continue;
    out.push({ a: ps[i], b: ps[i + 1], prefijo: cortado && i + 2 === ps.length && ps[i + 1].length >= 4 });
  }
  return out;
}

/**
 * ¿El texto trae el nombre COMPLETO de este cliente? (2026-12-29, "pago se materialea Naldi Calle" =
 * NALDI CALLEJA). Todas sus palabras, seguidas y en orden, mínimo dos que no sean genéricas; antes y
 * después no puede haber otra palabra de nombre ("JUAN PEREZ LOPEZ" no es JUAN PEREZ).
 */
function nombreEnTexto(texto, nombre) {
  const pt = _palabrasTexto(texto);
  const pn = _palabras(nombre);
  if (pn.length < 2 || pn.filter(p => !_generica(p)).length < 2) return false;
  const cortado = String(texto ?? '').trim().length >= LARGO_TEXTO_SPEI;
  for (let i = 0; i + pn.length <= pt.length; i++) {
    const fin = i + pn.length;
    const ok = pn.every((p, k) => pt[i + k] === p
      || (cortado && k === pn.length - 1 && fin === pt.length && pt[i + k].length >= 4 && p.startsWith(pt[i + k])));
    if (ok && _generica(pt[i - 1]) && _generica(pt[fin])) return true;
  }
  return false;
}

module.exports = { textoSpei, paresDeTexto, nombreEnTexto, extraerHuella, huellasDe, huellaDePdf, bancoOrigen, mismoCliente, palabraBusqueda, coincideEmisor, palabrasEmisor, extraerFolios, extraerFoliosCortos, _palabras, _norm };
