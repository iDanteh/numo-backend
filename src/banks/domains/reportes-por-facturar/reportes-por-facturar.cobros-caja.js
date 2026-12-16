'use strict';

/**
 * reportes-por-facturar.cobros-caja.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Renglones "EFECTIVO" y "SALDO A FAVOR" de cada factura global en la hoja
 * MOSTRADOR del reporte "Por facturar" (2026-10-29, pedido del usuario con su
 * Excel "MOSTRADOR 2026": "Kore ya lo tiene"). Son cobros de las remisiones
 * PPD "POR FACTURAR" de la global que NO son un depósito de Bancos:
 *
 *   • EFECTIVO: cobro en caja con forma EFECTIVO (clave 01, no "DEPÓSITO EN
 *     EFECTIVO"). Si ese efectivo ya se depositó y el depósito está ligado en
 *     Bancos a la factura o a la remisión (mismo importe), ya sale como
 *     depósito y no se repite.
 *   • SALDO A FAVOR: forma de pago saldo a favor / anticipo, o un abono (ABO)
 *     de un pago que NO es ningún depósito de Bancos de la factura ni de la
 *     remisión (p. ej. A0-260501745: abono de $242.06 de una transferencia de
 *     $1,500 del 15-jul que no está en la global A0-261002123). Los abonos de
 *     un mismo pago se juntan en un renglón (I0-261000245: $9,089.77 con las
 *     remisiones I0-260800407 e I0-260800408).
 *
 * Verificado contra el Excel del usuario: A0-261002123 (EFECTIVO $1,500 y
 * SALDO A FAVOR $242.06), I0-261000245 (SALDO A FAVOR $9,089.77) y
 * A0-261014203 (su efectivo de $3,899.27 ya es el depósito 55151 → no se repite).
 *
 * Abonos anteriores (2026-10-29, pedido del usuario: "¿muestra los abonos que
 * liquidaron esa venta, los anteriores?"): un depósito que se identificó
 * contra la remisión ANTES de que existiera la factura queda en Bancos sin el
 * UUID de la global (`erpLinks.folioFiscal` vacío hasta que corre "recuperar
 * folio fiscal") y no salía en su bloque. Aquí también se agregan los
 * depósitos ligados a las remisiones de la global que no traen su UUID.
 */

const BankMovement = require('../banks/BankMovement.model');
const { obtenerDesglosesCobroPorFactura } = require('../erp/erp-sync.service');
const { infoRemisiones } = require('../erp/kore-remisiones.service');
const { esEstatusPorFacturar } = require('../cfdi-mapping/mostrador.service');

const ESTATUS_POR_FACTURAR = 'POR FACTURAR';
const TOLERANCIA = 0.05;

const _r2 = n => Math.round((Number(n) || 0) * 100) / 100;
const _serie = v => String(v ?? '').trim().toUpperCase();
const _diaMx = f => new Date(new Date(f).getTime() - 6 * 3600000).toISOString().slice(0, 10);
const _fechaCorta = f => { const [y, m, d] = _diaMx(f).split('-'); return `${d}/${m}/${y.slice(2)}`; };
const _esSaldoFavor = fp => /saldo\s*a\s*favor|anticipo/i.test(fp.nombre ?? fp.nombreFormaPago ?? '');
const _esEfectivo = fp => String(fp.claveSat ?? '').trim() === '01' && !/dep[oó]sito/i.test(fp.nombre ?? fp.nombreFormaPago ?? '');
const _hayImporte = (importes, monto) => importes.some(i => Math.abs(i - monto) <= TOLERANCIA);

/**
 * Cobros de caja (efectivo / saldo a favor) de las remisiones PPD por
 * facturar de cada factura global.
 * @param {object}   p
 * @param {string}   p.rfc
 * @param {object[]} p.facturas  globales: [{ uuid, serie, folio, fecha, total }]
 * @returns {Promise<{ porFactura: object[], sinRespuesta: number }>}
 *   porFactura: [{ uuid, serie, folio, fechaFactura, totalFactura, depositos: [renglón] }]
 *   — solo las facturas que tienen algún renglón.
 */
async function cobrosCajaDeGlobales({ rfc, facturas }) {
  const porFactura = [];
  let sinRespuesta = 0;
  for (const f of facturas) {
    let cuentas;
    try {
      cuentas = await obtenerDesglosesCobroPorFactura({ rfc, serieFactura: f.serie, folioFactura: f.folio });
    } catch {
      sinRespuesta++;
      continue;
    }

    // Cobros candidatos por remisión. CBT = cobro del ticket al venderse
    // (ventas de contado) → nunca es cobranza de una remisión por facturar.
    const candidatos = [];
    for (const c of cuentas ?? []) {
      const cobros = [];
      for (const k of c.cobros ?? []) {
        if (!k.fecha || String(k.serieOrigen ?? '').trim().toUpperCase() === 'CBT') continue;
        // Cargo (monto positivo, p. ej. APA = el saldo a favor de esta nota aplicado a OTRA nota): no es un
        // cobro de esta remisión (2026-12-15, A0-261001169 entregó $802.63 a A0-261003399 y salía como si
        // hubiera pagado $802.63 de saldo a favor). Kore da los pagos en negativo.
        if (Number(k.monto) > 0) continue;
        const fps = k.formasPago ?? [];
        const monto = Math.abs(Number(k.monto) || 0);
        const pago = _r2(fps.reduce((s, fp) => s + (Number(fp.monto) || 0), 0));
        const parte = fp => (fps.length === 1 ? monto : Number(fp.monto) || 0);
        for (const fp of fps) {
          if (_esSaldoFavor(fp)) cobros.push({ tipo: 'SALDO A FAVOR', k, importe: _r2(parte(fp)), forma: fp.nombre ?? '' });
          else if (_esEfectivo(fp)) cobros.push({ tipo: 'EFECTIVO', k, importe: _r2(parte(fp)) });
        }
        // Abono que es solo una parte de un pago (no efectivo): puede venir de un saldo a favor.
        if (String(k.serieOrigen ?? '').trim().toUpperCase() === 'ABO' && !fps.some(fp => _esEfectivo(fp) || _esSaldoFavor(fp)) && pago > monto + TOLERANCIA) {
          cobros.push({ tipo: 'ABONO', k, importe: _r2(monto), pago, forma: fps.map(fp => fp.nombre).filter(Boolean).join(' + ') });
        }
      }
      if (cobros.length) candidatos.push({ c, cobros });
    }
    // Depósitos de Bancos ligados a la factura o a cualquiera de sus remisiones.
    const uuid = String(f.uuid ?? '').toUpperCase();
    const cuentaDe = new Map((cuentas ?? []).map(c => [`${_serie(c.serieVenta)}-${String(c.folioVenta).trim()}`, c]));
    const folios = [...new Set([...cuentaDe.values()].map(c => String(c.folioVenta).trim()))];
    const bancos = (uuid || folios.length) ? await BankMovement.find({
      isActive: { $ne: false },
      deposito: { $gt: 0 },
      $or: [
        ...(uuid ? [{ 'erpLinks.folioFiscal': { $in: [uuid, uuid.toLowerCase()] } }] : []),
        ...(folios.length ? [{ 'erpLinks.folioExterno': { $in: folios } }] : []),
      ],
    }).select('fecha concepto deposito banco folio erpLinks').lean() : [];
    const importesFactura = bancos.map(b => _r2(b.deposito));
    // Abonos ya ligados en Bancos a esa remisión por el mismo importe (2026-10-30,
    // caso XOCHILT CUEVAS CABRERA, global A0-261015699: Kore registró el
    // 052352 como pago de $2,041.92 repartido en A0-260804977 $1,860.99 y
    // A0-260804990 $180.93, pero en Bancos el depósito es de $2,041.99 → por 7
    // centavos salía un "SALDO A FAVOR" de $2,041.92 que es el mismo dinero).
    const pagadoEnBancos = bancos.flatMap(b => (b.erpLinks ?? []).map(l => ({
      rem: `${_serie(l.serie)}-${String(l.folioExterno ?? '').trim()}`,
      monto: _r2(l.saldoPagado ?? l.saldoPagadoTotal),
    })));
    const ligadoEnBancos = (rem, monto) => pagadoEnBancos.some(p => p.rem === rem && Math.abs(p.monto - monto) <= TOLERANCIA);

    // Abonos anteriores: depósitos ligados a remisiones de la global SIN su
    // UUID (los que sí lo traen ya salen por detectarMovimientosMostrador).
    const remDeLink = l => `${_serie(l.serie)}-${String(l.folioExterno ?? '').trim()}`;
    const linkFactura = l => String(l.folioFiscal ?? '').toUpperCase() === uuid;
    const abonosSinUuid = bancos
      .filter(b => !(b.erpLinks ?? []).some(linkFactura))
      .map(b => ({ b, links: (b.erpLinks ?? []).filter(l => cuentaDe.has(remDeLink(l))) }))
      .filter(x => x.links.length);
    if (!candidatos.length && !abonosSinUuid.length) continue;

    // Solo remisiones PPD "POR FACTURAR" (como el resto de la hoja MOSTRADOR).
    const consultar = [...new Set([...candidatos.map(x => x.c), ...abonosSinUuid.flatMap(x => x.links.map(l => cuentaDe.get(remDeLink(l))))])];
    // Cliente / tipo de pago / estatus: memoria de NUMO (kore_remisiones); a Kore solo las nuevas.
    const r = await infoRemisiones({ rfc, remisiones: consultar.map(c => ({ serie: c.serieVenta, folio: c.folioVenta, fechaCreacion: c.fechaCreacion })) });
    sinRespuesta += r.sinRespuesta;
    const infoDe = c => r.info.get(`${_serie(c.serieVenta)}|${String(c.folioVenta).trim()}`);
    const esPorFacturar = c => infoDe(c)?.tipoPago === 'PPD' && esEstatusPorFacturar(infoDe(c)?.nombreTipoMovimiento);
    const porFacturar = candidatos.filter(({ c }) => esPorFacturar(c));

    const renglones = [];
    for (const { b, links } of abonosSinUuid) {
      const ppd = links.filter(l => esPorFacturar(cuentaDe.get(remDeLink(l))));
      if (!ppd.length) continue;
      renglones.push({
        fecha:       b.fecha ?? null,
        descripcion: b.concepto ?? '',
        importe:     _r2(b.deposito),
        aplicado:    _r2(ppd.reduce((s, l) => s + (Number(l.saldoPagado ?? l.saldoPagadoTotal) || 0), 0)),
        banco:       b.banco ?? '',
        remisiones:  [...new Set(ppd.map(remDeLink))],
        cliente:     [...new Set(ppd.map(l => infoDe(cuentaDe.get(remDeLink(l)))?.nombre).filter(Boolean))].join(' / '),
        idNumo:      b.folio ?? '',
        abonoAnterior: true,
      });
    }
    const abonosPorPago = new Map();
    for (const { c, cobros } of porFacturar) {
      const rem = `${c.serieVenta}-${c.folioVenta}`;
      const cliente = infoDe(c)?.nombre ?? '';
      for (const x of cobros) {
        const origen = `${x.k.serieOrigen ?? ''}-${x.k.folioOrigen ?? ''}`;
        if (x.tipo === 'EFECTIVO') {
          if (_hayImporte(importesFactura, x.importe) || ligadoEnBancos(rem, x.importe)) continue;
          renglones.push({ fecha: x.k.fecha, descripcion: `COBRO EN EFECTIVO EN CAJA ${x.k.claveCentro ?? ''} (${origen})`.replace('  ', ' '),
            importe: x.importe, banco: 'EFECTIVO', remisiones: [rem], cliente });
        } else if (x.tipo === 'SALDO A FAVOR') {
          renglones.push({ fecha: x.k.fecha, descripcion: `${x.forma || 'SALDO A FAVOR'} APLICADO (${origen})`.toUpperCase(),
            importe: x.importe, banco: 'SALDO A FAVOR', remisiones: [rem], cliente });
        } else {
          if (_hayImporte(importesFactura, x.pago) || ligadoEnBancos(rem, x.importe)) continue;
          // Abonos del mismo pago (mismo día y monto total) → un renglón.
          const clave = `${_diaMx(x.k.fecha)}|${x.pago}|${cliente}`;
          if (!abonosPorPago.has(clave)) {
            const r = { fecha: x.k.fecha, descripcion: `SALDO A FAVOR — DE UN PAGO DE $${x.pago.toFixed(2)} (${x.forma || 'SIN FORMA'}) DEL ${_fechaCorta(x.k.fecha)}`,
              importe: 0, banco: 'SALDO A FAVOR', remisiones: [], cliente };
            abonosPorPago.set(clave, r);
            renglones.push(r);
          }
          const r = abonosPorPago.get(clave);
          r.importe = _r2(r.importe + x.importe);
          if (!r.remisiones.includes(rem)) r.remisiones.push(rem);
        }
      }
    }
    if (!renglones.length) continue;

    porFactura.push({
      uuid, serie: f.serie ?? null, folio: f.folio ?? null, fechaFactura: f.fecha ?? null, totalFactura: _r2(f.total),
      depositos: renglones
        .map(r => (r.abonoAnterior ? { ...r, estatus: ESTATUS_POR_FACTURAR, ppdPorFacturar: true }
          : { ...r, aplicado: r.importe, idNumo: 'S/R', estatus: ESTATUS_POR_FACTURAR, ppdPorFacturar: true, deKore: true }))
        .sort((a, b) => new Date(a.fecha) - new Date(b.fecha)),
    });
  }
  return { porFactura, sinRespuesta };
}

module.exports = { cobrosCajaDeGlobales };
