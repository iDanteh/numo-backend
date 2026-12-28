'use strict';

/**
 * domains/ledger/pago-comisiones-comprobante.pdf.js
 * ─────────────────────────────────────────────────────────────────────────────
 * Pago de comisiones (2026-12-03, pedido explícito del usuario) — dibuja el PDF
 * del comprobante a partir de datos YA resueltos (nunca toca la base ni Kore).
 * Única función de armado, compartida por el preview (loyalty-ledger.service.js
 * #generarComprobantePreview) y el comprobante oficial (#generarComprobanteOficial)
 * — ambos le pasan los mismos datos, solo cambia `folio`/`esPreview`, para que las
 * dos versiones nunca puedan divergir visualmente con el tiempo.
 *
 * `pdfkit` (puro Node, sin proceso headless) a propósito: el servidor de
 * producción ya tuvo un incidente real de OOM (mongod murió 8 veces por memoria
 * ajustada, ver project_produccion_oom_mongo_backend_mem_limits) — un Chromium
 * headless (Puppeteer) por cada comprobante impreso agrega un riesgo de memoria
 * que no vale la pena para un documento de cajas/tabla simple.
 *
 * Replica el PDF de referencia del usuario ("PAGO DE COMISIÓN.pdf", raíz del
 * proyecto) en secciones/orden, no pixel-perfect (no hace falta, confirmado).
 */
const path = require('path');
const fs = require('fs');
const PDFDocument = require('pdfkit');

// Marca/nombre/dirección: estáticos (nunca se pidió hacerlos configurables, a diferencia de
// RFC/teléfono/fax/correo, que SÍ viajan en `data` — ver docstring de generarComprobantePreview en
// loyalty-ledger.service.js). `Entity` (isOwn) no sirve de fuente real hoy para ninguno de estos.
const EMPRESA_COMPROBANTE = {
  marca:      'TUBOS Y CONEXIONES',
  nombre:     'CAR COMERCIALIZADORA S.A. DE C.V.',
  direccion:  'HIDALGO 1120 CENTRO',
};

// Logo real de la empresa (2026-12-03, pedido explícito del usuario) — bajo src/ a propósito: el
// Dockerfile del backend solo copia `src/` y `scripts/` (confirmado leyendo el Dockerfile; ya hubo
// un bug real en este proyecto por una carpeta nueva que el Dockerfile no copiaba), así que
// ponerlo fuera de src/ lo haría desaparecer en producción sin fallar en local.
const LOGO_PATH = path.join(__dirname, 'assets', 'tyc-logo-clean2.png');

function _money(valor) {
  const n = Number(valor ?? 0);
  return n.toLocaleString('es-MX', { style: 'currency', currency: 'MXN', minimumFractionDigits: 2 });
}

function _fecha(valor) {
  const date = valor instanceof Date ? valor : new Date(valor);
  return date.toLocaleDateString('es-MX', { day: '2-digit', month: '2-digit', year: 'numeric' });
}

/**
 * @param {object} data
 * @param {Date|string} data.fecha
 * @param {string|number} data.folio - id de la fila COMISION_EFECTIVO, o 'VISTA PREVIA'.
 * @param {boolean} data.esPreview - true = marca de agua, nunca persistido.
 * @param {string} data.centroCostoNombre
 * @param {string} data.clienteNombre
 * @param {string} data.agente
 * @param {string} data.monedero
 * @param {string} data.serieFolio
 * @param {number} data.importeVenta - TOTAL con impuesto (solo este campo, nunca el subtotal).
 * @param {number} data.subtotalVenta - antes de impuesto, base de ambos % del desglose.
 * @param {number} data.bonificacionPuntos - en pesos (1 punto = $1.00 MXN), ya calculado con
 *   `data.porcentajePuntos`.
 * @param {number} data.efectivo - en pesos, ya calculado con `data.porcentajeEfectivo`.
 * @param {number} [data.porcentajeEfectivo] - % real aplicado (Opción A/B, ver
 *   Configuración de Tuberos) — solo para mostrar en la columna "%" del desglose, null/undefined
 *   muestra "—" (nunca se asume 8% a propósito: ver bug real 2026-12-28, quedó hardcodeado cuando
 *   se agregó la Opción B configurable).
 * @param {number} [data.porcentajePuntos] - idem, para la fila "MONEDERO ELECTRÓNICO".
 * @param {string} data.recibe - firmante "RECIBO" (default: nombre de la tarjeta).
 * @param {string} [data.elabora] - firmante "ELABORÓ".
 * @param {string} [data.autoriza] - firmante "AUTORIZA" (puede venir vacío — sin dato real hoy).
 * @param {string} [data.rfc] - configurable (GlobalConfig), puede venir '' si nunca se configuró.
 * @param {string} [data.telefono] - configurable.
 * @param {string} [data.fax] - configurable.
 * @param {string} [data.correo] - configurable.
 * @returns {Promise<Buffer>}
 */
function renderComprobantePagoComisiones(data) {
  return new Promise((resolve, reject) => {
    const doc = new PDFDocument({ size: 'LETTER', margin: 40 });
    const chunks = [];
    doc.on('data', (c) => chunks.push(c));
    doc.on('end', () => resolve(Buffer.concat(chunks)));
    doc.on('error', reject);

    const left  = doc.page.margins.left;
    const right = doc.page.width - doc.page.margins.right;
    const width = right - left;

    // ── Barra de título ────────────────────────────────────────────────────
    doc.rect(left, 40, width, 26).fill('#1e3a6e');
    doc.fillColor('#fff').fontSize(14).font('Helvetica-Bold')
      .text('P A G O   D E   C O M I S I Ó N', left, 48, { width, align: 'center' });
    doc.fillColor('#000');

    // ── Logo/empresa + FECHA/FOLIO ──────────────────────────────────────────
    const headerTop = 74;
    const headerH   = 50;
    const dateBoxW  = 110;
    const logoW     = width - dateBoxW * 2;
    doc.rect(left, headerTop, logoW, headerH).stroke();
    doc.rect(left + logoW, headerTop, dateBoxW, headerH).stroke();
    doc.rect(left + logoW + dateBoxW, headerTop, dateBoxW, headerH).stroke();

    // Logo real embebido (2026-12-03, pedido explícito del usuario) — si el archivo no está
    // presente por algún motivo (defensivo, nunca debería pasar: ver LOGO_PATH arriba), cae a texto
    // plano con la marca en vez de reventar la generación del comprobante.
    if (fs.existsSync(LOGO_PATH)) {
      doc.image(LOGO_PATH, left + 8, headerTop + 4, { fit: [logoW - 16, headerH - 8], align: 'left', valign: 'center' });
    } else {
      doc.fontSize(16).font('Helvetica-Bold')
        .text(EMPRESA_COMPROBANTE.marca, left + 10, headerTop + 18, { width: logoW - 16 });
    }

    doc.fontSize(8).font('Helvetica-Bold')
      .text('FECHA', left + logoW, headerTop + 8, { width: dateBoxW, align: 'center' });
    doc.fontSize(10).font('Helvetica')
      .text(_fecha(data.fecha), left + logoW, headerTop + 24, { width: dateBoxW, align: 'center' });

    doc.fontSize(8).font('Helvetica-Bold')
      .text('FOLIO', left + logoW + dateBoxW, headerTop + 8, { width: dateBoxW, align: 'center' });
    doc.fontSize(data.esPreview ? 9 : 12).font('Helvetica-Bold')
      .text(String(data.folio), left + logoW + dateBoxW, headerTop + (data.esPreview ? 22 : 20), {
        width: dateBoxW, align: 'center',
      });

    // RFC/teléfono/fax/correo: configurables (2026-12-03, pedido explícito del usuario) — pueden
    // venir '' si nunca se cargaron desde Configuración de Tuberos; cada segmento se omite si está
    // vacío, en vez de imprimir "RFC: " o "  " huérfanos.
    let y = headerTop + headerH + 6;
    const lineaRfc = [EMPRESA_COMPROBANTE.nombre, data.rfc ? `RFC: ${data.rfc}` : null]
      .filter(Boolean).join('   ');
    doc.fontSize(8).font('Helvetica-Bold').text(lineaRfc, left, y, { width, align: 'center' });
    y += 11;
    const lineaContacto = [EMPRESA_COMPROBANTE.direccion, data.telefono, data.fax, data.correo]
      .filter(Boolean).join('   ');
    doc.font('Helvetica').text(lineaContacto, left, y, { width, align: 'center' });
    y += 20;

    // ── CONCEPTO / DATOS DE LA COMISIÓN ─────────────────────────────────────
    const rowH   = 16;
    const labelW = 160;
    const datosRows = [
      ['CONCEPTO:', `GASTO CON CARGO A: ${data.centroCostoNombre}`, 'Helvetica-BoldOblique'],
      ['DATOS DE LA COMISIÓN:', '', 'Helvetica'],
      ['CLIENTE:', data.clienteNombre, 'Helvetica'],
      ['AGENTE:', data.agente || '—', 'Helvetica'],
      ['MONEDERO ELECTRÓNICO:', data.monedero, 'Helvetica'],
      ['SERIE Y FOLIO DE VENTA:', data.serieFolio, 'Helvetica'],
      ['IMPORTE DE LA VENTA:', _money(data.importeVenta), 'Helvetica'],
    ];
    const boxTop = y;
    doc.rect(left, boxTop, width, rowH * datosRows.length).stroke();
    datosRows.forEach(([label, value, font], i) => {
      const rowY = boxTop + i * rowH;
      if (i > 0) doc.moveTo(left, rowY).lineTo(left + width, rowY).stroke();
      doc.fontSize(8).font('Helvetica-Bold').text(label, left + 6, rowY + 4, { width: labelW });
      doc.font(font).text(value, left + labelW + 6, rowY + 4, { width: width - labelW - 12 });
    });
    y = boxTop + rowH * datosRows.length + 18;

    // ── DESGLOSE ─────────────────────────────────────────────────────────────
    doc.fontSize(9).font('Helvetica-Bold').text('DESGLOSE', left, y);
    y += 14;

    const cols = [
      { label: 'CONCEPTO',           w: width * 0.40 },
      { label: '%',                  w: width * 0.12 },
      { label: 'SUBTOTAL DE VENTA',  w: width * 0.24 },
      { label: 'IMPORTE',            w: width * 0.24 },
    ];
    const tableTop = y;
    doc.rect(left, tableTop, width, rowH).fillAndStroke('#e7e5e4', '#000');
    doc.fillColor('#000');
    let x = left;
    cols.forEach((c) => {
      doc.fontSize(8).font('Helvetica-Bold').text(c.label, x + 4, tableTop + 4, { width: c.w - 8 });
      x += c.w;
    });

    // Bug real corregido (2026-12-28): esta columna estaba hardcodeada a '8%'/'2%'/'10%' desde
    // antes de que existiera la Opción B (4%/1%, configurable) — los montos en pesos SÍ se
    // recalculaban bien, pero el % mostrado nunca cambiaba. `_pct(null)` → '—' (nunca asumir un %
    // que no llegó, ver docstring de arriba).
    const _pct = (valor) => (valor != null ? `${valor}%` : '—');
    const dataRows = [
      ['EFECTIVO',              _pct(data.porcentajeEfectivo), _money(data.subtotalVenta), _money(data.efectivo)],
      ['MONEDERO ELECTRÓNICO',  _pct(data.porcentajePuntos), _money(data.subtotalVenta), _money(data.bonificacionPuntos)],
    ];
    dataRows.forEach((row, i) => {
      const rowY = tableTop + rowH * (i + 1);
      doc.rect(left, rowY, width, rowH).stroke();
      x = left;
      row.forEach((val, ci) => {
        doc.fontSize(8).font('Helvetica').text(val, x + 4, rowY + 4, { width: cols[ci].w - 8 });
        x += cols[ci].w;
      });
    });

    const totalComision = Number(data.bonificacionPuntos ?? 0) + Number(data.efectivo ?? 0);
    const totalY = tableTop + rowH * (dataRows.length + 1);
    doc.rect(left, totalY, width, rowH).stroke();
    x = left;
    doc.fontSize(8).font('Helvetica-Bold').text('TOTAL COMISIÓN', x + 4, totalY + 4, { width: cols[0].w - 8 });
    x += cols[0].w;
    const totalPct = (data.porcentajeEfectivo != null && data.porcentajePuntos != null)
      ? _pct(Number(data.porcentajeEfectivo) + Number(data.porcentajePuntos))
      : '—';
    doc.text(totalPct, x + 4, totalY + 4, { width: cols[1].w - 8 });
    x += cols[1].w + cols[2].w;
    doc.text(_money(totalComision), x + 4, totalY + 4, { width: cols[3].w - 8 });

    y = totalY + rowH + 70;

    // ── Firmas ───────────────────────────────────────────────────────────────
    const firmaW = width / 3;
    const firmas = [
      ['RECIBO',    data.recibe || ''],
      ['ELABORO',   data.elabora || ''],
      ['AUTORIZA',  data.autoriza || ''],
    ];
    firmas.forEach(([label, nombre], i) => {
      const fx = left + firmaW * i;
      doc.moveTo(fx + 10, y).lineTo(fx + firmaW - 10, y).stroke();
      doc.fontSize(8).font('Helvetica-Bold').text(label, fx, y + 4, { width: firmaW, align: 'center' });
      if (nombre) doc.fontSize(8).font('Helvetica').text(nombre, fx, y + 16, { width: firmaW, align: 'center' });
    });

    // ── Marca de agua (solo preview, nunca en el comprobante oficial) ───────
    if (data.esPreview) {
      doc.save();
      doc.rotate(-35, { origin: [doc.page.width / 2, doc.page.height / 2] });
      doc.fontSize(46).fillColor('#dc2626').opacity(0.28)
        .text('VISTA PREVIA — NO VÁLIDO COMO COMPROBANTE', 0, doc.page.height / 2 - 24, {
          width: doc.page.width, align: 'center',
        });
      doc.restore();
    }

    doc.end();
  });
}

module.exports = { renderComprobantePagoComisiones };
