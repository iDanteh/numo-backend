const ExcelJS = require('exceljs');
const { filaDesdeXml, estadoPagoPPD, armarLibro, COLUMNAS } = require('./recibidosReporteSat');

const FACTURA = `<?xml version="1.0" encoding="UTF-8"?>
<cfdi:Comprobante xmlns:cfdi="http://www.sat.gob.mx/cfd/4" xmlns:implocal="http://www.sat.gob.mx/implocal"
  xmlns:tfd="http://www.sat.gob.mx/TimbreFiscalDigital" Version="4.0" Serie="A" Folio="123" Fecha="2026-11-30T23:15:00"
  FormaPago="99" CondicionesDePago="30 DIAS" SubTotal="1000.00" Descuento="0" Moneda="MXN" Total="1205.00"
  TipoDeComprobante="I" Exportacion="01" MetodoPago="PPD" LugarExpedicion="68000">
  <cfdi:CfdiRelacionados TipoRelacion="04"><cfdi:CfdiRelacionado UUID="aaaa1111-0000-0000-0000-000000000001"/></cfdi:CfdiRelacionados>
  <cfdi:Emisor Rfc="PRO010101AAA" Nombre="PROVEEDOR SA DE CV" RegimenFiscal="601"/>
  <cfdi:Receptor Rfc="CCO011113663" Nombre="TUBOS" DomicilioFiscalReceptor="68000" RegimenFiscalReceptor="601" UsoCFDI="G01"/>
  <cfdi:Conceptos>
    <cfdi:Concepto ClaveProdServ="40141700" Cantidad="1" ClaveUnidad="H87" Descripcion="TUBO PVC" ValorUnitario="600" Importe="600" ObjetoImp="02">
      <cfdi:Impuestos>
        <cfdi:Traslados><cfdi:Traslado Base="600" Impuesto="002" TipoFactor="Tasa" TasaOCuota="0.160000" Importe="96.00"/></cfdi:Traslados>
        <cfdi:Retenciones><cfdi:Retencion Base="600" Impuesto="002" TipoFactor="Tasa" TasaOCuota="0.060000" Importe="36.00"/></cfdi:Retenciones>
      </cfdi:Impuestos>
    </cfdi:Concepto>
    <cfdi:Concepto ClaveProdServ="50202306" Cantidad="1" ClaveUnidad="H87" Descripcion="REFRESCO" ValorUnitario="400" Importe="400" ObjetoImp="02"/>
  </cfdi:Conceptos>
  <cfdi:Impuestos TotalImpuestosRetenidos="36.00" TotalImpuestosTrasladados="160.00">
    <cfdi:Retenciones><cfdi:Retencion Impuesto="002" Importe="36.00"/></cfdi:Retenciones>
    <cfdi:Traslados>
      <cfdi:Traslado Base="600" Impuesto="002" TipoFactor="Tasa" TasaOCuota="0.160000" Importe="96.00"/>
      <cfdi:Traslado Base="400" Impuesto="003" TipoFactor="Tasa" TasaOCuota="0.080000" Importe="32.00"/>
      <cfdi:Traslado Base="400" Impuesto="002" TipoFactor="Tasa" TasaOCuota="0.080000" Importe="32.00"/>
    </cfdi:Traslados>
  </cfdi:Impuestos>
  <cfdi:Complemento>
    <implocal:ImpuestosLocales version="1.0" TotaldeRetenciones="0" TotaldeTraslados="81.00">
      <implocal:TrasladosLocales ImpLocTrasladado="I.S.H." TasadeTraslado="3.00" Importe="81.00"/>
    </implocal:ImpuestosLocales>
    <tfd:TimbreFiscalDigital Version="1.1" UUID="bbbb2222-0000-0000-0000-000000000002" FechaTimbrado="2026-12-01T00:05:10"/>
  </cfdi:Complemento>
</cfdi:Comprobante>`;

const PAGO = `<?xml version="1.0" encoding="UTF-8"?>
<cfdi:Comprobante xmlns:cfdi="http://www.sat.gob.mx/cfd/4" xmlns:pago20="http://www.sat.gob.mx/Pagos20"
  xmlns:tfd="http://www.sat.gob.mx/TimbreFiscalDigital" Version="4.0" Fecha="2026-11-15T10:00:00" SubTotal="0" Moneda="XXX" Total="0"
  TipoDeComprobante="P" Exportacion="01" LugarExpedicion="68000">
  <cfdi:Emisor Rfc="PRO010101AAA" Nombre="PROVEEDOR SA DE CV" RegimenFiscal="601"/>
  <cfdi:Receptor Rfc="CCO011113663" Nombre="TUBOS" DomicilioFiscalReceptor="68000" RegimenFiscalReceptor="601" UsoCFDI="CP01"/>
  <cfdi:Conceptos><cfdi:Concepto ClaveProdServ="84111506" Cantidad="1" ClaveUnidad="ACT" Descripcion="Pago" ValorUnitario="0" Importe="0" ObjetoImp="01"/></cfdi:Conceptos>
  <cfdi:Complemento>
    <pago20:Pagos Version="2.0">
      <pago20:Totales MontoTotalPagos="100.00"/>
      <pago20:Pago FechaPago="2026-11-15T00:00:00" FormaDePagoP="03" MonedaP="MXN" Monto="100.00">
        <pago20:DoctoRelacionado IdDocumento="cccc3333-0000-0000-0000-000000000003" MonedaDR="MXN" NumParcialidad="1" ImpSaldoAnt="100" ImpPagado="100" ImpSaldoInsoluto="0" ObjetoImpDR="01"/>
      </pago20:Pago>
    </pago20:Pagos>
    <tfd:TimbreFiscalDigital Version="1.1" UUID="dddd4444-0000-0000-0000-000000000004" FechaTimbrado="2026-11-15T10:01:00"/>
  </cfdi:Complemento>
</cfdi:Comprobante>`;

test('factura: impuestos por tasa, retención 6%, ISH, relación, fechas sin zona', async () => {
  const f = await filaDesdeXml(FACTURA);
  expect(f['Tipo']).toBe('Factura');
  expect(f['Version']).toBe('4.0');
  expect(f['UUID']).toBe('BBBB2222-0000-0000-0000-000000000002');
  expect(f['Fecha Emision'].toISOString()).toBe('2026-11-30T23:15:00.000Z');
  expect(f['Fecha Timbrado'].toISOString()).toBe('2026-12-01T00:05:10.000Z');
  expect(f['TipoRelacion']).toBe('04');
  expect(f['UUID Relacion']).toBe('AAAA1111-0000-0000-0000-000000000001');
  expect(f['IVA 16%']).toBe(96);
  expect(f['IVA 8%']).toBe(32);
  expect(f['Total IEPS']).toBe(32);
  expect(f['IEPS 8%']).toBe(32);
  expect(f['Retenido IVA']).toBe(36);
  expect(f['IVA Ret 6%']).toBe(36);
  expect(f['Retenido ISR']).toBe(0);
  expect(f['ISH']).toBe(81);
  expect(f['Complemento']).toBe('ImpuestosLocales');
  expect(f['Conceptos']).toBe('TUBO PVC | REFRESCO');
  expect(f['Condicion de Pago']).toBe('30 DIAS');
  expect(f['LugarDeExpedicion']).toBe('68000');
  expect(f['RegimenFiscalReceptor']).toBe('601');
  expect(f['DomicilioFiscalReceptor']).toBe('68000');
});

test('pago: tipo Pago, complemento Pagos y facturas pagadas en UUID Relacion', async () => {
  const f = await filaDesdeXml(PAGO);
  expect(f['Tipo']).toBe('Pago');
  expect(f['Complemento']).toBe('Pagos');
  expect(f['UUID Relacion']).toBe('CCCC3333-0000-0000-0000-000000000003');
  expect(f['TipoRelacion']).toBe('');
});

test('EstadoPago solo en facturas PPD', () => {
  const ppd = { 'Tipo': 'Factura', 'Metodo de Pago': 'PPD', 'UUID': 'X1' };
  const fp = new Date(Date.UTC(2026, 10, 20));
  expect(estadoPagoPPD(ppd, new Map())).toEqual({ 'EstadoPago': 'Pendiente' });
  expect(estadoPagoPPD(ppd, new Map([['X1', [{ fechaPago: fp, impSaldoInsoluto: 50 }]]]))).toEqual({ 'EstadoPago': 'Parcial', 'FechaPago': fp });
  expect(estadoPagoPPD(ppd, new Map([['X1', [{ fechaPago: fp, impSaldoInsoluto: 0 }]]]))).toEqual({ 'EstadoPago': 'Pagado', 'FechaPago': fp });
  expect(estadoPagoPPD({ ...ppd, 'Metodo de Pago': 'PUE' }, new Map())).toEqual({});
});

test('hoja SAT: título A1, encabezados fila 5 A:BE, datos fila 6, congelado y filtro', async () => {
  const f = await filaDesdeXml(FACTURA);
  const wb = armarLibro([{ ...f, 'Estado SAT': 'Vigente' }]);
  const buf = await wb.xlsx.writeBuffer();
  const wb2 = new ExcelJS.Workbook();
  await wb2.xlsx.load(buf);
  const ws = wb2.getWorksheet('SAT');
  expect(ws.getCell('A1').value).toBe('CFDI RECIBIDOS — DESCARGA SAT (XML)');
  expect(COLUMNAS).toHaveLength(57);
  expect(ws.getCell('A5').value).toBe('Verificado ó Asoc.');
  expect(ws.getCell('BE5').value).toBe('DomicilioFiscalReceptor');
  expect(ws.getCell('B6').value).toBe('Vigente');
  expect(ws.getCell('K6').value).toBe('BBBB2222-0000-0000-0000-000000000002');
  expect(ws.getCell('Y6').value).toBe(96);
  expect(ws.views[0]).toMatchObject({ state: 'frozen', ySplit: 5 });
  expect(ws.autoFilter).toBe('A5:BE6');
});
