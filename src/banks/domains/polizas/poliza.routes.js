'use strict';

const express = require('express');
const AdmZip  = require('adm-zip');
const { authenticate, permit } = require('../../shared/middleware/auth.real');
const { asyncHandler }         = require('../../shared/middleware/error-handler');
const service                  = require('./poliza.service');
const audit                    = require('./poliza-audit.service');
const { buscarPolizaPorCxcs }  = require('./poliza-busqueda-por-cxc.repository');

// Sin caracteres fuera de [A-Za-z0-9_-] en nombres de archivo dentro del ZIP —
// mismo criterio que poliza-export-zip.service.js.
const sanitize = (s) => String(s ?? '').replace(/[^\w-]+/g, '_');

const router = express.Router();

// GET /api/polizas?rfc=&ejercicio=&periodo=&tipo=&estado=&page=&limit=
router.get('/',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await service.list(req.query));
  }),
);

// GET /api/polizas/facturas-tardias?ids=1,2,3
// Aviso "faltan CFDIs": por póliza de Ingreso, facturas/NC de su sucursal y día
// que llegaron del SAT después de generarla y no están en ninguna póliza.
// Response: { [polizaId]: { total, facturas: [{ uuid, serieFolio, tipo, total, llegoEn }] } }
router.get('/facturas-tardias',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const generator = require('../cfdi-mapping/cfdi-poliza-generator.service');
    const ids = String(req.query.ids || '').split(',').map(s => Number(s.trim())).filter(Number.isFinite);
    res.json(await generator.facturasTardiasDePolizas(ids));
  }),
);

// GET /api/polizas/sin-timbrar?rfc=&desde=YYYY-MM-DD&hasta=YYYY-MM-DD&centroCostoId=
// Facturas/NC activas en Kore que todavía no se timbran en el SAT (llegarán
// tarde a la póliza de Ingreso). Ver sin-timbrar.service.js.
router.get('/sin-timbrar',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const { listarSinTimbrar } = require('../cfdi-mapping/sin-timbrar.service');
    const { rfc, desde, hasta, centroCostoId } = req.query;
    res.json(await listarSinTimbrar({ rfc, desde, hasta, centroCostoId: centroCostoId || null }));
  }),
);

// GET /api/polizas/sin-timbrar-por-poliza?ids=1,2,3
// Aviso "⏳ N sin timbrar" por póliza de Ingreso (su sucursal y día).
router.get('/sin-timbrar-por-poliza',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const { sinTimbrarDePolizas } = require('../cfdi-mapping/sin-timbrar.service');
    const ids = String(req.query.ids || '').split(',').map(s => Number(s.trim())).filter(Number.isFinite);
    res.json(await sinTimbrarDePolizas(ids));
  }),
);

// GET /api/polizas/reporte-descuadradas?rfc=&ejercicio=&periodo=&estado=&format=csv
router.get('/reporte-descuadradas',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const { format, ...filters } = req.query;
    const rows = await service.reporteDescuadradas(filters);

    if (format === 'csv') {
      const csv = _toCsv(rows);
      const mes = filters.periodo  ? String(Number(filters.periodo)).padStart(2, '0') : 'XX';
      const ej  = filters.ejercicio ?? 'XXXX';
      res.setHeader('Content-Type', 'text/csv; charset=utf-8');
      res.setHeader('Content-Disposition', `attachment; filename="DescuadradosCFDI_${ej}_${mes}_${filters.rfc}.csv"`);
      return res.send('\uFEFF' + csv);  // BOM para Excel
    }

    res.json({ total: rows.length, rows });
  }),
);

// GET /api/polizas/borrador-candidatas?rfc=&ejercicio=&periodo=&soloCobranza=
// Lista TODAS las pólizas en borrador del periodo (sin el tope de 100 de la
// lista paginada) — alimenta el modal de selección de "Cancelar todas".
// soloCobranza=true/false separa Ingreso de Cobranza (ver listBorradorCandidatas).
router.get('/borrador-candidatas',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const { rfc, ejercicio, periodo, soloCobranza } = req.query;
    res.json(await service.listBorradorCandidatas({ rfc, ejercicio, periodo, soloCobranza }));
  }),
);

// POST /api/polizas/busqueda-por-cxc
// Body: { cxcs: [{ serie, folioExterno }, ...] }
// Fase B simplificada (2026-12-16): por cada CxC, busca en poliza_movimientos
// por Serie-Folio (columna `serie`, excluye pólizas 'cancelada', exige
// cfdi_uuid) y devuelve en qué póliza está contabilizada y su folio CONTPAQ.
// No resuelve ambigüedad: si una Serie-Folio matchea más de una póliza no
// cancelada, se devuelven todas (ver poliza-busqueda-por-cxc.repository.js).
// Ruta estática antes de /:id a propósito, mismo criterio que /traspasos/generar.
router.post('/busqueda-por-cxc',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const cxcs = Array.isArray(req.body?.cxcs) ? req.body.cxcs : [];
    const resultadoPorSerieFolio = await buscarPolizaPorCxcs(cxcs);
    const resultados = cxcs.map((cxc) => {
      const serieFolio = [cxc.serie, cxc.folioExterno].filter(Boolean).join('-') || null;
      return { serie: cxc.serie ?? null, folioExterno: cxc.folioExterno ?? null, serieFolio, polizas: resultadoPorSerieFolio.get(serieFolio) ?? [] };
    });
    res.json({ resultados });
  }),
);

// GET /api/polizas/xml-sat?rfc=&ejercicio=&periodo=&tipoSolicitud=AF&numOrden=&numTramite=
router.get('/xml-sat',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const { rfc, ejercicio, periodo, tipoSolicitud, numOrden, numTramite } = req.query;
    const xml = await service.generarXmlSat({ rfc, ejercicio, periodo, tipoSolicitud, numOrden, numTramite });
    await audit.registrar('exportada_xml_sat', null, req.user, { rfc, ejercicio, periodo, detalle: { tipoSolicitud: tipoSolicitud || 'AF' } });
    const mes = String(Number(periodo)).padStart(2, '0');
    res.setHeader('Content-Type', 'application/xml; charset=utf-8');
    res.setHeader('Content-Disposition', `attachment; filename="Polizas_${ejercicio}_${mes}_${rfc}.xml"`);
    res.send(xml);
  }),
);

// POST /api/polizas/traspasos/generar
// Body: { rfc, fechaInicio, fechaFin } — genera y PERSISTE (a diferencia del flujo
// standalone de banks/admin/traspasos-internos/poliza-contpaq, que solo arma un Excel
// sin tocar Postgres) una póliza tipo='T' por cada día del rango con traspasos entre
// cuentas propias relacionados, con folio/estado real. Ruta estática antes de /:id a
// propósito, para que Express no la confunda con un id.
router.post('/traspasos/generar',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    const { rfc, fechaInicio, fechaFin } = req.body;
    const polizas = await service.generarYGuardarTraspasos({ rfc, fechaInicio, fechaFin }, req.user);
    res.status(201).json({ polizas });
  }),
);

// GET /api/polizas/traspasos/borrador-candidatas?rfc=
// Lista TODAS las pólizas 'T' en borrador del rfc (sin acotar a un periodo — Traspasos
// genera 1 póliza por día, puede haber varias de meses distintos a la vez) — alimenta
// el modal de selección de "Cancelar todas" de esta bandeja.
router.get('/traspasos/borrador-candidatas',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await service.listBorradorCandidatasTraspasos({ rfc: req.query.rfc }));
  }),
);

// POST /api/polizas/traspasos/cancelar-todas
// Cancela en bloque las pólizas 'T' en borrador del rfc. Si se manda polizaIds solo
// cancela esas (selección manual); si no, cancela todas.
// Body: { rfc, motivo?, polizaIds?: number[] }
router.post('/traspasos/cancelar-todas',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    const { rfc, motivo, polizaIds } = req.body;
    res.json(await service.cancelarTodasTraspasos({ rfc, polizaIds }, req.user, motivo));
  }),
);

// ── Pólizas DNI (depósitos no identificados, 2026-12-21) ────────────────────────────────
// Rutas estáticas antes de /:id. Solo registran la póliza (Bancos no cambia).
const dni = require('./polizas-dni.service');

// GET /api/polizas/dni/candidatos?fechaInicio=&fechaFin= — depósitos no identificados del periodo, por banco
router.get('/dni/candidatos',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await dni.candidatos({ fechaInicio: req.query.fechaInicio, fechaFin: req.query.fechaFin }));
  }),
);

// GET /api/polizas/dni — pólizas DNI registradas, con los depósitos identificados después
router.get('/dni',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await dni.listar({ limit: req.query.limit }));
  }),
);

// POST /api/polizas/dni/generar  Body: { fechaInicio, fechaFin, folioInicial? }
router.post('/dni/generar',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    const { fechaInicio, fechaFin, folioInicial } = req.body ?? {};
    res.status(201).json(await dni.generar({ fechaInicio, fechaFin, folioInicial }, req.user));
  }),
);

// GET /api/polizas/dni/reversion/candidatos?fechaInicio=&fechaFin= — depósitos de pólizas DNI identificados en el periodo
router.get('/dni/reversion/candidatos',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await dni.candidatosReversion({ fechaInicio: req.query.fechaInicio, fechaFin: req.query.fechaFin }));
  }),
);

// POST /api/polizas/dni/reversion/generar  Body: { fechaInicio, fechaFin, folioInicial? } — cargo 2103030001 / abono banco
router.post('/dni/reversion/generar',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    const { fechaInicio, fechaFin, folioInicial } = req.body ?? {};
    res.status(201).json(await dni.generarReversion({ fechaInicio, fechaFin, folioInicial }, req.user));
  }),
);

// POST /api/polizas/dni/:id/actualizar — rehace la póliza con lo que hoy hay en Bancos para su periodo
router.post('/dni/:id/actualizar',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    res.json(await dni.actualizar(req.params.id, req.user));
  }),
);

// GET /api/polizas/dni/:id — detalle con los depósitos
router.get('/dni/:id',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await dni.detalle(req.params.id));
  }),
);

// GET /api/polizas/dni/:id/excel — Excel CONTPAQ, una pestaña por banco
router.get('/dni/:id/excel',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const { buffer, nombre } = await dni.excel(req.params.id);
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="${nombre}"`);
    res.send(buffer);
  }),
);

// POST /api/polizas/dni/:id/cancelar  Body: { motivo? } — sus depósitos pueden volver a entrar en otra
router.post('/dni/:id/cancelar',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    res.json(await dni.cancelar(req.params.id, req.user, req.body?.motivo));
  }),
);

// POST /api/polizas/compensaciones-intereses/generar
// Body: { rfc, fechaInicio, fechaFin } — genera y PERSISTE hasta 2 pólizas (tipo='B'
// Compensaciones Bancarias, tipo='G' Intereses Ganados) con los BankMovement BBVA/
// Banamex candidatos del rango, con folio/estado real (2026-08-27). Ruta estática
// antes de /:id a propósito, mismo criterio que /traspasos/generar arriba.
router.post('/compensaciones-intereses/generar',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    const { rfc, fechaInicio, fechaFin } = req.body;
    const polizas = await service.generarYGuardarCompensacionesIntereses({ rfc, fechaInicio, fechaFin }, req.user);
    res.status(201).json({ polizas });
  }),
);

// GET /api/polizas/compensaciones-intereses/borrador-candidatas?rfc=
// Lista TODAS las pólizas 'B'/'G' en borrador del rfc (sin acotar a un periodo —
// acá puede haber varios meses a la vez por diseño) — alimenta el modal de
// selección de "Cancelar todas" de esta bandeja.
router.get('/compensaciones-intereses/borrador-candidatas',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await service.listBorradorCandidatasCompensacionesIntereses({ rfc: req.query.rfc }));
  }),
);

// POST /api/polizas/compensaciones-intereses/cancelar-todas
// Cancela en bloque las pólizas 'B'/'G' en borrador del rfc. Si se manda polizaIds
// solo cancela esas (selección manual); si no, cancela todas.
// Body: { rfc, motivo?, polizaIds?: number[] }
router.post('/compensaciones-intereses/cancelar-todas',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    const { rfc, motivo, polizaIds } = req.body;
    res.json(await service.cancelarTodasCompensacionesIntereses({ rfc, polizaIds }, req.user, motivo));
  }),
);

// GET /api/polizas/:id
router.get('/:id',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await service.getById(req.params.id));
  }),
);

// GET /api/polizas/:id/export-contpaq?fecha=&folioContado=&folioCredito=&conceptoContado=&conceptoCredito=&centroCostoIds=1,2,3
router.get('/:id/export-contpaq',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const { fecha, folioContado, folioCredito, conceptoContado, conceptoCredito, centroCostoIds } = req.query;
    const overrides = {
      fecha:           fecha || undefined,
      folioContado:    folioContado    != null ? parseInt(folioContado, 10)    : undefined,
      folioCredito:    folioCredito    != null ? parseInt(folioCredito, 10)    : undefined,
      conceptoContado: conceptoContado || undefined,
      conceptoCredito: conceptoCredito || undefined,
      centroCostoIds:  centroCostoIds
        ? String(centroCostoIds).split(',').map(v => parseInt(v, 10)).filter(v => !Number.isNaN(v))
        : undefined,
    };
    const { workbooks, poliza } = await service.exportContpaqXlsx(req.params.id, overrides);
    await audit.registrar('exportada', poliza, req.user, { detalle: { formato: 'contpaq', archivos: workbooks.length } });
    const mes = String(poliza.periodo).padStart(2, '0');

    if (workbooks.length === 1) {
      res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
      res.setHeader('Content-Disposition', `attachment; filename="Poliza_${poliza.tipo}${poliza.numero}_${poliza.ejercicio}${mes}_CONTPAQ.xlsx"`);
      await workbooks[0].workbook.xlsx.write(res);
      return;
    }

    // CEDIS: más de un bloque → un .xlsx por bloque, entregados juntos en un ZIP.
    const zip = new AdmZip();
    for (const { tipoVenta, workbook } of workbooks) {
      const buffer = await workbook.xlsx.writeBuffer();
      zip.addFile(`Poliza_${poliza.tipo}${poliza.numero}_${poliza.ejercicio}${mes}_${sanitize(tipoVenta)}_CONTPAQ.xlsx`, Buffer.from(buffer));
    }
    res.setHeader('Content-Type', 'application/zip');
    res.setHeader('Content-Disposition', `attachment; filename="Poliza_${poliza.tipo}${poliza.numero}_${poliza.ejercicio}${mes}_CONTPAQ.zip"`);
    res.send(zip.toBuffer());
  }),
);

// GET /api/polizas/:id/traspasos-movimiento/:movimientoId/banco — solo tipo='T'
// Resuelve el BankMovement de Mongo del que salió ese cargo/abono, para poder
// navegar desde "ver movimientos" hasta el registro real en Bancos.
router.get('/:id/traspasos-movimiento/:movimientoId/banco',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await service.resolverBankMovimientoDeTraspaso(req.params.id, req.params.movimientoId));
  }),
);

// GET /api/polizas/:id/export-contpaq-traspasos — solo pólizas tipo='T'
router.get('/:id/export-contpaq-traspasos',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const { buffer, poliza } = await service.exportContpaqTraspasosXlsx(req.params.id);
    await audit.registrar('exportada', poliza, req.user, { detalle: { formato: 'contpaq-traspasos' } });
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="Poliza_T${poliza.numero}_${poliza.fecha}_CONTPAQ.xlsx"`);
    res.send(buffer);
  }),
);

// GET /api/polizas/:id/compensaciones-intereses-movimiento/:movimientoId/banco — solo 'B'/'G'
// Resuelve el BankMovement de Mongo del que salió ese débito, para navegar desde
// "ver movimientos" hasta el registro real en Bancos (mismo criterio que Traspasos).
router.get('/:id/compensaciones-intereses-movimiento/:movimientoId/banco',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await service.resolverBankMovimientoDeCompensacionIntereses(req.params.id, req.params.movimientoId));
  }),
);

// GET /api/polizas/:id/export-contpaq-compensaciones-intereses — solo tipo='B'/'G'
router.get('/:id/export-contpaq-compensaciones-intereses',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    const { buffer, poliza } = await service.exportContpaqCompensacionesInteresesXlsx(req.params.id);
    await audit.registrar('exportada', poliza, req.user, { detalle: { formato: 'contpaq-compensaciones-intereses' } });
    res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
    res.setHeader('Content-Disposition', `attachment; filename="Poliza_${poliza.tipo}${poliza.numero}_${poliza.fecha}_CONTPAQ.xlsx"`);
    res.send(buffer);
  }),
);

// GET /api/polizas/:id/siguiente-folio-contpaq
// Folio CONTPAQ sugerido por default según el rango de la sucursal (ver
// `RANGOS_FOLIO_CONTPAQ_INGRESO` en poliza.service.js) — sigue siendo
// editable en el formulario de export, esto solo calcula el valor inicial.
router.get('/:id/siguiente-folio-contpaq',
  authenticate,
  permit('polizas:read'),
  asyncHandler(async (req, res) => {
    res.json(await service.siguienteFolioContpaq(req.params.id));
  }),
);

// PATCH /api/polizas/:id/contpaq-folio
// Body: { folioContado, folioCredito }
router.patch('/:id/contpaq-folio',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    res.json(await service.asociarFolioContpaq(req.params.id, req.body, req.user));
  }),
);

// POST /api/polizas
router.post('/',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    res.status(201).json(await service.create(req.body, req.user));
  }),
);

// PATCH /api/polizas/:id
router.patch('/:id',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    res.json(await service.update(req.params.id, req.body, req.user));
  }),
);

// POST /api/polizas/:id/contabilizar
router.post('/:id/contabilizar',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    res.json(await service.contabilizar(req.params.id, req.user));
  }),
);

// POST /api/polizas/:id/resolver-cuentas-banco
// Corre el cruce automático de cuenta puente → cuenta bancaria real y lo
// persiste; devuelve { actualizados, pendientes } — pendientes = grupos que
// quedaron sin cruce posible, para que el frontend los muestre en un modal
// antes de confirmar la contabilización.
router.post('/:id/resolver-cuentas-banco',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    res.json(await service.resolverCuentasBanco(req.params.id));
  }),
);

// POST /api/polizas/:id/reemplazar-cuenta
// Reemplaza en toda la póliza las líneas que usan cuentaPuenteId por cuentaDestinoId.
// Body: { cuentaPuenteId, cuentaDestinoId }
router.post('/:id/reemplazar-cuenta',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    res.json(await service.reemplazarCuenta(req.params.id, req.body, req.user));
  }),
);

// POST /api/polizas/:id/regenerar
// "↻ Actualizar" (Ingreso o Cobranza en borrador): cancela la póliza y la genera
// de nuevo para la misma sucursal y día (Cobranza: el mismo día, todas las
// sucursales), con lo que llegó del SAT después. Ver regenerarPolizaIngreso
// (cfdi-poliza-generator.service.js).
// Response: { polizaId, numero, totalCfdis, anterior, facturasAgregadas, facturasQuitadas, advertencias, ... }
router.post('/:id/regenerar',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    const generator = require('../cfdi-mapping/cfdi-poliza-generator.service');
    res.json(await generator.regenerarPolizaIngreso(Number(req.params.id), req.user));
  }),
);

// POST /api/polizas/:id/cancelar
router.post('/:id/cancelar',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    res.json(await service.cancel(req.params.id, req.user, req.body?.motivo));
  }),
);

// POST /api/polizas/cancelar-todas
// Cancela las pólizas en estado 'borrador' del rfc/ejercicio/periodo
// (las contabilizadas y ya canceladas quedan fuera — se cancelan una por una).
// Si se manda polizaIds solo cancela esas (selección manual); si no, cancela
// todas las de borrador del periodo (comportamiento previo).
// Body: { rfc, ejercicio, periodo, motivo?, polizaIds?: number[] }
// Response: { canceladas, total, errores: [{ polizaId, numero, tipo, error }] }
router.post('/cancelar-todas',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    const { rfc, ejercicio, periodo, motivo, polizaIds } = req.body;
    res.json(await service.cancelarTodas({ rfc, ejercicio, periodo, polizaIds }, req.user, motivo));
  }),
);

// POST /api/polizas/cierre-iva?rfc=&ejercicio=&periodo=
router.post('/cierre-iva',
  authenticate,
  permit('polizas:write'),
  asyncHandler(async (req, res) => {
    const { rfc, ejercicio, periodo } = req.query;
    res.status(201).json(await service.generarCierreIVA({ rfc, ejercicio, periodo, user: req.user }));
  }),
);

// POST /api/polizas/:id/revertir  (solo admin)
// Body: { motivo?, revertirCuentas? }  — revertirCuentas default true.
router.post('/:id/revertir',
  authenticate,
  permit('polizas:admin'),
  asyncHandler(async (req, res) => {
    const revertirCuentas = req.body?.revertirCuentas !== false;
    res.json(await service.revertir(req.params.id, req.user, req.body?.motivo, revertirCuentas));
  }),
);

function _toCsv(rows) {
  const headers = [
    'PolizaId', 'Tipo', 'Numero', 'FechaPoliza', 'EstadoPoliza',
    'CfdiUuid', 'TipoCfdi', 'Serie', 'Folio', 'FechaCfdi',
    'EmisorRfc', 'EmisorNombre', 'ReceptorRfc', 'ReceptorNombre',
    'MetodoPago', 'FormaPago', 'Subtotal', 'Total',
    'TotalDebe', 'TotalHaber', 'Diferencia', 'SatStatus', 'Fuentes',
  ];
  const esc = v => {
    const s = String(v ?? '');
    return (s.includes(',') || s.includes('"') || s.includes('\n'))
      ? `"${s.replace(/"/g, '""')}"` : s;
  };
  const lines = [headers.join(',')];
  for (const r of rows) {
    const c = r.cfdi;
    lines.push([
      r.polizaId, r.tipo, r.numero, r.fecha, r.estado,
      r.cfdiUuid,
      c?.tipoDeComprobante ?? '',
      c?.serie             ?? '',
      c?.folio             ?? '',
      c?.fecha ? new Date(c.fecha).toISOString().slice(0, 10) : '',
      c?.emisor?.rfc       ?? '',
      c?.emisor?.nombre    ?? '',
      c?.receptor?.rfc     ?? '',
      c?.receptor?.nombre  ?? '',
      c?.metodoPago        ?? '',
      c?.formaPago         ?? '',
      c?.subTotal          ?? '',
      c?.total             ?? '',
      r.totalDebe, r.totalHaber, r.diferencia,
      c?.satStatus         ?? '',
      (c?.sources ?? []).join('|'),
    ].map(esc).join(','));
  }
  return lines.join('\n');
}

module.exports = router;
