'use strict';

// Arnés liviano para probar POST /api/polizas/busqueda-por-cxc en LOCAL sin
// levantar la app completa (OCR/Redis/cron jobs, que hacía que app.js se
// quedara colgado/lento en esta máquina). Monta SOLO poliza.routes sobre un
// Express mínimo, contra la Postgres/Mongo real de desarrollo. SOLO LECTURA
// para el endpoint en sí (es un GET de negocio aunque viaje como POST).

require('dotenv').config();
const express = require('express');
const jwt = require('jsonwebtoken');
const http = require('http');
const { Client } = require('pg');

async function main() {
  // Usuario admin ya existente en esta base de dev (no se crea nada nuevo).
  const pg = new Client({ connectionString: process.env.POSTGRES_URI });
  await pg.connect();
  const { rows: [admin] } = await pg.query("SELECT auth0_sub FROM users WHERE role = 'admin' LIMIT 1");
  await pg.end();
  if (!admin) throw new Error('No hay ningún usuario admin en esta base de dev para firmar el token de prueba.');

  const token = jwt.sign({ sub: admin.auth0_sub }, process.env.TEST_AUTH_SECRET, { algorithm: 'HS256', expiresIn: '5m' });

  const app = express();
  app.use(express.json());
  app.use('/api/polizas', require('../domains/polizas/poliza.routes'));

  const server = await new Promise((resolve) => {
    const s = app.listen(0, () => resolve(s));
  });
  const port = server.address().port;
  console.log(`Arnés de prueba escuchando en localhost:${port} (solo el router de pólizas, nada más)\n`);

  const body = JSON.stringify({
    cxcs: [
      { serie: 'T0', folioExterno: '999900001' }, // esperado: póliza 999002 (no la 999001, cancelada)
      { serie: 'T0', folioExterno: '999900002' }, // esperado: vacío (no existe)
    ],
  });

  const respuesta = await new Promise((resolve, reject) => {
    const req = http.request({
      host: 'localhost', port, path: '/api/polizas/busqueda-por-cxc', method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(body), Authorization: `Bearer ${token}` },
    }, (res) => {
      let data = '';
      res.on('data', (c) => data += c);
      res.on('end', () => resolve({ status: res.statusCode, body: data }));
    });
    req.on('error', reject);
    req.write(body);
    req.end();
  });

  console.log('HTTP', respuesta.status);
  console.log(JSON.stringify(JSON.parse(respuesta.body), null, 2));

  server.close();
  process.exit(0);
}

main().catch((err) => { console.error('ERROR:', err.message); process.exit(1); });
