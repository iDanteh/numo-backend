'use strict';

// numoShopifyMatchCron.clusterGate.test.js — solicitud-cobro-numo-shopify (PR2, Phase 5.3).
// Mismo patrón que satSyncJob.clusterGate.test.js: este módulo se require() TAMBIÉN desde
// numo-collection-request.routes.js (sin gate, para POST /:id/buscar), así que el gate de
// "una sola vez por cluster" de app.js no alcanza por sí solo — el propio archivo necesita su
// chequeo interno (ver cluster-primario.js). Cubre el caso real: worker secundario (id !== 1)
// -> cero cron.schedule(...) al requerir el módulo.
//
// Archivo separado de numoShopifyMatchCron.test.js a propósito (no mezclar) porque acá
// 'cluster' se mockea como worker secundario para TODO el archivo — los demás tests corren
// como proceso normal (isWorker:false -> esWorkerPrimario() siempre true).

jest.mock('cluster', () => ({ isWorker: true, worker: { id: 2 } }));
jest.mock('node-cron', () => ({ schedule: jest.fn(() => ({ stop: jest.fn() })) }));
jest.mock('../domains/numo-collection-requests/NumoCollectionRequest.model');
jest.mock('../domains/banks/BankMovement.model');
jest.mock('../../shared/services/global-config.service', () => ({ getValue: jest.fn() }));

test('worker secundario (cluster.worker.id !== 1): ningún cron.schedule se registra al requerir numoShopifyMatchCron', () => {
  jest.resetModules();
  const cron = require('node-cron');

  require('./numoShopifyMatchCron');

  expect(cron.schedule).not.toHaveBeenCalled();
});
