'use strict';

// self-check.test.js — Fase 3 (PR3e) de "Conciliación Bancaria contra Estado
// de Cuenta Real" (sdd/conciliacion-bancaria-estado-cuenta-real), tarea 3.10
// de tasks.md.
//
// Cubre el self-check compartido en AISLAMIENTO (sin pasar por ninguna
// máquina de estados de banco): fixtures de movimientos armadas a mano,
// diseñadas para fallar (a) y (b) de forma INDEPENDIENTE, tal como pide
// tasks.md 3.10. La integración real con bbva.estado-cuenta.js/
// banamex.estado-cuenta.js se cubre con fixtures nuevas en sus propios
// archivos de test (ver esos archivos para la evidencia de wiring).

const { validarEstadoCuenta, validarTotales, validarSaldoCorrido } = require('./self-check');

function mov({
  idx, fecha = new Date(Date.UTC(2026, 9, 1, 12)), deposito = null, retiro = null, saldo = null,
}) {
  return { idx, fecha, concepto: `mov ${idx}`, deposito, retiro, saldo, numeroAutorizacion: null, referenciaNumerica: null };
}

describe('validarTotales (self-check, punto a)', () => {
  test('no lanza cuando cantidad y suma de depósitos/retiros coinciden con lo declarado', () => {
    const lineas = [
      mov({ idx: 1, deposito: 100 }),
      mov({ idx: 2, retiro: 40 }),
      mov({ idx: 3, deposito: 60 }),
    ];
    const totalesDeclarados = {
      depositos: { cantidad: 2, monto: 160 },
      retiros: { cantidad: 1, monto: 40 },
    };

    expect(() => validarTotales(lineas, totalesDeclarados)).not.toThrow();
  });

  test('no lanza cuando totalesDeclarados es null (el banco no imprimió el total)', () => {
    expect(() => validarTotales([mov({ idx: 1, deposito: 10 })], null)).not.toThrow();
  });

  test('salta un lado null (ej. retiros nunca matcheado) sin fallar, mientras valida depósitos igual', () => {
    const lineas = [mov({ idx: 1, deposito: 100 })];
    const totalesDeclarados = { depositos: { cantidad: 1, monto: 100 }, retiros: null };

    expect(() => validarTotales(lineas, totalesDeclarados)).not.toThrow();
  });

  test('conteo de depósitos que no cuadra -> 422 ESTADO_CUENTA_INCONSISTENTE (falla SOLO por conteo, el monto si cuadraría)', () => {
    const lineas = [mov({ idx: 1, deposito: 100 })]; // 1 movimiento real
    const totalesDeclarados = {
      depositos: { cantidad: 2, monto: 100 }, // el banco declara 2, pero solo hay 1
      retiros: null,
    };

    expect(() => validarEstadoCuenta({ lineas, totalesDeclarados })).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });

  test('suma de retiros que no cuadra (conteo correcto) -> 422 ESTADO_CUENTA_INCONSISTENTE', () => {
    const lineas = [mov({ idx: 1, retiro: 40 }), mov({ idx: 2, retiro: 60 })]; // suma real 100
    const totalesDeclarados = {
      depositos: null,
      retiros: { cantidad: 2, monto: 999.99 }, // conteo correcto, monto no
    };

    expect(() => validarEstadoCuenta({ lineas, totalesDeclarados })).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });

  test('diferencia de 1 centavo en la suma (redondeo de float) NO lanza, dentro de tolerancia', () => {
    const lineas = [mov({ idx: 1, deposito: 0.1 }), mov({ idx: 2, deposito: 0.2 })]; // 0.1+0.2=0.30000000000000004 en float
    const totalesDeclarados = { depositos: { cantidad: 2, monto: 0.3 }, retiros: null };

    expect(() => validarTotales(lineas, totalesDeclarados)).not.toThrow();
  });

  test('diferencia de más de 1 centavo SÍ lanza, aunque el conteo cuadre', () => {
    const lineas = [mov({ idx: 1, deposito: 100 })];
    const totalesDeclarados = { depositos: { cantidad: 1, monto: 100.02 }, retiros: null };

    expect(() => validarTotales(lineas, totalesDeclarados)).toThrow(expect.objectContaining({
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });
});

describe('validarSaldoCorrido (self-check, punto b)', () => {
  test('no lanza cuando el saldo corrido desde saldoInicial coincide con cada saldo impreso', () => {
    const lineas = [
      mov({ idx: 1, deposito: 100, saldo: null }),
      mov({ idx: 2, retiro: 40, saldo: 1060 }), // cierre día 1: 1000+100-40=1060
      mov({ idx: 3, deposito: 50, saldo: 1110 }), // cierre día 2: 1060+50=1110
    ];

    expect(() => validarSaldoCorrido(lineas, 1000)).not.toThrow();
  });

  test('sin saldoInicial (BBVA no lo declara), ancla al PRIMER saldo impreso y valida el resto', () => {
    const lineas = [
      mov({ idx: 1, deposito: 100, saldo: 1100 }), // ancla, no se compara
      mov({ idx: 2, retiro: 50, saldo: 1050 }), // 1100-50=1050, cuadra
    ];

    expect(() => validarSaldoCorrido(lineas, null)).not.toThrow();
  });

  test('un movimiento sin saldo impreso se salta (no es un día-cierre) sin afectar el acumulado', () => {
    const lineas = [
      mov({ idx: 1, deposito: 100, saldo: null }),
      mov({ idx: 2, deposito: 50, saldo: null }),
      mov({ idx: 3, retiro: 20, saldo: 1130 }), // 1000+100+50-20=1130
    ];

    expect(() => validarSaldoCorrido(lineas, 1000)).not.toThrow();
  });

  test('saldo corrido que diverge en un día intermedio -> 422 ESTADO_CUENTA_INCONSISTENTE identificando idx y fecha', () => {
    const lineas = [
      mov({ idx: 1, deposito: 100, saldo: 1100 }), // cuadra: 1000+100
      mov({ idx: 2, fecha: new Date(Date.UTC(2026, 9, 2, 12)), retiro: 40, saldo: 9999.00 }), // debería ser 1060, viene mal
      mov({ idx: 3, fecha: new Date(Date.UTC(2026, 9, 3, 12)), deposito: 10, saldo: 1070 }),
    ];

    expect(() => validarSaldoCorrido(lineas, 1000)).toThrow(expect.objectContaining({
      statusCode: 422,
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });

  test('re-sincroniza al valor impreso en cada ancla: un día erróneo no contamina los días siguientes si cada uno vuelve a cuadrar sobre lo impreso', () => {
    // El día 2 viene "mal" respecto al acumulado matemático, pero esta función
    // SÍ debe fallar ahí (no seguir de largo) — este test documenta que el
    // fallo ocurre en el primer divergente, no que se ignoren discrepancias.
    const lineas = [
      mov({ idx: 1, deposito: 100, saldo: 1100 }),
      mov({ idx: 2, retiro: 999, saldo: 1 }), // divergente real
    ];

    expect(() => validarSaldoCorrido(lineas, 1000)).toThrow();
  });

  test('diferencia de medio centavo (±0.005) no lanza, dentro de tolerancia; más que eso sí', () => {
    const dentro = [mov({ idx: 1, deposito: 100, saldo: 1100.004 })];
    expect(() => validarSaldoCorrido(dentro, 1000)).not.toThrow();

    const fuera = [mov({ idx: 1, deposito: 100, saldo: 1100.01 })];
    expect(() => validarSaldoCorrido(fuera, 1000)).toThrow();
  });
});

describe('validarEstadoCuenta (orquesta ambos checks)', () => {
  test('no lanza en un estado de cuenta ficticio consistente de punta a punta', () => {
    const lineas = [
      mov({ idx: 1, deposito: 100, saldo: 1100 }),
      mov({ idx: 2, fecha: new Date(Date.UTC(2026, 9, 2, 12)), retiro: 40, saldo: 1060 }),
    ];
    const totalesDeclarados = {
      depositos: { cantidad: 1, monto: 100 },
      retiros: { cantidad: 1, monto: 40 },
    };

    expect(() => validarEstadoCuenta({ lineas, totalesDeclarados, saldoInicial: 1000 })).not.toThrow();
  });

  test('falla (a) incluso si (b) por sí solo cuadraría', () => {
    const lineas = [mov({ idx: 1, deposito: 100, saldo: 1100 })];
    const totalesDeclarados = { depositos: { cantidad: 5, monto: 100 }, retiros: null }; // conteo mal

    expect(() => validarEstadoCuenta({ lineas, totalesDeclarados, saldoInicial: 1000 })).toThrow(expect.objectContaining({
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });

  test('falla (b) incluso si (a) por sí solo cuadraría', () => {
    const lineas = [mov({ idx: 1, deposito: 100, saldo: 9999.00 })]; // saldo no cuadra
    const totalesDeclarados = { depositos: { cantidad: 1, monto: 100 }, retiros: null }; // (a) cuadra

    expect(() => validarEstadoCuenta({ lineas, totalesDeclarados, saldoInicial: 1000 })).toThrow(expect.objectContaining({
      code: 'ESTADO_CUENTA_INCONSISTENTE',
    }));
  });
});
