#!/usr/bin/env node
'use strict';
/**
 * PRUEBA 0 · Mecanismos de coordinación y resiliencia (sin infraestructura)
 *
 * Verifica, sin necesidad de levantar Docker, los invariantes de las
 * piezas que el informe describe en las secciones 4 y 5:
 *   - reloj lógico de Lamport y su orden total de desempate
 *   - retroceso exponencial con jitter dentro de los límites declarados
 *   - transiciones del circuit breaker con los parámetros del informe
 *   - el timeout propaga cancelación y se marca como indeterminado
 *   - un rechazo de negocio nunca se reintenta
 *
 * Uso:  node scripts/prueba-unitaria.js
 */
const assert = require('assert');
const { RelojLamport } = require('../lib/lamport');
const { CircuitBreaker, conTimeout, conReintentos, esperaConJitter } = require('../lib/resiliencia');

let casos = 0;
const casosFallidos = [];

async function caso(nombre, fn) {
  casos += 1;
  try {
    await fn();
    console.log(`  ok   ${nombre}`);
  } catch (e) {
    casosFallidos.push(nombre);
    console.log(`  FALLA ${nombre}\n        ${e.message}`);
  }
}

(async () => {
  console.log('\n== PRUEBA 0 · coordinación y resiliencia ==\n');

  /* ---------------- Lamport (informe 5.1) ---------------- */
  await caso('Lamport: un evento local incrementa el reloj', () => {
    const r = new RelojLamport('n1');
    assert.strictEqual(r.tick(), 1);
    assert.strictEqual(r.tick(), 2);
  });

  await caso('Lamport: al recibir t el reloj pasa a max(L,t)+1', () => {
    const r = new RelojLamport('pedidos');
    r.tick(); r.tick(); r.tick();          // L = 3
    assert.strictEqual(r.recibir(5), 6);   // ejemplo literal del informe
    assert.strictEqual(r.tick(), 7);
  });

  await caso('Lamport: si a precede causalmente a b entonces L(a) < L(b)', () => {
    const emisor = new RelojLamport('inventario');
    const receptor = new RelojLamport('notificaciones');
    const la = emisor.tick();              // evento a (envío)
    const lb = receptor.recibir(la);       // evento b (recepción)
    assert.ok(la < lb, `esperaba ${la} < ${lb}`);
  });

  await caso('Lamport: el par (L, nodo) da un orden total determinista', () => {
    const a = { lamport: 7, nodo: 'nodo-a' };
    const b = { lamport: 7, nodo: 'nodo-b' };
    assert.ok(RelojLamport.comparar(a, b) < 0);
    assert.ok(RelojLamport.comparar(b, a) > 0);
    assert.strictEqual(RelojLamport.comparar(a, a), 0);
  });

  /* ------------- Jitter (informe, sección 4) ------------- */
  await caso('jitter: la espera queda en [0, min(techo, base*2^n))', () => {
    for (let intento = 0; intento < 8; intento++) {
      for (let i = 0; i < 200; i++) {
        const e = esperaConJitter(intento, 1000, 30000);
        const tope = Math.min(30000, 1000 * Math.pow(2, intento));
        assert.ok(e >= 0 && e < Math.max(1, tope), `espera ${e} fuera de [0, ${tope})`);
      }
    }
  });

  await caso('jitter: dos clientes no reintentan en el mismo instante', () => {
    const muestras = new Set();
    for (let i = 0; i < 200; i++) muestras.add(esperaConJitter(4, 1000, 30000));
    assert.ok(muestras.size > 50, `demasiada coincidencia: ${muestras.size} valores distintos`);
  });

  /* ---------------- Timeout ---------------- */
  await caso('timeout: aborta, marca TIMEOUT y lo declara indeterminado', async () => {
    try {
      await conTimeout(40, (signal) => new Promise((_r, rechazar) => {
        signal.addEventListener('abort', () => rechazar(new Error('abortada')));
      }), 'operacion-lenta');
      assert.fail('debió lanzar');
    } catch (e) {
      assert.strictEqual(e.codigo, 'TIMEOUT');
      // Clave del informe: el timeout NO prueba que la operación no ocurrió.
      assert.strictEqual(e.indeterminado, true);
    }
  });

  /* ---------------- Reintentos ---------------- */
  await caso('reintentos: se reintenta lo retriable hasta lograrlo', async () => {
    let llamadas = 0;
    const r = await conReintentos(async () => {
      llamadas += 1;
      if (llamadas < 3) { const e = new Error('caída'); e.codigo = 'RED'; throw e; }
      return 'ok';
    }, { intentos: 5, baseMs: 1, techoMs: 5 });
    assert.strictEqual(r, 'ok');
    assert.strictEqual(llamadas, 3);
  });

  await caso('reintentos: un rechazo de NEGOCIO no se reintenta jamás', async () => {
    let llamadas = 0;
    try {
      await conReintentos(async () => {
        llamadas += 1;
        const e = new Error('sin stock'); e.codigo = 'NEGOCIO'; throw e;
      }, { intentos: 5, baseMs: 1 });
      assert.fail('debió lanzar');
    } catch (e) {
      assert.strictEqual(e.codigo, 'NEGOCIO');
      assert.strictEqual(llamadas, 1, 'un rechazo de negocio se reintentó');
    }
  });

  /* ------------- Circuit breaker (informe, sección 4) ------------- */
  await caso('breaker: abre tras >=50 % de fallos en una ventana de 20', async () => {
    const cb = new CircuitBreaker({ nombre: 'prueba', ventana: 20, umbral: 0.5, pausaMs: 50, pruebas: 3 });
    for (let i = 0; i < 20; i++) {
      try { await cb.ejecutar(async () => { throw new Error('caído'); }); } catch { /* esperado */ }
    }
    assert.strictEqual(cb.estadoActual().estado, 'ABIERTO');
  });

  await caso('breaker: abierto falla rápido sin tocar al dependiente', async () => {
    const cb = new CircuitBreaker({ nombre: 'prueba', ventana: 4, umbral: 0.5, pausaMs: 10000, pruebas: 3 });
    for (let i = 0; i < 4; i++) {
      try { await cb.ejecutar(async () => { throw new Error('caído'); }); } catch { /* esperado */ }
    }
    let invocado = false;
    try {
      await cb.ejecutar(async () => { invocado = true; return 'ok'; });
      assert.fail('debió cortocircuitar');
    } catch (e) {
      assert.strictEqual(e.codigo, 'CIRCUITO_ABIERTO');
      assert.strictEqual(invocado, false, 'se llamó al dependiente con el circuito abierto');
    }
  });

  await caso('breaker: tras la pausa prueba y se cierra con N éxitos', async () => {
    const cb = new CircuitBreaker({ nombre: 'prueba', ventana: 4, umbral: 0.5, pausaMs: 30, pruebas: 3 });
    for (let i = 0; i < 4; i++) {
      try { await cb.ejecutar(async () => { throw new Error('caído'); }); } catch { /* esperado */ }
    }
    assert.strictEqual(cb.estadoActual().estado, 'ABIERTO');
    await new Promise((r) => setTimeout(r, 40));
    for (let i = 0; i < 3; i++) await cb.ejecutar(async () => 'ok');
    assert.strictEqual(cb.estadoActual().estado, 'CERRADO');
  });

  await caso('breaker: un rechazo de negocio no cuenta como fallo del servicio', async () => {
    const cb = new CircuitBreaker({ nombre: 'prueba', ventana: 4, umbral: 0.5, pausaMs: 50, pruebas: 3 });
    for (let i = 0; i < 8; i++) {
      try {
        await cb.ejecutar(async () => { const e = new Error('sin stock'); e.codigo = 'NEGOCIO'; throw e; });
      } catch { /* esperado */ }
    }
    assert.strictEqual(cb.estadoActual().estado, 'CERRADO');
  });

  /* ---------------- resultado ---------------- */
  console.log(`\n  ${casos - casosFallidos.length}/${casos} casos superados`);
  if (casosFallidos.length) {
    console.log(`  fallaron: ${casosFallidos.join(', ')}\n`);
    process.exit(1);
  }
  console.log('  PRUEBA 0 SUPERADA\n');
})();
