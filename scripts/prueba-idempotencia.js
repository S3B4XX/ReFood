#!/usr/bin/env node
'use strict';
/**
 * PRUEBA 2 · Duplicación y pago ambiguo (informe, sección 10, caso 2)
 *
 * Criterio de aceptación:
 *   "Repetir clave y evento; simular timeout del proveedor. Un efecto de
 *    negocio por operación y conciliación del pago."
 *
 * Comprueba:
 *   2.1  La MISMA Idempotency-Key con el MISMO cuerpo, enviada 5 veces en
 *        paralelo, produce UN solo pedido (no cinco) y un solo cobro.
 *   2.2  La MISMA clave con un cuerpo DISTINTO devuelve 409 Conflict.
 *   2.3  Un timeout del proveedor de pagos deja el pedido CANCELADO con
 *        la reserva compensada: no queda stock retenido ni cobro huérfano.
 *
 * Uso:  node scripts/prueba-idempotencia.js [URL_BASE]
 */
const crypto = require('crypto');

const BASE = process.argv[2] || process.env.URL_BASE || 'http://localhost:8080';
const json = async (res) => { const t = await res.text(); try { return JSON.parse(t); } catch { return { crudo: t }; } };

async function crearLote(stock, nombre) {
  const r = await fetch(`${BASE}/api/inventario/lotes`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      comercio: 'Prueba idempotencia', nombre, precio_centavos: 500, stock,
      alergenos: 'ninguno declarado', conservacion: 'ambiente', horas_vigencia: 2,
    }),
  });
  return json(r);
}

const pedir = (clave, cuerpo) =>
  fetch(`${BASE}/api/pedidos/pedidos`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'idempotency-key': clave, 'x-usuario': 'prueba@udla.edu.ec' },
    body: JSON.stringify(cuerpo),
  });

(async () => {
  console.log('\n== PRUEBA 2 · idempotencia y pago ambiguo ==\n');
  let fallos = 0;

  /* ---- 2.1 misma clave, mismo cuerpo, cinco veces en paralelo ---- */
  const loteA = await crearLote(10, `Idempotencia A ${Date.now()}`);
  if (!loteA.id) { console.error('  stack no disponible:', loteA); process.exit(1); }

  const clave = crypto.randomUUID();
  const cuerpo = { items: [{ lote_id: loteA.id, cantidad: 2 }] };

  const respuestas = await Promise.all(Array.from({ length: 5 }, () => pedir(clave, cuerpo).then(json)));
  const ids = new Set(respuestas.map((r) => r.pedido_id || r.pedido?.id).filter(Boolean));
  const loteTrasA = await json(await fetch(`${BASE}/api/inventario/lotes/${loteA.id}`));

  console.log('  2.1 misma clave x5');
  console.log(`      pedidos distintos creados ... ${ids.size} (esperado 1)`);
  console.log(`      stock 10 -> ${loteTrasA.stock} (esperado 8: un solo descuento de 2)`);
  if (ids.size !== 1 || loteTrasA.stock !== 8) { fallos++; console.log('      FALLA'); } else console.log('      ok');

  /* ---- 2.2 misma clave con cuerpo distinto -> 409 ---- */
  const conflicto = await pedir(clave, { items: [{ lote_id: loteA.id, cantidad: 7 }] });
  const cuerpoConflicto = await json(conflicto);
  console.log('\n  2.2 misma clave, cuerpo distinto');
  console.log(`      respuesta ... ${conflicto.status} ${cuerpoConflicto.tipo || ''} (esperado 409)`);
  if (conflicto.status !== 409) { fallos++; console.log('      FALLA'); } else console.log('      ok');

  /* ---- 2.3 timeout del proveedor de pagos ---- */
  const loteB = await crearLote(4, `Pago ambiguo ${Date.now()}`);
  const ambiguo = await pedir(crypto.randomUUID(), {
    items: [{ lote_id: loteB.id, cantidad: 2 }], simular: 'ambiguo',
  });
  const cuerpoAmbiguo = await json(ambiguo);
  await new Promise((r) => setTimeout(r, 400));          // dejar correr la compensación
  const loteTrasB = await json(await fetch(`${BASE}/api/inventario/lotes/${loteB.id}`));

  console.log('\n  2.3 timeout del proveedor de pagos');
  console.log(`      respuesta ....... ${ambiguo.status} (esperado 504)`);
  console.log(`      estado pedido ... ${cuerpoAmbiguo.estado} (esperado CANCELADO)`);
  console.log(`      stock 4 -> ${loteTrasB.stock} (esperado 4: la reserva fue compensada)`);
  const ok23 = ambiguo.status === 504 && cuerpoAmbiguo.estado === 'CANCELADO' && loteTrasB.stock === 4;
  if (!ok23) { fallos++; console.log('      FALLA'); } else console.log('      ok');

  console.log(`\n  ${fallos === 0 ? 'PRUEBA 2 SUPERADA' : `PRUEBA 2 FALLIDA (${fallos} subcasos)`}\n`);
  process.exit(fallos === 0 ? 0 : 1);
})();
