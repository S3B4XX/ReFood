#!/usr/bin/env node
'use strict';
/**
 * PRUEBA 4 · Modelos de consistencia por dominio (informe, sección 5)
 *
 * Demuestra que la plataforma NO lleva una sola etiqueta CAP:
 *
 *   4.1  INVENTARIO (CP / PC-EC): lectura tras escritura. Inmediatamente
 *        después de reservar, la autoridad ya refleja el stock nuevo.
 *   4.2  CATÁLOGO (AP / PA-EL): la proyección puede ir atrasada y lo
 *        declara con su antigüedad; converge en segundos.
 *   4.3  El catálogo NUNCA autoriza una reserva: aunque muestre stock
 *        viejo, la reserva se decide contra la autoridad.
 *
 * Uso:  node scripts/prueba-consistencia.js [URL_BASE]
 */
const crypto = require('crypto');

const BASE = process.argv[2] || process.env.URL_BASE || 'http://localhost:8080';
const json = async (res) => { const t = await res.text(); try { return JSON.parse(t); } catch { return { crudo: t }; } };
const dormir = (ms) => new Promise((r) => setTimeout(r, ms));

(async () => {
  console.log('\n== PRUEBA 4 · consistencia por dominio ==\n');
  let fallos = 0;

  const lote = await json(await fetch(`${BASE}/api/inventario/lotes`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      comercio: 'Prueba consistencia', nombre: `Consistencia ${Date.now()}`,
      precio_centavos: 200, stock: 5, alergenos: 'ninguno declarado',
      conservacion: 'ambiente', horas_vigencia: 2,
    }),
  }));
  if (!lote.id) { console.error('  stack no disponible:', lote); process.exit(1); }

  /* ---- 4.1 lectura tras escritura en la autoridad ---- */
  await fetch(`${BASE}/api/inventario/reservas`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ pedido_id: crypto.randomUUID(), items: [{ lote_id: lote.id, cantidad: 3 }] }),
  });
  const autoridad = await json(await fetch(`${BASE}/api/inventario/lotes/${lote.id}`));

  console.log('  4.1 inventario (CP / PC-EC) · lectura tras escritura');
  console.log(`      stock en la autoridad inmediatamente después: ${autoridad.stock} (esperado 2)`);
  if (autoridad.stock !== 2) { fallos++; console.log('      FALLA'); } else console.log('      ok');

  /* ---- 4.2 la proyección converge, y lo declara ---- */
  console.log('\n  4.2 catálogo (AP / PA-EL) · convergencia eventual');
  let proyeccion = null;
  let convergio = false;
  for (let i = 0; i < 20; i++) {
    const cat = await json(await fetch(`${BASE}/api/catalogo/catalogo`));
    proyeccion = (cat.lotes || []).find((l) => l.lote_id === lote.id);
    if (proyeccion && proyeccion.stock === 2) { convergio = true; break; }
    await dormir(500);
  }
  if (proyeccion) {
    console.log(`      stock en la proyección: ${proyeccion.stock} · antigüedad declarada: ${proyeccion.antiguedad_ms} ms · versión ${proyeccion.version}`);
  }
  console.log(`      convergió al valor de la autoridad: ${convergio}`);
  if (!convergio) { fallos++; console.log('      FALLA: la proyección no convergió en 10 s'); } else console.log('      ok');

  /* ---- 4.3 la proyección no autoriza ---- */
  const exceso = await fetch(`${BASE}/api/inventario/reservas`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ pedido_id: crypto.randomUUID(), items: [{ lote_id: lote.id, cantidad: 99 }] }),
  });
  console.log('\n  4.3 el catálogo no autoriza stock');
  console.log(`      reserva de 99 unidades sobre 2 disponibles: ${exceso.status} (esperado 409)`);
  if (exceso.status !== 409) { fallos++; console.log('      FALLA'); } else console.log('      ok: la decisión la toma la autoridad, no la vista eventual');

  console.log(`\n  ${fallos === 0 ? 'PRUEBA 4 SUPERADA' : `PRUEBA 4 FALLIDA (${fallos} subcasos)`}\n`);
  process.exit(fallos === 0 ? 0 : 1);
})();
