#!/usr/bin/env node
'use strict';
/**
 * PRUEBA 1 · Concurrencia de inventario (informe, sección 10, caso 1)
 *
 * Criterio de aceptación:
 *   "100 solicitudes sobre una unidad disponible: exactamente una reserva
 *    válida; stock nunca negativo."
 *
 * Lanza N reservas SIMULTÁNEAS sobre el mismo lote y comprueba que el
 * número de éxitos es exactamente igual al stock inicial, que el resto se
 * rechaza como conflicto de negocio y que el stock final es cero.
 *
 * Uso:  node scripts/prueba-concurrencia.js [URL_BASE] [SOLICITUDES]
 *       node scripts/prueba-concurrencia.js http://localhost:8080 100
 */
const crypto = require('crypto');

const BASE = process.argv[2] || process.env.URL_BASE || 'http://localhost:8080';
const N = Number(process.argv[3] || 100);

const json = async (res) => { const t = await res.text(); try { return JSON.parse(t); } catch { return { crudo: t }; } };

(async () => {
  console.log(`\n== PRUEBA 1 · ${N} reservas simultáneas sobre el mismo lote ==\n`);

  // 1) Crear un lote con UNA sola unidad: el peor caso de contención.
  const creacion = await fetch(`${BASE}/api/inventario/lotes`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      comercio: 'Prueba de carga',
      nombre: `Última unidad ${new Date().toISOString()}`,
      precio_centavos: 100,
      stock: 1,
      alergenos: 'ninguno declarado',
      conservacion: 'ambiente',
      horas_vigencia: 2,
    }),
  });
  const lote = await json(creacion);
  if (!lote.id) {
    console.error('  No se pudo crear el lote de prueba:', lote);
    console.error('  ¿Está el stack levantado?  docker compose up -d --build');
    process.exit(1);
  }
  console.log(`  lote creado: ${lote.id} (stock inicial = 1)`);

  // 2) Disparar las N reservas a la vez, sin escalonarlas.
  const inicio = Date.now();
  const resultados = await Promise.all(
    Array.from({ length: N }, async () => {
      try {
        const r = await fetch(`${BASE}/api/inventario/reservas`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ pedido_id: crypto.randomUUID(), items: [{ lote_id: lote.id, cantidad: 1 }] }),
        });
        return { estado: r.status };
      } catch (e) {
        return { estado: 0, error: e.message };
      }
    })
  );
  const ms = Date.now() - inicio;

  const exitos = resultados.filter((r) => r.estado === 201).length;
  const conflictos = resultados.filter((r) => r.estado === 409).length;
  const otros = resultados.filter((r) => r.estado !== 201 && r.estado !== 409);

  // 3) Estado final según la AUTORIDAD (no según la proyección eventual).
  const final = await json(await fetch(`${BASE}/api/inventario/lotes/${lote.id}`));

  console.log(`\n  solicitudes .......... ${N} en ${ms} ms`);
  console.log(`  reservas válidas ..... ${exitos}`);
  console.log(`  rechazos (409) ....... ${conflictos}`);
  console.log(`  otras respuestas ..... ${otros.length}${otros.length ? ' -> ' + JSON.stringify(otros.slice(0, 3)) : ''}`);
  console.log(`  stock final .......... ${final.stock}`);
  console.log(`  versión del lote ..... ${final.version}`);

  const ok = exitos === 1 && final.stock === 0 && conflictos === N - 1;
  console.log(`\n  ${ok ? 'PRUEBA 1 SUPERADA' : 'PRUEBA 1 FALLIDA'}`);
  console.log('  criterio: exactamente 1 reserva válida, stock final 0, nunca negativo\n');
  process.exit(ok ? 0 : 1);
})();
