#!/usr/bin/env node
'use strict';
/**
 * PRUEBA 3 · Aislamiento de fallos y cola de mensajes no entregables
 *            (informe, sección 3 "transparencia de fallo" y sección 4 "DLQ")
 *
 * Criterio de aceptación:
 *   "La caída de notificaciones no detiene la compra; mostrar aviso
 *    pendiente." / "Tras agotar intentos, enviar a cola de revisión
 *    durable, alertar y reprocesar."
 *
 * Qué hace:
 *   3.1  Consulta la topología: instancias registradas y quorum de etcd.
 *   3.2  Realiza una compra cuyo evento HACE FALLAR al consumidor de
 *        notificaciones de forma persistente. El pedido debe confirmarse
 *        igual: el fallo del consumidor no bloquea la transacción.
 *   3.3  Tras los reintentos, el mensaje debe aparecer en refood.dlq.
 *
 * Uso:  node scripts/prueba-aislamiento.js [URL_BASE] [URL_RABBIT_ADMIN]
 */
const crypto = require('crypto');

const BASE = process.argv[2] || process.env.URL_BASE || 'http://localhost:8080';
const ADMIN = process.argv[3] || process.env.URL_RABBIT_ADMIN || 'http://localhost:15672';
const AUTH = 'Basic ' + Buffer.from('refood:refood').toString('base64');

const json = async (res) => { const t = await res.text(); try { return JSON.parse(t); } catch { return { crudo: t }; } };
const dormir = (ms) => new Promise((r) => setTimeout(r, ms));

async function mensajesEnDlq() {
  try {
    const r = await fetch(`${ADMIN}/api/queues/%2F/refood.dlq`, { headers: { authorization: AUTH } });
    if (!r.ok) return null;
    const q = await r.json();
    return q.messages ?? 0;
  } catch {
    return null;   // la consola de RabbitMQ no está expuesta: no es un fallo de la prueba
  }
}

(async () => {
  console.log('\n== PRUEBA 3 · aislamiento de fallos y DLQ ==\n');
  let fallos = 0;

  /* ---- 3.1 topología y quorum ---- */
  const topo = await json(await fetch(`${BASE}/api/topologia`));
  if (!topo.servicios) { console.error('  stack no disponible:', topo); process.exit(1); }

  console.log('  3.1 topología descubierta');
  for (const [nombre, s] of Object.entries(topo.servicios)) {
    console.log(`      ${nombre.padEnd(15)} ${s.instancias_registradas} instancia(s) · ${s.resuelto_por} · circuito ${s.circuito.estado}`);
  }
  console.log(`      coordinación: ${topo.coordinacion.quorum} · hay quorum: ${topo.coordinacion.hay_quorum}`);
  const lider = topo.coordinacion.miembros.find((m) => m.es_lider);
  if (lider) console.log(`      líder Raft de etcd: ${lider.endpoint}`);
  if (!topo.coordinacion.hay_quorum) { fallos++; console.log('      FALLA: sin quorum'); }

  /* ---- 3.2 la compra no se detiene aunque el consumidor falle ---- */
  const lote = await json(await fetch(`${BASE}/api/inventario/lotes`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      comercio: 'Prueba aislamiento', nombre: `Evento veneno ${Date.now()}`,
      precio_centavos: 300, stock: 3, alergenos: 'ninguno declarado',
      conservacion: 'ambiente', horas_vigencia: 2,
    }),
  }));

  const dlqAntes = await mensajesEnDlq();

  const compra = await fetch(`${BASE}/api/pedidos/pedidos`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'idempotency-key': crypto.randomUUID(), 'x-usuario': 'prueba@udla.edu.ec' },
    body: JSON.stringify({ items: [{ lote_id: lote.id, cantidad: 1 }], simular: 'fallo-consumidor' }),
  });
  const cuerpoCompra = await json(compra);

  console.log('\n  3.2 compra con consumidor de notificaciones fallando');
  console.log(`      respuesta ....... ${compra.status} (esperado 201)`);
  console.log(`      estado pedido ... ${cuerpoCompra.estado} (esperado CONFIRMADO)`);
  const ok32 = compra.status === 201 && cuerpoCompra.estado === 'CONFIRMADO';
  if (!ok32) { fallos++; console.log('      FALLA: el fallo del consumidor bloqueó la compra'); }
  else console.log('      ok: el fallo del consumidor no detuvo la transacción');

  /* ---- 3.3 el mensaje acaba en la DLQ ---- */
  console.log('\n  3.3 enrutado a la cola de revisión (DLQ)');
  if (dlqAntes === null) {
    console.log('      omitido: la API de administración de RabbitMQ no está accesible en ' + ADMIN);
    console.log('      verifíquelo a mano en http://localhost:15672 (refood/refood), cola refood.dlq');
  } else {
    let dlqDespues = dlqAntes;
    for (let i = 0; i < 15 && dlqDespues <= dlqAntes; i++) {
      await dormir(1000);
      dlqDespues = await mensajesEnDlq();
    }
    console.log(`      mensajes en refood.dlq: ${dlqAntes} -> ${dlqDespues}`);
    if (dlqDespues > dlqAntes) console.log('      ok: tras agotar los reintentos el evento fue a revisión, no se perdió');
    else { fallos++; console.log('      FALLA: no llegó a la DLQ dentro del plazo'); }
  }

  console.log(`\n  ${fallos === 0 ? 'PRUEBA 3 SUPERADA' : `PRUEBA 3 FALLIDA (${fallos} subcasos)`}\n`);
  process.exit(fallos === 0 ? 0 : 1);
})();
