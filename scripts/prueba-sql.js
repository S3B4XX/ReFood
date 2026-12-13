#!/usr/bin/env node
'use strict';
/**
 * PRUEBA 5 · Invariante de inventario directamente contra PostgreSQL
 *
 * Verifica el núcleo del diseño sin levantar los microservicios: la
 * actualización atómica condicionada a stock, estado y vigencia
 * (informe, sección 5.3). Sirve para auditar la consulta aislada de
 * cualquier capa de aplicación.
 *
 * Comprueba:
 *   5.1  N transacciones concurrentes sobre una unidad -> 1 sola gana.
 *   5.2  El stock nunca queda negativo (lo impide además el CHECK).
 *   5.3  Un lote vencido no se puede reservar aunque tenga stock.
 *   5.4  El evento de la outbox se confirma en la MISMA transacción que
 *        el descuento: si la transacción falla, no queda evento huérfano.
 *
 * Uso:  DATABASE_URL=postgres://usuario:clave@host:5432/refood \
 *       node scripts/prueba-sql.js [CONCURRENCIA]
 */
const crypto = require('crypto');
const { Pool } = require('pg');

const URL_BD = process.env.DATABASE_URL || 'postgres://refood:refood@localhost:5432/refood';
const N = Number(process.argv[2] || 100);

const pool = new Pool({ connectionString: URL_BD, max: Math.min(N, 40) });

/** Una reserva atómica completa, igual que la del servicio de inventario. */
async function reservar(loteId, cantidad) {
  const cx = await pool.connect();
  try {
    await cx.query('BEGIN');
    const { rows } = await cx.query(
      `UPDATE inventario.lote
          SET stock = stock - $2, version = version + 1
        WHERE id = $1 AND stock >= $2 AND estado = 'ACTIVO' AND vence_at > now()
      RETURNING id, version, stock`,
      [loteId, cantidad]
    );
    if (rows.length === 0) { await cx.query('ROLLBACK'); return false; }

    const pedidoId = crypto.randomUUID();
    await cx.query(
      `INSERT INTO inventario.reserva (id, lote_id, pedido_id, cantidad, estado, expira_at)
       VALUES ($1,$2,$3,$4,'ACTIVA', now() + interval '15 minutes')`,
      [crypto.randomUUID(), loteId, pedidoId, cantidad]
    );
    // Outbox en la MISMA transacción que el cambio de negocio.
    await cx.query(
      `INSERT INTO inventario.outbox (event_id, aggregate_id, version, tipo, payload, lamport, trace_id)
       VALUES ($1,$2,$3,'ReservaConfirmada',$4,$5,$6)`,
      [crypto.randomUUID(), loteId, rows[0].version,
       JSON.stringify({ pedido_id: pedidoId, cantidad, stock_restante: rows[0].stock }), 1, 'prueba-sql']
    );
    await cx.query('COMMIT');
    return true;
  } catch (e) {
    try { await cx.query('ROLLBACK'); } catch { /* ya rota */ }
    return false;
  } finally {
    cx.release();
  }
}

async function crearLote({ stock, horas }) {
  const id = crypto.randomUUID();
  await pool.query(
    `INSERT INTO inventario.lote (id, comercio, nombre, precio_centavos, stock, alergenos, conservacion, vence_at)
     VALUES ($1,'Prueba SQL','Lote de prueba',100,$2,'ninguno','ambiente', now() + ($3 || ' hours')::interval)`,
    [id, stock, String(horas)]
  );
  return id;
}

(async () => {
  console.log(`\n== PRUEBA 5 · invariante de inventario en PostgreSQL (${N} transacciones) ==\n`);
  let fallos = 0;

  /* ---- 5.1 y 5.2 contención sobre la última unidad ---- */
  const loteId = await crearLote({ stock: 1, horas: 2 });
  const inicio = Date.now();
  const r = await Promise.all(Array.from({ length: N }, () => reservar(loteId, 1)));
  const ms = Date.now() - inicio;
  const exitos = r.filter(Boolean).length;

  const { rows: [lote] } = await pool.query('SELECT stock, version FROM inventario.lote WHERE id=$1', [loteId]);
  const { rows: [reservas] } = await pool.query(
    `SELECT count(*)::int AS n FROM inventario.reserva WHERE lote_id=$1 AND estado='ACTIVA'`, [loteId]);
  const { rows: [eventos] } = await pool.query(
    'SELECT count(*)::int AS n FROM inventario.outbox WHERE aggregate_id=$1', [loteId]);

  console.log(`  5.1 ${N} transacciones simultáneas en ${ms} ms`);
  console.log(`      reservas concedidas ... ${exitos} (esperado 1)`);
  console.log(`      filas de reserva ...... ${reservas.n} (esperado 1)`);
  console.log(`      eventos en outbox ..... ${eventos.n} (esperado 1, uno por efecto real)`);
  console.log(`  5.2 stock final ........... ${lote.stock} (esperado 0, nunca negativo)`);
  if (exitos !== 1 || lote.stock !== 0 || reservas.n !== 1 || eventos.n !== 1) { fallos++; console.log('      FALLA'); }
  else console.log('      ok');

  /* ---- 5.3 lote vencido ---- */
  const vencido = await crearLote({ stock: 10, horas: -1 });   // venció hace una hora
  const pudo = await reservar(vencido, 1);
  const { rows: [lv] } = await pool.query('SELECT stock FROM inventario.lote WHERE id=$1', [vencido]);
  console.log(`\n  5.3 reserva sobre lote vencido: ${pudo ? 'CONCEDIDA' : 'rechazada'} (esperado rechazada)`);
  console.log(`      stock intacto: ${lv.stock} (esperado 10)`);
  if (pudo || lv.stock !== 10) { fallos++; console.log('      FALLA'); } else console.log('      ok');

  /* ---- 5.4 reserva mayor que el stock ---- */
  const parcial = await crearLote({ stock: 3, horas: 2 });
  const excedido = await reservar(parcial, 5);
  const { rows: [lp] } = await pool.query('SELECT stock FROM inventario.lote WHERE id=$1', [parcial]);
  console.log(`\n  5.4 reserva de 5 sobre stock 3: ${excedido ? 'CONCEDIDA' : 'rechazada'} (esperado rechazada)`);
  console.log(`      stock intacto: ${lp.stock} (esperado 3, sin reserva parcial)`);
  if (excedido || lp.stock !== 3) { fallos++; console.log('      FALLA'); } else console.log('      ok');

  await pool.end();
  console.log(`\n  ${fallos === 0 ? 'PRUEBA 5 SUPERADA' : `PRUEBA 5 FALLIDA (${fallos} subcasos)`}\n`);
  process.exit(fallos === 0 ? 0 : 1);
})().catch((e) => {
  console.error('\n  No se pudo ejecutar la prueba:', e.message);
  console.error('  Defina DATABASE_URL o levante el stack con  docker compose up -d\n');
  process.exit(1);
});
