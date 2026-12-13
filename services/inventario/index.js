'use strict';
/**
 * SERVICIO: OFERTAS E INVENTARIO
 * Clasificación CAP/PACELC: CP / PC-EC (informe, sección 5).
 *
 * Es la ÚNICA autoridad de escritura sobre el stock. Toda lectura que
 * decida una reserva se hace contra este servicio, nunca contra la
 * proyección eventual del catálogo.
 *
 * Invariante que defiende: jamás se reserva más de lo que existe y el
 * stock nunca queda negativo, ni con 100 clientes simultáneos sobre la
 * última unidad.
 */
const crypto = require('crypto');
const db = require('../../lib/db');
const bus = require('../../lib/bus');
const log = require('../../lib/log');
const etcd = require('../../lib/etcd');
const { crearApp, apagadoOrdenado } = require('../../lib/http');
const { encolarEvento, iniciarRelay } = require('../../lib/outbox');
const { RelojLamport } = require('../../lib/lamport');

const ESQUEMA = 'inventario';
const PUERTO = Number(process.env.PUERTO || 3001);
const MINUTOS_RESERVA = Number(process.env.MINUTOS_RESERVA || 15);

const reloj = new RelojLamport(log.INSTANCIA);
let listo = false;

const app = crearApp({ nombre: 'inventario', estaListo: async () => listo });

/* ------------------------------------------------------------------ */
/* LECTURA (autoridad): se sirve del primario, no de una réplica        */
/* ------------------------------------------------------------------ */
app.get('/lotes', async (req, res) => {
  const soloDisponibles = req.query.disponibles !== 'false';
  const { rows } = await db.consulta(
    `SELECT id, comercio, nombre, precio_centavos, stock, alergenos, conservacion,
            vence_at, estado, version
       FROM ${ESQUEMA}.lote
      WHERE ($1::boolean IS FALSE OR (stock > 0 AND estado = 'ACTIVO' AND vence_at > now()))
      ORDER BY vence_at ASC`,
    [soloDisponibles]
  );
  res.json({ origen: 'autoridad', consistencia: 'lectura-tras-escritura', lotes: rows });
});

app.get('/lotes/:id', async (req, res) => {
  const { rows } = await db.consulta(
    `SELECT * FROM ${ESQUEMA}.lote WHERE id = $1`, [req.params.id]
  );
  if (!rows[0]) return res.status(404).json({ error: 'lote no encontrado' });
  res.json(rows[0]);
});

/* ------------------------------------------------------------------ */
/* PUBLICAR UN LOTE                                                     */
/* ------------------------------------------------------------------ */
app.post('/lotes', async (req, res) => {
  const { comercio, nombre, precio_centavos, stock, alergenos, conservacion, horas_vigencia } = req.body || {};

  // Regla de inocuidad (informe, sección 9): si la información del lote
  // está incompleta o su vigencia no se puede verificar, NO se publica.
  if (!comercio || !nombre || !Number.isInteger(precio_centavos) || !Number.isInteger(stock) || stock < 1) {
    return res.status(400).json({ error: 'datos de lote incompletos o inválidos' });
  }
  if (!alergenos || !conservacion || !Number.isFinite(Number(horas_vigencia)) || Number(horas_vigencia) <= 0) {
    return res.status(422).json({
      error: 'no se publica un lote sin alérgenos declarados, condiciones de conservación y hora límite verificable',
    });
  }

  const id = crypto.randomUUID();
  await db.enTransaccion(async (cx) => {
    await cx.query(
      `INSERT INTO ${ESQUEMA}.lote
         (id, comercio, nombre, precio_centavos, stock, alergenos, conservacion, vence_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7, now() + ($8 || ' hours')::interval)`,
      [id, comercio, nombre, precio_centavos, stock, alergenos, conservacion, String(horas_vigencia)]
    );
    await encolarEvento(cx, ESQUEMA, {
      event_id: crypto.randomUUID(),
      aggregate_id: id,
      version: 1,
      tipo: 'OfertaPublicada',
      payload: { id, comercio, nombre, precio_centavos, stock, alergenos, conservacion },
      lamport: reloj.tick(),
      trace_id: req.traceId,
    });
  });

  res.status(201).json({ id, estado: 'ACTIVO' });
});

/* ------------------------------------------------------------------ */
/* RESERVA ATÓMICA  — el corazón del diseño (informe, sección 5.3)      */
/* ------------------------------------------------------------------ */
/**
 * Todos los ítems del pedido se reservan en UNA transacción: o entran
 * todos o no entra ninguno. La condición de carrera se resuelve en el
 * propio UPDATE condicional, no en la aplicación:
 *
 *   UPDATE ... SET stock = stock - :n
 *    WHERE stock >= :n AND estado='ACTIVO' AND vence_at > now()
 *
 * Si no se modifica ninguna fila, la reserva se rechaza. Esto hace que
 * 100 peticiones simultáneas por la última unidad produzcan exactamente
 * una reserva válida, sin bloqueo pesimista ni coordinación externa.
 */
app.post('/reservas', async (req, res) => {
  const { pedido_id, items } = req.body || {};
  if (!pedido_id || !Array.isArray(items) || items.length === 0) {
    return res.status(400).json({ error: 'pedido_id e items son obligatorios' });
  }

  try {
    const salida = await db.enTransaccion(async (cx) => {
      // Orden estable por lote_id: evita deadlocks entre pedidos cruzados.
      const ordenados = [...items].sort((a, b) => String(a.lote_id).localeCompare(String(b.lote_id)));
      const reservas = [];
      let total = 0;

      for (const it of ordenados) {
        const cantidad = Number(it.cantidad || 1);
        if (!Number.isInteger(cantidad) || cantidad < 1) {
          const e = new Error('cantidad inválida'); e.negocio = true; e.http = 400; throw e;
        }

        const { rows } = await cx.query(
          `UPDATE ${ESQUEMA}.lote
              SET stock = stock - $2, version = version + 1
            WHERE id = $1
              AND stock >= $2
              AND estado = 'ACTIVO'
              AND vence_at > now()
          RETURNING id, version, stock, precio_centavos, nombre`,
          [it.lote_id, cantidad]
        );

        if (rows.length === 0) {
          // Rechazo de NEGOCIO: no hay stock, el lote venció o fue retirado.
          // No se reintenta jamás (informe, sección 4).
          const e = new Error(`sin disponibilidad para el lote ${it.lote_id}`);
          e.negocio = true; e.http = 409; e.lote_id = it.lote_id;
          throw e;
        }

        const lote = rows[0];
        total += lote.precio_centavos * cantidad;

        const reservaId = crypto.randomUUID();
        await cx.query(
          `INSERT INTO ${ESQUEMA}.reserva (id, lote_id, pedido_id, cantidad, estado, expira_at)
           VALUES ($1,$2,$3,$4,'ACTIVA', now() + ($5 || ' minutes')::interval)`,
          [reservaId, lote.id, pedido_id, cantidad, String(MINUTOS_RESERVA)]
        );

        if (lote.stock === 0) {
          await cx.query(`UPDATE ${ESQUEMA}.lote SET estado='AGOTADO' WHERE id=$1 AND stock=0`, [lote.id]);
        }

        reservas.push({
          reserva_id: reservaId, lote_id: lote.id, nombre: lote.nombre,
          cantidad, precio_centavos: lote.precio_centavos,
          stock_restante: lote.stock, version: lote.version,
        });

        // El evento viaja en la MISMA transacción que el descuento de stock.
        await encolarEvento(cx, ESQUEMA, {
          event_id: crypto.randomUUID(),
          aggregate_id: lote.id,
          version: lote.version,
          tipo: 'ReservaConfirmada',
          payload: { reserva_id: reservaId, lote_id: lote.id, pedido_id, cantidad, stock_restante: lote.stock },
          lamport: reloj.tick(),
          trace_id: req.traceId,
        });
      }

      return { pedido_id, total_centavos: total, reservas };
    });

    res.status(201).json(salida);
  } catch (e) {
    if (e.negocio) return res.status(e.http || 409).json({ error: e.message, tipo: 'RECHAZO_NEGOCIO' });
    log.error('fallo reservando', { causa: e.message, trace_id: req.traceId });
    res.status(503).json({ error: 'inventario no pudo completar la reserva' });
  }
});

/* ------------------------------------------------------------------ */
/* CONFIRMAR / LIBERAR  — pasos de la saga                              */
/* ------------------------------------------------------------------ */
app.post('/reservas/:pedido_id/confirmar', async (req, res) => {
  const r = await db.consulta(
    `UPDATE ${ESQUEMA}.reserva SET estado='CONFIRMADA'
      WHERE pedido_id = $1 AND estado = 'ACTIVA'`,
    [req.params.pedido_id]
  );
  res.json({ pedido_id: req.params.pedido_id, confirmadas: r.rowCount });
});

/**
 * COMPENSACIÓN de la saga: devuelve el stock de las reservas que siguen
 * activas. La transición condicional (estado='ACTIVA') hace que liberar
 * dos veces no devuelva el stock dos veces: es idempotente.
 */
app.post('/reservas/:pedido_id/liberar', async (req, res) => {
  const pedidoId = req.params.pedido_id;
  const salida = await db.enTransaccion(async (cx) => {
    const { rows } = await cx.query(
      `UPDATE ${ESQUEMA}.reserva SET estado='LIBERADA'
        WHERE pedido_id = $1 AND estado = 'ACTIVA'
      RETURNING id, lote_id, cantidad`,
      [pedidoId]
    );
    for (const rv of rows) {
      const upd = await cx.query(
        `UPDATE ${ESQUEMA}.lote
            SET stock = stock + $2, version = version + 1,
                estado = CASE WHEN estado='AGOTADO' THEN 'ACTIVO' ELSE estado END
          WHERE id = $1
        RETURNING version, stock`,
        [rv.lote_id, rv.cantidad]
      );
      await encolarEvento(cx, ESQUEMA, {
        event_id: crypto.randomUUID(),
        aggregate_id: rv.lote_id,
        version: upd.rows[0].version,
        tipo: 'ReservaLiberada',
        payload: { reserva_id: rv.id, lote_id: rv.lote_id, pedido_id: pedidoId, cantidad: rv.cantidad, stock_restante: upd.rows[0].stock },
        lamport: reloj.tick(),
        trace_id: req.traceId,
      });
    }
    return { pedido_id: pedidoId, liberadas: rows.length };
  });
  res.json(salida);
});

/* ------------------------------------------------------------------ */
/* EXPIRADOR DE RESERVAS  — solo lo ejecuta el LÍDER electo             */
/* ------------------------------------------------------------------ */
/**
 * Si todas las réplicas de inventario barrieran las reservas vencidas a
 * la vez, el stock podría devolverse varias veces. La tarea se asigna a
 * una sola instancia mediante elección de líder sobre etcd (Raft).
 * Además la transición es condicional (estado='ACTIVA'), de modo que el
 * stock se libera UNA sola vez aunque hubiera solapamiento.
 */
async function barrerExpiradas() {
  try {
    await db.enTransaccion(async (cx) => {
      const { rows } = await cx.query(
        `UPDATE ${ESQUEMA}.reserva SET estado='EXPIRADA'
          WHERE estado='ACTIVA' AND expira_at <= now()
        RETURNING id, lote_id, pedido_id, cantidad`
      );
      for (const rv of rows) {
        const upd = await cx.query(
          `UPDATE ${ESQUEMA}.lote
              SET stock = stock + $2, version = version + 1,
                  estado = CASE WHEN estado='AGOTADO' THEN 'ACTIVO' ELSE estado END
            WHERE id = $1 RETURNING version, stock`,
          [rv.lote_id, rv.cantidad]
        );
        await encolarEvento(cx, ESQUEMA, {
          event_id: crypto.randomUUID(),
          aggregate_id: rv.lote_id,
          version: upd.rows[0].version,
          tipo: 'ReservaExpirada',
          payload: { reserva_id: rv.id, lote_id: rv.lote_id, pedido_id: rv.pedido_id, cantidad: rv.cantidad, stock_restante: upd.rows[0].stock },
          lamport: reloj.tick(),
          trace_id: 'barrido-expiracion',
        });
      }
      if (rows.length) log.info('reservas expiradas liberadas', { cantidad: rows.length });
    });
  } catch (e) {
    log.error('fallo en el barrido de expiración', { causa: e.message });
  }
}

/* ------------------------------------------------------------------ */
/* ARRANQUE                                                             */
/* ------------------------------------------------------------------ */
(async () => {
  await db.esperarBase();
  await bus.conectar();

  const detenerRelay = iniciarRelay({ esquema: ESQUEMA });

  let temporizadorBarrido = null;
  const eleccion = await etcd.elegirLider({
    recurso: 'expirador-reservas',
    instancia: log.INSTANCIA,
    ttl: 10,
    alGanar: async () => {
      temporizadorBarrido = setInterval(barrerExpiradas, 10000);
      temporizadorBarrido.unref?.();
    },
    alPerder: async () => {
      if (temporizadorBarrido) clearInterval(temporizadorBarrido);
      temporizadorBarrido = null;
    },
  });

  app.get('/coordinacion', (_req, res) =>
    res.json({ instancia: log.INSTANCIA, es_lider_expirador: eleccion.esLider() })
  );

  const detenerRegistro = await etcd.registrarServicio({
    nombre: 'inventario',
    instancia: log.INSTANCIA,
    url: `http://${process.env.HOSTNAME || 'inventario'}:${PUERTO}`,
  });

  listo = true;
  const servidor = app.listen(PUERTO, () => log.info('inventario escuchando', { puerto: PUERTO }));
  apagadoOrdenado(servidor, [
    async () => { listo = false; },
    detenerRelay, detenerRegistro, eleccion.detener, bus.cerrar,
  ]);
})().catch((e) => {
  log.error('arranque fallido', { causa: e.message });
  process.exit(1);
});
