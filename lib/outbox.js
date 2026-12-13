'use strict';
/**
 * Relay del patrón OUTBOX (informe, sección 4.1, paso 4-5).
 *
 * Problema que resuelve: si un servicio escribiera en su base y luego
 * publicara en el broker como dos operaciones separadas ("dual write"),
 * una caída entre ambas dejaría el estado y los eventos divergentes.
 *
 * Solución: el evento se inserta en la tabla `outbox` DENTRO de la misma
 * transacción que el cambio de negocio. Este relay lee después las filas
 * no publicadas, las envía con publisher confirms y recién entonces marca
 * `publicado_at`. Si el proceso muere entre publicar y marcar, el evento
 * se reenvía: de ahí la semántica AL MENOS UNA VEZ y la necesidad de la
 * tabla inbox en el consumidor.
 *
 * FOR UPDATE SKIP LOCKED permite correr varias réplicas del mismo
 * servicio sin que publiquen la misma fila dos veces.
 */
const db = require('./db');
const bus = require('./bus');
const log = require('./log');

function iniciarRelay({ esquema, intervaloMs = 500, lote = 50 }) {
  let corriendo = false;
  let vivo = true;

  async function tanda() {
    if (corriendo || !vivo) return;
    corriendo = true;
    try {
      await db.enTransaccion(async (cx) => {
        const { rows } = await cx.query(
          `SELECT id, event_id, aggregate_id, version, tipo, payload, lamport, trace_id, creado_at
             FROM ${esquema}.outbox
            WHERE publicado_at IS NULL
            ORDER BY id
            LIMIT $1
              FOR UPDATE SKIP LOCKED`,
          [lote]
        );
        if (rows.length === 0) return;

        const publicados = [];
        for (const f of rows) {
          try {
            await bus.publicar({
              event_id: f.event_id,
              aggregate_id: f.aggregate_id,
              version: f.version,
              tipo: f.tipo,
              fecha_utc: new Date(f.creado_at).toISOString(),
              lamport: Number(f.lamport),
              nodo: log.INSTANCIA,
              trace_id: f.trace_id,
              payload: f.payload,
            });
            publicados.push(f.id);
          } catch (e) {
            // El broker no confirmó: se deja sin marcar y se reintenta en
            // la siguiente tanda. No se pierde el evento.
            log.warn('el broker no confirmó la publicación', {
              event_id: f.event_id, tipo: f.tipo, causa: e.message,
            });
            break;
          }
        }

        if (publicados.length) {
          await cx.query(
            `UPDATE ${esquema}.outbox SET publicado_at = now() WHERE id = ANY($1::bigint[])`,
            [publicados]
          );
          log.info('eventos publicados desde outbox', { cantidad: publicados.length });
        }
      });
    } catch (e) {
      log.error('fallo en el relay de outbox', { causa: e.message });
    } finally {
      corriendo = false;
    }
  }

  const temporizador = setInterval(tanda, intervaloMs);
  temporizador.unref?.();
  return () => { vivo = false; clearInterval(temporizador); };
}

/**
 * Inserta un evento en la outbox usando la conexión de la transacción en
 * curso. Debe llamarse SIEMPRE con el mismo `cx` del cambio de negocio.
 */
async function encolarEvento(cx, esquema, { event_id, aggregate_id, version, tipo, payload, lamport, trace_id }) {
  await cx.query(
    `INSERT INTO ${esquema}.outbox (event_id, aggregate_id, version, tipo, payload, lamport, trace_id)
     VALUES ($1,$2,$3,$4,$5,$6,$7)
     ON CONFLICT (event_id) DO NOTHING`,
    [event_id, aggregate_id, version, tipo, JSON.stringify(payload), lamport, trace_id]
  );
}

module.exports = { iniciarRelay, encolarEvento };
