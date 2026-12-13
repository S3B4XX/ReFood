'use strict';
/**
 * Bus de eventos sobre RabbitMQ (informe, sección 4).
 *
 * Decisiones implementadas aquí:
 *  - Exchange `topic` durable: propagación desacoplada por tipo de evento.
 *  - Colas QUORUM (replicadas por Raft) y durables, una por consumidor.
 *  - Publisher confirms: el publicador no marca el evento como enviado
 *    hasta que el broker confirma haberlo persistido.
 *  - Acknowledgements manuales: el consumidor confirma DESPUÉS de haber
 *    persistido el efecto, nunca antes.
 *  - Semántica AL MENOS UNA VEZ. No se promete "exactamente una vez" en la
 *    red: la unicidad del efecto la da la tabla inbox del consumidor.
 *  - DLQ: tras agotar reintentos el mensaje va a una cola de revisión
 *    durable en lugar de perderse o reencolarse infinitamente.
 *  - Prefetch (backpressure): limita cuántos mensajes sin confirmar puede
 *    tener un consumidor en vuelo.
 */
const amqp = require('amqplib');
const crypto = require('crypto');
const log = require('./log');

const URL_BROKER   = process.env.AMQP_URL || 'amqp://refood:refood@rabbitmq:5672';
const EXCHANGE     = 'refood.eventos';
const EXCHANGE_DLX = 'refood.dlx';
const COLA_DLQ     = 'refood.dlq';
const PREFETCH     = Number(process.env.PREFETCH || 32);
const MAX_ENTREGAS = Number(process.env.MAX_ENTREGAS || 3);

let conexion = null;
let canalPub = null;

async function conectar(intentos = 30, esperaMs = 2000) {
  for (let n = 1; n <= intentos; n++) {
    try {
      conexion = await amqp.connect(URL_BROKER);
      conexion.on('error', (e) => log.error('error de conexión AMQP', { causa: e.message }));
      conexion.on('close', () => log.warn('conexión AMQP cerrada'));

      // Canal confirmador: publish() no se da por bueno sin ACK del broker.
      canalPub = await conexion.createConfirmChannel();
      await canalPub.assertExchange(EXCHANGE, 'topic', { durable: true });
      await canalPub.assertExchange(EXCHANGE_DLX, 'topic', { durable: true });
      await canalPub.assertQueue(COLA_DLQ, {
        durable: true,
        arguments: { 'x-queue-type': 'quorum' },
      });
      await canalPub.bindQueue(COLA_DLQ, EXCHANGE_DLX, '#');

      log.info('conectado a RabbitMQ', { exchange: EXCHANGE });
      return conexion;
    } catch (e) {
      log.warn('RabbitMQ no disponible aún', { intento: n, causa: e.message });
      await new Promise((r) => setTimeout(r, esperaMs));
    }
  }
  throw new Error('RabbitMQ no respondió tras los reintentos de arranque');
}

/**
 * Sobre de evento según la sección 4.2 del informe:
 * event_id, aggregate_id, version, tipo, fecha UTC, reloj lógico, trace_id.
 */
function sobre({ tipo, aggregate_id, version, payload, lamport, trace_id, origen }) {
  return {
    event_id: crypto.randomUUID(),
    aggregate_id,
    version,
    tipo,
    fecha_utc: new Date().toISOString(),
    lamport,
    nodo: origen,
    trace_id,
    payload,
  };
}

/** Publica esperando confirmación del broker. Lanza si el broker no confirma. */
async function publicar(evento) {
  if (!canalPub) throw new Error('bus no inicializado');
  const cuerpo = Buffer.from(JSON.stringify(evento));
  await new Promise((resolver, rechazar) => {
    canalPub.publish(
      EXCHANGE,
      evento.tipo,
      cuerpo,
      {
        persistent: true,                 // sobrevive al reinicio del broker
        messageId: evento.event_id,
        timestamp: Date.now(),
        contentType: 'application/json',
        headers: { trace_id: evento.trace_id, lamport: evento.lamport },
      },
      (err) => (err ? rechazar(err) : resolver())
    );
  });
}

/**
 * Suscribe un consumidor a uno o varios patrones de routing key.
 *
 * `manejador(evento, meta)` debe persistir su efecto ANTES de retornar.
 * Si lanza, el mensaje se reintenta hasta MAX_ENTREGAS y después va a la DLQ.
 */
async function suscribir({ cola, patrones, manejador, prefetch = PREFETCH }) {
  if (!conexion) throw new Error('bus no inicializado');
  const canal = await conexion.createChannel();

  await canal.assertQueue(cola, {
    durable: true,
    arguments: {
      'x-queue-type': 'quorum',           // replicada por Raft
      'x-dead-letter-exchange': EXCHANGE_DLX,
      'x-delivery-limit': MAX_ENTREGAS,   // tras N entregas -> DLQ
    },
  });
  for (const p of patrones) await canal.bindQueue(cola, EXCHANGE, p);

  // Backpressure: como máximo `prefetch` mensajes sin confirmar en vuelo.
  await canal.prefetch(prefetch);

  await canal.consume(
    cola,
    async (msg) => {
      if (!msg) return;
      let evento;
      try {
        evento = JSON.parse(msg.content.toString());
      } catch (e) {
        log.error('mensaje ilegible, va a DLQ', { causa: e.message });
        return canal.nack(msg, false, false);
      }

      const reentrega = msg.fields.redelivered;
      try {
        await manejador(evento, { reentrega, cola });
        canal.ack(msg);                   // ACK DESPUÉS de persistir el efecto
      } catch (e) {
        log.error('fallo procesando evento', {
          tipo: evento.tipo,
          event_id: evento.event_id,
          trace_id: evento.trace_id,
          causa: e.message,
        });
        // requeue=false: la política x-delivery-limit decide reintento o DLQ.
        canal.nack(msg, false, false);
      }
    },
    { noAck: false }                      // acknowledgements manuales
  );

  log.info('consumidor suscrito', { cola, patrones, prefetch });
  return canal;
}

async function cerrar() {
  try { await canalPub?.close(); } catch { /* ya cerrado */ }
  try { await conexion?.close(); } catch { /* ya cerrado */ }
}

module.exports = { conectar, publicar, suscribir, sobre, cerrar, EXCHANGE, COLA_DLQ };
