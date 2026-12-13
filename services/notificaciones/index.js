'use strict';
/**
 * SERVICIO: NOTIFICACIONES
 * Consistencia: eventual; prioriza disponibilidad de la vista.
 *
 * Demuestra dos cosas del informe:
 *
 *  1) AISLAMIENTO DE FALLOS (sección 3, transparencia de fallo): si este
 *     servicio se detiene, la compra NO se detiene. Los eventos quedan en
 *     la cola durable y se procesan al volver. Pruébelo con:
 *        docker compose stop notificaciones   (siga comprando)
 *        docker compose start notificaciones  (procesa lo pendiente)
 *
 *  2) DLQ (sección 4): un evento que falla de forma persistente se
 *     reintenta hasta el límite de entregas y después se desvía a una
 *     cola de revisión durable en lugar de bloquear la cola o perderse.
 */
const db = require('../../lib/db');
const bus = require('../../lib/bus');
const log = require('../../lib/log');
const etcd = require('../../lib/etcd');
const { crearApp, apagadoOrdenado } = require('../../lib/http');
const { RelojLamport } = require('../../lib/lamport');
const idem = require('../../lib/idempotencia');

const ESQUEMA = 'notificaciones';
const PUERTO = Number(process.env.PUERTO || 3003);
const CONSUMIDOR = 'notificaciones';

const reloj = new RelojLamport(log.INSTANCIA);
let listo = false;
let duplicadosDescartados = 0;
let enviadosADlq = 0;

const app = crearApp({ nombre: 'notificaciones', estaListo: async () => listo });

app.get('/avisos', async (_req, res) => {
  const { rows } = await db.consulta(
    `SELECT id, pedido_id, tipo, mensaje, creado_at
       FROM ${ESQUEMA}.aviso ORDER BY id DESC LIMIT 50`
  );
  res.json({ consistencia: 'eventual', avisos: rows });
});

app.get('/metricas', (_req, res) =>
  res.json({
    consumidor: CONSUMIDOR,
    duplicados_descartados: duplicadosDescartados,
    enviados_a_dlq: enviadosADlq,
    lamport: reloj.marca(),
  })
);

const TEXTOS = {
  PedidoConfirmado: (p) =>
    `Pedido confirmado por $${(p.total_centavos / 100).toFixed(2)}. Retire dentro del horario del lote.`,
  PedidoCancelado: (p) => `Pedido cancelado: ${p.motivo}. No se realizó ningún cobro.`,
  ReservaExpirada: (p) => `Su reserva del lote ${p.lote_id} expiró y el producto volvió a estar disponible.`,
};

async function notificar(evento, meta) {
  reloj.recibir(evento.lamport);

  // Escenario de prueba de DLQ: el evento marcado falla siempre.
  if (evento.payload?.simular === 'fallo-consumidor') {
    enviadosADlq += 1;
    throw new Error('fallo simulado del consumidor (ruta a DLQ)');
  }

  await db.enTransaccion(async (cx) => {
    // El ACK se emite tras persistir: inbox + efecto, en la MISMA
    // transacción. Entrega al menos una vez + esta clave = un solo aviso.
    const nuevo = await idem.marcarProcesado(cx, ESQUEMA, CONSUMIDOR, evento);
    if (!nuevo) {
      duplicadosDescartados += 1;
      log.info('evento duplicado descartado', { event_id: evento.event_id, reentrega: meta.reentrega });
      return;
    }

    const texto = TEXTOS[evento.tipo];
    if (!texto) return;

    await cx.query(
      `INSERT INTO ${ESQUEMA}.aviso (pedido_id, tipo, mensaje) VALUES ($1,$2,$3)`,
      [evento.payload?.pedido_id || null, evento.tipo, texto(evento.payload || {})]
    );
  });
}

/* ------------------------------------------------------------------ */
(async () => {
  await db.esperarBase();
  await bus.conectar();

  await bus.suscribir({
    cola: 'notificaciones.avisos',
    patrones: ['Pedido*', 'ReservaExpirada'],
    manejador: notificar,
  });

  const detenerRegistro = await etcd.registrarServicio({
    nombre: 'notificaciones', instancia: log.INSTANCIA,
    url: `http://${process.env.HOSTNAME || 'notificaciones'}:${PUERTO}`,
  });

  listo = true;
  const servidor = app.listen(PUERTO, () => log.info('notificaciones escuchando', { puerto: PUERTO }));
  apagadoOrdenado(servidor, [async () => { listo = false; }, detenerRegistro, bus.cerrar]);
})().catch((e) => {
  log.error('arranque fallido', { causa: e.message });
  process.exit(1);
});
