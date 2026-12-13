'use strict';
/**
 * SERVICIO: PEDIDOS Y PAGOS
 * Clasificación CAP/PACELC: CP / PC-EC para su estado autoritativo local.
 *
 * Orquesta la SAGA del pedido agrupado (informe, sección 4.1). No existe
 * una transacción distribuida entre dominios: hay una secuencia de pasos
 * locales con COMPENSACIÓN explícita si alguno falla.
 *
 *   1. crear pedido PENDIENTE               (transacción local)
 *   2. reservar lotes en inventario         (gRPC/HTTP con deadline)
 *   3. autorizar el pago                    (clave idempotente estable)
 *   4a. todo bien  -> confirmar reservas, pedido CONFIRMADO
 *   4b. algo falla -> liberar reservas, anular pago, pedido CANCELADO
 *
 * El usuario solo ve PENDIENTE, CONFIRMADO o CANCELADO: nunca se le
 * presenta una reserva parcial como compra final.
 */
const crypto = require('crypto');
const db = require('../../lib/db');
const bus = require('../../lib/bus');
const log = require('../../lib/log');
const etcd = require('../../lib/etcd');
const { crearApp, apagadoOrdenado } = require('../../lib/http');
const { encolarEvento, iniciarRelay } = require('../../lib/outbox');
const { RelojLamport } = require('../../lib/lamport');
const idem = require('../../lib/idempotencia');
const { CircuitBreaker, llamarServicio, dormir } = require('../../lib/resiliencia');

const ESQUEMA = 'pedidos';
const PUERTO = Number(process.env.PUERTO || 3002);
const URL_INVENTARIO = process.env.URL_INVENTARIO || 'http://inventario:3001';

// Deadlines del informe (sección 4): reserva 500 ms, saga 15 s.
const TIMEOUT_RESERVA_MS = Number(process.env.TIMEOUT_RESERVA_MS || 500);
const TIMEOUT_PASO_MS    = Number(process.env.TIMEOUT_PASO_MS || 300);

const reloj = new RelojLamport(log.INSTANCIA);
const breakerInventario = new CircuitBreaker({ nombre: 'inventario', ventana: 20, umbral: 0.5, pausaMs: 30000, pruebas: 3 });
let listo = false;

const app = crearApp({ nombre: 'pedidos', estaListo: async () => listo });

/* ------------------------------------------------------------------ */
/* UTILIDADES DE SAGA                                                   */
/* ------------------------------------------------------------------ */
async function trazaPaso(cx, pedidoId, paso, estado, detalle) {
  await cx.query(
    `INSERT INTO ${ESQUEMA}.saga_paso (pedido_id, paso, estado, detalle) VALUES ($1,$2,$3,$4)`,
    [pedidoId, paso, estado, detalle || null]
  );
}

/**
 * Autorización de pago simulada con clave de idempotencia ESTABLE por
 * pedido. Si la llamada se repite (reintento, reentrega, doble clic), la
 * fila ya existe y se devuelve el MISMO resultado: no hay segundo cobro.
 *
 * `simular` permite forzar los escenarios de prueba del informe:
 *   'rechazo'   -> el proveedor rechaza
 *   'ambiguo'   -> timeout: no se sabe si cobró. Se concilia por clave.
 */
async function autorizarPago({ pedidoId, montoCentavos, simular }) {
  const clave = `pago:${pedidoId}`;

  // Conciliación previa: ante respuesta ambigua NUNCA se repite el efecto
  // externo sin consultar antes por identificador (informe, sección 4.2).
  const previo = await db.consulta(
    `SELECT estado, referencia FROM ${ESQUEMA}.pago WHERE clave_idempotencia = $1`, [clave]
  );
  if (previo.rows[0]) {
    log.info('pago ya resuelto, se concilia sin repetir cobro', { pedido_id: pedidoId, estado: previo.rows[0].estado });
    return { ...previo.rows[0], reconciliado: true };
  }

  if (simular === 'ambiguo') {
    await dormir(50);
    const e = new Error('timeout del proveedor de pagos');
    e.codigo = 'TIMEOUT'; e.indeterminado = true;
    throw e;
  }

  const estado = simular === 'rechazo' ? 'RECHAZADO' : 'AUTORIZADO';
  const referencia = `ref_${crypto.randomUUID().slice(0, 12)}`;

  await db.consulta(
    `INSERT INTO ${ESQUEMA}.pago (clave_idempotencia, pedido_id, estado, monto_centavos, referencia)
     VALUES ($1,$2,$3,$4,$5) ON CONFLICT (clave_idempotencia) DO NOTHING`,
    [clave, pedidoId, estado, montoCentavos, referencia]
  );

  const { rows } = await db.consulta(
    `SELECT estado, referencia FROM ${ESQUEMA}.pago WHERE clave_idempotencia = $1`, [clave]
  );
  return { ...rows[0], reconciliado: false };
}

/* ------------------------------------------------------------------ */
/* CREAR PEDIDO (saga completa)                                         */
/* ------------------------------------------------------------------ */
app.post('/pedidos', async (req, res) => {
  const clave = req.header('idempotency-key');
  const usuario = req.header('x-usuario') || 'anonimo';
  const { items, simular } = req.body || {};

  if (!clave) {
    return res.status(400).json({ error: 'falta la cabecera Idempotency-Key' });
  }
  if (!Array.isArray(items) || items.length === 0) {
    return res.status(400).json({ error: 'items es obligatorio' });
  }

  /* --- PASO 0: puerta de idempotencia REST ------------------------- */
  let pedidoId;
  try {
    const puerta = await db.enTransaccion(async (cx) => {
      const r = await idem.reservarClave(cx, ESQUEMA, {
        usuario, operacion: 'POST /pedidos', clave, cuerpo: { items },
      });
      if (r.estado === 'NUEVA') {
        pedidoId = crypto.randomUUID();
        await cx.query(
          `INSERT INTO ${ESQUEMA}.pedido (id, cliente, estado) VALUES ($1,$2,'PENDIENTE')`,
          [pedidoId, usuario]
        );
        await trazaPaso(cx, pedidoId, 'crear-pedido', 'OK', `clave=${clave}`);
        // La clave queda ligada al pedido para poder responder igual si se repite.
        await idem.guardarRespuesta(cx, ESQUEMA, r.k, 202, { pedido_id: pedidoId, estado: 'PENDIENTE' });
      }
      return r;
    });

    if (puerta.estado === 'CONFLICTO') {
      return res.status(409).json({
        error: 'la Idempotency-Key ya se usó con un cuerpo distinto', tipo: 'CONFLICTO_IDEMPOTENCIA',
      });
    }
    if (puerta.estado === 'REPETIDA') {
      const { rows } = await db.consulta(
        `SELECT id, estado, total_centavos, motivo FROM ${ESQUEMA}.pedido WHERE id = $1`,
        [puerta.respuesta?.pedido_id]
      );
      return res.status(200).json({
        repetida: true,
        pedido: rows[0] || puerta.respuesta,
        nota: 'misma Idempotency-Key y mismo cuerpo: no se ejecutó un segundo efecto',
      });
    }
  } catch (e) {
    log.error('fallo en la puerta de idempotencia', { causa: e.message });
    return res.status(503).json({ error: 'no disponible' });
  }

  /* --- PASO 1: reservar en inventario ------------------------------ */
  let reserva;
  try {
    reserva = await llamarServicio(`${URL_INVENTARIO}/reservas`, {
      metodo: 'POST',
      cuerpo: { pedido_id: pedidoId, items },
      cabeceras: { 'x-trace-id': req.traceId },
      timeoutMs: TIMEOUT_RESERVA_MS,
      intentos: 3,
      breaker: breakerInventario,
      etiqueta: 'inventario:/reservas',
    });
  } catch (e) {
    const motivo = e.codigo === 'NEGOCIO'
      ? (e.datos?.error || 'sin disponibilidad')
      : `inventario no disponible (${e.codigo})`;
    await cancelar(pedidoId, 'reservar-lotes', motivo, req.traceId, /*compensar*/ e.codigo !== 'NEGOCIO');
    return res.status(e.codigo === 'NEGOCIO' ? 409 : 503).json({
      pedido_id: pedidoId, estado: 'CANCELADO', motivo,
    });
  }

  await db.enTransaccion((cx) => trazaPaso(cx, pedidoId, 'reservar-lotes', 'OK', `total=${reserva.total_centavos}`));

  /* --- PASO 2: autorizar el pago ----------------------------------- */
  let pago;
  try {
    pago = await autorizarPago({ pedidoId, montoCentavos: reserva.total_centavos, simular });
    if (pago.estado !== 'AUTORIZADO') {
      await cancelar(pedidoId, 'autorizar-pago', 'pago rechazado por el proveedor', req.traceId, true);
      return res.status(402).json({ pedido_id: pedidoId, estado: 'CANCELADO', motivo: 'pago rechazado' });
    }
  } catch (e) {
    // Timeout de pago: resultado INDETERMINADO. Se compensa la reserva y
    // el pedido queda CANCELADO, pero se deja traza para conciliación.
    await cancelar(pedidoId, 'autorizar-pago', `respuesta ambigua del proveedor: ${e.message}`, req.traceId, true);
    return res.status(504).json({
      pedido_id: pedidoId, estado: 'CANCELADO',
      motivo: 'respuesta ambigua del proveedor de pagos; la operación queda conciliada por clave',
    });
  }

  /* --- PASO 3: confirmar reservas y cerrar el pedido ---------------- */
  try {
    await llamarServicio(`${URL_INVENTARIO}/reservas/${pedidoId}/confirmar`, {
      metodo: 'POST', cabeceras: { 'x-trace-id': req.traceId },
      timeoutMs: TIMEOUT_PASO_MS, intentos: 3, breaker: breakerInventario,
      etiqueta: 'inventario:/confirmar',
    });
  } catch (e) {
    log.warn('no se pudo confirmar la reserva; el barrido de expiración la resolverá', { causa: e.message });
  }

  const salida = await db.enTransaccion(async (cx) => {
    const { rows } = await cx.query(
      `UPDATE ${ESQUEMA}.pedido
          SET estado='CONFIRMADO', total_centavos=$2, version=version+1, actualizado_at=now()
        WHERE id=$1 AND estado='PENDIENTE'
      RETURNING id, estado, total_centavos, version`,
      [pedidoId, reserva.total_centavos]
    );
    if (!rows[0]) return null;                       // transición inválida: ya cerrado

    for (const it of reserva.reservas) {
      await cx.query(
        `INSERT INTO ${ESQUEMA}.pedido_item (pedido_id, lote_id, cantidad, precio_centavos)
         VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
        [pedidoId, it.lote_id, it.cantidad, it.precio_centavos]
      );
    }
    await trazaPaso(cx, pedidoId, 'confirmar-pedido', 'OK', `pago=${pago.referencia}`);
    await encolarEvento(cx, ESQUEMA, {
      event_id: crypto.randomUUID(),
      aggregate_id: pedidoId,
      version: rows[0].version,
      tipo: 'PedidoConfirmado',
      payload: {
        pedido_id: pedidoId, cliente: usuario,
        total_centavos: reserva.total_centavos, items: reserva.reservas,
        // Gancho de prueba: marca el evento para que el consumidor de
        // notificaciones falle siempre y acabe en la DLQ. Sirve para
        // demostrar que el fallo de un consumidor NO detiene la compra.
        ...(simular === 'fallo-consumidor' ? { simular } : {}),
      },
      lamport: reloj.tick(),
      trace_id: req.traceId,
    });
    return rows[0];
  });

  res.status(201).json({
    pedido_id: pedidoId,
    estado: salida?.estado || 'CONFIRMADO',
    total_centavos: reserva.total_centavos,
    pago: { estado: pago.estado, referencia: pago.referencia },
    reservas: reserva.reservas,
  });
});

/**
 * Compensación: libera lo reservado y cierra el pedido como CANCELADO.
 * Liberar es idempotente, así que repetirla no devuelve stock de más.
 */
async function cancelar(pedidoId, paso, motivo, traceId, compensar) {
  if (compensar) {
    try {
      await llamarServicio(`${URL_INVENTARIO}/reservas/${pedidoId}/liberar`, {
        metodo: 'POST', cabeceras: { 'x-trace-id': traceId },
        timeoutMs: 1000, intentos: 3, etiqueta: 'inventario:/liberar',
      });
    } catch (e) {
      // Si no se pudo compensar ahora, el barrido de expiración del líder
      // devolverá el stock al vencer la reserva. No se pierde inventario.
      log.error('compensación diferida al barrido de expiración', { pedido_id: pedidoId, causa: e.message });
    }
  }

  await db.enTransaccion(async (cx) => {
    const { rows } = await cx.query(
      `UPDATE ${ESQUEMA}.pedido SET estado='CANCELADO', motivo=$2, version=version+1, actualizado_at=now()
        WHERE id=$1 AND estado='PENDIENTE' RETURNING version`,
      [pedidoId, motivo]
    );
    await trazaPaso(cx, pedidoId, paso, compensar ? 'COMPENSADO' : 'FALLO', motivo);
    if (rows[0]) {
      await encolarEvento(cx, ESQUEMA, {
        event_id: crypto.randomUUID(),
        aggregate_id: pedidoId,
        version: rows[0].version,
        tipo: 'PedidoCancelado',
        payload: { pedido_id: pedidoId, motivo },
        lamport: reloj.tick(),
        trace_id: traceId,
      });
    }
  });
}

/* ------------------------------------------------------------------ */
/* CONSULTAS                                                            */
/* ------------------------------------------------------------------ */
app.get('/pedidos/:id', async (req, res) => {
  const { rows } = await db.consulta(`SELECT * FROM ${ESQUEMA}.pedido WHERE id=$1`, [req.params.id]);
  if (!rows[0]) return res.status(404).json({ error: 'pedido no encontrado' });
  const items = await db.consulta(`SELECT * FROM ${ESQUEMA}.pedido_item WHERE pedido_id=$1`, [req.params.id]);
  const saga = await db.consulta(
    `SELECT paso, estado, detalle, creado_at FROM ${ESQUEMA}.saga_paso WHERE pedido_id=$1 ORDER BY id`,
    [req.params.id]
  );
  res.json({ ...rows[0], items: items.rows, saga: saga.rows });
});

app.get('/pedidos', async (_req, res) => {
  const { rows } = await db.consulta(
    `SELECT id, cliente, estado, total_centavos, motivo, creado_at
       FROM ${ESQUEMA}.pedido ORDER BY creado_at DESC LIMIT 50`
  );
  res.json({ pedidos: rows });
});

app.get('/resiliencia', (_req, res) =>
  res.json({ circuit_breaker: breakerInventario.estadoActual(), lamport: reloj.marca() })
);

/* ------------------------------------------------------------------ */
(async () => {
  await db.esperarBase();
  await bus.conectar();
  const detenerRelay = iniciarRelay({ esquema: ESQUEMA });
  const detenerRegistro = await etcd.registrarServicio({
    nombre: 'pedidos', instancia: log.INSTANCIA,
    url: `http://${process.env.HOSTNAME || 'pedidos'}:${PUERTO}`,
  });

  listo = true;
  const servidor = app.listen(PUERTO, () => log.info('pedidos escuchando', { puerto: PUERTO }));
  apagadoOrdenado(servidor, [async () => { listo = false; }, detenerRelay, detenerRegistro, bus.cerrar]);
})().catch((e) => {
  log.error('arranque fallido', { causa: e.message });
  process.exit(1);
});
