'use strict';
/**
 * SERVICIO: GATEWAY / PUNTO DE ENTRADA
 *
 * Implementa las transparencias de distribución del informe (sección 3):
 *
 *  - ACCESO:      una sola API HTTP/JSON para web y móvil. El cliente no
 *                 conoce el lenguaje, el SO ni el protocolo interno.
 *  - UBICACIÓN:   el destino se resuelve por NOMBRE contra el registro
 *                 etcd (y, si no hay registro, por DNS del orquestador).
 *                 Nunca hay una IP:puerto codificada en el cliente.
 *  - REPLICACIÓN: si hay varias instancias registradas, el gateway elige
 *                 una por turno rotatorio. El cliente no sabe cuántas
 *                 réplicas existen ni selecciona ninguna.
 *  - FALLO:       timeout, reintentos acotados y circuit breaker por
 *                 dependencia; la caída de notificaciones no impide comprar.
 *
 * La transparencia es PARCIAL Y DELIBERADA: el gateway no oculta un
 * rechazo que pueda provocar una venta indebida; devuelve el error.
 */
const path = require('path');
const express = require('express');
const log = require('../../lib/log');
const etcd = require('../../lib/etcd');
const { crearApp, limitador, apagadoOrdenado } = require('../../lib/http');
const { CircuitBreaker, conTimeout, conReintentos } = require('../../lib/resiliencia');

const PUERTO = Number(process.env.PUERTO || 8080);

// Destinos por DNS del orquestador: respaldo si etcd no responde.
const RESPALDO_DNS = {
  inventario:     process.env.URL_INVENTARIO     || 'http://inventario:3001',
  pedidos:        process.env.URL_PEDIDOS        || 'http://pedidos:3002',
  notificaciones: process.env.URL_NOTIFICACIONES || 'http://notificaciones:3003',
  catalogo:       process.env.URL_CATALOGO       || 'http://catalogo:3004',
};

const breakers = Object.fromEntries(
  Object.keys(RESPALDO_DNS).map((n) => [n, new CircuitBreaker({ nombre: n })])
);

const turnos = {};        // round-robin por servicio
const cacheRegistro = {}; // { servicio: {urls, ts} }

/** Resolución por nombre: etcd primero, DNS del orquestador como respaldo. */
async function resolver(servicio) {
  const cache = cacheRegistro[servicio];
  if (cache && Date.now() - cache.ts < 3000) return cache.urls;

  let urls;
  try {
    const instancias = await etcd.resolverServicio(servicio);
    urls = instancias.map((i) => i.url).filter(Boolean);
  } catch {
    urls = [];
  }
  if (urls.length === 0) urls = [RESPALDO_DNS[servicio]];   // nunca una IP fija

  cacheRegistro[servicio] = { urls, ts: Date.now() };
  return urls;
}

function siguiente(servicio, urls) {
  turnos[servicio] = ((turnos[servicio] ?? -1) + 1) % urls.length;
  return urls[turnos[servicio]];
}

const app = crearApp({ nombre: 'gateway' });

// Límite de solicitudes por identidad: backpressure en el borde.
app.use('/api', limitador({ capacidad: 200, recargaPorSegundo: 100 }));

/* ------------------------------------------------------------------ */
/* TOPOLOGÍA: qué hay vivo y quién manda                                */
/* ------------------------------------------------------------------ */
app.get('/api/topologia', async (_req, res) => {
  const servicios = {};
  for (const nombre of Object.keys(RESPALDO_DNS)) {
    let instancias = [];
    try { instancias = await etcd.resolverServicio(nombre); } catch { /* etcd caído */ }
    servicios[nombre] = {
      instancias_registradas: instancias.length,
      endpoints: instancias.map((i) => i.url),
      resuelto_por: instancias.length ? 'registro etcd' : 'DNS del orquestador (respaldo)',
      circuito: breakers[nombre].estadoActual(),
    };
  }

  let coordinacion = [];
  try { coordinacion = await etcd.estadoClúster(); } catch { /* sin quorum */ }

  const vivos = coordinacion.filter((m) => m.vivo).length;
  res.json({
    servicios,
    coordinacion: {
      miembros: coordinacion,
      miembros_vivos: vivos,
      quorum: `${vivos} de ${coordinacion.length || etcd.ENDPOINTS.length} (se requieren 2 de 3)`,
      hay_quorum: vivos >= 2,
      nota: 'el consenso lo resuelve Raft dentro de etcd; la aplicación no implementa otro protocolo',
    },
  });
});

/* ------------------------------------------------------------------ */
/* REENVÍO                                                              */
/* ------------------------------------------------------------------ */
function montarProxy(prefijo, servicio, { timeoutMs = 2000, intentos = 2 } = {}) {
  app.use(prefijo, async (req, res) => {
    const urls = await resolver(servicio);
    const base = siguiente(servicio, urls);
    const destino = base + req.originalUrl.replace(prefijo, '') || '/';

    const cabeceras = {
      'content-type': 'application/json',
      'x-trace-id': req.traceId,
      'x-usuario': req.header('x-usuario') || 'anonimo',
    };
    if (req.header('idempotency-key')) cabeceras['idempotency-key'] = req.header('idempotency-key');

    // Solo se reintenta lo idempotente (GET) o lo que trae clave de
    // idempotencia: repetir un POST sin clave podría duplicar un efecto.
    const puedeReintentar = req.method === 'GET' || Boolean(req.header('idempotency-key'));

    try {
      const respuesta = await conReintentos(
        () =>
          breakers[servicio].ejecutar(() =>
            conTimeout(timeoutMs, async (signal) => {
              const r = await fetch(destino, {
                method: req.method,
                headers: cabeceras,
                body: ['GET', 'HEAD'].includes(req.method) ? undefined : JSON.stringify(req.body ?? {}),
                signal,
              });
              const texto = await r.text();
              if (r.status >= 500) {
                const e = new Error(`upstream ${r.status}`);
                e.codigo = 'INDISPONIBLE'; e.cuerpo = texto; e.estado = r.status;
                throw e;
              }
              return { estado: r.status, texto, servidoPor: r.headers.get('x-servicio') };
            }, `${servicio}${req.path}`)
          ),
        { intentos: puedeReintentar ? intentos : 1, etiqueta: `${servicio}${req.path}` }
      );

      // Cabecera informativa: permite demostrar en la demo que el cliente
      // no eligió la réplica que lo atendió.
      if (respuesta.servidoPor) res.setHeader('x-servido-por', respuesta.servidoPor);
      res.status(respuesta.estado).type('application/json').send(respuesta.texto || '{}');
    } catch (e) {
      if (e.codigo === 'CIRCUITO_ABIERTO') {
        res.setHeader('Retry-After', '30');
        return res.status(503).json({
          error: `${servicio} está degradado; el circuito se abrió para no saturarlo`,
          tipo: 'CIRCUITO_ABIERTO',
        });
      }
      log.warn('fallo reenviando', { servicio, destino, causa: e.message, trace_id: req.traceId });
      res.status(504).json({ error: `${servicio} no respondió a tiempo`, tipo: e.codigo || 'FALLO' });
    }
  });
}

montarProxy('/api/inventario',     'inventario',     { timeoutMs: 2000, intentos: 2 });
montarProxy('/api/pedidos',        'pedidos',        { timeoutMs: 20000, intentos: 1 }); // saga: 15 s + margen
montarProxy('/api/catalogo',       'catalogo',       { timeoutMs: 2000, intentos: 2 });
montarProxy('/api/notificaciones', 'notificaciones', { timeoutMs: 2000, intentos: 2 });

// Interfaz de demostración.
app.use('/', express.static(path.join(__dirname, '../../web')));

const servidor = app.listen(PUERTO, () =>
  log.info('gateway escuchando', { puerto: PUERTO, servicios: Object.keys(RESPALDO_DNS) })
);
apagadoOrdenado(servidor);
