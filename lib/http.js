'use strict';
/**
 * Andamiaje HTTP común a todos los servicios: correlación de trazas,
 * sondas de salud/readiness y limitación de solicitudes.
 */
const express = require('express');
const crypto = require('crypto');
const log = require('./log');

/**
 * Crea la app con:
 *  - trace_id propagado (cabecera X-Trace-Id) para correlacionar la
 *    operación completa entre servicios y eventos.
 *  - /salud   (liveness)  : ¿el proceso responde?
 *  - /listo   (readiness) : ¿puede atender tráfico? Kubernetes lo usa para
 *    sacar el pod del balanceador durante un rolling update sin cortar
 *    el servicio (transparencia de migración, informe sección 3).
 */
function crearApp({ nombre, estaListo = async () => true } = {}) {
  const app = express();
  app.use(express.json({ limit: '256kb' }));   // límite de payload

  app.use((req, res, next) => {
    req.traceId = req.header('x-trace-id') || crypto.randomUUID();
    res.setHeader('x-trace-id', req.traceId);
    res.setHeader('x-servicio', log.INSTANCIA);
    const t0 = Date.now();
    res.on('finish', () => {
      log.info('peticion', {
        metodo: req.method, ruta: req.path, estado: res.statusCode,
        ms: Date.now() - t0, trace_id: req.traceId,
      });
    });
    next();
  });

  app.get('/salud', (_req, res) => res.json({ servicio: nombre, instancia: log.INSTANCIA, estado: 'vivo' }));

  app.get('/listo', async (_req, res) => {
    try {
      const ok = await estaListo();
      res.status(ok ? 200 : 503).json({ servicio: nombre, listo: ok });
    } catch (e) {
      res.status(503).json({ servicio: nombre, listo: false, causa: e.message });
    }
  });

  return app;
}

/**
 * Backpressure en el borde: cubeta de tokens por identidad.
 * Al saturarse devuelve 429 con Retry-After en lugar de aceptar trabajo
 * que no puede sostener (informe, sección 4 y 8: DDoS / agotamiento).
 */
function limitador({ capacidad = 100, recargaPorSegundo = 50 } = {}) {
  const cubetas = new Map();

  return (req, res, next) => {
    const id = req.header('x-usuario') || req.ip || 'anonimo';
    const ahora = Date.now();
    let c = cubetas.get(id);
    if (!c) { c = { tokens: capacidad, ts: ahora }; cubetas.set(id, c); }

    c.tokens = Math.min(capacidad, c.tokens + ((ahora - c.ts) / 1000) * recargaPorSegundo);
    c.ts = ahora;

    if (c.tokens < 1) {
      const esperaS = Math.ceil((1 - c.tokens) / recargaPorSegundo);
      res.setHeader('Retry-After', String(Math.max(1, esperaS)));
      return res.status(429).json({ error: 'demasiadas solicitudes', reintentar_en_s: esperaS });
    }
    c.tokens -= 1;
    next();
  };
}

/** Apagado ordenado: deja de aceptar conexiones antes de morir. */
function apagadoOrdenado(servidor, limpiezas = []) {
  let cerrando = false;
  const cerrar = async (senal) => {
    if (cerrando) return;
    cerrando = true;
    log.info('apagado ordenado', { senal });
    servidor.close(() => log.info('servidor HTTP cerrado'));
    for (const fn of limpiezas) { try { await fn(); } catch { /* ignorar */ } }
    setTimeout(() => process.exit(0), 3000).unref();
  };
  process.on('SIGTERM', () => cerrar('SIGTERM'));
  process.on('SIGINT', () => cerrar('SIGINT'));
}

module.exports = { crearApp, limitador, apagadoOrdenado };
