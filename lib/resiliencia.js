'use strict';
/**
 * Patrones de estabilidad frente a las falacias de la computación
 * distribuida (informe, sección 4 "Falacias de la red y patrones de
 * estabilidad"). Los parámetros por defecto son los que fija el informe.
 */
const log = require('./log');

/** Espera no bloqueante. */
const dormir = (ms) => new Promise((r) => setTimeout(r, ms));

/* ------------------------------------------------------------------ */
/* TIMEOUT                                                             */
/* ------------------------------------------------------------------ */
/**
 * "La red es fiable" / "latencia cero" son falsas: toda llamada remota
 * lleva deadline y propaga la cancelación con AbortController.
 */
async function conTimeout(ms, fn, etiqueta = 'operacion') {
  const ac = new AbortController();
  const reloj = setTimeout(() => ac.abort(), ms);
  try {
    return await fn(ac.signal);
  } catch (e) {
    if (ac.signal.aborted) {
      const err = new Error(`TIMEOUT tras ${ms} ms en ${etiqueta}`);
      err.codigo = 'TIMEOUT';
      err.indeterminado = true; // el timeout NO prueba que no se ejecutó
      throw err;
    }
    throw e;
  } finally {
    clearTimeout(reloj);
  }
}

/* ------------------------------------------------------------------ */
/* REINTENTOS CON RETROCESO EXPONENCIAL Y JITTER                       */
/* ------------------------------------------------------------------ */
/**
 * Espera aleatoria entre 0 y min(techoMs, baseMs * 2^n)  ("full jitter").
 * El jitter evita que todos los clientes reintenten en el mismo instante
 * y conviertan una caída breve en una tormenta de reintentos.
 *
 * Solo se reintenta lo idempotente y lo retriable: un rechazo de negocio
 * (sin stock, lote vencido) NO se reintenta nunca.
 */
function esperaConJitter(intento, baseMs = 1000, techoMs = 30000) {
  const tope = Math.min(techoMs, baseMs * Math.pow(2, intento));
  return Math.floor(Math.random() * tope);
}

async function conReintentos(fn, opciones = {}) {
  const {
    intentos = 3,
    baseMs = 200,
    techoMs = 5000,
    etiqueta = 'operacion',
    esRetriable = (e) => e.codigo === 'TIMEOUT' || e.codigo === 'RED' || e.codigo === 'INDISPONIBLE',
  } = opciones;

  let ultimo;
  for (let n = 0; n < intentos; n++) {
    try {
      return await fn(n);
    } catch (e) {
      ultimo = e;
      if (!esRetriable(e) || n === intentos - 1) throw e;
      const espera = esperaConJitter(n, baseMs, techoMs);
      log.warn('reintento', { etiqueta, intento: n + 1, espera_ms: espera, causa: e.message });
      await dormir(espera);
    }
  }
  throw ultimo;
}

/* ------------------------------------------------------------------ */
/* CIRCUIT BREAKER                                                     */
/* ------------------------------------------------------------------ */
/**
 * Parámetros del informe: abre tras >= 50 % de fallos en una ventana de
 * 20 llamadas, espera 30 s y prueba 3 llamadas en estado semiabierto.
 *
 * Estados:  CERRADO -> (umbral de fallos) -> ABIERTO
 *           ABIERTO -> (tras pausaMs)     -> SEMIABIERTO
 *           SEMIABIERTO -> (pruebas OK)   -> CERRADO
 *           SEMIABIERTO -> (un fallo)     -> ABIERTO
 */
class CircuitBreaker {
  constructor({ nombre, ventana = 20, umbral = 0.5, pausaMs = 30000, pruebas = 3 } = {}) {
    this.nombre = nombre || 'cb';
    this.ventana = ventana;
    this.umbral = umbral;
    this.pausaMs = pausaMs;
    this.pruebas = pruebas;
    this.estado = 'CERRADO';
    this.historial = [];          // true = fallo
    this.abiertoHasta = 0;
    this.pruebasOk = 0;
  }

  _registrar(fallo) {
    this.historial.push(fallo);
    if (this.historial.length > this.ventana) this.historial.shift();
  }

  _tasaFallos() {
    if (this.historial.length < this.ventana) return 0; // sin muestra suficiente
    return this.historial.filter(Boolean).length / this.historial.length;
  }

  _abrir() {
    this.estado = 'ABIERTO';
    this.abiertoHasta = Date.now() + this.pausaMs;
    this.pruebasOk = 0;
    log.warn('circuit-breaker abierto', { nombre: this.nombre, pausa_ms: this.pausaMs });
  }

  async ejecutar(fn) {
    if (this.estado === 'ABIERTO') {
      if (Date.now() < this.abiertoHasta) {
        const err = new Error(`circuito ABIERTO para ${this.nombre}`);
        err.codigo = 'CIRCUITO_ABIERTO';
        throw err;                      // falla rápido, no satura al dependiente
      }
      this.estado = 'SEMIABIERTO';
      this.pruebasOk = 0;
      log.info('circuit-breaker semiabierto', { nombre: this.nombre });
    }

    try {
      const r = await fn();
      this._registrar(false);
      if (this.estado === 'SEMIABIERTO') {
        this.pruebasOk += 1;
        if (this.pruebasOk >= this.pruebas) {
          this.estado = 'CERRADO';
          this.historial = [];
          log.info('circuit-breaker cerrado', { nombre: this.nombre });
        }
      }
      return r;
    } catch (e) {
      // Un rechazo de negocio no es un fallo del dependiente: no cuenta.
      if (e.codigo === 'NEGOCIO') throw e;
      this._registrar(true);
      if (this.estado === 'SEMIABIERTO') this._abrir();
      else if (this._tasaFallos() >= this.umbral) this._abrir();
      throw e;
    }
  }

  estadoActual() {
    return {
      nombre: this.nombre,
      estado: this.estado,
      tasa_fallos: Number(this._tasaFallos().toFixed(2)),
      muestras: this.historial.length,
    };
  }
}

/* ------------------------------------------------------------------ */
/* CLIENTE HTTP CON TIMEOUT + REINTENTOS + BREAKER                     */
/* ------------------------------------------------------------------ */
async function llamarServicio(url, opciones = {}) {
  const {
    metodo = 'GET',
    cuerpo,
    cabeceras = {},
    timeoutMs = 300,
    intentos = 3,
    breaker,
    etiqueta = url,
  } = opciones;

  const invocar = () =>
    conTimeout(
      timeoutMs,
      async (signal) => {
        let res;
        try {
          res = await fetch(url, {
            method: metodo,
            headers: { 'content-type': 'application/json', ...cabeceras },
            body: cuerpo ? JSON.stringify(cuerpo) : undefined,
            signal,
          });
        } catch (e) {
          if (signal.aborted) throw e;
          const err = new Error(`fallo de red hacia ${url}: ${e.message}`);
          err.codigo = 'RED';
          throw err;
        }
        const texto = await res.text();
        const datos = texto ? JSON.parse(texto) : null;

        if (res.status >= 500 || res.status === 429) {
          const err = new Error(`respuesta ${res.status} de ${url}`);
          err.codigo = 'INDISPONIBLE';
          err.estado = res.status;
          err.datos = datos;
          throw err;                    // retriable
        }
        if (res.status >= 400) {
          const err = new Error(datos?.error || `respuesta ${res.status} de ${url}`);
          err.codigo = 'NEGOCIO';       // NO retriable
          err.estado = res.status;
          err.datos = datos;
          throw err;
        }
        return datos;
      },
      etiqueta
    );

  const conBreaker = breaker ? () => breaker.ejecutar(invocar) : invocar;
  return conReintentos(() => conBreaker(), { intentos, etiqueta });
}

module.exports = {
  dormir,
  conTimeout,
  conReintentos,
  esperaConJitter,
  CircuitBreaker,
  llamarServicio,
};
