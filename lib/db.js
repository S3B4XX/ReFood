'use strict';
/**
 * Acceso a PostgreSQL. Cada servicio abre el pool con SU usuario y SU
 * esquema: no hay credenciales compartidas ni acceso cruzado entre
 * dominios (mínimo privilegio, informe sección 8).
 */
const { Pool } = require('pg');
const log = require('./log');

const esquema = process.env.DB_ESQUEMA || 'public';

const pool = new Pool({
  host: process.env.DB_HOST || 'postgres',
  port: Number(process.env.DB_PORT || 5432),
  user: process.env.DB_USER || `svc_${esquema}`,
  password: process.env.DB_PASSWORD || `refood_${esquema}`,
  database: process.env.DB_NAME || 'refood',
  max: Number(process.env.DB_POOL_MAX || 10),
  connectionTimeoutMillis: 5000,
  idleTimeoutMillis: 30000,
});

pool.on('error', (e) => log.error('error en pool de PostgreSQL', { causa: e.message }));

async function consulta(texto, parametros = []) {
  return pool.query(texto, parametros);
}

/**
 * Ejecuta `fn` dentro de una transacción. Es la pieza que hace posible el
 * patrón outbox: el cambio de negocio y la escritura del evento se
 * confirman juntos o no se confirma ninguno.
 */
async function enTransaccion(fn) {
  const cx = await pool.connect();
  try {
    await cx.query('BEGIN');
    const r = await fn(cx);
    await cx.query('COMMIT');
    return r;
  } catch (e) {
    try { await cx.query('ROLLBACK'); } catch { /* conexión ya rota */ }
    throw e;
  } finally {
    cx.release();
  }
}

/** Espera a que la base esté disponible (arranque de contenedores). */
async function esperarBase(intentos = 30, esperaMs = 2000) {
  for (let n = 1; n <= intentos; n++) {
    try {
      await pool.query('SELECT 1');
      log.info('PostgreSQL disponible', { esquema });
      return;
    } catch (e) {
      log.warn('PostgreSQL no disponible aún', { intento: n, causa: e.message });
      await new Promise((r) => setTimeout(r, esperaMs));
    }
  }
  throw new Error('PostgreSQL no respondió tras los reintentos de arranque');
}

module.exports = { pool, consulta, enTransaccion, esperarBase, esquema };
