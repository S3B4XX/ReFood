'use strict';
/**
 * Idempotencia (informe, sección 4.2).
 *
 * Dos mecanismos distintos para dos problemas distintos:
 *
 *  A) REST — cabecera `Idempotency-Key`. La clave se guarda por
 *     usuario + operación + huella del cuerpo durante una ventana de
 *     retención (24 h). Repetir la misma clave con el MISMO cuerpo
 *     devuelve la respuesta original sin volver a ejecutar el efecto;
 *     repetirla con OTRO cuerpo devuelve 409 Conflict.
 *
 *  B) EVENTOS — tabla `inbox` con clave única (consumer_id, event_id).
 *     El broker puede reentregar; insertar la marca y aplicar el cambio
 *     de negocio en la MISMA transacción garantiza un solo efecto.
 */
const crypto = require('crypto');

const huellaDe = (obj) =>
  crypto.createHash('sha256').update(JSON.stringify(obj ?? null)).digest('hex');

/* --------------------------- A) REST -------------------------------- */

function claveCompuesta(usuario, operacion, clave) {
  return `${usuario}|${operacion}|${clave}`;
}

/**
 * Devuelve:
 *   {estado:'NUEVA'}                      -> seguir y ejecutar el efecto
 *   {estado:'REPETIDA', respuesta, http}  -> devolver la respuesta guardada
 *   {estado:'CONFLICTO'}                  -> misma clave, cuerpo distinto
 */
async function reservarClave(cx, esquema, { usuario, operacion, clave, cuerpo }) {
  const k = claveCompuesta(usuario, operacion, clave);
  const h = huellaDe(cuerpo);

  const ins = await cx.query(
    `INSERT INTO ${esquema}.idempotencia (clave, huella) VALUES ($1,$2)
     ON CONFLICT (clave) DO NOTHING
     RETURNING clave`,
    [k, h]
  );
  if (ins.rowCount === 1) return { estado: 'NUEVA', k };

  const { rows } = await cx.query(
    `SELECT huella, estado_http, respuesta FROM ${esquema}.idempotencia WHERE clave = $1`,
    [k]
  );
  const prev = rows[0];
  if (prev.huella !== h) return { estado: 'CONFLICTO', k };
  return { estado: 'REPETIDA', k, http: prev.estado_http || 200, respuesta: prev.respuesta };
}

async function guardarRespuesta(cx, esquema, k, http, respuesta) {
  await cx.query(
    `UPDATE ${esquema}.idempotencia SET estado_http = $2, respuesta = $3 WHERE clave = $1`,
    [k, http, JSON.stringify(respuesta)]
  );
}

/* -------------------------- B) EVENTOS ------------------------------ */

/**
 * Marca el evento como procesado por este consumidor.
 * Devuelve false si YA estaba procesado (duplicado -> descartar).
 * Debe ejecutarse dentro de la transacción del efecto de negocio.
 */
async function marcarProcesado(cx, esquema, consumerId, evento) {
  const r = await cx.query(
    `INSERT INTO ${esquema}.inbox (consumer_id, event_id, tipo) VALUES ($1,$2,$3)
     ON CONFLICT (consumer_id, event_id) DO NOTHING`,
    [consumerId, evento.event_id, evento.tipo]
  );
  return r.rowCount === 1;
}

module.exports = { huellaDe, reservarClave, guardarRespuesta, marcarProcesado };
