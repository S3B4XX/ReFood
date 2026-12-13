'use strict';
/**
 * Log estructurado en una línea JSON por evento.
 * Todas las líneas llevan trace_id para poder correlacionar una operación
 * que atraviesa gateway -> pedidos -> inventario -> broker -> consumidores
 * (informe, sección 2: "trazas correlacionadas").
 */
const SERVICIO = process.env.SERVICIO || 'desconocido';
const INSTANCIA = process.env.INSTANCIA || `${SERVICIO}-1`;

function emitir(nivel, mensaje, extra = {}) {
  const linea = {
    ts: new Date().toISOString(),
    nivel,
    servicio: SERVICIO,
    instancia: INSTANCIA,
    mensaje,
    ...extra,
  };
  process.stdout.write(JSON.stringify(linea) + '\n');
}

module.exports = {
  info: (m, e) => emitir('INFO', m, e),
  warn: (m, e) => emitir('WARN', m, e),
  error: (m, e) => emitir('ERROR', m, e),
  SERVICIO,
  INSTANCIA,
};
