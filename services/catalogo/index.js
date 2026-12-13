'use strict';
/**
 * SERVICIO: CATÁLOGO (proyección de lectura)
 * Clasificación CAP/PACELC: orientación AP / PA-EL.
 *
 * Mantiene una vista materializada de los lotes construida SOLO a partir
 * de eventos. Durante una partición sigue respondiendo con datos quizá
 * atrasados, y por eso:
 *
 *   - NO acepta escrituras de inventario.
 *   - NO autoriza stock ni pagos.
 *   - Declara siempre la ANTIGÜEDAD de cada fila, para que el cliente
 *     sepa que está leyendo una proyección y no la autoridad.
 *
 * Resolución de conflictos: cada evento trae la `version` monotónica del
 * agregado emitida por su autoridad. Una versión menor o igual a la ya
 * aplicada se DESCARTA (llegada fuera de orden o reentrega).
 */
const db = require('../../lib/db');
const bus = require('../../lib/bus');
const log = require('../../lib/log');
const etcd = require('../../lib/etcd');
const { crearApp, apagadoOrdenado } = require('../../lib/http');
const { RelojLamport } = require('../../lib/lamport');
const idem = require('../../lib/idempotencia');

const ESQUEMA = 'catalogo';
const PUERTO = Number(process.env.PUERTO || 3004);
const CONSUMIDOR = 'catalogo';

const reloj = new RelojLamport(log.INSTANCIA);
let listo = false;
let descartadosPorVersion = 0;
let duplicadosDescartados = 0;

const app = crearApp({ nombre: 'catalogo', estaListo: async () => listo });

app.get('/catalogo', async (_req, res) => {
  const { rows } = await db.consulta(
    `SELECT lote_id, datos, version,
            EXTRACT(EPOCH FROM (now() - actualizado_at)) * 1000 AS antiguedad_ms
       FROM ${ESQUEMA}.proyeccion_lote
      WHERE (datos->>'stock')::int > 0
      ORDER BY actualizado_at DESC`
  );
  res.json({
    origen: 'proyeccion',
    consistencia: 'eventual',
    advertencia: 'vista posiblemente desactualizada; no autoriza reservas ni pagos',
    lotes: rows.map((r) => ({ ...r.datos, lote_id: r.lote_id, version: r.version, antiguedad_ms: Math.round(r.antiguedad_ms) })),
  });
});

app.get('/metricas', (_req, res) =>
  res.json({
    consumidor: CONSUMIDOR,
    eventos_descartados_por_version: descartadosPorVersion,
    duplicados_descartados: duplicadosDescartados,
    lamport: reloj.marca(),
  })
);

/* ------------------------------------------------------------------ */
/* PROYECCIÓN                                                           */
/* ------------------------------------------------------------------ */
async function proyectar(evento) {
  reloj.recibir(evento.lamport);

  await db.enTransaccion(async (cx) => {
    // 1) Deduplicación: si el broker reentrega, se descarta en seco.
    const nuevo = await idem.marcarProcesado(cx, ESQUEMA, CONSUMIDOR, evento);
    if (!nuevo) { duplicadosDescartados += 1; return; }

    const p = evento.payload || {};
    const loteId = evento.aggregate_id;

    if (evento.tipo === 'OfertaPublicada') {
      await cx.query(
        `INSERT INTO ${ESQUEMA}.proyeccion_lote (lote_id, datos, version, actualizado_at)
         VALUES ($1,$2,$3, now())
         ON CONFLICT (lote_id) DO UPDATE
            SET datos = EXCLUDED.datos, version = EXCLUDED.version, actualizado_at = now()
          WHERE ${ESQUEMA}.proyeccion_lote.version < EXCLUDED.version`,
        [loteId, JSON.stringify(p), evento.version]
      );
      return;
    }

    if (['ReservaConfirmada', 'ReservaLiberada', 'ReservaExpirada'].includes(evento.tipo)) {
      // 2) Control de versión: solo avanza, nunca retrocede.
      const r = await cx.query(
        `UPDATE ${ESQUEMA}.proyeccion_lote
            SET datos = jsonb_set(datos, '{stock}', to_jsonb($2::int)),
                version = $3, actualizado_at = now()
          WHERE lote_id = $1 AND version < $3
        RETURNING lote_id`,
        [loteId, p.stock_restante ?? 0, evento.version]
      );
      if (r.rowCount === 0) {
        descartadosPorVersion += 1;
        log.info('evento descartado o retenido por versión atrasada', {
          lote_id: loteId, version_evento: evento.version, tipo: evento.tipo,
        });
      }
    }
  });
}

/* ------------------------------------------------------------------ */
(async () => {
  await db.esperarBase();
  await bus.conectar();

  await bus.suscribir({
    cola: 'catalogo.proyeccion',
    patrones: ['OfertaPublicada', 'Reserva*'],
    manejador: proyectar,
  });

  const detenerRegistro = await etcd.registrarServicio({
    nombre: 'catalogo', instancia: log.INSTANCIA,
    url: `http://${process.env.HOSTNAME || 'catalogo'}:${PUERTO}`,
  });

  listo = true;
  const servidor = app.listen(PUERTO, () => log.info('catalogo escuchando', { puerto: PUERTO }));
  apagadoOrdenado(servidor, [async () => { listo = false; }, detenerRegistro, bus.cerrar]);
})().catch((e) => {
  log.error('arranque fallido', { causa: e.message });
  process.exit(1);
});
