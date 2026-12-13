'use strict';
/**
 * Cliente mínimo de etcd v3 sobre su pasarela HTTP/JSON (sin dependencias).
 *
 * etcd es un registro distribuido replicado por Raft. En el piloto se
 * levanta un clúster de TRES miembros, de modo que:
 *
 *  1) DESCUBRIMIENTO DE SERVICIOS SIN SPOF (informe, sección 6): cada
 *     instancia se registra bajo /refood/servicios/<nombre>/<instancia>
 *     con un lease (TTL). Si la instancia muere y deja de renovar, la
 *     clave expira sola y deja de ser descubierta. El registro no es un
 *     punto único de fallo: tolera la caída de 1 de 3 miembros.
 *
 *  2) ELECCIÓN DE LÍDER (informe, sección 5.2): una transacción
 *     compare-and-swap sobre una clave con lease. Solo el proceso que
 *     logra crear la clave es líder; los demás esperan. Si el líder cae,
 *     su lease expira y otro gana la elección. El consenso lo resuelve
 *     Raft dentro de etcd; la aplicación NO implementa otro protocolo.
 */
const log = require('./log');

const ENDPOINTS = (process.env.ETCD_ENDPOINTS || 'http://etcd1:2379,http://etcd2:2379,http://etcd3:2379')
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean);

const b64 = (s) => Buffer.from(String(s)).toString('base64');
const deB64 = (s) => Buffer.from(String(s || ''), 'base64').toString('utf8');

/**
 * Llama a cualquier miembro vivo: recorre los endpoints hasta que uno
 * responde. Así la pérdida de un miembro no deja sin servicio al cliente.
 */
async function llamar(ruta, cuerpo, timeoutMs = 2000) {
  let ultimo;
  for (const base of ENDPOINTS) {
    const ac = new AbortController();
    const reloj = setTimeout(() => ac.abort(), timeoutMs);
    try {
      const res = await fetch(base + ruta, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(cuerpo || {}),
        signal: ac.signal,
      });
      const datos = await res.json();
      if (!res.ok) throw new Error(datos?.message || `etcd respondió ${res.status}`);
      return datos;
    } catch (e) {
      ultimo = e;
    } finally {
      clearTimeout(reloj);
    }
  }
  const err = new Error(`ningún miembro de etcd respondió: ${ultimo?.message}`);
  err.codigo = 'ETCD_INDISPONIBLE';
  throw err;
}

/* ---------------------------- primitivas ---------------------------- */

async function concederLease(ttlSegundos) {
  const r = await llamar('/v3/lease/grant', { TTL: String(ttlSegundos) });
  return r.ID;
}

async function renovarLease(id) {
  return llamar('/v3/lease/keepalive', { ID: String(id) });
}

async function poner(clave, valor, leaseId) {
  return llamar('/v3/kv/put', {
    key: b64(clave),
    value: b64(typeof valor === 'string' ? valor : JSON.stringify(valor)),
    ...(leaseId ? { lease: String(leaseId) } : {}),
  });
}

/** Lee todas las claves con un prefijo (range_end = prefijo + 0xFF). */
async function listarPrefijo(prefijo) {
  const fin = Buffer.from(prefijo);
  fin[fin.length - 1] += 1;              // sucesor lexicográfico
  const r = await llamar('/v3/kv/range', {
    key: b64(prefijo),
    range_end: fin.toString('base64'),
  });
  return (r.kvs || []).map((kv) => ({ clave: deB64(kv.key), valor: deB64(kv.value) }));
}

/** Estado del clúster: quién es el líder Raft y qué miembro respondió. */
async function estadoClúster() {
  const salidas = [];
  for (const base of ENDPOINTS) {
    try {
      const ac = new AbortController();
      const reloj = setTimeout(() => ac.abort(), 1500);
      const res = await fetch(base + '/v3/maintenance/status', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: '{}',
        signal: ac.signal,
      });
      clearTimeout(reloj);
      const d = await res.json();
      salidas.push({
        endpoint: base,
        miembro: d?.header?.member_id,
        lider_raft: d?.leader,
        es_lider: d?.header?.member_id === d?.leader,
        version: d?.version,
        vivo: true,
      });
    } catch (e) {
      salidas.push({ endpoint: base, vivo: false, causa: e.message });
    }
  }
  return salidas;
}

/* --------------------- registro de servicios ------------------------ */

/**
 * Registra esta instancia y mantiene vivo su lease. Devuelve un `detener()`.
 * Si etcd no está disponible no se interrumpe el servicio: se reintenta.
 */
async function registrarServicio({ nombre, instancia, url, ttl = 10 }) {
  const clave = `/refood/servicios/${nombre}/${instancia}`;
  let leaseId = null;
  let vivo = true;

  async function asegurarRegistro() {
    if (!vivo) return;
    try {
      if (!leaseId) {
        leaseId = await concederLease(ttl);
        await poner(clave, { nombre, instancia, url, desde: new Date().toISOString() }, leaseId);
        log.info('instancia registrada en etcd', { clave, url, ttl });
      } else {
        const r = await renovarLease(leaseId);
        // TTL 0 => el lease caducó (p. ej. partición larga): re-registrar.
        if (!r?.result?.TTL || r.result.TTL === '0') leaseId = null;
      }
    } catch (e) {
      log.warn('no se pudo mantener el registro en etcd', { causa: e.message });
      leaseId = null;
    }
  }

  await asegurarRegistro();
  const temporizador = setInterval(asegurarRegistro, Math.max(1, Math.floor(ttl / 3)) * 1000);
  temporizador.unref?.();

  return () => { vivo = false; clearInterval(temporizador); };
}

/** Resuelve las instancias vivas de un servicio. */
async function resolverServicio(nombre) {
  const entradas = await listarPrefijo(`/refood/servicios/${nombre}/`);
  return entradas
    .map((e) => { try { return JSON.parse(e.valor); } catch { return null; } })
    .filter(Boolean);
}

/* ------------------------ elección de líder ------------------------- */

/**
 * Campaña de liderazgo por compare-and-swap:
 *   txn: SI create_revision(clave) == 0  ENTONCES put(clave, instancia, lease)
 * Solo un proceso puede crear la clave; mientras renueve el lease sigue
 * siendo líder. Si cae, el lease expira y otro gana la siguiente ronda.
 */
async function elegirLider({ recurso, instancia, ttl = 10, alGanar, alPerder }) {
  const clave = `/refood/lideres/${recurso}`;
  let leaseId = null;
  let soyLider = false;
  let vivo = true;

  async function ronda() {
    if (!vivo) return;
    try {
      if (soyLider) {
        const r = await renovarLease(leaseId);
        if (!r?.result?.TTL || r.result.TTL === '0') {
          soyLider = false; leaseId = null;
          log.warn('liderazgo perdido (lease caducado)', { recurso });
          await alPerder?.();
        }
        return;
      }

      leaseId = await concederLease(ttl);
      const r = await llamar('/v3/kv/txn', {
        compare: [{ key: b64(clave), target: 'CREATE', result: 'EQUAL', create_revision: '0' }],
        success: [{ requestPut: { key: b64(clave), value: b64(instancia), lease: String(leaseId) } }],
        failure: [{ requestRange: { key: b64(clave) } }],
      });

      if (r.succeeded) {
        soyLider = true;
        log.info('liderazgo adquirido', { recurso, instancia });
        await alGanar?.();
      } else {
        const actual = deB64(r.responses?.[0]?.responseRange?.kvs?.[0]?.value);
        log.info('liderazgo en manos de otra instancia', { recurso, lider: actual });
      }
    } catch (e) {
      // Sin quorum de etcd no se puede sostener el liderazgo: se cede.
      if (soyLider) { soyLider = false; await alPerder?.(); }
      leaseId = null;
      log.warn('ronda de elección fallida', { recurso, causa: e.message });
    }
  }

  await ronda();
  const temporizador = setInterval(ronda, Math.max(1, Math.floor(ttl / 3)) * 1000);
  temporizador.unref?.();

  return {
    esLider: () => soyLider,
    detener: () => { vivo = false; clearInterval(temporizador); },
  };
}

module.exports = {
  ENDPOINTS,
  poner,
  listarPrefijo,
  estadoClúster,
  registrarServicio,
  resolverServicio,
  elegirLider,
};
