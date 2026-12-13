'use strict';
/**
 * Reloj lógico de Lamport (informe, sección 5.1).
 *
 * Regla implementada:
 *   - antes de un evento local o de un envío:  L = L + 1
 *   - al recibir una marca t:                  L = max(L, t) + 1
 *
 * Garantiza que si "a" precede causalmente a "b" entonces L(a) < L(b).
 * El recíproco NO es cierto: dos eventos concurrentes pueden tener marcas
 * comparables sin relación causal. Por eso el desempate es el par
 * (L, id_nodo) y el orden de autoridad real lo da la columna `version`
 * del agregado, no el reloj.
 *
 * NO sustituye al orden de confirmación transaccional de PostgreSQL ni al
 * reloj UTC, que se usa solo para auditoría y caducidad.
 */
class RelojLamport {
  constructor(idNodo) {
    this.idNodo = idNodo;
    this.valor = 0;
  }

  /** Evento local o envío de mensaje. */
  tick() {
    this.valor += 1;
    return this.valor;
  }

  /** Recepción de un mensaje que trae la marca `t`. */
  recibir(t) {
    const marca = Number.isFinite(Number(t)) ? Number(t) : 0;
    this.valor = Math.max(this.valor, marca) + 1;
    return this.valor;
  }

  /** Par de desempate total: (L, idNodo). */
  marca() {
    return { lamport: this.valor, nodo: this.idNodo };
  }

  /**
   * Compara dos marcas (L, nodo) para obtener un orden total determinista.
   * Devuelve <0 si a va antes, >0 si b va antes, 0 si son el mismo evento.
   */
  static comparar(a, b) {
    if (a.lamport !== b.lamport) return a.lamport - b.lamport;
    return String(a.nodo).localeCompare(String(b.nodo));
  }
}

module.exports = { RelojLamport };
