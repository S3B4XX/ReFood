-- =====================================================================
-- ReFood · esquema inicial del piloto
-- ---------------------------------------------------------------------
-- El diseño objetivo (informe, sección 3) define un almacén PostgreSQL
-- independiente por dominio (PG A / PG B / PG C). En el piloto se usa una
-- sola instancia con UN ESQUEMA POR SERVICIO y un usuario por servicio:
-- ningún servicio puede leer ni escribir las tablas de otro, de modo que
-- se preserva la regla de "datos por dominio" sin exigir tres instancias
-- al evaluador. Es una reducción de recursos explícita, no un cambio de
-- arquitectura.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS inventario;
CREATE SCHEMA IF NOT EXISTS pedidos;
CREATE SCHEMA IF NOT EXISTS catalogo;
CREATE SCHEMA IF NOT EXISTS notificaciones;

-- ---------------------------------------------------------------------
-- DOMINIO: OFERTAS E INVENTARIO  (CP / PC-EC: autoridad de escritura)
-- ---------------------------------------------------------------------
CREATE TABLE inventario.lote (
    id              UUID PRIMARY KEY,
    comercio        TEXT        NOT NULL,
    nombre          TEXT        NOT NULL,
    precio_centavos INTEGER     NOT NULL CHECK (precio_centavos >= 0),
    stock           INTEGER     NOT NULL CHECK (stock >= 0),   -- invariante: nunca negativo
    alergenos       TEXT        NOT NULL DEFAULT 'no declarados',
    conservacion    TEXT        NOT NULL DEFAULT 'ambiente',
    vence_at        TIMESTAMPTZ NOT NULL,
    estado          TEXT        NOT NULL DEFAULT 'ACTIVO'
                                CHECK (estado IN ('ACTIVO','RETIRADO','AGOTADO')),
    version         INTEGER     NOT NULL DEFAULT 1,            -- control optimista
    creado_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE inventario.reserva (
    id         UUID PRIMARY KEY,
    lote_id    UUID        NOT NULL REFERENCES inventario.lote(id),
    pedido_id  UUID        NOT NULL,
    cantidad   INTEGER     NOT NULL CHECK (cantidad > 0),
    estado     TEXT        NOT NULL DEFAULT 'ACTIVA'
                           CHECK (estado IN ('ACTIVA','CONFIRMADA','LIBERADA','EXPIRADA')),
    expira_at  TIMESTAMPTZ NOT NULL,
    creado_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_reserva_pedido  ON inventario.reserva(pedido_id);
CREATE INDEX idx_reserva_barrido ON inventario.reserva(estado, expira_at);

-- ---------------------------------------------------------------------
-- DOMINIO: PEDIDOS Y PAGOS  (saga + máquina de estados)
-- ---------------------------------------------------------------------
CREATE TABLE pedidos.pedido (
    id              UUID PRIMARY KEY,
    cliente         TEXT        NOT NULL,
    estado          TEXT        NOT NULL DEFAULT 'PENDIENTE'
                                CHECK (estado IN ('PENDIENTE','CONFIRMADO','CANCELADO')),
    total_centavos  INTEGER     NOT NULL DEFAULT 0,
    motivo          TEXT,
    version         INTEGER     NOT NULL DEFAULT 1,
    creado_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    actualizado_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE pedidos.pedido_item (
    pedido_id       UUID    NOT NULL REFERENCES pedidos.pedido(id) ON DELETE CASCADE,
    lote_id         UUID    NOT NULL,
    cantidad        INTEGER NOT NULL CHECK (cantidad > 0),
    precio_centavos INTEGER NOT NULL,
    PRIMARY KEY (pedido_id, lote_id)
);

-- Traza de la saga: qué paso se ejecutó y si hubo compensación.
CREATE TABLE pedidos.saga_paso (
    id        BIGSERIAL PRIMARY KEY,
    pedido_id UUID        NOT NULL,
    paso      TEXT        NOT NULL,
    estado    TEXT        NOT NULL,   -- OK | FALLO | COMPENSADO
    detalle   TEXT,
    creado_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_saga_pedido ON pedidos.saga_paso(pedido_id);

-- Autorización de pago simulada. La clave de idempotencia con el proveedor
-- es estable por pedido: repetir la llamada NO genera un segundo cobro.
CREATE TABLE pedidos.pago (
    clave_idempotencia TEXT PRIMARY KEY,
    pedido_id          UUID        NOT NULL,
    estado             TEXT        NOT NULL,   -- AUTORIZADO | RECHAZADO | ANULADO
    monto_centavos     INTEGER     NOT NULL,
    referencia         TEXT        NOT NULL,
    creado_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- DOMINIO: CATÁLOGO (proyección eventual, AP / PA-EL. NO autoriza stock)
-- ---------------------------------------------------------------------
CREATE TABLE catalogo.proyeccion_lote (
    lote_id        UUID PRIMARY KEY,
    datos          JSONB       NOT NULL,
    version        INTEGER     NOT NULL,   -- descarta versiones atrasadas
    actualizado_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- DOMINIO: NOTIFICACIONES (consumidor de eventos)
-- ---------------------------------------------------------------------
CREATE TABLE notificaciones.aviso (
    id        BIGSERIAL PRIMARY KEY,
    pedido_id UUID,
    tipo      TEXT        NOT NULL,
    mensaje   TEXT        NOT NULL,
    creado_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- =====================================================================
-- PATRONES TRANSVERSALES
-- Cada esquema recibe su propia tabla outbox, inbox e idempotencia:
-- son locales a la transacción del dominio, no un recurso compartido.
-- =====================================================================
DO $$
DECLARE s TEXT;
BEGIN
  FOREACH s IN ARRAY ARRAY['inventario','pedidos','catalogo','notificaciones'] LOOP

    -- OUTBOX: el evento se escribe en la MISMA transacción que el cambio de
    -- negocio; un relay lo publica después. Evita el "dual write".
    EXECUTE format($f$
      CREATE TABLE %I.outbox (
        id           BIGSERIAL PRIMARY KEY,
        event_id     UUID        NOT NULL UNIQUE,
        aggregate_id UUID        NOT NULL,
        version      INTEGER     NOT NULL,
        tipo         TEXT        NOT NULL,
        payload      JSONB       NOT NULL,
        lamport      BIGINT      NOT NULL,
        trace_id     TEXT        NOT NULL,
        creado_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
        publicado_at TIMESTAMPTZ
      )$f$, s);
    EXECUTE format('CREATE INDEX idx_%s_outbox_pend ON %I.outbox(id) WHERE publicado_at IS NULL', s, s);

    -- INBOX: deduplicación del consumidor. Entrega "al menos una vez" en la
    -- red + esta clave única = UN solo efecto de negocio.
    EXECUTE format($f$
      CREATE TABLE %I.inbox (
        consumer_id TEXT        NOT NULL,
        event_id    UUID        NOT NULL,
        tipo        TEXT        NOT NULL,
        procesado_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (consumer_id, event_id)
      )$f$, s);

    -- IDEMPOTENCIA REST: Idempotency-Key por usuario+operación+huella del
    -- cuerpo, con ventana de retención. Reusar la clave con otro cuerpo = 409.
    EXECUTE format($f$
      CREATE TABLE %I.idempotencia (
        clave      TEXT PRIMARY KEY,
        huella     TEXT        NOT NULL,
        estado_http INTEGER,
        respuesta  JSONB,
        creado_at  TIMESTAMPTZ NOT NULL DEFAULT now()
      )$f$, s);

  END LOOP;
END $$;

-- =====================================================================
-- USUARIOS POR SERVICIO · principio de mínimo privilegio (Zero Trust)
-- =====================================================================
DO $$
DECLARE s TEXT;
BEGIN
  FOREACH s IN ARRAY ARRAY['inventario','pedidos','catalogo','notificaciones'] LOOP
    EXECUTE format('CREATE USER svc_%s WITH PASSWORD %L', s, 'refood_' || s);
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO svc_%s', s, s);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA %I TO svc_%s', s, s);
    EXECUTE format('GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA %I TO svc_%s', s, s);
    EXECUTE format('ALTER ROLE svc_%s SET search_path = %I', s, s);
  END LOOP;
END $$;

-- =====================================================================
-- DATOS DE EJEMPLO
-- =====================================================================
INSERT INTO inventario.lote (id, comercio, nombre, precio_centavos, stock, alergenos, conservacion, vence_at) VALUES
 ('11111111-1111-4111-8111-111111111111','Panadería La Esquina','Caja sorpresa de panadería',  250, 8, 'gluten, lácteos, huevo', 'ambiente, consumir mismo día', now() + interval '8 hours'),
 ('22222222-2222-4222-8222-222222222222','Almuerzos Doña Rosa','Almuerzo completo del día',    180, 5, 'puede contener maní',    'refrigerar < 5 °C',            now() + interval '5 hours'),
 ('33333333-3333-4333-8333-333333333333','Sushi Nikkei',       'Bandeja mixta 12 piezas',      650, 3, 'pescado, soya, sésamo',  'refrigerar < 4 °C',            now() + interval '4 hours'),
 ('44444444-4444-4444-8444-444444444444','Frutería El Huerto', 'Canasta de fruta madura 2 kg', 150, 1, 'ninguno declarado',      'ambiente fresco',              now() + interval '10 hours'),
 ('55555555-5555-4555-8555-555555555555','Café Central',       'Combo sánduche + bebida',      300, 6, 'gluten, lácteos',        'refrigerar < 6 °C',            now() + interval '3 hours');
