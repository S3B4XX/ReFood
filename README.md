# ReFood · piloto de sistema distribuido

Prototipo ejecutable del sistema descrito en el informe de diseño
**«ReFood — Sistema distribuido de gestión, comercialización y entrega de
excedentes alimentarios»**.

| | |
|---|---|
| **Asignatura** | Sistemas Distribuidos · Universidad de las Américas |
| **Periodo** | 2026–2027 |
| **Equipo** | Josué Horna · Tommy Simbaña · Fernando Castillo · Alexannder Jarrin |

El objetivo del piloto no es ser un producto completo, sino **demostrar en
código ejecutable** las decisiones arquitectónicas que el informe justifica
por escrito: nodos autónomos, transparencias de distribución, comunicación
interprocesos, coordinación y tiempo lógico, consistencia por dominio,
nomenclatura y descubrimiento, sostenibilidad y Zero Trust.

---

## 1. Levantar el sistema

Requisitos: Docker y Docker Compose. Nada más.

```bash
git clone https://github.com/S3B4XX/ReFood.git
cd ReFood
docker compose up -d --build
```

Espere a que todo esté sano (unos 40–60 s la primera vez):

```bash
docker compose ps
```

| Interfaz | URL |
|---|---|
| Demostración web | http://localhost:8080 |
| Topología y quorum | http://localhost:8080/api/topologia |
| Consola de RabbitMQ | http://localhost:15672 (`refood` / `refood`) |

Para apagarlo todo: `docker compose down -v`

---

## 2. Topología desplegada

Cada recuadro es un **contenedor independiente**: proceso propio, memoria
aislada, ciclo de vida propio y límites de CPU y memoria propios.

```
                      navegador / móvil
                             │  HTTPS (TLS termina en el borde)
                     ┌───────▼────────┐
                     │    gateway     │  descubrimiento, rate limit,
                     │   :8080        │  circuit breaker, trazas
                     └───┬────┬───┬───┘
            ┌────────────┘    │   └──────────────┐
   ┌────────▼────────┐  ┌─────▼─────┐   ┌────────▼────────┐
   │ inventario-a/-b │  │  pedidos  │   │    catalogo     │
   │   CP / PC-EC    │◄─┤   saga    │   │   AP / PA-EL    │
   │  2 réplicas     │  │           │   │  (proyección)   │
   └────────┬────────┘  └─────┬─────┘   └────────┬────────┘
            │                 │                  │
            │        ┌────────▼────────┐         │
            └───────►│    RabbitMQ     │◄────────┘
                     │ colas quorum    │
                     │  + DLQ          │──► notificaciones
                     └─────────────────┘
   ┌──────────────────────────────────────────────────────┐
   │ etcd1 · etcd2 · etcd3   (Raft, mayoría 2 de 3)        │
   │ registro de servicios  +  elección de líder           │
   └──────────────────────────────────────────────────────┘
   ┌──────────────────────────────────────────────────────┐
   │ PostgreSQL · un esquema y un usuario POR SERVICIO     │
   └──────────────────────────────────────────────────────┘
```

### Reducciones conscientes respecto al diseño objetivo

El informe describe el despliegue de producción; el piloto lo reduce para
que un evaluador pueda ejecutarlo en un portátil. **Las reducciones están
aquí declaradas: no se atribuye al prototipo la disponibilidad del diseño
objetivo.**

| Diseño objetivo (informe §3) | Piloto | Por qué |
|---|---|---|
| PostgreSQL HA, instancia por dominio (PG A/B/C) | Una instancia, un **esquema y un usuario por servicio** | La regla "datos por dominio" se preserva: ningún servicio puede leer las tablas de otro. Replicar tres instancias con Patroni exige recursos fuera de alcance. |
| RabbitMQ de 3 nodos con quorum | Un nodo, colas declaradas **igualmente como quorum** | La configuración de la cola es la de producción; el número de réplicas es lo único reducido. |
| 3 VMs en dominios de fallo independientes | 3 miembros etcd + contenedores en un host | El clúster etcd **sí** es real y tiene elección de líder y quorum verificables. |
| mTLS entre servicios | TLS en el borde; red interna de Docker aislada | El material criptográfico por carga (SPIFFE/SPIRE) queda fuera del alcance del piloto. |

---

## 3. Qué demuestra y dónde está en el código

| Requisito del informe | Implementación | Cómo verlo |
|---|---|---|
| **Nodos autónomos** (§3) | `docker-compose.yml` · un contenedor por servicio, con `limits` de CPU y memoria | `docker compose ps` / `docker stats` |
| **Transparencia de acceso** (§3) | `services/gateway` · una sola API HTTP/JSON | La web usa los mismos endpoints que `curl` |
| **Transparencia de ubicación** (§3) | `lib/etcd.js` → `resolverServicio()` · nunca una IP fija | `/api/topologia` muestra por qué nombre se resolvió |
| **Transparencia de replicación** (§3) | `inventario-a` y `inventario-b` · turno rotatorio en el gateway | La cabecera `x-servido-por` cambia entre peticiones |
| **Transparencia de concurrencia** (§3) | `UPDATE ... WHERE stock >= :n` en `services/inventario` | `npm run prueba:concurrencia` |
| **Transparencia de fallo** (§3) | Timeouts, reintentos, breaker, colas durables | `docker compose stop notificaciones` y siga comprando |
| **Taxonomía de comunicación** (§4) | REST síncrono en el borde, AMQP asíncrono entre dominios | `lib/bus.js` |
| **Semántica de entrega** (§4.2) | **Al menos una vez** + inbox con `(consumer_id, event_id)` | `lib/idempotencia.js` |
| **Patrón outbox** (§4.1) | Evento y cambio de negocio en la misma transacción | `lib/outbox.js` |
| **Idempotencia REST** (§4.2) | `Idempotency-Key` + huella del cuerpo | `npm run prueba:idempotencia` |
| **Timeouts / retries+jitter / breaker / backpressure** (§4) | `lib/resiliencia.js` y `lib/http.js` con los parámetros del informe | `npm run prueba:unitaria` |
| **DLQ** (§4) | `x-delivery-limit` + exchange de descarte | `npm run prueba:aislamiento` |
| **Reloj lógico de Lamport** (§5.1) | `lib/lamport.js` · todo evento lleva su marca | `npm run prueba:unitaria` |
| **Elección de líder / Raft** (§5.2) | `lib/etcd.js` → `elegirLider()` · solo el líder barre reservas vencidas | `GET /coordinacion` en inventario |
| **CAP / PACELC por dominio** (§5) | Inventario CP/PC-EC · catálogo AP/PA-EL | `npm run prueba:consistencia` |
| **Resolución de conflictos** (§5.3) | Control optimista por `version`; proyecciones descartan versiones atrasadas | `GET /api/catalogo/catalogo` |
| **Nomenclatura en tres clases** (§6) | Nombre legible / UUID inmutable / endpoint efímero | Tabla en §5 de este README |
| **Descubrimiento sin SPOF** (§6) | Registro en etcd (3 miembros) + respaldo DNS | Apague `etcd1`: el sistema sigue |
| **Sostenibilidad** (§7) | `limits` por contenedor, deduplicación por `event_id`, TTL de reservas | `docker stats` |
| **Zero Trust / mínimo privilegio** (§8) | Un usuario de base de datos por servicio, contenedores sin root, límites de payload | `db/init.sql`, `Dockerfile` |
| **Inocuidad alimentaria** (§9) | No se publica un lote sin alérgenos, conservación y vigencia verificable | `POST /api/inventario/lotes` sin esos campos → 422 |

---

## 4. Pruebas

Las pruebas son los **criterios de aceptación de la sección 10 del
informe**, convertidos en código ejecutable.

```bash
npm install          # solo para ejecutar las pruebas desde el host
npm run prueba:todas
```

| Prueba | Criterio que verifica | Necesita Docker |
|---|---|---|
| `npm run prueba:unitaria` | Lamport, jitter, timeout, circuit breaker, no reintentar rechazos de negocio | no |
| `npm run prueba:sql` | Invariante de inventario contra PostgreSQL puro | solo PostgreSQL |
| `npm run prueba:concurrencia` | 100 solicitudes sobre 1 unidad → exactamente 1 reserva, stock nunca negativo | sí |
| `npm run prueba:idempotencia` | Clave repetida → un solo efecto; clave reusada con otro cuerpo → 409; pago ambiguo → conciliado | sí |
| `npm run prueba:consistencia` | Lectura tras escritura en la autoridad; convergencia declarada en la proyección | sí |
| `npm run prueba:aislamiento` | La caída de un consumidor no detiene la compra; el evento acaba en la DLQ | sí |

### Resultados verificados

```
PRUEBA 0 · coordinación y resiliencia ........ 13/13 casos superados
PRUEBA 5 · invariante en PostgreSQL 16 ....... 100 transacciones simultáneas en 86 ms
             reservas concedidas ... 1     (esperado 1)
             filas de reserva ...... 1     (esperado 1)
             eventos en outbox ..... 1     (esperado 1)
             stock final ........... 0     (nunca negativo)
             lote vencido .......... rechazado
             reserva de 5 sobre 3 .. rechazada, sin reserva parcial
```

---

## 5. Catálogo de nomenclatura (informe §6)

| Clase | Ejemplo en este piloto | Propiedad |
|---|---|---|
| Nombre legible | `/api/inventario/lotes`, `inventario` | Alias semántico; puede cambiar de versión |
| Identificador unívoco | `event_id`, `lote_id`, `pedido_id` (UUID v4) | Inmutable, no reutilizable, sin ubicación incorporada; `UNIQUE` en la base |
| Dirección / punto de acceso | `http://172.19.0.7:3001` | Endpoint efímero del contenedor; **nunca** se persiste en la lógica de negocio |
| Clave de coordinación | `/refood/servicios/<nombre>/<instancia>` | Clave con lease en etcd; expira sola si la instancia muere |

---

## 6. Escenarios de demostración

Todos se disparan desde la web (http://localhost:8080) o por consola.

### 6.1 Concurrencia sobre la última unidad
```bash
npm run prueba:concurrencia
```
Cien clientes compiten por una unidad. Gana uno; los otros 99 reciben 409.

### 6.2 La caída de un servicio no detiene la compra
```bash
docker compose stop notificaciones
# compre desde la web: el pedido se confirma igual
docker compose start notificaciones
curl -s localhost:8080/api/notificaciones/avisos   # procesó lo pendiente
```

### 6.3 Pérdida de un miembro del clúster de coordinación
```bash
curl -s localhost:8080/api/topologia | grep -i lider
docker compose stop etcd1
curl -s localhost:8080/api/topologia   # 2 de 3: hay quorum, nuevo líder
docker compose stop etcd2
curl -s localhost:8080/api/topologia   # 1 de 3: SIN quorum, se suspenden
                                       # las escrituras dependientes
docker compose start etcd1 etcd2
```

### 6.4 Elección de líder del barrido de reservas
```bash
docker compose exec inventario-a wget -qO- localhost:3001/coordinacion
docker compose exec inventario-b wget -qO- localhost:3001/coordinacion
# exactamente una dice es_lider_expirador: true
docker compose stop inventario-a      # en ~10 s la otra asume
docker compose exec inventario-b wget -qO- localhost:3001/coordinacion
```

### 6.5 Circuit breaker
```bash
docker compose stop inventario-a inventario-b
for i in $(seq 1 25); do curl -s -o /dev/null -w "%{http_code} " \
  localhost:8080/api/inventario/lotes; done
# primero 504 (timeout), luego 503 CIRCUITO_ABIERTO: deja de castigar al caído
docker compose start inventario-a inventario-b
```

### 6.6 Autoridad frente a proyección eventual
```bash
npm run prueba:consistencia
```
La autoridad responde con el stock exacto; el catálogo declara su
antigüedad en milisegundos y converge después.

---

## 7. Estructura del repositorio

```
.
├── docker-compose.yml      topología: qué contenedor es cada nodo
├── Dockerfile              imagen común; cada contenedor arranca un proceso
├── db/init.sql             esquemas, outbox/inbox/idempotencia, usuarios
├── lib/
│   ├── bus.js              AMQP: quorum, confirms, acks manuales, DLQ
│   ├── db.js               pool por servicio y transacciones
│   ├── etcd.js             registro de servicios y elección de líder (Raft)
│   ├── http.js             trazas, sondas, rate limit, apagado ordenado
│   ├── idempotencia.js     Idempotency-Key REST e inbox de eventos
│   ├── lamport.js          reloj lógico y orden total de desempate
│   ├── outbox.js           relay transaccional de eventos
│   └── resiliencia.js      timeout, retries+jitter, circuit breaker
├── services/
│   ├── gateway/            punto de entrada y transparencias
│   ├── inventario/         autoridad de stock (CP) + líder del barrido
│   ├── pedidos/            saga, compensación, pagos idempotentes
│   ├── catalogo/           proyección eventual (AP)
│   └── notificaciones/     consumidor con inbox y DLQ
├── scripts/                criterios de aceptación ejecutables
└── web/index.html          interfaz de demostración
```

---

## 8. Lo que el piloto deliberadamente NO hace

Declararlo es parte del diseño:

- **No certifica la inocuidad de un alimento.** Exige que el comercio
  declare alérgenos, conservación y hora límite, y bloquea la publicación
  si faltan; nada más.
- **No promete entrega exactamente una vez en la red.** Promete un solo
  **efecto de negocio**, que es cosa distinta.
- **No garantiza la disponibilidad del diseño objetivo.** Los SLO del
  informe son objetivos de validación, no resultados medidos sobre este
  prototipo.
- **No almacena números de tarjeta.** El pago está simulado con una clave
  de idempotencia estable; en producción se delega a un proveedor
  tokenizado.
- **No implementa un protocolo de consenso propio.** El consenso lo
  resuelve Raft dentro de etcd y RabbitMQ.
