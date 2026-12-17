# Plan de ejecución TP3 — Replicación y tolerancia a fallas

> Documento interno de planificación (español), conservado como historial de
> diseño. La implementación ya existe: la matriz E0–E9 archivada es de Docker
> local (30/30 PASS); Prometheus/Grafana fueron verificados en AWS, pero la
> matriz AWS todavía no tiene runs archivados. Para instrucciones vigentes,
> consultar `tp3/README.md`, `tp3/infra/README.md` y `tp3/RELATORIO_TP3.md`.
>
> Referencia: enunciado TP3 BCC362 (2026) y solución TP2 existente en `tp2/`.

---

## 0. Resumen para decisión

| Decisión | Recomendación | Por qué |
|---|---|---|
| Trilha | **B1 — MongoDB replica set** | Es una tecnología real de almacenamiento, con primario/secundarios, elección, oplog, write concern y reconexión de driver. Permite separar claramente **Sync** (Kafka, TP2) de **Store** (MongoDB, TP3), que es justo lo que pide la sección 1. |
| Familia de fallas | **F2 — Elemento del Cluster Store** | Es la familia natural para B1 y permite estudiar los tres momentos con fallas de primario y de secundario. |
| Entorno de ejecución | **Docker local como matriz reproducible; VMs AWS como topología observada** | Los 30 runs archivados son locales. En AWS se verificó la telemetría, pero la matriz de fallas aún no está documentada como ejecutada. |
| Sync | **Reutilizar el TP2 (Kafka, 5 nodos, 5 clientes)** | Continuidad explícita con TP2; solo se reemplaza el `sleep` de la sección crítica por la escritura real en el Store. |
| Contrato de `COMMITTED` | `w:"majority"`, `j:true`, `readConcern:"majority"`, `readPreference:"primary"` | La confirmación al cliente se da solo cuando la escritura está en el journal de una mayoría de miembros con datos y es visible por una lectura majority. |
| Deduplicación | Actualización atómica de **un solo documento** `R` con filtro por `request_id` | Es atómica por documento (la spec lo permite explícitamente) y el `request_id` queda en el historial observable. |
| Entregables | Código, README, configuración, scripts, hooks, logs seleccionados, verificador, reporte y slides | Los archivos vigentes están en `tp3/`; esta lista es el plan original. |

**Estado:** B1, F2, MongoDB, deduplicación atómica y entregables en pt-BR fueron
implementados. Los resultados E0–E9 provienen del Docker local y tienen
metadatos de host/loopback. En AWS solo se confirmó el estado del monitoreo;
no se debe afirmar que la matriz fue ejecutada allí hasta archivar sus runs.

---

## 1. Punto de partida y continuidad con TP1/TP2

### 1.1 Lo que ya existe

- `tp2/` implementa el **Cluster Sync** sobre una partición Kafka:
  - 5 nodos (`sync-1..sync-5`) y 5 clientes (`c1..c5`);
  - cola replicada con regla de cabeza para exclusión mutua;
  - `ACQUIRE`/`RELEASE` en `r-events-<run>` de 1 partición;
  - observador de intersección (`BEGIN`/`END`, `max_active`, `overlaps`);
  - harness, verificador V1–V8, agregación y ejecución remota;
  - en la sección crítica, `SimulatedCriticalSection.execute()` solo duerme.
- `tp2/docker/docker-compose.dev.yml` levanta el Kafka de desarrollo (1 broker
  KRaft, `localhost:9092`). Ya está corriendo en este entorno.
- La infraestructura AWS del TP1 (3 brokers Kafka) existe y el monitoreo TP3
  fue verificado allí; la ejecución del harness/matriz en esas VMs no está
  acreditada por los archivos de evidencia de este repositorio.

### 1.2 Lo que cambia en TP3

```
TP2:
  cliente → nodo Sync → [cola Kafka] → sección crítica simulada (sleep) → COMMITTED

TP3:
  cliente → nodo Sync → [cola Kafka] → StoreClient → MongoDB replica set
                                                   ├─ primario: aplica y confirma
                                                   ├─ secundario 1: replica
                                                   └─ secundario 2: replica
                                       → COMMITTED (solo con mayoría durable)
```

La **sincronización** sigue siendo responsabilidad del Cluster Sync (Kafka +
regla de la cola). La **replicación de R** pasa a ser responsabilidad del Cluster
Store (MongoDB replica set). Son dos mecanismos distintos y se documentan por
separado.

### 1.3 Lo que se reutiliza y lo que se adapta

| Componente | Acción |
|---|---|
| `common/` (mensajes, JSONL, red, config) | Copiar/adaptar en `tp3/src/common/`. |
| `sync_node/kafka_sync.py` (cola B6) | Reutilizar. Ajustar la re-adquisición tras un `RELEASE` para reintentos del mismo `request_id`. |
| `sync_node/client_server.py` | Reutilizar y ampliar la respuesta `COMMITTED` con metadatos del Store. |
| `sync_node/node.py` | Reemplazar la sección crítica simulada por `StoreCriticalSection`. Añadir caché de idempotencia por nodo y liberación en `finally`. |
| `client/client.py` | Añadir reintentos con el **mismo** `request_id`, backoff, logs de intento y timeout. |
| `observer/` | Reutilizar; mide la sección crítica real (incluye latencia del Store). |
| `harness/` | Copiar y adaptar: escenarios, fallas, snapshots, verificador TP3. |
| `tp2/` | **No se rompe**: queda como entrega del TP2. TP3 vive en `tp3/`. |

---

## 2. Decisión de trilha

### 2.1 Matriz comparativa

| Trilha | Ventajas | Costos/riesgos | Veredicto |
|---|---|---|---|
| **A1 — primario y backups propios** | Máximo control del protocolo; no depende de un DB; reutiliza Python/TCP; lucimiento en “dominio del protocolo”. | Exige elección/promoción segura, épocas, fencing, reconciliación de log y recuperación de entradas no confirmadas. Es prácticamente un mini-Raft. Alto riesgo de un bug sutil de seguridad. | Alternativa si el grupo quiere implementación propia. |
| **B1 — MongoDB replica set** | Primario/secundarios reales, elección, oplog, write concern, journal, read concern, driver que descubre al primario. Dedup atómica por documento. Fácil de provocar y observar fallas. | Menos código de protocolo; hay que interpretar bien las garantías y no confundir “aceptado por el primario” con “mayoría durable”. | **Recomendada.** |
| **B4 — etcd** | 3 miembros, transacciones condicionales, quórum, pérdida de quórum muy clara. | Es un store de coordinación, no una base de datos; el estado es pequeño y la API es menos “de aplicación”. | Buena alternativa didáctica. |
| **B5 — Kafka con estado materializado** | Reutiliza la infraestructura Kafka del TP1/TP2; historia replicada. | 3 brokers + materializadores; hay que distinguir “evento confirmado en el log” de “operación aplicada en R”; más pesado y más fácil de confundir con el Sync. | No recomendada para este alcance. |

### 2.2 Por qué B1 es la mejor continuación

1. **Separa responsabilidades sin ambigüedad:** Kafka sigue siendo el orden total
   del Sync; MongoDB es la replicación del Store. Si se usara Kafka para ambos,
   la distinción se difumina.
2. **Permite demostrar el contrato de confirmación con precisión:** `w:majority`
   + `j:true` tiene una semántica documentada y verificable; la caída del primario
   y la elección son observables con `rs.status()` y el oplog.
3. **Resuelve la deduplicación en el camino de actualización:** un filtro
   `history.request_id != rid` + `$inc` + `$push` en un solo documento es atómico.
4. **Hace observable el resultado desconocido:** si el driver pierde la respuesta,
   la aplicación consulta `request_id` con `readConcern:"majority"`; si está, se
   confirma; si no, se reintenta. Esto es exactamente el punto 3 de la spec.
5. **Es reproducible en el entorno actual:** Docker ya funciona; 3 mongod con
   caché pequeña caben en la memoria disponible; no hace falta AWS.

### 2.3 Alternativa A1 (si se aprueba)

Si el grupo prefiere la trilha A, el plan cambia así:

- Store propio con 3 procesos (`store-1..3`), WAL persistente y estado `R`.
- Primario inicial `store-1`; escrituras se redirigen al primario.
- Réplicas con `(epoch, index)`; quórum de confirmación 2/3; commit explícito.
- Elección con época nueva, voto por log más actualizado, y rechazo de escrituras
  de época vieja (fencing).
- Se necesitarían además pruebas de truncamiento de entradas no confirmadas y de
  reincorporación del primario antiguo. Es un proyecto más largo y con más riesgo.
- **No se recomienda** para el tiempo disponible, salvo que el profesor exija
  explícitamente implementación propia.

---

## 3. Arquitectura propuesta (B1)

```
┌──────────────┐        TCP/JSONL         ┌──────────────────────┐
│ 5 clientes   │ ───────────────────────► │ 5 nodos Cluster Sync │
│ c1..c5       │  REQUEST(request_id)     │ sync-1..sync-5       │
└──────────────┘ ◄─────────────────────── │  cola replicada      │
                 COMMITTED / ERROR        │  (Kafka 1 partición) │
                                          └──────────┬───────────┘
                                                     │ StoreClient
                                                     │ (pymongo, URI con seeds)
                                                     ▼
                              ┌──────────────────────────────────────┐
                              │ MongoDB replica set rs0 (3 miembros) │
                              │                                      │
                              │  mongo1:27017  PRIMARY               │
                              │  mongo2:27018  SECONDARY             │
                              │  mongo3:27019  SECONDARY             │
                              │                                      │
                              │  db tp3; colección resource          │
                              │  documento _id="R"                   │
                              │  {counter, version, history[]}       │
                              └──────────────────────────────────────┘
```

### 3.1 Flujo de una escritura

1. El cliente envía `REQUEST` con `request_id = <client_id>-<seq>` al nodo Sync
   asignado.
2. El nodo entra en la sección crítica cuando su pedido es la cabeza de la cola
   (regla B6 del TP2).
3. El nodo llama `StoreClient.apply(request_id, client_id, seq, contexto)`.
4. `pymongo` selecciona al **primario** usando la lista de seeds y el topology
   discovery del driver. El nodo no codifica a mano quién es el primario.
5. El primario ejecuta una actualización atómica del documento `R`:
   - si `request_id` no está en `history`, incrementa `counter`/`version` y agrega
     la entrada al historial;
   - si ya está, no incrementa y devuelve el estado existente.
6. La escritura se confirma con `w:"majority"`, `j:true`, `wtimeout` acotado.
   MongoDB solo responde OK cuando la mayoría de miembros con datos (2 de 3)
   tiene la escritura en su journal y el commit point mayoritario la incluye.
7. El nodo registra `STORE_RESULT`, libera la cola (`RELEASE`) y responde
   `COMMITTED` al cliente con metadatos: `applied|duplicate`, `counter`,
   `version`, `primary`, `term`, `write_concern`, `attempts`.
8. Si el Store devuelve error/desconocido, el nodo **no** responde `COMMITTED`
   hasta resolver por `request_id`; si no puede, devuelve `ERROR/UNKNOWN` y el
   cliente reintenta con el mismo `request_id`.

### 3.2 Localización del servidor autorizado a escribir

- El driver de MongoDB recibe la lista de seeds
  `mongodb://127.0.0.1:27017,127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0`.
- El driver monitorea el replica set y enruta las escrituras al primario actual.
- Una escritura directa a un secundario (conexión `directConnection=true`) falla
  con `NotWritablePrimary` (código 10107). Se demostrará explícitamente para no
  confundir “réplica” con “nodo que acepta escrituras”.
- Las lecturas de la aplicación usan `readPreference:"primary"` y
  `readConcern:"majority"`. Las lecturas directas a secundarios se usan solo para
  inspección/evidencia, nunca para decidir el resultado de una operación.

### 3.3 Puertos y procesos

| Proceso | Puerto | Cantidad | Función |
|---|---:|---:|---|
| Kafka dev (TP2) | 9092 | 1 broker | Log total del Cluster Sync. |
| `sync-1..5` | efímeros | 5 | Cola replicada + sección crítica real. |
| Observador | efímero | 1 | `BEGIN/END`, `max_active`, `overlaps`. |
| `mongo1..3` | 27017/27018/27019 | 3 | Réplicas de `R`. |
| Clientes | — | 5 | 10–50 pedidos cada uno. |

En local, los mongod usan `network_mode: host` y `--bind_ip 127.0.0.1` para que
los miembros se vean por `127.0.0.1:<puerto>` y no queden expuestos a la red.
Esto es un laboratorio didáctico; en producción se usaría red interna, auth y TLS.

Configuración prevista del replica set:

```javascript
rs.initiate({
  _id: "rs0",
  members: [
    { _id: 0, host: "127.0.0.1:27017", priority: 1 },
    { _id: 1, host: "127.0.0.1:27018", priority: 1 },
    { _id: 2, host: "127.0.0.1:27019", priority: 1 }
  ],
  settings: {
    electionTimeoutMillis: 5000,
    heartbeatIntervalMillis: 1000,
    writeConcernMajorityJournalDefault: true
  }
})
```

Los tres miembros son votantes y almacenan datos (sin arbiter). La prioridad
igual evita que el primario antiguo recupere el liderazgo solo por prioridad al
reintegrarse; el término de elección y el estado del oplog deciden.

### 3.4 Versiones previstas

| Componente | Versión | Nota |
|---|---|---|
| MongoDB | `mongo:8.0.38` | Imagen oficial; 3 miembros con datos, sin arbiter. |
| PyMongo | `4.20.2` | Driver oficial; topology discovery y write concern. |
| Kafka | `apache/kafka:3.7.2` | El mismo broker dev del TP2. |
| `confluent-kafka` | `2.15.1` | Ya usado por el TP2. |
| PyYAML | `6.0.3` | Configuración de escenarios. |
| pytest | `9.2.0` | Pruebas unitarias/integración. |
| Python | 3.10+ (local 3.14.4) | Código compatible con 3.10+. |

Las versiones exactas se registran en `meta.json` de cada run y en el README. Si
otro grupo usa MongoDB, nuestro alcance se diferencia por el contrato
`majority`+`journal`, la dedup de un solo documento y la familia F2 con snapshots
de elección/reintegración; conviene confirmarlo con el profesor.

---

## 4. Modelo de datos y deduplicación

### 4.1 Documento `R`

```json
{
  "_id": "R",
  "counter": 50,
  "version": 50,
  "created_at": "2026-12-05T...",
  "updated_at": "2026-12-05T...",
  "history": [
    {
      "request_id": "c1-0001",
      "client_id": "c1",
      "sequence": 1,
      "sync_node": "sync-1",
      "sync_offset": 0,
      "store_primary": "127.0.0.1:27017",
      "store_term": 1,
      "write_concern": "majority",
      "journal": true,
      "attempt": 1,
      "applied_at": "2026-12-05T..."
    }
  ]
}
```

- `counter`: valor observable de R (cada pedido único incrementa 1).
- `version`: versión de la aplicación; en este workload avanza junto con `counter`.
- `history`: registro observable de operaciones, con el `request_id` que las
  produjo. No se usa “solo un contador”.
- `history_count = len(history)` debe ser igual a `counter` y `version`.
- Para el workload didáctico (≤ 250 pedidos), un solo documento es suficiente
  (límite de 16 MB). En producción se usaría una colección `requests` con índice
  único y transacción, o historial segmentado; se documenta como limitación.

### 4.2 Actualización atómica

```python
filtro = {"_id": "R", "history.request_id": {"$ne": rid}}
update = {
    "$inc": {"counter": 1, "version": 1},
    "$push": {"history": entrada},
    "$set": {"updated_at": ahora},
}
doc = coleccion.find_one_and_update(
    filtro, update,
    return_document=ReturnDocument.AFTER,
    write_concern=WriteConcern(w="majority", j=True, wtimeout=5000),
)
```

- MongoDB bloquea el documento durante la actualización; `$inc` y `$push` se
  aplican juntos o no se aplican.
- Si dos intentos del mismo `request_id` llegan a la vez, uno coincide y el otro
  no; el segundo devuelve `None` y se resuelve como duplicado.
- Si `find_one_and_update` devuelve `None`, se hace una lectura por `request_id`
  con `readConcern:"majority"`:
  - encontrado → `DUPLICATE` (no se incrementó dos veces);
  - no encontrado → el documento no existe o hubo una inconsistencia; se
    reintenta/repara y se registra.

### 4.3 Por qué no basta un contador

Un `$inc` sin `request_id` duplicaría el efecto en cada reintento. El filtro por
`history.request_id` es la barrera de idempotencia **en el camino de actualización
de R**, no en el cliente ni solo en el Sync. Aunque el Sync autorice dos veces el
mismo pedido, el Store no incrementa dos veces.

### 4.4 Consulta de estado y evidencia

- `get_state()`: lectura del documento `R` con `readConcern:"majority"` y
  `readPreference:"primary"`.
- `lookup(request_id)`: `find_one({"_id":"R","history.request_id":rid})` con
  `readConcern:"majority"`. Devuelve `FOUND`/`NOT_FOUND`/`UNKNOWN`.
- `snapshot_member(uri)`: conexión directa a cada miembro (`directConnection=true`,
  `readPreference="secondaryPreferred"`, `readConcern="local"`) para leer `R`,
  `hello`, `rs.status`, `rs.conf` y la última entrada del oplog. El `local` es
  deliberado: se quiere ver **lo que cada réplica tiene en ese instante**, incluso
  si está atrasada; no se usa para decidir el resultado de una operación. Se
  toma antes de la falla, después de la elección y después de la reintegración.
- `probe_topology()`: `client.topology_description`, `hello.primary`,
  `isWritablePrimary`, `setName`, `maxElectionId`, `maxSetVersion`.
- `lookup()` y `get_state()` sí usan `readConcern="majority"` y
  `readPreference="primary"`; son la fuente de verdad para confirmar o reintentar.

### 4.5 Índices y consistencia

- No se necesita un índice para el filtro porque solo hay un documento `R`.
- Se puede crear un índice en `history.request_id` si se consulta mucho; no es
  necesario para 250 entradas y añade costo de escritura.
- Verificador: `counter == version == len(history)` y cada `request_id` aparece
  como máximo una vez.

---

## 5. Contrato de confirmación

### 5.1 Configuración por defecto

| Parámetro | Valor | Efecto |
|---|---|---|
| `writeConcern.w` | `"majority"` | Espera a que la mayoría de miembros con datos (2 de 3) confirme. |
| `writeConcern.j` | `true` | Fuerza journal en el primario; con `writeConcernMajorityJournalDefault=true` la mayoría también journaliza. |
| `writeConcern.wtimeout` | `5000 ms` | Si no se alcanza la mayoría, devuelve error de write concern (resultado desconocido para la app). |
| `readConcern` | `"majority"` | La lectura solo ve datos incluidos en el commit point mayoritario. |
| `readPreference` | `"primary"` | Se lee al primario para read-your-writes. |
| `retryWrites` | `false` (en el laboratorio) | La app implementa y registra sus propios reintentos; el filtro por `request_id` sigue protegiendo si se activa. |
| `retryReads` | `true` | Reintentos de lectura del driver. |
| `serverSelectionTimeoutMS` | `5000` | Detecta la nueva topología tras la elección. |
| `heartbeatFrequencyMS` | `500` | Detección más rápida en el laboratorio. |

### 5.2 Qué garantiza `COMMITTED`

Cuando el nodo responde `COMMITTED`:

1. La actualización fue aceptada por el primario y confirmada por una mayoría de
   miembros con datos (2 de 3) con journal.
2. La entrada del `request_id` está en `R.history` y el incremento está incluido
   en `counter`/`version`.
3. La escritura está en el commit point mayoritario; no será revertida por una
   elección mientras se mantenga la hipótesis de mayoría.
4. Si el primario cae después, el nuevo primario elegido por MongoDB debe tener
   la escritura (intersección de mayorías) y la aplicación puede leerla con
   `readConcern:"majority"`.

**No garantiza:**

- disponibilidad si se pierden 2 de 3 miembros (no hay mayoría);
- que una lectura en un secundario vea el último valor (puede estar atrasada);
- linearizabilidad formal ante cualquier partición o reloj; el contrato se limita
  al camino de escritura único con mayoría y lectura majority en el primario;
- tolerancia a la pérdida del host completo en el laboratorio local (los 3
  contenedores comparten host).

### 5.3 Resultado desconocido

Un timeout, `AutoReconnect`, `NotWritablePrimary`, `PrimarySteppedDown`,
`WriteConcernError` o un corte de conexión **no significan** que la escritura fue
rechazada. Puede haber pasado:

| Caso | Estado en el Store | Acción |
|---|---|---|
| No llegó al primario | No aplicada | Reintentar con el mismo `request_id`. |
| Llegó y quedó en el primario, sin mayoría | Aplicada localmente, no majority-committed; puede revertirse | Consultar por `request_id` con majority; si no está, reintentar. |
| Llegó y alcanzó mayoría, pero se perdió la respuesta | Majority-committed | Consultar por `request_id`; si está, responder `COMMITTED` sin reaplicar. |
| El primario cayó y fue elegido otro | Puede estar o no en el nuevo primario | Consultar en el nuevo primario con majority; resolver y reintentar si hace falta. |

La regla de la aplicación: **nunca tratar un timeout como rechazo definitivo**.
Primero `lookup(request_id)` con `readConcern:"majority"` en el primario actual;
si aparece, es `COMMITTED`; si no aparece, se reintenta la actualización idempotente.

### 5.4 Comparación `w:1` vs `majority`

Se implementan dos configuraciones de laboratorio:

| Config | writeConcern | journal | readConcern | Lectura | Garantía |
|---|---|---|---|---|---|
| C1 | `w:1` | `j:false` | `local` | primary | Confirma con el primario en memoria; puede perderse si el primario cae antes de replicar. |
| C2 (análisis) | `w:1` | `j:true` | `local` | primary | Sobrevive a la caída del proceso del primario, pero puede perderse si se pierde el host/disco antes de replicar. |
| C3 | `majority` | `j:true` | `majority` | primary | Confirma con mayoría durable; no se revierte con una elección mientras haya mayoría. |

- Se correrá una carga sin fallas con C1 y C3 para comparar latencia.
- Se correrá una falla de primario con C1 y C3 para comparar “confirmados que
  desaparecen del estado recuperado”.
- Si C1 no pierde datos en una corrida, **no se afirmará que sea seguro**: se
  explicará la ventana y se reportará lo observado. Si el failpoint de MongoDB
  (`stopReplProducer` / `failCommand`) funciona en la versión instalada, se hará
  una demostración forzada de la ventana de pérdida de C1, marcada como
  “ventana adversaria”; si no, queda como análisis y limitación.
- La comparación de latencia no se usa para afirmar que C1 es “mejor”: solo se
  reporta el costo de la durabilidad.

### 5.5 Temporizadores, detección y límites

| Parámetro | Valor | Uso |
|---|---:|---|
| `heartbeatFrequencyMS` | 500 ms | Detección rápida de la topología en el laboratorio. |
| `serverSelectionTimeoutMS` | 5000 ms | Espera máxima para encontrar un primario tras la elección. |
| `connectTimeoutMS` | 2000 ms | Conexión a un miembro. |
| `socketTimeoutMS` | 10000 ms | Lectura/escritura en una conexión. |
| `wtimeout` | 5000 ms | Espera máxima de la mayoría antes de devolver error de write concern. |
| `store_retry_deadline` | 30 s | Tiempo máximo que el nodo mantiene un pedido antes de liberar y devolver `UNKNOWN`. |
| `response_timeout` del cliente | 120 s | Tolera la elección y los reintentos del nodo. |
| Backoff del cliente | 0.2–5 s, máx. 8 intentos | Reintentos con el mismo `request_id`. |

Estos valores son de **detección y liveness**, no de seguridad. Un timeout no
prueba que el proceso antiguo murió ni que la escritura fue rechazada; solo
indica que la aplicación debe resolver por `request_id`. La seguridad del
contrato depende de la mayoría durable de MongoDB y de la dedup atómica, no de
que el timer sea “suficientemente grande”. Se documentan los falsos positivos
(creer que un miembro cayó cuando solo está lento) y los falsos negativos
(seguir esperando a un miembro que ya no volverá).

---

## 6. Integración con el Cluster Sync

### 6.1 Reemplazo de la sección crítica

En TP2:

```python
self._critical_section.execute(duration)
```

En TP3:

```python
result = self._store.apply(
    request_id=request_id,
    client_id=client_id,
    sequence=sequence,
    context={"sync_node": self.process_id, "sync_offset": offset},
)
```

No hay `sleep` artificial. La duración de la sección crítica es la latencia real
del Store (más los hooks de falla cuando se usan). El observador sigue midiendo
`BEGIN/END`; con el mutex, `max_active` debe ser 1 y `overlaps=0`.

### 6.2 Idempotencia en el nodo

El cliente puede reintentar el mismo `request_id` tras un timeout. El nodo debe:

- mantener `inflight: dict[request_id, Future]`;
- mantener `completed: dict[request_id, resultado]`;
- si llega un `request_id` completado, devolver el resultado cacheado sin volver
  a entrar a la cola;
- si está en vuelo, devolver el mismo `Future` (no crear otro pedido);
- si el intento falla y se libera la cola, permitir un nuevo intento del mismo
  `request_id` (ver §6.3).

Esto evita que un reintento del cliente cree un segundo `ACQUIRE` mientras el
primero sigue pendiente.

### 6.3 Re-adquisición en la cola B6

La cola del TP2 ignora un `ACQUIRE` si el `request_id` ya fue visto. Para TP3 se
ajusta:

- si `request_id` está en `seen` y **no** en `released`, es duplicado y se ignora;
- si está en `released`, se permite una nueva adquisición y se quita de `released`
  (el `RELEASE` anterior ya fue confirmado y ordenado antes del nuevo `ACQUIRE`
  en el log de Kafka).

Se probará con unitarias: reintento después de `RELEASE`, doble `RELEASE`, cola
vacía y re-adquisición. El verificador contará múltiples `ENTER` como reintentos
del mismo pedido, pero exigirá **un solo efecto** en `R.history`. El harness TP3
no debe asumir exactamente `2 × pedidos` mensajes Kafka: con reintentos puede
haber más `ACQUIRE`/`RELEASE`; se registra el número real y se verifican las
secuencias, no un total fijo.

### 6.4 Liberación en `finally`

El worker del TP2 no libera la cola si la sección crítica lanza una excepción. En
TP3 se corrige: si el pedido fue adquirido, se publica `RELEASE` en `finally`
(aunque el Store haya fallado), para no bloquear a los demás pedidos. Se registra
`RELEASE_ERROR` si el propio `RELEASE` falla. Si el nodo muere, sigue siendo F1 y
no se recupera (limitación declarada).

### 6.5 Reintentos del cliente

- `max_attempts` configurable (por defecto 8).
- Backoff exponencial con jitter (p. ej. 0.2, 0.4, 0.8, 1.6 s; máximo 5 s).
- Se reconecta al **mismo nodo** asignado (no se cambia de nodo durante la falla
  F2; si el nodo muere es F1, fuera de alcance).
- Cada intento registra `ATTEMPT` con `request_id`, `attempt`, `reason`.
- Al recibir `COMMITTED`, registra `COMMITTED` con `attempts`,
  `store_status`, `counter`, `version`, `duplicate`.
- Si se agotan los intentos, registra `GAVE_UP` y termina con error visible; el
  verificador lo clasifica como no aplicado o desconocido, nunca como confirmado.

### 6.6 Secuencia de estados por pedido

```
REQUEST
  → ACQUIRE (Kafka, posición en cola)
  → ENTER
  → STORE_ATTEMPT
      ├─ APPLIED    → STORE_RESULT(applied)    → RELEASE → COMMITTED
      ├─ DUPLICATE  → STORE_RESULT(duplicate)  → RELEASE → COMMITTED
      └─ UNKNOWN    → STORE_LOOKUP
                        ├─ FOUND    → RELEASE → COMMITTED
                        └─ NOT_FOUND→ STORE_ATTEMPT (nuevo intento)
  → EXIT
```

Si un `lookup` no puede resolver (sin primario/mayoría), el nodo espera y
reintenta hasta un deadline; luego libera y devuelve `ERROR/UNKNOWN`. El cliente
reintenta con el mismo `request_id`.

---

## 7. Familia de fallas F2

### 7.1 Por qué F2

- El Store es el componente nuevo y el que concentra la replicación.
- Permite distinguir de forma natural:
  - caída de un **secundario** (no hay elección; el servicio sigue con mayoría);
  - caída del **primario** (hay elección; ventana de indisponibilidad);
  - caída de **dos miembros** (no hay mayoría; el sistema debe bloquearse, no
    aceptar escrituras “a cualquier costo”).
- La familia F1 (nodo Sync) queda fuera de alcance; se explica su limitación
  (ver §13).

### 7.2 Los tres momentos

| Momento | Escenario | Método controlado | Qué se observa |
|---|---|---|---|
| **F2.1 — sin operación en curso** | a) matar un secundario; b) matar el primario | `docker kill --signal=SIGKILL` antes de liberar la carga (o en reposo). En b) se espera elección. | a) no hay elección; las escrituras siguen con mayoría. b) elección, nuevo primario, reconexión del driver. Sin pérdida porque no hay operaciones en vuelo. |
| **F2.2 — después de recibir el pedido, antes de la confirmación** | matar el primario con una escritura bloqueada | `configureFailPoint: failCommand` con `blockConnection:true` sobre `findAndModify`; la app registra `STORE_ATTEMPT`; el controlador mata el primario; se libera el bloqueo al morir la conexión. | Resultado desconocido: el cliente puede recibir timeout; el nodo consulta por `request_id`; si no está, reintenta; el efecto final es exactamente uno. |
| **F2.3 — durante la escritura o su propagación** | a) pausar/matar el primario en medio de una escritura; b) pausar un secundario durante la propagación | a) marcador `store_inflight` + `docker pause`, luego `docker unpause` + `docker kill` (o `docker kill` si la versión lo permite estando pausado); b) `docker pause` del secundario o failpoint de replicación mientras el primario sigue escribiendo. | a) escritura en vuelo, elección, resolución por `request_id`, sin doble efecto. b) el primario confirma con la otra mayoría; el secundario queda atrasado y converge al reintegrarse. |

### 7.3 Distinción primario vs secundario

- **Secundario caído:** el primario sigue siendo primario; `w:majority` se
  satisface con el primario + el otro secundario; no hay elección; el nodo caído
  se reintegra y alcanza el estado.
- **Primario caído:** los secundarios detectan la falta, eligen un nuevo primario
  (mayoría de votantes), el término (`term`/`electionId`) aumenta; el driver
  redescubre al primario; el antiguo primario se reintegra como secundario y se
  sincroniza. Se registran snapshots antes/después.
- **Dos caídos:** no hay mayoría; `w:majority` falla o expira. La aplicación no
  responde `COMMITTED`; se observa el bloqueo explícito. Al volver un miembro, se
  recupera y los reintentos resuelven.

El **término de elección** (`term`/`electionId`) y el commit point mayoritario
actúan como fencing del lado de MongoDB: un primario antiguo no puede confirmar
una escritura sin mayoría; si queda aislado, no avanza; al reintegrarse es
convertido en secundario y revierte las escrituras no confirmadas. No se permite
que una escritura “atrasada” del primario antiguo se confirme por encima del
nuevo primario. La aplicación, además, no confía en “soy el primario” del lado
del cliente: exige la confirmación `w:majority` y, ante duda, consulta por
`request_id` con `readConcern:"majority"`.

### 7.4 Hooks y pausas controladas

Se implementarán hooks de aplicación y del laboratorio, todos documentados:

| Hook | Dónde | Uso |
|---|---|---|
| `TP3_HOOK_BEFORE_STORE` | antes de llamar a `StoreClient.apply` | Pausar para matar el primario antes de la escritura; sirve para F2.1/encuadre. |
| `TP3_HOOK_AFTER_STORE_ACK` | después de que el Store confirma, antes de `RELEASE`/`COMMITTED` | Demostrar que una escritura ya majority-committed sobrevive a la caída posterior del primario. |
| `TP3_HOOK_STORE_INFLIGHT` | `CommandStartedListener` de pymongo | Marcar que un `findAndModify` fue enviado; el controlador pausa/mata el primario (F2.2/F2.3). |
| `failCommand` | mongod primario | Bloquear una escritura en el servidor para F2.2 (requiere `enableTestCommands=1`). |
| `stopReplProducer` / `docker pause` | secundario | Interrumpir la propagación para F2.3b; si el failpoint no está disponible, se usa `docker pause`. |
| `docker kill --signal=SIGKILL` | contenedor | Caída abrupta de proceso (no graceful). |
| `docker pause` | contenedor | Omisión temporal (proceso congelado); luego `kill` o `unpause`. |

Los hooks se activan por variable de entorno y archivo de control
(`TP3_HOOK_POINT`, `TP3_HOOK_MARKER`, `TP3_HOOK_RELEASE`). El harness espera el
marcador, inyecta la falla y escribe el archivo de liberación. En la ejecución
normal los hooks están desactivados y no agregan latencia.

### 7.5 Limitaciones de F1 (familia no elegida)

- Si un nodo Sync muere mientras es cabeza de la cola, su `ACQUIRE` queda en la
  cabeza de todas las réplicas y nadie avanza: el B6 del TP2 no tiene leases,
  timeouts de autorización ni fencing.
- Si muere después de escribir en el Store pero antes de `RELEASE`/`COMMITTED`,
  el cliente ve un resultado desconocido; el Store ya tiene el `request_id` y no
  duplicará el efecto si el cliente reintenta, pero la cola puede quedar
  bloqueada por el `ACQUIRE` huérfano.
- Para tolerar F1 haría falta una autorización con época/lease y fencing en el
  Store (o un log transaccional con recuperación), además de retirar el pedido
  huérfano de la cola. No se implementa en TP3; se explica como limitación y se
  demuestra, si hay tiempo, que el sistema se bloquea en lugar de violar la
  exclusión mutua.

---

## 8. Matriz de experimentos

### 8.1 Configuración base

- 5 clientes × 10 pedidos = **50 pedidos/run** (la spec permite 10–50).
- 5 nodos Sync, 1 observador, 3 mongod, Kafka dev.
- `think_time` bajo (0.1–0.3 s) para que la carga dure pocos segundos y las
  ventanas de falla sean fáciles de inyectar.
- 3 repeticiones por escenario, semillas `seed+repetición`, registradas en
  `meta.json`.
- Escritura por defecto C3 (`majority`, `j:true`, `readConcern majority`).

### 8.2 Escenarios

| ID | Escenario | Falla | Momento | Reps | Resultado esperado |
|---|---|---|---:|---:|---|
| E0 | `baseline-majority` | ninguna | — | 3 | 50/50 `COMMITTED`, `counter=50`, 0 duplicados, réplicas convergen. |
| E1 | `baseline-w1` | ninguna | — | 3 | 50/50, latencia menor; se usa para comparar, no como garantía. |
| E2 | `f2-1-secondary-idle` | kill secundario | sin operación | 3 | Sin elección; escrituras siguen con mayoría; el secundario converge al volver. |
| E3 | `f2-1-primary-idle` | kill primario | sin operación | 3 | Elección, nuevo primario, driver reconecta; 0 confirmados perdidos. |
| E4 | `f2-2-primary-inflight` | kill primario con escritura bloqueada | después de recibir, antes de confirmar | 3 | Timeout/unknown, `lookup` resuelve, exactamente 1 efecto, 0 confirmados perdidos. |
| E5 | `f2-3a-secondary-propagation` | pause/kill secundario | durante propagación | 3 | El primario confirma con mayoría; el secundario queda atrasado y converge. |
| E6 | `f2-3b-primary-midwrite` | pause + kill primario | durante escritura | 3 | Escritura en vuelo, elección, unknown resuelto, 1 efecto, 0 confirmados perdidos. |
| E7 | `quorum-loss` | stop 2 secundarios | sin mayoría | 3 | Las escrituras iniciadas durante la ventana sin quórum fallan/bloquean; **no hay `COMMITTED` nuevos**; los confirmados antes no se pierden; al volver un miembro se recupera; sin doble efecto. |
| E8 | `w1-primary-failure` | kill primario | después de confirmaciones w:1 | 3 | Comparar confirmados perdidos vs E3; reportar lo observado y la ventana teórica. |
| E9 (opcional) | `w1-forced-rollback` | failpoint de replicación + kill primario | ventana adversaria | 3 | Demostrar rollback de una escritura w:1 si el failpoint funciona; si no, se documenta como no reproducible. |

### 8.3 Orden de ejecución

1. Preflight de Mongo (3 miembros, primario, `rs.status`, `writeConcernMajorityJournalDefault`).
2. Preflight de Kafka/tópico (1 partición, RF/ISR).
3. E0/E1 baseline (3 reps cada uno; reset entre reps si hace falta).
4. E2/E3 (3 reps cada uno; reset del replica set entre reps para que el primario
   inicial sea determinista).
5. E4/E5/E6 (3 reps cada uno; hooks y failpoints).
6. E7 (3 reps; aceptar pedidos no completados, verificar bloqueo).
7. E8/E9 (3 reps; opcional).
8. Agregación, verificación y selección de evidencia.

Cada run tiene su propio `run_id`, tópico Kafka y directorio de salida. El
replica set se reinicia/resetea entre runs que requieren un primario conocido;
las snapshots se guardan antes de resetear.

---

## 9. Verificación y métricas

### 9.1 Clasificación por pedido

Para cada `request_id` (unión de pedidos de clientes e historial de R):

| Clase | Condición | Significado |
|---|---|---|
| `APPLIED_ONCE_CONFIRMED` | 1 entrada en history + `COMMITTED` al cliente | Correcto. |
| `APPLIED_ONCE_UNCONFIRMED` | 1 entrada + sin `COMMITTED` | Efecto aplicado, respuesta perdida/unknown; el verificador lo reporta, no lo oculta. |
| `CONFIRMED_BUT_MISSING` | 0 entradas + `COMMITTED` | **Violación del contrato** (pérdida de escritura confirmada). |
| `DUPLICATE_EFFECT` | >1 entrada en history | **Violación de deduplicación**. |
| `NOT_APPLIED` | 0 entradas + fallo terminal del cliente | Pedido no aplicado; aceptable solo en escenarios que permiten bloqueo (E7/E8). |
| `UNKNOWN` | sin entrada y sin estado terminal | Situación aún desconocida; el verificador la marca para revisión. |

También se compara:

- `counter == version == len(history)`;
- `history` contiene exactamente los `request_id` únicos;
- todos los `COMMITTED` del cliente tienen un `STORE_RESULT` exitoso previo;
- los `DUPLICATE` del Store tienen una entrada previa en `history`;
- no hay `COMMITTED` con `write_concern` distinto de `majority` salvo E1/E8/E9.

`COMMITTED` se cuenta por `request_id` único, no por línea de log: un reintento
puede recibir la respuesta cacheada (`CACHE_HIT`) sin un nuevo efecto. El nodo
registra `COMMITTED` una vez por efecto y `CACHE_HIT` para las respuestas
repetidas; el cliente registra un `COMMITTED` cuando finalmente recibe la
respuesta. El verificador cruza ambos.

### 9.2 Checks automáticos (V1–V9)

| ID | Check |
|---|---|
| V1 | Exclusión mutua del Sync: `max_active=1`, `overlaps=0`; `RELEASE` dentro de la ventana. |
| V2 | Todos los pedidos tienen exactamente un `COMMITTED` de cliente y uno de nodo (salvo escenarios que permiten fallo). |
| V3 | Cero efectos duplicados: cada `request_id` aparece ≤1 vez en `history`. |
| V4 | Contrato: todo `COMMITTED` tiene `STORE_RESULT` con `w=majority`, `j=true` y `lookup`/historial consistente. |
| V5 | Convergencia: los 3 miembros tienen el mismo `counter`, `version`, `history_count` y los mismos `request_id` tras la reintegración. |
| V6 | Quórum: durante la ventana con <2 miembros con datos no hay `COMMITTED` nuevos; los confirmados antes se conservan; con 2 hay progreso. |
| V7 | Elección: a lo sumo un `PRIMARY`; el `term`/`electionId` aumenta tras la caída del primario; el antiguo primario vuelve como `SECONDARY`. |
| V8 | Inyección: los logs/marcadores prueban que la falla ocurrió en el momento previsto (no solo “pasó algo”). |
| V9 | Comparación w:1 vs majority: tabla de latencia y confirmados perdidos; sin afirmar ausencia de pérdida por una sola corrida. |

### 9.3 Métricas

- **Latencia por pedido:** `REQUEST → COMMITTED` (incluye espera en cola y Store),
  mediana y p95; también `STORE_ATTEMPT → STORE_RESULT`.
- **Tiempo sin atender pedidos:** desde la falla hasta el primer `STORE_RESULT`
  exitoso posterior (o primer `COMMITTED`), por escenario.
- **Tiempo de recuperación:** falla → nuevo primario elegido y aceptando
  escrituras; y falla → los 3 miembros convergen.
- **Pedidos completados:** `COMMITTED` por cliente y total.
- **Reenvíos:** pedidos con >1 `ATTEMPT`; `STORE_ATTEMPT` >1; `DUPLICATE` del Store.
- **Repeticiones de efecto:** `history` con >1 entrada por `request_id`.
- **Confirmados que faltan:** `COMMITTED` del cliente sin entrada en el estado
  recuperado.
- **Convergencia:** tiempo hasta que los 3 miembros reportan el mismo estado.
- **Elección:** `term` antes/después, primario antes/después, duración.
- **Disponibilidad:** porcentaje de pedidos completados; ventanas de bloqueo.

### 9.4 Fuentes de datos

- `client-*.jsonl`: `REQUEST`, `ATTEMPT`, `COMMITTED`, `GAVE_UP`.
- `node-*.jsonl`: `REQUEST`, `ACQUIRE`, `ENTER`, `STORE_ATTEMPT`,
  `STORE_RESULT`, `STORE_LOOKUP`, `DUPLICATE`, `RELEASE`, `COMMITTED`, `ERROR`.
- `observer.jsonl`: `BEGIN`, `END`, `OVERLAP`, `SUMMARY`.
- `failures.jsonl`: comandos, timestamps, target, momento, primario/term.
- `snapshots/*.json`: `rs.status`, `rs.conf`, `hello`, `R` por miembro, oplog.
- `kafka_log.jsonl`: secuencia de `ACQUIRE`/`RELEASE` (evidencia del Sync).
- `docker logs` de los mongod: elección, recuperación, errores.
- `verification.json`, `summary.json`, `meta.json`.

### 9.5 Respuestas cortas para la discusión del seminario

| Pregunta del enunciado | Respuesta con B1 |
|---|---|
| ¿Cuándo se puede confirmar una operación? | Cuando el `find_one_and_update` vuelve OK con `w:"majority"`, `j:true` y la entrada está en `R.history`; no antes. |
| ¿Qué réplica puede responder una lectura? | La aplicación lee del primario con `readConcern:"majority"`; los secundarios pueden responder lecturas de inspección, pero pueden estar atrasados y no se usan para confirmar. |
| ¿Una escritura confirmada puede desaparecer? | Con `w:"majority"` + journal, no por una elección mientras haya mayoría; sí puede dejar de estar disponible si se pierde la mayoría (el sistema se bloquea). Con `w:1`, sí puede revertirse. |
| ¿Cómo distinguir pedido perdido de respuesta perdida? | Consultando `R.history` por `request_id` con `readConcern:"majority"` en el primario actual: si está, la respuesta se perdió; si no está, el pedido no se aplicó (o se revirtió) y se reintenta. |
| ¿Qué impide que un pedido repetido produzca dos efectos? | El filtro atómico `history.request_id != rid` en la misma actualización que hace `$inc`: el segundo intento no coincide y no incrementa. |
| ¿Quién está autorizado a escribir tras el cambio de líder? | El primario elegido por MongoDB en el término nuevo; el driver lo descubre y enruta allí. El primario antiguo no puede confirmar sin mayoría y, al volver, es secundario. |
| ¿Qué efecto tiene perder una réplica, el primario o la mayoría? | Una réplica: servicio continúa con mayoría; primario: elección y breve indisponibilidad; mayoría (2 de 3): no se puede confirmar, el sistema se bloquea explícitamente hasta recuperar quórum. |

---

## 10. Entregables y estructura propuesta

```
tp3/
├── README.md                     # arquitectura, contrato, reproducción, resultados
├── DECISIONES.md                 # decisiones D1..Dn (como TP2)
├── RELATORIO_TP3.md              # reporte con tablas y análisis
├── requirements.txt              # pymongo, confluent-kafka, PyYAML, pytest
├── Makefile                      # up, test, baseline, lab, verify, demo, down
├── docker/
│   ├── docker-compose.mongo.yml  # 3 mongod con host network
│   └── mongo-init.js             # rs.initiate, settings, documento R
├── src/
│   ├── common/                   # copiado/adaptado de tp2
│   ├── store/
│   │   ├── mongo_store.py        # apply/lookup/snapshot/topology
│   │   ├── hooks.py              # hooks de pausa/marcadores
│   │   └── models.py             # StoreResult, LookupResult
│   ├── sync_node/
│   │   ├── node.py               # sección crítica real + caché idempotente
│   │   ├── critical_section.py   # StoreCriticalSection
│   │   ├── client_server.py      # respuesta con metadatos del Store
│   │   └── kafka_sync.py         # cola B6 adaptada (re-adquisición)
│   ├── client/
│   │   └── client.py             # reintentos con el mismo request_id
│   ├── observer/
│   │   └── observer.py           # reutilizado
│   └── harness/
│       ├── run_experiment.py     # orquesta actores, Store, fallas
│       ├── failure_controller.py # docker kill/pause, snapshots, timeline
│       ├── verify_run.py         # V1–V9 + clasificación por pedido
│       ├── aggregate.py          # CSV + reporte agregado
│       └── scenarios/*.yaml      # E0..E9
├── scripts/
│   ├── up_mongo.sh
│   ├── reset_mongo.sh
│   ├── probe_store.py
│   ├── run_lab.sh
│   ├── demo.sh
│   └── collect_evidence.py
├── tests/
│   ├── unit/
│   └── integration/
├── evidencias/                   # runs seleccionados (logs, snapshots, verificación)
└── slides/
    ├── apresentacao.md
    ├── apresentacao.html / .pptx
    └── GUIA_APRESENTACAO.md
```

### 10.1 README

Debe incluir, como mínimo:

- arquitectura y separación Sync/Store;
- versiones exactas (MongoDB, pymongo, Kafka, Python);
- configuración del replica set y del tópico Kafka;
- contrato de `COMMITTED` y qué no garantiza;
- cómo se localiza el primario y qué pasa al escribir en un secundario;
- modelo de datos y deduplicación;
- familia F2, hooks y comandos de falla;
- matriz de escenarios y resultados;
- comandos de reproducción desde cero;
- limitaciones (F1, host, Byzantine, linearizabilidad, auth local);
- políticas de seguridad: sin credenciales en el repo; MongoDB local sin auth
  solo para el laboratorio.

### 10.2 Reporte

`RELATORIO_TP3.md` con:

- introducción y continuidad TP2→TP3;
- arquitectura y contrato;
- configuración de MongoDB y explicación de elección/oplog/write concern;
- resultados baseline;
- resultados de cada momento F2 (primario vs secundario);
- comparación w:1 vs majority;
- verificación y clasificación de pedidos;
- métricas (latencia, indisponibilidad, recuperación, convergencia);
- limitaciones y amenazas a la validez;
- conclusión y trabajo futuro.

### 10.3 Presentación

- 14–15 slides (sin contar referencias/logs), 25 minutos:
  1. título/equipo;
  2. TP2→TP3 y problema;
  3. arquitectura Sync/Store;
  4. Cluster Sync (Kafka) y su responsabilidad;
  5. MongoDB replica set (primario, secundarios, oplog);
  6. camino de escritura y dedup;
  7. contrato de `COMMITTED`;
  8. resultados desconocidos y `request_id`;
  9. familia F2 y hooks;
  10. matriz de experimentos;
  11. resultados baseline/F2.1;
  12. resultados F2.2/F2.3;
  13. quórum y w:1 vs majority;
  14. limitaciones/conclusiones;
  15. referencias.
- `GUIA_APRESENTACAO.md` con guion de 25 min, reparto entre integrantes y
  preguntas probables (sección 9 del enunciado) con respuestas cortas.
  Distribución: **4 min** arquitectura/contrato, **5 min** replicación,
  **8 min** demo, **3 min** resultados y **5 min** discusión.
- Demo de 8 min: baseline + kill del primario + verificación; si la demo en vivo
  falla, usar evidencia grabada del run seleccionado.

### 10.4 Evidencia seleccionada

Copiar a `tp3/evidencias/` un run representativo de:

- baseline majority;
- F2.1 secundario;
- F2.1 primario;
- F2.2 in-flight;
- F2.3a propagación;
- F2.3b mid-write;
- quorum loss;
- w:1 vs majority.

Cada carpeta con `meta.json`, `summary.json`, `verification.json`, logs de
clientes/nodos/observador, `failures.jsonl`, snapshots y un `README.md` breve.
No copiar credenciales ni volúmenes de datos.

---

## 11. Fases de ejecución

| Fase | Duración estimada | Entregable | Criterio de aceptación |
|---|---:|---|---|
| 0. Preflight Mongo | 0.5 día | compose, init, scripts, `probe_store.py` | 3 miembros, 1 primario, `rs.status` OK, escritura majority OK, secundario rechaza escritura. |
| 1. Store layer | 1 día | `mongo_store.py`, modelos, hooks, tests | Dedup atómica (secuencial y concurrente), lookup, snapshots, reintentos. |
| 2. Integración Sync | 1 día | nodo, cliente, cola adaptada, tests | 5 clientes/5 nodos contra Mongo; 50/50; sin doble efecto; reintentos resuelven. |
| 3. Harness y fallas | 1 día | `run_experiment.py`, `failure_controller.py`, escenarios, hooks | Baseline y F2.1 corren; snapshots y timeline se generan. |
| 4. Experimentos | 0.5–1 día | 3 reps de E0–E9 | Todos los runs con evidencia; sin violaciones inesperadas. |
| 5. Verificador/reporte | 1 día | V1–V9, agregación, `RELATORIO_TP3.md` | Clasificación completa; tablas y conclusiones. |
| 6. Presentación/repro | 0.5 día | README, slides, guía, evidencia | Reproducción desde limpio; 10–15 slides; sin credenciales. |

**Total estimado original:** ~5–6 días de trabajo efectivo. La matriz Docker
archivada completó E0–E9 con tres repeticiones; la matriz AWS sigue pendiente de
evidencia. El MVP listado originalmente (E0, E2, E3, E4, E6, E7) ya no describe
el alcance entregado.

---

## 12. Riesgos y mitigaciones

| Riesgo | Probabilidad | Impacto | Mitigación |
|---|---|---|---|
| La red host de Docker no permite que los 3 mongod se vean por `127.0.0.1:<puerto>` | Media | Alto | Probar en preflight; fallback: bridge network + nombres `mongo1..3` y ejecutar los nodos Sync en contenedores, o mapear `/etc/hosts` y publicar puertos. |
| La elección tarda más que el timeout del cliente | Media | Medio | `serverSelectionTimeoutMS=5s`, cliente 120s, reintentos con backoff; medir y documentar. |
| `failCommand`/`stopReplProducer` no disponibles o cambian | Media | Medio | Usar `docker pause`/`kill` como hook alternativo; documentar la limitación. |
| La ventana de escritura dura milisegundos y la falla no coincide | Alta | Medio | Hooks `STORE_INFLIGHT`, `failCommand` y `docker pause`; no confiar en sleeps ni en “matar a ojo”. |
| La pérdida de w:1 no se reproduce | Alta | Bajo | No afirmar ausencia; reportar ventana teórica y intentar failpoint solo como demostración opcional. |
| El documento `R` crece demasiado | Baja | Bajo | 250 entradas ≈ decenas de KB; límite 16 MB; documentar alternativa con colección `requests`. |
| El worker del Sync queda bloqueado por un Store lento | Media | Medio | Deadline de reintentos, liberación en `finally`, cliente con timeout; escenario de quórum loss lo evidencia. |
| Reintento del cliente crea un segundo `ACQUIRE` | Media | Alto | Caché `inflight/completed` en el nodo; re-adquisición solo tras `RELEASE`; tests. |
| Kafka dev es un solo broker | Alta | Bajo | El TP3 local estudia fallas del Store, no de Kafka; la topología AWS tiene 3 brokers, pero su matriz TP3 no está archivada. |
| Memoria insuficiente | Baja | Medio | `--wiredTigerCacheSizeGB 0.25`, 5 clientes, 10 pedidos, runs secuenciales. |
| El verificador TP2 asume un `ENTER` por pedido | Alta | Medio | Verificador TP3 propio: múltiples `ENTER` permitidos como reintentos, pero un solo efecto en `history`. |
| Credenciales en el repo | Baja | Alto | MongoDB local sin auth; URI por env; `.gitignore` para datos/keys; revisión final. |

---

## 13. Limitaciones declaradas

1. **No hay fallas bizantinas.** Solo caída/omisión de procesos.
2. **No se demuestra tolerancia a la pérdida del host.** Los 3 mongod comparten
   host; `docker kill` prueba falla de proceso, no de máquina. La spec lo permite
   explícitamente para fallas de procesos.
3. **No se implementa F1.** Si un nodo Sync muere en la sección crítica, la cola
   B6 puede bloquearse; no hay leases/fencing/recuperación de la cabeza huérfana.
   Se documenta y, si se desea, se demuestra el bloqueo seguro.
4. **No se afirma linearizabilidad formal.** El contrato es: escritura única
   majority + lectura majority en el primario; las lecturas de secundarios pueden
   estar atrasadas. No se prueba un modelo formal ante particiones.
5. **El Store es didáctico:** un solo documento `R` con historial. Para producción
   se necesitaría una colección de pedidos con índice único y transacción, o
   bucketing, además de auth/TLS.
6. **Kafka local es un solo broker.** El Sync local no tolera la caída de Kafka;
   las fallas estudiadas son del Store. Hay tres brokers disponibles en la
   topología AWS, pero la matriz TP3 en esas VMs aún no está respaldada por
   evidencia archivada.
7. **`w:majority` no es “todos”.** Tolera 1 de 3; con 2 caídos no hay mayoría y
   el sistema se bloquea a propósito.
8. **La pérdida de w:1 puede no observarse en un run.** Se explica la ventana y
   no se concluye seguridad a partir de una prueba negativa.

---

## 14. Criterios de aceptación y estado

- [x] 5 clientes y 5 nodos Sync en los runs archivados.
- [x] 3 mongod con datos, replica set `rs0`, 1 primario y 2 secundarios.
- [x] 50 pedidos/run (10 por cliente), `request_id` único y reenvíos con el mismo ID.
- [x] `COMMITTED` solo después de `w:majority` + `j:true` y entrada en `history`.
- [x] Dedup atómica: 0 `DUPLICATE_EFFECT` en los runs archivados.
- [x] 3 repeticiones de E0–E9 en Docker local.
- [x] F2.1, F2.2 y F2.3 implementados y cubiertos en la matriz local.
- [x] Snapshots, clasificador por pedido y métricas de latencia/recuperación.
- [x] Evidencia local seleccionada en `tp3/evidencias/`.
- [x] README, reporte y slides TP3 disponibles.
- [x] Limitaciones de host, F1, fallas bizantinas y linearizabilidad documentadas.
- [ ] Matriz E0–E9 en AWS con evidencia compacta en `tp3/evidencias/aws-vm/`.

Los checks se refieren a los entregables locales existentes. El último punto es
pendiente y no debe inferirse a partir de que Prometheus/Grafana estén `UP`.

---

## 15. Decisiones implementadas

1. **Trilha:** B1 — MongoDB replica set.
2. **Familia:** F2 — fallas del Cluster Store.
3. **Entorno de pruebas archivadas:** Docker local; telemetría AWS verificada
   por separado, sin matriz AWS confirmada.
4. **Idioma de los entregables:** pt-BR.
5. **Alcance:** escenarios completos E0–E9, tres repeticiones por escenario.
6. **`w:1`:** comparación E1/E8 y pérdida forzada E9.
7. **Carga:** 5 clientes × 10 pedidos = 50 pedidos por run.

---

## 16. Escalado de VMs (análisis de diseño)

> Esta sección conserva el análisis de escalado original; no describe el
> despliegue actual. El laboratorio AWS reutiliza las VMs de Kafka y co-localiza
> un `mongod` en cada broker. Es una decisión de reutilización de recursos, no
> una recomendación para producción ni una ejecución de la matriz ya acreditada.

### 16.1 “Aumentar VMs” puede significar cuatro cosas distintas

| Opción | Qué se aumenta | Cambia el quórum | Beneficio principal | Costo |
|---|---|---|---|---|
| **A. 3 VMs, 1 mongod por VM** | Dominios de falla, no el número de miembros | No: N=3, mayoría 2 | Permite afirmar tolerancia a la caída de **un host/VM**, no solo de un proceso. | Medio |
| **B. 5 VMs, 5 miembros** | Miembros del replica set | Sí: N=5, mayoría 3 | Tolera 2 fallas; quórum más rico. | Alto |
| **C. Más VMs para Kafka/Sync/clientes** | Capacidad/realismo del Sync o de la carga | No (Kafka tiene su propio quórum) | Menos contención de CPU, red real, escala. | Medio-alto |
| **D. Más VMs de monitoreo** | Observabilidad | No | Métricas de réplica, elecciones, lag de oplog. | Bajo |

La opción **A** es la que más mejora el TP3 con menor costo: no cambia el
contrato ni la matriz de experimentos, pero elimina la limitación “los 3 mongod
están en el mismo host”. La opción **B** es un proyecto distinto en alcance: hay
que rehacer la matriz de fallas y el análisis de mayoría.

### 16.2 Aritmética de quórum

| Miembros con datos (N) | Mayoría | Fallas toleradas sin perder escrituras | Confirmación `w:majority` |
|---:|---:|---:|---|
| 3 | 2 | 1 | primario + 1 secundario |
| 4 | 3 | 1 | primario + 2 secundarios; no mejora frente a 3 |
| 5 | 3 | 2 | primario + 2 secundarios |
| 7 | 4 | 3 | primario + 3 secundarios; sobredimensionado para el TP |

- Con N=3, `w:majority` espera **2** miembros; con N=5, espera **3**. El código
  usa `WriteConcern(w="majority")`, que es agnóstico a N; el README, el reporte
  y el verificador deben calcular la mayoría a partir de `rs.status()` y no
  hardcodear “2 de 3”.
- Con N=5, detener **2** secundarios ya no es pérdida de quórum: todavía quedan
  3 miembros (primario + 1 secundario + ¿?); para el escenario E7 hay que detener
  **3** miembros, no 2. La matriz de experimentos cambia.
- Un número par (N=4) no aporta tolerancia extra y puede empatar votos; MongoDB
  recomienda número impar. No se usará N=4.

### 16.3 Impacto en el contrato y en los experimentos

| Aspecto | N=3 (base) | N=5 (extensión) |
|---|---|---|
| Contrato `COMMITTED` | mayoría 2/3 | mayoría 3/5 |
| Falla de 1 miembro | tolerada | tolerada |
| Falla de 2 miembros | **sin quórum** | tolerada |
| Falla de 3 miembros | sin quórum | **sin quórum** |
| E7 “quorum loss” | detener 2 | detener 3 |
| Latencia de escritura | 1 ACK de secundario | 2 ACKs de secundarios |
| Costo de almacenamiento | 3 copias | 5 copias |
| Runs/evidencia | 3 reps de E0–E7 | más escenarios y más VMs |
| Valor didáctico | cubre el enunciado | muestra “minoría vs mayoría” con más detalle |

Con N=5 el discurso “perder una réplica, el primario o la mayoría” gana matices:
perder 2 réplicas es una **minoría** (sigue habiendo mayoría 3), perder 3 es la
mayoría. Pero eso exige más runs y más análisis; no es necesario para aprobar.

### 16.4 Impacto operativo si se usan VMs

Si se elige la opción A (3 VMs para MongoDB):

1. **Terraform:** agregar `aws_instance.mongodb` con `count = 3`, un security
   group propio y outputs con las IPs privadas. No reutilizar las VMs de Kafka:
   si una VM de Kafka también aloja un mongod, una falla de Kafka se convierte en
   falla del Store y contamina F2.
2. **Ansible:** rol `mongodb` que instale MongoDB 8.0, configure
   `replication.replSetName=rs0`, `net.bindIp=<IP_PRIVADA>,127.0.0.1`, keyfile de
   autenticación, systemd y el `rs.initiate` con las IPs privadas. Crear un
   usuario de aplicación; las credenciales van por Ansible Vault/env, nunca al
   repo.
3. **Security group:** 27017 solo desde el SG de MongoDB y el SG de la VM que
   ejecuta el harness (monitor/app); SSH solo desde la IP del administrador. No
   abrir 27017 a `0.0.0.0/0`.
4. **Harness:** el mismo código; solo cambia `TP3_MONGO_URI` a las IPs privadas.
   El harness puede correr en la VM `monitor` existente (ya tiene Python y acceso
   a la VPC). Los 5 nodos Sync y 5 clientes caben allí; el Store queda en 3 VMs
   separadas.
5. **Fallas:** en vez de `docker kill`, usar `systemctl stop mongod`,
   `kill -9` o `aws ec2 stop-instances`; para una caída abrupta, `kill -9` o
   apagar la VM. Para una partición, usar security group/iptables; es más
   realista, pero más complejo. Snapshots vía PyMongo a las IPs privadas.
6. **Evidencia:** `rs.status()`, `R` por miembro, logs de systemd/mongod,
   `mongodb_exporter` opcional en Prometheus/Grafana.
7. **Costo:** 3 VMs adicionales (por ejemplo `t3.medium`) por unas horas; el
   costo monetario es bajo frente al costo de tiempo. Verificar precios actuales
   y apagar/destruir al terminar. Para reproducibilidad, usar on-demand; spot
   ahorra pero puede interrumpir el experimento.
8. **Tiempo:** +1–2 días sobre el plan local (Terraform/Ansible, auth, harness
   remoto, fallas, evidencia). Para N=5: +2–3 días y más runs.

### 16.5 Qué NO conviene

- **No** aumentar a 5 miembros solo por “más VMs = más nota”. El rubric premia
  corrección, análisis de fallas y reproducibilidad, no el número de máquinas.
  Con N=5 hay que rehacer E7 y el contrato; el riesgo de dispersarse es mayor.
- **No** agregar brokers Kafka para TP3: el foco es el Store. El Sync ya funciona
  con 3 brokers (RF=3/ISR=2) y el TP2 ya demostró su tolerancia. Más brokers
  agregan latencia y costo sin mejorar el Store.
- Para un despliegue aislado/producción, **evitar** MongoDB en las mismas VMs
  que Kafka: se acoplan los dominios de falla. El laboratorio actual sí
  co-localiza servicios para reutilizar las VMs existentes; esta limitación debe
  tenerse presente al interpretar fallas.
- **No** usar N=4: no aporta tolerancia extra.
- **No** ejecutar solo en AWS: la reproducibilidad local debe quedar; el
  evaluador puede no tener credenciales. Local primero, AWS como evidencia
  complementaria.

### 16.6 Recomendación

1. **Evidencia reproducible:** mantener la matriz local con 3 mongod en Docker;
   los 30 runs archivados son la referencia disponible.
2. **Topología actual:** las VMs AWS existentes tienen Kafka+MongoDB en tres
   nodos y un monitor. Se verificó la telemetría, pero falta ejecutar y archivar
   la matriz AWS antes de atribuirle resultados.
3. **Mejora de aislamiento:** si el objetivo es probar fallas de host, separar
   MongoDB en 3 VMs propias con N=3; así se evitan dominios de falla compartidos.
4. **Extensión N=5:** solo si se quiere demostrar tolerancia a dos fallas,
   actualizando contrato a 3/5 y E7 a “detener 3”.

---

## Apéndice A — Comandos actuales de reproducción local

```bash
# Ejecutar desde la raíz del repositorio
python3 -m venv .venv
.venv/bin/pip install -r tp3/requirements.txt
docker compose -f tp3/docker/docker-compose.kafka-dev.yml up -d
tp3/scripts/up_mongo.sh
.venv/bin/python tp3/scripts/init_mongo.py
.venv/bin/python -m pytest tp3/tests -q

# Preflight, smoke y matriz E0–E9 (3 repeticiones)
.venv/bin/python tp3/src/harness/run_experiment.py \
  --scenario tp3/src/harness/scenarios/E0-baseline-majority.yaml --preflight
tp3/scripts/run_scenario.sh dev-smoke 1
tp3/scripts/run_matrix.sh

# Resultados compactos y probe de idempotencia
.venv/bin/python tp3/scripts/render_results.py
.venv/bin/python tp3/scripts/package_evidence.py
PYTHONPATH=tp3/src .venv/bin/python tp3/scripts/store_fault_probe.py
```

## Apéndice B — Mapeo a los criterios de evaluación

| Criterio (peso) | Dónde se cubre |
|---|---|
| Replicación y contrato (30%) | §3–§5, V3–V5, snapshots, comparación w:1/majority. |
| Familia de fallas (25%) | §7–§8, E2–E7, hooks, análisis primario/secundario/quórum. |
| Dominio de la tecnología (20%) | Elección, oplog, write/read concern, journal, driver, `NotWritablePrimary`, resultados desconocidos. |
| Reproducibilidad y verificación (15%) | Scripts, requirements fijados, verificador, evidencia y ausencia de credenciales. |
| Presentación (10%) | 14–15 slides, guía de 25 min, demo y preguntas. |

## Apéndice C — Referencias a consultar durante la implementación

- MongoDB Replication: <https://www.mongodb.com/docs/manual/replication/>
- MongoDB Replica Set Elections: <https://www.mongodb.com/docs/manual/core/replica-set-elections/>
- Write Concern: <https://www.mongodb.com/docs/manual/reference/write-concern/>
- Read Concern: <https://www.mongodb.com/docs/manual/reference/read-concern/>
- PyMongo documentation: <https://pymongo.readthedocs.io/>
- Enunciado TP3 y referencias [1]–[9] de la sección 9.
