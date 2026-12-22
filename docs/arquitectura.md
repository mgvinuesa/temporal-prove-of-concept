# Manual de arquitectura

Qué está montado en la POC, cómo se comunican las piezas y por qué está diseñado así.
Para arrancarla y usarla, ver el [manual de uso](uso.md); para tocar el código, la
[guía de desarrollo](desarrollo.md).

## 1. Objetivo

Demostrar en una máquina local cómo Temporal resuelve los problemas típicos de orquestar
agentes de IA:

- **Fallos transitorios** de un modelo (429, cuota) → reintentos con backoff.
- **Agentes colgados o workers que mueren** → timeouts y heartbeats; el trabajo se reanuda.
- **Errores definitivos** (petición inválida, login caducado) → sin reintentos, con alternativa.
- **Procesos largos con personas en medio** → esperas de horas o días sin consumir recursos.
- **Efectos laterales a medias** → compensaciones (patrón Saga).
- **Visibilidad** → estado consultable en cualquier momento e historial completo en la UI.

Hay tres workflows, cada uno centrado en un grupo de estos problemas:

| Workflow | Qué demuestra | Agentes |
|---|---|---|
| `AgentPipelineWorkflow` | reintentos, timeouts, heartbeat con checkpoint, fallback, bucle de revisión, aprobación por signal, Saga | simulados |
| `MultiCliWorkflow` | llamadas reales a LLM, ejecución en paralelo con fallos parciales, cadena de fallback entre proveedores | Claude Code, Codex y Copilot por CLI |
| `ContentReviewWorkflow` | revisión humana en un **sistema externo** (webhook saliente + callback entrante por Update) | simulado o un CLI real |

## 2. Procesos y comunicación

```mermaid
flowchart LR
    subgraph local["Máquina local"]
        L["Lanzador<br/>poc.run"]
        S[("Servidor Temporal<br/>:7233 gRPC · :8233 UI")]
        W["Worker<br/>poc.worker"]
        G["Gateway de callbacks<br/>:8001"]
        P["Portal de revisión<br/>:8000"]
        CLI["CLI claude / codex / copilot"]
        FS[("out/ · agent_work/<br/>review_portal.json")]
    end
    H(("Revisor<br/>navegador"))
    U(("Usuario<br/>navegador"))

    L -- "start / query / signal / cancel" --> S
    W -- "long polling de tareas<br/>cola 'agents'" --> S
    W -- "subproceso" --> CLI
    W -- "webhook firmado" --> P
    W --> FS
    P --> FS
    H -- "HTTP" --> P
    P -- "callback firmado" --> G
    G -- "Update submit_review" --> S
    U -- "UI web" --> S
```

| Proceso | Comando | Puerto | Responsabilidad |
|---|---|---|---|
| Servidor Temporal | `temporal server start-dev` | 7233 (gRPC), 8233 (UI) | Guarda el historial de cada workflow, reparte tareas, aplica timeouts y reintentos. **No ejecuta código de la POC.** |
| Worker | `python -m poc.worker` | — (cliente) | Ejecuta el código de workflows y activities. Se puede matar y relanzar en cualquier momento. |
| Lanzador | `python -m poc.run` | — (cliente) | Inicia escenarios, sigue su estado con queries, envía signals y cancelaciones. |
| Portal de revisión | `python -m poc.review.services portal` | 8000 | Simula un sistema **externo**: no importa nada de Temporal, solo habla HTTP. |
| Gateway de callbacks | `python -m poc.review.services gateway` | 8001 | Único punto de entrada desde fuera hacia Temporal: traduce el callback HTTP a un Update. |

Puntos clave:

- **El servidor no llama al worker**: el worker hace *long polling* a una cola de tareas
  (`agents` por defecto). Por eso puede estar caído sin que se pierda nada: las tareas esperan
  en la cola hasta que vuelva.
- **El worker no expone puertos**. Todo lo que entra al workflow pasa por el servidor
  (signals, queries, updates, cancelaciones).
- **El portal no sabe que existe Temporal**: recibe un webhook con una `callback_url` y llama a
  esa URL cuando el revisor decide. Podría ser cualquier herramienta externa (Jira, un CMS, un
  formulario de terceros).

## 3. Conceptos de Temporal aplicados

### Workflow y activity

| | Workflow | Activity |
|---|---|---|
| Qué es | La orquestación: decide qué se hace y en qué orden | Un paso con efectos: LLM, red, ficheros, subprocesos |
| Restricción | **Determinista**: mismas entradas e historial → mismas decisiones | Ninguna: puede hacer cualquier E/S |
| Si el worker muere | Se reconstruye en otro worker **reproduciendo el historial** (replay) | Se reintenta según su política; puede reanudar desde su último heartbeat |
| En la POC | `pipeline_workflow.py`, `cli_workflow.py`, `review/workflow.py` | `agents.py`, `cli_agents.py`, `review/activities.py` |

Consecuencias del determinismo en el código de workflow:

- La hora se obtiene con `workflow.now()` (hora del historial), nunca con `datetime.now()`.
  Por eso las horas de los eventos están en UTC.
- Las esperas usan `workflow.wait_condition(..., timeout=...)`, que el servidor registra como
  temporizador durable.
- Los módulos con efectos se importan dentro de `workflow.unsafe.imports_passed_through()` para
  que el sandbox de workflows no los recargue en cada ejecución.

### Durabilidad: qué pasa si se cae cada pieza

| Se cae… | Qué ocurre | Al volver |
|---|---|---|
| El worker | Las activities en curso dejan de enviar heartbeat; el servidor las da por perdidas al vencer `heartbeat_timeout`. Las queries no responden. | Otro worker (o el mismo relanzado) reconstruye el workflow por replay y reintenta la activity. Si guardó checkpoint en el heartbeat, reanuda desde ahí (escenario `crash`). |
| El lanzador | Nada: solo observaba. | `poc.run watch <id>` se vuelve a enganchar. |
| El portal | El webhook falla con `PortalUnavailable` y se reintenta con backoff hasta 10 min. | La siguiente entrega llega; el portal crea la revisión una sola vez. |
| El gateway | El portal no puede entregar la decisión; el revisor ve el error y la revisión sigue pendiente. | El revisor vuelve a decidir. |
| El servidor | Todo se detiene. | Con el servidor **en memoria** (modo por defecto de la POC) se pierden los workflows. Con `--db-filename` persisten. |

### Formas de interactuar con un workflow en marcha

| Mecanismo | Sentido | Respuesta | Uso en la POC |
|---|---|---|---|
| **Query** `get_state` | lectura | síncrona, sin tocar el historial | el lanzador la consulta cada 1,5 s; también desde la UI |
| **Signal** `approve` / `reject` | escritura | ninguna (fire-and-forget) | aprobación humana del escenario `human` |
| **Update** `submit_review` | escritura | síncrona, con validador previo | decisión del portal en `ContentReviewWorkflow` |
| **Cancelación** | escritura | — | `poc.run cancel`; el pipeline compensa antes de terminar |

## 4. Los tres workflows

### 4.1 `AgentPipelineWorkflow` (agentes simulados)

```mermaid
flowchart TD
    A[reserve_budget] --> B1[researcher-web] & B2[researcher-docs] & B3[researcher-code]
    B1 & B2 & B3 --> C{writer}
    C -- "error no reintentable" --> C2[fallback_writer]
    C -- OK --> D[reviewer]
    C2 --> D
    D -- "CHANGES (máx. 3 rondas)" --> C
    D -- APPROVED --> E{¿require_approval?}
    E -- sí --> F["waiting_approval<br/>signal approve / reject<br/>timeout 120 s"]
    E -- no --> G[publish]
    F -- approve --> G
    G --> H[notify] --> I([completed])
    F -- "reject / timeout" --> X
    X["compensaciones en orden inverso<br/>unpublish → release_budget"] --> Y([failed / cancelled])
```

- **Investigación en paralelo** con `asyncio.gather`: cada investigador tiene su propia política
  de reintentos; si uno reintenta, los demás no se repiten (su resultado ya está en el historial).
- **Fallback del escritor**: si `writer_agent` falla con un error marcado `non_retryable`, el
  workflow llama a `fallback_writer_agent`. Si el error es reintentable y agota intentos, no hay
  fallback: el pipeline falla y compensa.
- **Saga**: cada efecto lateral apunta su compensación en una lista (`release_budget` tras
  reservar, `unpublish` tras publicar). Ante **cualquier** excepción o una cancelación, se
  ejecutan en orden inverso. Si una compensación falla, se registra y se sigue con las demás.
- **Cancelación**: `asyncio.CancelledError` no hereda de `Exception`, así que se captura aparte
  para que cancelar también compense.
- **Checkpoint con heartbeat** (escenario `crash`): la activity envía el progreso como detalle
  del heartbeat (`activity.heartbeat(i)`); en el siguiente intento lo lee de
  `activity.info().heartbeat_details` y continúa desde ahí.

### 4.2 `MultiCliWorkflow` (agentes reales)

```mermaid
flowchart LR
    Q[pregunta] --> O1[claude] & O2[codex] & O3[copilot]
    O1 & O2 & O3 --> J{"¿al menos<br/>una respuesta?"}
    J -- no --> F([failed])
    J -- sí --> S1[síntesis: claude]
    S1 -- falla --> S2[síntesis: codex]
    S2 -- falla --> S3[síntesis: copilot]
    S1 & S2 & S3 -- OK --> C([completed])
    S3 -- falla --> F
```

- Una única activity genérica, `run_cli_agent`, lanza el CLI como subproceso.
- **Fallos parciales tolerados**: un proveedor que falla tras sus reintentos devuelve `None` y
  el workflow sigue con los demás.
- **Heartbeat cada 5 s mientras el subproceso corre**: si el worker muere, el servidor lo detecta
  en 30 s y reprograma la llamada; si Temporal cancela la activity, el bloque `finally` mata el
  subproceso para no dejar procesos huérfanos.
- **Seguridad**: los CLI se lanzan en un directorio temporal dentro de `agent_work/`, sin flags que
  concedan permisos de herramientas (Codex con `--sandbox read-only`). Solo producen texto.

### 4.3 `ContentReviewWorkflow` (revisión humana externa)

```mermaid
sequenceDiagram
    participant WF as ContentReviewWorkflow
    participant P as Portal :8000
    actor R as Revisor
    participant G as Gateway :8001

    loop cada ronda (máx. 3)
        WF->>WF: draft_content (con el feedback acumulado)
        WF->>P: POST /api/reviews (firmado, Idempotency-Key = review_id)
        Note over WF,P: si el portal no responde, reintento 2 s → 30 s durante 10 min
        P-->>WF: 201 created (o "duplicate" en un reintento)
        WF->>WF: wait_condition(decisión, timeout)
        R->>P: Aprobar / Pedir cambios / Rechazar
        P->>G: POST /callbacks/review (firmado)
        G->>WF: Update submit_review
        alt validador rechaza (ronda antigua, sin comentario…)
            WF-->>G: error
            G-->>P: 409 → el portal no guarda la decisión
        else aceptada
            WF-->>G: "Decisión registrada"
            G-->>P: 200 → el portal guarda la decisión
        end
    end
    Note over WF: approved → publish · rejected → ReviewRejected<br/>changes_requested → otra ronda · sin decisión → close_review + ReviewTimeout
```

Decisiones de diseño:

- **La aprobación no ocurre en Temporal**. Ni en su UI ni en su CLI: el revisor trabaja en una
  herramienta externa, que es lo habitual en un proceso real.
- **Update en vez de signal**. El validador rechaza sin escribir en el historial las decisiones de
  rondas antiguas, duplicadas, desconocidas o "pedir cambios" sin comentario. El portal recibe el
  error en el momento (409) y no guarda una decisión que el workflow no aceptó. Con una signal el
  portal recibiría un OK aunque el workflow la ignorase.
- **El portal solo guarda la decisión si el callback devuelve 200**. Así el portal y el workflow
  nunca discrepan.
- **Webhook idempotente**: `review_id = <workflow_id>-r<ronda>` viaja en el cuerpo y en la cabecera
  `Idempotency-Key`. Si Temporal reintenta la entrega, el portal no duplica la revisión (solo
  incrementa el contador `deliveries`).
- **Reintentos de entrega separados de la espera humana**. El envío es una activity con su propio
  backoff; la espera es un `wait_condition` con otro timeout. Un portal caído no consume el plazo
  del revisor y un revisor lento no provoca reenvíos.
- **Cierre en timeout**: si nadie decide a tiempo, el workflow llama a `close_review` para que el
  portal marque la revisión como `closed` y nadie pueda aprobarla tarde.
- **El gateway es el único componente con credenciales de Temporal**. El portal no necesita
  conocer el servidor, solo una URL de callback.

## 5. Políticas de reintento y timeouts

Todas las opciones se definen como constantes al principio de cada módulo de workflow.

| Activity | Definida en | `start_to_close` | `heartbeat` | Reintentos | No reintentables |
|---|---|---|---|---|---|
| Investigadores, escritor, revisor (simulados) | `LLM_OPTS` en `pipeline_workflow.py` | 60 s | 5 s | backoff 1 → 2 → 4 → 8 s (tope 10 s), 5 intentos | `InvalidPrompt` |
| `reserve_budget`, `publish`, `notify`, compensaciones | `SIDE_EFFECT_OPTS` | 30 s | 5 s | por defecto (1 s ×2, tope 100 s), 3 intentos | `InvalidPrompt` |
| `run_cli_agent` (opiniones y síntesis) | `CLI_OPTS` en `cli_workflow.py` | 5 min | 30 s | backoff 5 → 10 s (tope 30 s), 3 intentos | `AuthError`, `CliMissing` |
| `draft_content` (simulado) | `WRITE_OPTS` en `review/workflow.py` | 60 s | — | 3 intentos | — |
| `run_cli_agent` como redactor | `CLI_WRITE_OPTS` | 5 min | 30 s | 2 intentos | `AuthError`, `CliMissing` |
| `send_review_webhook` | `WEBHOOK_OPTS` | 30 s | — | backoff 2 → 4 → 8 s (tope 30 s), **sin límite de intentos** dentro de `schedule_to_close` = 10 min | `PortalRejected` |
| `close_review` | `CLOSE_OPTS` | 30 s | — | 3 intentos | — |
| `publish` (revisión) | `PUBLISH_OPTS` | 30 s | 5 s | 3 intentos | — |

Esperas humanas (temporizadores del workflow, no activities):

| Espera | Por defecto | Al vencer |
|---|---|---|
| Aprobación por signal (`PipelineInput.approval_timeout_s`) | 120 s | se trata como rechazo → compensa |
| Decisión en el portal (`ReviewInput.review_timeout_s`) | 600 s (30 s en `review-timeout`) | `close_review` → falla con `ReviewTimeout` |

## 6. Clasificación de errores

Las activities lanzan `ApplicationError` con un `type` de `poc.models.ErrorType`. El tipo decide
si Temporal reintenta y cómo reacciona el workflow.

| Tipo | Lo lanza | Cuándo | ¿Reintenta? | Reacción del workflow |
|---|---|---|---|---|
| `RateLimited` | agentes simulados, `run_cli_agent` | 429, cuota, *overloaded* | sí | — (lo absorben los reintentos) |
| `InvalidPrompt` | agentes simulados | fallo `fatal` inyectado | no | el escritor pasa a `fallback_writer`; en otros pasos, Saga |
| `AuthError` | `run_cli_agent` | login caducado, 401/403 | no | el proveedor se marca como fallido; la síntesis pasa al siguiente |
| `CliMissing` | `run_cli_agent` | CLI no instalado o proveedor desconocido | no | igual que `AuthError` |
| `CliError` | `run_cli_agent` | otro código de salida ≠ 0 o salida vacía | sí | tras agotar intentos, igual que `AuthError` |
| `PortalUnavailable` | activities de revisión | error de red o HTTP 5xx | sí | — |
| `PortalRejected` | activities de revisión | HTTP 4xx | no | el workflow falla |

`run_cli_agent` clasifica por el final de la salida del CLI (400 caracteres) con dos expresiones
regulares: `AUTH_RE` y `RATE_RE` en `cli_agents.py`.

Los workflows terminan en fallo con estos tipos propios (siempre `non_retryable`):

| Workflow | Tipo / mensaje | Causa |
|---|---|---|
| `AgentPipelineWorkflow` | `Pipeline fallido: <causa>` | cualquier error tras compensar |
| `MultiCliWorkflow` | `Ningún agente respondió` / `Ningún proveedor pudo sintetizar` | todos fallaron |
| `ContentReviewWorkflow` | `ReviewRejected`, `ReviewTimeout`, `MaxRounds` | rechazo, sin decisión, demasiadas rondas |

En todos los casos el error final lleva `self.state` como detalle, así el lanzador puede mostrar
los eventos aunque el worker ya no responda a queries.

## 7. Modelo de estado

Los tres workflows heredan de `EventLog` (`poc/workflow_state.py`), que mantiene un diccionario
`self.state` con:

- `step`: paso actual (`research`, `waiting_approval`, `compensating`, `completed`…).
- `events`: lista de líneas `HH:MM:SS mensaje` con la hora del workflow (UTC).
- Campos propios de cada workflow:

| Workflow | Campos extra |
|---|---|
| `AgentPipelineWorkflow` | `draft`, `review_round`, `approval` |
| `MultiCliWorkflow` | `agents` (estado por `proveedor/rol`), `synthesis_by` |
| `ContentReviewWorkflow` | `round`, `pending_review`, `review_url`, `reviews`, `draft` |

Este estado no se guarda en ninguna base de datos: vive en memoria del worker y se **reconstruye
por replay** del historial cada vez que hace falta. La query `get_state` lo devuelve tal cual.

## 8. Seguridad

| Aspecto | Qué hace la POC | Qué faltaría en producción |
|---|---|---|
| Webhooks | HMAC-SHA256 del cuerpo exacto en `X-Signature: sha256=<hex>`, comparado en tiempo constante, en ambos sentidos | Secreto en un gestor de secretos (el valor por defecto `dev-secret-solo-para-la-poc` es solo para local), rotación, sello de tiempo para evitar *replay* |
| Callback URL | El portal llama a la URL que viene en el webhook firmado | Lista blanca de destinos para evitar SSRF |
| CLI de agentes | Directorio temporal, sin permisos de herramientas, Codex en sandbox de solo lectura | Contenedor aislado, sin red salvo la del proveedor, límites de CPU y memoria |
| Temporal | Servidor de desarrollo sin autenticación en `localhost` | mTLS, namespaces separados, autorización |
| Portal | Sin autenticación; el revisor escribe su nombre | Inicio de sesión y trazabilidad de quién decide |
| `POST /admin/fail` | Inyección de fallos abierta | No existiría |

## 9. Limitaciones y siguientes pasos

- **Servidor en memoria**: al pararlo se pierden los workflows. En esta máquina SQLite en fichero
  era demasiado lento; en un entorno real se usaría Temporal Cloud o un clúster con PostgreSQL o
  Cassandra.
- **Un solo worker y una sola cola** para todo. En producción convendría separar colas por tipo
  de agente (p. ej. los CLI, que son lentos, en su propia cola con concurrencia limitada).
- **Sin versionado de workflows**. Cambiar el código de un workflow con ejecuciones en curso puede
  romper el replay; en la POC se evita usando otra cola. En producción: `workflow.patched()` o
  *Worker Versioning*.
- **Agentes simulados** en el pipeline; solo `MultiCliWorkflow` y `review-codex` llaman a modelos
  reales.
- **Historial que crece** en conversaciones largas: haría falta `continue_as_new`.
- **Agentes como child workflows**, cada uno con su cola y su política, para escalar y aislar.
- **Sin tests automáticos**: los escenarios se verificaron a mano (ver resultados en el
  [manual de uso](uso.md#7-escenarios-y-resultados-esperados)).
