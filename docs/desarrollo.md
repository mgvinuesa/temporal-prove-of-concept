# Guía de desarrollo

Cómo está organizado el código, las reglas que hay que respetar y cómo ampliarlo. El diseño y sus
motivos están en el [manual de arquitectura](arquitectura.md).

## 1. Mapa del código

```
poc/
├── config.py            Variables de entorno (Temporal, cola, URLs y secreto de la revisión)
├── models.py            Dataclasses de entrada/salida y ErrorType (tipos de error compartidos)
├── workflow_state.py    EventLog: estado consultable común a los workflows
│
├── pipeline_workflow.py AgentPipelineWorkflow: pipeline con agentes simulados y Saga
├── agents.py            Activities simuladas (investigadores, escritor, revisor, publish…)
│
├── cli_workflow.py      MultiCliWorkflow: opiniones en paralelo + síntesis con fallback
├── cli_agents.py        run_cli_agent: lanza Claude Code / Codex / Copilot como subproceso
│
├── review/
│   ├── workflow.py      ContentReviewWorkflow: rondas de redacción y revisión externa
│   ├── activities.py    draft_content, send_review_webhook, close_review
│   ├── portal.py        Portal de revisión (sistema externo simulado, aiohttp)
│   ├── gateway.py       Gateway de callbacks: HTTP → Update del workflow
│   ├── signing.py       Firma y verificación HMAC-SHA256
│   └── services.py      Arranque del portal y/o el gateway
│
├── worker.py            Registro de workflows y activities; ejecuta el worker
└── run.py               Lanzador: escenarios, seguimiento en vivo, signals, cancelación
```

Dependencias entre módulos (una flecha significa "importa"):

```mermaid
flowchart BT
    models[models.py]
    config[config.py]
    workflow_state[workflow_state.py]
    agents[agents.py] --> models
    cli_agents[cli_agents.py] --> models
    signing[review/signing.py] --> config
    ract[review/activities.py] --> models & signing & config
    pipeline[pipeline_workflow.py] --> agents & models & workflow_state
    cliwf[cli_workflow.py] --> cli_agents & models & workflow_state
    rwf[review/workflow.py] --> agents & cli_agents & ract & models & workflow_state
    portal[review/portal.py] --> signing
    gateway[review/gateway.py] --> rwf & signing
    worker[worker.py] --> pipeline & cliwf & rwf & agents & cli_agents & ract & config
    run[run.py] --> pipeline & cliwf & rwf & config
    services[review/services.py] --> portal & gateway & config
```

`portal.py` solo depende de `signing.py`: no importa nada de Temporal, a propósito.

## 2. Reglas del código de workflow

El código de las clases `@workflow.defn` se ejecuta de nuevo (replay) cada vez que el worker
reconstruye un workflow, así que tiene que ser **determinista**:

| No hacer en un workflow | Hacer en su lugar |
|---|---|
| `datetime.now()`, `time.time()` | `workflow.now()` |
| `asyncio.sleep()` | `workflow.sleep()` o `workflow.wait_condition(..., timeout=...)` |
| `random`, `uuid4()` | `workflow.random()`, `workflow.uuid4()` |
| Red, ficheros, subprocesos, `print` con efectos | una activity |
| Importar módulos con efectos sin más | importarlos dentro de `with workflow.unsafe.imports_passed_through():` |
| Cambiar el orden de las llamadas a activities con ejecuciones en curso | arrancar el worker nuevo en otra cola, o usar `workflow.patched()` |

Las activities no tienen restricciones, pero deben:

- **Ser idempotentes** cuando tienen efectos: se pueden ejecutar más de una vez (ver `publish`,
  que reescribe el mismo fichero, o el webhook con `Idempotency-Key`).
- **Hacer heartbeat** si pueden durar más que su `heartbeat_timeout`.
- **Lanzar `ApplicationError` con un `type` de `ErrorType`** para que la política de reintentos y
  el workflow sepan qué hacer. Marca `non_retryable=True` si reintentar no puede arreglarlo.

## 3. Convenciones

- **Tipos de entrada y salida**: dataclasses en `models.py`. Temporal los serializa a JSON campo a
  campo. Añadir campos con valor por defecto es compatible con historiales existentes; quitar o
  renombrar campos no lo es.
- **Opciones de activity** como constantes en el módulo del workflow (`LLM_OPTS`, `CLI_OPTS`,
  `WEBHOOK_OPTS`…), con un comentario si el valor no es evidente.
- **Estado**: los workflows heredan de `EventLog`, llaman a `self._init_state(...)` en `__init__`,
  usan `self._step()` para cambiar de paso y `self._event()` para registrar hechos. Cada workflow
  declara su propia query `get_state`.
- **Errores finales** de workflow: `ApplicationError(mensaje, self.state, type=..., non_retryable=True)`,
  para que el lanzador pueda mostrar los eventos aunque el worker esté parado.
- **Docstrings** en español con el estilo de Google (`Args:`, `Returns:`, `Raises:`). En las
  activities, `Raises:` indica los `ErrorType` posibles y si son reintentables.
- **Logs de activity** con `activity.logger.info(...)` y un prefijo `[agente] intento N:`. Van a la
  salida de error del worker.
- **Idioma**: código en inglés, textos, comentarios y documentación en español.

## 4. Cómo ampliar la POC

### Añadir un agente simulado al pipeline

1. Escribe la activity en `poc/agents.py` con `@activity.defn`, recibiendo un `AgentTask` y
   devolviendo un `AgentResult`. Llama a `_work(task, segundos)` para heredar la latencia y la
   inyección de fallos.
2. Añádela a `ALL_ACTIVITIES` (así la registra el worker).
3. Llámala desde `AgentPipelineWorkflow.run` con `workflow.execute_activity(agents.mi_agente,
   self._task(inp, "mi-agente", prompt), **LLM_OPTS)`.
4. Si tiene un efecto que deshacer, escribe también su compensación y añádela a `compensations`
   justo después de ejecutarla.

### Añadir un proveedor de CLI

1. En `poc/cli_agents.py`, añade el nombre a `KNOWN_PROVIDERS` y una rama en `_command()` que
   devuelva `(argv, stdin, fichero_de_salida)`. El CLI debe ser no interactivo y no debe recibir
   permisos de herramientas.
2. Si sus mensajes de error no encajan con `AUTH_RE` o `RATE_RE`, amplía esas expresiones.
3. Para usarlo por defecto, añádelo a `DEFAULT_PROVIDERS` en `models.py`; si no, pásalo en
   `CliPipelineInput.providers` y `synth_chain`.

### Añadir un escenario

Añade una entrada al diccionario correspondiente de `poc/run.py` (`SCENARIOS`, `CLI_SCENARIOS` o
`REVIEW_SCENARIOS`) con una descripción y la entrada del workflow. Los fallos se inyectan con
`Fault` (modos en el docstring de `models.Fault`). No hace falta tocar el worker.

### Añadir un workflow nuevo

1. Crea la clase con `@workflow.defn`, heredando de `EventLog`, con `@workflow.query get_state` y
   `@workflow.run`.
2. Define su entrada como dataclass en `models.py`.
3. Regístrala en `poc/worker.py` (lista `workflows=`) junto con sus activities (`activities=`).
4. En `poc/run.py`, crea su diccionario de escenarios, añade la rama correspondiente en `start` y
   en `_print_list`. `follow()` espera que el resultado sea el estado (con `draft`) o un
   diccionario con `state`; si devuelve otra cosa, adapta el final de `follow()`.
5. Reinicia el worker. Los workflows que ya estaban en curso siguen con el código anterior solo si
   no cambias su lógica (ver reglas del apartado 2).

### Conectar el portal a otro sistema real

El workflow solo depende del contrato HTTP del apartado 5: un `POST` firmado a
`{REVIEW_PORTAL_URL}/api/reviews` y un `POST /api/reviews/{id}/close`. Para usar otra herramienta,
cambia `send_review_webhook` y `close_review` en `review/activities.py` para que hablen con su
API, y haz que esa herramienta llame al gateway con el formato del callback.

## 5. API HTTP de la revisión

Todas las peticiones firmadas llevan la cabecera `X-Signature: sha256=<hex>`, que es el
HMAC-SHA256 del **cuerpo exacto** con `REVIEW_WEBHOOK_SECRET` (`signing.sign()`).

### Portal (`:8000`)

| Método y ruta | Firma | Cuerpo | Respuestas |
|---|---|---|---|
| `POST /api/reviews` | sí | `review_id`, `workflow_id`, `round`, `title`, `content`, `callback_url` (todos obligatorios). Cabecera opcional `Idempotency-Key`. | `201 {"status":"created"}` · `200 {"status":"duplicate"}` si ya existía · `400` faltan campos · `401` firma · `503` fallo inyectado |
| `POST /api/reviews/{id}/close` | sí | `{"review_id", "reason"}` | `200 {"status": <estado actual>}` (solo cierra si estaba `pending`) · `401` · `404` |
| `POST /api/reviews/{id}/decision` | no | `{"decision", "comment", "reviewer"}` | `200 {"ok":true,"message"}` · `409 {"ok":false,"message"}` |
| `GET /api/reviews` | no | — | lista JSON de revisiones |
| `GET /` | no | — | HTML: lista de revisiones |
| `GET /reviews/{id}` | no | — | HTML: detalle y formulario |
| `POST /reviews/{id}/decision` | no | formulario `decision`, `comment`, `reviewer` | `303` al detalle con `?msg=` |
| `POST /admin/fail?count=N` | no | — | `200 {"fail_next": N}`: los N próximos `POST /api/reviews` devuelven 503 |

`decision` es `approved`, `changes_requested` o `rejected`. Una revisión guardada tiene además
`status`, `received_at`, `deliveries`, `decision`, `comment`, `reviewer` y `decided_at`.

Al decidir, el portal envía el callback y **solo guarda la decisión si recibe 200**.

### Gateway (`:8001`)

`POST /callbacks/review`, firmado. Cuerpo:

```json
{
  "review_id": "agents-review-portal-1797943075-r1",
  "workflow_id": "agents-review-portal-1797943075",
  "decision": "changes_requested",
  "comment": "Añade un ejemplo",
  "reviewer": "Luis"
}
```

| Respuesta | Cuándo |
|---|---|
| `200 {"message": "Decisión 'x' registrada en la ronda N"}` | el workflow aceptó la decisión |
| `401 {"error": "firma inválida"}` | la firma no coincide |
| `404 {"error": …}` | el workflow no existe |
| `409 {"error": <motivo>}` | el validador del workflow la rechazó (no pendiente, decisión desconocida, falta comentario) |
| `503 {"error": …}` | no hay worker que procese el Update en 15 s, u otro error de Temporal |

## 6. Verificación

No hay tests automáticos. Para comprobar un cambio:

1. Compilación de todos los módulos:

   ```powershell
   uv run python -m compileall -q poc
   ```

2. Arranca un worker con el código nuevo en una cola aparte (ver
   [configuración](uso.md#4-configuración)) y lanza los escenarios afectados. Los resultados
   esperados de cada uno están en el [manual de uso](uso.md#7-escenarios-y-resultados-esperados).

Escenarios mínimos según lo que se toque:

| Si cambias… | Lanza |
|---|---|
| `pipeline_workflow.py`, `agents.py` | `happy`, `transient`, `fatal`, `saga`, `human` (con `cancel`) |
| `cli_workflow.py`, `cli_agents.py` | `cli-missing` (rápido) y `cli-flaky` |
| `review/` | `review-portal` (aprobar, pedir cambios y rechazar), `review-timeout`, y `/admin/fail` |
| `models.py`, `workflow_state.py`, `worker.py` | un escenario de cada workflow |
