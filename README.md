# POC: orquestación de agentes con Temporal (local)

Pipeline multiagente durable sobre Temporal (Python SDK 1.38) para ver en local
**reintentos, timeouts, estado, caídas del worker, intervención humana y compensaciones**.
Los agentes simulan llamadas a un LLM (latencia y salida de texto); cambiar el mock
por una llamada real solo afecta a `poc/agents.py`.

```
reserve_budget ─► researcher-web  ┐
                  researcher-docs ├─► writer ─► reviewer ─┐ (rechaza → rewrite, máx 3 rondas)
                  researcher-code ┘   │ fatal              ▼
                                      └► fallback_writer  [aprobación humana] ─► publish ─► notify
                cualquier fallo final o cancelación ─► compensaciones en orden inverso (unpublish, release_budget)
```

| Pieza | Concepto Temporal | Fichero |
|---|---|---|
| Orquestador | Workflow `AgentPipelineWorkflow` (determinista, se reconstruye por replay) | `poc/pipeline_workflow.py` |
| Agentes / herramientas | Activities (todo lo no determinista: LLM, red, ficheros) | `poc/agents.py` |
| Estado consultable | `@workflow.query get_state` (paso + eventos, helpers comunes en `EventLog`) | `poc/pipeline_workflow.py`, `poc/workflow_state.py` |
| Aprobación humana | `@workflow.signal approve/reject` + `wait_condition` con timeout | `poc/pipeline_workflow.py` |
| Tipos | Dataclasses de entrada/salida y tipos de error (`ErrorType`) | `poc/models.py` |
| Ejecutor | Worker en la task queue `agents` (configurable) | `poc/worker.py`, `poc/config.py` |
| Escenarios y CLI | Inyección de fallos por agente | `poc/run.py` |

Políticas: los agentes LLM tienen backoff exponencial 1 s → 2 s → 4 s → 8 s (máx 10 s), 5 intentos,
`start_to_close` 60 s y `heartbeat_timeout` 5 s; el error `InvalidPrompt` es no reintentable.

## Puesta en marcha (3 terminales)

Requisitos: `uv` y el CLI de Temporal (`winget install Temporal.TemporalCLI`).

1. Servidor de desarrollo + UI en http://localhost:8233

```powershell
temporal server start-dev --ui-port 8233 --log-level error
```

2. Worker (puedes matarlo y relanzarlo cuando quieras)

```powershell
uv run python -m poc.worker
```

3. Lanzar escenarios

```powershell
uv run python -m poc.run list
```

```powershell
uv run python -m poc.run start transient
```

Otros comandos: `state <workflow_id>`, `approve|reject <workflow_id> [comentario]`, `cancel <workflow_id>`,
`watch <workflow_id>`.
Las horas de los eventos del workflow están en UTC (`workflow.now()`).

### Configuración

| Variable | Por defecto | Uso |
|---|---|---|
| `TEMPORAL_ADDRESS` | `localhost:7233` | servidor Temporal |
| `TEMPORAL_TASK_QUEUE` | `agents` | cola del worker y del lanzador (deben coincidir) |

Para probar otra versión del código sin interferir con un worker ya arrancado, usa otra cola en ambos procesos:

```powershell
$env:TEMPORAL_TASK_QUEUE = "review"; uv run python -m poc.worker
```

```powershell
$env:TEMPORAL_TASK_QUEUE = "review"; uv run python -m poc.run start happy
```

## Escenarios (todos verificados)

| Escenario | Qué provoca | Resultado observado |
|---|---|---|
| `happy` | nada | completed en ~12 s |
| `transient` | `researcher-docs` da 429 tres veces | `OK (tras 4 intentos)`; los otros dos investigadores no se repiten |
| `exhausted` | `researcher-web` falla siempre | 5 intentos agotados → `release_budget` → failed |
| `fatal` | `writer` lanza error no reintentable | sin reintentos; el workflow cambia a `fallback_writer` → completed |
| `timeout` | `writer` se cuelga 15 s sin heartbeat | heartbeat timeout a los 5 s → intento 2 OK |
| `review` | el revisor rechaza la ronda 1 | rewrite → ronda 2 aprobada |
| `human` | requiere aprobación (timeout 120 s) | queda en `waiting_approval`; con `approve` sigue, con `reject` o sin respuesta compensa; con `cancel` compensa `release_budget` y termina cancelado |
| `crash` | `writer` trabaja 30 s guardando checkpoint con heartbeat | ver abajo |
| `saga` | `notify` falla tras publicar | `unpublish` (borra `out/<id>.md`) + `release_budget` → failed |

### Prueba de caída (`crash`)

1. `uv run python -m poc.run start crash`
2. Cuando el worker muestre `[writer] progreso 10/30`, mátalo (Ctrl+C o cerrar la terminal).
3. El lanzador indica que la query no responde (no hay worker), pero el workflow sigue vivo en el servidor.
4. Relanza el worker. Ejecución real en la verificación:

```
11:19:33 [writer] intento 1: progreso 10/30      <- worker matado aquí
11:20:18 [writer] intento 2: reanudando desde checkpoint 11/30
11:20:38 [writer] intento 2: OK
```

La investigación ya hecha no se repite (está en el historial), el estado del workflow se reconstruye por
replay y el agente retoma desde su último heartbeat.

## Qué mirar en la UI (http://localhost:8233)

- **Event History**: cada `ActivityTaskScheduled/Started/Completed/Failed`; el campo `attempt` y `lastFailure` muestran los reintentos.
- **Pending Activities**: mientras un agente reintenta se ve el intento actual, el próximo backoff y el último error.
- **Queries**: ejecuta `get_state` desde la UI para ver el estado del orquestador.
- **Signals**: también puedes enviar `approve` desde la UI en el escenario `human`.

## Agentes reales: Claude Code, Codex y GitHub Copilot

`poc/cli_workflow.py` (`MultiCliWorkflow`) orquesta los CLI instalados en la máquina mediante una única
activity, `run_cli_agent` (`poc/cli_agents.py`):

1. **Opiniones en paralelo**: la misma pregunta a `claude`, `codex` y `copilot`. Se toleran fallos parciales.
2. **Síntesis con fallback**: se intenta `claude → codex → copilot` hasta que uno responde.

| CLI | Invocación (solo texto, sin conceder permisos de herramientas) |
|---|---|
| Claude Code | `claude -p --output-format text` (prompt por stdin) |
| Codex | `codex exec --skip-git-repo-check --sandbox read-only --ephemeral -o last.txt -` |
| Copilot | `copilot -p "<prompt>" -s --no-color` |

La activity hace heartbeat cada 5 s mientras el proceso corre (si el worker muere, Temporal reprograma
la llamada) y, si Temporal la cancela (timeout, cancelación del workflow) o falla por cualquier otra causa,
mata el proceso y espera a que termine. Los fallos se clasifican por la salida:

| Tipo | Cuándo | ¿Se reintenta? |
|---|---|---|
| `AuthError` | login caducado, 401/403 | No → fallback a otro proveedor |
| `CliMissing` | el ejecutable no existe o el proveedor es desconocido | No |
| `RateLimited` | 429, cuota | Sí (backoff 5 s, 10 s; 3 intentos) |
| `CliError` | cualquier otro exit ≠ 0 o salida vacía | Sí |

Timeouts: `start_to_close` 5 min (cada CLI tarda 1–2 min en responder) y `heartbeat_timeout` 30 s.

```powershell
uv run python -m poc.run start cli
```

```powershell
uv run python -m poc.run start cli "¿Monolito modular o microservicios para un equipo de 5 personas?"
```

| Escenario | Qué demuestra |
|---|---|
| `cli` | los 3 CLI en paralelo + síntesis con fallback |
| `cli-flaky` | 429 inyectado en `codex` en el 1er intento → reintento real con backoff |
| `cli-missing` | proveedor inexistente → `CliMissing` sin reintentos; el resto continúa |

Ejecución real del escenario `cli` (el login de Claude Code había caducado en la máquina de prueba,
lo que sirvió para comprobar el fallback con un error de verdad):

```
10:39:17 -> opinions (paralelo)
10:41:08 codex/opinion OK en 109.0s
10:42:27 claude/opinion FALLÓ [AuthError]: Failed to authenticate: this login reached its time limit...
10:42:50 copilot/opinion OK en 211.7s
10:42:50 -> synthesis (cadena de fallback)
10:43:26 claude/synthesis FALLÓ [AuthError] ...
10:43:26 fallback: claude no disponible para sintetizar, probando el siguiente
10:44:20 codex/synthesis OK en 53.8s
10:44:20 -> completed
```

En `cli-flaky`, Codex respondió al 2º intento (`OK en 103.0s, 2 intentos`). En `cli-missing`, el proveedor
inexistente falló al instante sin reintentos y Codex hizo la síntesis. Para usar Claude Code en estos
procesos sin intervención, renueva el login (`claude auth login`) o usa `claude setup-token`.

## Notas

- El servidor arranca **en memoria**: al pararlo se pierden los workflows. Con `--db-filename temporal.db`
  persiste, pero en esta máquina SQLite en fichero fue muy lento.
- En esta máquina importar `temporalio` tarda ~14 s por proceso (probablemente el antivirus escaneando
  la extensión nativa), así que cada comando del lanzador tarda en arrancar; la ejecución en sí es rápida.
- Siguientes pasos naturales: sustituir los mocks por llamadas reales a un LLM, agentes como *child workflows*
  con su propia task queue, `continue_as_new` para conversaciones largas y *Updates* en vez de signals
  para aprobaciones con respuesta síncrona.
