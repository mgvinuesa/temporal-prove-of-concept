# POC: orquestación de agentes con Temporal (local)

Prueba de concepto que orquesta agentes de IA con [Temporal](https://temporal.io) (Python SDK 1.38)
en una máquina local, para ver en la práctica **reintentos, timeouts, estado consultable, caídas del
worker, intervención humana y compensaciones**.

Incluye tres workflows:

| Workflow | Qué demuestra |
|---|---|
| `AgentPipelineWorkflow` | Pipeline con agentes simulados: reintentos con backoff, heartbeat con checkpoint, fallback de escritor, bucle de revisión, aprobación por signal y Saga. |
| `MultiCliWorkflow` | Agentes reales (**Claude Code, Codex y GitHub Copilot** por CLI) en paralelo, con tolerancia a fallos parciales y cadena de fallback para la síntesis. |
| `ContentReviewWorkflow` | Revisión humana en un **portal web externo** a Temporal: webhook saliente firmado y decisión de vuelta por Update validado. |

## Documentación

| Documento | Contenido |
|---|---|
| [Manual de uso](docs/uso.md) | Requisitos, arranque, comandos, configuración, portal de revisión, escenarios con su resultado esperado y resolución de problemas. |
| [Manual de arquitectura](docs/arquitectura.md) | Procesos y puertos, conceptos de Temporal aplicados, diseño de cada workflow, políticas de reintento, errores, estado, seguridad y limitaciones. |
| [Guía de desarrollo](docs/desarrollo.md) | Mapa del código, reglas de determinismo, convenciones, cómo añadir agentes, proveedores, escenarios o workflows, API HTTP y verificación. |

## Arranque rápido

Requisitos: `uv` y el CLI de Temporal (`winget install Temporal.TemporalCLI`). Cada comando en su
propia terminal.

```powershell
temporal server start-dev --ui-port 8233 --log-level error
```

```powershell
uv run python -m poc.worker
```

```powershell
uv run python -m poc.run list
```

```powershell
uv run python -m poc.run start transient
```

UI de Temporal: http://localhost:8233. Para los escenarios de revisión humana, arranca también el
portal y el gateway (`uv run python -m poc.review.services`) y abre http://localhost:8000.

## Escenarios

| Grupo | Escenarios |
|---|---|
| Agentes simulados | `happy`, `transient`, `exhausted`, `fatal`, `timeout`, `review`, `human`, `crash`, `saga` |
| Agentes reales (CLI) | `cli`, `cli-flaky`, `cli-missing` |
| Revisión humana externa | `review-portal`, `review-timeout`, `review-codex` |

Todos se verificaron a mano en Windows 11; el detalle de cada uno y lo que se observó está en el
[manual de uso](docs/uso.md#7-escenarios-y-resultados-esperados).

## Estructura

```
poc/
├── pipeline_workflow.py, agents.py      agentes simulados
├── cli_workflow.py, cli_agents.py       agentes reales por CLI
├── review/                              revisión humana externa (workflow, portal, gateway)
├── models.py, workflow_state.py, config.py
├── worker.py                            ejecuta workflows y activities
└── run.py                               lanzador de escenarios
docs/                                    manuales
```
