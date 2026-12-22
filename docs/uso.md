# Manual de uso

Cómo instalar, arrancar y manejar la POC, qué esperar de cada escenario y qué hacer cuando algo
no va. Para entender qué hay detrás, ver el [manual de arquitectura](arquitectura.md).

## 1. Requisitos

| Herramienta | Versión probada | Para qué | Instalación (Windows) |
|---|---|---|---|
| Python | 3.12 (`.python-version`) | todo | la instala `uv` automáticamente |
| uv | reciente | entorno y dependencias | `winget install astral-sh.uv` |
| Temporal CLI | 1.11 | servidor de desarrollo y UI | `winget install Temporal.TemporalCLI` |
| Claude Code, Codex, GitHub Copilot CLI | — | solo escenarios `cli*` y `review-codex` | según cada proveedor |

Las dependencias de Python (`temporalio`, `aiohttp`) se instalan solas la primera vez que se
ejecuta `uv run`. Para instalarlas antes:

```powershell
uv sync
```

### Agentes reales (opcional)

Los escenarios con CLI necesitan que cada uno tenga la sesión iniciada y pueda responder sin
preguntar nada. Comprobación rápida:

```powershell
claude -p "Responde solo PONG"
```

```powershell
codex exec --skip-git-repo-check "Responde solo PONG"
```

```powershell
copilot -p "Responde solo PONG" -s
```

Si alguno pide iniciar sesión, hazlo antes (`claude auth login`, `codex login`, `copilot` y
`/login`). Si no se arregla, el escenario sigue funcionando: ese proveedor aparecerá como
`AuthError` y los demás continuarán.

## 2. Arranque

Cada proceso en su propia terminal, en la carpeta del proyecto.

**1. Servidor de Temporal** (UI en http://localhost:8233):

```powershell
temporal server start-dev --ui-port 8233 --log-level error
```

**2. Worker** (ejecuta los workflows; puedes pararlo y relanzarlo cuando quieras):

```powershell
uv run python -m poc.worker
```

Está listo cuando muestra `Worker escuchando en la cola 'agents'`.

**3. Solo para los escenarios `review-*`: portal y gateway** (portal en http://localhost:8000):

```powershell
uv run python -m poc.review.services
```

**4. Lanzar escenarios** desde otra terminal (siguiente apartado).

> En la máquina de pruebas, importar `temporalio` tarda ~14 s por proceso (el antivirus analiza
> la extensión nativa). Cada comando de `poc.run` tarda eso en empezar; no está colgado.

## 3. Comandos del lanzador

Todos se ejecutan como `uv run python -m poc.run <comando> ...`.

| Comando | Qué hace |
|---|---|
| `list` | Lista los escenarios disponibles con su descripción. |
| `start <escenario> [pregunta]` | Inicia el escenario y muestra sus eventos en vivo hasta que termina. La pregunta solo aplica a `cli*`. |
| `watch <workflow_id>` | Se vuelve a enganchar a un workflow en curso y sigue sus eventos. |
| `state <workflow_id>` | Muestra el estado actual (paso, campos y todos los eventos). |
| `approve <workflow_id> [comentario]` | Envía la signal de aprobación. **Solo para el escenario `human`.** |
| `reject <workflow_id> [comentario]` | Envía la signal de rechazo. **Solo para el escenario `human`.** |
| `cancel <workflow_id>` | Cancela el workflow. El pipeline compensa lo hecho antes de terminar. |

El `workflow_id` lo imprime `start` al empezar (`agents-<escenario>-<marca de tiempo>`) junto con
el enlace a la UI.

Ejemplos:

```powershell
uv run python -m poc.run start transient
```

```powershell
uv run python -m poc.run start cli "¿Monolito modular o microservicios para un equipo de 5 personas?"
```

La salida termina siempre con una línea `RESULTADO:`: `completed`, `FAILED -> <causa>` o
`CANCELLED`.

## 4. Configuración

Variables de entorno, leídas en `poc/config.py`. Tienen que tener el mismo valor en todos los
procesos que las usan.

| Variable | Por defecto | La usan |
|---|---|---|
| `TEMPORAL_ADDRESS` | `localhost:7233` | worker, lanzador, gateway |
| `TEMPORAL_TASK_QUEUE` | `agents` | worker, lanzador |
| `REVIEW_PORTAL_URL` | `http://localhost:8000` | worker (destino del webhook), servicios |
| `REVIEW_GATEWAY_URL` | `http://localhost:8001` | worker (URL de callback que envía al portal), servicios |
| `REVIEW_WEBHOOK_SECRET` | `dev-secret-solo-para-la-poc` | worker, portal, gateway |

Para probar otra versión del código sin interferir con un worker ya arrancado, usa otra cola en
el worker y en el lanzador:

```powershell
$env:TEMPORAL_TASK_QUEUE = "pruebas"; uv run python -m poc.worker
```

```powershell
$env:TEMPORAL_TASK_QUEUE = "pruebas"; uv run python -m poc.run start happy
```

## 5. La UI de Temporal (http://localhost:8233)

- **Lista de workflows**: estado (`Running`, `Completed`, `Failed`, `Canceled`) de cada ejecución.
- **Event History**: cada `ActivityTaskScheduled / Started / Completed / Failed`. Los campos
  `attempt` y `lastFailure` muestran los reintentos.
- **Pending Activities**: mientras un agente reintenta se ven el intento actual, el próximo backoff
  y el último error.
- **Queries**: ejecuta `get_state` para ver el estado del orquestador.
- **Signals**: puedes enviar `approve` o `reject` en el escenario `human`.

## 6. El portal de revisión (http://localhost:8000)

Es el lugar donde trabaja el revisor en los escenarios `review-*`. No tiene nada que ver con la UI
de Temporal.

1. **Lista de revisiones**: pendientes primero, con estado, ronda, hora de llegada y revisor.
2. **Detalle**: el contenido a revisar, la ronda, el workflow de origen y cuántas veces llegó el
   webhook (más de 1 indica reintentos de entrega).
3. **Decidir** (solo si está `pending`): escribe tu nombre y pulsa
   - **Aprobar**: el workflow publica el contenido en `out/<workflow_id>.md` y termina.
   - **Pedir cambios**: requiere comentario. El workflow redacta una versión nueva que incluye el
     comentario y llega una revisión nueva (ronda siguiente). Máximo 3 rondas.
   - **Rechazar**: el workflow termina en fallo (`ReviewRejected`).
4. Tras decidir aparece un mensaje: **✔** si el workflow aceptó la decisión, **✖** con el motivo si
   no (ronda ya cerrada, falta comentario, worker parado…). Con ✖ la revisión sigue pendiente y se
   puede volver a intentar.

Estados de una revisión: `pending`, `approved`, `changes_requested`, `rejected`, `closed` (cerrada
por el workflow porque nadie decidió a tiempo).

Las revisiones se guardan en `review_portal.json` y sobreviven a reinicios del portal.

## 7. Escenarios y resultados esperados

### Agentes simulados (`AgentPipelineWorkflow`)

| Escenario | Qué provoca | Resultado esperado |
|---|---|---|
| `happy` | nada | completed en ~12 s |
| `transient` | `researcher-docs` da 429 tres veces | `researcher-docs OK (tras 4 intentos)`; los otros dos investigadores no se repiten |
| `exhausted` | `researcher-web` falla siempre | 5 intentos agotados → `compensado: release_budget` → failed |
| `fatal` | `writer` lanza error no reintentable | sin reintentos; `usando fallback_writer` → completed |
| `timeout` | `writer` se cuelga 15 s sin heartbeat | heartbeat timeout a los 5 s → intento 2 OK → completed |
| `review` | el revisor pide cambios en la ronda 1 | `rewrite` → ronda 2 aprobada → completed |
| `human` | requiere aprobación (timeout 120 s) | se queda en `waiting_approval` (ver abajo) |
| `crash` | `writer` trabaja 30 s guardando checkpoint | ver abajo |
| `saga` | `notify` falla tras publicar | `unpublish` (borra `out/<id>.md`) + `release_budget` → failed |

**Escenario `human`**. Cuando el lanzador muestre `-> waiting_approval`, desde otra terminal:

```powershell
uv run python -m poc.run approve <workflow_id> "Me parece bien"
```

Con `approve` publica y termina. Con `reject` o si pasan 120 s sin respuesta, compensa y falla.
Con `cancel`, compensa y termina cancelado.

**Escenario `crash`** (caída del worker a mitad de un agente):

1. `uv run python -m poc.run start crash`
2. Cuando el worker muestre `[writer] intento 1: progreso 10/30`, páralo (Ctrl+C o cerrar la
   terminal).
3. El lanzador muestra `query sin respuesta… ¿worker parado?`: el workflow sigue vivo en el servidor.
4. Relanza el worker. En cuanto esté escuchando verás `[writer] intento 2: reanudando desde checkpoint 11/30` y el
   pipeline termina normalmente.

### Agentes reales (`MultiCliWorkflow`)

| Escenario | Qué demuestra | Resultado esperado |
|---|---|---|
| `cli` | los 3 CLI en paralelo + síntesis con fallback | cada CLI tarda 1–3 min; respuestas de cada uno y síntesis |
| `cli-flaky` | 429 inyectado en `codex` en el 1.er intento | `codex/opinion OK en …s, 2 intentos` |
| `cli-missing` | proveedor inexistente (`gemini`) | `gemini/opinion FALLÓ [CliMissing]` al instante; `codex` hace la síntesis |

### Revisión humana externa (`ContentReviewWorkflow`)

Necesitan el portal y el gateway arrancados.

| Escenario | Qué hacer | Resultado esperado |
|---|---|---|
| `review-portal` | abrir el portal y decidir | según la decisión (ver apartado 6) |
| `review-timeout` | no hacer nada durante 30 s | la revisión pasa a `closed`; el workflow falla con `ReviewTimeout` |
| `review-codex` | igual que `review-portal` | redacta Codex aplicando los comentarios; cada ronda tarda 1–2 min |

Casos verificados a mano:

| Caso | Resultado observado |
|---|---|
| Pedir cambios sin comentario | 409 del validador: «Pedir cambios requiere un comentario» |
| Pedir cambios con comentario | ronda 2 con el comentario aplicado; aprobada → publicado en `out/` |
| Decidir una ronda antigua desde el portal | 409 del portal: «ya no está pendiente» |
| Callback directo al gateway con una ronda antigua | 409 del workflow: «no está pendiente (pendiente: …-r2)» |
| Callback con firma falsa | 401 «firma inválida» |
| Rechazo | el workflow falla con `ReviewRejected: Rechazado por …` |
| Sin decisión en 30 s | `close_review` → la revisión queda `closed`; aprobar después da 409 |
| Portal apagado ~45 s | webhook entregado en el intento 6 (~70 s después); una sola revisión creada |

**Probar los reintentos del webhook** sin apagar el portal: haz que los 3 próximos webhooks
devuelvan 503 y lanza un escenario.

```powershell
Invoke-RestMethod -Method Post "http://localhost:8000/admin/fail?count=3"
```

```powershell
uv run python -m poc.run start review-portal
```

En la UI de Temporal verás `send_review_webhook` reintentando (2 s, 4 s, 8 s) y en el portal una
sola revisión. También puedes parar solo el portal (`poc.review.services portal` en una terminal
y `gateway` en otra) y volver a arrancarlo: la entrega llega en cuanto vuelve (hasta 10 min).

## 8. Parar y limpiar

1. Ctrl+C en el lanzador (el workflow **sigue** en el servidor; usa `cancel` si quieres pararlo).
2. Ctrl+C en el portal/gateway y en el worker.
3. Ctrl+C en el servidor de Temporal. Al estar en memoria, **se pierden todos los workflows**.

Ficheros que genera la POC (ignorados por git), que se pueden borrar sin problema:

| Ruta | Qué contiene |
|---|---|
| `out/` | contenidos publicados, uno por workflow |
| `agent_work/` | directorios temporales de los CLI (normalmente vacío) |
| `review_portal.json` | revisiones del portal; bórralo con el portal parado para empezar de cero |

## 9. Resolución de problemas

| Síntoma | Causa probable | Solución |
|---|---|---|
| `query sin respuesta: …; ¿worker parado?` | no hay worker en la cola | arranca el worker; el workflow continúa donde estaba |
| `query sin respuesta` continuo aunque el worker esté arrancado; el workflow no avanza | worker y lanzador usan colas distintas | revisa `TEMPORAL_TASK_QUEUE` en ambos (el lanzador imprime `cola = …`) |
| `Connection refused` / `failed to connect` al lanzar | servidor de Temporal parado | arranca `temporal server start-dev` |
| El servidor no arranca: puerto en uso | otra instancia en 7233 u 8233 | `Get-NetTCPConnection -LocalPort 7233,8233` para ver el proceso; páralo o cambia el puerto |
| `poc.review.services` no arranca: puerto en uso | portal o gateway ya en marcha | igual, con los puertos 8000 y 8001 |
| Cada comando tarda ~15 s en empezar | importación lenta de `temporalio` por el antivirus | normal en esta máquina; no afecta a la ejecución |
| `claude/... FALLÓ [AuthError]` | sesión de Claude Code caducada | `claude auth login` (o `claude setup-token`) |
| `FALLÓ [CliMissing]` | el CLI no está en el `PATH` | instálalo o comprueba que `Get-Command codex` lo encuentra |
| Un CLI agota el tiempo (5 min) | el proveedor está lento o pide una confirmación interactiva | prueba el comando de la sección 1 a mano |
| En el portal: `✖ … no está pendiente` | la ronda ya se decidió, se cerró o hay una ronda más nueva | abre la revisión pendiente más reciente |
| En el portal: `✖ No se pudo entregar la decisión` | gateway parado | arranca `poc.review.services gateway` y vuelve a decidir |
| En el portal: `✖ el workflow no respondió a tiempo` | worker parado | arranca el worker y vuelve a decidir |
| En el portal: `✖ … Pedir cambios requiere un comentario` | falta el comentario | escribe el comentario |
| `review-*` falla al instante con `PortalRejected` | el portal rechaza el webhook (p. ej. firma inválida) | el mismo `REVIEW_WEBHOOK_SECRET` en worker y servicios |
| `review-*` se queda en `send_review_webhook` | portal parado | arráncalo; se entrega solo (hasta 10 min) |
| `approve` no hace nada en un `review-*` | las signals son solo del escenario `human` | decide en el portal |
| Tras reiniciar el servidor no aparece ningún workflow | el servidor está en memoria | esperado; vuelve a lanzar el escenario |
