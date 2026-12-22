"""Lanzador de escenarios y herramientas de inspección.

  uv run python -m poc.run list
  uv run python -m poc.run start <escenario> [pregunta]  # lanza y sigue el estado en vivo
  uv run python -m poc.run state <workflow_id>   # query del estado actual
  uv run python -m poc.run approve <workflow_id> [comentario]
  uv run python -m poc.run reject  <workflow_id> [comentario]
  uv run python -m poc.run cancel  <workflow_id> # cancela (el pipeline compensa)
  uv run python -m poc.run watch <workflow_id>   # vuelve a engancharse a uno en curso

``[pregunta]`` solo aplica a los escenarios ``cli*``. La cola se elige con
``TEMPORAL_TASK_QUEUE`` y debe coincidir con la del worker.
"""
import asyncio
import dataclasses
import sys
import time
from typing import Any

from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ApplicationError, CancelledError

from poc.cli_workflow import MultiCliWorkflow
from poc.config import TASK_QUEUE, TEMPORAL_ADDRESS
from poc.models import CliPipelineInput, Fault, PipelineInput, ReviewInput
from poc.pipeline_workflow import AgentPipelineWorkflow
from poc.review.workflow import ContentReviewWorkflow

STATE_QUERY = "get_state"  # query común a ambos workflows (se invoca por nombre)
UI_URL = "http://localhost:8233/namespaces/default/workflows"
POLL_EVERY_S = 1.5         # periodo de consulta del estado al seguir un workflow
NO_WORKER_BACKOFF_S = 3    # espera extra si la query no responde (worker parado)
MAX_ANSWER_PRINT = 1500    # caracteres de cada respuesta CLI que se imprimen

TOPIC = "Orquestación de agentes con Temporal"

SCENARIOS: dict[str, tuple[str, PipelineInput]] = {
    "happy": ("Todo va bien", PipelineInput(TOPIC)),
    "transient": ("researcher-docs da 429 tres veces; backoff 1s,2s,4s y éxito al 4º intento",
                  PipelineInput(TOPIC, faults={"researcher-docs": Fault("transient", fail_attempts=3)})),
    "exhausted": ("researcher-web falla siempre; se agotan 5 intentos -> Saga compensa",
                  PipelineInput(TOPIC, faults={"researcher-web": Fault("transient", fail_attempts=99)})),
    "fatal": ("writer da error NO reintentable -> el workflow cambia a fallback_writer",
              PipelineInput(TOPIC, faults={"writer": Fault("fatal")})),
    "timeout": ("writer se cuelga 15s sin heartbeat -> heartbeat timeout (5s) -> reintento OK",
                PipelineInput(TOPIC, faults={"writer": Fault("slow", fail_attempts=1, delay_s=15)})),
    "review": ("reviewer rechaza la 1ª ronda -> reescritura -> aprobado",
               PipelineInput(TOPIC, faults={"reviewer": Fault("reject_once")})),
    "human": ("espera aprobación humana por signal (approve/reject), timeout 120s",
              PipelineInput(TOPIC, require_approval=True)),
    "crash": ("writer trabaja 30s con checkpoints; mata el worker y relánzalo: reanuda",
              PipelineInput(TOPIC, faults={"writer": Fault("long", delay_s=30)})),
    "saga": ("notify falla tras publicar -> compensa unpublish + release_budget",
             PipelineInput(TOPIC, faults={"notify": Fault("fatal")})),
}


QUESTION = "¿Qué riesgos tiene orquestar agentes de IA con Temporal y cómo mitigarlos?"

# Escenarios con agentes reales (Claude Code, Codex, Copilot vía CLI).
CLI_SCENARIOS: dict[str, tuple[str, CliPipelineInput]] = {
    "cli": ("Los 3 CLI opinan en paralelo; síntesis con fallback claude -> codex -> copilot",
            CliPipelineInput(QUESTION)),
    "cli-flaky": ("Igual, pero codex da 429 en el 1er intento (inyectado) -> reintento real",
                  CliPipelineInput(QUESTION, faults={"codex": Fault("transient", fail_attempts=1)})),
    "cli-missing": ("Un proveedor inexistente -> CliMissing no reintentable; el resto sigue",
                    CliPipelineInput(QUESTION, providers=["gemini", "codex"], synth_chain=["gemini", "codex"])),
}

# Revisión humana fuera de Temporal: necesitan `uv run python -m poc.review.services` en marcha.
REVIEW_SCENARIOS: dict[str, tuple[str, ReviewInput]] = {
    "review-portal": ("Revisión en el portal web (http://localhost:8000): aprobar, pedir cambios o rechazar",
                      ReviewInput(TOPIC)),
    "review-timeout": ("Nadie revisa en 30 s -> se cierra la revisión en el portal y el workflow falla",
                       ReviewInput(TOPIC, review_timeout_s=30)),
    "review-codex": ("Igual que review-portal, pero redacta Codex (CLI real) aplicando el feedback",
                     ReviewInput(TOPIC, writer_provider="codex")),
}


async def connect() -> Client:
    """Conecta con el servidor Temporal configurado."""
    return await Client.connect(TEMPORAL_ADDRESS)


def _print_events(state: dict[str, Any], seen: int) -> int:
    """Imprime los eventos nuevos desde ``seen`` y devuelve el nuevo total."""
    for ev in state["events"][seen:]:
        print(f"  {ev}", flush=True)
    return len(state["events"])


async def follow(handle: WorkflowHandle) -> None:
    """Sigue un workflow (de cualquiera de los dos tipos) imprimiendo sus eventos hasta que termina."""
    seen = 0
    task = asyncio.create_task(handle.result())
    while not task.done():
        try:
            seen = _print_events(await handle.query(STATE_QUERY), seen)
        except Exception as e:  # noqa: BLE001 - p. ej. no hay worker vivo para responder la query
            print(f"  (query sin respuesta: {type(e).__name__}; ¿worker parado?)", flush=True)
            await asyncio.sleep(NO_WORKER_BACKOFF_S)
        await asyncio.wait([task], timeout=POLL_EVERY_S)
    try:
        res = task.result()
    except WorkflowFailureError as e:
        # Los workflows adjuntan su estado como detalle del ApplicationError final;
        # si no lo hay (p. ej. cancelación), se pregunta al worker.
        cause = e.cause
        if isinstance(cause, ApplicationError) and cause.details:
            st = cause.details[0]
        else:
            st = await handle.query(STATE_QUERY)
        _print_events(st, seen)
        outcome = "CANCELLED" if isinstance(cause, CancelledError) else "FAILED"
        print(f"\nRESULTADO: {outcome} -> {cause}")
        return
    st = res.get("state", res)
    _print_events(st, seen)
    if "synthesis" in res:
        for prov, ans in res["answers"].items():
            print(f"\n--- {prov} ---\n{ans[:MAX_ANSWER_PRINT]}")
        print(f"\n=== SÍNTESIS ({st['synthesis_by']}) ===\n{res['synthesis']}")
        print("\nRESULTADO: completed")
    else:
        print(f"\nRESULTADO: completed. Borrador: {st['draft']}")


def _print_list() -> None:
    """Lista los escenarios disponibles."""
    print("Simulados:")
    for name, (desc, _) in SCENARIOS.items():
        print(f"  {name:<12} {desc}")
    print("Agentes reales (CLI):")
    for name, (desc, _) in CLI_SCENARIOS.items():
        print(f"  {name:<12} {desc}")
    print("Revisión humana externa (requiere poc.review.services):")
    for name, (desc, _) in REVIEW_SCENARIOS.items():
        print(f"  {name:<15} {desc}")


async def main(argv: list[str]) -> None:
    """Punto de entrada: interpreta ``argv`` (sin el nombre del programa)."""
    cmd = argv[0] if argv else "list"
    if cmd == "list":
        _print_list()
        return
    if cmd not in ("start", "watch", "state", "approve", "reject", "cancel") or len(argv) < 2:
        print(__doc__)
        return
    client = await connect()
    if cmd == "start":
        name = argv[1]
        if name in CLI_SCENARIOS:
            desc, inp = CLI_SCENARIOS[name]
            if len(argv) > 2:
                inp = dataclasses.replace(inp, question=" ".join(argv[2:]))
            run_fn: Any = MultiCliWorkflow.run
        elif name in REVIEW_SCENARIOS:
            desc, inp = REVIEW_SCENARIOS[name]
            run_fn = ContentReviewWorkflow.run
        elif name in SCENARIOS:
            desc, inp = SCENARIOS[name]
            run_fn = AgentPipelineWorkflow.run
        else:
            print(f"Escenario desconocido: '{name}'\n")
            _print_list()
            return
        wf_id = f"agents-{name}-{int(time.time())}"
        print(f"Escenario '{name}': {desc}\nworkflow_id = {wf_id}\ncola = {TASK_QUEUE}\nUI: {UI_URL}/{wf_id}\n")
        handle = await client.start_workflow(run_fn, inp, id=wf_id, task_queue=TASK_QUEUE)
        await follow(handle)
    elif cmd == "watch":
        await follow(client.get_workflow_handle(argv[1]))
    elif cmd == "state":
        st = await client.get_workflow_handle(argv[1]).query(STATE_QUERY)
        extra = {k: v for k, v in st.items() if k not in ("step", "events")}
        print(f"step={st['step']} " + " ".join(f"{k}={v}" for k, v in extra.items()))
        _print_events(st, 0)
    elif cmd == "cancel":
        await client.get_workflow_handle(argv[1]).cancel()
        print(f"Cancelación solicitada para {argv[1]}")
    else:  # approve | reject
        h = client.get_workflow_handle(argv[1])
        sig = AgentPipelineWorkflow.approve if cmd == "approve" else AgentPipelineWorkflow.reject
        await h.signal(sig, " ".join(argv[2:]) or cmd)
        print(f"Signal '{cmd}' enviada a {argv[1]}")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
