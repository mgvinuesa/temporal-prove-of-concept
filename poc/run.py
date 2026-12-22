"""Lanzador de escenarios y herramientas de inspección.

  uv run python -m poc.run list
  uv run python -m poc.run start <escenario>     # lanza y sigue el estado en vivo
  uv run python -m poc.run state <workflow_id>   # query del estado actual
  uv run python -m poc.run approve <workflow_id> [comentario]
  uv run python -m poc.run reject  <workflow_id> [comentario]
  uv run python -m poc.run watch <workflow_id>   # vuelve a engancharse a uno en curso
"""
import asyncio
import sys
import time

from temporalio.client import Client, WorkflowFailureError, WorkflowHandle

from poc.config import TASK_QUEUE, TEMPORAL_ADDRESS
from poc.models import CliPipelineInput, Fault, PipelineInput
from poc.cli_workflow import MultiCliWorkflow
from poc.pipeline_workflow import AgentPipelineWorkflow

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


async def connect() -> Client:
    return await Client.connect(TEMPORAL_ADDRESS)


async def follow(handle: WorkflowHandle) -> None:
    seen = 0
    task = asyncio.create_task(handle.result())
    while not task.done():
        try:
            st = await handle.query(AgentPipelineWorkflow.get_state)
            for ev in st["events"][seen:]:
                print(f"  {ev}", flush=True)
            seen = len(st["events"])
        except Exception as e:  # p.ej. no hay worker vivo para responder la query
            print(f"  (query sin respuesta: {type(e).__name__}; ¿worker parado?)", flush=True)
            await asyncio.sleep(3)
        await asyncio.wait([task], timeout=1.5)
    try:
        res = task.result()
        st = res.get("state", res)
        for ev in st["events"][seen:]:
            print(f"  {ev}", flush=True)
        if "synthesis" in res:
            for prov, ans in res["answers"].items():
                print(f"\n--- {prov} ---\n{ans[:1500]}")
            print(f"\n=== SÍNTESIS ({st['synthesis_by']}) ===\n{res['synthesis']}")
            print("\nRESULTADO: completed")
        else:
            print(f"\nRESULTADO: completed. Borrador: {st['draft']}")
    except WorkflowFailureError as e:
        st = await handle.query(AgentPipelineWorkflow.get_state)
        for ev in st["events"][seen:]:
            print(f"  {ev}", flush=True)
        print(f"\nRESULTADO: FAILED -> {e.cause}")


async def main(argv: list[str]) -> None:
    cmd = argv[0] if argv else "list"
    if cmd == "list":
        print("Simulados:")
        for name, (desc, _) in SCENARIOS.items():
            print(f"  {name:<12} {desc}")
        print("Agentes reales (CLI):")
        for name, (desc, _) in CLI_SCENARIOS.items():
            print(f"  {name:<12} {desc}")
        return
    client = await connect()
    if cmd == "start":
        name = argv[1]
        wf_id = f"agents-{name}-{int(time.time())}"
        if name in CLI_SCENARIOS:
            desc, inp = CLI_SCENARIOS[name]
            if len(argv) > 2:
                inp.question = " ".join(argv[2:])
            run_fn = MultiCliWorkflow.run
        else:
            desc, inp = SCENARIOS[name]
            run_fn = AgentPipelineWorkflow.run
        print(f"Escenario '{name}': {desc}\nworkflow_id = {wf_id}\nUI: http://localhost:8233/namespaces/default/workflows/{wf_id}\n")
        handle = await client.start_workflow(run_fn, inp, id=wf_id, task_queue=TASK_QUEUE)
        await follow(handle)
    elif cmd == "watch":
        await follow(client.get_workflow_handle(argv[1]))
    elif cmd == "state":
        st = await client.get_workflow_handle(argv[1]).query(AgentPipelineWorkflow.get_state)
        print(f"step={st['step']} review_round={st['review_round']} approval={st['approval']}")
        for ev in st["events"]:
            print(f"  {ev}")
    elif cmd in ("approve", "reject"):
        h = client.get_workflow_handle(argv[1])
        sig = AgentPipelineWorkflow.approve if cmd == "approve" else AgentPipelineWorkflow.reject
        await h.signal(sig, " ".join(argv[2:]) or cmd)
        print(f"Signal '{cmd}' enviada a {argv[1]}")
    else:
        print(__doc__)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
