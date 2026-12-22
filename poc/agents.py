"""Agentes = Activities de Temporal.

Cada agente simula una llamada a un LLM/herramienta (latencia + salida de texto).
Todo lo no determinista (red, LLM, ficheros) vive aquí, nunca en el workflow.
Los fallos se deciden con `activity.info().attempt`, así son reproducibles.
"""
import asyncio
from pathlib import Path

from temporalio import activity
from temporalio.exceptions import ApplicationError

from poc.models import AgentResult, AgentTask

OUT_DIR = Path(__file__).resolve().parent.parent / "out"


def _log(task: AgentTask, msg: str) -> None:
    info = activity.info()
    activity.logger.info(f"[{task.agent}] intento {info.attempt}: {msg}")


async def _work(task: AgentTask, seconds: float = 1.0) -> None:
    """Simula la llamada al LLM aplicando el fallo inyectado."""
    info = activity.info()
    f = task.fault

    if f.mode == "transient" and info.attempt <= f.fail_attempts:
        await asyncio.sleep(0.3)
        _log(task, "429 rate limited -> error reintentable")
        raise ApplicationError(f"{task.agent}: 429 rate limited", type="RateLimited")

    if f.mode == "fatal":
        _log(task, "petición inválida -> error NO reintentable")
        raise ApplicationError(f"{task.agent}: prompt inválido", type="InvalidPrompt", non_retryable=True)

    if f.mode == "slow" and info.attempt <= f.fail_attempts:
        _log(task, f"se cuelga {f.delay_s}s sin heartbeat (provocará timeout)")
        await asyncio.sleep(f.delay_s)

    if f.mode == "long":
        # Reanuda desde el último checkpoint guardado con heartbeat (si lo hay).
        start = int(info.heartbeat_details[0]) if info.heartbeat_details else 0
        if start:
            _log(task, f"reanudando desde checkpoint {start}/{int(f.delay_s)}")
        for i in range(start, int(f.delay_s)):
            activity.heartbeat(i)
            if i % 5 == 0:
                _log(task, f"progreso {i}/{int(f.delay_s)}")
            await asyncio.sleep(1)
        return

    # Camino normal: latencia de LLM con heartbeats.
    steps = max(1, int(seconds / 0.5))
    for _ in range(steps):
        activity.heartbeat()
        await asyncio.sleep(0.5)


@activity.defn
async def research_agent(task: AgentTask) -> AgentResult:
    await _work(task, 1.5)
    _log(task, "OK")
    return AgentResult(task.agent, f"Hallazgos de {task.agent} sobre '{task.prompt}'", activity.info().attempt)


@activity.defn
async def writer_agent(task: AgentTask) -> AgentResult:
    await _work(task, 2)
    _log(task, "OK")
    return AgentResult(task.agent, f"BORRADOR basado en: {task.prompt[:120]}...", activity.info().attempt)


@activity.defn
async def fallback_writer_agent(task: AgentTask) -> AgentResult:
    await _work(task, 1)
    _log(task, "OK (modelo de respaldo)")
    return AgentResult(task.agent, f"BORRADOR (fallback) sobre: {task.prompt[:80]}...", activity.info().attempt)


@activity.defn
async def reviewer_agent(task: AgentTask) -> AgentResult:
    await _work(task, 1)
    first_round = "[ronda 1]" in task.prompt
    verdict = "CHANGES: añade ejemplos" if (task.fault.mode == "reject_once" and first_round) else "APPROVED"
    _log(task, verdict)
    return AgentResult(task.agent, verdict, activity.info().attempt)


# --- Efectos laterales con compensación (patrón Saga) -------------------------

@activity.defn
async def reserve_budget(task: AgentTask) -> str:
    await _work(task, 0.5)
    _log(task, "reservados 50k tokens de presupuesto")
    return "budget-50k"


@activity.defn
async def release_budget(task: AgentTask) -> str:
    _log(task, "COMPENSACIÓN: liberado presupuesto de tokens")
    return "released"


@activity.defn
async def publish(task: AgentTask) -> str:
    await _work(task, 0.5)
    OUT_DIR.mkdir(exist_ok=True)
    path = OUT_DIR / f"{activity.info().workflow_id}.md"
    path.write_text(task.prompt, encoding="utf-8")  # idempotente: reescribir es seguro
    _log(task, f"publicado en {path.name}")
    return str(path)


@activity.defn
async def unpublish(task: AgentTask) -> str:
    path = OUT_DIR / f"{activity.info().workflow_id}.md"
    path.unlink(missing_ok=True)
    _log(task, f"COMPENSACIÓN: despublicado {path.name}")
    return "unpublished"


@activity.defn
async def notify(task: AgentTask) -> str:
    await _work(task, 0.5)
    _log(task, "notificación enviada")
    return "notified"


ALL_ACTIVITIES = [
    research_agent, writer_agent, fallback_writer_agent, reviewer_agent,
    reserve_budget, release_budget, publish, unpublish, notify,
]
