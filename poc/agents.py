"""Agentes simulados = Activities de Temporal.

Cada agente simula una llamada a un LLM/herramienta (latencia + salida de texto).
Todo lo no determinista (red, LLM, ficheros) vive aquí, nunca en el workflow.
Los fallos se deciden con ``activity.info().attempt``, así son reproducibles.
"""
import asyncio
from pathlib import Path

from temporalio import activity
from temporalio.exceptions import ApplicationError

from poc.models import AgentResult, AgentTask, ErrorType

OUT_DIR = Path(__file__).resolve().parent.parent / "out"

HEARTBEAT_EVERY_S = 0.5   # periodo de heartbeat en el camino normal (< heartbeat_timeout)
RATE_LIMIT_DELAY_S = 0.3  # latencia antes de devolver el 429 simulado
PROGRESS_LOG_EVERY = 5    # en modo ``long``, log de progreso cada N segundos


def _log(task: AgentTask, msg: str) -> None:
    """Log de la activity con agente e intento."""
    activity.logger.info(f"[{task.agent}] intento {activity.info().attempt}: {msg}")


async def _work(task: AgentTask, seconds: float = 1.0) -> None:
    """Simula la llamada al LLM (``seconds`` de latencia) aplicando el fallo inyectado.

    Args:
        task: entrada del agente; ``task.fault`` decide el fallo (ver ``models.Fault``).
        seconds: latencia simulada en el camino normal, con heartbeat cada ``HEARTBEAT_EVERY_S``.

    Raises:
        ApplicationError: ``RateLimited`` (reintentable) o ``InvalidPrompt`` (no
            reintentable) si se le inyecta un fallo ``transient`` o ``fatal``.
    """
    info = activity.info()
    f = task.fault

    if f.mode == "transient" and info.attempt <= f.fail_attempts:
        await asyncio.sleep(RATE_LIMIT_DELAY_S)
        _log(task, "429 rate limited -> error reintentable")
        raise ApplicationError(f"{task.agent}: 429 rate limited", type=ErrorType.RATE_LIMITED)

    if f.mode == "fatal":
        _log(task, "petición inválida -> error NO reintentable")
        raise ApplicationError(f"{task.agent}: prompt inválido", type=ErrorType.INVALID_PROMPT, non_retryable=True)

    if f.mode == "slow" and info.attempt <= f.fail_attempts:
        _log(task, f"se cuelga {f.delay_s}s sin heartbeat (provocará timeout)")
        await asyncio.sleep(f.delay_s)

    if f.mode == "long":
        # Reanuda desde el último checkpoint guardado con heartbeat (si lo hay).
        total = int(f.delay_s)
        start = int(info.heartbeat_details[0]) if info.heartbeat_details else 0
        if start:
            _log(task, f"reanudando desde checkpoint {start}/{total}")
        for i in range(start, total):
            activity.heartbeat(i)  # el detalle del heartbeat es el checkpoint
            if i % PROGRESS_LOG_EVERY == 0:
                _log(task, f"progreso {i}/{total}")
            await asyncio.sleep(1)
        return

    # Camino normal: latencia de LLM con heartbeats.
    for _ in range(max(1, int(seconds / HEARTBEAT_EVERY_S))):
        activity.heartbeat()
        await asyncio.sleep(HEARTBEAT_EVERY_S)


@activity.defn
async def research_agent(task: AgentTask) -> AgentResult:
    """Investigador: devuelve hallazgos sobre ``task.prompt``.

    Returns:
        ``AgentResult`` con el texto de los hallazgos y el intento en que se lograron.

    Raises:
        ApplicationError: ``RateLimited`` (reintentable) o ``InvalidPrompt`` (no
            reintentable) si se le inyecta un fallo ``transient`` o ``fatal``.
    """
    await _work(task, 1.5)
    _log(task, "OK")
    return AgentResult(task.agent, f"Hallazgos de {task.agent} sobre '{task.prompt}'", activity.info().attempt)


@activity.defn
async def writer_agent(task: AgentTask) -> AgentResult:
    """Escritor principal: redacta un borrador a partir de las notas de ``task.prompt``.

    Returns:
        ``AgentResult`` con el borrador.

    Raises:
        ApplicationError: ``RateLimited`` (reintentable) o ``InvalidPrompt`` (no
            reintentable) si se le inyecta un fallo ``transient`` o ``fatal``.
    """
    await _work(task, 2)
    _log(task, "OK")
    return AgentResult(task.agent, f"BORRADOR basado en: {task.prompt[:120]}...", activity.info().attempt)


@activity.defn
async def fallback_writer_agent(task: AgentTask) -> AgentResult:
    """Escritor de respaldo (otro modelo) que usa el workflow si el principal falla sin remedio.

    Returns:
        ``AgentResult`` con el borrador alternativo.
    """
    await _work(task, 1)
    _log(task, "OK (modelo de respaldo)")
    return AgentResult(task.agent, f"BORRADOR (fallback) sobre: {task.prompt[:80]}...", activity.info().attempt)


@activity.defn
async def reviewer_agent(task: AgentTask) -> AgentResult:
    """Revisor del borrador recibido en ``task.prompt``.

    Returns:
        ``AgentResult`` cuyo ``output`` es ``APPROVED`` o ``CHANGES: <motivo>``. Con el
        fallo ``reject_once`` pide cambios cuando ``task.review_round`` es 1.

    Raises:
        ApplicationError: ``RateLimited`` (reintentable) o ``InvalidPrompt`` (no
            reintentable) si se le inyecta un fallo ``transient`` o ``fatal``.
    """
    await _work(task, 1)
    reject = task.fault.mode == "reject_once" and task.review_round == 1
    verdict = "CHANGES: añade ejemplos" if reject else "APPROVED"
    _log(task, verdict)
    return AgentResult(task.agent, verdict, activity.info().attempt)


# --- Efectos laterales con compensación (patrón Saga) -------------------------

@activity.defn
async def reserve_budget(task: AgentTask) -> str:
    """Reserva presupuesto de tokens. Se compensa con ``release_budget``.

    Returns:
        Identificador de la reserva.

    Raises:
        ApplicationError: ``RateLimited`` (reintentable) o ``InvalidPrompt`` (no
            reintentable) si se le inyecta un fallo ``transient`` o ``fatal``.
    """
    await _work(task, 0.5)
    _log(task, "reservados 50k tokens de presupuesto")
    return "budget-50k"


@activity.defn
async def release_budget(task: AgentTask) -> str:
    """Compensación de ``reserve_budget``."""
    _log(task, "COMPENSACIÓN: liberado presupuesto de tokens")
    return "released"


@activity.defn
async def publish(task: AgentTask) -> str:
    """Escribe el borrador ``task.prompt`` en ``out/<workflow_id>.md``. Se compensa con ``unpublish``.

    Es idempotente: si Temporal la reintenta, reescribe el mismo fichero.

    Returns:
        Ruta absoluta del fichero publicado.

    Raises:
        ApplicationError: ``RateLimited`` (reintentable) o ``InvalidPrompt`` (no
            reintentable) si se le inyecta un fallo ``transient`` o ``fatal``.
    """
    await _work(task, 0.5)
    OUT_DIR.mkdir(exist_ok=True)
    path = OUT_DIR / f"{activity.info().workflow_id}.md"
    path.write_text(task.prompt, encoding="utf-8")  # idempotente: reescribir es seguro
    _log(task, f"publicado en {path.name}")
    return str(path)


@activity.defn
async def unpublish(task: AgentTask) -> str:
    """Compensación de ``publish``: borra el fichero publicado (idempotente)."""
    path = OUT_DIR / f"{activity.info().workflow_id}.md"
    path.unlink(missing_ok=True)
    _log(task, f"COMPENSACIÓN: despublicado {path.name}")
    return "unpublished"


@activity.defn
async def notify(task: AgentTask) -> str:
    """Notifica la publicación (último paso; si falla, se compensa todo lo anterior).

    Args:
        task: ``task.prompt`` lleva la ruta del contenido publicado.

    Raises:
        ApplicationError: ``RateLimited`` (reintentable) o ``InvalidPrompt`` (no
            reintentable) si se le inyecta un fallo ``transient`` o ``fatal``.
    """
    await _work(task, 0.5)
    _log(task, "notificación enviada")
    return "notified"


ALL_ACTIVITIES = [
    research_agent, writer_agent, fallback_writer_agent, reviewer_agent,
    reserve_budget, release_budget, publish, unpublish, notify,
]
