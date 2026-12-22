"""Orquestador de agentes simulados como Workflow de Temporal (``AgentPipelineWorkflow``).

Flujo: reservar presupuesto -> 3 investigadores en paralelo -> escritor (con fallback)
-> bucle escritor/revisor -> aprobación humana opcional (signal) -> publicar -> notificar.
Si algo falla sin remedio, o el workflow se cancela, se ejecutan las compensaciones
en orden inverso (Saga).

El código del workflow es determinista: el estado (``self.state``) se reconstruye
reproduciendo el historial de eventos si el worker se reinicia.
"""
import asyncio
from datetime import timedelta
from typing import Any, Callable

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, is_cancelled_exception

from poc.workflow_state import EventLog

with workflow.unsafe.imports_passed_through():
    from poc import agents
    from poc.models import AgentResult, AgentTask, ErrorType, Fault, PipelineInput

# Política para llamadas a LLM: backoff exponencial 1s, 2s, 4s, 8s (tope 10s), máx 5 intentos.
# InvalidPrompt ya llega con non_retryable=True; listarlo aquí lo hace explícito en la política.
LLM_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=10),
    maximum_attempts=5,
    non_retryable_error_types=[ErrorType.INVALID_PROMPT],
)
LLM_OPTS: dict[str, Any] = dict(
    start_to_close_timeout=timedelta(seconds=60),  # tope por intento
    heartbeat_timeout=timedelta(seconds=5),        # detecta agentes colgados o workers muertos
    retry_policy=LLM_RETRY,
)
SIDE_EFFECT_OPTS: dict[str, Any] = dict(
    start_to_close_timeout=timedelta(seconds=30),
    heartbeat_timeout=timedelta(seconds=5),
    retry_policy=RetryPolicy(maximum_attempts=3, non_retryable_error_types=[ErrorType.INVALID_PROMPT]),
)

RESEARCH_SOURCES = ("web", "docs", "code")


@workflow.defn
class AgentPipelineWorkflow(EventLog):
    """Pipeline multiagente con reintentos, fallback, revisión, aprobación humana y Saga."""

    def __init__(self) -> None:
        self._init_state(draft=None, review_round=0, approval=None)
        self._approval: bool | None = None

    # ---------- interacción externa ----------
    @workflow.query
    def get_state(self) -> dict[str, Any]:
        """Estado actual: ``step``, ``events``, ``draft``, ``review_round`` y ``approval``."""
        return self.state

    @workflow.signal
    def approve(self, comment: str = "") -> None:
        """Aprobación humana: desbloquea la publicación."""
        self._approval = True
        self._event(f"signal approve: {comment}")

    @workflow.signal
    def reject(self, comment: str = "") -> None:
        """Rechazo humano: el pipeline falla y compensa."""
        self._approval = False
        self._event(f"signal reject: {comment}")

    # ---------- helpers ----------
    def _task(self, inp: PipelineInput, agent: str, prompt: str, review_round: int = 0) -> AgentTask:
        """Construye la entrada de un agente con el fallo que le corresponda."""
        return AgentTask(agent=agent, prompt=prompt, fault=inp.faults.get(agent, Fault()),
                         review_round=review_round)

    def _done(self, r: AgentResult) -> AgentResult:
        """Registra el éxito de un agente (y cuántos intentos necesitó)."""
        extra = f" (tras {r.attempt} intentos)" if r.attempt > 1 else ""
        self._event(f"{r.agent} OK{extra}")
        return r

    # ---------- orquestación ----------
    @workflow.run
    async def run(self, inp: PipelineInput) -> dict[str, Any]:
        """Ejecuta el pipeline y devuelve el estado final; si falla, compensa y lanza ``ApplicationError``."""
        compensations: list[Callable[..., Any]] = []
        try:
            self._step("reserve_budget")
            await workflow.execute_activity(agents.reserve_budget, self._task(inp, "budget", inp.topic),
                                            **SIDE_EFFECT_OPTS)
            compensations.append(agents.release_budget)

            # 1) Fan-out: tres agentes investigadores en paralelo, cada uno con sus reintentos.
            self._step("research")
            research = await asyncio.gather(*[
                workflow.execute_activity(agents.research_agent, self._task(inp, f"researcher-{src}", inp.topic),
                                          **LLM_OPTS)
                for src in RESEARCH_SOURCES
            ])
            notes = " | ".join(self._done(r).output for r in research)

            # 2) Escritor con fallback si el error es no reintentable.
            self._step("write")
            draft = await self._write(inp, notes)

            # 3) Bucle escritor/revisor.
            for rnd in range(1, inp.max_review_rounds + 1):
                self._step(f"review (ronda {rnd})")
                self.state["review_round"] = rnd
                review = self._done(await workflow.execute_activity(
                    agents.reviewer_agent, self._task(inp, "reviewer", draft, review_round=rnd), **LLM_OPTS))
                if review.output == "APPROVED":
                    break
                self._event(f"revisor pide cambios: {review.output}")
                self._step("rewrite")
                draft = await self._write(inp, f"{notes} || feedback: {review.output}")
            else:
                raise ApplicationError("El revisor no aprobó tras el máximo de rondas", non_retryable=True)
            self.state["draft"] = draft

            # 4) Human-in-the-loop: espera una signal (puede durar horas/días sin consumir recursos).
            if inp.require_approval:
                self._step("waiting_approval")
                try:
                    await workflow.wait_condition(lambda: self._approval is not None,
                                                  timeout=timedelta(seconds=inp.approval_timeout_s))
                except asyncio.TimeoutError:
                    self._event("timeout de aprobación")
                    self._approval = False
                self.state["approval"] = self._approval
                if not self._approval:
                    raise ApplicationError("Rechazado por el humano o sin respuesta", non_retryable=True)

            # 5) Efectos laterales finales.
            self._step("publish")
            path = await workflow.execute_activity(agents.publish, self._task(inp, "publisher", draft),
                                                   **SIDE_EFFECT_OPTS)
            compensations.append(agents.unpublish)

            self._step("notify")
            await workflow.execute_activity(agents.notify, self._task(inp, "notify", path), **SIDE_EFFECT_OPTS)

            self._step("completed")
            return self.state

        except (Exception, asyncio.CancelledError) as err:  # noqa: BLE001 - cualquier fallo dispara la Saga
            # CancelledError no hereda de Exception: hay que capturarlo aparte para
            # que cancelar el workflow también compense lo ya hecho.
            if is_cancelled_exception(err):
                self._event("workflow cancelado")
                await self._compensate(inp, compensations)
                self._step("cancelled")
                raise
            cause = err.cause if isinstance(err, ActivityError) and err.cause else err
            self._event(f"ERROR: {cause}")
            await self._compensate(inp, compensations)
            self._step("failed")
            raise ApplicationError(f"Pipeline fallido: {cause}", self.state, non_retryable=True) from err

    async def _compensate(self, inp: PipelineInput, compensations: list[Callable[..., Any]]) -> None:
        """Ejecuta las compensaciones en orden inverso; si una falla, lo registra y sigue con las demás."""
        self._step("compensating")
        for comp in reversed(compensations):
            try:
                await workflow.execute_activity(comp, self._task(inp, "saga", inp.topic), **SIDE_EFFECT_OPTS)
                self._event(f"compensado: {comp.__name__}")
            except ActivityError as e:
                self._event(f"compensación FALLIDA: {comp.__name__}: {e.cause or e}")

    async def _write(self, inp: PipelineInput, prompt: str) -> str:
        """Llama al escritor; si falla con error no reintentable, usa ``fallback_writer_agent``."""
        try:
            r = await workflow.execute_activity(agents.writer_agent, self._task(inp, "writer", prompt), **LLM_OPTS)
        except ActivityError as e:
            if isinstance(e.cause, ApplicationError) and e.cause.non_retryable:
                self._event(f"writer falló sin reintento ({e.cause.type}) -> usando fallback_writer")
                r = await workflow.execute_activity(
                    agents.fallback_writer_agent, self._task(inp, "fallback_writer", prompt), **LLM_OPTS)
            else:
                raise
        return self._done(r).output
