"""Orquestador de agentes como Workflow de Temporal.

Flujo: reservar presupuesto -> 3 investigadores en paralelo -> escritor (con fallback)
-> bucle escritor/revisor -> aprobación humana opcional (signal) -> publicar -> notificar.
Si algo falla sin remedio, se ejecutan las compensaciones en orden inverso (Saga).

El código del workflow es determinista: el estado (self.state) se reconstruye
reproduciendo el historial de eventos si el worker se reinicia.
"""
import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from poc import agents
    from poc.models import AgentResult, AgentTask, Fault, PipelineInput

# Política para llamadas a LLM: backoff exponencial 1s, 2s, 4s, 8s... máx 5 intentos.
LLM_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=10),
    maximum_attempts=5,
    non_retryable_error_types=["InvalidPrompt"],
)
LLM_OPTS = dict(
    start_to_close_timeout=timedelta(seconds=60),  # tope por intento
    heartbeat_timeout=timedelta(seconds=5),        # detecta agentes colgados o workers muertos
    retry_policy=LLM_RETRY,
)
SIDE_EFFECT_OPTS = dict(
    start_to_close_timeout=timedelta(seconds=30),
    heartbeat_timeout=timedelta(seconds=5),
    retry_policy=RetryPolicy(maximum_attempts=3, non_retryable_error_types=["InvalidPrompt"]),
)


@workflow.defn
class AgentPipelineWorkflow:
    def __init__(self) -> None:
        self.state: dict = {"step": "init", "events": [], "draft": None, "review_round": 0, "approval": None}
        self._approval: bool | None = None

    # ---------- interacción externa ----------
    @workflow.query
    def get_state(self) -> dict:
        return self.state

    @workflow.signal
    def approve(self, comment: str = "") -> None:
        self._approval = True
        self._event(f"signal approve: {comment}")

    @workflow.signal
    def reject(self, comment: str = "") -> None:
        self._approval = False
        self._event(f"signal reject: {comment}")

    # ---------- helpers ----------
    def _event(self, msg: str) -> None:
        self.state["events"].append(f"{workflow.now().strftime('%H:%M:%S')} {msg}")

    def _step(self, step: str) -> None:
        self.state["step"] = step
        self._event(f"-> {step}")

    def _task(self, inp: PipelineInput, agent: str, prompt: str) -> AgentTask:
        return AgentTask(agent=agent, prompt=prompt, fault=inp.faults.get(agent, Fault()))

    def _done(self, r: AgentResult) -> AgentResult:
        extra = f" (tras {r.attempt} intentos)" if r.attempt > 1 else ""
        self._event(f"{r.agent} OK{extra}")
        return r

    # ---------- orquestación ----------
    @workflow.run
    async def run(self, inp: PipelineInput) -> dict:
        compensations: list = []
        try:
            self._step("reserve_budget")
            await workflow.execute_activity(agents.reserve_budget, self._task(inp, "budget", inp.topic), **SIDE_EFFECT_OPTS)
            compensations.append(agents.release_budget)

            # 1) Fan-out: tres agentes investigadores en paralelo, cada uno con sus reintentos.
            self._step("research")
            research = await asyncio.gather(*[
                workflow.execute_activity(agents.research_agent, self._task(inp, f"researcher-{src}", inp.topic), **LLM_OPTS)
                for src in ("web", "docs", "code")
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
                    agents.reviewer_agent, self._task(inp, "reviewer", f"[ronda {rnd}] {draft}"), **LLM_OPTS))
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
            path = await workflow.execute_activity(agents.publish, self._task(inp, "publisher", draft), **SIDE_EFFECT_OPTS)
            compensations.append(agents.unpublish)

            self._step("notify")
            await workflow.execute_activity(agents.notify, self._task(inp, "notify", path), **SIDE_EFFECT_OPTS)

            self._step("completed")
            return self.state

        except Exception as err:  # noqa: BLE001
            cause = err.cause if isinstance(err, ActivityError) and err.cause else err
            self._event(f"ERROR: {cause}")
            self._step("compensating")
            for comp in reversed(compensations):
                await workflow.execute_activity(comp, self._task(inp, "saga", inp.topic), **SIDE_EFFECT_OPTS)
                self._event(f"compensado: {comp.__name__}")
            self._step("failed")
            raise ApplicationError(f"Pipeline fallido: {cause}", self.state, non_retryable=True) from err

    async def _write(self, inp: PipelineInput, prompt: str) -> str:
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
