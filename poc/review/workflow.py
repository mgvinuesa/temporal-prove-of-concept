"""``ContentReviewWorkflow``: redacción con revisión humana fuera de Temporal.

Por cada ronda:
  1. redacta un borrador (simulado o con un CLI real) aplicando el feedback acumulado;
  2. envía un webhook al portal de revisión (activity con reintentos: si el portal
     está caído, se reintenta con backoff sin perder el estado);
  3. espera la decisión, que llega como **Update** desde el gateway de callbacks.
     El validador rechaza decisiones de rondas antiguas o duplicadas, así el portal
     recibe un error inmediato en lugar de un éxito silencioso.

``approved`` publica, ``changes_requested`` abre otra ronda con el comentario como
feedback, ``rejected`` termina en fallo. Si nadie decide a tiempo, se cierra la
revisión en el portal y el workflow falla con ``ReviewTimeout``.
"""
import asyncio
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ApplicationError

from poc.workflow_state import EventLog

with workflow.unsafe.imports_passed_through():
    from poc import agents
    from poc.cli_agents import run_cli_agent
    from poc.models import (AgentTask, CliTask, DraftTask, ErrorType, ReviewDecision, ReviewInput,
                            ReviewOutcome, ReviewRequest)
    from poc.review import activities

WEBHOOK_OPTS: dict[str, Any] = dict(
    start_to_close_timeout=timedelta(seconds=30),
    # El portal puede estar caído un rato: reintentos 2s, 4s, 8s... (tope 30s) durante 10 min.
    schedule_to_close_timeout=timedelta(minutes=10),
    retry_policy=RetryPolicy(initial_interval=timedelta(seconds=2), backoff_coefficient=2.0,
                             maximum_interval=timedelta(seconds=30),
                             non_retryable_error_types=[ErrorType.PORTAL_REJECTED]),
)
WRITE_OPTS: dict[str, Any] = dict(start_to_close_timeout=timedelta(seconds=60),
                                  retry_policy=RetryPolicy(maximum_attempts=3))
CLI_WRITE_OPTS: dict[str, Any] = dict(start_to_close_timeout=timedelta(minutes=5),
                                      heartbeat_timeout=timedelta(seconds=30),
                                      retry_policy=RetryPolicy(maximum_attempts=2,
                                                               non_retryable_error_types=[ErrorType.AUTH,
                                                                                          ErrorType.CLI_MISSING]))
CLOSE_OPTS: dict[str, Any] = dict(start_to_close_timeout=timedelta(seconds=30),
                                  retry_policy=RetryPolicy(maximum_attempts=3))
PUBLISH_OPTS: dict[str, Any] = dict(start_to_close_timeout=timedelta(seconds=30),
                                    heartbeat_timeout=timedelta(seconds=5),
                                    retry_policy=RetryPolicy(maximum_attempts=3))


@workflow.defn
class ContentReviewWorkflow(EventLog):
    """Redacta contenido y lo itera con un revisor humano que trabaja en un portal externo."""

    def __init__(self) -> None:
        self._init_state(round=0, pending_review=None, review_url=None, reviews=[], draft=None)
        self._pending: str | None = None
        self._decision: ReviewDecision | None = None

    @workflow.query
    def get_state(self) -> dict[str, Any]:
        """Estado: ``step``, ``events``, ``round``, ``pending_review``, ``review_url``, ``reviews``, ``draft``."""
        return self.state

    # ---------- entrada de la decisión (desde el gateway) ----------
    @workflow.update
    async def submit_review(self, decision: ReviewDecision) -> str:
        """Registra la decisión del revisor para la revisión pendiente."""
        self._decision = decision
        self._pending = None
        self.state["pending_review"] = None
        self._event(f"decisión recibida de {decision.reviewer}: {decision.decision}"
                    + (f" — «{decision.comment}»" if decision.comment else ""))
        return f"Decisión '{decision.decision}' registrada en la ronda {self.state['round']}"

    @submit_review.validator
    def _validate_review(self, decision: ReviewDecision) -> None:
        """Rechaza (sin tocar el historial) decisiones no pendientes, inválidas o sin comentario."""
        if self._pending is None or decision.review_id != self._pending:
            raise ValueError(f"La revisión {decision.review_id} no está pendiente "
                             f"(pendiente: {self._pending})")
        if decision.decision not in ReviewOutcome.ALL:
            raise ValueError(f"Decisión desconocida: {decision.decision}")
        if decision.decision == ReviewOutcome.CHANGES_REQUESTED and not decision.comment.strip():
            raise ValueError("Pedir cambios requiere un comentario")

    # ---------- orquestación ----------
    @workflow.run
    async def run(self, inp: ReviewInput) -> dict[str, Any]:
        """Ejecuta rondas de redacción y revisión hasta que el revisor decide.

        Returns:
            El estado final (``self.state``) si el contenido se aprueba y publica.

        Raises:
            ApplicationError: ``ReviewRejected`` si el revisor rechaza, ``ReviewTimeout``
                si nadie decide a tiempo y ``MaxRounds`` si se agotan las rondas. Todos
                llevan el estado como detalle y no son reintentables.
        """
        wf_id = workflow.info().workflow_id
        feedback: list[str] = []
        draft = ""
        for rnd in range(1, inp.max_rounds + 1):
            self.state["round"] = rnd
            self._step(f"draft (ronda {rnd})")
            draft = await self._draft(inp, DraftTask(inp.topic, rnd, feedback, draft))
            self.state["draft"] = draft

            review_id = f"{wf_id}-r{rnd}"
            self._step("send_review_webhook")
            self._pending, self._decision = review_id, None
            self.state["pending_review"] = review_id
            url = await workflow.execute_activity(
                activities.send_review_webhook,
                ReviewRequest(review_id, wf_id, rnd, f"{inp.topic} (v{rnd})", draft), **WEBHOOK_OPTS)
            self.state["review_url"] = url
            self._event(f"revisión publicada en el portal: {url}")

            self._step("waiting_human_review")
            try:
                await workflow.wait_condition(lambda: self._decision is not None,
                                              timeout=timedelta(seconds=inp.review_timeout_s))
            except asyncio.TimeoutError:
                self._event(f"sin decisión en {inp.review_timeout_s}s")
                self._pending = None
                await workflow.execute_activity(activities.close_review, args=[review_id, "timeout"], **CLOSE_OPTS)
                self._step("expired")
                raise ApplicationError("Nadie revisó el contenido a tiempo", self.state,
                                       type="ReviewTimeout", non_retryable=True)

            d = self._decision
            assert d is not None
            self.state["reviews"].append({"round": rnd, "decision": d.decision,
                                          "comment": d.comment, "reviewer": d.reviewer})
            if d.decision == ReviewOutcome.APPROVED:
                self._step("publish")
                path = await workflow.execute_activity(agents.publish, AgentTask("publisher", draft), **PUBLISH_OPTS)
                self._event(f"publicado en {path}")
                self._step("completed")
                return self.state
            if d.decision == ReviewOutcome.REJECTED:
                self._step("rejected")
                raise ApplicationError(f"Rechazado por {d.reviewer}: {d.comment}", self.state,
                                       type="ReviewRejected", non_retryable=True)
            feedback.append(d.comment)  # changes_requested -> nueva ronda

        self._step("failed")
        raise ApplicationError(f"Sin aprobación tras {inp.max_rounds} rondas", self.state,
                               type="MaxRounds", non_retryable=True)

    async def _draft(self, inp: ReviewInput, task: DraftTask) -> str:
        """Redacta con el agente simulado o, si ``writer_provider`` está definido, con un CLI real."""
        if not inp.writer_provider:
            return await workflow.execute_activity(activities.draft_content, task, **WRITE_OPTS)
        prompt = (f"Redacta en español un texto breve en Markdown (máx. 200 palabras) sobre: {task.topic}.\n"
                  "Devuelve solo el texto, sin usar herramientas ni modificar ficheros.")
        if task.feedback:
            prompt += ("\n\nVersión anterior:\n" + task.previous_draft +
                       "\n\nAplica estos comentarios del revisor:\n" + "\n".join(f"- {f}" for f in task.feedback))
        r = await workflow.execute_activity(run_cli_agent, CliTask(inp.writer_provider, "writer", prompt),
                                            **CLI_WRITE_OPTS)
        self._event(f"borrador redactado por {r.provider} en {r.seconds}s")
        return r.output
