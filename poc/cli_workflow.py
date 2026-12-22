"""Workflow con agentes reales (``MultiCliWorkflow``): Claude Code, Codex y Copilot.

1) Fan-out: la misma pregunta a los CLI en paralelo. Se toleran fallos parciales
   (basta con una respuesta).
2) Síntesis: cadena de fallback entre proveedores. Si el preferido da un error no
   reintentable (p. ej. login caducado) o agota reintentos, pasa al siguiente.
"""
import asyncio
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

from poc.workflow_state import EventLog

with workflow.unsafe.imports_passed_through():
    from poc.cli_agents import run_cli_agent
    from poc.models import CliPipelineInput, CliResult, CliTask, ErrorType, Fault

CLI_OPTS: dict[str, Any] = dict(
    start_to_close_timeout=timedelta(minutes=5),   # los CLI tardan 1-2 min en responder
    heartbeat_timeout=timedelta(seconds=30),       # la activity hace heartbeat cada 5 s
    retry_policy=RetryPolicy(
        initial_interval=timedelta(seconds=5), backoff_coefficient=2.0,
        maximum_interval=timedelta(seconds=30), maximum_attempts=3,
        non_retryable_error_types=[ErrorType.AUTH, ErrorType.CLI_MISSING],
    ),
)

MAX_ANSWER_CHARS = 4000  # recorte de cada opinión al construir el prompt de síntesis
MAX_ERROR_CHARS = 150    # recorte del mensaje de error en los eventos

OPINION_SUFFIX = ("\n\nResponde en español, en un máximo de 8 viñetas concretas. "
                  "No uses herramientas ni modifiques ficheros.")
SYNTHESIS_INSTRUCTIONS = ("Sintetiza en español una respuesta única: consensos, discrepancias entre agentes "
                          "y una recomendación final. Máximo 15 líneas. No uses herramientas.")


@workflow.defn
class MultiCliWorkflow(EventLog):
    """Consulta varios CLI de agentes en paralelo y sintetiza sus respuestas con fallback."""

    def __init__(self) -> None:
        self._init_state(agents={}, synthesis_by=None)

    @workflow.query
    def get_state(self) -> dict[str, Any]:
        """Estado actual: ``step``, ``events``, ``agents`` (estado por proveedor/rol) y ``synthesis_by``."""
        return self.state

    async def _call(self, inp: CliPipelineInput, provider: str, role: str, prompt: str) -> CliResult | None:
        """Ejecuta un CLI; devuelve ``None`` (y lo registra) si falla tras sus reintentos."""
        key = f"{provider}/{role}"
        self.state["agents"][key] = "running"
        try:
            r = await workflow.execute_activity(
                run_cli_agent, CliTask(provider, role, prompt, inp.faults.get(provider, Fault())), **CLI_OPTS)
        except ActivityError as e:
            c = e.cause
            kind = c.type if isinstance(c, ApplicationError) else type(c).__name__
            self.state["agents"][key] = f"failed ({kind})"
            self._event(f"{key} FALLÓ [{kind}]: {str(c)[:MAX_ERROR_CHARS]}")
            return None
        extra = f", {r.attempt} intentos" if r.attempt > 1 else ""
        self.state["agents"][key] = f"ok ({r.seconds}s{extra})"
        self._event(f"{key} OK en {r.seconds}s{extra}")
        return r

    @workflow.run
    async def run(self, inp: CliPipelineInput) -> dict[str, Any]:
        """Devuelve ``{"state", "answers", "synthesis"}``; falla si nadie responde o nadie sintetiza."""
        self._step("opinions (paralelo)")
        prompt = f"{inp.question}{OPINION_SUFFIX}"
        results = await asyncio.gather(*[self._call(inp, p, "opinion", prompt) for p in inp.providers])
        answers = [r for r in results if r]
        if not answers:
            self._step("failed")
            raise ApplicationError("Ningún agente respondió", self.state, non_retryable=True)

        self._step("synthesis (cadena de fallback)")
        joined = "\n\n".join(f"### Respuesta de {r.provider}\n{r.output[:MAX_ANSWER_CHARS]}" for r in answers)
        synth_prompt = f"Pregunta original: {inp.question}\n\n{joined}\n\n{SYNTHESIS_INSTRUCTIONS}"
        synthesis: CliResult | None = None
        for provider in inp.synth_chain:
            synthesis = await self._call(inp, provider, "synthesis", synth_prompt)
            if synthesis:
                self.state["synthesis_by"] = provider
                break
            self._event(f"fallback: {provider} no disponible para sintetizar, probando el siguiente")
        if not synthesis:
            self._step("failed")
            raise ApplicationError("Ningún proveedor pudo sintetizar", self.state, non_retryable=True)

        self._step("completed")
        return {
            "state": self.state,
            "answers": {r.provider: r.output for r in answers},
            "synthesis": synthesis.output,
        }
