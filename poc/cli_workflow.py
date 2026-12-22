"""Workflow con agentes reales: Claude Code, Codex y Copilot.

1) Fan-out: la misma pregunta a los tres CLI en paralelo. Se toleran fallos parciales
   (basta con una respuesta).
2) Síntesis: cadena de fallback entre proveedores. Si el preferido da un error no
   reintentable (p. ej. login caducado) o agota reintentos, pasa al siguiente.
"""
import asyncio
from dataclasses import dataclass, field
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from poc.cli_agents import CliResult, CliTask, run_cli_agent
    from poc.models import Fault

CLI_OPTS = dict(
    start_to_close_timeout=timedelta(minutes=5),   # los CLI tardan 1-2 min en responder
    heartbeat_timeout=timedelta(seconds=30),       # la activity hace heartbeat cada 5 s
    retry_policy=RetryPolicy(
        initial_interval=timedelta(seconds=5), backoff_coefficient=2.0,
        maximum_interval=timedelta(seconds=30), maximum_attempts=3,
        non_retryable_error_types=["AuthError", "CliMissing"],
    ),
)


@dataclass
class CliPipelineInput:
    question: str
    providers: list[str] = field(default_factory=lambda: ["claude", "codex", "copilot"])
    synth_chain: list[str] = field(default_factory=lambda: ["claude", "codex", "copilot"])
    faults: dict[str, Fault] = field(default_factory=dict)


@workflow.defn
class MultiCliWorkflow:
    def __init__(self) -> None:
        self.state: dict = {"step": "init", "agents": {}, "events": [], "synthesis_by": None}

    @workflow.query
    def get_state(self) -> dict:
        return self.state

    def _event(self, msg: str) -> None:
        self.state["events"].append(f"{workflow.now().strftime('%H:%M:%S')} {msg}")

    def _step(self, step: str) -> None:
        self.state["step"] = step
        self._event(f"-> {step}")

    async def _call(self, inp: CliPipelineInput, provider: str, role: str, prompt: str) -> CliResult | None:
        key = f"{provider}/{role}"
        self.state["agents"][key] = "running"
        try:
            r = await workflow.execute_activity(
                run_cli_agent, CliTask(provider, role, prompt, inp.faults.get(provider, Fault())), **CLI_OPTS)
        except ActivityError as e:
            c = e.cause
            kind = c.type if isinstance(c, ApplicationError) else type(c).__name__
            self.state["agents"][key] = f"failed ({kind})"
            self._event(f"{key} FALLÓ [{kind}]: {str(c)[:150]}")
            return None
        extra = f", {r.attempt} intentos" if r.attempt > 1 else ""
        self.state["agents"][key] = f"ok ({r.seconds}s{extra})"
        self._event(f"{key} OK en {r.seconds}s{extra}")
        return r

    @workflow.run
    async def run(self, inp: CliPipelineInput) -> dict:
        self._step("opinions (paralelo)")
        prompt = (f"{inp.question}\n\nResponde en español, en un máximo de 8 viñetas concretas. "
                  "No uses herramientas ni modifiques ficheros.")
        results = await asyncio.gather(*[self._call(inp, p, "opinion", prompt) for p in inp.providers])
        answers = [r for r in results if r]
        if not answers:
            self._step("failed")
            raise ApplicationError("Ningún agente respondió", self.state, non_retryable=True)

        self._step("synthesis (cadena de fallback)")
        joined = "\n\n".join(f"### Respuesta de {r.provider}\n{r.output[:4000]}" for r in answers)
        synth_prompt = (f"Pregunta original: {inp.question}\n\n{joined}\n\n"
                        "Sintetiza en español una respuesta única: consensos, discrepancias entre agentes "
                        "y una recomendación final. Máximo 15 líneas. No uses herramientas.")
        synthesis = None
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
