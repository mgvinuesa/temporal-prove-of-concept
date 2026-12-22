"""Tipos compartidos entre workflow, agentes (activities) y el lanzador."""
from dataclasses import dataclass, field

TASK_QUEUE = "agents"


@dataclass
class Fault:
    """Fallo simulado que se inyecta en un agente para provocar un escenario.

    mode:
      none        -> sin fallo
      transient   -> falla (429 rate limit) los primeros `fail_attempts` intentos
      fatal       -> error no reintentable (petición inválida)
      slow        -> se cuelga `delay_s` segundos sin heartbeat los primeros `fail_attempts` intentos
      long        -> trabajo largo de `delay_s` segundos con heartbeat y checkpoint (para matar el worker)
      reject_once -> (solo revisor) pide cambios en la primera ronda
    """
    mode: str = "none"
    fail_attempts: int = 0
    delay_s: float = 0


@dataclass
class AgentTask:
    agent: str
    prompt: str
    fault: Fault = field(default_factory=Fault)


@dataclass
class AgentResult:
    agent: str
    output: str
    attempt: int


@dataclass
class PipelineInput:
    topic: str
    faults: dict[str, Fault] = field(default_factory=dict)
    require_approval: bool = False
    approval_timeout_s: int = 120
    max_review_rounds: int = 3
