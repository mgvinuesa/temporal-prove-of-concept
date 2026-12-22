"""Tipos compartidos entre workflows, activities (agentes) y el lanzador.

Son dataclasses simples: Temporal las serializa a JSON campo a campo, así que
pueden viajar como entrada/salida de workflows y activities. Añadir campos con
valor por defecto es compatible con historiales existentes.
"""
from dataclasses import dataclass, field


class ErrorType:
    """Valores de ``ApplicationError.type`` que usan las activities.

    Los workflows los citan en ``RetryPolicy.non_retryable_error_types`` y al
    clasificar fallos, por eso viven en un único sitio.
    """

    RATE_LIMITED = "RateLimited"      # 429 / cuota: reintentable con backoff
    INVALID_PROMPT = "InvalidPrompt"  # petición inválida: no reintentable
    AUTH = "AuthError"                # login caducado, 401/403: no reintentable
    CLI_MISSING = "CliMissing"        # ejecutable o proveedor inexistente: no reintentable
    CLI = "CliError"                  # otro fallo del CLI: reintentable
    PORTAL_UNAVAILABLE = "PortalUnavailable"  # portal caído o 5xx: reintentable
    PORTAL_REJECTED = "PortalRejected"        # portal responde 4xx: no reintentable


@dataclass
class Fault:
    """Fallo simulado que se inyecta en un agente para provocar un escenario.

    Atributos:
        mode: tipo de fallo.

            - ``none``: sin fallo.
            - ``transient``: 429 (reintentable) los primeros ``fail_attempts`` intentos.
            - ``fatal``: error no reintentable (petición inválida).
            - ``slow``: se cuelga ``delay_s`` segundos sin heartbeat los primeros
              ``fail_attempts`` intentos (provoca heartbeat timeout).
            - ``long``: trabajo de ``delay_s`` segundos con heartbeat y checkpoint
              (para matar el worker a mitad).
            - ``reject_once``: solo revisor; pide cambios en la primera ronda.
        fail_attempts: número de intentos que fallan (``transient`` y ``slow``).
        delay_s: duración en segundos (``slow`` y ``long``).
    """

    mode: str = "none"
    fail_attempts: int = 0
    delay_s: float = 0


# --- Pipeline con agentes simulados (AgentPipelineWorkflow) -------------------

@dataclass
class AgentTask:
    """Entrada de una activity de agente simulado.

    Atributos:
        agent: nombre lógico del agente (clave de ``PipelineInput.faults``).
        prompt: texto de entrada del agente.
        fault: fallo inyectado para este agente.
        review_round: ronda de revisión (solo la usa el revisor; 0 = no aplica).
    """

    agent: str
    prompt: str
    fault: Fault = field(default_factory=Fault)
    review_round: int = 0


@dataclass
class AgentResult:
    """Salida de un agente simulado: texto producido e intento en que se logró."""

    agent: str
    output: str
    attempt: int


@dataclass
class PipelineInput:
    """Entrada de ``AgentPipelineWorkflow``.

    Atributos:
        topic: tema sobre el que investigan y escriben los agentes.
        faults: fallos a inyectar, por nombre de agente.
        require_approval: si se espera la signal ``approve``/``reject`` antes de publicar.
        approval_timeout_s: espera máxima de la aprobación humana.
        max_review_rounds: rondas escritor/revisor antes de dar el pipeline por fallido.
    """

    topic: str
    faults: dict[str, Fault] = field(default_factory=dict)
    require_approval: bool = False
    approval_timeout_s: int = 120
    max_review_rounds: int = 3


# --- Agentes reales por CLI (MultiCliWorkflow) -------------------------------

DEFAULT_PROVIDERS: tuple[str, ...] = ("claude", "codex", "copilot")


@dataclass
class CliTask:
    """Entrada de la activity ``run_cli_agent``.

    Atributos:
        provider: CLI a invocar (``claude``, ``codex`` o ``copilot``).
        role: papel en el workflow (``opinion``, ``synthesis``); solo para logs y estado.
        prompt: pregunta que se envía al CLI.
        fault: fallo inyectado (solo se admite ``transient``).
    """

    provider: str
    role: str
    prompt: str
    fault: Fault = field(default_factory=Fault)


@dataclass
class CliResult:
    """Salida de ``run_cli_agent``: respuesta del CLI, intento y duración en segundos."""

    provider: str
    role: str
    output: str
    attempt: int
    seconds: float


@dataclass
class CliPipelineInput:
    """Entrada de ``MultiCliWorkflow``.

    Atributos:
        question: pregunta que se hace a todos los proveedores.
        providers: proveedores consultados en paralelo.
        synth_chain: orden de preferencia para la síntesis (cadena de fallback).
        faults: fallos a inyectar, por proveedor.
    """

    question: str
    providers: list[str] = field(default_factory=lambda: list(DEFAULT_PROVIDERS))
    synth_chain: list[str] = field(default_factory=lambda: list(DEFAULT_PROVIDERS))
    faults: dict[str, Fault] = field(default_factory=dict)


# --- Revisión humana externa (ContentReviewWorkflow) --------------------------

class ReviewOutcome:
    """Decisiones que puede devolver el portal de revisión."""

    APPROVED = "approved"
    CHANGES_REQUESTED = "changes_requested"
    REJECTED = "rejected"
    ALL = (APPROVED, CHANGES_REQUESTED, REJECTED)


@dataclass
class ReviewInput:
    """Entrada de ``ContentReviewWorkflow``.

    Atributos:
        topic: tema del contenido a redactar.
        max_rounds: rondas de redacción/revisión antes de dar el contenido por fallido.
        review_timeout_s: espera máxima de la decisión humana en cada ronda.
        writer_provider: ``None`` = redactor simulado; ``codex``/``copilot``/``claude`` = CLI real.
    """

    topic: str
    max_rounds: int = 3
    review_timeout_s: int = 600
    writer_provider: str | None = None


@dataclass
class DraftTask:
    """Entrada de la redacción en ``ContentReviewWorkflow``.

    Atributos:
        topic: tema del contenido.
        round: ronda actual (empieza en 1).
        feedback: comentarios del revisor de las rondas anteriores, en orden.
        previous_draft: borrador de la ronda anterior (lo usa el redactor por CLI).
    """

    topic: str
    round: int
    feedback: list[str] = field(default_factory=list)
    previous_draft: str = ""


@dataclass
class ReviewRequest:
    """Petición de revisión que se envía por webhook al portal.

    ``review_id`` es la clave de idempotencia (``<workflow_id>-r<ronda>``): si la
    activity reintenta el envío, el portal no duplica la revisión.
    """

    review_id: str
    workflow_id: str
    round: int
    title: str
    content: str


@dataclass
class ReviewDecision:
    """Decisión humana que el gateway entrega al workflow mediante un Update."""

    review_id: str
    decision: str
    comment: str = ""
    reviewer: str = "anónimo"
