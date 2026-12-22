"""Agentes reales: Claude Code, Codex y GitHub Copilot invocados por su CLI no interactivo.

Una sola activity `run_cli_agent` lanza el proceso, hace heartbeat mientras espera
(así Temporal detecta un worker caído) y traduce los fallos a errores tipados:

  AuthError   -> no reintentable (login caducado, sin permisos)
  CliMissing  -> no reintentable (CLI no instalado)
  RateLimited -> reintentable con backoff
  CliError    -> reintentable (cualquier otro exit != 0 o salida vacía)

Los agentes solo producen texto: se ejecutan en `agent_work/`, sin flags que
concedan permisos de herramientas (Codex en sandbox read-only).
"""
import asyncio
import re
import shutil
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from temporalio import activity
from temporalio.exceptions import ApplicationError

from poc.models import Fault

WORK_DIR = Path(__file__).resolve().parent.parent / "agent_work"

AUTH_RE = re.compile(r"authenticat|log ?in|unauthori[sz]ed|\b401\b|\b403\b|credential|token.*(expired|invalid)", re.I)
RATE_RE = re.compile(r"\b429\b|rate.?limit|quota|too many requests|overloaded", re.I)


@dataclass
class CliTask:
    provider: str            # claude | codex | copilot
    role: str                # para logs/estado: opinion, synthesis...
    prompt: str
    fault: Fault = field(default_factory=Fault)


@dataclass
class CliResult:
    provider: str
    role: str
    output: str
    attempt: int
    seconds: float


def _command(provider: str, prompt: str, tmp: Path) -> tuple[list[str], bytes | None, Path | None]:
    """Devuelve (argv, stdin, fichero_de_salida_opcional)."""
    if provider == "claude":
        return [shutil.which("claude") or "claude", "-p", "--output-format", "text"], prompt.encode(), None
    if provider == "codex":
        out = tmp / "last.txt"
        return ([shutil.which("codex") or "codex", "exec", "--skip-git-repo-check", "--sandbox", "read-only",
                 "--ephemeral", "-o", str(out), "-"], prompt.encode(), out)
    if provider == "copilot":
        return [shutil.which("copilot") or "copilot", "-p", prompt, "-s", "--no-color"], None, None
    raise ApplicationError(f"Proveedor desconocido: {provider}", type="CliMissing", non_retryable=True)


@activity.defn
async def run_cli_agent(task: CliTask) -> CliResult:
    info = activity.info()
    log = lambda m: activity.logger.info(f"[{task.provider}/{task.role}] intento {info.attempt}: {m}")  # noqa: E731

    if task.fault.mode == "transient" and info.attempt <= task.fault.fail_attempts:
        log("fallo inyectado 429 -> reintentable")
        raise ApplicationError(f"{task.provider}: 429 (inyectado)", type="RateLimited")

    WORK_DIR.mkdir(exist_ok=True)
    loop = asyncio.get_running_loop()
    start = loop.time()
    with tempfile.TemporaryDirectory(dir=WORK_DIR) as tmpdir:
        argv, stdin, out_file = _command(task.provider, task.prompt, Path(tmpdir))
        log("lanzando CLI")
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv, cwd=tmpdir, stdin=asyncio.subprocess.PIPE if stdin else asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
        except FileNotFoundError as e:
            raise ApplicationError(f"{task.provider}: CLI no encontrado", type="CliMissing", non_retryable=True) from e

        comm = asyncio.create_task(proc.communicate(stdin))
        try:
            while not comm.done():
                activity.heartbeat(f"{int(loop.time() - start)}s")
                await asyncio.wait([comm], timeout=5)
            raw, _ = comm.result()
        except asyncio.CancelledError:  # timeout/cancelación de Temporal -> matar el proceso
            proc.kill()
            log("cancelado, proceso terminado")
            raise

        text = raw.decode("utf-8", errors="replace").strip()
        if out_file and out_file.exists():
            text = out_file.read_text(encoding="utf-8", errors="replace").strip() or text
        secs = round(loop.time() - start, 1)

    if proc.returncode != 0 or not text:
        tail = text[-400:] or f"exit {proc.returncode} sin salida"
        if AUTH_RE.search(tail):
            log(f"AuthError (no reintentable): {tail[:120]}")
            raise ApplicationError(f"{task.provider}: {tail[:200]}", type="AuthError", non_retryable=True)
        etype = "RateLimited" if RATE_RE.search(tail) else "CliError"
        log(f"{etype} (reintentable): {tail[:120]}")
        raise ApplicationError(f"{task.provider}: {tail[:200]}", type=etype)

    log(f"OK en {secs}s ({len(text)} caracteres)")
    return CliResult(task.provider, task.role, text, info.attempt, secs)
