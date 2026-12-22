"""Agentes reales: Claude Code, Codex y GitHub Copilot invocados por su CLI no interactivo.

Una sola activity ``run_cli_agent`` lanza el proceso, hace heartbeat mientras espera
(así Temporal detecta un worker caído y puede entregar la cancelación) y traduce los
fallos a errores tipados (ver ``poc.models.ErrorType``):

  AuthError   -> no reintentable (login caducado, sin permisos)
  CliMissing  -> no reintentable (CLI no instalado o proveedor desconocido)
  RateLimited -> reintentable con backoff
  CliError    -> reintentable (cualquier otro exit != 0 o salida vacía)

Los agentes solo producen texto: se ejecutan en un directorio temporal dentro de
``agent_work/``, sin flags que concedan permisos de herramientas (Codex en sandbox read-only).
"""
import asyncio
import re
import shutil
import tempfile
from pathlib import Path

from temporalio import activity
from temporalio.exceptions import ApplicationError

from poc.models import CliResult, CliTask, ErrorType

WORK_DIR = Path(__file__).resolve().parent.parent / "agent_work"

KNOWN_PROVIDERS = ("claude", "codex", "copilot")
HEARTBEAT_EVERY_S = 5   # debe ser bastante menor que el heartbeat_timeout del workflow (30 s)
ERROR_TAIL_CHARS = 400  # cola de la salida que se analiza para clasificar el error
ERROR_MSG_CHARS = 200   # longitud máxima del mensaje del ApplicationError
LOG_MSG_CHARS = 120     # longitud máxima del extracto en los logs

AUTH_RE = re.compile(r"authenticat|log ?in|unauthori[sz]ed|\b401\b|\b403\b|credential|token.*(expired|invalid)", re.I)
RATE_RE = re.compile(r"\b429\b|rate.?limit|quota|too many requests|overloaded", re.I)


def _command(provider: str, prompt: str, tmp: Path) -> tuple[list[str], bytes | None, Path | None]:
    """Construye la invocación del CLI.

    Devuelve ``(argv, stdin, fichero_de_salida)``: ``stdin`` es el prompt si el CLI lo
    lee por entrada estándar y ``fichero_de_salida`` la ruta donde el CLI deja la
    respuesta final, si la escribe en fichero (Codex).

    Raises:
        ApplicationError: ``CliMissing`` si el proveedor es desconocido.
    """
    if provider not in KNOWN_PROVIDERS:
        raise ApplicationError(f"Proveedor desconocido: {provider}", type=ErrorType.CLI_MISSING, non_retryable=True)
    exe = shutil.which(provider) or provider  # si no está en el PATH, FileNotFoundError al lanzarlo
    if provider == "claude":
        return [exe, "-p", "--output-format", "text"], prompt.encode(), None
    if provider == "codex":
        out = tmp / "last.txt"
        argv = [exe, "exec", "--skip-git-repo-check", "--sandbox", "read-only", "--ephemeral", "-o", str(out), "-"]
        return argv, prompt.encode(), out
    return [exe, "-p", prompt, "-s", "--no-color"], None, None


def _classify_failure(output_tail: str) -> tuple[str, bool]:
    """Clasifica un fallo del CLI por el final de su salida. Devuelve ``(tipo, no_reintentable)``."""
    if AUTH_RE.search(output_tail):
        return ErrorType.AUTH, True
    if RATE_RE.search(output_tail):
        return ErrorType.RATE_LIMITED, False
    return ErrorType.CLI, False


@activity.defn
async def run_cli_agent(task: CliTask) -> CliResult:
    """Ejecuta el CLI de ``task.provider`` con ``task.prompt`` y devuelve su respuesta.

    Hace heartbeat cada ``HEARTBEAT_EVERY_S`` mientras el proceso corre. Si Temporal
    cancela la activity (timeout, cancelación del workflow o parada del worker), o se
    produce cualquier otra excepción, mata el proceso y espera a que termine antes de
    propagarla.

    Args:
        task: proveedor, papel, prompt y fallo inyectado (solo ``transient``).

    Returns:
        ``CliResult`` con la respuesta, el intento y la duración en segundos.

    Raises:
        ApplicationError: ``AuthError`` o ``CliMissing`` (no reintentables) y
            ``RateLimited`` o ``CliError`` (reintentables).
    """
    info = activity.info()

    def log(msg: str) -> None:
        """Log de la activity con proveedor, papel e intento."""
        activity.logger.info(f"[{task.provider}/{task.role}] intento {info.attempt}: {msg}")

    if task.fault.mode == "transient" and info.attempt <= task.fault.fail_attempts:
        log("fallo inyectado 429 -> reintentable")
        raise ApplicationError(f"{task.provider}: 429 (inyectado)", type=ErrorType.RATE_LIMITED)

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
            raise ApplicationError(f"{task.provider}: CLI no encontrado", type=ErrorType.CLI_MISSING,
                                   non_retryable=True) from e

        comm = asyncio.create_task(proc.communicate(stdin))
        try:
            while not comm.done():
                activity.heartbeat(f"{int(loop.time() - start)}s")
                await asyncio.wait([comm], timeout=HEARTBEAT_EVERY_S)
            raw, _ = comm.result()
        finally:
            # Cancelación de Temporal (asyncio.CancelledError) u otro error: no dejar el
            # proceso huérfano ni el directorio temporal bloqueado por él.
            if proc.returncode is None:
                proc.kill()
                comm.cancel()
                await proc.wait()
                log("interrumpido, proceso terminado")

        text = raw.decode("utf-8", errors="replace").strip()
        if out_file and out_file.exists():
            text = out_file.read_text(encoding="utf-8", errors="replace").strip() or text
        secs = round(loop.time() - start, 1)

    if proc.returncode != 0 or not text:
        tail = text[-ERROR_TAIL_CHARS:] or f"exit {proc.returncode} sin salida"
        etype, non_retryable = _classify_failure(tail)
        log(f"{etype} ({'no ' if non_retryable else ''}reintentable): {tail[:LOG_MSG_CHARS]}")
        raise ApplicationError(f"{task.provider}: {tail[:ERROR_MSG_CHARS]}", type=etype, non_retryable=non_retryable)

    log(f"OK en {secs}s ({len(text)} caracteres)")
    return CliResult(task.provider, task.role, text, info.attempt, secs)
