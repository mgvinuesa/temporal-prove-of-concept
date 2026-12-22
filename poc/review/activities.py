"""Activities de la revisión humana: redactar, enviar el webhook y cerrar revisiones.

Toda la E/S (HTTP al portal) vive aquí. El envío del webhook es idempotente por
``review_id``: si Temporal reintenta (portal caído, 5xx), el portal no duplica la
revisión.
"""
import asyncio
import json
from dataclasses import asdict

import aiohttp
from temporalio import activity
from temporalio.exceptions import ApplicationError

from poc.config import REVIEW_GATEWAY_URL, REVIEW_PORTAL_URL
from poc.models import DraftTask, ErrorType, ReviewRequest
from poc.review.signing import SIGNATURE_HEADER, sign

HTTP_TIMEOUT_S = 10
SIMULATED_WRITE_S = 1.5
CALLBACK_PATH = "/callbacks/review"


def _log(msg: str) -> None:
    """Log de la activity con el intento actual."""
    activity.logger.info(f"[review] intento {activity.info().attempt}: {msg}")


@activity.defn
async def draft_content(task: DraftTask) -> str:
    """Redactor simulado: genera un borrador en Markdown que incorpora el feedback recibido.

    Args:
        task: tema, número de ronda y comentarios acumulados del revisor.

    Returns:
        El borrador en Markdown, con una sección de cambios aplicados si hay feedback.
    """
    await asyncio.sleep(SIMULATED_WRITE_S)
    body = [
        f"# {task.topic}",
        "",
        f"_Versión {task.round}_",
        "",
        "Temporal permite orquestar agentes de IA como workflows durables: cada llamada a un",
        "modelo es una activity con reintentos, timeouts y heartbeats, y el estado del proceso",
        "sobrevive a caídas de los workers.",
    ]
    if task.feedback:
        body += ["", "## Cambios aplicados según la revisión", ""]
        body += [f"- Ronda {i}: {fb}" for i, fb in enumerate(task.feedback, start=1)]
    _log(f"borrador v{task.round} redactado ({len(task.feedback)} comentarios aplicados)")
    return "\n".join(body)


async def _post_signed(url: str, payload: dict) -> tuple[int, str]:
    """Envía ``payload`` como JSON firmado; añade ``Idempotency-Key`` si lleva ``review_id``.

    Returns:
        ``(status_http, cuerpo_de_la_respuesta)``.

    Raises:
        ApplicationError: ``PortalUnavailable`` (reintentable) si hay error de red o timeout.
    """
    body = json.dumps(payload, ensure_ascii=False).encode()
    headers = {"Content-Type": "application/json", SIGNATURE_HEADER: sign(body)}
    if "review_id" in payload:
        headers["Idempotency-Key"] = payload["review_id"]
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=HTTP_TIMEOUT_S)) as s:
            async with s.post(url, data=body, headers=headers) as r:
                return r.status, await r.text()
    except (aiohttp.ClientError, asyncio.TimeoutError) as e:
        raise ApplicationError(f"Portal inaccesible: {type(e).__name__}: {e}",
                               type=ErrorType.PORTAL_UNAVAILABLE) from e


def _raise_for_status(status: int, text: str) -> None:
    """Traduce un código HTTP de error del portal a un ``ApplicationError`` tipado.

    Raises:
        ApplicationError: ``PortalUnavailable`` (reintentable) con 5xx y
            ``PortalRejected`` (no reintentable) con 4xx.
    """
    if status >= 500:
        raise ApplicationError(f"Portal {status}: {text[:200]}", type=ErrorType.PORTAL_UNAVAILABLE)
    if status >= 400:
        raise ApplicationError(f"Portal rechazó la petición {status}: {text[:200]}",
                               type=ErrorType.PORTAL_REJECTED, non_retryable=True)


@activity.defn
async def send_review_webhook(req: ReviewRequest) -> str:
    """Envía la petición de revisión al portal (webhook saliente firmado).

    El portal llamará a ``callback_url`` (el gateway) cuando el revisor decida. Es
    idempotente por ``req.review_id``: un reintento no duplica la revisión.

    Args:
        req: revisión a crear (``review_id`` = ``<workflow_id>-r<ronda>``).

    Returns:
        URL del portal donde el revisor puede ver la revisión.

    Raises:
        ApplicationError: ``PortalUnavailable`` (reintentable) si el portal no responde
            o devuelve 5xx; ``PortalRejected`` (no reintentable) si devuelve 4xx.
    """
    payload = {**asdict(req), "callback_url": REVIEW_GATEWAY_URL + CALLBACK_PATH}
    status, text = await _post_signed(f"{REVIEW_PORTAL_URL}/api/reviews", payload)
    _raise_for_status(status, text)
    _log(f"webhook entregado al portal: {req.review_id} (HTTP {status})")
    return f"{REVIEW_PORTAL_URL}/reviews/{req.review_id}"


@activity.defn
async def close_review(review_id: str, reason: str) -> str:
    """Pide al portal que cierre una revisión pendiente para que nadie la decida tarde.

    Args:
        review_id: revisión a cerrar.
        reason: motivo que el portal guarda como comentario (p. ej. ``timeout``).

    Returns:
        ``"closed"``.

    Raises:
        ApplicationError: ``PortalUnavailable`` o ``PortalRejected``, como ``send_review_webhook``.
    """
    status, text = await _post_signed(f"{REVIEW_PORTAL_URL}/api/reviews/{review_id}/close",
                                      {"review_id": review_id, "reason": reason})
    _raise_for_status(status, text)
    _log(f"revisión {review_id} cerrada en el portal: {reason}")
    return "closed"


REVIEW_ACTIVITIES = [draft_content, send_review_webhook, close_review]
