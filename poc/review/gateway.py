"""Gateway de callbacks: puente entre el portal externo y Temporal.

Recibe la decisión del portal (``POST /callbacks/review``, firmada con HMAC) y la
entrega al workflow con un **Update** (``submit_review``). A diferencia de una
signal, el Update devuelve un resultado o un error de validación, así que el
portal sabe en el momento si la decisión se aceptó:

  200  aceptada por el workflow
  401  firma inválida
  404  el workflow no existe
  409  el workflow la rechazó (ronda antigua, duplicada, falta comentario...)
  503  no hay worker que procese el Update a tiempo (el portal puede reintentar)
"""
import asyncio
import json

from aiohttp import web
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.service import RPCError, RPCStatusCode

from poc.models import ReviewDecision
from poc.review.signing import SIGNATURE_HEADER, verify
from poc.review.workflow import ContentReviewWorkflow

UPDATE_TIMEOUT_S = 15


async def review_callback(request: web.Request) -> web.Response:
    """Valida la firma y entrega la decisión al workflow."""
    body = await request.read()
    if not verify(body, request.headers.get(SIGNATURE_HEADER)):
        return web.json_response({"error": "firma inválida"}, status=401)
    data = json.loads(body)
    decision = ReviewDecision(review_id=data["review_id"], decision=data["decision"],
                              comment=data.get("comment", ""), reviewer=data.get("reviewer", "anónimo"))
    client: Client = request.app["client"]
    handle = client.get_workflow_handle(data["workflow_id"])
    try:
        msg = await asyncio.wait_for(handle.execute_update(ContentReviewWorkflow.submit_review, decision),
                                     timeout=UPDATE_TIMEOUT_S)
    except WorkflowUpdateFailedError as e:  # el validador o el handler rechazó la decisión
        reason = str(e.cause.message if hasattr(e.cause, "message") else e.cause)
        print(f"[gateway] {decision.review_id}: rechazada por el workflow — {reason}", flush=True)
        return web.json_response({"error": reason}, status=409)
    except RPCError as e:
        status = 404 if e.status == RPCStatusCode.NOT_FOUND else 503
        print(f"[gateway] {decision.review_id}: error de Temporal {e.status.name} — {e.message}", flush=True)
        return web.json_response({"error": e.message}, status=status)
    except asyncio.TimeoutError:
        return web.json_response({"error": "el workflow no respondió a tiempo (¿worker parado?)"}, status=503)
    print(f"[gateway] {decision.review_id}: {msg}", flush=True)
    return web.json_response({"message": msg})


def create_app(client: Client) -> web.Application:
    """Crea la aplicación del gateway con un cliente de Temporal ya conectado."""
    app = web.Application()
    app["client"] = client
    app.add_routes([web.post("/callbacks/review", review_callback)])
    return app
