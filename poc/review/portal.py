"""Portal de revisión: simula el sistema EXTERNO donde trabajan los revisores.

No importa nada de Temporal. Solo entiende HTTP:
  - recibe peticiones de revisión por webhook firmado (``POST /api/reviews``);
  - las muestra en una UI web para aprobar, pedir cambios o rechazar;
  - comunica la decisión llamando a la ``callback_url`` que vino en el webhook.

Las revisiones se guardan en ``review_portal.json`` para sobrevivir a reinicios.

Endpoints:
  GET  /                              lista de revisiones (HTML)
  GET  /reviews/{id}                  detalle con el formulario de decisión (HTML)
  POST /reviews/{id}/decision         decisión desde el formulario (HTML)
  GET  /api/reviews                   lista en JSON
  POST /api/reviews                   webhook entrante (firmado, idempotente por review_id)
  POST /api/reviews/{id}/decision     decisión en JSON (para pruebas automáticas)
  POST /api/reviews/{id}/close        cierre por el emisor, p. ej. por timeout (firmado)
  POST /admin/fail?count=N            las próximas N peticiones de webhook devuelven 503 (pruebas)
"""
import html
import json
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import aiohttp
from aiohttp import web

from poc.review.signing import SIGNATURE_HEADER, sign, verify

STORE_PATH = Path(__file__).resolve().parents[2] / "review_portal.json"
CALLBACK_TIMEOUT_S = 20
REQUIRED = ("review_id", "workflow_id", "round", "title", "content", "callback_url")
DECISIONS = {"approved": "Aprobar", "changes_requested": "Pedir cambios", "rejected": "Rechazar"}


class Store:
    """Almacén de revisiones en memoria con volcado a JSON."""

    def __init__(self, path: Path = STORE_PATH) -> None:
        self.path = path
        self.items: dict[str, dict[str, Any]] = json.loads(path.read_text("utf-8")) if path.exists() else {}
        self.fail_next = 0  # inyección de fallos para probar reintentos del workflow

    def save(self) -> None:
        """Vuelca todas las revisiones a ``self.path`` (se llama tras cada cambio)."""
        self.path.write_text(json.dumps(self.items, ensure_ascii=False, indent=2), "utf-8")


def _now() -> str:
    """Hora local ``HH:MM:SS`` para mostrar en el portal y en sus logs."""
    return datetime.now().strftime("%H:%M:%S")


def _store(request: web.Request) -> Store:
    """Almacén de revisiones de la aplicación."""
    return request.app["store"]


# ---------------- webhook entrante y API ----------------

async def receive_webhook(request: web.Request) -> web.Response:
    """Webhook entrante: crea la revisión o, si ya existe (reintento), la deja como está."""
    store = _store(request)
    if store.fail_next > 0:
        store.fail_next -= 1
        print(f"{_now()} [portal] fallo inyectado: 503 (quedan {store.fail_next})", flush=True)
        return web.json_response({"error": "fallo inyectado"}, status=503)
    body = await request.read()
    if not verify(body, request.headers.get(SIGNATURE_HEADER)):
        return web.json_response({"error": "firma inválida"}, status=401)
    data = json.loads(body)
    missing = [k for k in REQUIRED if k not in data]
    if missing:
        return web.json_response({"error": f"faltan campos: {missing}"}, status=400)
    rid = data["review_id"]
    if rid in store.items:
        store.items[rid]["deliveries"] += 1
        store.save()
        print(f"{_now()} [portal] webhook duplicado ignorado: {rid}", flush=True)
        return web.json_response({"status": "duplicate", "review_id": rid})
    store.items[rid] = {**{k: data[k] for k in REQUIRED}, "status": "pending", "received_at": _now(),
                        "deliveries": 1, "decision": None, "comment": "", "reviewer": "", "decided_at": None}
    store.save()
    print(f"{_now()} [portal] nueva revisión: {rid} -> http://localhost:{request.url.port}/reviews/{quote(rid)}",
          flush=True)
    return web.json_response({"status": "created", "review_id": rid}, status=201)


async def close_review(request: web.Request) -> web.Response:
    """El emisor cierra una revisión pendiente (p. ej. timeout): ya no se puede decidir."""
    body = await request.read()
    if not verify(body, request.headers.get(SIGNATURE_HEADER)):
        return web.json_response({"error": "firma inválida"}, status=401)
    item = _store(request).items.get(request.match_info["rid"])
    if not item:
        return web.json_response({"error": "no existe"}, status=404)
    if item["status"] == "pending":
        item.update(status="closed", comment=json.loads(body).get("reason", ""), decided_at=_now())
        _store(request).save()
    return web.json_response({"status": item["status"]})


async def list_api(request: web.Request) -> web.Response:
    """Lista de revisiones en JSON."""
    return web.json_response(list(_store(request).items.values()))


async def inject_failures(request: web.Request) -> web.Response:
    """Hace que las próximas ``count`` peticiones de webhook devuelvan 503."""
    _store(request).fail_next = int(request.query.get("count", "3"))
    return web.json_response({"fail_next": _store(request).fail_next})


async def _decide(request: web.Request, rid: str, decision: str, comment: str, reviewer: str) -> tuple[bool, str]:
    """Envía la decisión a la ``callback_url`` y, si el destino la acepta, la guarda.

    Solo guarda la decisión si el callback responde 200; así el portal y el workflow
    nunca discrepan.

    Returns:
        ``(aceptada, mensaje)``: el mensaje es la respuesta del destino o el motivo del rechazo.
    """
    store = _store(request)
    item = store.items.get(rid)
    if not item:
        return False, "La revisión no existe"
    if item["status"] != "pending":
        return False, f"La revisión ya no está pendiente (estado: {item['status']})"
    if decision not in DECISIONS:
        return False, f"Decisión desconocida: {decision}"
    payload = {"review_id": rid, "workflow_id": item["workflow_id"], "decision": decision,
               "comment": comment, "reviewer": reviewer or "anónimo"}
    body = json.dumps(payload, ensure_ascii=False).encode()
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=CALLBACK_TIMEOUT_S)) as s:
            async with s.post(item["callback_url"], data=body,
                              headers={"Content-Type": "application/json", SIGNATURE_HEADER: sign(body)}) as r:
                text = await r.text()
                ok = r.status == 200
    except Exception as e:  # noqa: BLE001 - cualquier fallo de red se muestra al revisor
        return False, f"No se pudo entregar la decisión ({type(e).__name__}); inténtalo de nuevo"
    msg = json.loads(text).get("message" if ok else "error", text) if text.startswith("{") else text
    if ok:
        item.update(status=decision, decision=decision, comment=comment, reviewer=payload["reviewer"],
                    decided_at=_now())
        store.save()
    print(f"{_now()} [portal] decisión {decision} para {rid}: {'OK' if ok else 'RECHAZADA'} — {msg}", flush=True)
    return ok, msg


async def decide_api(request: web.Request) -> web.Response:
    """Decisión en JSON: ``{"decision": ..., "comment": ..., "reviewer": ...}``."""
    data = await request.json()
    ok, msg = await _decide(request, request.match_info["rid"], data.get("decision", ""),
                            data.get("comment", ""), data.get("reviewer", ""))
    return web.json_response({"ok": ok, "message": msg}, status=200 if ok else 409)


# ---------------- UI web ----------------

PAGE = """<!doctype html><html lang="es"><head><meta charset="utf-8"><title>Portal de revisión</title>
<style>
body{{font-family:system-ui,sans-serif;max-width:900px;margin:2rem auto;padding:0 1rem;color:#222}}
table{{width:100%;border-collapse:collapse}} td,th{{padding:.4rem;border-bottom:1px solid #ddd;text-align:left}}
.pending{{color:#b36b00;font-weight:600}} .approved{{color:#137333}} .rejected,.closed{{color:#a50e0e}}
.changes_requested{{color:#1a57b5}} pre{{background:#f6f6f6;padding:1rem;white-space:pre-wrap;border-radius:6px}}
textarea,input{{width:100%;box-sizing:border-box;margin:.3rem 0 .8rem;padding:.4rem}}
button{{margin-right:.5rem;padding:.5rem 1rem}} .msg{{padding:.6rem;border-radius:6px;background:#eef}}
</style></head><body><h1>Portal de revisión</h1><p><a href="/">Revisiones</a> · sistema externo a Temporal</p>
{body}</body></html>"""


async def index(request: web.Request) -> web.Response:
    """Lista de revisiones, pendientes primero."""
    items = sorted(_store(request).items.values(), key=lambda i: (i["status"] != "pending", i["received_at"]),
                   reverse=False)
    rows = "".join(
        f"<tr><td><a href='/reviews/{quote(i['review_id'])}'>{html.escape(i['title'])}</a></td>"
        f"<td class='{i['status']}'>{i['status']}</td><td>{i['round']}</td><td>{i['received_at']}</td>"
        f"<td>{html.escape(i['reviewer'])}</td></tr>" for i in items)
    body = ("<table><tr><th>Contenido</th><th>Estado</th><th>Ronda</th><th>Recibida</th><th>Revisor</th></tr>"
            f"{rows or '<tr><td colspan=5>No hay revisiones todavía</td></tr>'}</table>")
    return web.Response(text=PAGE.format(body=body), content_type="text/html")


async def detail(request: web.Request) -> web.Response:
    """Detalle de una revisión con el formulario de decisión si está pendiente."""
    rid = request.match_info["rid"]
    item = _store(request).items.get(rid)
    if not item:
        raise web.HTTPNotFound(text="No existe")
    msg = request.query.get("msg")
    parts = [f"<div class='msg'>{html.escape(msg)}</div>" if msg else "",
             f"<h2>{html.escape(item['title'])}</h2>",
             f"<p>Estado: <span class='{item['status']}'>{item['status']}</span> · ronda {item['round']} · "
             f"workflow <code>{html.escape(item['workflow_id'])}</code> · entregas del webhook: {item['deliveries']}</p>",
             f"<pre>{html.escape(item['content'])}</pre>"]
    if item["status"] == "pending":
        buttons = "".join(f"<button name='decision' value='{k}'>{v}</button>" for k, v in DECISIONS.items())
        parts.append(f"<form method='post' action='/reviews/{quote(rid)}/decision'>"
                     "<label>Revisor<input name='reviewer' placeholder='tu nombre'></label>"
                     "<label>Comentario (obligatorio para pedir cambios)<textarea name='comment' rows=3></textarea>"
                     f"</label>{buttons}</form>")
    else:
        parts.append(f"<p>Decidido por {html.escape(item['reviewer'] or '-')} a las {item['decided_at']}: "
                     f"{html.escape(item['comment'])}</p>")
    return web.Response(text=PAGE.format(body="".join(parts)), content_type="text/html")


async def decide_form(request: web.Request) -> web.Response:
    """Procesa el formulario y vuelve al detalle con el resultado."""
    rid = request.match_info["rid"]
    form = await request.post()
    ok, msg = await _decide(request, rid, str(form.get("decision", "")), str(form.get("comment", "")),
                            str(form.get("reviewer", "")))
    raise web.HTTPSeeOther(f"/reviews/{quote(rid)}?msg={quote(('✔ ' if ok else '✖ ') + msg)}")


def create_app() -> web.Application:
    """Crea la aplicación del portal."""
    app = web.Application()
    app["store"] = Store()
    app.add_routes([
        web.get("/", index), web.get("/reviews/{rid}", detail), web.post("/reviews/{rid}/decision", decide_form),
        web.get("/api/reviews", list_api), web.post("/api/reviews", receive_webhook),
        web.post("/api/reviews/{rid}/decision", decide_api), web.post("/api/reviews/{rid}/close", close_review),
        web.post("/admin/fail", inject_failures),
    ])
    return app
