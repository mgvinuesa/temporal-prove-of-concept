"""Arranca el portal de revisión y/o el gateway de callbacks.

  uv run python -m poc.review.services            # ambos (portal :8000, gateway :8001)
  uv run python -m poc.review.services portal     # solo el portal (sistema externo)
  uv run python -m poc.review.services gateway    # solo el gateway

Son dos aplicaciones independientes; se pueden arrancar juntas por comodidad.
Para probar los reintentos del webhook, para solo el portal y vuelve a arrancarlo.
"""
import asyncio
import sys
from urllib.parse import urlparse

from aiohttp import web
from temporalio.client import Client

from poc.config import REVIEW_GATEWAY_URL, REVIEW_PORTAL_URL, TEMPORAL_ADDRESS
from poc.review import gateway, portal


async def _serve(app: web.Application, url: str, name: str) -> web.AppRunner:
    """Sirve ``app`` en ``localhost`` con el puerto de ``url``; devuelve el runner para pararla."""
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "localhost", urlparse(url).port).start()
    print(f"{name} escuchando en {url}", flush=True)
    return runner


async def main(which: str) -> None:
    """Arranca los servicios pedidos y espera hasta Ctrl+C."""
    runners = []
    if which in ("all", "portal"):
        runners.append(await _serve(portal.create_app(), REVIEW_PORTAL_URL, "Portal de revisión"))
    if which in ("all", "gateway"):
        client = await Client.connect(TEMPORAL_ADDRESS)
        runners.append(await _serve(gateway.create_app(client), REVIEW_GATEWAY_URL, "Gateway de callbacks"))
    try:
        await asyncio.Event().wait()
    finally:
        for r in runners:
            await r.cleanup()


if __name__ == "__main__":
    arg = sys.argv[1] if len(sys.argv) > 1 else "all"
    if arg not in ("all", "portal", "gateway"):
        print(__doc__)
        sys.exit(1)
    asyncio.run(main(arg))
