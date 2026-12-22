"""Firma HMAC-SHA256 de los webhooks entre workflow, portal y gateway.

El emisor envía la cabecera ``X-Signature: sha256=<hex>`` calculada sobre el cuerpo
exacto. El receptor la recalcula y compara en tiempo constante.
"""
import hashlib
import hmac

from poc.config import REVIEW_WEBHOOK_SECRET

SIGNATURE_HEADER = "X-Signature"


def sign(body: bytes, secret: str = REVIEW_WEBHOOK_SECRET) -> str:
    """Devuelve el valor de la cabecera de firma para ``body``."""
    return "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def verify(body: bytes, signature: str | None, secret: str = REVIEW_WEBHOOK_SECRET) -> bool:
    """``True`` si ``signature`` corresponde a ``body``."""
    return bool(signature) and hmac.compare_digest(sign(body, secret), signature)
