"""Configuración de conexión a Temporal, leída de variables de entorno.

  TEMPORAL_ADDRESS     dirección del servidor (por defecto ``localhost:7233``)
  TEMPORAL_TASK_QUEUE  cola de tareas del worker y del lanzador (por defecto ``agents``)

Worker y lanzador deben usar la misma cola; cambiarla permite probar otra versión
del código sin interferir con un worker que ya escucha en la cola por defecto.
"""
import os

TEMPORAL_ADDRESS: str = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
TASK_QUEUE: str = os.getenv("TEMPORAL_TASK_QUEUE", "agents")

# --- Revisión humana externa (poc.review) ---
# Portal de revisión (sistema externo que recibe el webhook) y gateway de callbacks
# (recibe la decisión del portal y la entrega al workflow). El secreto firma con
# HMAC-SHA256 los webhooks en ambos sentidos.
REVIEW_PORTAL_URL: str = os.getenv("REVIEW_PORTAL_URL", "http://localhost:8000")
REVIEW_GATEWAY_URL: str = os.getenv("REVIEW_GATEWAY_URL", "http://localhost:8001")
REVIEW_WEBHOOK_SECRET: str = os.getenv("REVIEW_WEBHOOK_SECRET", "dev-secret-solo-para-la-poc")
