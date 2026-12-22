"""Configuración de conexión a Temporal, leída de variables de entorno.

  TEMPORAL_ADDRESS     dirección del servidor (por defecto ``localhost:7233``)
  TEMPORAL_TASK_QUEUE  cola de tareas del worker y del lanzador (por defecto ``agents``)

Worker y lanzador deben usar la misma cola; cambiarla permite probar otra versión
del código sin interferir con un worker que ya escucha en la cola por defecto.
"""
import os

TEMPORAL_ADDRESS: str = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
TASK_QUEUE: str = os.getenv("TEMPORAL_TASK_QUEUE", "agents")
