"""Worker: proceso que ejecuta los workflows y los agentes. Puedes matarlo y relanzarlo.

  uv run python -m poc.worker

La cola se elige con ``TEMPORAL_TASK_QUEUE`` (ver ``poc.config``).
"""
import asyncio
import logging
import os

from temporalio import activity
from temporalio.client import Client
from temporalio.worker import Worker

from poc.agents import ALL_ACTIVITIES
from poc.cli_agents import run_cli_agent
from poc.cli_workflow import MultiCliWorkflow
from poc.config import TASK_QUEUE, TEMPORAL_ADDRESS
from poc.pipeline_workflow import AgentPipelineWorkflow
from poc.review.activities import REVIEW_ACTIVITIES
from poc.review.workflow import ContentReviewWorkflow


async def main() -> None:
    """Conecta con Temporal y ejecuta el worker hasta Ctrl+C."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("temporalio").setLevel(logging.WARNING)
    logging.getLogger("temporalio.activity").setLevel(logging.INFO)
    activity.logger.activity_info_on_message = False  # logs más limpios: el prefijo lo pone cada agente
    client = await Client.connect(TEMPORAL_ADDRESS)
    worker = Worker(client, task_queue=TASK_QUEUE, workflows=[AgentPipelineWorkflow, MultiCliWorkflow, ContentReviewWorkflow],
                    activities=[*ALL_ACTIVITIES, run_cli_agent, *REVIEW_ACTIVITIES])
    print(f"Worker escuchando en la cola '{TASK_QUEUE}' (pid {os.getpid()}). Ctrl+C para parar.", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
