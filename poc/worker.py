"""Worker: proceso que ejecuta workflows y agentes. Puedes matarlo y relanzarlo."""
import asyncio
import logging
import os

from temporalio import activity
from temporalio.client import Client
from temporalio.worker import Worker

from poc.agents import ALL_ACTIVITIES
from poc.models import TASK_QUEUE
from poc.cli_agents import run_cli_agent
from poc.cli_workflow import MultiCliWorkflow
from poc.workflows import AgentPipelineWorkflow


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("temporalio").setLevel(logging.WARNING)
    logging.getLogger("temporalio.activity").setLevel(logging.INFO)
    activity.logger.activity_info_on_message = False  # logs más limpios
    client = await Client.connect(os.getenv("TEMPORAL_ADDRESS", "localhost:7233"))
    worker = Worker(client, task_queue=TASK_QUEUE, workflows=[AgentPipelineWorkflow, MultiCliWorkflow],
                    activities=[*ALL_ACTIVITIES, run_cli_agent])
    print(f"Worker escuchando en la cola '{TASK_QUEUE}' (pid {os.getpid()}). Ctrl+C para parar.", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
