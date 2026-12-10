# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""Run the Temporal variant.

    python -m temporal_variant.run_demo                 # starts a local Temporal dev server automatically
    python -m temporal_variant.run_demo --address localhost:7233   # use a Temporal server you already run
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import shutil
import uuid

from temporalio.client import Client
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from .activities import _service, count_effects, get_rollback_status, investigate, propose_rollback, request_rollback
from .shared import TASK_QUEUE, Alert, demo_dir
from .workflow import RemediationWorkflow


async def deployment_service_loop(stop: asyncio.Event) -> None:
    """The deployment service doing its own work, independently of the workflow's status checks."""
    service = _service()
    while not stop.is_set():
        service.run_pending()
        await asyncio.sleep(0.5)


async def run(client: Client, task_id: str) -> dict:
    alert = Alert("5xx spike on checkout", "checkout", crash_harness_once=True, drop_first_reply=True)
    stop = asyncio.Event()
    service_task = asyncio.create_task(deployment_service_loop(stop))
    async with Worker(client, task_queue=TASK_QUEUE, workflows=[RemediationWorkflow],
                      activities=[investigate, propose_rollback, request_rollback, get_rollback_status, count_effects]):
        print(f"1. Alert arrives, and workflow {task_id} starts")
        handle = await client.start_workflow(RemediationWorkflow.run, alert, id=task_id, task_queue=TASK_QUEUE)
        while await handle.query(RemediationWorkflow.state) != "input-required":
            await asyncio.sleep(0.5)
        print("2. The workflow waits for approval (input-required). The on-call engineer approves")
        await handle.signal(RemediationWorkflow.approve, "on-call engineer")
        result = await handle.result()
    stop.set()
    await service_task
    print(f"\nResult: {result}")
    print("PASS" if result["effects"] == 1 and result["state"] == "completed" else "FAIL")
    return result


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--address", help="Temporal server address, such as localhost:7233")
    args = parser.parse_args()
    # The demo injects failures on purpose, so hide the SDK's tracebacks for them.
    logging.getLogger("temporalio.activity").setLevel(logging.ERROR)
    shutil.rmtree(demo_dir(), ignore_errors=True)
    demo_dir()  # Recreates an empty data folder.
    task_id = f"task-417-{uuid.uuid4().hex[:4]}"
    if args.address:
        await run(await Client.connect(args.address), task_id)
    else:
        async with await WorkflowEnvironment.start_local() as env:
            await run(env.client, task_id)


if __name__ == "__main__":
    asyncio.run(main())
