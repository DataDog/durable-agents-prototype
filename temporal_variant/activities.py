# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""Activities: the agent's tool calls and the commands to external systems.

Temporal retries a failed activity automatically. That's safe here because the
deployment service deduplicates by operation ID, and the investigation resumes from
its last heartbeat instead of starting over.
"""
from __future__ import annotations

import os

from temporalio import activity

from durable_agents.broker import Broker
from durable_agents.deployment_service import DeploymentService, ReplyLost
from durable_agents.harness import Tools

from .shared import Alert, RollbackRequest, demo_dir

TOOLS = Tools(say=print)


def _service():
    d = demo_dir()
    return DeploymentService(os.path.join(d, "deployment.db"), Broker(os.path.join(d, "broker.db")))


@activity.defn
async def investigate(alert: Alert) -> str:
    info = activity.info()
    details = list(info.heartbeat_details)
    if details:
        print(f"   attempt {info.attempt}: resuming from the heartbeat, so the investigation isn't repeated")
        return details[0]
    logs = TOOLS.query_logs(alert.service)
    history = TOOLS.deploy_history(alert.service)
    report = f"5xx spike began after {history['current']}; {logs['top_error']}"
    activity.heartbeat(report)  # Persist progress with the heartbeat.
    if alert.crash_harness_once and info.attempt == 1:
        print("   x  the harness stopped after storing its report")
        raise RuntimeError("harness stopped")
    return report


@activity.defn
async def propose_rollback(report: str) -> dict:
    print(f"   proposing a rollback based on: {report}")
    return {"deployment": "prod-checkout", "current_version": "v183", "restored_version": "v182"}


@activity.defn
async def request_rollback(req: RollbackRequest) -> dict:
    """RequestRollback command. The reply confirms acceptance."""
    service = _service()
    attempt = activity.info().attempt
    if req.drop_reply_on_first_attempt and attempt == 1:
        service.drop_next_reply = True
    params = {"deployment": req.deployment, "current_version": req.current_version,
              "restored_version": req.restored_version}
    print(f"   -> RequestRollback {req.operation_id} (attempt {attempt})")
    try:
        reply = service.request_rollback(req.operation_id, params, req.task_id, f"cmd-{req.operation_id}")
    except ReplyLost as exc:
        print(f"   x  {exc}, so Temporal retries the activity with the same operation ID")
        raise
    print(f"   <- reply: {reply}")
    return reply


@activity.defn
async def get_rollback_status(operation_id: str) -> str:
    """State query against the authoritative owner of the rollback."""
    status = (_service().get_operation(operation_id) or {"status": "unknown"})["status"]
    print(f"   state query {operation_id}: {status}")
    return status


@activity.defn
async def count_effects(operation_id: str) -> int:
    return _service().effect_count(operation_id)
