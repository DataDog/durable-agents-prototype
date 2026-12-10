# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""The coordination layer as a Temporal workflow.

Temporal replays workflow code from its event history after a failure, so the code
must be deterministic, which matches the post's recommendation. The workflow ID is
the task ID (task-417).
"""
from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from .activities import count_effects, get_rollback_status, investigate, propose_rollback, request_rollback
    from .shared import Alert, RollbackRequest

RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_attempts=5)


@workflow.defn
class RemediationWorkflow:
    def __init__(self) -> None:
        self._state = "submitted"
        self._approver = None

    @workflow.signal
    def approve(self, approver: str) -> None:
        """Human approval arrives as a signal."""
        self._approver = approver

    @workflow.query
    def state(self) -> str:
        return self._state

    @workflow.run
    async def run(self, alert: Alert) -> dict:
        task_id = workflow.info().workflow_id
        self._state = "working"
        report = await workflow.execute_activity(
            investigate, alert, start_to_close_timeout=timedelta(minutes=5),
            heartbeat_timeout=timedelta(seconds=30), retry_policy=RETRY,
        )
        proposal = await workflow.execute_activity(
            propose_rollback, report, start_to_close_timeout=timedelta(minutes=1), retry_policy=RETRY,
        )

        self._state = "input-required"
        await workflow.wait_condition(lambda: self._approver is not None)
        self._state = "working"

        # The operation ID is fixed before the command is sent, so every retry carries it.
        operation_id = "rollback-781"
        await workflow.execute_activity(
            request_rollback,
            RollbackRequest(operation_id, task_id, proposal["deployment"], proposal["current_version"],
                            proposal["restored_version"], drop_reply_on_first_attempt=alert.drop_first_reply),
            start_to_close_timeout=timedelta(minutes=1), retry_policy=RETRY,
        )

        # Complete only after the deployment service confirms the outcome.
        status = "unknown"
        while status not in ("completed", "failed"):
            status = await workflow.execute_activity(
                get_rollback_status, operation_id, start_to_close_timeout=timedelta(seconds=30), retry_policy=RETRY,
            )
            if status not in ("completed", "failed"):
                await asyncio.sleep(2)  # A durable timer inside a Temporal workflow.
        self._state = status
        effects = await workflow.execute_activity(
            count_effects, operation_id, start_to_close_timeout=timedelta(seconds=30),
        )
        return {"task_id": task_id, "operation_id": operation_id, "state": status,
                "approved_by": self._approver, "effects": effects}
