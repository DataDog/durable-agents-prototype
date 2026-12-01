"""A mock human-approval system. It owns the approval decision and publishes it as an event."""
from __future__ import annotations

from .events import new_event


class ApprovalSystem:
    def __init__(self, broker):
        self.broker = broker
        self.pending = {}

    def request_approval(self, task_id, proposal, causation_id):
        """RequestApproval command. The synchronous reply confirms the request was accepted."""
        self.pending[task_id] = (proposal, causation_id)
        return {"status": "accepted"}

    def approve(self, task_id, approver="on-call engineer"):
        """The on-call engineer approves. The decision becomes an ApprovalGranted event."""
        proposal, causation_id = self.pending.pop(task_id)
        self.broker.publish(new_event(
            "com.example.approval.granted.v1", "approval-system", f"task/{task_id}",
            task_id, None, causation_id, {"approver": approver, "proposal": proposal},
        ))
