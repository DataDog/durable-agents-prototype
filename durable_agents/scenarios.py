# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""Failure scenarios from the post. Each one ends by checking the deployment service's
effect ledger, the record of rollbacks it actually performed."""
from __future__ import annotations

import json
import os
import tempfile
import uuid

from .approval import ApprovalSystem
from .broker import Broker
from .coordination import Clock, CoordinationLayer, LeaseLost
from .deployment_service import DeploymentService, ReplyLost
from .harness import AgentHarness, HarnessCrashed, Tools

TASK = "task-417"
OP = "rollback-781"
SIGNAL = {"summary": "5xx spike on checkout", "monitor": "checkout-5xx"}


class World:
    def __init__(self, say):
        self.dir = tempfile.mkdtemp(prefix="durable-agents-")
        self.say = say
        self.clock = Clock()
        self.broker = Broker(os.path.join(self.dir, "broker.db"))
        self.deployment = DeploymentService(os.path.join(self.dir, "deployment.db"), self.broker)
        self.approval = ApprovalSystem(self.broker)
        self.cl = CoordinationLayer(os.path.join(self.dir, "coordination.db"), self.broker,
                                    self.deployment, self.approval, self.clock, say)
        self.tools = Tools(say)

    def harness(self, harness_id, **kwargs):
        return AgentHarness(harness_id, self.cl, self.tools, self.say, **kwargs)

    def pump(self, rounds=3):
        """Let the deployment service work, publish its outbox, and deliver events."""
        for _ in range(rounds):
            self.deployment.run_pending()
            self.deployment.publish_outbox()
            self.cl.consume()

    def start_task(self, harness_id="harness-a"):
        self.say("1. Alert arrives, and the coordination layer creates the task")
        self.cl.create_task(TASK, SIGNAL)
        self.cl.dispatch(TASK, harness_id)
        self.say("2. The harness investigates and proposes a rollback")
        self.harness(harness_id).run(TASK)
        self.say("3. The on-call engineer approves")
        self.approval.approve(TASK)


def naive_retry(say):
    """The problem: an agent retries a lost reply with a new request, and the rollback runs twice."""
    w = World(say)
    params = {"deployment": "prod-checkout", "current_version": "v183", "restored_version": "v182"}
    say("1. The agent calls the deployment service directly, with no operation ID it reuses")
    w.deployment.drop_next_reply = True
    try:
        w.deployment.request_rollback(f"req-{uuid.uuid4().hex[:6]}", params, TASK, "cmd-1")
    except ReplyLost as exc:
        say(f"   x  {exc}")
    say("2. The agent times out and retries as if it were new work")
    reply = w.deployment.request_rollback(f"req-{uuid.uuid4().hex[:6]}", params, TASK, "cmd-2")
    say(f"   <- reply: {reply}")
    w.deployment.run_pending()
    return {"effects": w.deployment.effect_count(), "expected_effects": 2, "world": w}


def lost_reply(say):
    """Diagram 3: the reply is lost, and a retry with the same operation ID returns the existing rollback."""
    w = World(say)
    w.start_task()
    say("4. The coordination layer sends RequestRollback, and the reply is lost")
    w.deployment.drop_next_reply = True
    w.cl.consume()
    say("5. A retry carries the same operation ID")
    w.cl.retry_unknown(TASK)
    say("6. The deployment service runs the rollback and publishes its events")
    w.pump()
    return {"effects": w.deployment.effect_count(OP), "expected_effects": 1, "state": w.cl.state(TASK), "world": w}


def reconcile(say):
    """The reply is lost and the events are delayed, so a state query resolves the outcome."""
    w = World(say)
    w.start_task()
    say("4. The reply to RequestRollback is lost")
    w.deployment.drop_next_reply = True
    w.cl.consume()
    say("5. The deployment service completes the rollback, but its events haven't arrived yet")
    w.deployment.run_pending()
    say("6. The operation stays incomplete longer than expected, so the coordination layer reconciles")
    w.cl.reconcile(TASK)
    say("7. The delayed events arrive later and change nothing")
    w.deployment.publish_outbox()
    w.cl.consume()
    return {"effects": w.deployment.effect_count(OP), "expected_effects": 1, "state": w.cl.state(TASK), "world": w}


def harness_crash(say):
    """The harness stops after storing its report. A new harness resumes without repeating the investigation."""
    w = World(say)
    say("1. Alert arrives, and the coordination layer creates the task")
    w.cl.create_task(TASK, SIGNAL)
    w.cl.dispatch(TASK, "harness-a")
    say("2. harness-a investigates, stores its report, and then stops")
    try:
        w.harness("harness-a", crash_after_report=True).run(TASK)
    except HarnessCrashed as exc:
        say(f"   x  {exc}")
    say("3. harness-a stops renewing its lease, and the lease expires")
    w.clock.advance(w.cl.lease_seconds + 1)
    w.cl.check_leases()
    say("4. The coordination layer dispatches the task to harness-b")
    w.cl.dispatch(TASK, "harness-b")
    w.harness("harness-b").run(TASK)
    say("5. harness-a comes back and tries to keep working")
    try:
        w.cl.heartbeat(TASK, "harness-a")
    except LeaseLost as exc:
        say(f"   x  rejected: {exc}")
    say("6. Approval, rollback, and confirmation")
    w.approval.approve(TASK)
    w.pump()
    investigations = sum(1 for name, _ in w.tools.calls if name == "query_logs")
    return {"effects": w.deployment.effect_count(OP), "expected_effects": 1, "state": w.cl.state(TASK),
            "investigations": investigations, "world": w}


def duplicate_event(say):
    """The outbox publisher and the broker each deliver an event twice. Idempotent handling applies it once."""
    w = World(say)
    w.start_task()
    say("4. The outbox publisher crashes after publishing but before marking the record sent")
    w.deployment.crash_publisher_before_mark = True
    say("   and the coordination layer's acknowledgment is lost once")
    w.broker.lose_next_ack = True
    w.pump(rounds=5)
    return {"effects": w.deployment.effect_count(OP), "expected_effects": 1, "state": w.cl.state(TASK),
            "duplicates_ignored": w.cl.ignored_events, "world": w}


def late_event(say):
    """A delayed RollbackStarted arrives after RollbackCompleted and doesn't move the task back."""
    w = World(say)
    w.start_task()
    w.cl.consume()  # ApprovalGranted -> RequestRollback
    w.deployment.run_pending()
    say("4. The events arrive out of order: RollbackStarted is delayed")
    rows = w.deployment.conn.execute("SELECT id, body FROM outbox WHERE published = 0 ORDER BY id").fetchall()
    events = {json.loads(body)["type"].split(".")[-2]: (row_id, body) for row_id, body in rows}
    for verb in ("accepted", "completed", "started"):
        row_id, body = events[verb]
        w.broker.publish(json.loads(body))
        with w.deployment.conn:
            w.deployment.conn.execute("UPDATE outbox SET published = 1 WHERE id = ?", (row_id,))
    w.cl.consume()
    return {"effects": w.deployment.effect_count(OP), "expected_effects": 1, "state": w.cl.state(TASK),
            "stale_ignored": w.cl.ignored_events, "world": w}


SCENARIOS = {
    "naive-retry": naive_retry,
    "lost-reply": lost_reply,
    "reconcile": reconcile,
    "harness-crash": harness_crash,
    "duplicate-event": duplicate_event,
    "late-event": late_event,
}
