# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""The coordination layer: a deterministic state machine that owns each task's life cycle.

Given the same task record and the same events, it always chooses the same next step.
"""
from __future__ import annotations

import json
import sqlite3

from .deployment_service import ReplyLost
from .events import short_type
from .observability import span

# Valid task states and transitions (Diagram 2 in the post).
ALLOWED = {
    "submitted": {"authorized", "cancelled", "failed"},
    "authorized": {"dispatched", "cancelled"},
    "dispatched": {"working", "cancelled"},
    "working": {"input-required", "outcome-unknown", "dispatched", "completed", "failed", "cancelled"},
    "input-required": {"working", "cancelled"},
    "outcome-unknown": {"working", "failed", "cancelled"},
    "completed": set(),
    "failed": set(),
    "cancelled": set(),
}


class InvalidTransition(Exception):
    pass


class LeaseLost(Exception):
    """A harness whose lease expired tried to act on a task it no longer holds."""


class Clock:
    """A controllable clock, so scenarios can expire leases without waiting."""

    def __init__(self):
        self.t = 0.0

    def now(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


class CoordinationLayer:
    CONSUMER = "coordination-layer"

    def __init__(self, path, broker, deployment, approval, clock, say=print, lease_seconds=30):
        self.broker, self.deployment, self.approval = broker, deployment, approval
        self.clock, self.say, self.lease_seconds = clock, say, lease_seconds
        self.invalid_transitions = 0
        self.ignored_events = 0
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        with self.conn:
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS tasks (task_id TEXT PRIMARY KEY, state TEXT, version INTEGER, "
                "lease_owner TEXT, lease_expires REAL, record TEXT)"
            )
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS operations (operation_id TEXT PRIMARY KEY, task_id TEXT, kind TEXT, "
                "params TEXT, status TEXT, last_sequence INTEGER)"
            )
            self.conn.execute("CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY)")
            self.conn.execute("CREATE TABLE IF NOT EXISTS artifacts (task_id TEXT, name TEXT, content TEXT)")

    # --- Task record helpers ----------------------------------------------------

    def task(self, task_id):
        row = self.conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
        return {**dict(row), "record": json.loads(row["record"])}

    def state(self, task_id):
        return self.task(task_id)["state"]

    def _transition(self, task_id, new_state, why=""):
        current = self.state(task_id)
        if new_state not in ALLOWED[current]:
            self.invalid_transitions += 1
            raise InvalidTransition(f"{task_id}: {current} -> {new_state} is not allowed")
        with self.conn:
            self.conn.execute(
                "UPDATE tasks SET state = ?, version = version + 1 WHERE task_id = ?", (new_state, task_id)
            )
        self.say(f"   task {task_id}: {current} -> {new_state}" + (f"  ({why})" if why else ""))

    def _update_record(self, task_id, **changes):
        record = self.task(task_id)["record"]
        record.update(changes)
        with self.conn:
            self.conn.execute("UPDATE tasks SET record = ? WHERE task_id = ?", (json.dumps(record), task_id))

    # --- Task life cycle --------------------------------------------------------

    def create_task(self, task_id, signal):
        """Signals go to the coordination layer, which creates the task."""
        with self.conn:
            self.conn.execute(
                "INSERT INTO tasks VALUES (?, 'submitted', 1, NULL, NULL, ?)",
                (task_id, json.dumps({"signal": signal, "artifacts": []})),
            )
        self.say(f"   task {task_id}: created from signal '{signal['summary']}' (submitted)")
        self._transition(task_id, "authorized", "permission to start")

    def dispatch(self, task_id, harness_id):
        with self.conn:
            self.conn.execute(
                "UPDATE tasks SET lease_owner = ?, lease_expires = ? WHERE task_id = ?",
                (harness_id, self.clock.now() + self.lease_seconds, task_id),
            )
        if self.state(task_id) == "dispatched":  # Recovered task: only the lease changes hands.
            self.say(f"   task {task_id}: assigned to {harness_id}")
        else:
            self._transition(task_id, "dispatched", f"assigned to {harness_id}")

    def start(self, task_id, harness_id):
        self._check_lease(task_id, harness_id)
        self._transition(task_id, "working", f"{harness_id} started")
        return self.task(task_id)

    def heartbeat(self, task_id, harness_id):
        """Renew the harness's lease, a time-limited claim on the task."""
        self._check_lease(task_id, harness_id)
        with self.conn:
            self.conn.execute(
                "UPDATE tasks SET lease_expires = ? WHERE task_id = ?",
                (self.clock.now() + self.lease_seconds, task_id),
            )

    def _check_lease(self, task_id, harness_id):
        row = self.task(task_id)
        if row["lease_owner"] != harness_id:
            raise LeaseLost(f"{harness_id} no longer holds the lease on {task_id}")

    def check_leases(self):
        """Recover tasks whose harness stopped renewing its lease."""
        recovered = []
        rows = self.conn.execute(
            "SELECT task_id FROM tasks WHERE state = 'working' AND lease_expires < ?", (self.clock.now(),)
        ).fetchall()
        for (task_id,) in rows:
            self.say(f"   lease on {task_id} expired")
            self.reconcile(task_id)
            if self.state(task_id) != "working":
                continue  # Reconciliation already resolved the task.
            with self.conn:
                self.conn.execute("UPDATE tasks SET lease_owner = NULL WHERE task_id = ?", (task_id,))
            self._transition(task_id, "dispatched", "ready for a new harness")
            recovered.append(task_id)
        return recovered

    # --- Work the harness hands to the coordination layer -----------------------

    def record_artifact(self, task_id, harness_id, name, content):
        self._check_lease(task_id, harness_id)
        with self.conn:
            self.conn.execute("INSERT INTO artifacts VALUES (?, ?, ?)", (task_id, name, content))
        record = self.task(task_id)["record"]
        self._update_record(task_id, artifacts=record["artifacts"] + [name])
        self.say(f"   artifact stored: {name}")

    def propose_rollback(self, task_id, harness_id, params):
        self._check_lease(task_id, harness_id)
        self._update_record(task_id, proposal=params)
        # The harness's part ends here. From now on the coordination layer owns the task,
        # so there's no lease left to expire and redispatch it while the rollback runs.
        with self.conn:
            self.conn.execute(
                "UPDATE tasks SET lease_owner = NULL, lease_expires = NULL WHERE task_id = ?", (task_id,)
            )
        self._transition(task_id, "input-required", "waiting for approval")
        self.approval.request_approval(task_id, params, causation_id=f"cmd-approval-{task_id}")
        self.say("   RequestApproval accepted by the approval system")

    # --- State-changing operations ----------------------------------------------

    def issue_rollback(self, task_id, operation_id):
        params = self.task(task_id)["record"]["proposal"]
        # Record the operation ID before sending the command.
        with self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO operations VALUES (?, ?, 'rollback', ?, 'recorded', 0)",
                (operation_id, task_id, json.dumps(params)),
            )
        self._send_rollback(task_id, operation_id, params)

    def _send_rollback(self, task_id, operation_id, params):
        with span("coordination.request_rollback", taskid=task_id, operationid=operation_id):
            self.say(f"   -> RequestRollback {operation_id}")
            try:
                reply = self.deployment.request_rollback(operation_id, params, task_id, f"cmd-{operation_id}")
            except ReplyLost as exc:
                self.say(f"   x  {exc}")
                self._set_op(operation_id, "unknown")
                if self.state(task_id) != "outcome-unknown":  # A retry's reply can be lost too.
                    self._transition(task_id, "outcome-unknown", "no reply, so success and failure are both possible")
                return None
        self.say(f"   <- reply: {reply}")
        if reply["status"] == "rejected":
            self._set_op(operation_id, "rejected")
            self._transition(task_id, "failed", reply["reason"])
        else:
            self._set_op(operation_id, "accepted")
        return reply

    def retry_unknown(self, task_id):
        """Retry with the same operation ID, so the service can recognize the repeat."""
        for op in self._ops(task_id, "unknown"):
            self.say(f"   retrying with the same operation ID ({op['operation_id']})")
            reply = self._send_rollback(task_id, op["operation_id"], json.loads(op["params"]))
            if reply and reply["status"] in ("accepted", "existing"):
                self._transition(task_id, "working", "the service confirmed it holds the rollback")

    def reconcile(self, task_id):
        """Query the authoritative service for operations whose outcome isn't confirmed."""
        for op in self._ops(task_id, "unknown", "recorded", "accepted", "started"):
            result = self.deployment.get_operation(op["operation_id"])
            self.say(f"   state query {op['operation_id']}: {result}")
            if result is None:
                # The service has no record yet, but the request could still be in flight. Resending is
                # safe because it carries the same operation ID, so the service won't run it twice.
                self.say(f"   the service has no record of {op['operation_id']}, so it's resent with the same operation ID")
                reply = self._send_rollback(task_id, op["operation_id"], json.loads(op["params"]))
                if reply and reply["status"] in ("accepted", "existing") and self.state(task_id) == "outcome-unknown":
                    self._transition(task_id, "working", "the service accepted the rollback")
                continue
            self._apply_op_status(task_id, op["operation_id"], result["status"], result["sequence"])

    # --- Events -----------------------------------------------------------------

    def consume(self):
        for offset, event in self.broker.poll(self.CONSUMER):
            self.handle_event(event)
            if not self.broker.ack(self.CONSUMER, offset):
                self.say("   (acknowledgment lost, so the broker will redeliver)")
                break

    def handle_event(self, event):
        name = short_type(event)
        # Idempotent consumer: an event ID is applied at most once.
        seen = self.conn.execute("SELECT 1 FROM processed_events WHERE event_id = ?", (event["id"],)).fetchone()
        if seen:
            self.ignored_events += 1
            self.say(f"   duplicate {name} ({event['id']}) ignored")
            return
        self.say(f"   event {name} ({event['id']})")

        # Mark the event processed only after applying it. If applying fails, the broker
        # redelivers it, so each handler must be safe to run again for the same event.
        if name == "ApprovalGranted":
            task_id = event["taskid"]
            if self.state(task_id) == "input-required":
                self._transition(task_id, "working", f"approved by {event['data']['approver']}")
            self.issue_rollback(task_id, operation_id="rollback-781")
        elif name.startswith("Rollback"):
            status = name[len("Rollback"):].lower()
            self._apply_op_status(event["taskid"], event["operationid"], status, event["sequence"])

        with self.conn:
            self.conn.execute("INSERT INTO processed_events VALUES (?)", (event["id"],))

    def _apply_op_status(self, task_id, operation_id, status, sequence):
        op = self.conn.execute("SELECT * FROM operations WHERE operation_id = ?", (operation_id,)).fetchone()
        if op is None:
            self.ignored_events += 1
            self.say(f"   update for unknown operation {operation_id} ignored")
            return
        # Reject transitions that no longer apply, such as a late RollbackStarted.
        if sequence <= op["last_sequence"]:
            self.ignored_events += 1
            self.say(f"   stale update for {operation_id} (sequence {sequence}) ignored")
            return
        with self.conn:
            self.conn.execute(
                "UPDATE operations SET status = ?, last_sequence = ? WHERE operation_id = ?",
                (status, sequence, operation_id),
            )
        state = self.state(task_id)
        if status == "completed":
            if state == "outcome-unknown":
                self._transition(task_id, "working", "outcome confirmed")
            if self.state(task_id) == "working":
                self._transition(task_id, "completed", f"deployment service confirmed {operation_id}")
        elif status == "failed" and state in ("working", "outcome-unknown"):
            self._transition(task_id, "failed", f"{operation_id} failed")

    def _set_op(self, operation_id, status):
        with self.conn:
            self.conn.execute("UPDATE operations SET status = ? WHERE operation_id = ?", (status, operation_id))

    def _ops(self, task_id, *statuses):
        marks = ",".join("?" * len(statuses))
        return self.conn.execute(
            f"SELECT * FROM operations WHERE task_id = ? AND status IN ({marks})", (task_id, *statuses)
        ).fetchall()
