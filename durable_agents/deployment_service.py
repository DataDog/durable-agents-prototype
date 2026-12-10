# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""A mock deployment service. It is the authoritative owner of rollback results.

It demonstrates three patterns from the post:
- Operation ID idempotency: a repeated RequestRollback with the same operation ID returns
  the existing rollback instead of starting another one.
- A transactional outbox: each state change and its event are written in one transaction,
  and a separate publisher delivers the events.
- An effect ledger: a record of every rollback the service actually performed, which the
  scenarios check to prove each rollback ran exactly once.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3

from .events import new_event
from .observability import span

SOURCE = "deployment-service"


class ReplyLost(Exception):
    """The service processed the request, but the reply never reached the caller."""


class DeploymentService:
    def __init__(self, path, broker):
        self.broker = broker
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        with self.conn:
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS rollbacks (operation_id TEXT PRIMARY KEY, task_id TEXT, "
                "causation_id TEXT, params_hash TEXT, params TEXT, status TEXT, sequence INTEGER)"
            )
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS ledger (id INTEGER PRIMARY KEY AUTOINCREMENT, operation_id TEXT, effect TEXT)"
            )
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT, published INTEGER DEFAULT 0)"
            )
        # Fault injection switches.
        self.drop_next_reply = False
        self.crash_publisher_before_mark = False

    # --- Commands (synchronous) -------------------------------------------------

    def request_rollback(self, operation_id, params, task_id, causation_id):
        """Accept or reject a rollback. The reply confirms acceptance, not completion."""
        params_hash = hashlib.sha256(json.dumps(params, sort_keys=True).encode()).hexdigest()
        with span("deployment.request_rollback", taskid=task_id, operationid=operation_id):
            with self.conn:
                row = self.conn.execute("SELECT * FROM rollbacks WHERE operation_id = ?", (operation_id,)).fetchone()
                if row is not None:
                    if row["params_hash"] != params_hash:
                        reply = {"status": "rejected", "reason": "operation ID reused with different parameters"}
                    else:
                        reply = {"status": "existing", "rollback_status": row["status"]}
                else:
                    self.conn.execute(
                        "INSERT INTO rollbacks VALUES (?, ?, ?, ?, ?, 'accepted', 1)",
                        (operation_id, task_id, causation_id, params_hash, json.dumps(params)),
                    )
                    self._outbox("accepted", operation_id, task_id, causation_id, params, 1)
                    reply = {"status": "accepted"}
            if self.drop_next_reply:
                self.drop_next_reply = False
                raise ReplyLost(f"reply for {operation_id} was lost after the service committed it")
            return reply

    # --- State query ------------------------------------------------------------

    def get_operation(self, operation_id):
        row = self.conn.execute("SELECT status, sequence FROM rollbacks WHERE operation_id = ?", (operation_id,)).fetchone()
        return None if row is None else {"status": row["status"], "sequence": row["sequence"]}

    # --- The service's own work -------------------------------------------------

    def run_pending(self):
        """Carry out accepted rollbacks. Each step writes its state change and outbox record together."""
        rows = self.conn.execute("SELECT * FROM rollbacks WHERE status = 'accepted'").fetchall()
        for row in rows:
            op, task, cause, params = row["operation_id"], row["task_id"], row["causation_id"], json.loads(row["params"])
            with self.conn:
                self.conn.execute("UPDATE rollbacks SET status = 'started', sequence = 2 WHERE operation_id = ?", (op,))
                self._outbox("started", op, task, cause, params, 2)
            with self.conn:
                self.conn.execute(
                    "INSERT INTO ledger (operation_id, effect) VALUES (?, ?)",
                    (op, f"rolled back {params['deployment']} to {params['restored_version']}"),
                )
                self.conn.execute("UPDATE rollbacks SET status = 'completed', sequence = 3 WHERE operation_id = ?", (op,))
                self._outbox("completed", op, task, cause, params, 3)

    def publish_outbox(self):
        """The outbox publisher. If it crashes after publishing but before marking a record
        as sent, it publishes that event again on the next run."""
        rows = self.conn.execute("SELECT id, body FROM outbox WHERE published = 0 ORDER BY id").fetchall()
        for row in rows:
            self.broker.publish(json.loads(row["body"]))
            if self.crash_publisher_before_mark:
                self.crash_publisher_before_mark = False
                return
            with self.conn:
                self.conn.execute("UPDATE outbox SET published = 1 WHERE id = ?", (row["id"],))

    def effect_count(self, operation_id=None):
        if operation_id is None:
            return self.conn.execute("SELECT COUNT(*) FROM ledger").fetchone()[0]
        return self.conn.execute("SELECT COUNT(*) FROM ledger WHERE operation_id = ?", (operation_id,)).fetchone()[0]

    def _outbox(self, verb, operation_id, task_id, causation_id, params, sequence):
        event = new_event(
            f"com.example.rollback.{verb}.v1", SOURCE, f"deployment/{params['deployment']}",
            task_id, operation_id, causation_id,
            {"deployment_version": params["current_version"], "restored_version": params["restored_version"]},
            sequence,
        )
        self.conn.execute("INSERT INTO outbox (body) VALUES (?)", (json.dumps(event),))
