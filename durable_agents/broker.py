# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""A small durable event stream backed by SQLite.

It carries events only. Commands are synchronous calls, so they never pass through here.
Delivery is at least once: if a consumer's acknowledgment is lost, it receives the
same event again on the next poll.
"""
from __future__ import annotations

import json
import sqlite3


class Broker:
    def __init__(self, path):
        self.conn = sqlite3.connect(path)
        with self.conn:
            self.conn.execute("CREATE TABLE IF NOT EXISTS events (offset INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT)")
            self.conn.execute("CREATE TABLE IF NOT EXISTS offsets (consumer TEXT PRIMARY KEY, offset INTEGER)")
        # Fault injection: drop the next acknowledgment so the event is redelivered.
        self.lose_next_ack = False

    def publish(self, event):
        with self.conn:
            self.conn.execute("INSERT INTO events (body) VALUES (?)", (json.dumps(event),))

    def poll(self, consumer, limit=100):
        row = self.conn.execute("SELECT offset FROM offsets WHERE consumer = ?", (consumer,)).fetchone()
        committed = row[0] if row else 0
        rows = self.conn.execute(
            "SELECT offset, body FROM events WHERE offset > ? ORDER BY offset LIMIT ?", (committed, limit)
        ).fetchall()
        return [(offset, json.loads(body)) for offset, body in rows]

    def ack(self, consumer, offset):
        if self.lose_next_ack:
            self.lose_next_ack = False
            return False
        with self.conn:
            self.conn.execute(
                "INSERT INTO offsets (consumer, offset) VALUES (?, ?) "
                "ON CONFLICT(consumer) DO UPDATE SET offset = excluded.offset",
                (consumer, offset),
            )
        return True
