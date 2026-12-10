# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""CloudEvents-style envelopes for the events in the post's running example."""
from __future__ import annotations

import datetime
import uuid


def new_event(event_type, source, subject, taskid, operationid, causationid, data, sequence=None):
    """Build an event. Extension attribute names use only lowercase letters and digits,
    as the CloudEvents spec requires."""
    return {
        "specversion": "1.0",
        "id": f"evt-{uuid.uuid4().hex[:8]}",
        "source": source,
        "type": event_type,
        "subject": subject,
        "time": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "taskid": taskid,
        "operationid": operationid,
        "causationid": causationid,
        "sequence": sequence,
        "data": data,
    }


def short_type(event):
    """com.example.rollback.completed.v1 -> RollbackCompleted"""
    parts = event["type"].split(".")
    return parts[-3].capitalize() + parts[-2].capitalize()
