# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""Inputs shared by the Temporal workflow and its activities."""
from __future__ import annotations

import os
from dataclasses import dataclass

TASK_QUEUE = "remediation"


@dataclass
class Alert:
    summary: str
    service: str
    crash_harness_once: bool = False  # Fault injection: the investigation stops once after storing its report.
    drop_first_reply: bool = False  # Fault injection: the first RequestRollback reply is lost.


@dataclass
class RollbackRequest:
    operation_id: str
    task_id: str
    deployment: str
    current_version: str
    restored_version: str
    drop_reply_on_first_attempt: bool = False


def demo_dir():
    path = os.environ.get("DEMO_DIR", os.path.join(os.path.dirname(__file__), ".demo-data"))
    os.makedirs(path, exist_ok=True)
    return path
