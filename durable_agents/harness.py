# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""The agent harness: runs the model and tool calls for a task.

The model is a deterministic stub, so the demo runs without API keys. Swap in a real
model call in `_decide` to see the same patterns with an LLM.
"""
from __future__ import annotations

from .observability import agent_span, record_output, tool_span


class HarnessCrashed(Exception):
    pass


class Tools:
    """Read-only tools the harness calls directly, with request-response."""

    def __init__(self, say=print):
        self.say = say
        self.calls = []

    def query_logs(self, service, task_id=None):
        self.calls.append(("query_logs", service))
        self.say(f"   tool call: query_logs({service})")
        with tool_span("query_logs", input_data={"service": service}, taskid=task_id) as s:
            result = {"errors": 1842, "top_error": "upstream 503 from payments-client v183"}
            record_output(s, result)
        return result

    def deploy_history(self, service, task_id=None):
        self.calls.append(("deploy_history", service))
        self.say(f"   tool call: deploy_history({service})")
        with tool_span("deploy_history", input_data={"service": service}, taskid=task_id) as s:
            result = {"current": "v183", "previous": "v182", "deployed_minutes_ago": 12}
            record_output(s, result)
        return result


class AgentHarness:
    def __init__(self, harness_id, coordination, tools, say=print, crash_after_report=False):
        self.id, self.cl, self.tools, self.say = harness_id, coordination, tools, say
        self.crash_after_report = crash_after_report

    def run(self, task_id):
        with agent_span("remediation-agent", taskid=task_id, harness=self.id):
            self._run(task_id)

    def _run(self, task_id):
        task = self.cl.start(task_id, self.id)
        if "investigation_report" in task["record"]["artifacts"]:
            self.say(f"   {self.id} found the stored investigation report, so it skips the investigation")
        else:
            logs = self.tools.query_logs("checkout", task_id=task_id)
            history = self.tools.deploy_history("checkout", task_id=task_id)
            self.cl.heartbeat(task_id, self.id)
            report = f"5xx spike began after {history['current']}; {logs['top_error']}"
            self.cl.record_artifact(task_id, self.id, "investigation_report", report)
            if self.crash_after_report:
                raise HarnessCrashed(f"{self.id} stopped after storing its report")
        proposal = self._decide()
        self.say(f"   {self.id} proposes rolling back checkout to {proposal['restored_version']}")
        self.cl.propose_rollback(task_id, self.id, proposal)

    def _decide(self):
        """Stub for the model's decision."""
        return {"deployment": "prod-checkout", "current_version": "v183", "restored_version": "v182"}
