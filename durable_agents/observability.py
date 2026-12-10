# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""Optional Datadog tracing.

If ddtrace is installed and the demo runs under `ddtrace-run`, each span carries the
task and operation IDs as tags. With Agent Observability enabled (DD_LLMOBS_ENABLED=1),
the harness's work and tool calls also appear as an agent trace. Without ddtrace,
these helpers do nothing.
"""
from __future__ import annotations

import contextlib
import json

try:  # pragma: no cover - depends on the reader's environment
    from ddtrace import tracer
except ImportError:  # pragma: no cover
    tracer = None

try:  # pragma: no cover
    from ddtrace.llmobs import LLMObs
except ImportError:  # pragma: no cover
    LLMObs = None


def _llmobs_enabled():
    return LLMObs is not None and getattr(LLMObs, "enabled", False)


@contextlib.contextmanager
def span(name, **tags):
    if tracer is None:
        yield None
        return
    with tracer.trace(name, service="durable-agents-demo") as s:
        for key, value in tags.items():
            if value is not None:
                s.set_tag(key, value)
        yield s


@contextlib.contextmanager
def agent_span(name, **tags):
    """An Agent Observability agent span, or an APM span if Agent Observability is off."""
    if not _llmobs_enabled():
        with span(name, **tags) as s:
            yield s
        return
    with LLMObs.agent(name=name) as s:
        LLMObs.annotate(span=s, tags={k: v for k, v in tags.items() if v is not None})
        yield s


@contextlib.contextmanager
def tool_span(name, input_data=None, **tags):
    """An Agent Observability tool span, or an APM span if Agent Observability is off.
    Call record_output() inside the block to attach the tool's result."""
    if not _llmobs_enabled():
        with span(f"tool.{name}", **tags) as s:
            yield s
        return
    with LLMObs.tool(name=name) as s:
        LLMObs.annotate(span=s, input_data=json.dumps(input_data) if input_data is not None else None,
                        tags={k: v for k, v in tags.items() if v is not None})
        yield s


def record_output(s, output_data):
    if s is not None and _llmobs_enabled():
        LLMObs.annotate(span=s, output_data=json.dumps(output_data))
