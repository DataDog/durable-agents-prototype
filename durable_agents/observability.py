"""Optional Datadog tracing.

If ddtrace is installed and the demo runs under `ddtrace-run`, each span carries the
task and operation IDs as tags. Without ddtrace, these helpers do nothing.
"""
from __future__ import annotations

import contextlib

try:  # pragma: no cover - depends on the reader's environment
    from ddtrace import tracer
except ImportError:  # pragma: no cover
    tracer = None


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
