# Durable AI agents demo

A runnable companion to the Datadog blog post [Design durable AI agents that survive retries and failures](https://www.datadoghq.com/blog/durable-ai-agents/). It reproduces the post's running example: an agent investigates a 5xx spike on checkout and rolls back a faulty deployment (task-417, operation rollback-781), while the demo injects the failures the post describes.

Every scenario ends by checking the deployment service's **effect ledger**, its record of the rollbacks it actually performed. A passing scenario means the rollback ran exactly once, even though something failed along the way.

## Run it

The core demo uses only the Python standard library. You need Python 3.9 or later.

```bash
python3 -m durable_agents list          # see the scenarios
python3 -m durable_agents lost-reply    # run one
python3 -m durable_agents all           # run them all
python3 -m unittest discover -s tests   # run the tests
```

## Scenarios

| Scenario | What fails | What keeps the task correct |
|---|---|---|
| `naive-retry` | The reply is lost, and the agent retries as new work | Nothing. The rollback runs twice. This is the problem. |
| `lost-reply` | The reply to `RequestRollback` is lost | The task waits in outcome-unknown, and the retry reuses the operation ID |
| `reconcile` | The reply is lost, and the events are delayed | The coordination layer queries the deployment service by operation ID |
| `harness-crash` | The harness stops after storing its report | The lease expires, and a new harness resumes from the task record. The old harness is rejected when it comes back. |
| `duplicate-event` | The outbox publisher and the broker each deliver an event twice | The coordination layer applies each event ID once |
| `late-event` | `RollbackStarted` arrives after `RollbackCompleted` | Sequence numbers let the coordination layer reject the stale update |

## How the code maps to the post

| Post concept | Code |
|---|---|
| Coordination layer (deterministic state machine, task record, leases, reconciliation) | `durable_agents/coordination.py` |
| Agent harness and its read-only tools | `durable_agents/harness.py` |
| Deployment service: operation ID idempotency, transactional outbox, state query | `durable_agents/deployment_service.py` |
| Human approval | `durable_agents/approval.py` |
| Event stream, with at-least-once delivery (events only; commands are synchronous calls) | `durable_agents/broker.py` |
| CloudEvents envelope with `taskid`, `operationid`, and `causationid` | `durable_agents/events.py` |

The model in the harness is a deterministic stub, so the demo runs without API keys. Replace `AgentHarness._decide` with a real model call to try it with an LLM.

## The Temporal variant

`temporal_variant/` runs the same example with [Temporal](https://temporal.io/) as the coordination layer, and reuses the same mock deployment service. It injects two failures: the investigation stops once after storing its report, and the first `RequestRollback` reply is lost.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-temporal.txt
.venv/bin/python -m temporal_variant.run_demo
```

The first run downloads Temporal's local development server. To use a Temporal server you already run, add `--address localhost:7233`.

| Post concept | Temporal |
|---|---|
| Coordination layer | Workflow (`RemediationWorkflow`) |
| Task ID (task-417) | Workflow ID |
| Deterministic state machine | Workflow code, which Temporal replays from its event history |
| Harness work and tool calls | Activities |
| Heartbeats and recovery | Activity heartbeats. A retried activity resumes from its last heartbeat. |
| Human approval | Signal |
| Task state | Query |
| Operation ID | Passed to the `request_rollback` activity, so every retry carries it |
| Retries | Activity retry policy. Safe because the deployment service deduplicates by operation ID. |

Temporal retries activities on its own, so the operation ID matters even more here. Without it, Temporal's automatic retry of `request_rollback` would start a second rollback.

## Trace it with Datadog

If you install `ddtrace` and run the core demo under `ddtrace-run`, the coordination layer, harness, and deployment service emit spans tagged with `taskid` and `operationid`. `DD_PATCH_MODULES=sqlite3:false` turns off ddtrace's automatic SQLite spans, which would otherwise bury the demo's own spans:

```bash
pip install -r requirements-tracing.txt
DD_SERVICE=durable-agents-demo DD_PATCH_MODULES=sqlite3:false ddtrace-run python3 -m durable_agents lost-reply
```

To see the harness's work in [Agent Observability](https://docs.datadoghq.com/llm_observability/), also turn on LLM Observability. Each harness run appears as an agent span, and each tool call as a tool span with its input, output, and `taskid`:

```bash
DD_SERVICE=durable-agents-demo DD_PATCH_MODULES=sqlite3:false \
  DD_LLMOBS_ENABLED=1 DD_LLMOBS_ML_APP=durable-agents-demo \
  ddtrace-run python3 -m durable_agents harness-crash
```

In the `harness-crash` trace, both harnesses appear, but the tool calls appear only once, because the second harness resumes from the stored report.

Both commands send data through a running Datadog Agent. They were checked against a local stand-in for the Agent, not a real Datadog org. On Python 3.9, ddtrace may print a `TypeError` traceback from its symbol database at startup. It comes from a Python 3.9 bug, doesn't affect the demo or its traces, and doesn't appear on Python 3.10 or later.

## License

This project is licensed under the [Apache-2.0 License](LICENSE). Third-party dependencies and their licenses are listed in [LICENSE-3rdparty.csv](LICENSE-3rdparty.csv). To report a security issue, see [SECURITY.md](SECURITY.md).
