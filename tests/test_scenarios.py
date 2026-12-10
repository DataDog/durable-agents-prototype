# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
import unittest

from durable_agents.coordination import InvalidTransition
from durable_agents.deployment_service import ReplyLost
from durable_agents.events import new_event
from durable_agents.scenarios import OP, SCENARIOS, TASK, World


def quiet(*_args, **_kwargs):
    pass


class ScenarioTests(unittest.TestCase):
    def test_naive_retry_duplicates_the_rollback(self):
        self.assertEqual(SCENARIOS["naive-retry"](quiet)["effects"], 2)

    def test_recovery_scenarios_run_the_rollback_once(self):
        for name in ("lost-reply", "reconcile", "harness-crash", "duplicate-event", "late-event"):
            with self.subTest(name):
                result = SCENARIOS[name](quiet)
                self.assertEqual(result["effects"], 1)
                self.assertEqual(result["state"], "completed")

    def test_new_harness_does_not_repeat_the_investigation(self):
        self.assertEqual(SCENARIOS["harness-crash"](quiet)["investigations"], 1)

    def test_duplicates_and_stale_events_are_ignored(self):
        self.assertGreater(SCENARIOS["duplicate-event"](quiet)["duplicates_ignored"], 0)
        self.assertGreater(SCENARIOS["late-event"](quiet)["stale_ignored"], 0)

    def test_reused_operation_id_with_new_parameters_is_rejected(self):
        w = World(quiet)
        params = {"deployment": "prod-checkout", "current_version": "v183", "restored_version": "v182"}
        w.deployment.request_rollback("rollback-781", params, TASK, "cmd-1")
        reply = w.deployment.request_rollback("rollback-781", {**params, "restored_version": "v170"}, TASK, "cmd-2")
        self.assertEqual(reply["status"], "rejected")

    def test_state_machine_rejects_invalid_transitions(self):
        w = World(quiet)
        w.cl.create_task(TASK, {"summary": "test"})
        with self.assertRaises(InvalidTransition):
            w.cl._transition(TASK, "completed")

    def test_approval_redelivered_after_failing_before_the_command_is_sent(self):
        w = World(quiet)
        w.start_task()
        w.cl.issue_rollback = fail_once(w.cl.issue_rollback, before=True)
        with self.assertRaises(RuntimeError):
            w.cl.consume()
        w.cl.consume()
        w.pump()
        self.assertEqual(w.cl.state(TASK), "completed")
        self.assertEqual(w.deployment.effect_count(OP), 1)

    def test_approval_redelivered_after_failing_once_the_command_was_sent(self):
        w = World(quiet)
        w.start_task()
        w.cl.issue_rollback = fail_once(w.cl.issue_rollback, before=False)
        with self.assertRaises(RuntimeError):
            w.cl.consume()
        w.cl.consume()
        w.pump()
        self.assertEqual(w.cl.state(TASK), "completed")
        self.assertEqual(w.deployment.effect_count(OP), 1)

    def test_lease_expiry_after_approval_does_not_redispatch_the_task(self):
        w = World(quiet)
        w.start_task()
        w.cl.consume()  # The rollback is accepted but hasn't run yet.
        w.clock.advance(w.cl.lease_seconds + 1)
        self.assertEqual(w.cl.check_leases(), [])
        w.pump()
        self.assertEqual(w.cl.state(TASK), "completed")
        self.assertEqual(w.deployment.effect_count(OP), 1)
        self.assertNotIn(TASK, w.approval.pending)


    def test_retry_survives_a_second_lost_reply(self):
        w = World(quiet)
        w.start_task()
        w.deployment.drop_next_reply = True
        w.cl.consume()
        w.deployment.drop_next_reply = True
        w.cl.retry_unknown(TASK)  # The retry's reply is lost too.
        self.assertEqual(w.cl.state(TASK), "outcome-unknown")
        w.cl.retry_unknown(TASK)
        w.pump()
        self.assertEqual(w.cl.state(TASK), "completed")
        self.assertEqual(w.deployment.effect_count(OP), 1)

    def test_event_for_an_unknown_operation_is_ignored(self):
        w = World(quiet)
        w.start_task()
        event = new_event("com.example.rollback.completed.v1", "deployment-service", "deployment/prod-checkout",
                          TASK, "rollback-999", "cmd-999", {}, sequence=3)
        w.cl.handle_event(event)
        self.assertEqual(w.cl.ignored_events, 1)
        self.assertEqual(w.cl.state(TASK), "input-required")

    def test_reconcile_resends_an_operation_the_service_never_received(self):
        w = World(quiet)
        w.start_task()
        w.deployment.request_rollback = lose_first_request(w.deployment.request_rollback)
        w.cl.consume()  # The request never reaches the service.
        self.assertEqual(w.cl.state(TASK), "outcome-unknown")
        w.cl.reconcile(TASK)
        w.pump()
        self.assertEqual(w.cl.state(TASK), "completed")
        self.assertEqual(w.deployment.effect_count(OP), 1)


def lose_first_request(fn):
    """Make the first request disappear before it reaches the service."""
    calls = []

    def wrapper(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise ReplyLost("the request was lost before it reached the service")
        return fn(*args, **kwargs)

    return wrapper


def fail_once(fn, before):
    """Make the first call fail, either before fn runs or after it returns."""
    calls = []

    def wrapper(*args, **kwargs):
        calls.append(1)
        first = len(calls) == 1
        if first and before:
            raise RuntimeError("process stopped before the command was sent")
        result = fn(*args, **kwargs)
        if first:
            raise RuntimeError("process stopped after the command was sent")
        return result

    return wrapper


if __name__ == "__main__":
    unittest.main()
