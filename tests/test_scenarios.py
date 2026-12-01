import unittest

from durable_agents.coordination import InvalidTransition
from durable_agents.scenarios import SCENARIOS, TASK, World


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


if __name__ == "__main__":
    unittest.main()
