# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2.0 License.
# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.
"""Run the scenarios: python3 -m durable_agents [scenario ... | all | list]"""
from __future__ import annotations

import sys

from .scenarios import SCENARIOS


def run(name):
    print(f"\n=== {name}: {SCENARIOS[name].__doc__}")
    result = SCENARIOS[name](print)
    effects, expected = result["effects"], result["expected_effects"]
    print(f"\nResult: the deployment service performed the rollback {effects} time(s)", end="")
    if "state" in result:
        print(f"; task-417 is {result['state']}", end="")
    print()
    ok = effects == expected and result.get("state", "completed") == "completed"
    if "investigations" in result:
        print(f"The investigation ran {result['investigations']} time(s)")
        ok = ok and result["investigations"] == 1
    if name == "naive-retry":
        print("This is the duplicate the post describes." if ok else "Unexpected result.")
    else:
        print("PASS" if ok else "FAIL")
    return ok


def main(argv):
    if not argv or argv == ["list"]:
        print("Scenarios:")
        for name, fn in SCENARIOS.items():
            print(f"  {name:16} {fn.__doc__}")
        print("\nRun one with: python3 -m durable_agents lost-reply\nRun all with: python3 -m durable_agents all")
        return 0
    names = list(SCENARIOS) if argv == ["all"] else argv
    unknown = [n for n in names if n not in SCENARIOS]
    if unknown:
        print(f"Unknown scenario: {', '.join(unknown)}. Run `python3 -m durable_agents list`.")
        return 2
    results = [run(n) for n in names]
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
