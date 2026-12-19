"""Child process for tests/test_runner.py: park a run, or resume it and die mid-run.

usage: python crash_child.py <var_dir> park|crash
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

from aegis.models import Call
from aegis.runner import RunManager, RunnerLimits
from harness import CART, Harness, rescue_scripts


def main(var: Path, mode: str) -> None:
    if mode == "park":
        h = Harness(var, rescue_scripts())
        run = h.rt.submit(f"Rescue {CART}")
        asyncio.run(RunManager(h.rt, RunnerLimits(2, 60)).drain())
        assert h.store.get_run(run.run_id).status.value == "AWAITING_APPROVAL"
        print(run.run_id)
        return

    def die_after_reroute(req):
        # Operator's 3rd model call happens only after reroute_cart returned:
        # the effect is committed, the run is not finished. Kill the process here.
        sys.stdout.flush()
        os._exit(17)
        return Call("transfer_to_agent", {"agent_name": "coordinator"})  # pragma: no cover

    scripts = rescue_scripts(after_decision=[die_after_reroute])
    h = Harness(var, scripts)
    asyncio.run(RunManager(h.rt, RunnerLimits(2, 60)).drain())
    print("unreachable: should have been killed", file=sys.stderr)
    sys.exit(3)


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2])
