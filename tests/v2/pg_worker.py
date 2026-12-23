"""`aegis worker` with fault plans on PostgreSQL, for tests only.

The shipped CLI refuses fault plans on anything but a local SQLite file (S15), so the tests replace
its loader here, outside the package, instead of weakening that rule."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from aegis.cli import main
from aegis.distributed import faults


def _load(path, *, store, env=None):
    return faults.FaultPlan.from_dict(json.loads(Path(path).read_text(encoding="utf-8")), crash_mode="exit")


if __name__ == "__main__":
    faults.load_fault_plan = _load
    raise SystemExit(main(sys.argv[1:]))
