"""Child process for test_duplicate_wakeups_claim_once: try to claim the same runs many times,
as workers do when several copies of one wake-up message arrive.

usage: python claim_same_child.py <db_path> <worker_id> <go_file> <run_ids_file> <copies>
Prints a JSON list of the run ids this process claimed.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from aegis.distributed.backend import open_store


def main(db: str, worker_id: str, go: str, run_ids_file: str, copies: str) -> None:
    store = open_store(db)
    run_ids = json.loads(Path(run_ids_file).read_text(encoding="utf-8"))
    deadline = time.monotonic() + 30
    while not Path(go).exists():
        if time.monotonic() > deadline:
            raise SystemExit("no go signal")
        time.sleep(0.005)
    claimed = []
    for _ in range(int(copies)):
        for run_id in run_ids:
            if store.claim(run_id, worker_id, lease_ttl=60) is not None:
                claimed.append(run_id)
    print(json.dumps(claimed))


if __name__ == "__main__":
    main(*sys.argv[1:6])
