"""Child process for test_claim_is_atomic_under_contention: claim and finish runs until none are left.

usage: python claim_child.py <db_path> <worker_id> <go_file>
Prints a JSON list of [run_id, fence] pairs it claimed.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from aegis.distributed.backend import open_store
from aegis.store import RunStatus


def main(db: str, worker_id: str, go: str) -> None:
    store = open_store(db)
    deadline = time.monotonic() + 30
    while not Path(go).exists():  # start barrier, so the workers really contend
        if time.monotonic() > deadline:
            raise SystemExit("no go signal")
        time.sleep(0.005)
    claimed = []
    while (lease := store.claim_next(worker_id, lease_ttl=60)) is not None:
        claimed.append([lease.run_id, lease.fence])
        store.finish(lease, RunStatus.SUCCEEDED, result_text=worker_id)
    print(json.dumps(claimed))


if __name__ == "__main__":
    main(*sys.argv[1:4])
