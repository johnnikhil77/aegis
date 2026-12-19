"""Re-runs the Hour-0 ADK spike so an ADK upgrade that breaks pause/approve/resume
or crash-resume fails CI loudly. Offline: uses a scripted fake model."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

SPIKE = Path(__file__).resolve().parent.parent / "spikes" / "hour0_adk_spike.py"


def test_adk_hitl_and_resume_spike() -> None:
    proc = subprocess.run([sys.executable, str(SPIKE)], capture_output=True, text=True, timeout=240)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "SUMMARY: 17/17 checks passed" in proc.stdout
