"""Hour-0 scaffold smoke tests."""

from __future__ import annotations

import sys
from importlib.metadata import version

import aegis
from aegis.cli import main


def test_python_floor() -> None:
    assert sys.version_info >= (3, 12)


def test_adk_pinned_exactly() -> None:
    assert version("google-adk") == "2.17.1"


def test_cli_version(capsys) -> None:
    assert main(["--version"]) == 0
    assert capsys.readouterr().out.strip() == f"aegis {aegis.__version__}"
