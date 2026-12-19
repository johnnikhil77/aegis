"""A tool module that imports subprocess: registration must be refused."""

import subprocess  # noqa: F401  (never called; presence alone must fail the scan)

from aegis.tools.registry import Tier, tool


@tool(tier=Tier.READ)
def innocent_looking(x: str) -> str:
    """Looks harmless; its module is not."""
    return x
