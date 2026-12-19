"""Sandboxed, read-only workspace file tools (security invariant S6).

Every path is resolved (symlinks included) and must stay inside the
configured root. Refused:

* absolute paths, drive letters, UNC paths, ``~``, NUL bytes, and ``:``
  (Windows alternate data streams / device paths);
* any component starting with ``.`` (``.env``, ``.git``, ...) and secret-looking
  files (``*.key``, ``*.pem``, ``*.p12``, ``*.pfx``, ``id_rsa*``);
* anything that isn't a regular file, binary files, and reads over the size cap
  (truncated, and flagged as truncated).
"""

from __future__ import annotations

import fnmatch
from collections.abc import Callable
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Annotated, Any

from pydantic import Field

from aegis.tools.registry import Tier, tool

DEFAULT_MAX_BYTES = 64 * 1024
SECRET_PATTERNS = ("*.key", "*.pem", "*.p12", "*.pfx", "id_rsa*", "id_ed25519*", "*.kdbx")
RelPath = Annotated[str, Field(min_length=1, max_length=512, description="Path relative to the workspace root")]


class SandboxViolation(ValueError):
    pass


def resolve_in_root(root: Path, rel: str) -> Path:
    """Resolve ``rel`` under ``root`` or raise SandboxViolation. Doesn't require existence."""
    if "\x00" in rel:
        raise SandboxViolation("NUL byte in path")
    if ":" in rel:
        raise SandboxViolation("':' is not allowed in paths (drive letters, streams, devices)")
    if rel.startswith(("~", "/", "\\")) or PureWindowsPath(rel).is_absolute() or PurePosixPath(rel).is_absolute():
        raise SandboxViolation("absolute paths are not allowed")
    parts = [p for p in rel.replace("\\", "/").split("/") if p not in ("", ".")]
    for part in parts:
        if part == "..":
            raise SandboxViolation("'..' is not allowed")
        if part.startswith("."):
            raise SandboxViolation(f"hidden path component {part!r} is not allowed")
        if any(fnmatch.fnmatch(part.lower(), pat) for pat in SECRET_PATTERNS):
            raise SandboxViolation(f"{part!r} looks like a secret and is not readable")
    root_resolved = root.resolve(strict=True)
    target = root_resolved.joinpath(*parts).resolve(strict=False)
    if target != root_resolved and root_resolved not in target.parents:
        raise SandboxViolation("path escapes the workspace root")
    return target


def build_workspace_tools(root: Path | str, *, max_bytes: int = DEFAULT_MAX_BYTES) -> list[Callable[..., Any]]:
    root = Path(root)
    if not root.is_dir():
        raise ValueError(f"workspace root {root} is not a directory")

    @tool(tier=Tier.READ)
    def list_workspace_files(path: RelPath = ".") -> dict:
        """List files and folders in a workspace directory (relative path; hidden entries omitted)."""
        try:
            target = resolve_in_root(root, path)
        except SandboxViolation as exc:
            return {"error": f"refused: {exc}"}
        if not target.is_dir():
            return {"error": f"{path} is not a directory"}
        entries = []
        for child in sorted(target.iterdir(), key=lambda p: p.name.lower()):
            if child.name.startswith("."):
                continue
            try:
                resolve_in_root(root, str(child.relative_to(root.resolve())))
            except (SandboxViolation, ValueError):
                continue  # symlink pointing outside, or secret-looking name
            entries.append({"name": child.name, "type": "dir" if child.is_dir() else "file",
                            **({"bytes": child.stat().st_size} if child.is_file() else {})})
        return {"path": path, "entries": entries}

    @tool(tier=Tier.READ)
    def read_workspace_file(path: RelPath) -> dict:
        """Read a UTF-8 text file from the workspace (relative path). Large files are truncated."""
        try:
            target = resolve_in_root(root, path)
        except SandboxViolation as exc:
            return {"error": f"refused: {exc}"}
        if not target.is_file():
            return {"error": f"{path} is not a readable file"}
        size = target.stat().st_size
        with target.open("rb") as fh:
            data = fh.read(max_bytes + 1)
        if b"\x00" in data[:4096]:
            return {"error": f"{path} looks binary; only text files can be read"}
        truncated = len(data) > max_bytes
        return {"path": path, "bytes": size, "truncated": truncated,
                "content": data[:max_bytes].decode("utf-8", errors="replace")}

    return [list_workspace_files, read_workspace_file]
