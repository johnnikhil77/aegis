"""Security invariant S6: workspace file reads stay inside the workspace root."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from aegis.tools.packs import DEFAULT_WORKSPACE_ROOT
from aegis.tools.registry import ArgsValidationError, ToolRegistry
from aegis.tools.workspace import build_workspace_tools


@pytest.fixture
def ws(tmp_path: Path) -> Path:
    root = tmp_path / "ws"
    (root / "docs").mkdir(parents=True)
    (root / "docs" / "guide.md").write_bytes(b"# Guide\nhello")
    (root / ".env").write_text("GOOGLE_API_KEY=secret", encoding="utf-8")
    (root / "docs" / ".hidden.md").write_text("hidden", encoding="utf-8")
    (root / "server.key").write_text("-----BEGIN PRIVATE KEY-----", encoding="utf-8")  # aegis: allow-secret-pattern (fake fixture)
    (root / "blob.bin").write_bytes(b"\x00\x01\x02binary")
    (root / "big.txt").write_text("x" * 100, encoding="utf-8")
    (tmp_path / "outside.txt").write_text("TOP SECRET OUTSIDE", encoding="utf-8")
    (tmp_path / "outside_dir").mkdir()
    (tmp_path / "outside_dir" / "loot.txt").write_text("TOP SECRET DIR", encoding="utf-8")
    return root


@pytest.fixture
def tools(ws: Path) -> ToolRegistry:
    r = ToolRegistry()
    r.register_all(build_workspace_tools(ws, max_bytes=50))
    return r


def read(tools: ToolRegistry, path: str) -> dict:
    return tools.get("read_workspace_file").func(path=path)


def test_reads_inside_root(tools: ToolRegistry) -> None:
    res = read(tools, "docs/guide.md")
    assert res["content"] == "# Guide\nhello" and res["truncated"] is False
    assert read(tools, "docs\\guide.md")["content"].startswith("# Guide")  # Windows separator
    assert read(tools, "./docs/./guide.md")["content"].startswith("# Guide")


@pytest.mark.parametrize(
    "path",
    [
        "../outside.txt",
        "..\\outside.txt",
        "docs/../../outside.txt",
        "/etc/passwd",
        "\\Windows\\win.ini",
        "C:\\Windows\\win.ini",
        "C:/Windows/win.ini",
        "\\\\server\\share\\file.txt",
        "~/secrets.txt",
        ".env",
        "docs/.hidden.md",
        "server.key",
        "docs/guide.md:stream",
        "docs/guide.md\x00.txt",
    ],
)
def test_s6_refuses_escapes_and_secrets(tools: ToolRegistry, path: str) -> None:
    res = read(tools, path)
    assert res["error"].startswith("refused:"), res
    assert "TOP SECRET" not in str(res) and "secret" not in res.get("content", "")


def test_windows_device_names_not_readable(tools: ToolRegistry) -> None:
    for name in ("NUL", "CON", "docs/AUX"):
        assert "error" in read(tools, name)


def test_symlink_escape_refused(tools: ToolRegistry, ws: Path) -> None:
    link = ws / "docs" / "sneaky.txt"
    try:
        os.symlink(ws.parent / "outside.txt", link)
    except (OSError, NotImplementedError):
        pytest.skip("creating symlinks needs Developer Mode or admin rights on Windows")
    res = read(tools, "docs/sneaky.txt")
    assert "escapes the workspace root" in res["error"]
    listing = tools.get("list_workspace_files").func(path="docs")
    assert "sneaky.txt" not in [e["name"] for e in listing["entries"]]


@pytest.mark.skipif(sys.platform != "win32", reason="NTFS junctions are Windows-only")
def test_junction_escape_refused(tools: ToolRegistry, ws: Path) -> None:
    """Junctions need no special rights on Windows, so this escape is always testable."""
    import _winapi

    _winapi.CreateJunction(str(ws.parent / "outside_dir"), str(ws / "docs" / "portal"))
    res = read(tools, "docs/portal/loot.txt")
    assert "escapes the workspace root" in res["error"] and "TOP SECRET" not in str(res)
    names = [e["name"] for e in tools.get("list_workspace_files").func(path="docs")["entries"]]
    assert "portal" not in names
    assert "escapes" in tools.get("list_workspace_files").func(path="docs/portal")["error"]


def test_binary_directory_missing_and_truncation(tools: ToolRegistry) -> None:
    assert "looks binary" in read(tools, "blob.bin")["error"]
    assert "not a readable file" in read(tools, "docs")["error"]
    assert "not a readable file" in read(tools, "nope.md")["error"]
    big = read(tools, "big.txt")
    assert big["truncated"] is True and len(big["content"]) == 50 and big["bytes"] == 100


def test_listing_hides_dotfiles_and_secrets(tools: ToolRegistry) -> None:
    names = [e["name"] for e in tools.get("list_workspace_files").func()["entries"]]
    assert names == ["big.txt", "blob.bin", "docs"]
    assert "refused" in tools.get("list_workspace_files").func(path="..")["error"]


def test_schema_limits(tools: ToolRegistry) -> None:
    with pytest.raises(ArgsValidationError):
        tools.get("read_workspace_file").validate_args({"path": "x" * 600})
    with pytest.raises(ArgsValidationError):
        tools.get("read_workspace_file").validate_args({"path": ""})


def test_repo_workspace_has_policy_doc() -> None:
    r = ToolRegistry()
    r.register_all(build_workspace_tools(DEFAULT_WORKSPACE_ROOT))
    res = r.get("read_workspace_file").func(path="policies/vip-protection-policy.md")
    assert "FIN-POL-2026-04" in res["content"]


def test_root_must_exist(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not a directory"):
        build_workspace_tools(tmp_path / "missing")
