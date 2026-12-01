"""The lab's git workspace, on a tiny project: deterministic commits, exact resets."""

from __future__ import annotations

from pathlib import Path

import pytest

from pipeline_sentinel.workspace import Commit, Workspace


def _template(tmp_path: Path) -> Path:
    t = tmp_path / "template"
    (t / "models").mkdir(parents=True)
    (t / "models" / "a.sql").write_bytes(b"select\n    id,\n    amount\nfrom x\n")
    (t / "models" / "crlf.sql").write_bytes(b"select\r\n    id\r\nfrom y\r\n")
    (t / "target").mkdir()
    (t / "target" / "manifest.json").write_text("{}")
    return t


COMMIT = Commit(
    "fix: tidy a", "Mei Chen <mei.chen@kiwiretail.example>", "2026-11-30T22:00:00+13:00"
)


def test_same_edit_same_commit_hash(tmp_path: Path) -> None:
    shas = []
    for name in ("one", "two"):
        ws = Workspace(tmp_path / name, "db")
        ws.create(_template(tmp_path / f"t-{name}"))
        ws.edit("models/a.sql", "    amount\n", "    amont\n")
        shas.append(ws.commit(["models/a.sql"], COMMIT))
    assert shas[0] == shas[1]


def test_reset_restores_the_baseline_exactly(tmp_path: Path) -> None:
    ws = Workspace(tmp_path / "ws", "db")
    ws.create(_template(tmp_path))
    assert not (ws.root / "target").exists()  # build output isn't copied
    assert ws.is_clean()
    ws.edit("models/a.sql", "    id,\n", "    id\n")
    ws.commit(["models/a.sql"], COMMIT)
    (ws.root / "models" / "stray.sql").write_text("select 1")
    assert not ws.is_clean()
    assert "-    id," in ws.diff_since_baseline()
    assert "fix: tidy a" in ws.log_since_baseline()
    ws.reset()
    assert ws.is_clean()
    assert not (ws.root / "models" / "stray.sql").exists()
    assert ws.diff_since_baseline() == ""


def test_edits_keep_line_endings_and_need_a_unique_match(tmp_path: Path) -> None:
    ws = Workspace(tmp_path / "ws", "db")
    ws.create(_template(tmp_path))
    ws.edit("models/crlf.sql", "select\n    id", "select\n    idd")
    assert (ws.root / "models" / "crlf.sql").read_bytes() == b"select\r\n    idd\r\nfrom y\r\n"
    with pytest.raises(ValueError, match="exactly one"):
        ws.edit("models/a.sql", "    ", "  ")


def test_baseline_commit_does_not_depend_on_the_os(tmp_path: Path) -> None:
    """Every ground-truth commit hash builds on the baseline commit, so its tree must be the same
    bytes on Windows and Linux (it once differed by the .gitignore's line endings)."""
    ws = Workspace(tmp_path / "ws", "db")
    ws.create(_template(tmp_path))
    assert (ws.root / ".gitignore").read_bytes() == b"target/\r\nlogs/\r\ndbt_packages/\r\n"
