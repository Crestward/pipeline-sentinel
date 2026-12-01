"""The lab's copy of the dbt project: a git repository, so a code fault is a real commit and the
collector can read `git diff` since the last good run. warehouse-graph's own project is never
touched.

The copy adds three warn-level checks (`overlay/`) that represent known-flaky checks: the
noise generator makes them warn on some incidents.
"""

from __future__ import annotations

import os
import shutil
import stat
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

OVERLAY = Path(__file__).parent / "overlay"
BASELINE = "baseline"
_IGNORE = shutil.ignore_patterns(
    "target", "target_*", "logs", "dbt_packages", "__pycache__", ".user.yml"
)
# Fixed identity and dates: the same edits give the same commit hashes on every run.
_BASE_DATE = "2026-11-30T21:00:00+13:00"
_GIT_ENV = {
    "GIT_AUTHOR_NAME": "Kiwi Data Platform",
    "GIT_AUTHOR_EMAIL": "data-platform@kiwiretail.example",
    "GIT_COMMITTER_NAME": "Kiwi Data Platform",
    "GIT_COMMITTER_EMAIL": "data-platform@kiwiretail.example",
    "GIT_AUTHOR_DATE": _BASE_DATE,
    "GIT_COMMITTER_DATE": _BASE_DATE,
}
# The job never waits on a lock for long; a held lock surfaces as an error (infra_transient).
LOCK_TIMEOUT = "5s"


@dataclass(frozen=True)
class Commit:
    message: str
    author: str  # "Name <email>"
    date: str  # ISO 8601


@dataclass
class DbtRun:
    command: str
    returncode: int
    stdout: str
    seconds: float
    artifacts: dict[str, bytes] = field(default_factory=dict)


def _make_writable(func: Any, path: str, _exc: BaseException) -> None:
    """git marks its objects read-only; Windows won't delete those until they're writable."""
    os.chmod(path, stat.S_IWRITE)
    func(path)


class Workspace:
    def __init__(self, root: Path, database: str) -> None:
        self.root = root
        self.database = database

    # -- git ---------------------------------------------------------------------------------

    def git(self, *args: str, env: dict[str, str] | None = None) -> str:
        out = subprocess.run(
            ["git", "-c", "core.autocrlf=false", "-c", "core.safecrlf=false", *args],
            cwd=self.root,
            env={**os.environ, **_GIT_ENV, **(env or {})},
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=True,
        )
        return out.stdout

    def create(self, template: Path) -> str:
        """Fresh copy of `template` plus the overlay, committed and tagged `baseline`."""
        if self.root.exists():
            shutil.rmtree(self.root, onexc=_make_writable)
        shutil.copytree(template, self.root, ignore=_IGNORE)
        shutil.copytree(OVERLAY, self.root, dirs_exist_ok=True)
        # Exact bytes, the same on every OS: they are part of the baseline commit, and so of every
        # commit hash in the ground truth. (CRLF because the incidents were captured with it.)
        (self.root / ".gitignore").write_bytes(b"target/\r\nlogs/\r\ndbt_packages/\r\n")
        self.git("init", "-q", "-b", "main")
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "Nightly release: kiwi_retail")
        self.git("tag", BASELINE)
        return self.head()

    def head(self) -> str:
        return self.git("rev-parse", "HEAD").strip()

    def commit(self, paths: list[str], c: Commit) -> str:
        name, _, email = c.author.partition(" <")
        env = {
            "GIT_AUTHOR_NAME": name,
            "GIT_AUTHOR_EMAIL": email.rstrip(">"),
            "GIT_AUTHOR_DATE": c.date,
            "GIT_COMMITTER_DATE": c.date,
        }
        self.git("add", *paths)
        self.git("commit", "-q", "-m", c.message, env=env)
        return self.head()

    def edit(self, rel: str, find: str, replace: str) -> None:
        """Replace the single occurrence of `find` in a project file."""
        path = self.root / rel
        text = path.read_bytes().decode("utf-8")  # bytes: keep the file's line endings
        if "\r\n" in text:
            find, replace = find.replace("\n", "\r\n"), replace.replace("\n", "\r\n")
        if text.count(find) != 1:
            raise ValueError(f"{rel}: expected exactly one {find!r}, found {text.count(find)}")
        path.write_bytes(text.replace(find, replace).encode("utf-8"))

    def diff_since_baseline(self) -> str:
        return self.git("diff", BASELINE, "HEAD")

    def log_since_baseline(self) -> str:
        return self.git("log", "--format=%H%n%an <%ae>%n%aI%n%s%n", f"{BASELINE}..HEAD")

    def reset(self) -> None:
        """Back to the baseline commit, with no stray files (target/ and logs/ are kept)."""
        self.git("reset", "-q", "--hard", BASELINE)
        self.git("clean", "-q", "-fd")

    def is_clean(self) -> bool:
        return self.head() == self.git("rev-parse", BASELINE).strip() and not self.git(
            "status", "--porcelain"
        )

    # -- dbt ---------------------------------------------------------------------------------

    def dbt(
        self,
        args: list[str],
        log_dir: Path,
        env: dict[str, str] | None = None,
        collect: tuple[str, ...] = (),
    ) -> DbtRun:
        exe = shutil.which("dbt")
        if exe is None:
            raise RuntimeError("dbt not found; run `uv sync`")
        cmd = [
            exe,
            *args,
            "--project-dir",
            str(self.root),
            "--profiles-dir",
            str(self.root),
            "--log-path",
            str(log_dir),
            "--no-use-colors",
        ]
        target = self.root / "target"
        for name in collect:
            (target / name).unlink(missing_ok=True)
        run_env = {
            **os.environ,
            "POSTGRES_DB": self.database,
            "PGOPTIONS": f"-c lock_timeout={LOCK_TIMEOUT}",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "PYTHONIOENCODING": "utf-8",
            **(env or {}),
        }
        start = time.monotonic()
        out = subprocess.run(
            cmd,
            env=run_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )
        artifacts = {n: (target / n).read_bytes() for n in collect if (target / n).exists()}
        return DbtRun(
            command="dbt " + " ".join(args),
            returncode=out.returncode,
            stdout=out.stdout + out.stderr,
            seconds=round(time.monotonic() - start, 2),
            artifacts=artifacts,
        )
