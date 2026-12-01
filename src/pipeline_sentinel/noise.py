"""Noise that every real incident comes with (task 10.3), seeded per incident:

- **flaky checks:** the overlay's warn-level checks fire (`KIWI_*` environment variables);
- **an unrelated freshness warning:** another source is late, but within its error threshold;
- **a harmless commit:** a description or comment change since the last good run, so "the code
  changed" doesn't by itself mean `bad_code_change`;
- **chatter:** orchestrator, loader and BI log lines that have nothing to do with the failure.
"""

from __future__ import annotations

import datetime as dt
import random
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from pipeline_sentinel.lab import Lab
from pipeline_sentinel.workspace import Commit

Level = Literal["low", "medium", "high"]
CHATTER_LINES: dict[Level, tuple[int, int]] = {
    "low": (10, 40),
    "medium": (100, 400),
    "high": (800, 2000),
}
FLAKY = {
    "KIWI_POS_SYNC_LAG_MIN": (31, 240),
    "KIWI_AD_API_RETRIES": (4, 9),
    "KIWI_GATEWAY_UNSETTLED_BATCHES": (1, 6),
}


class NoiseSpec(BaseModel):
    model_config = ConfigDict(frozen=True)

    level: Level
    seed: int
    flaky: dict[str, str] = {}
    freshness_warn: dict[str, Any] | None = None  # {source, table, hours}
    benign_commit: dict[str, Any] | None = None  # {path, find, replace, message, author, date}
    chatter: int = 0

    def env(self) -> dict[str, str]:
        return dict(self.flaky)

    def apply(self, lab: Lab) -> None:
        if self.freshness_warn:
            w = self.freshness_warn
            lab.snapshot(w["table"])
            lab.set_loaded_at(w["table"], lab.loaded_at - dt.timedelta(hours=w["hours"]))
        if self.benign_commit:
            c = self.benign_commit
            lab.workspace.edit(c["path"], c["find"], c["replace"])
            lab.workspace.commit([c["path"]], Commit(c["message"], c["author"], c["date"]))

    @property
    def rebuild_selects(self) -> list[str]:
        out = []
        if self.freshness_warn:
            out.append(f"source:{self.freshness_warn['source']}.{self.freshness_warn['table']}+")
        if self.benign_commit and self.benign_commit["path"].endswith(".sql"):
            out.append(self.benign_commit["path"].rsplit("/", 1)[1].removesuffix(".sql") + "+")
        return out

    def chatter_lines(self, start: dt.datetime, end: dt.datetime, run_id: str) -> list[str]:
        """Timestamped lines spread over the run (and a little either side), in time order."""
        rng = random.Random(f"chatter:{self.seed}")
        span = max((end - start).total_seconds(), 1.0)
        lines = []
        for _ in range(self.chatter):
            at = start + dt.timedelta(seconds=rng.uniform(-30, span + 30))
            lines.append((at, _chatter(rng, run_id)))
        lines.sort(key=lambda x: x[0])
        return [f"{_ts(at)} - {text}" for at, text in lines]


def _ts(at: dt.datetime) -> str:
    return at.astimezone(dt.UTC).strftime("%Y-%m-%d %H:%M:%S,%f")[:-3] + " +0000"


_SENSORS = ["raw_landing_sensor", "ad_vendor_sftp_sensor", "hris_export_sensor", "bi_cache_sensor"]
_TABLES = ["customers", "orders", "order_items", "payments", "refunds", "products", "stores"]
_DASHBOARDS = ["exec-revenue", "store-ops", "marketing", "customer-health", "finance-close"]


def _chatter(rng: random.Random, run_id: str) -> str:
    pick = rng.randrange(10)
    if pick == 0:
        return (
            "dagster.daemon.SensorDaemon - INFO - Checking for new runs for sensor: "
            + rng.choice(_SENSORS)
        )
    if pick == 1:
        return (
            "dagster.daemon.SchedulerDaemon - INFO - Not launching run for schedule"
            f" hourly_bi_refresh: next tick at {rng.randrange(24):02d}:00"
        )
    if pick == 2:
        return (
            f"dagster - DEBUG - nightly_build - {run_id} - ENGINE_EVENT - "
            f"Multiprocess executor: process {rng.randrange(1000, 9999)} heartbeat"
        )
    if pick == 3:
        return (
            "kiwi.loader.commerce-replicator - INFO - replicated "
            f"{rng.randrange(0, 900)} rows from {rng.choice(_TABLES)} in "
            f"{rng.uniform(0.2, 9):.1f}s"
        )
    if pick == 4:
        return (
            "kiwi.loader.adtech-vendor-sftp - WARNING - SFTP listing slow "
            f"({rng.uniform(3, 30):.1f}s), retrying"
        )
    if pick == 5:
        return (
            "urllib3.connectionpool - WARNING - Retrying (Retry(total=2, connect=None, "
            "read=None)) after connection broken by 'ReadTimeoutError': /api/v2/metrics"
        )
    if pick == 6:
        return (
            "py.warnings - WARNING - DeprecationWarning: datetime.datetime.utcnow() is "
            "deprecated and scheduled for removal in a future version."
        )
    if pick == 7:
        return (
            f"kiwi.bi.refresh - INFO - dashboard {rng.choice(_DASHBOARDS)} cache warm "
            f"({rng.randrange(40, 2400)} ms)"
        )
    if pick == 8:
        return (
            f"dagster - INFO - hourly_bi_refresh - {rng.getrandbits(32):08x} - RUN_SUCCESS - "
            "Finished execution of run for 'hourly_bi_refresh'."
        )
    return (
        "dagster.code_server - INFO - Started Dagster code server for file "
        f"definitions.py on port {rng.randrange(40000, 60000)} in process "
        f"{rng.randrange(1000, 9999)}"
    )
