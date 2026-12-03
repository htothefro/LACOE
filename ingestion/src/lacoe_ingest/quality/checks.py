"""Post-load quality gates. Pure functions, so they are unit-testable without Spark."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal

from ..config import Feed

Severity = Literal["ok", "warn", "fail"]


@dataclass
class QualityStats:
    rows_loaded: int  # rows written to Bronze by this run
    rescued_rows: int  # of those, rows with a non-null _rescued_data
    latest_ingested_at: datetime | None  # newest _ingested_at in the Bronze table
    previous_rows_loaded: int | None = None  # rows_loaded of the last successful run


@dataclass
class CheckResult:
    name: str
    severity: Severity
    message: str


def evaluate(cfg: Feed, stats: QualityStats, now: datetime | None = None) -> list[CheckResult]:
    now = now or datetime.now(timezone.utc)
    q = cfg.quality
    results: list[CheckResult] = []

    # Freshness: age of the newest Bronze row, regardless of this run's volume.
    if stats.latest_ingested_at is None:
        results.append(CheckResult("freshness", "warn", "Bronze table has no rows yet"))
    else:
        latest = stats.latest_ingested_at
        if latest.tzinfo is None:
            latest = latest.replace(tzinfo=timezone.utc)
        age_hours = (now - latest).total_seconds() / 3600
        if age_hours > q.freshness_fail_hours:
            results.append(CheckResult("freshness", "fail", f"newest data is {age_hours:.1f}h old (fail > {q.freshness_fail_hours}h)"))
        elif age_hours > q.freshness_warn_hours:
            results.append(CheckResult("freshness", "warn", f"newest data is {age_hours:.1f}h old (warn > {q.freshness_warn_hours}h)"))
        else:
            results.append(CheckResult("freshness", "ok", f"newest data is {age_hours:.1f}h old"))

    # Minimum volume for this run.
    if stats.rows_loaded < q.min_rows:
        results.append(CheckResult("min_rows", "fail", f"loaded {stats.rows_loaded} rows, expected at least {q.min_rows}"))
    else:
        results.append(CheckResult("min_rows", "ok", f"loaded {stats.rows_loaded} rows"))

    # Sudden drop versus the previous successful run.
    prev = stats.previous_rows_loaded
    if prev and prev > 0:
        drop_pct = (prev - stats.rows_loaded) / prev * 100
        if drop_pct > q.max_row_drop_pct:
            results.append(CheckResult("row_drop", "warn", f"rows fell {drop_pct:.0f}% vs previous run ({prev} -> {stats.rows_loaded})"))
        else:
            results.append(CheckResult("row_drop", "ok", "volume within expected range"))

    # Rows that did not fit the schema.
    if stats.rows_loaded > 0:
        rescued_pct = stats.rescued_rows / stats.rows_loaded * 100
        if rescued_pct > q.max_rescued_pct:
            results.append(CheckResult("rescued_data", "fail", f"{rescued_pct:.1f}% of rows have rescued data (fail > {q.max_rescued_pct}%)"))
        else:
            results.append(CheckResult("rescued_data", "ok", f"{rescued_pct:.1f}% rescued"))

    return results


def worst(results: list[CheckResult]) -> Severity:
    if any(r.severity == "fail" for r in results):
        return "fail"
    if any(r.severity == "warn" for r in results):
        return "warn"
    return "ok"
