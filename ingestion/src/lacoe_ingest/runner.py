"""Entry point: run one feed end to end, or validate all feed configs.

  run-feed --feed sis_enrollment --env dev --feeds-dir feeds
  run-feed --validate --env dev --feeds-dir feeds        # CI: no Spark needed

Flow per run:  extract (adapter) -> advance watermark -> Bronze load -> quality gates -> run log.
The watermark advances right after files are durably landed: if the Bronze load then fails,
Auto Loader picks the landed files up on the next run, so nothing is re-pulled or lost.
"""

from __future__ import annotations

import argparse
import os
import sys
import uuid
from pathlib import Path
from typing import Any

from .config import Feed, find_feed, validate_feeds
from .quality.checks import CheckResult, QualityStats, evaluate, worst


def _collect_stats(spark: Any, cfg: Feed, batch_id: str, previous: int | None) -> QualityStats:
    from pyspark.sql import functions as F

    table = spark.table(cfg.bronze.table)
    this_run = table.where(F.col("_batch_id") == batch_id)
    agg = this_run.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)).alias("rescued"),
    ).collect()[0]
    latest = table.agg(F.max("_ingested_at").alias("latest")).collect()[0]["latest"]
    return QualityStats(
        rows_loaded=int(agg["rows"] or 0),
        rescued_rows=int(agg["rescued"] or 0),
        latest_ingested_at=latest,
        previous_rows_loaded=previous,
    )


def run_feed(spark: Any, cfg: Feed, secrets: Any = None) -> list[CheckResult]:
    from .adapters import get_adapter
    from .bronze.autoloader import load_bronze
    from .obs import state
    from .secrets import default_secrets

    secrets = secrets or default_secrets(spark)
    batch_id = uuid.uuid4().hex[:12]
    started = state.utcnow()
    record: dict[str, Any] = {
        "run_id": uuid.uuid4().hex, "feed": cfg.feed, "batch_id": batch_id, "started_at": started,
    }
    checks: list[CheckResult] = []
    try:
        since = state.get_watermark(spark, cfg.env, cfg.feed)
        result = get_adapter(cfg, secrets, spark).extract(since, batch_id)
        record.update(rows_extracted=result.rows, files_written=result.files_written)
        if result.new_watermark:
            state.set_watermark(spark, cfg.env, cfg.feed, result.new_watermark, batch_id)

        previous = state.previous_rows_loaded(spark, cfg.env, cfg.feed)
        load_bronze(spark, cfg, batch_id)

        stats = _collect_stats(spark, cfg, batch_id, previous)
        checks = evaluate(cfg, stats)
        record.update(rows_loaded=stats.rows_loaded, rescued_rows=stats.rescued_rows)
        status = {"ok": "success", "warn": "warn", "fail": "failed"}[worst(checks)]
        record["status"] = status
        record["message"] = "; ".join(f"{c.name}={c.severity}: {c.message}" for c in checks if c.severity != "ok")[:2000]
    except Exception as exc:
        record.update(status="failed", message=f"{type(exc).__name__}: {exc}"[:2000])
        raise
    finally:
        record["finished_at"] = state.utcnow()
        state.log_run(spark, cfg.env, record)

    if record["status"] == "failed":
        # Surface a quality failure to the orchestrator so it alerts and blocks dependents.
        raise RuntimeError(f"feed {cfg.feed} failed quality gates: {record['message']}")
    return checks


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="run-feed")
    parser.add_argument("--env", required=True, choices=["dev", "test", "prod"])
    parser.add_argument("--feeds-dir", default=os.environ.get("LACOE_FEEDS_DIR", "feeds"))
    parser.add_argument("--feed", help="feed name to run")
    parser.add_argument("--validate", action="store_true", help="validate all feed configs and exit")
    args = parser.parse_args(argv)
    feeds_dir = Path(args.feeds_dir)

    if args.validate:
        feeds = validate_feeds(feeds_dir, args.env)
        print(f"OK: {len(feeds)} feed(s) valid: {', '.join(f.feed for f in feeds)}")
        return 0

    if not args.feed:
        parser.error("--feed is required unless --validate is given")

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    cfg = find_feed(feeds_dir, args.feed, args.env)
    run_feed(spark, cfg)
    return 0


if __name__ == "__main__":
    sys.exit(main())
