from datetime import datetime, timedelta, timezone

from lacoe_ingest.config import parse_feed
from lacoe_ingest.quality.checks import QualityStats, evaluate, worst

NOW = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)


def _cfg(**quality):
    return parse_feed(
        {
            "feed": "demo_feed",
            "source_system": "demo",
            "owner": "team",
            "domain": "student",
            "extract": {"type": "external_drop"},
            "landing": {"format": "csv", "path": "/Volumes/${env}/landing/demo/feed"},
            "bronze": {"table": "${env}.bronze_demo.feed"},
            "quality": quality,
        },
        "dev",
    )


def _stats(**kw):
    base = dict(rows_loaded=100, rescued_rows=0, latest_ingested_at=NOW - timedelta(hours=1), previous_rows_loaded=100)
    base.update(kw)
    return QualityStats(**base)


def test_healthy_run_is_ok():
    assert worst(evaluate(_cfg(), _stats(), NOW)) == "ok"


def test_stale_data_warns_then_fails():
    cfg = _cfg(freshness_warn_hours=26, freshness_fail_hours=50)
    assert worst(evaluate(cfg, _stats(latest_ingested_at=NOW - timedelta(hours=30)), NOW)) == "warn"
    assert worst(evaluate(cfg, _stats(latest_ingested_at=NOW - timedelta(hours=60)), NOW)) == "fail"


def test_naive_timestamp_is_treated_as_utc():
    naive = (NOW - timedelta(hours=1)).replace(tzinfo=None)
    assert worst(evaluate(_cfg(), _stats(latest_ingested_at=naive), NOW)) == "ok"


def test_min_rows_enforced_when_configured():
    assert worst(evaluate(_cfg(min_rows=10), _stats(rows_loaded=3, previous_rows_loaded=None), NOW)) == "fail"
    # Default min_rows=0: an empty incremental run is fine.
    assert worst(evaluate(_cfg(), _stats(rows_loaded=0, previous_rows_loaded=None), NOW)) == "ok"


def test_row_drop_warns():
    results = evaluate(_cfg(max_row_drop_pct=40), _stats(rows_loaded=30, previous_rows_loaded=100), NOW)
    assert any(r.name == "row_drop" and r.severity == "warn" for r in results)


def test_rescued_data_fails_above_threshold():
    results = evaluate(_cfg(max_rescued_pct=1), _stats(rows_loaded=100, rescued_rows=5), NOW)
    assert any(r.name == "rescued_data" and r.severity == "fail" for r in results)


def test_empty_bronze_table_warns():
    assert worst(evaluate(_cfg(), _stats(latest_ingested_at=None, rows_loaded=0, previous_rows_loaded=None), NOW)) == "warn"
