from pathlib import Path

import pytest

from lacoe_ingest.config import parse_feed, validate_feeds

FEEDS_DIR = Path(__file__).resolve().parents[1] / "feeds"


def _jdbc_feed(**overrides):
    data = {
        "feed": "demo_feed",
        "source_system": "demo",
        "owner": "team",
        "domain": "student",
        "extract": {"type": "jdbc", "connection": "demo_conn", "query": "SELECT 1"},
        "landing": {"format": "parquet", "path": "/Volumes/${env}/landing/demo/feed"},
        "bronze": {"table": "${env}.bronze_demo.feed"},
    }
    data.update(overrides)
    return data


def test_all_shipped_feeds_are_valid():
    feeds = validate_feeds(FEEDS_DIR, "dev")
    assert {f.feed for f in feeds} >= {"sis_school", "sis_student", "sis_enrollment", "sis_attendance"}


def test_env_substitution():
    feed = parse_feed(_jdbc_feed(), "prod")
    assert feed.bronze.table == "prod.bronze_demo.feed"
    assert feed.landing.path == "/Volumes/prod/landing/demo/feed"
    assert feed.checkpoint == "/Volumes/prod/landing/_checkpoints/demo_feed"


def test_unknown_variable_rejected():
    with pytest.raises(ValueError, match="unknown variable"):
        parse_feed(_jdbc_feed(bronze={"table": "${catalog}.bronze_demo.feed"}), "dev")


def test_unknown_key_rejected():
    with pytest.raises(ValueError):
        parse_feed(_jdbc_feed(surprise=True), "dev")


def test_jdbc_requires_connection_and_query():
    bad = _jdbc_feed(extract={"type": "jdbc"})
    with pytest.raises(ValueError, match="requires"):
        parse_feed(bad, "dev")


def test_watermark_placeholder_requires_watermark_column():
    bad = _jdbc_feed(extract={"type": "jdbc", "connection": "c", "query": "SELECT * FROM t WHERE m > :watermark"})
    with pytest.raises(ValueError, match="watermark_column"):
        parse_feed(bad, "dev")


def test_pii_requires_restricted_classification():
    with pytest.raises(ValueError, match="pii"):
        parse_feed(_jdbc_feed(pii=True, classification="internal"), "dev")


def test_jdbc_must_land_parquet():
    bad = _jdbc_feed(landing={"format": "csv", "path": "/Volumes/${env}/landing/demo/feed"})
    with pytest.raises(ValueError, match="parquet"):
        parse_feed(bad, "dev")


def test_bronze_table_must_be_three_part():
    with pytest.raises(ValueError, match="catalog.schema.table"):
        parse_feed(_jdbc_feed(bronze={"table": "bronze_demo.feed"}), "dev")


def test_feed_name_pattern():
    with pytest.raises(ValueError, match="feed name"):
        parse_feed(_jdbc_feed(feed="Bad-Name"), "dev")
