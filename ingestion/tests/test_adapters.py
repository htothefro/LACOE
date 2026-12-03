import json
from pathlib import Path

import pytest

from lacoe_ingest.adapters import get_adapter
from lacoe_ingest.adapters.external_drop import ExternalDropAdapter
from lacoe_ingest.adapters.jdbc import JdbcAdapter
from lacoe_ingest.adapters.rest_api import RestApiAdapter, dig
from lacoe_ingest.config import parse_feed


class FakeSecrets:
    def __init__(self, values):
        self.values = values

    def get(self, connection, key, default=None):
        if key in self.values:
            return self.values[key]
        if default is not None:
            return default
        raise KeyError(key)


def _rest_feed(tmp_path: Path, pagination: dict):
    return parse_feed(
        {
            "feed": "pd_sessions",
            "source_system": "pd",
            "owner": "team",
            "domain": "workforce",
            "extract": {
                "type": "rest_api",
                "connection": "pd_api",
                "endpoint": "/v1/sessions",
                "since_param": "updated_since",
                "pagination": pagination,
            },
            "landing": {"format": "json", "path": str(tmp_path / "landing")},
            "bronze": {"table": "${env}.bronze_pd.sessions"},
        },
        "dev",
    )


class FakeRest(RestApiAdapter):
    def __init__(self, cfg, pages):
        super().__init__(cfg, FakeSecrets({"base_url": "https://api.example.test"}))
        self.pages = pages
        self.calls = []

    def _session(self):
        return None

    def _get(self, session, url, params):
        self.calls.append(dict(params))
        return self.pages[len(self.calls) - 1]


def test_jdbc_renders_validated_watermark():
    sql = JdbcAdapter.render_query("SELECT * FROM t WHERE m > :watermark", "2026-01-02 03:04:05")
    assert sql.endswith("m > '2026-01-02 03:04:05'")


def test_jdbc_rejects_injection_in_watermark():
    with pytest.raises(ValueError):
        JdbcAdapter.render_query("SELECT * FROM t WHERE m > :watermark", "x' OR '1'='1")


def test_dig_follows_dotted_paths():
    assert dig({"data": {"items": [1, 2]}}, "data.items") == [1, 2]
    assert dig({"data": 1}, "data.items") is None
    assert dig([1], None) == [1]


def test_rest_page_pagination_lands_jsonl_and_stops_on_short_page(tmp_path):
    cfg = _rest_feed(tmp_path, {"type": "page", "size_param": "per_page", "page_size": 2, "data_path": "items"})
    pages = [{"items": [{"id": 1}, {"id": 2}]}, {"items": [{"id": 3}]}]
    adapter = FakeRest(cfg, pages)
    result = adapter.extract("2026-01-01 00:00:00", "b1")

    assert result.rows == 3 and result.files_written == 2
    assert adapter.calls[0] == {"updated_since": "2026-01-01 00:00:00", "page": 1, "per_page": 2}
    assert adapter.calls[1]["page"] == 2
    landed = sorted(Path(adapter.batch_dir("b1")).glob("page-*.json"))
    assert [json.loads(line)["id"] for p in landed for line in p.read_text().splitlines()] == [1, 2, 3]
    assert result.new_watermark is not None


def test_rest_cursor_pagination_follows_cursor(tmp_path):
    cfg = _rest_feed(tmp_path, {"type": "cursor", "data_path": "data", "cursor_field": "meta.next"})
    pages = [{"data": [{"id": 1}], "meta": {"next": "abc"}}, {"data": [{"id": 2}], "meta": {"next": None}}]
    adapter = FakeRest(cfg, pages)
    result = adapter.extract(None, "b2")
    assert result.rows == 2
    assert "cursor" not in adapter.calls[0] and adapter.calls[1]["cursor"] == "abc"


def test_registry_returns_expected_adapter(tmp_path):
    cfg = parse_feed(
        {
            "feed": "drop_feed",
            "source_system": "vendor",
            "owner": "team",
            "domain": "student",
            "extract": {"type": "external_drop"},
            "landing": {"format": "csv", "path": str(tmp_path)},
            "bronze": {"table": "${env}.bronze_vendor.drop_feed"},
        },
        "dev",
    )
    assert isinstance(get_adapter(cfg, FakeSecrets({})), ExternalDropAdapter)
