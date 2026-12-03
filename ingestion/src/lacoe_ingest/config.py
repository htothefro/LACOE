"""Feed configuration: YAML -> validated pydantic models.

Feed YAML is the single source of truth for a feed. It is validated in CI
(`run-feed --validate`) and again at run time, so a malformed feed fails fast
and never reaches production.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

__all__ = ["Feed", "load_feed", "parse_feed", "validate_feeds", "find_feed", "ValidationError"]

_FEED_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_VARIABLE = re.compile(r"\$\{([^}]+)\}")


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Pagination(_Strict):
    type: Literal["none", "page", "cursor"] = "none"
    page_param: str = "page"
    size_param: str | None = None
    page_size: int = 100
    cursor_param: str = "cursor"
    cursor_field: str = "next_cursor"
    # Dotted path to the records list in the response body (e.g. "data.items").
    data_path: str | None = None


class Extract(_Strict):
    type: Literal["jdbc", "sftp", "rest_api", "external_drop"]
    connection: str | None = None  # name of a secret scope; credentials are never inline
    schedule: str | None = None  # cron, America/Los_Angeles

    # jdbc
    query: str | None = None
    watermark_column: str | None = None

    # sftp
    remote_path: str | None = None
    file_glob: str = "*"

    # rest_api
    endpoint: str | None = None
    since_param: str | None = None
    pagination: Pagination = Field(default_factory=Pagination)

    @model_validator(mode="after")
    def _required_fields_per_type(self) -> Extract:
        def need(*names: str) -> None:
            missing = [n for n in names if not getattr(self, n)]
            if missing:
                raise ValueError(f"extract.type={self.type} requires: {', '.join(missing)}")

        if self.type == "jdbc":
            need("connection", "query")
            if ":watermark" in (self.query or "") and not self.watermark_column:
                raise ValueError("query uses :watermark, so watermark_column is required")
        elif self.type == "sftp":
            need("connection", "remote_path")
        elif self.type == "rest_api":
            need("connection", "endpoint")
        return self


class Landing(_Strict):
    format: Literal["csv", "json", "parquet", "xml"]
    path: str


class Bronze(_Strict):
    table: str  # catalog.schema.table
    natural_key: list[str] = Field(default_factory=list)  # recorded for dbt; not enforced in Bronze
    schema_evolution: Literal["add_new_columns", "fail", "rescue"] = "add_new_columns"
    options: dict[str, Any] = Field(default_factory=dict)  # passed to the Auto Loader reader

    @model_validator(mode="after")
    def _three_part_name(self) -> Bronze:
        if len(self.table.split(".")) != 3:
            raise ValueError(f"bronze.table must be catalog.schema.table, got {self.table!r}")
        return self


class Quality(_Strict):
    freshness_warn_hours: float = 26
    freshness_fail_hours: float = 50
    # Minimum rows per run. Keep 0 for incremental feeds, where "no new rows" is normal;
    # freshness covers staleness.
    min_rows: int = 0
    max_row_drop_pct: float = 40  # warn if rows loaded drop this much vs. the previous run
    max_rescued_pct: float = 1  # fail if more than this % of rows land in _rescued_data

    @model_validator(mode="after")
    def _ordered(self) -> Quality:
        if self.freshness_warn_hours > self.freshness_fail_hours:
            raise ValueError("freshness_warn_hours must be <= freshness_fail_hours")
        return self


class Feed(_Strict):
    feed: str
    env: str  # injected by the loader, not set in YAML
    source_system: str
    owner: str
    domain: str
    pii: bool = False
    classification: Literal["public", "internal", "ferpa", "restricted"] = "internal"
    extract: Extract
    landing: Landing
    bronze: Bronze
    quality: Quality = Field(default_factory=Quality)

    @model_validator(mode="after")
    def _cross_checks(self) -> Feed:
        if not _FEED_NAME.match(self.feed):
            raise ValueError(f"feed name must match {_FEED_NAME.pattern}, got {self.feed!r}")
        if self.pii and self.classification in ("public", "internal"):
            raise ValueError("pii: true requires classification 'ferpa' or 'restricted'")
        if self.extract.type == "jdbc" and self.landing.format != "parquet":
            raise ValueError("jdbc feeds land as parquet; set landing.format: parquet")
        if self.extract.type == "rest_api" and self.landing.format != "json":
            raise ValueError("rest_api feeds land as JSON lines; set landing.format: json")
        return self

    @property
    def checkpoint(self) -> str:
        return f"/Volumes/{self.env}/landing/_checkpoints/{self.feed}"


def _substitute(obj: Any, env: str) -> Any:
    if isinstance(obj, str):

        def replace(match: re.Match[str]) -> str:
            if match.group(1) != "env":
                raise ValueError(f"unknown variable ${{{match.group(1)}}} (only ${{env}} is supported)")
            return env

        return _VARIABLE.sub(replace, obj)
    if isinstance(obj, dict):
        return {k: _substitute(v, env) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_substitute(v, env) for v in obj]
    return obj


def parse_feed(data: dict[str, Any], env: str) -> Feed:
    resolved = _substitute(data, env)
    resolved["env"] = env
    return Feed.model_validate(resolved)


def load_feed(path: Path, env: str) -> Feed:
    with open(path, encoding="utf-8") as handle:
        data = yaml.safe_load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected a YAML mapping at the top level")
    return parse_feed(data, env)


def validate_feeds(feeds_dir: Path, env: str) -> list[Feed]:
    """Load every feed under feeds_dir; raise on any invalid file or duplicate feed name."""
    feeds: list[Feed] = []
    seen: dict[str, Path] = {}
    for path in sorted(feeds_dir.rglob("*.yml")):
        try:
            feed = load_feed(path, env)
        except (ValidationError, ValueError) as exc:
            raise ValueError(f"{path}: {exc}") from exc
        if feed.feed in seen:
            raise ValueError(f"duplicate feed name {feed.feed!r}: {seen[feed.feed]} and {path}")
        seen[feed.feed] = path
        feeds.append(feed)
    return feeds


def find_feed(feeds_dir: Path, name: str, env: str) -> Feed:
    for feed in validate_feeds(feeds_dir, env):
        if feed.feed == name:
            return feed
    raise KeyError(f"no feed named {name!r} under {feeds_dir}")
