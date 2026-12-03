"""Control tables: watermarks and the run log. DDL is in ddl/ops.sql.

Feed names are validated against ^[a-z][a-z0-9_]*$ at config load, so they are safe to
inline into SQL here. Watermark values are escaped.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

RUN_FIELDS = [
    "run_id", "feed", "batch_id", "started_at", "finished_at", "status",
    "rows_extracted", "rows_loaded", "files_written", "rescued_rows", "message",
]
_RUN_SCHEMA = (
    "run_id string, feed string, batch_id string, started_at timestamp, finished_at timestamp, "
    "status string, rows_extracted long, rows_loaded long, files_written long, rescued_rows long, message string"
)


def _quote(value: str) -> str:
    return value.replace("'", "''")


def get_watermark(spark: Any, env: str, feed: str) -> str | None:
    rows = spark.sql(f"select watermark from {env}.ops.ingest_watermarks where feed = '{_quote(feed)}'").collect()
    return rows[0]["watermark"] if rows else None


def set_watermark(spark: Any, env: str, feed: str, watermark: str, batch_id: str) -> None:
    spark.sql(
        f"""
        merge into {env}.ops.ingest_watermarks t
        using (select '{_quote(feed)}' as feed, '{_quote(watermark)}' as watermark,
                      '{_quote(batch_id)}' as batch_id, current_timestamp() as updated_at) s
        on t.feed = s.feed
        when matched then update set *
        when not matched then insert *
        """
    )


def log_run(spark: Any, env: str, record: dict[str, Any]) -> None:
    row = tuple(record.get(field) for field in RUN_FIELDS)
    spark.createDataFrame([row], schema=_RUN_SCHEMA).write.mode("append").saveAsTable(f"{env}.ops.ingest_runs")


def previous_rows_loaded(spark: Any, env: str, feed: str) -> int | None:
    rows = spark.sql(
        f"""
        select rows_loaded from {env}.ops.ingest_runs
        where feed = '{_quote(feed)}' and status in ('success', 'warn')
        order by finished_at desc limit 1
        """
    ).collect()
    return int(rows[0]["rows_loaded"]) if rows and rows[0]["rows_loaded"] is not None else None


def utcnow() -> datetime:
    from datetime import timezone

    return datetime.now(timezone.utc)
