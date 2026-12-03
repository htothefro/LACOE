from __future__ import annotations

import re

from .base import Adapter, ExtractResult

DEFAULT_WATERMARK = "1900-01-01 00:00:00"
_WATERMARK_FORMAT = re.compile(r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}:\d{2}(\.\d+)?)?$")


class JdbcAdapter(Adapter):
    """Incremental (or full-snapshot) pull from a relational source via Spark JDBC.

    Secrets under the connection name: jdbc_url, user, password.
    The feed query may use :watermark; it is replaced by a validated literal. A query without
    :watermark is a full snapshot on every run (fine for small reference tables; Bronze just
    appends and dbt keeps the latest row per key).

    The source JDBC driver must be available on the cluster. Prefer Lakeflow Connect/CDC where
    the source supports it; this adapter is the fallback.
    """

    @staticmethod
    def render_query(query: str, watermark: str) -> str:
        if not _WATERMARK_FORMAT.match(watermark):
            raise ValueError(f"refusing to inline watermark with unexpected format: {watermark!r}")
        return query.replace(":watermark", f"'{watermark}'")

    def extract(self, since: str | None, batch_id: str) -> ExtractResult:
        from pyspark.sql import functions as F

        ext = self.cfg.extract
        assert ext.connection and ext.query
        query = self.render_query(ext.query, since or DEFAULT_WATERMARK)

        df = (
            self.spark.read.format("jdbc")
            .option("url", self.secrets.get(ext.connection, "jdbc_url"))
            .option("query", query)
            .option("user", self.secrets.get(ext.connection, "user"))
            .option("password", self.secrets.get(ext.connection, "password"))
            .load()
        )
        # Bronze stays loosely typed: land every column as a string. Typing happens in dbt staging.
        df = df.select([F.col(c).cast("string").alias(c) for c in df.columns])

        out = self.batch_dir(batch_id)
        df.write.mode("overwrite").parquet(out)  # per-batch path, so a retry replaces its own files

        # Read back from the landed files instead of re-querying the source.
        landed = self.spark.read.parquet(out)
        stats = landed.agg(F.count(F.lit(1)).alias("n")).collect()[0]
        rows = int(stats["n"])

        new_watermark = None
        if ext.watermark_column and rows > 0:
            top = landed.agg(F.max(F.col(ext.watermark_column)).alias("m")).collect()[0]["m"]
            new_watermark = top if top else None
        return ExtractResult(batch_id=batch_id, files_written=1 if rows else 0, rows=rows, new_watermark=new_watermark)
