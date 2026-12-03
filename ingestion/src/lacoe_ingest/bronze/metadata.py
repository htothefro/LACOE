"""Standard Bronze metadata columns. Every Bronze table carries these."""

from __future__ import annotations

from typing import Any

from ..config import Feed

# _rescued_data is added by Auto Loader itself.
STANDARD_COLUMNS = [
    "_source_system",
    "_feed",
    "_file_path",
    "_file_modified_at",
    "_ingested_at",
    "_batch_id",
    "_rescued_data",
]


def add_metadata(df: Any, cfg: Feed, batch_id: str) -> Any:
    from pyspark.sql import functions as F

    return (
        df.withColumn("_source_system", F.lit(cfg.source_system))
        .withColumn("_feed", F.lit(cfg.feed))
        .withColumn("_file_path", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_batch_id", F.lit(batch_id))
    )
