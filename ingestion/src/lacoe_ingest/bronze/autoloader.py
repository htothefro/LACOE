"""Landing Volume -> Bronze Delta table, using Auto Loader.

Bronze is append-only and loosely typed: no cleaning, no dedup, no business logic.
Re-running is safe: Auto Loader's checkpoint guarantees each landed file is processed once.
To replay, use the documented replay job; never hand-edit Bronze.
"""

from __future__ import annotations

from typing import Any

from ..config import Feed
from .metadata import add_metadata

_EVOLUTION_MODE = {
    "add_new_columns": "addNewColumns",
    "fail": "failOnNewColumns",
    "rescue": "rescue",
}


def load_bronze(spark: Any, cfg: Feed, batch_id: str) -> None:
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", cfg.landing.format)
        .option("cloudFiles.schemaLocation", f"{cfg.checkpoint}/schema")
        .option("cloudFiles.schemaEvolutionMode", _EVOLUTION_MODE[cfg.bronze.schema_evolution])
        # Keep text formats as strings so a vendor changing a type can never break ingestion.
        .option("cloudFiles.inferColumnTypes", "false")
    )
    for key, value in cfg.bronze.options.items():
        reader = reader.option(key, str(value))

    df = add_metadata(reader.load(cfg.landing.path), cfg, batch_id)

    query = (
        df.writeStream.option("checkpointLocation", f"{cfg.checkpoint}/stream")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)  # batch semantics with incremental state
        .toTable(cfg.bronze.table)
    )
    query.awaitTermination()
