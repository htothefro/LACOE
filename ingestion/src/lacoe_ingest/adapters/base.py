from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from ..config import Feed
from ..secrets import Secrets


@dataclass
class ExtractResult:
    batch_id: str
    files_written: int = 0
    rows: int | None = None
    # Value to store as the new watermark, or None to leave the stored watermark unchanged.
    new_watermark: str | None = None


class Adapter(ABC):
    """An adapter only extracts: it gets bytes out of a source into the landing path.

    It knows nothing about what the data means. Cleaning, typing and dedup belong in dbt.
    extract() must be safe to retry for the same batch_id.
    """

    def __init__(self, cfg: Feed, secrets: Secrets, spark: Any = None) -> None:
        self.cfg = cfg
        self.secrets = secrets
        self.spark = spark

    def batch_dir(self, batch_id: str) -> str:
        day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        return f"{self.cfg.landing.path}/ingest_date={day}/batch_id={batch_id}"

    @abstractmethod
    def extract(self, since: str | None, batch_id: str) -> ExtractResult:
        """Write raw files to the landing path and report what was written."""
