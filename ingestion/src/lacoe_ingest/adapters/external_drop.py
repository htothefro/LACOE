from __future__ import annotations

from .base import Adapter, ExtractResult


class ExternalDropAdapter(Adapter):
    """A vendor or upstream process delivers files straight into the landing path.

    Nothing to extract: Auto Loader discovers the files. The watermark is not used.
    """

    def extract(self, since: str | None, batch_id: str) -> ExtractResult:
        return ExtractResult(batch_id=batch_id)
