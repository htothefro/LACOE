from __future__ import annotations

from typing import Any

from ..config import Feed
from ..secrets import Secrets
from .base import Adapter, ExtractResult

__all__ = ["Adapter", "ExtractResult", "get_adapter"]


def get_adapter(cfg: Feed, secrets: Secrets, spark: Any = None) -> Adapter:
    """Adapters are imported lazily so optional dependencies (paramiko, requests) stay optional."""
    kind = cfg.extract.type
    if kind == "jdbc":
        from .jdbc import JdbcAdapter

        return JdbcAdapter(cfg, secrets, spark)
    if kind == "sftp":
        from .sftp import SftpAdapter

        return SftpAdapter(cfg, secrets, spark)
    if kind == "rest_api":
        from .rest_api import RestApiAdapter

        return RestApiAdapter(cfg, secrets, spark)
    if kind == "external_drop":
        from .external_drop import ExternalDropAdapter

        return ExternalDropAdapter(cfg, secrets, spark)
    raise ValueError(f"unsupported extract type: {kind}")
