"""Secret lookup. Feed configs hold only a connection name; values live in a secret store."""

from __future__ import annotations

import os
from typing import Any, Protocol


class Secrets(Protocol):
    def get(self, connection: str, key: str, default: str | None = None) -> str: ...


class EnvSecrets:
    """Local development: reads LACOE_<CONNECTION>_<KEY> environment variables."""

    def get(self, connection: str, key: str, default: str | None = None) -> str:
        name = f"LACOE_{connection}_{key}".upper().replace("-", "_")
        value = os.environ.get(name, default)
        if value is None:
            raise KeyError(f"secret not found: set environment variable {name}")
        return value


class DatabricksSecrets:
    """Databricks secret scopes (back them with Azure Key Vault). Scope name = connection name."""

    def __init__(self, spark: Any) -> None:
        from pyspark.dbutils import DBUtils  # type: ignore[import-not-found]

        self._dbutils = DBUtils(spark)

    def get(self, connection: str, key: str, default: str | None = None) -> str:
        try:
            return self._dbutils.secrets.get(scope=connection, key=key)
        except Exception:
            if default is not None:
                return default
            raise


def default_secrets(spark: Any) -> Secrets:
    try:
        return DatabricksSecrets(spark)
    except Exception:
        return EnvSecrets()
