from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from typing import Any

from .base import Adapter, ExtractResult

_RETRYABLE_STATUS = {429, 500, 502, 503, 504}
_MAX_ATTEMPTS = 5


def dig(obj: Any, path: str | None) -> Any:
    """Follow a dotted path through nested dicts. Returns None if any step is missing."""
    if not path:
        return obj
    for key in path.split("."):
        if not isinstance(obj, dict):
            return None
        obj = obj.get(key)
    return obj


class RestApiAdapter(Adapter):
    """Paginated REST extractor that lands records as JSON lines.

    Secrets under the connection name: base_url, and optionally token (sent as a Bearer token).
    Pagination styles: none, page (page number), cursor (opaque next-cursor field).
    Pagination, retry/backoff and Retry-After handling are shared here so each vendor needs
    only a feed YAML, unless its API is genuinely unusual.
    """

    def _session(self) -> Any:
        import requests  # optional dependency: pip install lacoe-ingest[api]

        session = requests.Session()
        token = self.secrets.get(self.cfg.extract.connection or "", "token", "")
        if token:
            session.headers["Authorization"] = f"Bearer {token}"
        return session

    def _get(self, session: Any, url: str, params: dict[str, Any]) -> Any:
        last_error: Exception | None = None
        for attempt in range(_MAX_ATTEMPTS):
            try:
                response = session.get(url, params=params, timeout=60)
            except Exception as exc:  # network error: retry with backoff
                last_error = exc
                time.sleep(min(2**attempt, 30))
                continue
            if response.status_code in _RETRYABLE_STATUS:
                retry_after = response.headers.get("Retry-After", "")
                delay = float(retry_after) if retry_after.isdigit() else min(2**attempt, 30)
                last_error = RuntimeError(f"HTTP {response.status_code} from {url}")
                time.sleep(delay)
                continue
            response.raise_for_status()
            return response.json()
        raise RuntimeError(f"giving up after {_MAX_ATTEMPTS} attempts: {url}") from last_error

    def extract(self, since: str | None, batch_id: str) -> ExtractResult:
        ext = self.cfg.extract
        assert ext.connection and ext.endpoint
        page_cfg = ext.pagination
        base_url = self.secrets.get(ext.connection, "base_url").rstrip("/")
        url = f"{base_url}/{ext.endpoint.lstrip('/')}"
        out = self.batch_dir(batch_id)
        os.makedirs(out, exist_ok=True)

        # Watermark = when this run STARTED, so updates made while paging are re-read next time.
        started = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        base_params: dict[str, Any] = {}
        if since and ext.since_param:
            base_params[ext.since_param] = since

        session = self._session()
        total_rows = 0
        files = 0
        page_no = 1
        cursor: str | None = None
        while True:
            params = dict(base_params)
            if page_cfg.type == "page":
                params[page_cfg.page_param] = page_no
                if page_cfg.size_param:
                    params[page_cfg.size_param] = page_cfg.page_size
            elif page_cfg.type == "cursor" and cursor:
                params[page_cfg.cursor_param] = cursor

            body = self._get(session, url, params)
            records = dig(body, page_cfg.data_path)
            if records is None:
                records = []
            elif not isinstance(records, list):
                records = [records]

            if records:
                files += 1
                with open(os.path.join(out, f"page-{files:05d}.json"), "w", encoding="utf-8") as handle:
                    for record in records:
                        handle.write(json.dumps(record, separators=(",", ":")) + "\n")
                total_rows += len(records)

            if page_cfg.type == "none" or not records:
                break
            if page_cfg.type == "page":
                if len(records) < page_cfg.page_size:
                    break
                page_no += 1
            else:
                cursor = dig(body, page_cfg.cursor_field)
                if not cursor:
                    break

        return ExtractResult(batch_id=batch_id, files_written=files, rows=total_rows, new_watermark=started)
