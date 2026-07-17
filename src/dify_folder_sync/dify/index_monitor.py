from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import replace
from typing import Protocol

from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import IndexResult


class IndexStatusClient(Protocol):
    def get_indexing_status(self, batch_id: str) -> IndexResult: ...


class IndexMonitor:
    def __init__(
        self,
        client: IndexStatusClient,
        *,
        poll_seconds: float,
        timeout_seconds: float,
        stop_event: threading.Event | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if poll_seconds < 0 or timeout_seconds < 0:
            raise ValueError("poll and timeout values must not be negative")
        self._client = client
        self._poll_seconds = poll_seconds
        self._timeout_seconds = timeout_seconds
        self._stop_event = stop_event or threading.Event()
        self._monotonic = monotonic
        self._sleep = sleep

    def wait_until_finished(self, document_id: str, batch_id: str) -> IndexResult:
        started_at = self._monotonic()
        while True:
            if self._stop_event.is_set():
                raise SyncError("service_stopping", "service is stopping", "index", False)
            result = self._client.get_indexing_status(batch_id)
            if result.document_id != document_id:
                raise SyncError("invalid_response", "indexing status belongs to another document", "index", True)
            if result.status == "completed":
                return result
            if result.error is not None or result.status in {"error", "stopped", "paused"}:
                error = result.error or SyncError("index_failed", "document indexing failed", "index", True)
                return replace(result, error=error)
            if self._monotonic() - started_at >= self._timeout_seconds:
                raise SyncError("index_timeout", "document indexing timed out", "index", True)
            self._sleep(self._poll_seconds)


__all__ = ["IndexMonitor", "IndexStatusClient"]
