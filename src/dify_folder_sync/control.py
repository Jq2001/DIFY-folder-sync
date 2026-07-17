from __future__ import annotations

import time
from pathlib import Path
from threading import Event
from typing import Literal, Protocol

from dify_folder_sync.domain.errors import SyncError

type TriggerReason = Literal["manual", "interval", "stopped"]


def scan_trigger_path(sqlite_path: Path) -> Path:
    return sqlite_path.parent / "scan-now.trigger"


class ScanTrigger(Protocol):
    def consume(self) -> bool: ...

    def wait(self, stop_event: Event, timeout_seconds: float) -> TriggerReason: ...


class FileScanTrigger:
    def __init__(self, path: Path, *, poll_interval_seconds: float = 0.25) -> None:
        if poll_interval_seconds <= 0:
            raise ValueError("poll interval must be positive")
        self._path = path
        self._poll_interval_seconds = poll_interval_seconds

    def request(self) -> None:
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._path.touch(exist_ok=True)
        except OSError as error:
            raise SyncError(
                "manual_scan_request_failed",
                "manual scan request could not be written",
                "control",
                False,
            ) from error

    def consume(self) -> bool:
        try:
            self._path.unlink()
        except FileNotFoundError:
            return False
        except OSError:
            return False
        return True

    def wait(self, stop_event: Event, timeout_seconds: float) -> TriggerReason:
        deadline = time.monotonic() + max(0, timeout_seconds)
        while True:
            if stop_event.is_set():
                return "stopped"
            if self.consume():
                return "manual"
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return "interval"
            stop_event.wait(min(self._poll_interval_seconds, remaining))


__all__ = ["FileScanTrigger", "ScanTrigger", "TriggerReason", "scan_trigger_path"]
