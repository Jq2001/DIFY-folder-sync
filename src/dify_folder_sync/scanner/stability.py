from __future__ import annotations

import time
from collections.abc import Callable
from pathlib import Path


def is_file_stable(
    path: Path,
    wait_seconds: float,
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    try:
        before = path.stat()
        sleep(wait_seconds)
        after = path.stat()
    except OSError:
        return False
    return before.st_size == after.st_size and before.st_mtime_ns == after.st_mtime_ns


__all__ = ["is_file_stable"]
