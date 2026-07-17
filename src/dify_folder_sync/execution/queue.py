from __future__ import annotations

import queue
import threading
from collections.abc import Callable, Sequence
from contextlib import suppress
from typing import Protocol, cast

from dify_folder_sync.domain.models import SyncJob, SyncOutcome

type JobHandler = Callable[[SyncJob], SyncOutcome]


class JobQueue(Protocol):
    def start(self, handler: JobHandler) -> None: ...

    def submit(self, jobs: Sequence[SyncJob]) -> None: ...

    def stop(self, wait: bool = True) -> None: ...


class LocalJobQueue:
    def __init__(self, *, worker_count: int, capacity: int) -> None:
        if worker_count <= 0 or capacity <= 0:
            raise ValueError("worker_count and capacity must be positive")
        self.worker_count = worker_count
        self._queue: queue.Queue[SyncJob | object] = queue.Queue(maxsize=capacity)
        self._sentinel = object()
        self._threads: list[threading.Thread] = []
        self._handler: JobHandler | None = None
        self._started = False
        self._accepting = False
        self._stop_requested = threading.Event()
        self._lock = threading.Lock()

    @property
    def live_worker_count(self) -> int:
        return sum(thread.is_alive() for thread in self._threads)

    def start(self, handler: JobHandler) -> None:
        with self._lock:
            if self._started:
                raise RuntimeError("queue has already been started")
            self._handler = handler
            self._started = True
            self._accepting = True
            for index in range(self.worker_count):
                thread = threading.Thread(
                    target=self._worker,
                    name=f"folder-sync-worker-{index}",
                    daemon=True,
                )
                self._threads.append(thread)
                thread.start()

    def submit(self, jobs: Sequence[SyncJob]) -> None:
        with self._lock:
            if not self._started:
                raise RuntimeError("queue has not been started")
            if not self._accepting:
                raise RuntimeError("queue has been stopped")
            for job in jobs:
                self._queue.put(job)

    def stop(self, wait: bool = True) -> None:
        with self._lock:
            if not self._started:
                return
            self._accepting = False

        if wait:
            self._queue.join()
            self._stop_requested.set()
            self._enqueue_sentinels()
            for thread in self._threads:
                thread.join()
        else:
            self._stop_requested.set()
            self._enqueue_available_sentinels()

    def _enqueue_sentinels(self) -> None:
        for _ in (thread for thread in self._threads if thread.is_alive()):
            self._queue.put(self._sentinel)

    def _enqueue_available_sentinels(self) -> None:
        for _ in self._threads:
            try:
                self._queue.put_nowait(self._sentinel)
            except queue.Full:
                break

    def _worker(self) -> None:
        while True:
            try:
                item = self._queue.get(timeout=0.1)
            except queue.Empty:
                if self._stop_requested.is_set():
                    return
                continue
            try:
                if item is self._sentinel:
                    return
                handler = self._handler
                if handler is None:
                    continue
                with suppress(Exception):
                    handler(cast(SyncJob, item))
            finally:
                self._queue.task_done()


__all__ = ["JobQueue", "LocalJobQueue"]
