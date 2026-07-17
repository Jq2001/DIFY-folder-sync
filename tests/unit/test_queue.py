from __future__ import annotations

from datetime import UTC, datetime
from threading import Event, Thread

import pytest

from dify_folder_sync.domain.enums import SyncAction
from dify_folder_sync.domain.models import SyncJob, SyncOutcome, SyncRecord


def _job(index: int) -> SyncJob:
    now = datetime.now(UTC)
    record = SyncRecord(
        f"{index}.txt",
        f"{index}.txt",
        f"{index}.txt",
        ".txt",
        f"sync-{index}",
        first_seen_at=now,
        updated_at=now,
    )
    return SyncJob(f"job-{index}", SyncAction.CREATE, record)


def test_workers_handle_each_job_once_and_isolate_handler_errors() -> None:
    from dify_folder_sync.execution.queue import LocalJobQueue

    handled: list[str] = []

    def handler(job: SyncJob) -> SyncOutcome:
        handled.append(job.job_id)
        if job.job_id == "job-1":
            raise RuntimeError("isolated")
        return SyncOutcome(job.job_id, job.action, job.record.sync_status, 1)

    queue = LocalJobQueue(worker_count=2, capacity=4)
    queue.start(handler)
    queue.submit([_job(0), _job(1), _job(2)])
    queue.stop(wait=True)

    assert sorted(handled) == ["job-0", "job-1", "job-2"]
    assert queue.worker_count == 2
    assert queue.live_worker_count == 0


def test_bounded_queue_applies_backpressure_without_dropping_work() -> None:
    from dify_folder_sync.execution.queue import LocalJobQueue

    started = Event()
    release = Event()
    submitted = Event()
    handled: list[str] = []
    submit_errors: list[BaseException] = []

    def handler(job: SyncJob) -> SyncOutcome:
        handled.append(job.job_id)
        started.set()
        release.wait(timeout=2)
        return SyncOutcome(job.job_id, job.action, job.record.sync_status, 1)

    def submit_when_full() -> None:
        try:
            queue.submit([_job(2)])
        except BaseException as error:
            submit_errors.append(error)
        finally:
            submitted.set()

    queue = LocalJobQueue(worker_count=1, capacity=1)
    queue.start(handler)
    queue.submit([_job(0)])
    assert started.wait(timeout=1)
    queue.submit([_job(1)])

    submitter = Thread(target=submit_when_full)
    submitter.start()
    assert not submitted.wait(timeout=0.1)

    release.set()
    assert submitted.wait(timeout=1)
    submitter.join(timeout=1)
    queue.stop(wait=True)

    assert submit_errors == []
    assert handled == ["job-0", "job-1", "job-2"]


def test_stop_wait_finishes_accepted_work_and_is_idempotent() -> None:
    from dify_folder_sync.execution.queue import LocalJobQueue

    handled: list[str] = []

    def handler(job: SyncJob) -> SyncOutcome:
        handled.append(job.job_id)
        return SyncOutcome(job.job_id, job.action, job.record.sync_status, 1)

    queue = LocalJobQueue(worker_count=1, capacity=3)
    queue.start(handler)
    queue.submit([_job(0), _job(1), _job(2)])
    queue.stop(wait=True)
    queue.stop(wait=True)

    assert handled == ["job-0", "job-1", "job-2"]
    with pytest.raises(RuntimeError, match="stopped"):
        queue.submit([_job(3)])


def test_stop_without_wait_returns_while_active_work_finishes() -> None:
    from dify_folder_sync.execution.queue import LocalJobQueue

    started = Event()
    release = Event()

    def handler(job: SyncJob) -> SyncOutcome:
        started.set()
        release.wait(timeout=2)
        return SyncOutcome(job.job_id, job.action, job.record.sync_status, 1)

    queue = LocalJobQueue(worker_count=1, capacity=1)
    queue.start(handler)
    queue.submit([_job(0)])
    assert started.wait(timeout=1)

    queue.stop(wait=False)
    with pytest.raises(RuntimeError, match="stopped"):
        queue.submit([_job(1)])
    release.set()
    queue.stop(wait=True)
    assert queue.live_worker_count == 0
