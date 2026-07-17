from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dify_folder_sync.config import SyncConfig
from dify_folder_sync.domain.enums import SyncAction, SyncStatus
from dify_folder_sync.domain.models import SyncJob, SyncRecord
from dify_folder_sync.storage.sqlite_repository import StateRepository


class RecoveryQueue:
    def __init__(self) -> None:
        self.jobs: list[SyncJob] = []

    def start(self, handler) -> None:
        return None

    def submit(self, jobs: Sequence[SyncJob]) -> None:
        self.jobs.extend(jobs)

    def stop(self, wait: bool = True) -> None:
        return None


class UnusedScanner:
    def scan(self, scan_id: str):
        raise AssertionError("scan should not run")


class UnusedPlanner:
    def build_plan(self, scan_result, records):
        raise AssertionError("plan should not run")


class UnusedExecutor:
    def execute(self, job: SyncJob):
        raise AssertionError("executor should not run in capturing queue")


def _record(path: str, status: SyncStatus, *, retry_at: datetime | None = None) -> SyncRecord:
    now = datetime.now(UTC)
    return SyncRecord(
        path,
        path,
        path,
        ".txt",
        f"sync-{path}",
        observed_size=1,
        observed_mtime_ns=1,
        observed_hash="hash",
        pending_hash="hash",
        dify_document_id="doc",
        dify_batch_id="batch",
        desired_action=SyncAction.UPDATE,
        sync_status=status,
        retry_count=1,
        next_retry_at=retry_at,
        last_error_stage="index" if status is SyncStatus.RETRY_WAIT else None,
        active_job_id=f"job-{path}",
        first_seen_at=now,
        updated_at=now,
    )


def test_recover_incomplete_jobs_submits_only_recoverable_and_due_records(tmp_path: Path) -> None:
    from dify_folder_sync.app import SyncApplication

    source = tmp_path / "source"
    source.mkdir()
    repository = StateRepository(tmp_path / "data" / "sync.db", dataset_id="dataset", source_dir=source)
    repository.initialize()
    now = datetime.now(UTC)
    for record in (
        _record("preparing.txt", SyncStatus.PREPARING),
        _record("indexing.txt", SyncStatus.INDEXING),
        _record("metadata.txt", SyncStatus.METADATA_PENDING),
        _record("due.txt", SyncStatus.RETRY_WAIT, retry_at=now - timedelta(seconds=1)),
        _record("future.txt", SyncStatus.RETRY_WAIT, retry_at=now + timedelta(hours=1)),
        _record("done.txt", SyncStatus.SYNCED),
    ):
        repository.save_record(record)
    queue = RecoveryQueue()
    config = SyncConfig(
        source_dir=source,
        dify_base_url="https://dify.example.test/v1",
        dify_dataset_id="dataset",
        dify_api_key="secret",
        sqlite_path=tmp_path / "data" / "sync.db",
        temp_dir=tmp_path / "work",
    )
    app = SyncApplication(config, repository, UnusedScanner(), UnusedPlanner(), queue, UnusedExecutor())

    app.recover_incomplete_jobs(now=now)

    assert {job.record.relative_path for job in queue.jobs} == {
        "preparing.txt",
        "indexing.txt",
        "metadata.txt",
        "due.txt",
    }
