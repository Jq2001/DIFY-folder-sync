from __future__ import annotations

import json
import multiprocessing
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest

from dify_folder_sync.domain.enums import SyncAction, SyncStatus
from dify_folder_sync.domain.models import (
    DifySubmission,
    FileSnapshot,
    IndexResult,
    PreparedDocument,
    RemoteDocument,
    SyncJob,
    SyncRecord,
)
from dify_folder_sync.execution.executor import SyncExecutor
from dify_folder_sync.execution.retry import RetryPolicy
from dify_folder_sync.storage.sqlite_repository import StateRepository


class ProcessKillPreparer:
    def prepare(self, job: SyncJob) -> PreparedDocument:
        return PreparedDocument(
            job.job_id,
            "text",
            f"recovery--{job.record.sync_key}.txt",
            text_content="process kill recovery",
            metadata={"sync_key": job.record.sync_key},
        )

    def cleanup(self, document: PreparedDocument) -> None:
        return None


class ProcessKillClient:
    def __init__(self, remote_path: Path, marker_path: Path, block_stage: str | None) -> None:
        self._remote_path = remote_path
        self._marker_path = marker_path
        self._block_stage = block_stage

    def reconcile_document(self, sync_key: str, remote_name: str) -> RemoteDocument | None:
        if not self._remote_path.exists():
            return None
        remote = json.loads(self._remote_path.read_text(encoding="utf-8"))
        if remote["sync_key"] != sync_key or remote["name"] != remote_name:
            return None
        return RemoteDocument(
            remote["document_id"],
            remote["name"],
            True,
            indexing_status="completed",
            batch_id=remote["batch_id"],
        )

    def create_by_file(self, document: PreparedDocument) -> DifySubmission:
        raise AssertionError("unexpected file submission")

    def create_by_text(self, document: PreparedDocument) -> DifySubmission:
        remote = {
            "document_id": "doc-process-kill",
            "batch_id": "batch-process-kill",
            "name": document.remote_name,
            "sync_key": document.metadata["sync_key"],
            "create_count": 1,
            "metadata_written": False,
        }
        self._remote_path.write_text(json.dumps(remote), encoding="utf-8")
        if self._block_stage == "submission_unknown":
            self._block_forever()
        return DifySubmission(remote["document_id"], remote["batch_id"], SyncAction.CREATE)

    def update_by_file(self, document_id: str, document: PreparedDocument) -> DifySubmission:
        raise AssertionError("unexpected file update")

    def update_by_text(self, document_id: str, document: PreparedDocument) -> DifySubmission:
        raise AssertionError("recovery must not issue a duplicate update")

    def update_metadata(self, document_id: str, metadata: Mapping[str, str]) -> None:
        if self._block_stage == "metadata_pending":
            self._block_forever()
        remote = json.loads(self._remote_path.read_text(encoding="utf-8"))
        remote["metadata_written"] = True
        self._remote_path.write_text(json.dumps(remote), encoding="utf-8")

    def enable_documents(self, document_ids: Sequence[str]) -> None:
        raise AssertionError("unexpected enable")

    def disable_documents(self, document_ids: Sequence[str]) -> None:
        raise AssertionError("unexpected disable")

    def _block_forever(self) -> None:
        self._marker_path.write_text("blocked", encoding="utf-8")
        while True:
            time.sleep(0.1)


class ProcessKillMonitor:
    def __init__(self, marker_path: Path, block_stage: str | None) -> None:
        self._marker_path = marker_path
        self._block_stage = block_stage

    def wait_until_finished(self, document_id: str, batch_id: str) -> IndexResult:
        if self._block_stage == "indexing":
            self._marker_path.write_text("blocked", encoding="utf-8")
            while True:
                time.sleep(0.1)
        return IndexResult(document_id, batch_id, "completed", 1, 1)


def _initial_record() -> SyncRecord:
    now = datetime.now(UTC)
    return SyncRecord(
        path_key="recovery.txt",
        relative_path="recovery.txt",
        source_name="recovery.txt",
        extension=".txt",
        sync_key="f" * 64,
        observed_size=7,
        observed_mtime_ns=1,
        observed_hash="hash-process-kill",
        pending_hash="hash-process-kill",
        desired_action=SyncAction.CREATE,
        sync_status=SyncStatus.PENDING,
        first_seen_at=now,
        updated_at=now,
    )


def _initial_job(source_dir: Path, record: SyncRecord) -> SyncJob:
    source_path = source_dir / record.relative_path
    stat = source_path.stat()
    snapshot = FileSnapshot(
        source_path,
        record.relative_path,
        record.path_key,
        record.source_name,
        record.extension,
        stat.st_size,
        stat.st_mtime_ns,
        record.observed_hash,
        True,
    )
    return SyncJob("job-process-kill", SyncAction.CREATE, record, snapshot)


def _run_process(
    database_path: Path,
    source_dir: Path,
    remote_path: Path,
    marker_path: Path,
    block_stage: str | None,
    recover: bool,
    result_path: Path,
) -> None:
    repository = StateRepository(database_path, dataset_id="dataset", source_dir=source_dir)
    repository.initialize()
    if recover:
        jobs = repository.load_recoverable_jobs()
        if len(jobs) != 1:
            raise AssertionError(f"expected one recoverable job, got {len(jobs)}")
        job = jobs[0]
    else:
        record = _initial_record()
        repository.save_record(record)
        job = _initial_job(source_dir, record)

    executor = SyncExecutor(
        repository,
        ProcessKillPreparer(),
        ProcessKillClient(remote_path, marker_path, block_stage),
        ProcessKillMonitor(marker_path, block_stage),
        RetryPolicy(),
    )
    outcome = executor.execute(job)
    result_path.write_text(outcome.final_status.value, encoding="utf-8")


def _wait_for_file(path: Path, timeout_seconds: float = 15) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {path.name}")


@pytest.mark.parametrize(
    ("stage", "expected_status"),
    [
        ("submission_unknown", SyncStatus.SUBMISSION_UNKNOWN),
        ("indexing", SyncStatus.INDEXING),
        ("metadata_pending", SyncStatus.METADATA_PENDING),
    ],
)
def test_hard_process_kill_recovers_without_duplicate_remote_writes(
    tmp_path: Path,
    stage: str,
    expected_status: SyncStatus,
) -> None:
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    (source_dir / "recovery.txt").write_text("content", encoding="utf-8")
    database_path = tmp_path / "sync.db"
    remote_path = tmp_path / "remote.json"
    marker_path = tmp_path / "blocked"
    result_path = tmp_path / "result"
    context = multiprocessing.get_context("spawn")

    first = context.Process(
        target=_run_process,
        args=(database_path, source_dir, remote_path, marker_path, stage, False, result_path),
    )
    first.start()
    _wait_for_file(marker_path)

    repository = StateRepository(database_path, dataset_id="dataset", source_dir=source_dir)
    assert repository.load_records()["recovery.txt"].sync_status is expected_status
    first.kill()
    first.join(timeout=10)
    assert not first.is_alive()
    assert first.exitcode != 0

    marker_path.unlink()
    second = context.Process(
        target=_run_process,
        args=(database_path, source_dir, remote_path, marker_path, None, True, result_path),
    )
    second.start()
    second.join(timeout=20)
    if second.is_alive():
        second.kill()
        second.join(timeout=10)
        raise AssertionError("recovery process did not finish")

    assert second.exitcode == 0
    assert result_path.read_text(encoding="utf-8") == SyncStatus.SYNCED.value
    recovered = repository.load_records()["recovery.txt"]
    remote = json.loads(remote_path.read_text(encoding="utf-8"))
    assert recovered.sync_status is SyncStatus.SYNCED
    assert recovered.dify_document_id == "doc-process-kill"
    assert recovered.dify_batch_id == "batch-process-kill"
    assert remote["create_count"] == 1
    assert remote["metadata_written"] is True
