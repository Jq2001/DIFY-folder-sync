from __future__ import annotations

import sqlite3
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from dify_folder_sync.domain.enums import SyncAction, SyncStatus
from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import DifySubmission, FileSnapshot, RemoteDocument, ScanResult, SyncJob, SyncRecord
from dify_folder_sync.planning.change_planner import build_sync_key
from dify_folder_sync.storage.sqlite_repository import StateRepository, resolve_dataset_state_path


def _repository(tmp_path: Path) -> StateRepository:
    repository = StateRepository(tmp_path / "data" / "sync.db", dataset_id="dataset", source_dir=tmp_path / "source")
    repository.initialize()
    return repository


def _record(path: str = "a.txt", **changes: object) -> SyncRecord:
    now = datetime.now(UTC)
    record = SyncRecord(
        path_key=path,
        relative_path=path,
        source_name=Path(path).name,
        extension=Path(path).suffix,
        sync_key=f"sync-{path}",
        observed_size=5,
        observed_mtime_ns=10,
        observed_hash="hash",
        synced_hash=None,
        pending_hash="hash",
        desired_action=SyncAction.CREATE,
        sync_status=SyncStatus.PENDING,
        first_seen_at=now,
        updated_at=now,
    )
    return replace(record, **changes)  # type: ignore[arg-type]


def _job(record: SyncRecord, job_id: str = "job-1") -> SyncJob:
    snapshot = FileSnapshot(
        Path("/source") / record.relative_path,
        record.relative_path,
        record.path_key,
        record.source_name,
        record.extension,
        record.observed_size or 0,
        record.observed_mtime_ns or 0,
        record.observed_hash,
        True,
    )
    return SyncJob(job_id, record.desired_action, record, snapshot, attempt=record.retry_count)


def test_initialize_is_idempotent_and_creates_versioned_tables(tmp_path: Path) -> None:
    repository = _repository(tmp_path)
    repository.initialize()

    with sqlite3.connect(repository.path) as connection:
        tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        version = connection.execute("SELECT version FROM schema_version").fetchone()[0]

    assert {"schema_version", "scan_runs", "file_records"} <= tables
    assert version == 1


def test_repository_pragmas_are_enabled(tmp_path: Path) -> None:
    repository = _repository(tmp_path)

    pragmas = repository.pragma_values()

    assert pragmas["journal_mode"] == "wal"
    assert pragmas["foreign_keys"] == 1
    assert pragmas["busy_timeout"] >= 5000


def test_dataset_state_paths_are_stable_and_isolated(tmp_path: Path) -> None:
    base_path = tmp_path / "data" / "sync.db"

    first = resolve_dataset_state_path(base_path, "dataset-a")
    repeated = resolve_dataset_state_path(base_path, "dataset-a")
    second = resolve_dataset_state_path(base_path, "dataset-b")

    assert first == repeated
    assert first != second
    assert first.parent == base_path.parent
    assert first.suffix == ".db"


def test_matching_legacy_state_is_copied_to_dataset_path_without_removing_legacy(tmp_path: Path) -> None:
    base_path = tmp_path / "data" / "sync.db"
    legacy = StateRepository(base_path, dataset_id="dataset-a", source_dir=tmp_path / "source")
    legacy.initialize()
    legacy.save_record(_record(sync_key=build_sync_key("dataset-a", "a.txt")))

    resolved = resolve_dataset_state_path(base_path, "dataset-a")
    migrated = StateRepository(resolved, dataset_id="dataset-a", source_dir=tmp_path / "source")

    assert base_path.is_file()
    assert resolved.is_file()
    assert migrated.load_records()["a.txt"].sync_key == build_sync_key("dataset-a", "a.txt")


def test_mismatched_legacy_state_is_preserved_and_not_reused(tmp_path: Path) -> None:
    base_path = tmp_path / "data" / "sync.db"
    legacy = StateRepository(base_path, dataset_id="dataset-a", source_dir=tmp_path / "source")
    legacy.initialize()
    legacy.save_record(_record(sync_key=build_sync_key("dataset-a", "a.txt")))

    resolved = resolve_dataset_state_path(base_path, "dataset-b")
    current = StateRepository(resolved, dataset_id="dataset-b", source_dir=tmp_path / "source")
    current.initialize()

    assert base_path.is_file()
    assert legacy.load_records()["a.txt"].sync_key == build_sync_key("dataset-a", "a.txt")
    assert current.load_records() == {}


def test_scan_observation_updates_do_not_overwrite_success_state(tmp_path: Path) -> None:
    repository = _repository(tmp_path)
    original = _record(
        synced_hash="old-success",
        pending_hash=None,
        dify_document_id="doc-1",
        dify_batch_id="batch-1",
        sync_status=SyncStatus.SYNCED,
        desired_action=SyncAction.NONE,
    )
    repository.save_record(original)
    scan = repository.begin_scan()
    snapshot = FileSnapshot(Path("/source/a.txt"), "a.txt", "a.txt", "a.txt", ".txt", 9, 99, "new-observed", True)

    repository.save_observations(scan.scan_id, (snapshot,))
    repository.finish_scan(scan, ScanResult(scan.scan_id, (snapshot,), (), (), True, True))
    loaded = repository.load_records()["a.txt"]
    stored_scan = repository.load_scan(scan.scan_id)

    assert (loaded.observed_size, loaded.observed_mtime_ns, loaded.observed_hash) == (9, 99, "new-observed")
    assert (loaded.synced_hash, loaded.dify_document_id, loaded.dify_batch_id) == ("old-success", "doc-1", "batch-1")
    assert stored_scan is not None
    assert stored_scan.completed is True
    assert stored_scan.found_count == 1


def test_claim_is_exclusive_across_repository_instances(tmp_path: Path) -> None:
    first = _repository(tmp_path)
    second = StateRepository(first.path, dataset_id="dataset", source_dir=tmp_path / "source")
    record = _record()
    first.save_record(record)

    assert first.claim_job(_job(record, "winner")) is True
    assert second.claim_job(_job(record, "loser")) is False
    assert first.load_records()[record.path_key].active_job_id == "winner"


def test_create_transition_commits_pending_hash_only_after_metadata(tmp_path: Path) -> None:
    repository = _repository(tmp_path)
    record = _record()
    job = _job(record)
    repository.save_record(record)
    assert repository.claim_job(job) is True

    repository.mark_submission_started(job)
    assert repository.load_records()[record.path_key].sync_status is SyncStatus.SUBMISSION_UNKNOWN
    repository.mark_submitted(job, DifySubmission("doc-1", "batch-1", SyncAction.CREATE))
    repository.mark_indexing(job)
    repository.mark_metadata_pending(job)
    before = repository.load_records()[record.path_key]
    repository.mark_synced(job)
    after = repository.load_records()[record.path_key]

    assert before.sync_status is SyncStatus.METADATA_PENDING
    assert before.synced_hash is None
    assert after.sync_status is SyncStatus.SYNCED
    assert after.synced_hash == "hash"
    assert after.pending_hash is None
    assert after.active_job_id is None


def test_reconciled_indexing_document_preserves_batch_and_resumes_indexing(tmp_path: Path) -> None:
    repository = _repository(tmp_path)
    record = _record(sync_status=SyncStatus.SUBMISSION_UNKNOWN, active_job_id="job-1")
    job = _job(record)
    repository.save_record(record)

    repository.adopt_reconciled(
        job,
        RemoteDocument(
            "doc-1",
            "document.txt",
            True,
            indexing_status="indexing",
            batch_id="batch-recovered",
        ),
    )

    adopted = repository.load_records()[record.path_key]
    assert adopted.sync_status is SyncStatus.INDEXING
    assert adopted.dify_document_id == "doc-1"
    assert adopted.dify_batch_id == "batch-recovered"


def test_illegal_transition_is_rejected(tmp_path: Path) -> None:
    repository = _repository(tmp_path)
    record = _record()
    repository.save_record(record)
    job = _job(record)
    assert repository.claim_job(job) is True

    with pytest.raises(SyncError, match="invalid_state_transition"):
        repository.mark_synced(job)


def test_retry_failure_skip_enable_and_disable_transitions(tmp_path: Path) -> None:
    repository = _repository(tmp_path)
    error = SyncError("timeout", "temporary", "submit", True)

    retry_record = _record("retry.txt")
    repository.save_record(retry_record)
    retry_job = _job(retry_record, "retry-job")
    assert repository.claim_job(retry_job)
    retry_at = datetime.now(UTC) + timedelta(seconds=30)
    repository.mark_retry(replace(retry_job, next_retry_at=retry_at), error)
    assert repository.load_records()["retry.txt"].sync_status is SyncStatus.RETRY_WAIT

    for path, terminal, marker in (
        ("failed.txt", SyncStatus.FAILED, repository.mark_failed),
        ("skipped.txt", SyncStatus.SKIPPED, lambda job, _error: repository.mark_skipped(job, "bad format")),
    ):
        record = _record(path)
        repository.save_record(record)
        job = _job(record, f"{path}-job")
        assert repository.claim_job(job)
        marker(job, error)
        assert repository.load_records()[path].sync_status is terminal

    disabled = _record("disabled.txt", desired_action=SyncAction.DISABLE, synced_hash="hash")
    repository.save_record(disabled)
    disable_job = replace(_job(disabled, "disable-job"), action=SyncAction.DISABLE, snapshot=None)
    assert repository.claim_job(disable_job)
    repository.mark_disabled(disable_job)
    assert repository.load_records()["disabled.txt"].sync_status is SyncStatus.DISABLED

    enabled = _record(
        "enabled.txt",
        desired_action=SyncAction.ENABLE,
        synced_hash="hash",
        pending_hash="hash",
        sync_status=SyncStatus.DISABLED,
    )
    repository.save_record(enabled)
    enable_job = replace(_job(enabled, "enable-job"), action=SyncAction.ENABLE)
    assert repository.claim_job(enable_job)
    repository.mark_enabled(enable_job)
    assert repository.load_records()["enabled.txt"].sync_status is SyncStatus.SYNCED


def test_load_recoverable_jobs_preserves_stage_ids_and_due_time(tmp_path: Path) -> None:
    repository = _repository(tmp_path)
    now = datetime.now(UTC)
    recoverable = (
        SyncStatus.PREPARING,
        SyncStatus.SUBMISSION_UNKNOWN,
        SyncStatus.INDEXING,
        SyncStatus.METADATA_PENDING,
        SyncStatus.ENABLING,
        SyncStatus.DISABLING,
        SyncStatus.RETRY_WAIT,
    )
    for index, status in enumerate(recoverable):
        action = (
            SyncAction.ENABLE
            if status is SyncStatus.ENABLING
            else SyncAction.DISABLE
            if status is SyncStatus.DISABLING
            else SyncAction.UPDATE
        )
        record = _record(
            f"recover-{index}.txt",
            desired_action=action,
            sync_status=status,
            active_job_id=f"job-{index}",
            dify_document_id=f"doc-{index}",
            dify_batch_id=f"batch-{index}",
            retry_count=index,
            next_retry_at=now - timedelta(seconds=1) if status is SyncStatus.RETRY_WAIT else None,
            updated_at=now + timedelta(microseconds=index),
        )
        repository.save_record(record)

    repository.save_record(
        _record(
            "future.txt",
            sync_status=SyncStatus.RETRY_WAIT,
            active_job_id="future-job",
            next_retry_at=now + timedelta(hours=1),
        )
    )
    repository.save_record(_record("done.txt", sync_status=SyncStatus.SYNCED, desired_action=SyncAction.NONE))

    jobs = repository.load_recoverable_jobs(now=now)

    assert [job.record.sync_status for job in jobs] == list(recoverable)
    assert jobs[2].record.dify_batch_id == "batch-2"
    assert jobs[2].record.dify_document_id == "doc-2"
    assert all(job.record.relative_path != "future.txt" for job in jobs)
    assert all(job.record.relative_path != "done.txt" for job in jobs)
