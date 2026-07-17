from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import UTC, datetime
from pathlib import Path

import pytest

from dify_folder_sync.domain.enums import SourceKind, SyncAction, SyncStatus


def test_domain_enum_members_are_stable() -> None:
    assert SyncAction.CREATE.name == "CREATE"
    assert SyncStatus.METADATA_PENDING.name == "METADATA_PENDING"
    assert SourceKind.LEGACY_CONVERTED.name == "LEGACY_CONVERTED"


def test_file_and_record_models_keep_observed_pending_and_synced_hashes_separate() -> None:
    from dify_folder_sync.domain.models import FileSnapshot, SyncRecord

    now = datetime.now(UTC)
    snapshot = FileSnapshot(
        absolute_path=Path("/source/report.pdf"),
        relative_path="report.pdf",
        path_key="report.pdf",
        source_name="report.pdf",
        extension=".pdf",
        size_bytes=10,
        mtime_ns=20,
        content_hash="observed",
        stable=True,
    )
    record = SyncRecord(
        path_key=snapshot.path_key,
        relative_path=snapshot.relative_path,
        source_name=snapshot.source_name,
        extension=snapshot.extension,
        sync_key="sync-key",
        observed_size=snapshot.size_bytes,
        observed_mtime_ns=snapshot.mtime_ns,
        observed_hash="observed",
        synced_hash="synced",
        pending_hash="pending",
        first_seen_at=now,
        updated_at=now,
    )

    assert (record.observed_hash, record.pending_hash, record.synced_hash) == ("observed", "pending", "synced")
    with pytest.raises(FrozenInstanceError):
        record.synced_hash = "changed"  # type: ignore[misc]


def test_primary_domain_models_are_constructible_and_expose_immutable_collections() -> None:
    from dify_folder_sync.domain.models import (
        DifySubmission,
        FileSnapshot,
        PreparedDocument,
        ScanResult,
        ScanRun,
        ScanSummary,
        SyncJob,
        SyncPlan,
        SyncRecord,
    )

    now = datetime.now(UTC)
    snapshot = FileSnapshot(Path("/source/a.txt"), "a.txt", "a.txt", "a.txt", ".txt", 1, 2, "hash", True)
    record = SyncRecord("a.txt", "a.txt", "a.txt", ".txt", "sync", first_seen_at=now, updated_at=now)
    job = SyncJob("job", SyncAction.CREATE, record, snapshot)
    prepared = PreparedDocument(
        job_id="job",
        ingestion_mode="text",
        remote_name="a--sync.txt",
        text_content="hello",
        metadata={"source_path": "a.txt"},
    )
    result = ScanResult("scan", (snapshot,), (), (), True, True)
    plan = SyncPlan((job,), unchanged_count=0, skipped_count=0, deletion_allowed=True)
    run = ScanRun(scan_id="scan", started_at=now)
    summary = ScanSummary("scan", now, now, {"created": 1}, "completed")
    submission = DifySubmission("doc", "batch", SyncAction.CREATE)

    assert result.snapshots == (snapshot,)
    assert plan.jobs == (job,)
    assert run.completed_at is None
    assert summary.counts["created"] == 1
    assert submission.initial_status is None
    assert prepared.metadata["source_path"] == "a.txt"
    with pytest.raises(TypeError):
        prepared.metadata["source_path"] = "changed"  # type: ignore[index]


def _snapshot(path: str, content_hash: str | None = "hash", *, stable: bool = True):
    from dify_folder_sync.domain.models import FileSnapshot

    return FileSnapshot(
        Path("/source") / path, path, path.casefold(), Path(path).name, Path(path).suffix, 10, 20, content_hash, stable
    )


def _record(
    path: str,
    *,
    synced_hash: str | None = "hash",
    status: SyncStatus = SyncStatus.SYNCED,
    active_job_id: str | None = None,
):
    from dify_folder_sync.domain.models import SyncRecord

    now = datetime.now(UTC)
    return SyncRecord(
        path.casefold(),
        path,
        Path(path).name,
        Path(path).suffix,
        f"sync-{path}",
        observed_hash=synced_hash,
        synced_hash=synced_hash,
        dify_document_id=f"doc-{path}",
        sync_status=status,
        active_job_id=active_job_id,
        first_seen_at=now,
        updated_at=now,
    )


def _scan(*snapshots, accessible: bool = True, completed: bool = True):
    from dify_folder_sync.domain.models import ScanResult

    return ScanResult("scan", tuple(snapshots), (), (), accessible, completed)


def test_change_planner_creates_updates_and_ignores_unchanged_or_active_records() -> None:
    from dify_folder_sync.planning.change_planner import ChangePlanner

    planner = ChangePlanner("dataset")
    result = _scan(
        _snapshot("new.txt", "new"),
        _snapshot("changed.txt", "new"),
        _snapshot("same.txt"),
        _snapshot("busy.txt", "new"),
    )
    records = {
        "changed.txt": _record("changed.txt", synced_hash="old"),
        "same.txt": _record("same.txt"),
        "busy.txt": _record("busy.txt", synced_hash="old", active_job_id="existing"),
    }

    plan = planner.build_plan(result, records)

    assert [(job.record.path_key, job.action) for job in plan.jobs] == [
        ("changed.txt", SyncAction.UPDATE),
        ("new.txt", SyncAction.CREATE),
    ]
    assert plan.unchanged_count == 2


def test_change_planner_waits_for_unstable_files() -> None:
    from dify_folder_sync.planning.change_planner import ChangePlanner

    plan = ChangePlanner("dataset").build_plan(_scan(_snapshot("writing.txt", None, stable=False)), {})

    assert plan.jobs == ()
    assert plan.skipped_count == 1


def test_change_planner_disables_only_after_a_complete_accessible_scan() -> None:
    from dify_folder_sync.planning.change_planner import ChangePlanner

    planner = ChangePlanner("dataset")
    record = _record("missing.txt")

    complete = planner.build_plan(_scan(), {record.path_key: record})
    inaccessible = planner.build_plan(_scan(accessible=False, completed=False), {record.path_key: record})

    assert [job.action for job in complete.jobs] == [SyncAction.DISABLE]
    assert complete.deletion_allowed is True
    assert inaccessible.jobs == ()
    assert inaccessible.deletion_allowed is False


@pytest.mark.parametrize(("new_hash", "expected"), [("hash", SyncAction.ENABLE), ("changed", SyncAction.ENABLE)])
def test_change_planner_reenables_a_returning_path(new_hash: str, expected: SyncAction) -> None:
    from dify_folder_sync.planning.change_planner import ChangePlanner

    record = _record("return.txt", status=SyncStatus.DISABLED)
    plan = ChangePlanner("dataset").build_plan(_scan(_snapshot("return.txt", new_hash)), {record.path_key: record})

    assert [job.action for job in plan.jobs] == [expected]
    assert plan.jobs[0].record.pending_hash == new_hash


def test_rename_is_a_disable_and_create_even_when_content_matches() -> None:
    from dify_folder_sync.planning.change_planner import ChangePlanner

    old = _record("old.txt")
    plan = ChangePlanner("dataset").build_plan(_scan(_snapshot("new.txt")), {old.path_key: old})

    assert {(job.record.path_key, job.action) for job in plan.jobs} == {
        ("new.txt", SyncAction.CREATE),
        ("old.txt", SyncAction.DISABLE),
    }
