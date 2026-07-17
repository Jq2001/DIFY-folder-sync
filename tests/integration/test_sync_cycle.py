from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from threading import Event

import pytest

from dify_folder_sync.domain.enums import SyncAction, SyncStatus
from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import (
    DifySubmission,
    IndexResult,
    PreparedDocument,
    RemoteDocument,
    ScanResult,
    SyncJob,
    SyncPlan,
    SyncRecord,
)
from dify_folder_sync.execution.retry import RetryPolicy
from dify_folder_sync.storage.sqlite_repository import StateRepository


def _record(
    path: str, action: SyncAction, *, synced_hash: str | None = None, document_id: str | None = None
) -> SyncRecord:
    now = datetime.now(UTC)
    return SyncRecord(
        path,
        path,
        path,
        Path(path).suffix,
        f"sync-{path}",
        observed_size=4,
        observed_mtime_ns=1,
        observed_hash="new-hash",
        synced_hash=synced_hash,
        pending_hash="new-hash",
        dify_document_id=document_id,
        desired_action=action,
        sync_status=SyncStatus.PENDING if action is not SyncAction.ENABLE else SyncStatus.DISABLED,
        first_seen_at=now,
        updated_at=now,
    )


def _job(tmp_path: Path, record: SyncRecord) -> SyncJob:
    from dify_folder_sync.domain.models import FileSnapshot

    source = tmp_path / record.relative_path
    source.write_text("text", encoding="utf-8")
    stat = source.stat()
    snapshot = FileSnapshot(
        source,
        record.relative_path,
        record.path_key,
        record.source_name,
        record.extension,
        stat.st_size,
        stat.st_mtime_ns,
        "new-hash",
        True,
    )
    return SyncJob(f"job-{record.path_key}", record.desired_action, record, snapshot)


class FakePreparer:
    def __init__(self, calls: list[str]) -> None:
        self.calls = calls

    def prepare(self, job: SyncJob) -> PreparedDocument:
        self.calls.append("prepare")
        return PreparedDocument(
            job.job_id,
            "text",
            f"{Path(job.record.source_name).stem}--{job.record.sync_key}.txt",
            text_content="text",
            metadata={
                "source_name": job.record.source_name,
                "source_path": job.record.relative_path,
                "source_hash": job.record.pending_hash or "",
                "sync_key": job.record.sync_key,
            },
        )

    def cleanup(self, document: PreparedDocument) -> None:
        self.calls.append("cleanup")


class FakeDifyClient:
    def __init__(
        self,
        calls: list[str],
        *,
        update_error: SyncError | None = None,
        before_create: Callable[[], None] | None = None,
    ) -> None:
        self.calls = calls
        self.update_error = update_error
        self.before_create = before_create

    def create_by_file(self, document: PreparedDocument) -> DifySubmission:
        raise AssertionError("unexpected file mode")

    def create_by_text(self, document: PreparedDocument) -> DifySubmission:
        if self.before_create is not None:
            self.before_create()
        self.calls.append("create")
        return DifySubmission("doc-created", "batch-created", SyncAction.CREATE)

    def update_by_file(self, document_id: str, document: PreparedDocument) -> DifySubmission:
        raise AssertionError("unexpected file mode")

    def update_by_text(self, document_id: str, document: PreparedDocument) -> DifySubmission:
        self.calls.append(f"update:{document_id}")
        if self.update_error is not None:
            raise self.update_error
        return DifySubmission(document_id, "batch-updated", SyncAction.UPDATE)

    def get_indexing_status(self, batch_id: str) -> IndexResult:
        raise AssertionError("monitor owns status polling")

    def update_metadata(self, document_id: str, metadata: Mapping[str, str]) -> None:
        self.calls.append(f"metadata:{document_id}")

    def enable_documents(self, document_ids: Sequence[str]) -> None:
        self.calls.append(f"enable:{document_ids[0]}")

    def disable_documents(self, document_ids: Sequence[str]) -> None:
        self.calls.append(f"disable:{document_ids[0]}")

    def reconcile_document(self, sync_key: str, remote_name: str) -> RemoteDocument | None:
        self.calls.append("reconcile")
        return None


class FakeMonitor:
    def __init__(self, calls: list[str]) -> None:
        self.calls = calls

    def wait_until_finished(self, document_id: str, batch_id: str) -> IndexResult:
        self.calls.append(f"index:{document_id}:{batch_id}")
        return IndexResult(document_id, batch_id, "completed", 1, 1)


def _executor(tmp_path: Path, calls: list[str], client: FakeDifyClient):
    from dify_folder_sync.execution.executor import SyncExecutor

    repository = StateRepository(tmp_path / "sync.db", dataset_id="dataset", source_dir=tmp_path)
    repository.initialize()
    executor = SyncExecutor(repository, FakePreparer(calls), client, FakeMonitor(calls), RetryPolicy())
    return repository, executor


def test_executor_create_commits_hash_only_after_index_and_metadata(tmp_path: Path) -> None:
    calls: list[str] = []
    client = FakeDifyClient(calls)
    repository, executor = _executor(tmp_path, calls, client)
    record = _record("create.txt", SyncAction.CREATE)
    repository.save_record(record)

    outcome = executor.execute(_job(tmp_path, record))

    stored = repository.load_records()[record.path_key]
    assert outcome.final_status is SyncStatus.SYNCED
    assert calls == ["prepare", "create", "index:doc-created:batch-created", "metadata:doc-created", "cleanup"]
    assert stored.synced_hash == "new-hash"
    assert stored.pending_hash is None
    assert stored.dify_document_id == "doc-created"


def test_executor_persists_submission_unknown_before_remote_create(tmp_path: Path) -> None:
    calls: list[str] = []
    repository = StateRepository(tmp_path / "sync.db", dataset_id="dataset", source_dir=tmp_path)
    repository.initialize()
    record = _record("create-crash-safe.txt", SyncAction.CREATE)
    repository.save_record(record)

    def assert_submission_is_durable() -> None:
        stored = repository.load_records()[record.path_key]
        assert stored.sync_status is SyncStatus.SUBMISSION_UNKNOWN

    client = FakeDifyClient(calls, before_create=assert_submission_is_durable)
    from dify_folder_sync.execution.executor import SyncExecutor

    executor = SyncExecutor(repository, FakePreparer(calls), client, FakeMonitor(calls), RetryPolicy())

    outcome = executor.execute(_job(tmp_path, record))

    assert outcome.final_status is SyncStatus.SYNCED


def test_executor_preserves_planned_hash_when_observation_record_has_no_pending_hash(tmp_path: Path) -> None:
    calls: list[str] = []
    client = FakeDifyClient(calls)
    repository, executor = _executor(tmp_path, calls, client)
    planned = _record("observed-create.txt", SyncAction.CREATE)
    observed = replace(
        planned,
        pending_hash=None,
        desired_action=SyncAction.NONE,
        sync_status=SyncStatus.DISCOVERED,
    )
    repository.save_record(observed)

    outcome = executor.execute(_job(tmp_path, planned))

    stored = repository.load_records()[planned.path_key]
    assert outcome.final_status is SyncStatus.SYNCED
    assert stored.synced_hash == "new-hash"
    assert stored.pending_hash is None


def test_executor_updates_existing_document_without_creating_duplicate(tmp_path: Path) -> None:
    calls: list[str] = []
    client = FakeDifyClient(calls)
    repository, executor = _executor(tmp_path, calls, client)
    record = _record("update.txt", SyncAction.UPDATE, synced_hash="old-hash", document_id="doc-existing")
    repository.save_record(record)

    outcome = executor.execute(_job(tmp_path, record))

    assert outcome.final_status is SyncStatus.SYNCED
    assert "update:doc-existing" in calls
    assert "create" not in calls
    assert repository.load_records()[record.path_key].dify_document_id == "doc-existing"


def test_executor_replaces_a_confirmed_missing_remote_document(tmp_path: Path) -> None:
    calls: list[str] = []
    missing = SyncError("remote_document_missing", "missing", "submit", False, 404)
    client = FakeDifyClient(calls, update_error=missing)
    repository, executor = _executor(tmp_path, calls, client)
    record = _record("replace.txt", SyncAction.UPDATE, synced_hash="old", document_id="doc-missing")
    repository.save_record(record)

    outcome = executor.execute(_job(tmp_path, record))

    assert outcome.final_status is SyncStatus.SYNCED
    assert calls[:3] == ["prepare", "update:doc-missing", "create"]
    assert repository.load_records()[record.path_key].dify_document_id == "doc-created"


def test_executor_disable_and_same_hash_enable_do_not_upload(tmp_path: Path) -> None:
    calls: list[str] = []
    client = FakeDifyClient(calls)
    repository, executor = _executor(tmp_path, calls, client)
    disabled = _record("disable.txt", SyncAction.DISABLE, synced_hash="new-hash", document_id="doc-disable")
    repository.save_record(disabled)
    disable_job = replace(_job(tmp_path, disabled), snapshot=None)

    assert executor.execute(disable_job).final_status is SyncStatus.DISABLED
    returning = _record("return.txt", SyncAction.ENABLE, synced_hash="new-hash", document_id="doc-return")
    repository.save_record(returning)
    assert executor.execute(_job(tmp_path, returning)).final_status is SyncStatus.SYNCED

    assert calls == ["disable:doc-disable", "enable:doc-return"]


def test_executor_schedules_retry_and_does_not_raise_single_file_error(tmp_path: Path) -> None:
    calls: list[str] = []
    transient = SyncError("network_timeout", "temporary", "submit", True)
    client = FakeDifyClient(calls, update_error=transient)
    repository, executor = _executor(tmp_path, calls, client)
    record = _record("retry.txt", SyncAction.UPDATE, synced_hash="old", document_id="doc-existing")
    repository.save_record(record)

    outcome = executor.execute(_job(tmp_path, record))

    stored = repository.load_records()[record.path_key]
    assert outcome.final_status is SyncStatus.RETRY_WAIT
    assert stored.retry_count == 1
    assert stored.next_retry_at is not None
    assert stored.last_error_stage == "submit"


class CapturingQueue:
    def __init__(self, calls: list[str]) -> None:
        self.calls = calls
        self.jobs: list[SyncJob] = []
        self.handler = None

    def start(self, handler) -> None:
        self.calls.append("queue_start")
        self.handler = handler

    def submit(self, jobs: Sequence[SyncJob]) -> None:
        self.calls.append("queue_submit")
        self.jobs.extend(jobs)

    def stop(self, wait: bool = True) -> None:
        self.calls.append(f"queue_stop:{wait}")


class StaticScanner:
    def __init__(self, calls: list[str], snapshot) -> None:
        self.calls = calls
        self.snapshot = snapshot

    def scan(self, scan_id: str) -> ScanResult:
        self.calls.append("scan")
        return ScanResult(scan_id, (self.snapshot,), (), (), True, True)


class StaticPlanner:
    def __init__(self, calls: list[str], job: SyncJob) -> None:
        self.calls = calls
        self.job = job

    def build_plan(self, scan_result: ScanResult, records: Mapping[str, SyncRecord]) -> SyncPlan:
        self.calls.append("plan")
        return SyncPlan((self.job,), 0, 0, scan_result.root_accessible and scan_result.completed)


class NoopExecutor:
    def execute(self, job: SyncJob):
        from dify_folder_sync.domain.models import SyncOutcome

        return SyncOutcome(job.job_id, job.action, SyncStatus.SYNCED, 1)


def test_run_once_persists_scan_then_submits_planned_jobs(tmp_path: Path) -> None:
    from dify_folder_sync.app import SyncApplication
    from dify_folder_sync.config import SyncConfig

    calls: list[str] = []
    source = tmp_path / "source"
    source.mkdir()
    record = _record("app.txt", SyncAction.CREATE)
    job = _job(source, record)
    repository = StateRepository(tmp_path / "data" / "sync.db", dataset_id="dataset", source_dir=source)
    repository.initialize()
    queue = CapturingQueue(calls)
    config = SyncConfig(
        source_dir=source,
        dify_base_url="https://dify.example.test/v1",
        dify_dataset_id="dataset",
        dify_api_key="secret",
        sqlite_path=tmp_path / "data" / "sync.db",
        temp_dir=tmp_path / "work",
    )
    app = SyncApplication(
        config, repository, StaticScanner(calls, job.snapshot), StaticPlanner(calls, job), queue, NoopExecutor()
    )

    summary = app.run_once()

    stored_scan = repository.load_scan(summary.scan_id)
    assert calls == ["scan", "plan", "queue_submit"]
    assert queue.jobs == [job]
    assert summary.counts["created"] == 1
    assert stored_scan is not None and stored_scan.completed is True


def test_cli_run_once_and_healthcheck_return_observable_json(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from dify_folder_sync import __main__ as cli
    from dify_folder_sync.domain.models import ScanSummary

    now = datetime.now(UTC)

    class FakeApplication:
        def run_single_cycle(self) -> ScanSummary:
            return ScanSummary("scan-cli", now, now, {"created": 1}, "completed")

        def healthcheck(self) -> Mapping[str, object]:
            return {"status": "degraded", "reason": "dify_unavailable"}

        def shutdown(self, *, wait: bool) -> None:
            return None

    application = FakeApplication()
    monkeypatch.setattr(cli, "build_application", lambda: application)

    assert cli.main(["run-once"]) == 0
    run_output = capsys.readouterr().out
    assert '"scan_id": "scan-cli"' in run_output
    assert '"created": 1' in run_output

    assert cli.main(["healthcheck"]) == 0
    health_output = capsys.readouterr().out
    assert '"status": "degraded"' in health_output


def test_healthcheck_initializes_a_fresh_state_database(tmp_path: Path) -> None:
    from dify_folder_sync.app import SyncApplication
    from dify_folder_sync.config import SyncConfig

    calls: list[str] = []
    source = tmp_path / "source"
    source.mkdir()
    database_path = tmp_path / "data" / "sync.db"
    repository = StateRepository(database_path, dataset_id="dataset", source_dir=source)
    queue = CapturingQueue(calls)
    config = SyncConfig(
        source_dir=source,
        dify_base_url="https://dify.example.test/v1",
        dify_dataset_id="dataset",
        dify_api_key="secret",
        sqlite_path=database_path,
        temp_dir=tmp_path / "work",
    )
    record = _record("unused.txt", SyncAction.CREATE)
    job = _job(source, record)
    app = SyncApplication(
        config, repository, StaticScanner(calls, job.snapshot), StaticPlanner(calls, job), queue, NoopExecutor()
    )

    result = app.healthcheck()

    assert result["status"] == "healthy"
    assert result["journal_mode"] == "wal"
    assert database_path.is_file()


def test_file_scan_trigger_requests_are_consumed_and_stop_remains_responsive(tmp_path: Path) -> None:
    from dify_folder_sync.control import FileScanTrigger

    marker_path = tmp_path / "data" / "scan-now.trigger"
    trigger = FileScanTrigger(marker_path, poll_interval_seconds=0.01)
    stop_event = Event()

    trigger.request()

    assert marker_path.is_file()
    assert trigger.wait(stop_event, timeout_seconds=60) == "manual"
    assert not marker_path.exists()
    assert trigger.wait(stop_event, timeout_seconds=0) == "interval"

    stop_event.set()
    assert trigger.wait(stop_event, timeout_seconds=60) == "stopped"


def test_run_forever_scans_immediately_when_manual_trigger_arrives(tmp_path: Path) -> None:
    from dify_folder_sync.app import SyncApplication
    from dify_folder_sync.config import SyncConfig

    class ScriptedScanTrigger:
        def __init__(self) -> None:
            self.wait_calls = 0

        def consume(self) -> bool:
            return False

        def wait(self, stop_event: Event, timeout_seconds: float) -> str:
            assert timeout_seconds == 300
            self.wait_calls += 1
            if self.wait_calls == 1:
                return "manual"
            stop_event.set()
            return "stopped"

    calls: list[str] = []
    source = tmp_path / "source"
    source.mkdir()
    database_path = tmp_path / "data" / "sync.db"
    record = _record("manual.txt", SyncAction.CREATE)
    job = _job(source, record)
    queue = CapturingQueue(calls)
    config = SyncConfig(
        source_dir=source,
        dify_base_url="https://dify.example.test/v1",
        dify_dataset_id="dataset",
        dify_api_key="secret",
        sqlite_path=database_path,
        temp_dir=tmp_path / "work",
    )
    trigger = ScriptedScanTrigger()
    app = SyncApplication(
        config,
        StateRepository(database_path, dataset_id="dataset", source_dir=source),
        StaticScanner(calls, job.snapshot),
        StaticPlanner(calls, job),
        queue,
        NoopExecutor(),
        scan_trigger=trigger,
    )

    app.run_forever()

    assert calls.count("scan") == 2
    assert trigger.wait_calls == 2
    assert calls[-1] == "queue_stop:True"


def test_cli_scan_now_requests_running_service_without_building_an_application(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from dify_folder_sync import __main__ as cli

    requests: list[str] = []
    monkeypatch.setattr(cli, "request_manual_scan", lambda: requests.append("requested"))
    monkeypatch.setattr(cli, "build_application", lambda: pytest.fail("scan-now must not build another application"))

    assert cli.main(["scan-now"]) == 0

    assert requests == ["requested"]
    assert '"status": "accepted"' in capsys.readouterr().out
