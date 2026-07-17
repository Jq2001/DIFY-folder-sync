from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Protocol

from dify_folder_sync.domain.enums import SourceKind, SyncAction, SyncStatus
from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import (
    DifySubmission,
    IndexResult,
    PreparedDocument,
    RemoteDocument,
    SyncJob,
    SyncOutcome,
)
from dify_folder_sync.execution.queue import JobQueue
from dify_folder_sync.execution.retry import RetryPolicy
from dify_folder_sync.storage.sqlite_repository import StateRepository

_SKIPPED_ERROR_CODES = frozenset({"unsupported_format"})
_AMBIGUOUS_SUBMISSION_CODES = frozenset({"connection_failed", "network_timeout", "server_error"})
_LEGACY_EXTENSIONS = frozenset({".doc", ".xls", ".ppt"})


class Preparer(Protocol):
    def prepare(self, job: SyncJob) -> PreparedDocument: ...

    def cleanup(self, document: PreparedDocument) -> None: ...


class KnowledgeClient(Protocol):
    def reconcile_document(self, sync_key: str, remote_name: str) -> RemoteDocument | None: ...

    def create_by_file(self, document: PreparedDocument) -> DifySubmission: ...

    def create_by_text(self, document: PreparedDocument) -> DifySubmission: ...

    def update_by_file(self, document_id: str, document: PreparedDocument) -> DifySubmission: ...

    def update_by_text(self, document_id: str, document: PreparedDocument) -> DifySubmission: ...

    def update_metadata(self, document_id: str, metadata: Mapping[str, str]) -> None: ...

    def enable_documents(self, document_ids: Sequence[str]) -> None: ...

    def disable_documents(self, document_ids: Sequence[str]) -> None: ...


class IndexWaiter(Protocol):
    def wait_until_finished(self, document_id: str, batch_id: str) -> IndexResult: ...


class SyncExecutor:
    def __init__(
        self,
        repository: StateRepository,
        preparer: Preparer,
        client: KnowledgeClient,
        index_monitor: IndexWaiter,
        retry_policy: RetryPolicy,
        *,
        job_queue: JobQueue | None = None,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self._repository = repository
        self._preparer = preparer
        self._client = client
        self._index_monitor = index_monitor
        self._retry_policy = retry_policy
        self._job_queue = job_queue
        self._now = now or (lambda: datetime.now(UTC))

    def submit(self, jobs: Sequence[SyncJob]) -> None:
        if self._job_queue is None:
            raise RuntimeError("executor has no job queue")
        self._job_queue.submit(jobs)

    def execute(self, job: SyncJob) -> SyncOutcome:
        try:
            planned_pending_hash = job.record.pending_hash
            current = self._repository.load_record(job.record.path_key)
            if current is None:
                raise SyncError("record_missing", "job state record is missing", "storage", False)
            job = replace(job, record=current)
            if current.active_job_id is not None and current.active_job_id != job.job_id:
                return SyncOutcome(job.job_id, job.action, current.sync_status, job.attempt)
            if current.sync_status is SyncStatus.RETRY_WAIT:
                self._repository.resume_retry(job)
                job = self._reload(job)
                current = job.record
            if current.active_job_id is None:
                job = replace(job, record=replace(job.record, pending_hash=planned_pending_hash))
                if not self._repository.claim_job(job):
                    latest = self._repository.load_record(job.record.path_key)
                    status = latest.sync_status if latest is not None else SyncStatus.FAILED
                    return SyncOutcome(job.job_id, job.action, status, job.attempt)
                job = self._reload(job)
            return self._execute_claimed(job)
        except SyncError as error:
            return self._handle_error(job, error)
        except Exception as error:
            classified = SyncError("unexpected_error", f"unexpected {type(error).__name__}", "execute", False)
            return self._handle_error(job, classified)

    def _execute_claimed(self, job: SyncJob) -> SyncOutcome:
        status = job.record.sync_status
        if status is SyncStatus.PREPARING:
            return self._prepare_and_submit(job)
        if status is SyncStatus.SUBMISSION_UNKNOWN:
            return self._reconcile(job)
        if status is SyncStatus.SUBMITTING:
            self._repository.mark_indexing(job)
            return self._wait_for_index(self._reload(job))
        if status is SyncStatus.INDEXING:
            return self._wait_for_index(job)
        if status is SyncStatus.METADATA_PENDING:
            return self._finish_metadata(job, self._metadata(job))
        if status is SyncStatus.ENABLING:
            return self._enable(job)
        if status is SyncStatus.DISABLING:
            return self._disable(job)
        return SyncOutcome(job.job_id, job.action, status, job.attempt)

    def _prepare_and_submit(self, job: SyncJob, *, force_update: bool = False) -> SyncOutcome:
        prepared: PreparedDocument | None = None
        try:
            prepared = self._preparer.prepare(job)
            source_kind = self._source_kind(job, prepared)
            self._repository.mark_prepared(job, prepared, source_kind)
            job = self._reload(job)
            self._repository.mark_submission_started(job)
            job = self._reload(job)
            try:
                submission = self._submit_document(job, prepared, force_update=force_update)
            except SyncError as error:
                if error.code in _AMBIGUOUS_SUBMISSION_CODES:
                    self._repository.mark_submission_unknown(job, error)
                    job = self._reload(job)
                raise
            self._repository.mark_submitted(job, submission)
            job = self._reload(job)
            self._repository.mark_indexing(job)
            return self._wait_for_index(self._reload(job), metadata=prepared.metadata)
        finally:
            if prepared is not None:
                self._preparer.cleanup(prepared)

    def _submit_document(self, job: SyncJob, document: PreparedDocument, *, force_update: bool) -> DifySubmission:
        document_id = job.record.dify_document_id
        should_update = force_update or job.action is SyncAction.UPDATE
        if should_update and document_id is not None:
            try:
                return (
                    self._client.update_by_file(document_id, document)
                    if document.ingestion_mode == "file"
                    else self._client.update_by_text(document_id, document)
                )
            except SyncError as error:
                if error.code != "remote_document_missing":
                    raise
        return (
            self._client.create_by_file(document)
            if document.ingestion_mode == "file"
            else self._client.create_by_text(document)
        )

    def _wait_for_index(self, job: SyncJob, *, metadata: Mapping[str, str] | None = None) -> SyncOutcome:
        document_id = job.record.dify_document_id
        batch_id = job.record.dify_batch_id
        if document_id is None or batch_id is None:
            raise SyncError("submission_state_incomplete", "submitted document identifiers are missing", "index", True)
        result = self._index_monitor.wait_until_finished(document_id, batch_id)
        if result.error is not None:
            raise result.error
        self._repository.mark_metadata_pending(job)
        return self._finish_metadata(self._reload(job), metadata or self._metadata(job))

    def _finish_metadata(self, job: SyncJob, metadata: Mapping[str, str]) -> SyncOutcome:
        document_id = job.record.dify_document_id
        if document_id is None:
            raise SyncError("submission_state_incomplete", "document identifier is missing", "metadata", True)
        self._client.update_metadata(document_id, metadata)
        self._repository.mark_synced(job)
        return SyncOutcome(job.job_id, job.action, SyncStatus.SYNCED, job.attempt + 1)

    def _reconcile(self, job: SyncJob) -> SyncOutcome:
        remote_name = job.record.remote_name
        if remote_name is None:
            self._repository.mark_reconcile_missing(job)
            return self._prepare_and_submit(self._reload(job))
        document = self._client.reconcile_document(job.record.sync_key, remote_name)
        if document is None:
            self._repository.mark_reconcile_missing(job)
            return self._prepare_and_submit(self._reload(job))
        self._repository.adopt_reconciled(job, document)
        adopted = self._reload(job)
        if adopted.record.sync_status is SyncStatus.METADATA_PENDING:
            return self._finish_metadata(adopted, self._metadata(adopted))
        if adopted.record.sync_status is SyncStatus.INDEXING:
            return self._wait_for_index(adopted)
        return self._prepare_and_submit(adopted, force_update=True)

    def _enable(self, job: SyncJob) -> SyncOutcome:
        document_id = job.record.dify_document_id
        if document_id is None:
            raise SyncError("remote_document_missing", "disabled document mapping is missing", "status", False)
        self._client.enable_documents((document_id,))
        self._repository.mark_enabled(job)
        current = self._reload(job)
        if current.record.sync_status is SyncStatus.PENDING:
            update_job = replace(
                current, action=SyncAction.UPDATE, record=replace(current.record, desired_action=SyncAction.UPDATE)
            )
            return self.execute(update_job)
        return SyncOutcome(job.job_id, job.action, SyncStatus.SYNCED, job.attempt + 1)

    def _disable(self, job: SyncJob) -> SyncOutcome:
        document_id = job.record.dify_document_id
        if document_id is None:
            raise SyncError("remote_document_missing", "document mapping is missing", "status", False)
        self._client.disable_documents((document_id,))
        self._repository.mark_disabled(job)
        return SyncOutcome(job.job_id, job.action, SyncStatus.DISABLED, job.attempt + 1)

    def _handle_error(self, job: SyncJob, error: SyncError) -> SyncOutcome:
        current = self._repository.load_record(job.record.path_key)
        if current is None or current.active_job_id != job.job_id:
            return SyncOutcome(job.job_id, job.action, SyncStatus.FAILED, job.attempt + 1, error)
        job = replace(job, record=current)
        if error.code in _SKIPPED_ERROR_CODES:
            self._repository.mark_skipped(job, error.message)
            return SyncOutcome(job.job_id, job.action, SyncStatus.SKIPPED, job.attempt + 1, error)
        decision = self._retry_policy.decide(error, job.attempt)
        if decision.should_retry and decision.delay_seconds is not None:
            retry_job = replace(
                job,
                next_retry_at=self._now() + timedelta(seconds=decision.delay_seconds),
            )
            self._repository.mark_retry(retry_job, error)
            return SyncOutcome(job.job_id, job.action, SyncStatus.RETRY_WAIT, job.attempt + 1, error)
        self._repository.mark_failed(job, error)
        return SyncOutcome(job.job_id, job.action, SyncStatus.FAILED, job.attempt + 1, error)

    def _reload(self, job: SyncJob) -> SyncJob:
        record = self._repository.load_record(job.record.path_key)
        if record is None:
            raise SyncError("record_missing", "job state record is missing", "storage", False)
        return replace(job, record=record, attempt=record.retry_count, next_retry_at=record.next_retry_at)

    @staticmethod
    def _metadata(job: SyncJob) -> Mapping[str, str]:
        return {
            "source_name": job.record.source_name,
            "source_path": job.record.relative_path,
            "source_hash": job.record.pending_hash or job.record.observed_hash or "",
            "sync_key": job.record.sync_key,
        }

    @staticmethod
    def _source_kind(job: SyncJob, document: PreparedDocument) -> SourceKind:
        if job.record.extension in _LEGACY_EXTENSIONS:
            return SourceKind.LEGACY_CONVERTED
        if document.ingestion_mode == "text":
            return SourceKind.OCR
        return SourceKind.DIRECT


__all__ = ["IndexWaiter", "KnowledgeClient", "Preparer", "SyncExecutor"]
