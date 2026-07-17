from __future__ import annotations

import hashlib
import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal, cast
from uuid import uuid4

from dify_folder_sync.domain.enums import SourceKind, SyncAction, SyncStatus
from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import (
    DifySubmission,
    FileSnapshot,
    PreparedDocument,
    RemoteDocument,
    ScanResult,
    ScanRun,
    SyncJob,
    SyncRecord,
)
from dify_folder_sync.storage.schema import SCHEMA_SQL, SCHEMA_VERSION

_RECORD_COLUMNS = (
    "path_key",
    "relative_path",
    "source_name",
    "extension",
    "sync_key",
    "observed_size",
    "observed_mtime_ns",
    "observed_hash",
    "last_seen_scan_id",
    "synced_hash",
    "pending_hash",
    "remote_name",
    "dify_document_id",
    "dify_batch_id",
    "ingestion_mode",
    "source_kind",
    "desired_action",
    "sync_status",
    "retry_count",
    "next_retry_at",
    "last_error_code",
    "last_error_message",
    "last_error_stage",
    "first_seen_at",
    "updated_at",
    "last_synced_at",
    "active_job_id",
)
_RECOVERABLE_STATUSES = (
    SyncStatus.PREPARING,
    SyncStatus.SUBMITTING,
    SyncStatus.SUBMISSION_UNKNOWN,
    SyncStatus.INDEXING,
    SyncStatus.METADATA_PENDING,
    SyncStatus.ENABLING,
    SyncStatus.DISABLING,
    SyncStatus.RETRY_WAIT,
)


def _now() -> datetime:
    return datetime.now(UTC)


def _datetime_text(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _parse_datetime(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value is not None else None


def _sync_key(dataset_id: str, path_key: str) -> str:
    return hashlib.sha256(f"{dataset_id}\0{path_key}".encode()).hexdigest()


def _dataset_scoped_path(base_path: Path, dataset_id: str) -> Path:
    digest = hashlib.sha256(dataset_id.encode()).hexdigest()[:12]
    suffix = base_path.suffix or ".db"
    stem = base_path.stem if base_path.suffix else base_path.name
    return base_path.with_name(f"{stem}-{digest}{suffix}")


def _legacy_state_matches_dataset(path: Path, dataset_id: str) -> bool:
    try:
        uri = f"file:{path.resolve().as_posix()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            table = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'file_records'"
            ).fetchone()
            if table is None:
                return False
            records = connection.execute("SELECT path_key, sync_key FROM file_records").fetchall()
    except (OSError, sqlite3.Error):
        return False
    return bool(records) and all(sync_key == _sync_key(dataset_id, path_key) for path_key, sync_key in records)


def resolve_dataset_state_path(base_path: Path, dataset_id: str) -> Path:
    scoped_path = _dataset_scoped_path(base_path, dataset_id)
    if scoped_path.is_file() or not base_path.is_file() or not _legacy_state_matches_dataset(base_path, dataset_id):
        return scoped_path

    scoped_path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = scoped_path.with_suffix(f"{scoped_path.suffix}.migrating")
    temporary_path.unlink(missing_ok=True)
    try:
        with closing(sqlite3.connect(base_path)) as source, closing(sqlite3.connect(temporary_path)) as destination:
            source.backup(destination)
        if scoped_path.exists():
            temporary_path.unlink(missing_ok=True)
        else:
            temporary_path.replace(scoped_path)
    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise
    return scoped_path


class StateRepository:
    def __init__(
        self,
        path: Path,
        *,
        dataset_id: str,
        source_dir: Path,
        busy_timeout_ms: int = 5000,
    ) -> None:
        self.path = path
        self._dataset_id = dataset_id
        self._source_dir = source_dir
        self._busy_timeout_ms = busy_timeout_ms

    @contextmanager
    def _connection(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self.path, timeout=self._busy_timeout_ms / 1000)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute(f"PRAGMA busy_timeout = {self._busy_timeout_ms}")
        try:
            if write:
                connection.execute("BEGIN IMMEDIATE")
            yield connection
            if write:
                connection.commit()
        except BaseException:
            if write:
                connection.rollback()
            raise
        finally:
            connection.close()

    def initialize(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connection() as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript(SCHEMA_SQL)
            row = connection.execute("SELECT version FROM schema_version LIMIT 1").fetchone()
            if row is None:
                connection.execute("INSERT INTO schema_version(version) VALUES (?)", (SCHEMA_VERSION,))
            elif int(row["version"]) != SCHEMA_VERSION:
                raise SyncError("schema_version_unsupported", "unsupported state database version", "startup", False)
            connection.commit()

    def pragma_values(self) -> Mapping[str, int | str]:
        with self._connection() as connection:
            return {
                "journal_mode": str(connection.execute("PRAGMA journal_mode").fetchone()[0]).lower(),
                "foreign_keys": int(connection.execute("PRAGMA foreign_keys").fetchone()[0]),
                "busy_timeout": int(connection.execute("PRAGMA busy_timeout").fetchone()[0]),
            }

    def begin_scan(self) -> ScanRun:
        scan = ScanRun(scan_id=str(uuid4()), started_at=_now())
        with self._connection(write=True) as connection:
            connection.execute(
                "INSERT INTO scan_runs(scan_id, started_at) VALUES (?, ?)",
                (scan.scan_id, scan.started_at.isoformat()),
            )
        return scan

    def finish_scan(self, scan: ScanRun, result: ScanResult) -> None:
        completed_at = _now()
        error_message = "; ".join(error.message for error in result.errors) or None
        with self._connection(write=True) as connection:
            cursor = connection.execute(
                """
                UPDATE scan_runs
                SET completed_at = ?, root_accessible = ?, completed = ?, found_count = ?,
                    created_count = ?, updated_count = ?, enabled_count = ?, disabled_count = ?,
                    unchanged_count = ?, skipped_count = ?, failed_count = ?, error_message = ?
                WHERE scan_id = ?
                """,
                (
                    completed_at.isoformat(),
                    int(result.root_accessible),
                    int(result.completed),
                    len(result.snapshots),
                    scan.created_count,
                    scan.updated_count,
                    scan.enabled_count,
                    scan.disabled_count,
                    scan.unchanged_count,
                    len(result.skipped_files),
                    len(result.errors),
                    error_message,
                    scan.scan_id,
                ),
            )
            if cursor.rowcount != 1:
                raise SyncError("scan_not_found", "scan record was not found", "storage", False)

    def load_scan(self, scan_id: str) -> ScanRun | None:
        with self._connection() as connection:
            row = connection.execute("SELECT * FROM scan_runs WHERE scan_id = ?", (scan_id,)).fetchone()
        return self._scan_from_row(row) if row is not None else None

    def latest_scan(self) -> ScanRun | None:
        with self._connection() as connection:
            row = connection.execute("SELECT * FROM scan_runs ORDER BY started_at DESC LIMIT 1").fetchone()
        return self._scan_from_row(row) if row is not None else None

    def save_observations(self, scan_id: str, snapshots: Sequence[FileSnapshot]) -> None:
        with self._connection(write=True) as connection:
            for snapshot in snapshots:
                now = _now().isoformat()
                connection.execute(
                    """
                    INSERT INTO file_records (
                        path_key, relative_path, source_name, extension, sync_key,
                        observed_size, observed_mtime_ns, observed_hash, last_seen_scan_id,
                        desired_action, sync_status, first_seen_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(path_key) DO UPDATE SET
                        relative_path = excluded.relative_path,
                        source_name = excluded.source_name,
                        extension = excluded.extension,
                        observed_size = excluded.observed_size,
                        observed_mtime_ns = excluded.observed_mtime_ns,
                        observed_hash = excluded.observed_hash,
                        last_seen_scan_id = excluded.last_seen_scan_id,
                        updated_at = excluded.updated_at
                    """,
                    (
                        snapshot.path_key,
                        snapshot.relative_path,
                        snapshot.source_name,
                        snapshot.extension,
                        _sync_key(self._dataset_id, snapshot.path_key),
                        snapshot.size_bytes,
                        snapshot.mtime_ns,
                        snapshot.content_hash,
                        scan_id,
                        SyncAction.NONE.value,
                        SyncStatus.WAITING_STABLE.value if not snapshot.stable else SyncStatus.DISCOVERED.value,
                        now,
                        now,
                    ),
                )

    def save_record(self, record: SyncRecord) -> None:
        columns = ", ".join(_RECORD_COLUMNS)
        placeholders = ", ".join("?" for _ in _RECORD_COLUMNS)
        updates = ", ".join(f"{column}=excluded.{column}" for column in _RECORD_COLUMNS if column != "path_key")
        with self._connection(write=True) as connection:
            connection.execute(
                f"INSERT INTO file_records ({columns}) VALUES ({placeholders}) "
                f"ON CONFLICT(path_key) DO UPDATE SET {updates}",
                self._record_values(record),
            )

    def load_records(self) -> dict[str, SyncRecord]:
        with self._connection() as connection:
            rows = connection.execute("SELECT * FROM file_records ORDER BY path_key").fetchall()
        records = (self._record_from_row(row) for row in rows)
        return {record.path_key: record for record in records}

    def load_record(self, path_key: str) -> SyncRecord | None:
        with self._connection() as connection:
            row = connection.execute("SELECT * FROM file_records WHERE path_key = ?", (path_key,)).fetchone()
        return self._record_from_row(row) if row is not None else None

    def claim_job(self, job: SyncJob) -> bool:
        initial_status = {
            SyncAction.CREATE: SyncStatus.PREPARING,
            SyncAction.UPDATE: SyncStatus.PREPARING,
            SyncAction.ENABLE: SyncStatus.ENABLING,
            SyncAction.DISABLE: SyncStatus.DISABLING,
        }.get(job.action)
        if initial_status is None:
            return False
        with self._connection(write=True) as connection:
            cursor = connection.execute(
                """
                UPDATE file_records
                SET active_job_id = ?, desired_action = ?, sync_status = ?, pending_hash = ?,
                    retry_count = ?, next_retry_at = ?, updated_at = ?
                WHERE path_key = ? AND (active_job_id IS NULL OR active_job_id = ?)
                """,
                (
                    job.job_id,
                    job.action.value,
                    initial_status.value,
                    job.record.pending_hash,
                    job.attempt,
                    _datetime_text(job.next_retry_at),
                    _now().isoformat(),
                    job.record.path_key,
                    job.job_id,
                ),
            )
            return cursor.rowcount == 1

    def mark_submitted(self, job: SyncJob, result: DifySubmission) -> None:
        self._transition(
            job,
            (SyncStatus.PREPARING, SyncStatus.SUBMISSION_UNKNOWN),
            SyncStatus.SUBMITTING,
            dify_document_id=result.document_id,
            dify_batch_id=result.batch_id,
            remote_name=job.record.remote_name,
        )

    def mark_prepared(self, job: SyncJob, document: PreparedDocument, source_kind: SourceKind) -> None:
        self._transition(
            job,
            (SyncStatus.PREPARING,),
            SyncStatus.PREPARING,
            remote_name=document.remote_name,
            ingestion_mode=document.ingestion_mode,
            source_kind=source_kind.value,
        )

    def mark_submission_started(self, job: SyncJob) -> None:
        """Persist the ambiguous remote-write window before performing network I/O."""
        self._transition(
            job,
            (SyncStatus.PREPARING,),
            SyncStatus.SUBMISSION_UNKNOWN,
            last_error_code=None,
            last_error_message=None,
            last_error_stage=None,
        )

    def mark_submission_unknown(self, job: SyncJob, error: SyncError) -> None:
        self._transition(
            job,
            (SyncStatus.PREPARING, SyncStatus.SUBMITTING, SyncStatus.SUBMISSION_UNKNOWN),
            SyncStatus.SUBMISSION_UNKNOWN,
            last_error_code=error.code,
            last_error_message=error.message,
            last_error_stage=error.stage,
        )

    def adopt_reconciled(self, job: SyncJob, document: RemoteDocument) -> None:
        if document.indexing_status == "completed":
            target = SyncStatus.METADATA_PENDING
        elif document.batch_id is not None:
            target = SyncStatus.INDEXING
        else:
            target = SyncStatus.PREPARING
        self._transition(
            job,
            (SyncStatus.SUBMISSION_UNKNOWN,),
            target,
            dify_document_id=document.document_id,
            dify_batch_id=document.batch_id,
        )

    def mark_reconcile_missing(self, job: SyncJob) -> None:
        self._transition(job, (SyncStatus.SUBMISSION_UNKNOWN,), SyncStatus.PREPARING)

    def resume_retry(self, job: SyncJob) -> SyncStatus:
        stage = job.record.last_error_stage
        if stage == "metadata":
            target = SyncStatus.METADATA_PENDING
        elif stage == "index" and job.record.dify_batch_id is not None:
            target = SyncStatus.INDEXING
        elif stage == "status":
            target = SyncStatus.ENABLING if job.action is SyncAction.ENABLE else SyncStatus.DISABLING
        elif stage == "reconcile" or (
            stage == "submit" and job.record.last_error_code in {"connection_failed", "network_timeout", "server_error"}
        ):
            target = SyncStatus.SUBMISSION_UNKNOWN
        else:
            target = SyncStatus.PREPARING
        self._transition(
            job,
            (SyncStatus.RETRY_WAIT,),
            target,
            next_retry_at=None,
        )
        return target

    def mark_indexing(self, job: SyncJob) -> None:
        self._transition(job, (SyncStatus.SUBMITTING, SyncStatus.SUBMISSION_UNKNOWN), SyncStatus.INDEXING)

    def mark_metadata_pending(self, job: SyncJob) -> None:
        self._transition(job, (SyncStatus.INDEXING,), SyncStatus.METADATA_PENDING)

    def mark_synced(self, job: SyncJob) -> None:
        self._transition(
            job,
            (SyncStatus.METADATA_PENDING,),
            SyncStatus.SYNCED,
            synced_hash=job.record.pending_hash,
            pending_hash=None,
            desired_action=SyncAction.NONE.value,
            active_job_id=None,
            retry_count=0,
            next_retry_at=None,
            last_error_code=None,
            last_error_message=None,
            last_error_stage=None,
            last_synced_at=_now().isoformat(),
        )

    def mark_enabled(self, job: SyncJob) -> None:
        same_content = job.record.pending_hash == job.record.synced_hash
        self._transition(
            job,
            (SyncStatus.ENABLING,),
            SyncStatus.SYNCED if same_content else SyncStatus.PENDING,
            desired_action=(SyncAction.NONE if same_content else SyncAction.UPDATE).value,
            active_job_id=None,
            pending_hash=None if same_content else job.record.pending_hash,
        )

    def mark_disabled(self, job: SyncJob) -> None:
        self._transition(
            job,
            (SyncStatus.DISABLING,),
            SyncStatus.DISABLED,
            desired_action=SyncAction.NONE.value,
            active_job_id=None,
        )

    def mark_retry(self, job: SyncJob, error: SyncError) -> None:
        self._transition(
            job,
            tuple(status for status in SyncStatus if status not in {SyncStatus.SYNCED, SyncStatus.DISABLED}),
            SyncStatus.RETRY_WAIT,
            retry_count=job.attempt + 1,
            next_retry_at=_datetime_text(job.next_retry_at),
            last_error_code=error.code,
            last_error_message=error.message,
            last_error_stage=error.stage,
        )

    def mark_failed(self, job: SyncJob, error: SyncError) -> None:
        self._transition(
            job,
            tuple(status for status in SyncStatus if status not in {SyncStatus.SYNCED, SyncStatus.DISABLED}),
            SyncStatus.FAILED,
            retry_count=job.attempt,
            last_error_code=error.code,
            last_error_message=error.message,
            last_error_stage=error.stage,
            active_job_id=None,
        )

    def mark_skipped(self, job: SyncJob, reason: str) -> None:
        self._transition(
            job,
            tuple(status for status in SyncStatus if status not in {SyncStatus.SYNCED, SyncStatus.DISABLED}),
            SyncStatus.SKIPPED,
            last_error_code="skipped",
            last_error_message=reason,
            active_job_id=None,
        )

    def load_recoverable_jobs(self, *, now: datetime | None = None) -> list[SyncJob]:
        current_time = now or _now()
        placeholders = ", ".join("?" for _ in _RECOVERABLE_STATUSES)
        with self._connection() as connection:
            rows = connection.execute(
                f"""
                SELECT * FROM file_records
                WHERE sync_status IN ({placeholders})
                  AND (sync_status != ? OR next_retry_at IS NULL OR next_retry_at <= ?)
                ORDER BY updated_at, path_key
                """,
                (
                    *(status.value for status in _RECOVERABLE_STATUSES),
                    SyncStatus.RETRY_WAIT.value,
                    current_time.isoformat(),
                ),
            ).fetchall()

        jobs: list[SyncJob] = []
        for row in rows:
            record = self._record_from_row(row)
            snapshot = None
            if record.desired_action is not SyncAction.DISABLE:
                snapshot = FileSnapshot(
                    self._source_dir / record.relative_path,
                    record.relative_path,
                    record.path_key,
                    record.source_name,
                    record.extension,
                    record.observed_size or 0,
                    record.observed_mtime_ns or 0,
                    record.observed_hash,
                    True,
                )
            jobs.append(
                SyncJob(
                    job_id=record.active_job_id or f"recovery-{record.path_key}",
                    action=record.desired_action,
                    record=record,
                    snapshot=snapshot,
                    attempt=record.retry_count,
                    next_retry_at=record.next_retry_at,
                )
            )
        return jobs

    def _transition(
        self,
        job: SyncJob,
        expected: Sequence[SyncStatus],
        target: SyncStatus,
        **changes: object,
    ) -> None:
        assignments = ["sync_status = ?", "updated_at = ?"]
        values: list[object] = [target.value, _now().isoformat()]
        allowed_columns = set(_RECORD_COLUMNS) - {"path_key", "sync_status", "updated_at"}
        for column, value in changes.items():
            if column not in allowed_columns:
                raise ValueError(f"unsupported transition column: {column}")
            assignments.append(f"{column} = ?")
            values.append(value)
        status_placeholders = ", ".join("?" for _ in expected)
        values.extend((job.record.path_key, job.job_id, *(status.value for status in expected)))
        with self._connection(write=True) as connection:
            cursor = connection.execute(
                f"UPDATE file_records SET {', '.join(assignments)} "
                f"WHERE path_key = ? AND active_job_id = ? AND sync_status IN ({status_placeholders})",
                values,
            )
            if cursor.rowcount != 1:
                raise SyncError(
                    "invalid_state_transition",
                    f"cannot transition record to {target.value}",
                    "storage",
                    False,
                )

    @staticmethod
    def _record_values(record: SyncRecord) -> tuple[object, ...]:
        return (
            record.path_key,
            record.relative_path,
            record.source_name,
            record.extension,
            record.sync_key,
            record.observed_size,
            record.observed_mtime_ns,
            record.observed_hash,
            record.last_seen_scan_id,
            record.synced_hash,
            record.pending_hash,
            record.remote_name,
            record.dify_document_id,
            record.dify_batch_id,
            record.ingestion_mode,
            record.source_kind.value if record.source_kind is not None else None,
            record.desired_action.value,
            record.sync_status.value,
            record.retry_count,
            _datetime_text(record.next_retry_at),
            record.last_error_code,
            record.last_error_message,
            record.last_error_stage,
            record.first_seen_at.isoformat(),
            record.updated_at.isoformat(),
            _datetime_text(record.last_synced_at),
            record.active_job_id,
        )

    @staticmethod
    def _record_from_row(row: sqlite3.Row) -> SyncRecord:
        ingestion_mode = cast(Literal["file", "text"] | None, row["ingestion_mode"])
        return SyncRecord(
            path_key=str(row["path_key"]),
            relative_path=str(row["relative_path"]),
            source_name=str(row["source_name"]),
            extension=str(row["extension"]),
            sync_key=str(row["sync_key"]),
            observed_size=row["observed_size"],
            observed_mtime_ns=row["observed_mtime_ns"],
            observed_hash=row["observed_hash"],
            last_seen_scan_id=row["last_seen_scan_id"],
            synced_hash=row["synced_hash"],
            pending_hash=row["pending_hash"],
            remote_name=row["remote_name"],
            dify_document_id=row["dify_document_id"],
            dify_batch_id=row["dify_batch_id"],
            ingestion_mode=ingestion_mode,
            source_kind=SourceKind(row["source_kind"]) if row["source_kind"] is not None else None,
            desired_action=SyncAction(row["desired_action"]),
            sync_status=SyncStatus(row["sync_status"]),
            retry_count=int(row["retry_count"]),
            next_retry_at=_parse_datetime(row["next_retry_at"]),
            last_error_code=row["last_error_code"],
            last_error_message=row["last_error_message"],
            last_error_stage=row["last_error_stage"],
            first_seen_at=datetime.fromisoformat(row["first_seen_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
            last_synced_at=_parse_datetime(row["last_synced_at"]),
            active_job_id=row["active_job_id"],
        )

    @staticmethod
    def _scan_from_row(row: sqlite3.Row) -> ScanRun:
        return ScanRun(
            scan_id=str(row["scan_id"]),
            started_at=datetime.fromisoformat(row["started_at"]),
            completed_at=_parse_datetime(row["completed_at"]),
            root_accessible=bool(row["root_accessible"]),
            completed=bool(row["completed"]),
            found_count=int(row["found_count"]),
            created_count=int(row["created_count"]),
            updated_count=int(row["updated_count"]),
            enabled_count=int(row["enabled_count"]),
            disabled_count=int(row["disabled_count"]),
            unchanged_count=int(row["unchanged_count"]),
            skipped_count=int(row["skipped_count"]),
            failed_count=int(row["failed_count"]),
            error_message=row["error_message"],
        )


__all__ = ["StateRepository", "resolve_dataset_state_path"]
