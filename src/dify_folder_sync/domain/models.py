from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Literal

from dify_folder_sync.domain.enums import SourceKind, SyncAction, SyncStatus
from dify_folder_sync.domain.errors import SyncError


def _immutable_mapping[ValueT](values: Mapping[str, ValueT]) -> Mapping[str, ValueT]:
    return MappingProxyType(dict(values))


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class FileSnapshot:
    absolute_path: Path
    relative_path: str
    path_key: str
    source_name: str
    extension: str
    size_bytes: int
    mtime_ns: int
    content_hash: str | None = None
    stable: bool = True
    skip_reason: str | None = None


@dataclass(frozen=True, slots=True)
class SyncRecord:
    path_key: str
    relative_path: str
    source_name: str
    extension: str
    sync_key: str
    observed_size: int | None = None
    observed_mtime_ns: int | None = None
    observed_hash: str | None = None
    last_seen_scan_id: str | None = None
    synced_hash: str | None = None
    pending_hash: str | None = None
    remote_name: str | None = None
    dify_document_id: str | None = None
    dify_batch_id: str | None = None
    ingestion_mode: Literal["file", "text"] | None = None
    source_kind: SourceKind | None = None
    desired_action: SyncAction = SyncAction.NONE
    sync_status: SyncStatus = SyncStatus.DISCOVERED
    retry_count: int = 0
    next_retry_at: datetime | None = None
    last_error_code: str | None = None
    last_error_message: str | None = None
    last_error_stage: str | None = None
    first_seen_at: datetime = field(default_factory=_utc_now)
    updated_at: datetime = field(default_factory=_utc_now)
    last_synced_at: datetime | None = None
    active_job_id: str | None = None


@dataclass(frozen=True, slots=True)
class ScanRun:
    scan_id: str
    started_at: datetime
    completed_at: datetime | None = None
    root_accessible: bool = False
    completed: bool = False
    found_count: int = 0
    created_count: int = 0
    updated_count: int = 0
    enabled_count: int = 0
    disabled_count: int = 0
    unchanged_count: int = 0
    skipped_count: int = 0
    failed_count: int = 0
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class SyncJob:
    job_id: str
    action: SyncAction
    record: SyncRecord
    snapshot: FileSnapshot | None = None
    attempt: int = 0
    next_retry_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class PreparedDocument:
    job_id: str
    ingestion_mode: Literal["file", "text"]
    remote_name: str
    upload_path: Path | None = None
    text_content: str | None = None
    metadata: Mapping[str, str] = field(default_factory=dict)
    temp_paths: tuple[Path, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "metadata", _immutable_mapping(self.metadata))
        object.__setattr__(self, "temp_paths", tuple(self.temp_paths))


@dataclass(frozen=True, slots=True)
class DifySubmission:
    document_id: str
    batch_id: str
    operation: SyncAction
    initial_status: str | None = None


@dataclass(frozen=True, slots=True)
class ScanResult:
    scan_id: str
    snapshots: tuple[FileSnapshot, ...]
    skipped_files: tuple[FileSnapshot, ...]
    errors: tuple[SyncError, ...]
    root_accessible: bool
    completed: bool

    def __post_init__(self) -> None:
        object.__setattr__(self, "snapshots", tuple(self.snapshots))
        object.__setattr__(self, "skipped_files", tuple(self.skipped_files))
        object.__setattr__(self, "errors", tuple(self.errors))


@dataclass(frozen=True, slots=True)
class SyncPlan:
    jobs: tuple[SyncJob, ...]
    unchanged_count: int
    skipped_count: int
    deletion_allowed: bool

    def __post_init__(self) -> None:
        object.__setattr__(self, "jobs", tuple(self.jobs))


@dataclass(frozen=True, slots=True)
class ScanSummary:
    scan_id: str
    started_at: datetime
    completed_at: datetime
    counts: Mapping[str, int]
    status: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "counts", _immutable_mapping(self.counts))


@dataclass(frozen=True, slots=True)
class IndexResult:
    document_id: str
    batch_id: str
    status: str
    completed_segments: int
    total_segments: int
    error: SyncError | None = None


@dataclass(frozen=True, slots=True)
class RemoteDocument:
    document_id: str
    name: str
    enabled: bool
    indexing_status: str | None = None
    batch_id: str | None = None
    metadata: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "metadata", _immutable_mapping(self.metadata))


@dataclass(frozen=True, slots=True)
class SyncOutcome:
    job_id: str
    action: SyncAction
    final_status: SyncStatus
    attempts: int
    error: SyncError | None = None


type MetadataFieldMap = Mapping[str, str]
