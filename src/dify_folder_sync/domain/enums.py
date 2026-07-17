from __future__ import annotations

from enum import StrEnum


class SyncAction(StrEnum):
    NONE = "none"
    CREATE = "create"
    UPDATE = "update"
    ENABLE = "enable"
    DISABLE = "disable"


class SyncStatus(StrEnum):
    DISCOVERED = "discovered"
    WAITING_STABLE = "waiting_stable"
    PENDING = "pending"
    PREPARING = "preparing"
    SUBMITTING = "submitting"
    SUBMISSION_UNKNOWN = "submission_unknown"
    INDEXING = "indexing"
    METADATA_PENDING = "metadata_pending"
    SYNCED = "synced"
    ENABLING = "enabling"
    DISABLING = "disabling"
    DISABLED = "disabled"
    RETRY_WAIT = "retry_wait"
    FAILED = "failed"
    SKIPPED = "skipped"


class SourceKind(StrEnum):
    DIRECT = "direct"
    LEGACY_CONVERTED = "legacy_converted"
    OCR = "ocr"
