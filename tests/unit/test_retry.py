from __future__ import annotations

import pytest

from dify_folder_sync.domain.enums import SourceKind, SyncAction, SyncStatus
from dify_folder_sync.domain.errors import SyncError


def test_enum_values_match_the_approved_state_machine() -> None:
    assert {item.value for item in SyncAction} == {"none", "create", "update", "enable", "disable"}
    assert {item.value for item in SourceKind} == {"direct", "legacy_converted", "ocr"}
    assert {item.value for item in SyncStatus} == {
        "discovered",
        "waiting_stable",
        "pending",
        "preparing",
        "submitting",
        "submission_unknown",
        "indexing",
        "metadata_pending",
        "synced",
        "enabling",
        "disabling",
        "disabled",
        "retry_wait",
        "failed",
        "skipped",
    }


def test_sync_error_exposes_typed_fields_and_safe_text() -> None:
    secret = "df-secret-value"
    error = SyncError(
        code="http_timeout",
        message=f"request failed with Authorization: Bearer {secret}",
        stage="submit",
        retryable=True,
        http_status=503,
    )

    assert error.code == "http_timeout"
    assert error.stage == "submit"
    assert error.retryable is True
    assert error.http_status == 503
    assert secret not in str(error)
    assert secret not in repr(error)


def test_result_models_keep_error_and_hash_state_explicit() -> None:
    from dify_folder_sync.domain.models import IndexResult, SyncOutcome

    error = SyncError("index_failed", "index failed", "index", True)
    index = IndexResult("doc-1", "batch-1", "error", 1, 2, error)
    outcome = SyncOutcome("job-1", SyncAction.UPDATE, SyncStatus.RETRY_WAIT, 2, error)

    assert index.error is error
    assert outcome.error is error
    assert outcome.attempts == 2


def test_retry_delays_are_bounded_and_resume_the_failed_stage() -> None:
    from dify_folder_sync.execution.retry import RetryPolicy

    policy = RetryPolicy()
    error = SyncError("network_timeout", "temporary", "metadata", True)

    decisions = [policy.decide(error, attempt) for attempt in range(4)]

    assert [decision.delay_seconds for decision in decisions] == [5, 30, 120, None]
    assert [decision.should_retry for decision in decisions] == [True, True, True, False]
    assert all(decision.resume_stage == "metadata" for decision in decisions)


@pytest.mark.parametrize(
    ("code", "status", "retryable"),
    [
        ("network_timeout", None, True),
        ("rate_limited", 429, True),
        ("server_error", 503, True),
        ("index_failed", None, True),
        ("ocr_unavailable", None, True),
        ("metadata_failed", None, True),
        ("status_update_failed", None, True),
        ("unauthorized", 401, False),
        ("forbidden", 403, False),
        ("dataset_not_found", 404, False),
        ("encrypted_file", None, False),
        ("corrupted_file", None, False),
        ("file_too_large", None, False),
        ("unsupported_format", None, False),
    ],
)
def test_classify_error_marks_only_transient_failures_retryable(code: str, status: int | None, retryable: bool) -> None:
    from dify_folder_sync.execution.retry import classify_error

    error = classify_error(code, "failure", stage="prepare", http_status=status)

    assert error.retryable is retryable
    assert error.stage == "prepare"
    assert error.http_status == status
