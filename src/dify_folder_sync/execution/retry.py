from __future__ import annotations

from dataclasses import dataclass

from dify_folder_sync.domain.errors import SyncError

DEFAULT_RETRY_DELAYS = (5, 30, 120)
_TRANSIENT_CODES = frozenset(
    {
        "connection_failed",
        "index_failed",
        "metadata_failed",
        "network_timeout",
        "ocr_unavailable",
        "rate_limited",
        "server_error",
        "status_update_failed",
    }
)


@dataclass(frozen=True, slots=True)
class RetryDecision:
    should_retry: bool
    delay_seconds: int | None
    next_attempt: int
    resume_stage: str


class RetryPolicy:
    def __init__(self, *, max_retries: int = 3, delays: tuple[int, ...] = DEFAULT_RETRY_DELAYS) -> None:
        if max_retries < 0 or len(delays) < max_retries or any(delay < 0 for delay in delays):
            raise ValueError("retry configuration is invalid")
        self._max_retries = max_retries
        self._delays = delays

    def decide(self, error: SyncError, attempt: int) -> RetryDecision:
        should_retry = error.retryable and attempt < self._max_retries
        return RetryDecision(
            should_retry=should_retry,
            delay_seconds=self._delays[attempt] if should_retry else None,
            next_attempt=attempt + 1 if should_retry else attempt,
            resume_stage=error.stage,
        )


def classify_error(
    code: str,
    message: str,
    *,
    stage: str,
    http_status: int | None = None,
) -> SyncError:
    retryable_status = http_status == 429 or (http_status is not None and 500 <= http_status <= 599)
    retryable = retryable_status or code in _TRANSIENT_CODES
    return SyncError(code, message, stage, retryable, http_status)


__all__ = ["DEFAULT_RETRY_DELAYS", "RetryDecision", "RetryPolicy", "classify_error"]
