from __future__ import annotations

import re

_AUTHORIZATION_PATTERN = re.compile(r"(?i)(authorization\s*[:=]\s*)(?:bearer\s+)?[^\s,;]+")
_BEARER_PATTERN = re.compile(r"(?i)\bbearer\s+[^\s,;]+")
_API_KEY_PATTERN = re.compile(r"(?i)(api[_ -]?key\s*[:=]\s*)[^\s,;]+")


def redact_error_message(message: str) -> str:
    redacted = _AUTHORIZATION_PATTERN.sub(r"\1[REDACTED]", message)
    redacted = _BEARER_PATTERN.sub("Bearer [REDACTED]", redacted)
    return _API_KEY_PATTERN.sub(r"\1[REDACTED]", redacted)


class SyncError(Exception):
    """A classified, safely printable synchronization failure."""

    __slots__ = ("code", "http_status", "message", "retryable", "stage")

    def __init__(
        self,
        code: str,
        message: str,
        stage: str,
        retryable: bool,
        http_status: int | None = None,
    ) -> None:
        self.code = code
        self.message = redact_error_message(message)
        self.stage = stage
        self.retryable = retryable
        self.http_status = http_status
        super().__init__(self.message)

    def __str__(self) -> str:
        return f"{self.code} at {self.stage}: {self.message}"

    def __repr__(self) -> str:
        return (
            "SyncError("
            f"code={self.code!r}, message={self.message!r}, stage={self.stage!r}, "
            f"retryable={self.retryable!r}, http_status={self.http_status!r})"
        )
