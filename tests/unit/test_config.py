from __future__ import annotations

import json
import logging
from io import StringIO
from pathlib import Path

import pytest
from pydantic import ValidationError

from dify_folder_sync.config import DEFAULT_ALLOWED_EXTENSIONS, SyncConfig


@pytest.fixture
def required_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    source = tmp_path / "source"
    monkeypatch.setenv("SOURCE_DIR", str(source))
    monkeypatch.setenv("DIFY_BASE_URL", "https://dify.example.test")
    monkeypatch.setenv("DIFY_DATASET_ID", "dataset-1")
    monkeypatch.setenv("DIFY_API_KEY", "df-secret-value")
    return source


def test_config_defaults(required_environment: Path) -> None:
    config = SyncConfig()

    assert config.source_dir == required_environment
    assert config.dify_base_url == "https://dify.example.test/v1"
    assert config.scan_interval_seconds == 300
    assert config.max_file_size_bytes == 100 * 1024 * 1024
    assert config.allowed_extensions == DEFAULT_ALLOWED_EXTENSIONS
    assert config.stability_check_seconds == 5
    assert (config.sync_workers, config.ocr_workers) == (2, 1)
    assert config.ocr_language == "ch"
    assert (config.index_poll_seconds, config.index_timeout_seconds) == (5, 1800)
    assert config.max_retries == 3
    assert config.sqlite_path == Path("/app/data/sync.db")
    assert config.temp_dir == Path("/app/work")
    assert config.verify_tls is True
    assert config.log_level == "INFO"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("dify_base_url", "ftp://example.test"),
        ("scan_interval_seconds", 0),
        ("sync_workers", 0),
        ("ocr_workers", -1),
        ("allowed_extensions", ["."]),
    ],
)
def test_config_validation_rejects_invalid_boundaries(
    required_environment: Path,
    field: str,
    value: object,
) -> None:
    with pytest.raises(ValidationError):
        SyncConfig(**{field: value})  # type: ignore[arg-type]


def test_config_validation_requires_all_external_identifiers(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("SOURCE_DIR", "DIFY_BASE_URL", "DIFY_DATASET_ID", "DIFY_API_KEY"):
        monkeypatch.delenv(name, raising=False)

    with pytest.raises(ValidationError):
        SyncConfig()


@pytest.mark.parametrize("writable_path", ["temp", "sqlite"])
def test_config_validation_rejects_writable_paths_inside_source(
    required_environment: Path,
    writable_path: str,
) -> None:
    values: dict[str, object]
    if writable_path == "temp":
        values = {"temp_dir": required_environment / "work"}
    else:
        values = {"sqlite_path": required_environment / "data" / "sync.db"}

    with pytest.raises(ValidationError, match="source directory"):
        SyncConfig(**values)  # type: ignore[arg-type]


def test_config_secret_is_masked_in_text_and_repr(required_environment: Path) -> None:
    config = SyncConfig()

    assert "df-secret-value" not in str(config)
    assert "df-secret-value" not in repr(config)
    assert config.dify_api_key.get_secret_value() == "df-secret-value"


def test_allowed_extensions_are_normalized(required_environment: Path) -> None:
    config = SyncConfig(allowed_extensions={"PDF", ".Txt"})

    assert config.allowed_extensions == frozenset({".pdf", ".txt"})


def test_structured_logging_redacts_nested_secrets_and_preserves_context() -> None:
    from dify_folder_sync.logging import configure_logging, log_event

    secret = "df-secret-value"
    stream = StringIO()
    logger = configure_logging(level="INFO", stream=stream)

    log_event(
        logger,
        logging.INFO,
        "sync_stage",
        scan_id="scan-1",
        job_id="job-1",
        path="reports/a.pdf",
        stage="submit",
        authorization=f"Bearer {secret}",
        payload={"api_key": secret, "safe": "value"},
    )

    entry = json.loads(stream.getvalue())
    assert entry["event"] == "sync_stage"
    assert entry["scan_id"] == "scan-1"
    assert entry["job_id"] == "job-1"
    assert entry["path"] == "reports/a.pdf"
    assert entry["stage"] == "submit"
    assert entry["payload"]["safe"] == "value"
    assert secret not in stream.getvalue()
    assert entry["authorization"] == "[REDACTED]"
    assert entry["payload"]["api_key"] == "[REDACTED]"
