from __future__ import annotations

import logging
from pathlib import Path
from typing import Annotated, Literal, Self
from urllib.parse import urlsplit, urlunsplit

from pydantic import AliasChoices, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

DEFAULT_ALLOWED_EXTENSIONS = frozenset(
    {
        ".pdf",
        ".doc",
        ".docx",
        ".xls",
        ".xlsx",
        ".ppt",
        ".pptx",
        ".txt",
        ".md",
        ".csv",
        ".png",
        ".jpg",
        ".jpeg",
        ".tiff",
    }
)


def _paths_overlap(left: Path, right: Path) -> bool:
    normalized_left = left.resolve(strict=False)
    normalized_right = right.resolve(strict=False)
    return (
        normalized_left == normalized_right
        or normalized_left in normalized_right.parents
        or normalized_right in normalized_left.parents
    )


class SyncConfig(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="",
        case_sensitive=False,
        extra="ignore",
        populate_by_name=True,
    )

    source_dir: Path
    dify_base_url: str
    dify_dataset_id: str = Field(min_length=1)
    dify_api_key: SecretStr
    scan_interval_seconds: int = Field(default=300, gt=0)
    max_file_size_bytes: int = Field(default=100 * 1024 * 1024, gt=0)
    max_file_size_mb: int | None = Field(default=None, gt=0, exclude=True, repr=False)
    allowed_extensions: Annotated[frozenset[str], NoDecode] = DEFAULT_ALLOWED_EXTENSIONS
    stability_check_seconds: int = Field(default=5, ge=0)
    sync_workers: int = Field(default=2, gt=0)
    ocr_workers: int = Field(default=1, gt=0)
    ocr_language: str = Field(
        default="ch",
        min_length=1,
        validation_alias=AliasChoices("ocr_language", "OCR_LANGUAGE", "OCR_LANG"),
    )
    index_poll_seconds: int = Field(default=5, gt=0)
    index_timeout_seconds: int = Field(default=1800, gt=0)
    max_retries: Literal[3] = 3
    sqlite_path: Path = Path("/app/data/sync.db")
    temp_dir: Path = Path("/app/work")
    verify_tls: bool = True
    log_level: str = "INFO"

    @field_validator("dify_base_url")
    @classmethod
    def normalize_dify_base_url(cls, value: str) -> str:
        parsed = urlsplit(value.strip())
        if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.query or parsed.fragment:
            raise ValueError("DIFY_BASE_URL must be an HTTP(S) URL")
        path = parsed.path.rstrip("/")
        if path in {"", "/v1"}:
            path = "/v1"
        else:
            raise ValueError("DIFY_BASE_URL must point to the /v1 API root")
        return urlunsplit((parsed.scheme, parsed.netloc, path, "", ""))

    @field_validator("allowed_extensions", mode="before")
    @classmethod
    def normalize_extensions(cls, value: object) -> object:
        raw_values: object = value
        if isinstance(value, str):
            raw_values = tuple(item.strip() for item in value.split(",") if item.strip())
        if not isinstance(raw_values, (set, frozenset, list, tuple)):
            raise ValueError("allowed extensions must be a collection")
        normalized: set[str] = set()
        for item in raw_values:
            if not isinstance(item, str):
                raise ValueError("each extension must be text")
            extension = item.strip().lower()
            if not extension.startswith("."):
                extension = f".{extension}"
            if len(extension) < 2 or "/" in extension or "\\" in extension or extension.count(".") != 1:
                raise ValueError("each extension must be a simple file suffix")
            normalized.add(extension)
        if not normalized:
            raise ValueError("at least one extension must be enabled")
        return frozenset(normalized)

    @field_validator("log_level")
    @classmethod
    def normalize_log_level(cls, value: str) -> str:
        normalized = value.upper()
        if normalized not in logging.getLevelNamesMapping():
            raise ValueError("unknown log level")
        return normalized

    @model_validator(mode="after")
    def validate_paths_and_size(self) -> Self:
        if self.max_file_size_mb is not None:
            self.max_file_size_bytes = self.max_file_size_mb * 1024 * 1024

        sqlite_directory = self.sqlite_path.parent
        if _paths_overlap(self.source_dir, self.temp_dir) or _paths_overlap(self.source_dir, sqlite_directory):
            raise ValueError("source directory must not overlap writable data or temporary directories")
        return self


__all__ = ["DEFAULT_ALLOWED_EXTENSIONS", "SyncConfig"]
