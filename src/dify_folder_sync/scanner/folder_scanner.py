from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from pathlib import Path, PurePosixPath

from dify_folder_sync.config import SyncConfig
from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import FileSnapshot, ScanResult, SyncRecord
from dify_folder_sync.scanner.hashing import sha256_file
from dify_folder_sync.scanner.stability import is_file_stable

_TEMP_SUFFIXES = frozenset({".crdownload", ".part", ".swp", ".tmp"})

type HashFile = Callable[[Path], str]
type StabilityCheck = Callable[[Path, float], bool]
type KnownRecordProvider = Callable[[], Mapping[str, SyncRecord]]


def normalize_path_key(relative_path: str) -> str:
    normalized = PurePosixPath(relative_path.replace("\\", "/")).as_posix()
    return normalized.casefold() if os.name == "nt" else normalized


def _is_temporary_file(name: str) -> bool:
    lowered = name.casefold()
    return lowered.startswith("~$") or any(lowered.endswith(suffix) for suffix in _TEMP_SUFFIXES)


class FolderScanner:
    def __init__(
        self,
        config: SyncConfig,
        *,
        known_records: KnownRecordProvider | None = None,
        hash_file: HashFile = sha256_file,
        stability_check: StabilityCheck = is_file_stable,
    ) -> None:
        self._config = config
        self._known_records = known_records or (lambda: {})
        self._hash_file = hash_file
        self._stability_check = stability_check

    def scan(self, scan_id: str) -> ScanResult:
        root = self._config.source_dir.resolve(strict=False)
        if not root.is_dir():
            error = SyncError("root_unavailable", "source root is unavailable", "scan", True)
            return ScanResult(scan_id, (), (), (error,), root_accessible=False, completed=False)

        snapshots: list[FileSnapshot] = []
        skipped: list[FileSnapshot] = []
        errors: list[SyncError] = []
        records = self._known_records()
        completed = self._scan_directory(root, root, records, snapshots, skipped, errors)
        snapshots.sort(key=lambda item: item.path_key)
        skipped.sort(key=lambda item: item.path_key)
        return ScanResult(scan_id, tuple(snapshots), tuple(skipped), tuple(errors), True, completed)

    def _scan_directory(
        self,
        root: Path,
        directory: Path,
        records: Mapping[str, SyncRecord],
        snapshots: list[FileSnapshot],
        skipped: list[FileSnapshot],
        errors: list[SyncError],
    ) -> bool:
        completed = True
        try:
            with os.scandir(directory) as entries:
                ordered_entries = sorted(entries, key=lambda entry: entry.name.casefold())
        except OSError as error:
            errors.append(
                SyncError(
                    "directory_read_failed",
                    f"directory traversal failed ({type(error).__name__})",
                    "scan",
                    True,
                )
            )
            return False

        for entry in ordered_entries:
            try:
                if entry.is_symlink():
                    continue
                path = Path(entry.path)
                if entry.is_dir(follow_symlinks=False):
                    if not self._scan_directory(root, path, records, snapshots, skipped, errors):
                        completed = False
                elif entry.is_file(follow_symlinks=False):
                    self._inspect_file(root, path, records, snapshots, skipped, errors)
            except OSError as error:
                completed = False
                errors.append(
                    SyncError(
                        "file_inspection_failed",
                        f"file inspection failed ({type(error).__name__})",
                        "scan",
                        True,
                    )
                )
        return completed

    def _inspect_file(
        self,
        root: Path,
        path: Path,
        records: Mapping[str, SyncRecord],
        snapshots: list[FileSnapshot],
        skipped: list[FileSnapshot],
        errors: list[SyncError],
    ) -> None:
        relative_path = path.relative_to(root).as_posix()
        path_key = normalize_path_key(relative_path)
        extension = path.suffix.casefold()
        try:
            stat = path.stat()
        except OSError as error:
            errors.append(
                SyncError(
                    "file_stat_failed",
                    f"could not inspect source file ({type(error).__name__})",
                    "scan",
                    True,
                )
            )
            return

        skip_reason: str | None = None
        if _is_temporary_file(path.name):
            skip_reason = "temporary_file"
        elif extension not in self._config.allowed_extensions:
            skip_reason = "extension_not_enabled"
        elif stat.st_size > self._config.max_file_size_bytes:
            skip_reason = "file_too_large"

        if skip_reason is not None:
            skipped.append(
                FileSnapshot(
                    path,
                    relative_path,
                    path_key,
                    path.name,
                    extension,
                    stat.st_size,
                    stat.st_mtime_ns,
                    stable=True,
                    skip_reason=skip_reason,
                )
            )
            return

        record = records.get(path_key)
        attributes_unchanged = (
            record is not None
            and record.observed_size == stat.st_size
            and record.observed_mtime_ns == stat.st_mtime_ns
            and record.observed_hash is not None
        )
        if attributes_unchanged:
            assert record is not None
            content_hash = record.observed_hash
            stable = True
        else:
            stable = self._stability_check(path, self._config.stability_check_seconds)
            content_hash = None
            if stable:
                try:
                    refreshed = path.stat()
                    content_hash = self._hash_file(path)
                    stat = refreshed
                except SyncError as error:
                    errors.append(error)
                    stable = False
                except OSError as error:
                    errors.append(
                        SyncError(
                            "file_read_failed",
                            f"could not read source file ({type(error).__name__})",
                            "scan",
                            True,
                        )
                    )
                    stable = False

        snapshots.append(
            FileSnapshot(
                path,
                relative_path,
                path_key,
                path.name,
                extension,
                stat.st_size,
                stat.st_mtime_ns,
                content_hash,
                stable,
            )
        )


__all__ = ["FolderScanner", "normalize_path_key"]
