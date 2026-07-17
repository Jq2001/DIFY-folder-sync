from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path

import pytest

from dify_folder_sync.config import SyncConfig
from dify_folder_sync.domain.models import SyncRecord


def _config(source_dir: Path, **changes: object) -> SyncConfig:
    values: dict[str, object] = {
        "source_dir": source_dir,
        "dify_base_url": "https://dify.example.test/v1",
        "dify_dataset_id": "dataset",
        "dify_api_key": "secret",
        "sqlite_path": source_dir.parent / "data" / "sync.db",
        "temp_dir": source_dir.parent / "work",
        "stability_check_seconds": 0,
    }
    values.update(changes)
    return SyncConfig(**values)  # type: ignore[arg-type]


class GuardedStream(BytesIO):
    def read(self, size: int = -1) -> bytes:
        assert 0 < size <= 4
        return super().read(size)


@pytest.mark.parametrize("content", [b"", b"known content"])
def test_hash_matches_sha256(content: bytes) -> None:
    from dify_folder_sync.scanner.hashing import sha256_stream

    assert sha256_stream(GuardedStream(content), chunk_size=4) == hashlib.sha256(content).hexdigest()


def test_hash_read_error_is_classified() -> None:
    from dify_folder_sync.domain.errors import SyncError
    from dify_folder_sync.scanner.hashing import sha256_file

    with pytest.raises(SyncError) as caught:
        sha256_file(Path("missing.txt"))

    assert caught.value.stage == "scan"
    assert caught.value.code == "file_read_failed"


def test_stability_compares_only_file_attributes(tmp_path: Path) -> None:
    from dify_folder_sync.scanner.stability import is_file_stable

    path = tmp_path / "stable.txt"
    path.write_text("stable", encoding="utf-8")

    assert is_file_stable(path, wait_seconds=0, sleep=lambda _: None) is True

    def mutate(_: float) -> None:
        path.write_text("changed", encoding="utf-8")

    assert is_file_stable(path, wait_seconds=1, sleep=mutate) is False
    path.unlink()
    assert is_file_stable(path, wait_seconds=0, sleep=lambda _: None) is False


def test_scanner_filters_paths_extensions_sizes_and_temporary_files(tmp_path: Path) -> None:
    from dify_folder_sync.scanner.folder_scanner import FolderScanner

    source = tmp_path / "source"
    (source / "A").mkdir(parents=True)
    (source / "B").mkdir()
    (source / "A" / "Report.TXT").write_text("one", encoding="utf-8")
    (source / "B" / "Report.TXT").write_text("two", encoding="utf-8")
    (source / "ignored.exe").write_bytes(b"x")
    (source / "too-big.md").write_bytes(b"12345")
    (source / "~$draft.docx").write_bytes(b"temp")

    result = FolderScanner(_config(source, max_file_size_bytes=4)).scan("scan-1")

    assert result.root_accessible is True
    assert result.completed is True
    assert {item.relative_path for item in result.snapshots} == {"A/Report.TXT", "B/Report.TXT"}
    assert len({item.path_key for item in result.snapshots}) == 2
    assert {item.skip_reason for item in result.skipped_files} == {
        "extension_not_enabled",
        "file_too_large",
        "temporary_file",
    }


def test_scanner_reuses_hash_when_known_attributes_are_unchanged(tmp_path: Path) -> None:
    from dify_folder_sync.scanner.folder_scanner import FolderScanner, normalize_path_key

    source = tmp_path / "source"
    source.mkdir()
    path = source / "known.txt"
    path.write_text("known", encoding="utf-8")
    stat = path.stat()
    path_key = normalize_path_key("known.txt")
    now = datetime.now(UTC)
    record = SyncRecord(
        path_key,
        "known.txt",
        "known.txt",
        ".txt",
        "sync",
        observed_size=stat.st_size,
        observed_mtime_ns=stat.st_mtime_ns,
        observed_hash="cached-hash",
        first_seen_at=now,
        updated_at=now,
    )
    hash_calls: list[Path] = []

    result = FolderScanner(
        _config(source),
        known_records=lambda: {path_key: record},
        hash_file=lambda candidate: hash_calls.append(candidate) or "new-hash",
    ).scan("scan-2")

    assert result.snapshots[0].content_hash == "cached-hash"
    assert hash_calls == []


def test_scanner_hashes_changed_files_and_marks_unstable_files(tmp_path: Path) -> None:
    from dify_folder_sync.scanner.folder_scanner import FolderScanner

    source = tmp_path / "source"
    source.mkdir()
    changed = source / "changed.txt"
    changed.write_text("changed", encoding="utf-8")

    stable = FolderScanner(_config(source), hash_file=lambda _: "fresh-hash").scan("scan-stable")
    unstable = FolderScanner(_config(source), stability_check=lambda _path, _seconds: False).scan("scan-unstable")

    assert stable.snapshots[0].content_hash == "fresh-hash"
    assert stable.snapshots[0].stable is True
    assert unstable.snapshots[0].content_hash is None
    assert unstable.snapshots[0].stable is False


def test_inaccessible_root_never_looks_like_a_complete_empty_scan(tmp_path: Path) -> None:
    from dify_folder_sync.scanner.folder_scanner import FolderScanner

    result = FolderScanner(_config(tmp_path / "missing")).scan("scan-missing")

    assert result.root_accessible is False
    assert result.completed is False
    assert result.snapshots == ()
    assert result.errors[0].code == "root_unavailable"
