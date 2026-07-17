from __future__ import annotations

import hashlib
from pathlib import Path
from typing import BinaryIO

from dify_folder_sync.domain.errors import SyncError

DEFAULT_HASH_CHUNK_SIZE = 1024 * 1024


def sha256_stream(stream: BinaryIO, *, chunk_size: int = DEFAULT_HASH_CHUNK_SIZE) -> str:
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    digest = hashlib.sha256()
    while chunk := stream.read(chunk_size):
        digest.update(chunk)
    return digest.hexdigest()


def sha256_file(path: Path, *, chunk_size: int = DEFAULT_HASH_CHUNK_SIZE) -> str:
    try:
        with path.open("rb") as stream:
            return sha256_stream(stream, chunk_size=chunk_size)
    except OSError as error:
        raise SyncError(
            code="file_read_failed",
            message=f"could not read source file ({type(error).__name__})",
            stage="scan",
            retryable=True,
        ) from error


__all__ = ["DEFAULT_HASH_CHUNK_SIZE", "sha256_file", "sha256_stream"]
