from __future__ import annotations

import re
import shutil
from pathlib import Path

_JOB_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_DIRECTORY_PREFIX = ".dify-folder-sync-"
_MARKER_NAME = ".managed-workspace"


class TemporaryWorkspace:
    def __init__(self, root: Path) -> None:
        self.root = root

    def create_for_job(self, job_id: str) -> Path:
        target = self._target(job_id)
        self.root.mkdir(parents=True, exist_ok=True)
        if target.exists():
            self._remove_managed(target)
        target.mkdir()
        (target / _MARKER_NAME).touch(exist_ok=False)
        return target

    def cleanup(self, job_id: str) -> None:
        target = self._target(job_id)
        if target.exists():
            self._remove_managed(target)

    def cleanup_orphans(self) -> None:
        if not self.root.is_dir():
            return
        for candidate in self.root.iterdir():
            if (
                candidate.is_dir()
                and candidate.name.startswith(_DIRECTORY_PREFIX)
                and (candidate / _MARKER_NAME).is_file()
            ):
                self._remove_managed(candidate)

    def _target(self, job_id: str) -> Path:
        if not _JOB_ID_PATTERN.fullmatch(job_id) or ".." in job_id:
            raise ValueError("job_id contains unsafe characters")
        root = self.root.resolve(strict=False)
        target = (root / f"{_DIRECTORY_PREFIX}{job_id}").resolve(strict=False)
        if target.parent != root:
            raise ValueError("managed workspace must remain inside the configured root")
        return target

    def _remove_managed(self, target: Path) -> None:
        root = self.root.resolve(strict=False)
        resolved = target.resolve(strict=False)
        if resolved.parent != root or not resolved.name.startswith(_DIRECTORY_PREFIX):
            raise ValueError("refusing to remove an unmanaged path")
        if not (resolved / _MARKER_NAME).is_file():
            raise ValueError("refusing to remove a directory without a managed marker")
        shutil.rmtree(resolved)


__all__ = ["TemporaryWorkspace"]
