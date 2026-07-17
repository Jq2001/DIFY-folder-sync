from __future__ import annotations

import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol, cast

from dify_folder_sync.domain.errors import SyncError

_OUTPUT_EXTENSIONS = {".doc": ".docx", ".xls": ".xlsx", ".ppt": ".pptx"}
_CONVERSION_FORMATS = {".doc": "docx", ".xls": "xlsx", ".ppt": "pptx"}


class CommandRunner(Protocol):
    def __call__(
        self,
        args: Sequence[str],
        *,
        capture_output: bool,
        text: bool,
        timeout: int,
        check: bool,
    ) -> subprocess.CompletedProcess[str]: ...


class OfficeConverter:
    def __init__(
        self,
        *,
        binary: str = "libreoffice",
        timeout_seconds: int = 120,
        runner: CommandRunner | None = None,
    ) -> None:
        self._binary = binary
        self._timeout_seconds = timeout_seconds
        self._runner = runner or cast(CommandRunner, subprocess.run)

    def convert(self, source: Path, workspace: Path) -> Path:
        extension = source.suffix.casefold()
        output_extension = _OUTPUT_EXTENSIONS.get(extension)
        conversion_format = _CONVERSION_FORMATS.get(extension)
        if output_extension is None or conversion_format is None:
            raise SyncError("unsupported_format", "legacy Office format is not supported", "prepare", False)
        return self._convert(source, workspace, conversion_format, output_extension)

    def convert_to_pdf(self, source: Path, workspace: Path) -> Path:
        if source.suffix.casefold() not in {".ppt", ".pptx"}:
            raise SyncError("unsupported_format", "presentation format is not supported", "prepare", False)
        return self._convert(source, workspace, "pdf", ".pdf")

    def _convert(self, source: Path, workspace: Path, conversion_format: str, output_extension: str) -> Path:
        workspace.mkdir(parents=True, exist_ok=True)
        profile_uri = (workspace / ".libreoffice-profile").resolve(strict=False).as_uri()
        command = [
            self._binary,
            f"-env:UserInstallation={profile_uri}",
            "--headless",
            "--convert-to",
            conversion_format,
            "--outdir",
            str(workspace),
            str(source),
        ]
        try:
            result = self._runner(
                command,
                capture_output=True,
                text=True,
                timeout=self._timeout_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired as error:
            raise SyncError("office_timeout", "Office conversion timed out", "prepare", True) from error
        except OSError as error:
            raise SyncError("office_unavailable", "Office converter could not be started", "prepare", True) from error
        if result.returncode != 0:
            raise SyncError("corrupted_file", "Office conversion rejected the source document", "prepare", False)
        output = workspace / f"{source.stem}{output_extension}"
        if not output.is_file() or output.stat().st_size == 0:
            raise SyncError("office_output_missing", "Office conversion produced no usable output", "prepare", False)
        return output


__all__ = ["CommandRunner", "OfficeConverter"]
