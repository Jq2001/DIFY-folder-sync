from __future__ import annotations

from pathlib import Path

from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import PreparedDocument, SyncJob
from dify_folder_sync.processing.ocr import OCRAdapter
from dify_folder_sync.processing.office_converter import OfficeConverter
from dify_folder_sync.processing.pdf_inspector import PDFInspector
from dify_folder_sync.processing.temp_workspace import TemporaryWorkspace

_DIRECT_EXTENSIONS = frozenset({".docx", ".xlsx", ".txt", ".md", ".csv"})
_LEGACY_EXTENSIONS = frozenset({".doc", ".xls", ".ppt"})
_PRESENTATION_EXTENSIONS = frozenset({".ppt", ".pptx"})
_MAX_REMOTE_NAME_LENGTH = 255
_IMAGE_EXTENSIONS = frozenset({".png", ".jpg", ".jpeg", ".tiff"})


class DocumentPreparer:
    def __init__(
        self,
        workspace: TemporaryWorkspace,
        office_converter: OfficeConverter,
        pdf_inspector: PDFInspector,
        ocr: OCRAdapter,
        *,
        max_file_size_bytes: int = 100 * 1024 * 1024,
    ) -> None:
        self._workspace = workspace
        self._office_converter = office_converter
        self._pdf_inspector = pdf_inspector
        self._ocr = ocr
        self._max_file_size_bytes = max_file_size_bytes

    def prepare(self, job: SyncJob) -> PreparedDocument:
        snapshot = job.snapshot
        if snapshot is None:
            raise SyncError("source_missing", "job has no source file", "prepare", False)
        source = snapshot.absolute_path
        if snapshot.size_bytes > self._max_file_size_bytes:
            raise SyncError("file_too_large", "source file exceeds the configured limit", "prepare", False)
        metadata = {
            "source_name": snapshot.source_name,
            "source_path": snapshot.relative_path,
            "source_hash": job.record.pending_hash or snapshot.content_hash or "",
            "sync_key": job.record.sync_key,
        }
        extension = snapshot.extension.casefold()
        remote_name = self._remote_name(snapshot.source_name, job.record.sync_key)

        if extension in _DIRECT_EXTENSIONS:
            return PreparedDocument(job.job_id, "file", remote_name, upload_path=source, metadata=metadata)
        if extension in _IMAGE_EXTENSIONS:
            text = self._ocr.extract_text(source)
            return PreparedDocument(job.job_id, "text", remote_name, text_content=text, metadata=metadata)
        if extension not in _LEGACY_EXTENSIONS and extension not in _PRESENTATION_EXTENSIONS and extension != ".pdf":
            raise SyncError("unsupported_format", "source format is not supported", "prepare", False)

        managed = self._workspace.create_for_job(job.job_id)
        try:
            if extension in _PRESENTATION_EXTENSIONS:
                converted = self._office_converter.convert_to_pdf(source, managed)
                converted_name = self._remote_name(converted.name, job.record.sync_key)
                return PreparedDocument(
                    job.job_id,
                    "file",
                    converted_name,
                    upload_path=converted,
                    metadata=metadata,
                    temp_paths=(managed,),
                )
            if extension in _LEGACY_EXTENSIONS:
                converted = self._office_converter.convert(source, managed)
                converted_name = self._remote_name(converted.name, job.record.sync_key)
                return PreparedDocument(
                    job.job_id,
                    "file",
                    converted_name,
                    upload_path=converted,
                    metadata=metadata,
                    temp_paths=(managed,),
                )

            inspection = self._pdf_inspector.inspect(source, managed)
            if inspection.kind == "digital":
                self._workspace.cleanup(job.job_id)
                return PreparedDocument(job.job_id, "file", remote_name, upload_path=source, metadata=metadata)
            page_text: list[str] = []
            for page in inspection.pages:
                if page.text:
                    page_text.append(page.text)
                elif page.image_path is not None:
                    page_text.append(self._ocr.extract_text(page.image_path))
            return PreparedDocument(
                job.job_id,
                "text",
                remote_name,
                text_content="\n\n".join(page_text),
                metadata=metadata,
                temp_paths=(managed,),
            )
        except BaseException:
            self._workspace.cleanup(job.job_id)
            raise

    def cleanup(self, document: PreparedDocument) -> None:
        if document.temp_paths:
            self._workspace.cleanup(document.job_id)

    @staticmethod
    def _remote_name(source_name: str, sync_key: str) -> str:
        path = Path(source_name)
        suffix = path.suffix.casefold()
        identity = f"--{sync_key}"
        max_stem_length = max(1, _MAX_REMOTE_NAME_LENGTH - len(identity) - len(suffix))
        return f"{path.stem[:max_stem_length]}{identity}{suffix}"


__all__ = ["DocumentPreparer"]
