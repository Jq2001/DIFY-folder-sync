from __future__ import annotations

import subprocess
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import fitz
import pytest
from PIL import Image

from dify_folder_sync.domain.enums import SyncAction
from dify_folder_sync.domain.errors import SyncError
from dify_folder_sync.domain.models import FileSnapshot, SyncJob, SyncRecord


def _job(path: Path, *, sync_key: str = "0123456789abcdef") -> SyncJob:
    stat = path.stat()
    now = datetime.now(UTC)
    snapshot = FileSnapshot(
        path,
        path.name,
        path.name.casefold(),
        path.name,
        path.suffix.casefold(),
        stat.st_size,
        stat.st_mtime_ns,
        "hash",
        True,
    )
    record = SyncRecord(
        snapshot.path_key,
        snapshot.relative_path,
        snapshot.source_name,
        snapshot.extension,
        sync_key,
        observed_size=stat.st_size,
        observed_mtime_ns=stat.st_mtime_ns,
        observed_hash="hash",
        pending_hash="hash",
        desired_action=SyncAction.CREATE,
        first_seen_at=now,
        updated_at=now,
    )
    return SyncJob(f"job-{path.stem}", SyncAction.CREATE, record, snapshot)


def test_workspace_lifecycle_and_orphan_cleanup_stay_inside_managed_root(tmp_path: Path) -> None:
    from dify_folder_sync.processing.temp_workspace import TemporaryWorkspace

    root = tmp_path / "work"
    unrelated = root / "unrelated"
    unrelated.mkdir(parents=True)
    (unrelated / "keep.txt").write_text("keep", encoding="utf-8")
    workspace = TemporaryWorkspace(root)
    managed = workspace.create_for_job("job-1")
    (managed / "temp.txt").write_text("temp", encoding="utf-8")

    workspace.cleanup_orphans()
    workspace.cleanup("job-1")

    assert not managed.exists()
    assert (unrelated / "keep.txt").read_text(encoding="utf-8") == "keep"
    with pytest.raises(ValueError):
        workspace.create_for_job("../escape")


class SuccessfulOfficeRunner:
    def __init__(self) -> None:
        self.args: list[str] | None = None

    def __call__(
        self,
        args: Sequence[str],
        *,
        capture_output: bool,
        text: bool,
        timeout: int,
        check: bool,
    ) -> subprocess.CompletedProcess[str]:
        self.args = list(args)
        output_dir = Path(args[args.index("--outdir") + 1])
        source = Path(args[-1])
        conversion_format = args[args.index("--convert-to") + 1]
        extension = (
            ".pdf" if conversion_format == "pdf" else {".doc": ".docx", ".xls": ".xlsx", ".ppt": ".pptx"}[source.suffix]
        )
        (output_dir / f"{source.stem}{extension}").write_bytes(b"converted")
        return subprocess.CompletedProcess(list(args), 0, "ok", "")


@pytest.mark.parametrize(("suffix", "expected"), [(".doc", ".docx"), (".xls", ".xlsx"), (".ppt", ".pptx")])
def test_office_converter_uses_argument_array_and_expected_output(tmp_path: Path, suffix: str, expected: str) -> None:
    from dify_folder_sync.processing.office_converter import OfficeConverter

    source = tmp_path / f"legacy{suffix}"
    source.write_bytes(b"legacy")
    output = tmp_path / "output"
    output.mkdir()

    runner = SuccessfulOfficeRunner()
    converted = OfficeConverter(runner=runner).convert(source, output)

    assert converted.suffix == expected
    assert converted.parent == output
    assert runner.args is not None
    assert runner.args[1] == f"-env:UserInstallation={(output / '.libreoffice-profile').as_uri()}"


def test_office_timeout_is_retryable(tmp_path: Path) -> None:
    from dify_folder_sync.processing.office_converter import OfficeConverter

    source = tmp_path / "legacy.doc"
    source.write_bytes(b"legacy")

    def timeout_runner(*args: object, **kwargs: object) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired("libreoffice", 1)

    with pytest.raises(SyncError) as caught:
        OfficeConverter(runner=timeout_runner).convert(source, tmp_path)
    assert caught.value.code == "office_timeout"
    assert caught.value.retryable is True


def _write_pdf(path: Path, page_texts: list[str | None]) -> None:
    document = fitz.open()
    for text in page_texts:
        page = document.new_page()
        if text:
            page.insert_text((72, 72), text)
    document.save(path)
    document.close()


@pytest.mark.parametrize(
    ("texts", "kind", "ocr_pages"),
    [(["digital"], "digital", []), ([None], "scanned", [0]), (["digital", None], "mixed", [1])],
)
def test_pdf_inspector_classifies_and_renders_only_textless_pages(
    tmp_path: Path,
    texts: list[str | None],
    kind: str,
    ocr_pages: list[int],
) -> None:
    from dify_folder_sync.processing.pdf_inspector import PDFInspector

    path = tmp_path / "document.pdf"
    workspace = tmp_path / "pages"
    workspace.mkdir()
    _write_pdf(path, texts)

    inspection = PDFInspector().inspect(path, workspace)

    assert inspection.kind == kind
    assert [page.page_number for page in inspection.pages if page.image_path is not None] == ocr_pages
    assert all(page.image_path is None or page.image_path.exists() for page in inspection.pages)


def test_pdf_inspector_rejects_encrypted_and_corrupt_files(tmp_path: Path) -> None:
    from dify_folder_sync.processing.pdf_inspector import PDFInspector

    plain = fitz.open()
    plain.new_page()
    encrypted = tmp_path / "encrypted.pdf"
    plain.save(encrypted, encryption=fitz.PDF_ENCRYPT_AES_256, owner_pw="owner", user_pw="user")
    plain.close()
    corrupt = tmp_path / "corrupt.pdf"
    corrupt.write_bytes(b"not a pdf")

    with pytest.raises(SyncError, match="encrypted_file"):
        PDFInspector().inspect(encrypted, tmp_path)
    with pytest.raises(SyncError, match="corrupted_file"):
        PDFInspector().inspect(corrupt, tmp_path)


class TextBackend:
    def __init__(self, text: str = "中文 English") -> None:
        self.text = text

    def recognize(self, image_path: Path) -> Sequence[str]:
        return [self.text]


def test_paddle_backend_disables_mkldnn(monkeypatch: pytest.MonkeyPatch) -> None:
    from dify_folder_sync.processing.ocr import PaddleOCRBackend

    received: dict[str, object] = {}

    class FakeEngine:
        def predict(self, image_path: str) -> Sequence[object]:
            return []

    def factory(**kwargs: object) -> FakeEngine:
        received.update(kwargs)
        return FakeEngine()

    module = SimpleNamespace(PaddleOCR=factory)
    monkeypatch.setattr("dify_folder_sync.processing.ocr.importlib.import_module", lambda _name: module)

    PaddleOCRBackend("ch")

    assert received["enable_mkldnn"] is False


def test_ocr_adapter_returns_ordered_text_and_rejects_corrupt_images(tmp_path: Path) -> None:
    from dify_folder_sync.processing.ocr import OCRAdapter

    image = tmp_path / "image.png"
    Image.new("RGB", (20, 20), "white").save(image)
    corrupt = tmp_path / "corrupt.png"
    corrupt.write_bytes(b"bad")
    adapter = OCRAdapter("ch", workers=1, backend_factory=lambda _language: TextBackend())

    assert adapter.extract_text(image) == "中文 English"
    with pytest.raises(SyncError, match="corrupted_image"):
        adapter.extract_text(corrupt)


def test_ocr_adapter_limits_concurrency(tmp_path: Path) -> None:
    from dify_folder_sync.processing.ocr import OCRAdapter

    image = tmp_path / "image.jpg"
    Image.new("RGB", (20, 20), "white").save(image)
    active = 0
    maximum = 0
    lock = threading.Lock()

    class BlockingBackend:
        def recognize(self, image_path: Path) -> Sequence[str]:
            nonlocal active, maximum
            with lock:
                active += 1
                maximum = max(maximum, active)
            time.sleep(0.03)
            with lock:
                active -= 1
            return ["text"]

    adapter = OCRAdapter("ch", workers=1, backend_factory=lambda _language: BlockingBackend())
    with ThreadPoolExecutor(max_workers=2) as executor:
        list(executor.map(adapter.extract_text, (image, image)))
    assert maximum == 1


def test_document_preparer_routes_direct_legacy_pdf_and_image_with_metadata(tmp_path: Path) -> None:
    from dify_folder_sync.processing.ocr import OCRAdapter
    from dify_folder_sync.processing.office_converter import OfficeConverter
    from dify_folder_sync.processing.pdf_inspector import PDFInspector
    from dify_folder_sync.processing.preparer import DocumentPreparer
    from dify_folder_sync.processing.temp_workspace import TemporaryWorkspace

    workspace = TemporaryWorkspace(tmp_path / "work")
    preparer = DocumentPreparer(
        workspace,
        OfficeConverter(runner=SuccessfulOfficeRunner()),
        PDFInspector(),
        OCRAdapter("ch", workers=1, backend_factory=lambda _language: TextBackend("ocr text")),
    )
    direct = tmp_path / "report.docx"
    direct.write_bytes(b"direct")
    powerpoint = tmp_path / "slides.pptx"
    powerpoint.write_bytes(b"presentation")
    legacy = tmp_path / "legacy.doc"
    legacy.write_bytes(b"legacy")
    scanned = tmp_path / "scan.pdf"
    _write_pdf(scanned, [None])
    image = tmp_path / "image.tiff"
    Image.new("RGB", (20, 20), "white").save(image)

    direct_result = preparer.prepare(_job(direct))
    powerpoint_result = preparer.prepare(_job(powerpoint))
    legacy_result = preparer.prepare(_job(legacy))
    pdf_result = preparer.prepare(_job(scanned))
    image_result = preparer.prepare(_job(image))

    assert direct_result.ingestion_mode == "file" and direct_result.upload_path == direct
    assert powerpoint_result.ingestion_mode == "file" and powerpoint_result.upload_path is not None
    assert powerpoint_result.upload_path.suffix == ".pdf"
    assert legacy_result.ingestion_mode == "file" and legacy_result.upload_path is not None
    assert legacy_result.upload_path.suffix == ".docx"
    assert pdf_result.ingestion_mode == "text" and pdf_result.text_content == "ocr text"
    assert image_result.ingestion_mode == "text" and image_result.text_content == "ocr text"
    assert direct_result.remote_name == "report--0123456789abcdef.docx"
    assert direct_result.metadata == {
        "source_name": "report.docx",
        "source_path": "report.docx",
        "source_hash": "hash",
        "sync_key": "0123456789abcdef",
    }
    preparer.cleanup(legacy_result)
    preparer.cleanup(powerpoint_result)
    preparer.cleanup(pdf_result)
    assert not any((tmp_path / "work").glob(".dify-folder-sync-*"))


def test_preparer_cleans_workspace_on_failure_and_rejects_unsupported_format(tmp_path: Path) -> None:
    from dify_folder_sync.processing.ocr import OCRAdapter
    from dify_folder_sync.processing.office_converter import OfficeConverter
    from dify_folder_sync.processing.pdf_inspector import PDFInspector
    from dify_folder_sync.processing.preparer import DocumentPreparer
    from dify_folder_sync.processing.temp_workspace import TemporaryWorkspace

    unsupported = tmp_path / "file.exe"
    unsupported.write_bytes(b"x")
    preparer = DocumentPreparer(
        TemporaryWorkspace(tmp_path / "work"),
        OfficeConverter(runner=SuccessfulOfficeRunner()),
        PDFInspector(),
        OCRAdapter("ch", workers=1, backend_factory=lambda _language: TextBackend()),
    )

    with pytest.raises(SyncError, match="unsupported_format"):
        preparer.prepare(_job(unsupported))
    assert not any((tmp_path / "work").glob(".dify-folder-sync-*"))
