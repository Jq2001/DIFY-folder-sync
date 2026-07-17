from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import fitz

from dify_folder_sync.domain.errors import SyncError


@dataclass(frozen=True, slots=True)
class PDFPage:
    page_number: int
    text: str
    image_path: Path | None = None


@dataclass(frozen=True, slots=True)
class PDFInspection:
    kind: Literal["digital", "scanned", "mixed"]
    pages: tuple[PDFPage, ...]


class PDFInspector:
    def __init__(self, *, render_dpi: int = 200) -> None:
        self._render_dpi = render_dpi

    def inspect(self, source: Path, workspace: Path) -> PDFInspection:
        workspace.mkdir(parents=True, exist_ok=True)
        try:
            document = fitz.open(source)
        except (fitz.FileDataError, RuntimeError, ValueError) as error:
            raise SyncError("corrupted_file", "PDF could not be opened", "prepare", False) from error
        try:
            if document.needs_pass:
                raise SyncError("encrypted_file", "encrypted PDF is not supported", "prepare", False)
            pages: list[PDFPage] = []
            text_pages = 0
            for page_number, page in enumerate(document):
                text = page.get_text("text").strip()
                image_path: Path | None = None
                if text:
                    text_pages += 1
                else:
                    image_path = workspace / f"page-{page_number + 1:05d}.png"
                    page.get_pixmap(dpi=self._render_dpi, alpha=False).save(image_path)
                pages.append(PDFPage(page_number, text, image_path))
        except SyncError:
            raise
        except (fitz.FileDataError, RuntimeError, ValueError, OSError) as error:
            raise SyncError("corrupted_file", "PDF pages could not be read", "prepare", False) from error
        finally:
            document.close()
        if text_pages == len(pages):
            kind: Literal["digital", "scanned", "mixed"] = "digital"
        elif text_pages == 0:
            kind = "scanned"
        else:
            kind = "mixed"
        return PDFInspection(kind, tuple(pages))


__all__ = ["PDFInspection", "PDFInspector", "PDFPage"]
