from __future__ import annotations

import importlib
import threading
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Protocol, cast

from PIL import Image, UnidentifiedImageError

from dify_folder_sync.domain.errors import SyncError


class OCRBackend(Protocol):
    def recognize(self, image_path: Path) -> Sequence[str]: ...


type OCRBackendFactory = Callable[[str], OCRBackend]


class _PaddleEngine(Protocol):
    def predict(self, image_path: str) -> Sequence[object]: ...


class PaddleOCRBackend:
    def __init__(self, language: str) -> None:
        try:
            module = importlib.import_module("paddleocr")
            factory = cast(Callable[..., _PaddleEngine], module.__dict__["PaddleOCR"])
            self._engine = factory(
                lang=language,
                enable_mkldnn=False,
                use_doc_orientation_classify=False,
                use_doc_unwarping=False,
                use_textline_orientation=False,
            )
        except (ImportError, AttributeError, RuntimeError) as error:
            raise SyncError("ocr_unavailable", "OCR runtime is unavailable", "prepare", True) from error

    def recognize(self, image_path: Path) -> Sequence[str]:
        results = self._engine.predict(str(image_path))
        texts: list[str] = []
        for result in results:
            payload = getattr(result, "json", result)
            if callable(payload):
                payload = payload()
            if not isinstance(payload, Mapping):
                continue
            data = payload.get("res", payload)
            if not isinstance(data, Mapping):
                continue
            recognized = data.get("rec_texts", ())
            if isinstance(recognized, Sequence) and not isinstance(recognized, (str, bytes)):
                texts.extend(str(text).strip() for text in recognized if str(text).strip())
        return texts


class OCRAdapter:
    def __init__(
        self,
        language: str,
        *,
        workers: int,
        backend_factory: OCRBackendFactory = PaddleOCRBackend,
    ) -> None:
        if workers <= 0:
            raise ValueError("OCR worker count must be positive")
        self._language = language
        self._backend_factory = backend_factory
        self._backend: OCRBackend | None = None
        self._backend_lock = threading.Lock()
        self._semaphore = threading.BoundedSemaphore(workers)

    def extract_text(self, image_path: Path) -> str:
        try:
            with Image.open(image_path) as image:
                image.verify()
        except (UnidentifiedImageError, OSError, ValueError) as error:
            raise SyncError("corrupted_image", "image could not be decoded", "prepare", False) from error
        with self._semaphore:
            try:
                lines = self._get_backend().recognize(image_path)
            except SyncError:
                raise
            except Exception as error:
                raise SyncError("ocr_unavailable", "OCR inference failed", "prepare", True) from error
        text = "\n".join(line.strip() for line in lines if line.strip())
        if not text:
            raise SyncError("ocr_no_text", "OCR produced no text", "prepare", False)
        return text

    def _get_backend(self) -> OCRBackend:
        if self._backend is None:
            with self._backend_lock:
                if self._backend is None:
                    self._backend = self._backend_factory(self._language)
        return self._backend


__all__ = ["OCRAdapter", "OCRBackend", "OCRBackendFactory", "PaddleOCRBackend"]
