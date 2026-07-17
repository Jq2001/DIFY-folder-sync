from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

from dify_folder_sync.processing.ocr import OCRAdapter, PaddleOCRBackend


def _smoke_image(path: Path) -> None:
    font_path = Path("/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc")
    if not font_path.is_file():
        raise RuntimeError(f"OCR smoke font is missing: {font_path}")
    font = ImageFont.truetype(str(font_path), 40)
    image = Image.new("RGB", (760, 160), "white")
    draw = ImageDraw.Draw(image)
    draw.text((24, 48), "中文 DIFY FOLDER SYNC 12345", fill="black", font=font)
    image.save(path)


def prepare(language: str, *, smoke_test: bool) -> str | None:
    backend = PaddleOCRBackend(language)
    if not smoke_test:
        return None
    adapter = OCRAdapter(language, workers=1, backend_factory=lambda _language: backend)
    with tempfile.TemporaryDirectory(prefix="dify-folder-sync-ocr-") as directory:
        image_path = Path(directory) / "smoke.png"
        _smoke_image(image_path)
        text = adapter.extract_text(image_path)
    if "中文" not in text or "DIFY" not in text.upper():
        raise RuntimeError(f"OCR smoke test missed expected Chinese or English text: {text!r}")
    return text


def main() -> int:
    parser = argparse.ArgumentParser(description="Prepare and verify the configured PaddleOCR models.")
    parser.add_argument("--language", default="ch")
    parser.add_argument("--smoke-test", action="store_true")
    args = parser.parse_args()
    text = prepare(args.language, smoke_test=args.smoke_test)
    print(json.dumps({"status": "ok", "language": args.language, "text": text}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
