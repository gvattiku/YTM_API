from __future__ import annotations

from io import BytesIO
from pathlib import Path
import time

import httpx
from PIL import Image, ImageOps

from .models import ArtworkConfig


def is_prepared_artwork(path: Path, config: ArtworkConfig) -> bool:
    try:
        with Image.open(path) as image:
            image.load()
            return (
                image.format == "JPEG" and image.mode == "RGB"
                and image.size == (config.size_px, config.size_px)
                and not image.info.get("progressive") and not image.info.get("progression")
            )
    except (OSError, ValueError):
        return False


def fetch_and_prepare(url: str, destination: Path, config: ArtworkConfig) -> Path:
    last_error: Exception | None = None
    response = None
    for attempt in range(3):
        try:
            response = httpx.get(url, follow_redirects=True, timeout=20)
            response.raise_for_status()
            break
        except (httpx.HTTPError, OSError) as exc:
            last_error = exc
            response = None
            if attempt < 2:
                time.sleep(2**attempt)
    if response is None:
        raise RuntimeError(f"Could not download artwork: {last_error}") from last_error
    with Image.open(BytesIO(response.content)) as source:
        image = ImageOps.exif_transpose(source).convert("RGB")
        if config.prefer_square:
            contained = ImageOps.contain(
                image, (config.size_px, config.size_px), Image.Resampling.LANCZOS
            )
            canvas = Image.new("RGB", (config.size_px, config.size_px), (0, 0, 0))
            canvas.paste(contained, ((config.size_px - contained.width) // 2,
                                     (config.size_px - contained.height) // 2))
            image = canvas
        else:
            image.thumbnail((config.size_px, config.size_px), Image.Resampling.LANCZOS)
        destination.parent.mkdir(parents=True, exist_ok=True)
        buffer = BytesIO()
        image.save(buffer, "JPEG", quality=90, optimize=True, progressive=False)
        destination.write_bytes(buffer.getvalue())
    return destination
