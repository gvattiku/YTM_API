from __future__ import annotations

import csv
import json
import os
import shutil
import tempfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from typing import Callable

from mutagen.id3 import APIC, ID3, ID3NoHeaderError
from mutagen.mp3 import MP3
from mutagen.mp4 import MP4, MP4Cover
from PIL import Image, ImageOps

from .models import ArtworkConfig


@dataclass(frozen=True)
class ArtworkFinding:
    path: str
    status: str
    detail: str = ""


def _decoded_cover(path: Path) -> tuple[str, str, tuple[int, int], bool] | None:
    suffix = path.suffix.casefold()
    try:
        if suffix == ".m4a":
            covers = (MP4(path).tags or {}).get("covr", [])
            if len(covers) != 1:
                return None
            raw = bytes(covers[0])
        elif suffix == ".mp3":
            tags = ID3(path)
            covers = tags.getall("APIC")
            if len(covers) != 1 or covers[0].type != 3 or covers[0].mime != "image/jpeg":
                return None
            raw = covers[0].data
        else:
            return None
        with Image.open(BytesIO(raw)) as image:
            image.load()
            return image.format or "", image.mode, image.size, bool(
                image.info.get("progressive") or image.info.get("progression")
            )
    except Exception:
        return None


def _is_compliant(info: tuple[str, str, tuple[int, int], bool] | None, config: ArtworkConfig) -> bool:
    if info is None:
        return False
    fmt, mode, size, progressive = info
    return (
        fmt == "JPEG" and mode == "RGB" and not progressive
        and size == (config.size_px, config.size_px)
    )


def embedded_cover_source(path: Path, destination: Path) -> Path | None:
    """Preserve an existing decodable front cover when no catalog cache exists."""
    try:
        if path.suffix.casefold() == ".m4a":
            cover = (MP4(path).tags or {}).get("covr", [])
            if len(cover) != 1:
                return None
            data = bytes(cover[0])
        elif path.suffix.casefold() == ".mp3":
            covers = [frame for frame in ID3(path).getall("APIC") if frame.type == 3]
            if len(covers) != 1:
                return None
            data = covers[0].data
        else:
            return None
        with Image.open(BytesIO(data)) as image:
            image.verify()
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(data)
        return destination
    except Exception:
        return None


def audit_library(
    root: Path, config: ArtworkConfig, files: list[Path] | None = None
) -> list[ArtworkFinding]:
    findings: list[ArtworkFinding] = []
    paths = sorted(set(files)) if files is not None else sorted(
        {path for pattern in ("*.m4a", "*.mp3") for path in root.rglob(pattern)}
    )
    for path in paths:
        if path.suffix.casefold() not in (".m4a", ".mp3"):
            continue
        info = _decoded_cover(path)
        status = "compliant" if _is_compliant(info, config) else "needs-repair"
        detail = "" if info is None else f"{info[0]} {info[1]} {info[2]} progressive={info[3]}"
        findings.append(ArtworkFinding(str(path), status, detail))
    return findings


def _normalized_jpeg(source: Path, config: ArtworkConfig) -> bytes:
    with Image.open(source) as opened:
        image = ImageOps.exif_transpose(opened).convert("RGB")
        if config.prefer_square:
            contained = ImageOps.contain(image, (config.size_px, config.size_px), Image.Resampling.LANCZOS)
            canvas = Image.new("RGB", (config.size_px, config.size_px), (0, 0, 0))
            canvas.paste(contained, ((config.size_px - contained.width) // 2,
                                     (config.size_px - contained.height) // 2))
            image = canvas
        else:
            image.thumbnail((config.size_px, config.size_px), Image.Resampling.LANCZOS)
        data = BytesIO()
        image.save(data, "JPEG", quality=90, optimize=True, progressive=False)
        return data.getvalue()


def repair_file(path: Path, artwork: Path, config: ArtworkConfig) -> bool:
    """Replace only cover metadata, retaining audio and every other existing tag."""
    raw = _normalized_jpeg(artwork, config)
    if _is_compliant(_decoded_cover(path), config):
        return False
    suffix = path.suffix.casefold()
    descriptor, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=suffix, dir=path.parent)
    os.close(descriptor)
    temp_path = Path(temp_name)
    try:
        shutil.copy2(path, temp_path)
        if suffix == ".m4a":
            audio = MP4(temp_path)
            if audio.tags is None:
                audio.add_tags()
            audio["covr"] = [MP4Cover(raw, imageformat=MP4Cover.FORMAT_JPEG)]
            audio.save()
        elif suffix == ".mp3":
            try:
                tags = ID3(temp_path)
            except ID3NoHeaderError:
                tags = ID3()
            tags.delall("APIC")
            tags.add(APIC(encoding=3, mime="image/jpeg", type=3, desc="Cover", data=raw))
            tags.save(temp_path, v2_version=3)
        else:
            raise ValueError(f"Unsupported audio format: {path.suffix}")
        if not _is_compliant(_decoded_cover(temp_path), config):
            raise ValueError("Embedded artwork did not pass decode validation")
        os.replace(temp_path, path)
        return True
    finally:
        temp_path.unlink(missing_ok=True)


def write_report(path: Path, findings: list[ArtworkFinding]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=("path", "status", "detail"))
        writer.writeheader()
        writer.writerows(asdict(item) for item in findings)
