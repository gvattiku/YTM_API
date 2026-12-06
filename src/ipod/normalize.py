from __future__ import annotations

import re
import unicodedata
from pathlib import Path

SMART_TRANSLATION = str.maketrans(
    {"\u2018": "'", "\u2019": "'", "\u201c": '"', "\u201d": '"', "\u2013": "-", "\u2014": "-"}
)
SOUNDTRACK_SUFFIX = re.compile(
    r"\s*[\[(]\s*(?:original\s+motion\s+picture\s+soundtrack|"
    r"motion\s+picture\s+soundtrack|original\s+soundtrack|soundtrack)\s*[\])]\s*$",
    re.IGNORECASE,
)
WHITESPACE = re.compile(r"\s+")
INVALID_FILENAME = re.compile(r'[\x00-\x1f<>:"/\\|?*]')


def normalize_text(value: object, *, strip_soundtrack_suffix: bool = False) -> str:
    if value is None:
        return ""
    text = unicodedata.normalize("NFC", str(value)).translate(SMART_TRANSLATION)
    text = WHITESPACE.sub(" ", text).strip()
    if strip_soundtrack_suffix:
        text = SOUNDTRACK_SUFFIX.sub("", text).strip()
    return text


def normalize_for_id(value: object) -> str:
    return normalize_text(value, strip_soundtrack_suffix=True).casefold()


def sanitize_filename(value: str, replacement: str = "-") -> str:
    cleaned = INVALID_FILENAME.sub(replacement, normalize_text(value))
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" .")
    return cleaned or "Untitled"


def safe_library_path(
    root: Path, language: str, album: str, title: str, track_number: int | None
) -> Path:
    folder = root / sanitize_filename(language or "Unknown") / sanitize_filename(album or "Unknown Album")
    prefix = f"{track_number:02d} - " if track_number is not None else ""
    return folder / f"{prefix}{sanitize_filename(title)}.m4a"
