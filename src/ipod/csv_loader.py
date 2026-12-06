from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from charset_normalizer import from_bytes

from .normalize import normalize_for_id, normalize_text

FIELD_ALIASES = {
    "title": {"name", "title", "song", "track name", "song name"},
    "artist": {"artist", "artist name"},
    "album_artist": {"album artist"},
    "album": {"album", "album name"},
    "composer": {"composer"},
    "language": {"language"},
    "genre": {"genre"},
    "year": {"year", "release year"},
    "track_number": {"track number", "track #", "track no", "track"},
    "disc_number": {"disc number", "disc #", "disc no"},
    "duration_seconds": {
        "duration", "duration seconds", "duration (ms)", "time", "total time"
    },
    "date_added": {"date added", "added date"},
    "source_url": {"url", "source url", "location"},
}
KNOWN_HEADERS = set().union(*FIELD_ALIASES.values())
GENRE_LANGUAGE = {
    "bollywood": "Hindi",
    "hindi": "Hindi",
    "telugu": "Telugu",
    "tamil": "Tamil",
    "malayalam": "Malayalam",
    "kannada": "Kannada",
}


@dataclass(frozen=True)
class CSVInspection:
    encoding: str
    delimiter: str
    has_header: bool
    columns: list[str]
    column_mapping: dict[str, str]
    row_count: int
    missing_fields: dict[str, int]
    duplicate_count: int


def detect_encoding(raw: bytes) -> str:
    match = from_bytes(raw).best()
    return match.encoding if match and match.encoding else "utf-8"


def detect_delimiter(text: str) -> str:
    sample = text[:65_536]
    try:
        return csv.Sniffer().sniff(sample, delimiters=",\t;|").delimiter
    except csv.Error:
        return ","


def _header_score(row: list[str]) -> int:
    normalized = {normalize_text(cell).casefold() for cell in row}
    return len(normalized & KNOWN_HEADERS)


def detect_header(rows: list[list[str]]) -> bool:
    if not rows:
        return False
    # Two recognized names is strong evidence; one is enough if the first row
    # contains several identifier-like labels rather than song-like values.
    score = _header_score(rows[0])
    identifier_cells = sum(bool(re.fullmatch(r"[\w #()]+", cell.strip())) for cell in rows[0])
    return score >= 2 or (score == 1 and identifier_cells == len(rows[0]) and len(rows[0]) > 1)


def _column_mapping(columns: list[str]) -> dict[str, str]:
    result: dict[str, str] = {}
    for column in columns:
        normalized = normalize_text(column).casefold()
        for canonical, aliases in FIELD_ALIASES.items():
            if normalized in aliases and canonical not in result:
                result[canonical] = column
    return result


def _looks_like_date(value: object) -> bool:
    text = normalize_text(value)
    if not text:
        return False
    for format_string in (
        "%m/%d/%y, %I:%M %p",
        "%m/%d/%Y, %I:%M %p",
        "%Y-%m-%d",
        "%Y-%m-%d %H:%M:%S",
    ):
        try:
            datetime.strptime(text, format_string)
            return True
        except ValueError:
            continue
    return False


def _infer_headerless_mapping(
    columns: list[str], data_rows: list[list[str]]
) -> dict[str, str]:
    mapping = {
        field: columns[index]
        for index, field in enumerate(("title", "artist", "album"))
        if index < len(columns)
    }
    sample = data_rows[:100]
    remaining = range(3, len(columns))
    duration_scores = {
        index: sum(
            index < len(row) and parse_duration(row[index], columns[index]) is not None
            for row in sample
        )
        for index in remaining
    }
    date_scores = {
        index: sum(index < len(row) and _looks_like_date(row[index]) for row in sample)
        for index in remaining
    }
    if duration_scores:
        duration_index = max(duration_scores, key=duration_scores.get)
        if duration_scores[duration_index] >= max(1, len(sample) // 2):
            mapping["duration_seconds"] = columns[duration_index]
    if date_scores:
        date_index = max(date_scores, key=date_scores.get)
        if date_scores[date_index] >= max(1, len(sample) // 2):
            mapping["date_added"] = columns[date_index]
    unassigned = [
        index
        for index in remaining
        if columns[index] not in mapping.values()
    ]
    if unassigned:
        # Apple Music's headerless favorites export places its genre/category
        # (often a regional label such as Telugu) between album and duration.
        mapping["genre"] = columns[unassigned[0]]
    return mapping


def _read(path: Path) -> tuple[str, str, list[list[str]]]:
    raw = path.read_bytes()
    encoding = detect_encoding(raw)
    text = raw.decode(encoding, errors="replace").lstrip("\ufeff")
    delimiter = detect_delimiter(text)
    rows = list(csv.reader(io.StringIO(text), delimiter=delimiter))
    return encoding, delimiter, rows


def parse_duration(value: object, header: str = "") -> float | None:
    text = normalize_text(value)
    if not text:
        return None
    try:
        if ":" in text:
            parts = [float(part) for part in text.split(":")]
            if len(parts) not in (2, 3) or any(part < 0 for part in parts):
                return None
            return sum(part * (60 ** index) for index, part in enumerate(reversed(parts)))
        number = float(text)
        if number < 0:
            return None
        if "ms" in header.casefold() or number > 20_000:
            return number / 1000
        return number
    except (TypeError, ValueError):
        return None


def _integer(value: object) -> int | None:
    text = normalize_text(value)
    try:
        return int(float(text)) if text else None
    except ValueError:
        return None


def stable_source_row_id(
    title: object, artist: object, album: object, duration: object, row_number: int
) -> str:
    duration_value = parse_duration(duration)
    payload = "\x1f".join(
        [
            normalize_for_id(title),
            normalize_for_id(artist),
            normalize_for_id(album),
            "" if duration_value is None else f"{duration_value:.3f}",
            str(row_number),
        ]
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20]


def load_rows(path: Path) -> tuple[list[dict[str, Any]], CSVInspection]:
    encoding, delimiter, rows = _read(path)
    has_header = detect_header(rows)
    if has_header:
        columns = [normalize_text(value) or f"column_{i + 1}" for i, value in enumerate(rows[0])]
        data_rows = rows[1:]
        first_source_line = 2
    else:
        width = max((len(row) for row in rows), default=0)
        columns = [f"column_{i + 1}" for i in range(width)]
        data_rows = rows
        first_source_line = 1
    mapping = _column_mapping(columns)
    if not has_header:
        mapping = _infer_headerless_mapping(columns, data_rows)

    records: list[dict[str, Any]] = []
    for offset, values in enumerate(data_rows):
        padded = values + [""] * (len(columns) - len(values))
        original = dict(zip(columns, padded))
        canonical = {
            field: original.get(source, "") for field, source in mapping.items()
        }
        duration_header = mapping.get("duration_seconds", "")
        canonical["duration_seconds"] = parse_duration(
            canonical.get("duration_seconds"), duration_header
        )
        for field in ("year", "track_number", "disc_number"):
            canonical[field] = _integer(canonical.get(field))
        for field in ("title", "artist", "album_artist", "album", "composer", "language", "genre"):
            canonical[field] = normalize_text(
                canonical.get(field), strip_soundtrack_suffix=field == "album"
            )
        if not canonical.get("language"):
            canonical["language"] = GENRE_LANGUAGE.get(
                canonical.get("genre", "").casefold(), ""
            )
        row_number = first_source_line + offset
        canonical["source_row_id"] = stable_source_row_id(
            canonical.get("title"), canonical.get("artist"), canonical.get("album"),
            canonical.get("duration_seconds"), row_number,
        )
        canonical["source_service"] = "apple_music_csv"
        canonical["match_status"] = "unresolved"
        canonical["original_source_row"] = original
        canonical["original_source_row_json"] = json.dumps(original, ensure_ascii=False)
        records.append(canonical)

    duplicate_keys: set[tuple[str, str, str]] = set()
    duplicate_count = 0
    for record in records:
        key = tuple(normalize_for_id(record.get(field)) for field in ("title", "artist", "album"))
        if key in duplicate_keys:
            duplicate_count += 1
        else:
            duplicate_keys.add(key)
    missing = {
        field: sum(not record.get(field) for record in records)
        for field in ("title", "artist", "album")
    }
    inspection = CSVInspection(
        encoding, delimiter, has_header, columns, mapping, len(records), missing, duplicate_count
    )
    return records, inspection


def inspect_csv(path: Path) -> CSVInspection:
    return load_rows(path)[1]
