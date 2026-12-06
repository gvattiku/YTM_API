from __future__ import annotations

import csv
import re
from pathlib import Path


def load_match_overrides(path: Path) -> dict[str, tuple[str, int]]:
    result: dict[str, tuple[str, int]] = {}
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {"source_row_id", "video_id", "confidence_stars"}
        if not reader.fieldnames or not required.issubset(reader.fieldnames):
            raise ValueError("Override CSV requires source_row_id, video_id, confidence_stars columns")
        for line, row in enumerate(reader, start=2):
            source_row_id = (row.get("source_row_id") or "").strip()
            video_id = (row.get("video_id") or "").strip()
            try:
                stars = int(row.get("confidence_stars") or "")
            except ValueError as exc:
                raise ValueError(f"Override row {line} has an invalid star rating") from exc
            if not source_row_id or not re.fullmatch(r"[\w-]{11}", video_id, re.ASCII):
                raise ValueError(f"Override row {line} needs a source ID and 11-character video ID")
            if stars not in (1, 2, 3):
                raise ValueError(f"Override row {line} confidence_stars must be 1, 2 or 3")
            if source_row_id in result:
                raise ValueError(f"Duplicate source_row_id in override CSV: {source_row_id}")
            result[source_row_id] = (video_id, stars)
    return result
