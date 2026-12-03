from __future__ import annotations

import hashlib
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Candidate:
    """Preserved candidate shape for the historical review database/UI."""

    video_id: str
    title: str
    channel: str = ""
    channel_id: str = ""
    duration_seconds: float | None = None
    url: str = ""
    view_count: int | None = None
    upload_date: str = ""
    thumbnail_url: str = ""
    description: str = ""
    query: str = ""
    candidate_id: str = ""
    score: float = 0.0
    score_breakdown: dict = field(default_factory=dict)
    rejection_reasons: list[str] = field(default_factory=list)
    review_reasons: list[str] = field(default_factory=list)
    hard_rejected: bool = False


def candidate_id(source_row_id: str, video_id: str) -> str:
    return hashlib.sha256(f"{source_row_id}\x1f{video_id}".encode()).hexdigest()[:20]
