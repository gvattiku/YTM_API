from __future__ import annotations

import re
from dataclasses import dataclass, field

from rapidfuzz.fuzz import ratio, token_set_ratio

from .models import MatchingConfig, Track
from .normalize import normalize_for_id

RECOGNIZED_LABELS = (
    "t-series", "sony music", "saregama", "aditya music", "lahari music",
    "think music", "tips official", "zeemusiccompany", "sun music",
)
HARD_VERSION_TERMS = (
    "medley", "mashup", "cover", "reaction", "tutorial", "slowed",
    "reverb", "remix", "bass boosted", "8d",
)
FULL_ALBUM_TERMS = ("full album", "jukebox", "audio jukebox")
AUDIO_TERMS = ("official audio", "lyric video", "lyrics", "audio song", "full song")


@dataclass(frozen=True)
class ScoreResult:
    total: float
    breakdown: dict[str, float | str | bool]
    rejection_reasons: list[str] = field(default_factory=list)
    review_reasons: list[str] = field(default_factory=list)
    hard_rejected: bool = False


def _similarity(left: str, right: str) -> float:
    left_n, right_n = normalize_for_id(left), normalize_for_id(right)
    if not left_n or not right_n:
        return 0.0
    return max(ratio(left_n, right_n), token_set_ratio(left_n, right_n)) / 100


def _primary_artist(value: str) -> str:
    return re.split(r"\s*(?:,|&|\band\b|\bfeat\.?|\bft\.?)\s*", value, maxsplit=1, flags=re.I)[0]


def score_candidate(track: Track, candidate: object, config: MatchingConfig) -> ScoreResult:
    title = str(getattr(candidate, "title", "") or "")
    channel = str(getattr(candidate, "channel", getattr(candidate, "uploader", "")) or "")
    description = str(getattr(candidate, "description", "") or "")
    duration = getattr(candidate, "duration_seconds", None)
    url = str(getattr(candidate, "url", "") or "")
    haystack = normalize_for_id(f"{title} {description}")
    source_version = normalize_for_id(track.title)
    reasons: list[str] = []
    review: list[str] = []

    title_score = 38 * _similarity(track.title, title)
    album_score = 24 * _similarity(track.album, title + " " + description)
    credited_people = [
        value.strip()
        for source in (track.artist, track.album_artist, track.composer)
        for value in re.split(r"\s*(?:,|&|\band\b|\bfeat\.?|\bft\.?)\s*", source, flags=re.I)
        if value.strip()
    ]
    candidate_people = title + " " + channel + " " + description
    artist_score = 14 * max(
        (_similarity(person, candidate_people) for person in credited_people),
        default=0.0,
    )

    duration_score = 0.0
    duration_diff: float | None = None
    if track.duration_seconds and duration:
        duration_diff = abs(float(track.duration_seconds) - float(duration))
        duration_score = 14 * max(0.0, 1 - duration_diff / 30)

    official = (
        "official audio" in haystack
        or channel.casefold().endswith(" - topic")
        or any(label in channel.casefold() for label in RECOGNIZED_LABELS)
    )
    official_score = 7.0 if official else 0.0
    audio_score = 3.0 if any(term in haystack for term in AUDIO_TERMS) else 0.0
    penalty = 0.0
    hard = False

    for term in FULL_ALBUM_TERMS:
        if term in haystack:
            reasons.append(f"full-album content: {term}")
            hard = True
    if "shorts/" in url.casefold() or (duration is not None and float(duration) < 45):
        reasons.append("Shorts URL or duration under 45 seconds")
        hard = True
    for term in HARD_VERSION_TERMS:
        if term in haystack and term not in source_version:
            reasons.append(f"version mismatch: {term}")
            hard = True
    for term in config.reject_keywords:
        normalized_term = normalize_for_id(term)
        if normalized_term in haystack and normalized_term not in source_version:
            message = f"rejected keyword: {term}"
            if message not in reasons:
                reasons.append(message)
                penalty -= 35
    if duration_diff is not None:
        if duration_diff > 60:
            reasons.append("duration differs by over 60 seconds")
            hard = True
        elif duration_diff > 30:
            reasons.append("duration differs by over 30 seconds")
            penalty -= 25
        elif duration_diff > config.duration_tolerance_seconds:
            review.append("duration outside configured tolerance")
        if duration_diff > 15 and ("official video" in haystack or "music video" in haystack):
            review.append("music video may contain dialogue")

    total = max(0.0, min(100.0, title_score + album_score + artist_score + duration_score
                                 + official_score + audio_score + penalty))
    breakdown: dict[str, float | str | bool] = {
        "title": round(title_score, 2),
        "album_or_film": round(album_score, 2),
        "artist_or_composer": round(artist_score, 2),
        "duration": round(duration_score, 2),
        "official_or_label": official_score,
        "audio_oriented": audio_score,
        "penalty": penalty,
        "duration_difference_seconds": round(duration_diff, 2) if duration_diff is not None else "",
        "primary_artist": _primary_artist(track.artist),
    }
    return ScoreResult(round(total, 2), breakdown, reasons, review, hard)
