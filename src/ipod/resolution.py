from __future__ import annotations

import csv
from dataclasses import replace
from pathlib import Path

from .models import AppConfig, Track
from .resolver import Candidate, candidate_id
from .scoring import score_candidate
from .state import StateDB


def configured(workspace: Path, config_path: Path | None = None) -> AppConfig:
    path = config_path or workspace.parent / "config.yaml"
    return AppConfig.from_yaml(path) if path.exists() else AppConfig()


def scored_candidates(
    track: Track, candidates: list[Candidate], config: AppConfig
) -> list[Candidate]:
    scored: list[Candidate] = []
    for item in candidates:
        result = score_candidate(track, item, config.matching)
        scored.append(
            replace(
                item,
                candidate_id=candidate_id(track.source_row_id, item.video_id),
                score=result.total,
                score_breakdown=result.breakdown,
                rejection_reasons=result.rejection_reasons,
                review_reasons=result.review_reasons,
                hard_rejected=result.hard_rejected,
            )
        )
    return sorted(scored, key=lambda candidate: candidate.score, reverse=True)[
        : config.matching.candidate_count
    ]


def write_duplicate_report(db: StateDB, workspace: Path) -> Path:
    destination = workspace / "output" / "Reports" / "duplicate_resolution.csv"
    destination.parent.mkdir(parents=True, exist_ok=True)
    fields = ["kind", "key", "count", "source_row_ids", "notes"]
    rows: list[dict] = []
    tracks = db.tracks()
    grouped: dict[tuple[str, str, str], list[str]] = {}
    for track in tracks:
        key = (track.title.casefold(), track.artist.casefold(), track.album.casefold())
        grouped.setdefault(key, []).append(track.source_row_id)
    for key, source_ids in grouped.items():
        if len(source_ids) > 1:
            rows.append({
                "kind": "duplicate_source_rows",
                "key": " | ".join(key),
                "count": len(source_ids),
                "source_row_ids": ",".join(source_ids),
                "notes": "",
            })
    for duplicate in db.duplicate_video_selections():
        rows.append({
            "kind": "duplicate_video_selection",
            "key": duplicate["selected_video_id"],
            "count": duplicate["track_count"],
            "source_row_ids": duplicate["source_row_ids"],
            "notes": duplicate["notes"],
        })
    with destination.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    return destination


REVIEW_FIELDS = [
    "source_row_id", "source_title", "source_artist", "source_album",
    "candidate_id", "video_id", "video_url", "candidate_title", "channel",
    "duration_seconds", "score", "score_breakdown", "rejection_reasons",
    "query", "decision", "note",
]


def export_review(db: StateDB, workspace: Path) -> Path:
    destination = workspace / "output" / "Reports" / "candidate_review.csv"
    destination.parent.mkdir(parents=True, exist_ok=True)
    tracks = {track.source_row_id: track for track in db.tracks()}
    with destination.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=REVIEW_FIELDS)
        writer.writeheader()
        for candidate in db.candidates():
            track = tracks[candidate["source_row_id"]]
            writer.writerow({
                "source_row_id": track.source_row_id,
                "source_title": track.title,
                "source_artist": track.artist,
                "source_album": track.album,
                "candidate_id": candidate["candidate_id"],
                "video_id": candidate["video_id"],
                "video_url": candidate["video_url"],
                "candidate_title": candidate["title"],
                "channel": candidate["channel"],
                "duration_seconds": candidate["duration_seconds"],
                "score": candidate["score"],
                "score_breakdown": candidate["score_breakdown"],
                "rejection_reasons": "; ".join(candidate["rejection_reasons"]),
                "query": candidate["query"],
                "decision": candidate["decision"],
                "note": track.notes,
            })
    return destination


def import_review(db: StateDB, path: Path) -> tuple[int, list[str]]:
    applied = 0
    errors: list[str] = []
    with path.open(encoding="utf-8-sig", newline="") as handle:
        for line_number, row in enumerate(csv.DictReader(handle), 2):
            decision = (row.get("decision") or "").strip().casefold()
            if decision in {"", "pending"}:
                continue
            try:
                db.decide(
                    row["source_row_id"].strip(),
                    row["candidate_id"].strip(),
                    decision,
                    (row.get("note") or "").strip(),
                )
                applied += 1
            except (KeyError, ValueError) as exc:
                errors.append(f"line {line_number}: {exc}")
    return applied, errors
