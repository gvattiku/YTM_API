from __future__ import annotations

import csv
import json
import sqlite3
import threading
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from .models import Track
from .resolver import Candidate

STATUSES = ("unresolved", "review-needed", "approved", "downloaded", "tagged", "failed")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class StateDB:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._lock = threading.RLock()
        self.connection = sqlite3.connect(path, check_same_thread=False)
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS tracks (
                source_row_id TEXT PRIMARY KEY,
                track_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'unresolved',
                selected_candidate_id TEXT,
                selected_video_id TEXT,
                note TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS query_cache (
                query TEXT PRIMARY KEY,
                response_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS candidates (
                candidate_id TEXT PRIMARY KEY,
                source_row_id TEXT NOT NULL,
                video_id TEXT NOT NULL,
                video_url TEXT NOT NULL,
                title TEXT NOT NULL,
                channel TEXT NOT NULL,
                channel_id TEXT NOT NULL,
                duration_seconds REAL,
                view_count INTEGER,
                upload_date TEXT NOT NULL,
                query TEXT NOT NULL,
                score REAL NOT NULL,
                score_breakdown_json TEXT NOT NULL,
                rejection_reasons_json TEXT NOT NULL,
                review_reasons_json TEXT NOT NULL,
                thumbnail_url TEXT NOT NULL,
                decision TEXT NOT NULL DEFAULT 'pending',
                decision_timestamp TEXT,
                hard_rejected INTEGER NOT NULL DEFAULT 0,
                UNIQUE(source_row_id, video_id)
            );
            CREATE INDEX IF NOT EXISTS candidates_source_idx ON candidates(source_row_id, score DESC);
            CREATE INDEX IF NOT EXISTS candidates_video_idx ON candidates(video_id);
            """
        )
        self.connection.commit()

    def close(self) -> None:
        self.connection.close()

    def register_tracks(self, tracks: Iterable[Track]) -> None:
        now = utc_now()
        with self._lock, self.connection:
            for track in tracks:
                self.connection.execute(
                    """
                    INSERT INTO tracks(source_row_id, track_json, status, updated_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(source_row_id) DO UPDATE SET track_json=excluded.track_json
                    """,
                    (
                        track.source_row_id,
                        track.model_dump_json(),
                        track.match_status,
                        now,
                    ),
                )

    def tracks(self, statuses: tuple[str, ...] | None = None) -> list[Track]:
        sql = "SELECT track_json, status, selected_video_id, note FROM tracks"
        params: tuple = ()
        if statuses:
            placeholders = ",".join("?" for _ in statuses)
            sql += f" WHERE status IN ({placeholders})"
            params = statuses
        rows = self.connection.execute(sql, params).fetchall()
        result = []
        for row in rows:
            data = json.loads(row["track_json"])
            data["match_status"] = row["status"]
            data["selected_video_id"] = row["selected_video_id"] or ""
            data["notes"] = row["note"] or data.get("notes", "")
            result.append(Track.model_validate(data))
        return result

    def track(self, source_row_id: str) -> Track | None:
        rows = [track for track in self.tracks() if track.source_row_id == source_row_id]
        return rows[0] if rows else None

    def cache_get(self, query: str) -> list[dict] | None:
        with self._lock:
            row = self.connection.execute(
                "SELECT response_json FROM query_cache WHERE query=?", (query,)
            ).fetchone()
        return json.loads(row[0]) if row else None

    def cache_put(self, query: str, entries: list[dict]) -> None:
        with self._lock, self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO query_cache VALUES (?, ?, ?)",
                (query, json.dumps(entries, ensure_ascii=False), utc_now()),
            )

    def save_candidates(self, source_row_id: str, candidates: Iterable[Candidate]) -> None:
        with self._lock, self.connection:
            for item in candidates:
                self.connection.execute(
                    """
                    INSERT INTO candidates VALUES (
                        ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
                    )
                    ON CONFLICT(source_row_id, video_id) DO UPDATE SET
                        title=excluded.title, channel=excluded.channel,
                        channel_id=excluded.channel_id, duration_seconds=excluded.duration_seconds,
                        view_count=excluded.view_count, upload_date=excluded.upload_date,
                        query=excluded.query, score=excluded.score,
                        score_breakdown_json=excluded.score_breakdown_json,
                        rejection_reasons_json=excluded.rejection_reasons_json,
                        review_reasons_json=excluded.review_reasons_json,
                        thumbnail_url=excluded.thumbnail_url,
                        hard_rejected=excluded.hard_rejected
                    """,
                    (
                        item.candidate_id, source_row_id, item.video_id, item.url, item.title,
                        item.channel, item.channel_id, item.duration_seconds, item.view_count,
                        item.upload_date, item.query, item.score,
                        json.dumps(item.score_breakdown, ensure_ascii=False),
                        json.dumps(item.rejection_reasons, ensure_ascii=False),
                        json.dumps(item.review_reasons, ensure_ascii=False),
                        item.thumbnail_url, "pending", None, int(item.hard_rejected),
                    ),
                )

    def candidates(self, source_row_id: str | None = None) -> list[dict]:
        sql = "SELECT * FROM candidates"
        params: tuple = ()
        if source_row_id:
            sql += " WHERE source_row_id=?"
            params = (source_row_id,)
        sql += " ORDER BY source_row_id, score DESC"
        rows = self.connection.execute(sql, params).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            for field in ("score_breakdown_json", "rejection_reasons_json", "review_reasons_json"):
                item[field.removesuffix("_json")] = json.loads(item.pop(field))
            result.append(item)
        return result

    def decide(
        self, source_row_id: str, candidate_id: str, decision: str, note: str = ""
    ) -> None:
        if decision not in {"approved", "rejected", "skipped"}:
            raise ValueError(f"Unsupported decision: {decision}")
        candidate = self.connection.execute(
            "SELECT * FROM candidates WHERE candidate_id=? AND source_row_id=?",
            (candidate_id, source_row_id),
        ).fetchone()
        if not candidate:
            raise KeyError(f"Candidate {candidate_id} does not belong to track {source_row_id}")
        if decision == "approved":
            conflicts = self.connection.execute(
                """
                SELECT source_row_id FROM tracks
                WHERE selected_video_id=? AND source_row_id<>? AND status='approved'
                """,
                (candidate["video_id"], source_row_id),
            ).fetchall()
            if conflicts and not note.strip():
                raise ValueError("This video is already selected; provide a note for an intentional duplicate")
        now = utc_now()
        with self.connection:
            if decision == "approved":
                self.connection.execute(
                    "UPDATE candidates SET decision='rejected', decision_timestamp=? "
                    "WHERE source_row_id=? AND candidate_id<>? AND decision='approved'",
                    (now, source_row_id, candidate_id),
                )
            self.connection.execute(
                "UPDATE candidates SET decision=?, decision_timestamp=? WHERE candidate_id=?",
                (decision, now, candidate_id),
            )
            status = "approved" if decision == "approved" else "review-needed"
            self.connection.execute(
                """
                UPDATE tracks SET status=?, selected_candidate_id=?, selected_video_id=?,
                    note=CASE WHEN ?<>'' THEN ? ELSE note END, updated_at=?
                WHERE source_row_id=?
                """,
                (
                    status,
                    candidate_id if decision == "approved" else None,
                    candidate["video_id"] if decision == "approved" else None,
                    note, note, now, source_row_id,
                ),
            )

    def mark_resolution(self, source_row_id: str, status: str) -> None:
        with self._lock, self.connection:
            self.connection.execute(
                "UPDATE tracks SET status=?, updated_at=? WHERE source_row_id=?",
                (status, utc_now(), source_row_id),
            )

    def duplicate_video_selections(self) -> list[dict]:
        rows = self.connection.execute(
            """
            SELECT selected_video_id, COUNT(*) AS track_count,
                   GROUP_CONCAT(source_row_id) AS source_row_ids,
                   GROUP_CONCAT(note, ' | ') AS notes
            FROM tracks WHERE selected_video_id IS NOT NULL
            GROUP BY selected_video_id HAVING COUNT(*) > 1
            """
        ).fetchall()
        return [dict(row) for row in rows]


def load_normalized_tracks(workspace: Path) -> list[Track]:
    path = workspace / "normalized_library.csv"
    if not path.exists():
        raise FileNotFoundError(f"Run normalize first; missing {path}")
    tracks: list[Track] = []
    with path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            data = {key: (None if value == "" and key in {
                "year", "track_number", "disc_number", "duration_seconds", "match_score"
            } else value) for key, value in row.items()
                if key in Track.model_fields and key != "original_source_row"}
            tracks.append(Track.model_validate(data))
    return tracks


def status_counts(workspace: Path) -> dict[str, int]:
    normalized_path = workspace / "normalized_library.csv"
    normalized = 0
    csv_counts: Counter[str] = Counter()
    if normalized_path.exists():
        with normalized_path.open(encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        normalized = len(rows)
        csv_counts.update(row.get("match_status") or "unresolved" for row in rows)
    db_path = workspace / "state" / "resolution.sqlite3"
    if db_path.exists():
        db = StateDB(db_path)
        db_counts = Counter(
            row["status"] for row in db.connection.execute("SELECT status FROM tracks")
        )
        db.close()
        if db_counts:
            csv_counts = db_counts
    return {"normalized": normalized, **{status: csv_counts[status] for status in STATUSES}}
