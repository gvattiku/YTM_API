from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class LibraryState:
    """Additive v2 state stored beside the preserved legacy resolver tables."""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.connection = sqlite3.connect(path)
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript(
            """
            PRAGMA journal_mode=WAL;
            PRAGMA foreign_keys=ON;

            CREATE TABLE IF NOT EXISTS sync_runs (
                run_id TEXT PRIMARY KEY,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                status TEXT NOT NULL,
                summary_json TEXT NOT NULL DEFAULT '{}'
            );

            CREATE TABLE IF NOT EXISTS sync_playlists (
                playlist_id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                configured_name TEXT NOT NULL DEFAULT '',
                metadata_json TEXT NOT NULL,
                last_seen_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS sync_tracks (
                video_id TEXT PRIMARY KEY,
                metadata_json TEXT NOT NULL,
                source_type TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'discovered',
                raw_path TEXT NOT NULL DEFAULT '',
                output_path TEXT NOT NULL DEFAULT '',
                audio_codec TEXT NOT NULL DEFAULT '',
                music_persistent_id TEXT NOT NULL DEFAULT '',
                last_error TEXT NOT NULL DEFAULT '',
                downloaded_at TEXT,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS sync_playlist_items (
                playlist_id TEXT NOT NULL,
                item_key TEXT NOT NULL,
                position INTEGER NOT NULL,
                original_video_id TEXT NOT NULL,
                resolved_video_id TEXT,
                resolution_status TEXT NOT NULL,
                reason TEXT NOT NULL DEFAULT '',
                authorized INTEGER NOT NULL DEFAULT 0,
                metadata_json TEXT NOT NULL,
                last_seen_run_id TEXT NOT NULL,
                PRIMARY KEY (playlist_id, item_key),
                FOREIGN KEY (playlist_id) REFERENCES sync_playlists(playlist_id)
            );
            CREATE INDEX IF NOT EXISTS sync_playlist_order_idx
                ON sync_playlist_items(playlist_id, position);
            CREATE INDEX IF NOT EXISTS sync_playlist_video_idx
                ON sync_playlist_items(resolved_video_id);

            CREATE TABLE IF NOT EXISTS sync_exceptions (
                playlist_id TEXT NOT NULL,
                item_key TEXT NOT NULL,
                original_video_id TEXT NOT NULL,
                position INTEGER NOT NULL,
                reason TEXT NOT NULL,
                metadata_json TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'open',
                updated_at TEXT NOT NULL,
                PRIMARY KEY (playlist_id, item_key)
            );

            CREATE TABLE IF NOT EXISTS ytmusic_cache (
                cache_key TEXT PRIMARY KEY,
                response_json TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS library_snapshot (
                video_id TEXT PRIMARY KEY,
                metadata_json TEXT NOT NULL,
                position INTEGER NOT NULL DEFAULT 0,
                first_seen_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL,
                present INTEGER NOT NULL DEFAULT 1
            );
            CREATE INDEX IF NOT EXISTS library_snapshot_present_idx
                ON library_snapshot(present);

            CREATE TABLE IF NOT EXISTS track_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                video_id TEXT NOT NULL,
                at TEXT NOT NULL,
                event TEXT NOT NULL,
                detail TEXT NOT NULL DEFAULT '',
                run_id TEXT NOT NULL DEFAULT ''
            );
            CREATE INDEX IF NOT EXISTS track_events_video_idx ON track_events(video_id, id);

            CREATE TABLE IF NOT EXISTS acquisition_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                video_id TEXT NOT NULL,
                acquired_at TEXT NOT NULL,
                format_id TEXT NOT NULL DEFAULT '',
                codec TEXT NOT NULL DEFAULT '',
                bitrate_kbps INTEGER NOT NULL DEFAULT 0,
                sample_rate_hz INTEGER NOT NULL DEFAULT 0,
                channels INTEGER NOT NULL DEFAULT 0,
                method TEXT NOT NULL DEFAULT '',
                tier TEXT NOT NULL DEFAULT '',
                output_path TEXT NOT NULL DEFAULT '',
                run_id TEXT NOT NULL DEFAULT ''
            );
            CREATE INDEX IF NOT EXISTS acquisition_log_video_idx
                ON acquisition_log(video_id, id);

            CREATE TABLE IF NOT EXISTS download_budget (
                day TEXT PRIMARY KEY,
                count INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS pacing_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS library_removals (
                video_id TEXT PRIMARY KEY,
                removed_at TEXT NOT NULL,
                output_path TEXT NOT NULL DEFAULT '',
                reason TEXT NOT NULL DEFAULT '',
                deleted INTEGER NOT NULL DEFAULT 0,
                run_id TEXT NOT NULL DEFAULT ''
            );
            """
        )
        track_columns = {row["name"] for row in self.connection.execute("PRAGMA table_info(sync_tracks)")}
        for column, ddl in (
            ("backend", "TEXT NOT NULL DEFAULT 'local'"),
            ("content_sha256", "TEXT NOT NULL DEFAULT ''"),
        ):
            if column not in track_columns:
                self.connection.execute(f"ALTER TABLE sync_tracks ADD COLUMN {column} {ddl}")
        columns = {row["name"] for row in self.connection.execute("PRAGMA table_info(library_snapshot)")}
        if "absent_runs" not in columns:
            # Additive migration for the grace period (ADR-010).
            self.connection.execute(
                "ALTER TABLE library_snapshot ADD COLUMN absent_runs INTEGER NOT NULL DEFAULT 0"
            )
        self.connection.commit()

    def log_event(self, video_id: str, event: str, detail: str = "", run_id: str = "") -> None:
        """Append one lifecycle transition. Never updated or deleted."""

        with self.connection:
            self.connection.execute(
                "INSERT INTO track_events(video_id, at, event, detail, run_id) VALUES(?,?,?,?,?)",
                (video_id, utc_now(), event, detail, run_id),
            )

    def track_events(self, video_id: str) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            "SELECT at, event, detail, run_id FROM track_events WHERE video_id=? ORDER BY id",
            (video_id,),
        ).fetchall()
        return [dict(row) for row in rows]

    def __enter__(self) -> "LibraryState":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self.connection.close()

    def start_run(self) -> str:
        run_id = uuid.uuid4().hex
        with self.connection:
            self.connection.execute(
                "INSERT INTO sync_runs(run_id, started_at, status) VALUES (?, ?, 'running')",
                (run_id, utc_now()),
            )
        return run_id

    def finish_run(self, run_id: str, status: str, summary: dict[str, Any]) -> None:
        with self.connection:
            self.connection.execute(
                "UPDATE sync_runs SET finished_at=?, status=?, summary_json=? WHERE run_id=?",
                (utc_now(), status, json.dumps(summary, ensure_ascii=False), run_id),
            )

    def cache_get(self, key: str) -> Any | None:
        row = self.connection.execute(
            "SELECT response_json FROM ytmusic_cache WHERE cache_key=?", (key,)
        ).fetchone()
        return json.loads(row[0]) if row else None

    def cache_put(self, key: str, value: Any) -> None:
        with self.connection:
            self.connection.execute(
                "INSERT OR REPLACE INTO ytmusic_cache VALUES (?, ?, ?)",
                (key, json.dumps(value, ensure_ascii=False), utc_now()),
            )

    def upsert_track(self, video_id: str, metadata: dict[str, Any], source_type: str) -> None:
        with self.connection:
            self.connection.execute(
                """
                INSERT INTO sync_tracks(video_id, metadata_json, source_type, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(video_id) DO UPDATE SET
                    metadata_json=excluded.metadata_json,
                    source_type=excluded.source_type,
                    updated_at=excluded.updated_at
                """,
                (video_id, json.dumps(metadata, ensure_ascii=False), source_type, utc_now()),
            )

    def track(self, video_id: str) -> dict[str, Any] | None:
        row = self.connection.execute(
            "SELECT * FROM sync_tracks WHERE video_id=?", (video_id,)
        ).fetchone()
        if not row:
            return None
        result = dict(row)
        result["metadata"] = json.loads(result.pop("metadata_json"))
        return result

    def set_track_files(
        self,
        video_id: str,
        *,
        raw_path: Path,
        output_path: Path,
        codec: str,
        status: str = "ready",
    ) -> None:
        with self.connection:
            self.connection.execute(
                """
                UPDATE sync_tracks SET status=?, raw_path=?, output_path=?, audio_codec=?,
                    last_error='', downloaded_at=COALESCE(downloaded_at, ?), updated_at=?
                WHERE video_id=?
                """,
                (
                    status,
                    str(raw_path),
                    str(output_path),
                    codec,
                    utc_now(),
                    utc_now(),
                    video_id,
                ),
            )

    def log_acquisition(self, video_id: str, quality: dict, *, output_path: Path, run_id: str = "") -> None:
        """Append what was actually obtained. Never updated or deleted."""

        with self.connection:
            self.connection.execute(
                """
                INSERT INTO acquisition_log(video_id, acquired_at, format_id, codec, bitrate_kbps,
                    sample_rate_hz, channels, method, tier, output_path, run_id)
                VALUES(?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    video_id, utc_now(), str(quality.get("format_id", "")),
                    str(quality.get("codec", "")), int(quality.get("bitrate_kbps", 0)),
                    int(quality.get("sample_rate_hz", 0)), int(quality.get("channels", 0)),
                    str(quality.get("method", "")), str(quality.get("tier", "")),
                    str(output_path), run_id,
                ),
            )

    def set_track_storage(self, video_id: str, backend: str, sha256: str) -> None:
        with self.connection:
            self.connection.execute(
                "UPDATE sync_tracks SET backend=?, content_sha256=?, updated_at=? WHERE video_id=?",
                (backend, sha256, utc_now(), video_id),
            )

    def relocate_track(self, video_id: str, output_path: Path, backend: str, sha256: str) -> None:
        with self.connection:
            self.connection.execute(
                "UPDATE sync_tracks SET output_path=?, backend=?, content_sha256=?, updated_at=? "
                "WHERE video_id=?",
                (str(output_path), backend, sha256, utc_now(), video_id),
            )

    def ready_tracks(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            "SELECT video_id, output_path FROM sync_tracks WHERE status='ready' AND output_path != ''"
        ).fetchall()
        return [dict(row) for row in rows]

    def latest_acquisitions(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT a.* FROM acquisition_log a
            JOIN (SELECT video_id, MAX(id) AS id FROM acquisition_log GROUP BY video_id) m
              ON a.id = m.id
            ORDER BY a.video_id
            """
        ).fetchall()
        return [dict(row) for row in rows]

    def set_track_error(self, video_id: str, message: str) -> None:
        with self.connection:
            self.connection.execute(
                "UPDATE sync_tracks SET status='failed', last_error=?, updated_at=? WHERE video_id=?",
                (message, utc_now(), video_id),
            )

    def set_music_persistent_id(self, video_id: str, persistent_id: str) -> None:
        with self.connection:
            self.connection.execute(
                "UPDATE sync_tracks SET music_persistent_id=?, updated_at=? WHERE video_id=?",
                (persistent_id, utc_now(), video_id),
            )

    def library_present_ids(self) -> set[str]:
        rows = self.connection.execute(
            "SELECT video_id FROM library_snapshot WHERE present=1"
        ).fetchall()
        return {str(row["video_id"]) for row in rows}

    def library_absent_ids(self) -> set[str]:
        rows = self.connection.execute(
            "SELECT video_id FROM library_snapshot WHERE present=0"
        ).fetchall()
        return {str(row["video_id"]) for row in rows}

    def library_items(self, *, present: bool | None = None) -> list[dict[str, Any]]:
        query = "SELECT * FROM library_snapshot"
        parameters: tuple[Any, ...] = ()
        if present is not None:
            query += " WHERE present=?"
            parameters = (1 if present else 0,)
        query += " ORDER BY position"
        items = []
        for row in self.connection.execute(query, parameters).fetchall():
            item = dict(row)
            item["metadata"] = json.loads(item.pop("metadata_json"))
            item["present"] = bool(item["present"])
            items.append(item)
        return items

    def plan_library_snapshot(
        self, items: Iterable[dict[str, Any]], *, grace_runs: int = 1
    ) -> dict[str, list[str]]:
        """Compute the diff without writing anything.

        A song missing from the library is *tombstoned* until it has been absent
        for ``grace_runs`` consecutive successful runs, then it is *removed*.
        ``grace_runs=1`` removes on the first absence.
        """

        current = {str(i.get("video_id") or "").strip() for i in items} - {""}
        previous = self.library_present_ids()
        misses = {
            row["video_id"]: int(row["absent_runs"])
            for row in self.connection.execute(
                "SELECT video_id, absent_runs FROM library_snapshot WHERE present=1"
            )
        }
        absent = previous - current
        removed = sorted(v for v in absent if misses.get(v, 0) + 1 >= grace_runs)
        tombstoned = sorted(absent - set(removed))
        restored = sorted(v for v in current & previous if misses.get(v, 0) > 0)
        return {
            "added": sorted(current - previous),
            "removed": removed,
            "tombstoned": tombstoned,
            "restored": restored,
            "unchanged": sorted(current & previous),
        }

    def apply_library_snapshot(
        self, items: Iterable[dict[str, Any]], *, run_id: str = "", grace_runs: int = 1
    ) -> dict[str, list[str]]:
        """Record the current library and report what changed.

        ``items`` are the songs present in the YouTube Music library right now.
        Anything previously present but missing now is flagged ``present=0``
        rather than deleted, so removals stay auditable across runs.
        """

        now = utc_now()
        incoming: dict[str, dict[str, Any]] = {}
        for position, item in enumerate(items):
            video_id = str(item.get("video_id") or "").strip()
            if not video_id:
                continue
            incoming[video_id] = {
                "metadata": item.get("metadata") or {},
                "position": int(item.get("position", position)),
            }

        plan = self.plan_library_snapshot(
            [{"video_id": v} for v in incoming], grace_runs=grace_runs
        )
        added, removed, unchanged = plan["added"], plan["removed"], plan["unchanged"]

        with self.connection:
            for video_id, payload in incoming.items():
                self.connection.execute(
                    """
                    INSERT INTO library_snapshot(
                        video_id, metadata_json, position, first_seen_at, last_seen_at, present
                    )
                    VALUES (?, ?, ?, ?, ?, 1)
                    ON CONFLICT(video_id) DO UPDATE SET
                        metadata_json=excluded.metadata_json,
                        position=excluded.position,
                        last_seen_at=excluded.last_seen_at,
                        present=1,
                        absent_runs=0
                    """,
                    (
                        video_id,
                        json.dumps(payload["metadata"], ensure_ascii=False),
                        payload["position"],
                        now,
                        now,
                    ),
                )
            for video_id in plan["tombstoned"]:
                self.connection.execute(
                    "UPDATE library_snapshot SET absent_runs = absent_runs + 1 WHERE video_id=?",
                    (video_id,),
                )
            for video_id in removed:
                self.connection.execute(
                    """
                    UPDATE library_snapshot SET present=0, last_seen_at=?
                    WHERE video_id=?
                    """,
                    (now, video_id),
                )
                self.connection.execute(
                    """
                    INSERT INTO library_removals(video_id, removed_at, reason, run_id)
                    VALUES (?, ?, 'absent_from_library', ?)
                    ON CONFLICT(video_id) DO UPDATE SET
                        removed_at=excluded.removed_at, run_id=excluded.run_id
                    """,
                    (video_id, now, run_id),
                )

        for video_id in added:
            self.log_event(video_id, "seen", "added to library", run_id)
        for video_id in plan["tombstoned"]:
            self.log_event(video_id, "tombstoned", "missing from library; inside grace period", run_id)
        for video_id in plan["restored"]:
            self.log_event(video_id, "restored", "reappeared during grace period", run_id)
        for video_id in removed:
            self.log_event(video_id, "retired", "absent from library past the grace period", run_id)
        return plan

    def record_library_removal_file(
        self,
        video_id: str,
        *,
        output_path: str = "",
        deleted: bool = False,
        reason: str = "",
    ) -> None:
        with self.connection:
            self.connection.execute(
                """
                UPDATE library_removals
                SET output_path=?, deleted=?, reason=COALESCE(NULLIF(?, ''), reason)
                WHERE video_id=?
                """,
                (output_path, 1 if deleted else 0, reason, video_id),
            )
            self.connection.execute(
                "UPDATE sync_tracks SET status='removed', updated_at=? WHERE video_id=?",
                (utc_now(), video_id),
            )

    def save_playlist_snapshot(
        self,
        *,
        playlist_id: str,
        title: str,
        configured_name: str,
        metadata: dict[str, Any],
        items: Iterable[dict[str, Any]],
        run_id: str,
    ) -> None:
        rows = list(items)
        now = utc_now()
        with self.connection:
            self.connection.execute(
                """
                INSERT INTO sync_playlists VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(playlist_id) DO UPDATE SET
                    title=excluded.title,
                    configured_name=excluded.configured_name,
                    metadata_json=excluded.metadata_json,
                    last_seen_at=excluded.last_seen_at
                """,
                (
                    playlist_id,
                    title,
                    configured_name,
                    json.dumps(metadata, ensure_ascii=False),
                    now,
                ),
            )
            self.connection.execute(
                "DELETE FROM sync_playlist_items WHERE playlist_id=?", (playlist_id,)
            )
            self.connection.execute(
                "UPDATE sync_exceptions SET state='inactive', updated_at=? WHERE playlist_id=?",
                (now, playlist_id),
            )
            for item in rows:
                self.connection.execute(
                    """
                    INSERT INTO sync_playlist_items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        playlist_id,
                        item["item_key"],
                        item["position"],
                        item["original_video_id"],
                        item.get("resolved_video_id"),
                        item["resolution_status"],
                        item.get("reason", ""),
                        int(bool(item.get("authorized"))),
                        json.dumps(item["metadata"], ensure_ascii=False),
                        run_id,
                    ),
                )
                if item["resolution_status"] == "exception":
                    self.connection.execute(
                        """
                        INSERT INTO sync_exceptions VALUES (?, ?, ?, ?, ?, ?, 'open', ?)
                        ON CONFLICT(playlist_id, item_key) DO UPDATE SET
                            original_video_id=excluded.original_video_id,
                            position=excluded.position,
                            reason=excluded.reason,
                            metadata_json=excluded.metadata_json,
                            state='open', updated_at=excluded.updated_at
                        """,
                        (
                            playlist_id,
                            item["item_key"],
                            item["original_video_id"],
                            item["position"],
                            item.get("reason", ""),
                            json.dumps(item["metadata"], ensure_ascii=False),
                            now,
                        ),
                    )
                else:
                    self.connection.execute(
                        """
                        UPDATE sync_exceptions SET state='resolved', updated_at=?
                        WHERE playlist_id=? AND item_key=?
                        """,
                        (now, playlist_id, item["item_key"]),
                    )

    def playlist_items(self, playlist_id: str) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            "SELECT * FROM sync_playlist_items WHERE playlist_id=? ORDER BY position",
            (playlist_id,),
        ).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            item["metadata"] = json.loads(item.pop("metadata_json"))
            result.append(item)
        return result

    def open_exceptions(self) -> list[dict[str, Any]]:
        rows = self.connection.execute(
            """
            SELECT e.*, p.title AS playlist_title
            FROM sync_exceptions e
            LEFT JOIN sync_playlists p USING (playlist_id)
            WHERE e.state='open'
            ORDER BY e.playlist_id, e.position
            """
        ).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            item["metadata"] = json.loads(item.pop("metadata_json"))
            result.append(item)
        return result

    def status_counts(self) -> dict[str, int]:
        counts = {
            row["status"]: row["count"]
            for row in self.connection.execute(
                "SELECT status, COUNT(*) AS count FROM sync_tracks GROUP BY status"
            )
        }
        counts["exceptions"] = self.connection.execute(
            "SELECT COUNT(*) FROM sync_exceptions WHERE state='open'"
        ).fetchone()[0]
        counts["playlists"] = self.connection.execute(
            "SELECT COUNT(*) FROM sync_playlists"
        ).fetchone()[0]
        return counts
