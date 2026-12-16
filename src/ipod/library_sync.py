"""Weekly snapshot of the YouTube Music library.

The library (saved songs) is the source of truth. Each run records what is in
the library right now, diffs it against the previous run, and, when asked,
removes the local files for tracks that are no longer in the library.

Deletion is deliberately narrow. A file is only removed when all of these hold:

* the track was present in the previous snapshot and has been absent for
  ``grace_runs`` consecutive successful runs (a tombstone is kept until then,
  and cleared if the song reappears);
* ``sync_tracks`` has an ``output_path`` for that exact video ID;
* that path resolves inside the configured music root;
* ``delete_removed`` is true and the run is not a dry run.

Everything else is recorded and left alone. Every removal lands in
``library_removals`` with the path and whether the file was actually deleted.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Iterable

from .library_state import LibraryState
from .storage import is_available

log = logging.getLogger("ipod.library_sync")


class LibrarySyncError(RuntimeError):
    """Raised when the library cannot be read or snapshotted."""


def _artist_name(entry: dict[str, Any]) -> str:
    artists = entry.get("artists") or []
    names = [str(item.get("name") or "").strip() for item in artists if isinstance(item, dict)]
    return ", ".join(name for name in names if name)


def _album_name(entry: dict[str, Any]) -> str:
    album = entry.get("album")
    if isinstance(album, dict):
        return str(album.get("name") or "").strip()
    return str(album or "").strip()


def library_item(entry: dict[str, Any], *, position: int) -> dict[str, Any] | None:
    """Convert one ytmusicapi library song into a snapshot row."""

    video_id = str(entry.get("videoId") or "").strip()
    if not video_id:
        return None
    return {
        "video_id": video_id,
        "position": position,
        "metadata": {
            "title": str(entry.get("title") or "").strip(),
            "artist": _artist_name(entry),
            "album": _album_name(entry),
            "duration_seconds": entry.get("duration_seconds"),
            "video_type": str(entry.get("videoType") or ""),
        },
    }


def fetch_library(client: Any) -> list[dict[str, Any]]:
    """Read every saved song from the signed-in library."""

    try:
        songs = client.get_library_songs(limit=None)
    except Exception as exc:  # ytmusicapi raises several unrelated types
        raise LibrarySyncError(f"Could not read the YouTube Music library: {exc}") from exc
    if songs is None:
        raise LibrarySyncError("YouTube Music returned no library payload")
    items = [item for item in (library_item(entry, position=i) for i, entry in enumerate(songs)) if item]
    return items


def _is_inside(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except ValueError:
        return False
    return True


def _prune_empty_parents(path: Path, root: Path) -> list[Path]:
    """Remove now-empty album folders, never touching ``root`` itself."""

    removed: list[Path] = []
    root = root.resolve()
    parent = path.parent.resolve()
    while parent != root and _is_inside(parent, root):
        try:
            parent.rmdir()
        except OSError:
            break
        removed.append(parent)
        parent = parent.parent
    return removed


def _delete_local_file(video_id: str, *, state: LibraryState, music_root: Path) -> tuple[str, bool]:
    """Delete one managed file, returning ``(output_path, deleted)``."""

    track = state.track(video_id)
    if not track:
        return "", False
    output_path = str(track.get("output_path") or "").strip()
    if not output_path:
        return "", False
    path = Path(output_path).expanduser()
    if not _is_inside(path, music_root):
        log.warning(
            "Refusing to delete %s for %s: outside music root %s",
            path,
            video_id,
            music_root,
        )
        return output_path, False
    if not path.exists():
        return output_path, False
    path.unlink()
    _prune_empty_parents(path, music_root)
    return output_path, True


def sync_library(
    *,
    client: Any,
    state: LibraryState,
    music_root: Path,
    delete_removed: bool = True,
    dry_run: bool = False,
    allow_empty: bool = False,
    grace_runs: int = 1,
) -> dict[str, Any]:
    """Snapshot the library, diff it, and optionally delete removed tracks."""

    items = fetch_library(client)
    previous = state.library_present_ids()
    if not items and previous and not dry_run and not allow_empty:
        # An empty library plus a non-empty previous snapshot usually means an
        # auth problem, not that the user deleted everything. Deleting a whole
        # library is never silent: it needs allow_empty (--allow-empty).
        raise LibrarySyncError(
            f"Library came back empty but the snapshot has {len(previous)} songs; "
            "check the auth file, or re-run with --allow-empty if you really "
            "removed everything"
        )

    # An unmounted store must not turn into mass retirement or orphaned files: the
    # diff is still recorded (it needs only the database) but retirement waits.
    store_available = is_available(music_root)
    if delete_removed and not store_available:
        grace_runs = 10**9

    run_id = "" if dry_run else state.start_run()

    if dry_run:
        diff = state.plan_library_snapshot(items, grace_runs=grace_runs)
    else:
        diff = state.apply_library_snapshot(items, run_id=run_id, grace_runs=grace_runs)

    removed_details: list[dict[str, Any]] = []
    deleted_count = 0
    for video_id in diff["removed"]:
        output_path, deleted = ("", False)
        if delete_removed:
            if dry_run:
                track = state.track(video_id)
                output_path = str((track or {}).get("output_path") or "")
                deleted = False
            else:
                output_path, deleted = _delete_local_file(
                    video_id, state=state, music_root=music_root
                )
        if not dry_run:
            state.record_library_removal_file(
                video_id,
                output_path=output_path,
                deleted=deleted,
                reason="absent_from_library" if delete_removed else "retained_by_request",
            )
        if deleted:
            deleted_count += 1
        removed_details.append(
            {"video_id": video_id, "output_path": output_path, "deleted": deleted}
        )

    summary = {
        "total": len(items),
        "added": len(diff["added"]),
        "removed": len(diff["removed"]),
        "unchanged": len(diff["unchanged"]),
        "tombstoned": len(diff["tombstoned"]),
        "restored": len(diff["restored"]),
        "grace_runs": grace_runs if store_available else None,
        "store_available": store_available,
        "tombstoned_ids": diff["tombstoned"],
        "deleted_files": deleted_count,
        "delete_removed": delete_removed,
        "dry_run": dry_run,
        "allow_empty": allow_empty,
        "added_ids": diff["added"],
        "removed_ids": diff["removed"],
        "removed_details": removed_details,
    }

    if not dry_run:
        state.finish_run(run_id, "ok", summary)
    return summary


def library_rows(state: LibraryState, *, present: bool = True) -> Iterable[dict[str, Any]]:
    """Convenience wrapper for reporting/CLI use."""

    return state.library_items(present=present)
