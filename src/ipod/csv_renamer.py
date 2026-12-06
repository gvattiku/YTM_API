from __future__ import annotations

import os
import json
from pathlib import Path
from typing import Any

from .normalize import sanitize_filename
from .models import LibraryConfig
from .paths import music_root_for


def csv_rename_plan(workspace: Path, state: Any, library: LibraryConfig) -> list[tuple[str, Path, Path]]:
    music_root = music_root_for(workspace, library)
    rows = state.connection.execute(
        """SELECT i.position, i.resolved_video_id, i.metadata_json, t.output_path
           FROM sync_playlist_items i JOIN sync_tracks t ON t.video_id=i.resolved_video_id
           WHERE i.playlist_id LIKE 'csv:%' AND t.status='ready'
           ORDER BY i.position"""
    ).fetchall()
    plan: list[tuple[str, Path, Path]] = []
    seen: set[str] = set()
    for row in rows:
        video_id = row["resolved_video_id"]
        if video_id in seen:
            continue
        seen.add(video_id)
        metadata = json.loads(row["metadata_json"])
        original = metadata.get("original_source_row") or {}
        title = str(original.get("column_1") or metadata.get("title") or video_id).strip()
        album = str(original.get("column_3") or metadata.get("album") or "Unknown Album").strip()
        current = Path(row["output_path"])
        if not current.exists():
            raise FileNotFoundError(f"Managed audio is missing: {current}")
        destination = music_root / sanitize_filename(album) / (
            sanitize_filename(title) + current.suffix
        )
        plan.append((video_id, current, destination))
    sources = {source.resolve() for _, source, destination in plan if source != destination}
    conflicts = [
        destination for _, source, destination in plan
        if destination.exists() and not (source.exists() and os.path.samefile(source, destination))
        and destination.resolve() not in sources and destination != source
    ]
    if conflicts:
        raise FileExistsError("Rename destinations already exist: " + ", ".join(map(str, conflicts[:5])))
    if len({destination.resolve() for _, _, destination in plan}) != len(plan):
        raise ValueError("CSV names produce duplicate output paths")
    return plan


def apply_csv_rename_plan(plan: list[tuple[str, Path, Path]], state: Any) -> int:
    changed = 0
    folder_targets: dict[Path, Path] = {}
    old_folders: set[Path] = set()
    for video_id, source, destination in plan:
        if source == destination:
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        if source.parent != destination.parent:
            same_folder = (
                source.parent.exists() and destination.parent.exists()
                and os.path.samefile(source.parent, destination.parent)
            )
            if not same_folder:
                old_folders.add(source.parent)
        if source.exists() and destination.exists() and os.path.samefile(source, destination):
            temporary = source.with_name(f".{source.name}.rename-tmp")
            if temporary.exists():
                raise FileExistsError(f"Rename temporary already exists: {temporary}")
            os.replace(source, temporary)
            os.replace(temporary, destination)
        else:
            os.replace(source, destination)
        folder_targets[source.parent] = destination.parent
        with state.connection:
            state.connection.execute(
                "UPDATE sync_tracks SET output_path=?, updated_at=datetime('now') WHERE video_id=?",
                (str(destination), video_id),
            )
        changed += 1
    for source_folder, destination_folder in folder_targets.items():
        if source_folder.name == destination_folder.name or not source_folder.exists():
            continue
        if source_folder.name.casefold() != destination_folder.name.casefold():
            continue
        temporary_folder = source_folder.with_name(f".{source_folder.name}.rename-tmp")
        if temporary_folder.exists():
            raise FileExistsError(f"Folder rename temporary already exists: {temporary_folder}")
        os.replace(source_folder, temporary_folder)
        os.replace(temporary_folder, destination_folder)
    for folder in old_folders:
        try:
            folder.rmdir()
        except OSError:
            pass
    return changed
