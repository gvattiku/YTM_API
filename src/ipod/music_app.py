from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Callable


class MusicAppError(RuntimeError):
    pass


def sync_playlist(
    playlist_name: str,
    tracks: list[tuple[str, Path, str] | tuple[str, Path, str, int]],
    *,
    script_path: Path,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> dict[str, str]:
    """Import by stable marker and rebuild one namespaced Music playlist in order."""
    if not script_path.exists():
        raise MusicAppError(f"Missing Music automation script: {script_path}")
    safe_name = playlist_name.replace("\n", " ").replace("\r", " ").replace("\t", " ").strip()
    command = ["osascript", str(script_path), safe_name]
    for entry in tracks:
        video_id, path, persistent_id = entry[:3]
        confidence_stars = entry[3] if len(entry) == 4 else 0
        if not path.exists():
            raise MusicAppError(f"Cannot import missing file: {path}")
        command.extend([
            str(path.resolve()), f"desi-ipod:{video_id}", persistent_id,
            str(confidence_stars),
        ])
    try:
        result = runner(command, capture_output=True, text=True, check=False, timeout=45)
    except subprocess.TimeoutExpired as exc:
        raise MusicAppError("Music.app did not finish the managed playlist import in 45 seconds") from exc
    if result.returncode:
        raise MusicAppError(result.stderr.strip() or "Music.app automation failed")
    persistent_ids: dict[str, str] = {}
    for line in result.stdout.splitlines():
        marker, separator, persistent_id = line.partition("\t")
        if separator and marker.startswith("desi-ipod:"):
            persistent_ids[marker.removeprefix("desi-ipod:")] = persistent_id.strip()
    return persistent_ids
