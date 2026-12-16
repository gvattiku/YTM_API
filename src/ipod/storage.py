"""Where finished audio lives (ADR-011).

The ledger is the library; files are a store behind it. Two kinds are supported:

* ``local``: a directory on this machine, created on demand.
* ``drive``: a directory on a removable or network volume. It counts as available
  only when a marker file written by ``ipod store init`` is present, so an
  unmounted volume can never be mistaken for an empty one, and nothing is ever
  written into a mount-point directory on the internal disk.

Set ``IPOD_STORE_KIND`` in ``.env``. Moving files between roots verifies a content
hash before the source is removed and never re-downloads.
"""
from __future__ import annotations

import hashlib
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .env import env_value
from .library_state import LibraryState

MARKER_NAME = ".ipod-store"
KINDS = ("local", "drive")


class StoreError(RuntimeError):
    pass


def store_kind() -> str:
    kind = env_value("IPOD_STORE_KIND", "local").lower()
    if kind not in KINDS:
        raise StoreError(f"IPOD_STORE_KIND must be one of {', '.join(KINDS)}, got {kind!r}")
    return kind


def is_available(root: Path, kind: str | None = None) -> bool:
    kind = kind or store_kind()
    if kind == "drive":
        return root.is_dir() and (root / MARKER_NAME).is_file()
    # A local root is created on demand, so it is always usable.
    return True


def init_store(root: Path) -> Path:
    """Create the root and the marker. Only call this with the drive mounted."""

    root.mkdir(parents=True, exist_ok=True)
    marker = root / MARKER_NAME
    marker.write_text("ipod-builder store\n", "utf-8")
    return marker


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _inside(path: Path, root: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except ValueError:
        return False
    return True


@dataclass(frozen=True)
class MoveItem:
    video_id: str
    source: Path
    destination: Path


def plan_move(state: LibraryState, source_root: Path, destination_root: Path) -> dict[str, Any]:
    """List what would move, and why anything would be skipped. Reads only."""

    items: list[MoveItem] = []
    skipped: list[dict[str, str]] = []
    for track in state.ready_tracks():
        source = Path(track["output_path"])
        if not _inside(source, source_root):
            skipped.append({"video_id": track["video_id"], "reason": "outside source root"})
            continue
        if not source.is_file():
            skipped.append({"video_id": track["video_id"], "reason": "file missing"})
            continue
        destination = destination_root / source.resolve().relative_to(source_root.resolve())
        if destination.exists():
            skipped.append({"video_id": track["video_id"], "reason": "destination exists"})
            continue
        items.append(MoveItem(track["video_id"], source, destination))
    return {"items": items, "skipped": skipped}


def apply_move(state: LibraryState, items: list[MoveItem], backend: str) -> dict[str, int]:
    """Copy, verify the hash, update the ledger, then remove the source."""

    moved = failed = 0
    for item in items:
        try:
            item.destination.parent.mkdir(parents=True, exist_ok=True)
            digest = file_sha256(item.source)
            shutil.copy2(item.source, item.destination)
            if file_sha256(item.destination) != digest:
                item.destination.unlink(missing_ok=True)
                raise StoreError("hash mismatch after copy")
            state.relocate_track(item.video_id, item.destination, backend, digest)
            state.log_event(item.video_id, "moved", f"to {backend}")
            item.source.unlink()
            moved += 1
        except (OSError, StoreError):
            failed += 1
    return {"moved": moved, "failed": failed}
