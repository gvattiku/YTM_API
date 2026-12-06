from __future__ import annotations

from pathlib import Path


def write_m3u(paths: list[Path], destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text("#EXTM3U\n" + "\n".join(str(path) for path in paths) + "\n", "utf-8")
