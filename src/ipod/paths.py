from pathlib import Path

from .models import LibraryConfig
from .normalize import sanitize_filename


def music_root_for(workspace: Path, library: LibraryConfig) -> Path:
    if library.music_directory.strip():
        return Path(library.music_directory).expanduser()
    return workspace / "output" / "Music" / sanitize_filename(library.grouping or "Desi")
