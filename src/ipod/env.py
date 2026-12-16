"""Local-only configuration loaded from a gitignored ``.env`` file.

Every machine-specific path lives here instead of in ``config.yaml`` or in the
source tree, so the repository can be public without exposing the layout of
anyone's home directory.

Resolution order, highest priority first:

1. Real environment variables (never overwritten by the file).
2. ``<PROJECT_ROOT>/.env``, or the file named by ``IPOD_ENV_FILE``.
3. Built-in defaults derived from ``Path.home()``.

Supported keys::

    IPOD_CONFIG                 path to config.yaml
    IPOD_WORKSPACE              state, reports, artwork cache, playlists
    IPOD_MUSIC_DIR              root directory for album folders
    IPOD_INPUT_CSV              default Apple Music CSV
    IPOD_ARCHIVE_FILE           yt-dlp download archive
    IPOD_AUTH_FILE              YouTube Music browser.json / oauth.json
    IPOD_COOKIES_FROM_BROWSER   browser name for yt-dlp --cookies-from-browser
    IPOD_COOKIES_FILE           cookies file for yt-dlp --cookies (preferred)
    IPOD_DOWNLOAD_TIER          auto | standard | premium (see ipod.tiers)

Pacing keys (IPOD_SLEEP_*, IPOD_LIMIT_RATE, IPOD_MAX_PER_*, IPOD_BACKOFF_*,
IPOD_RETRY_ATTEMPTS) are read by ``ipod.pacing``; see ``.env.example``.
"""
from __future__ import annotations

import os
from pathlib import Path

from .models import AppConfig

ENV_FILE_NAME = ".env"
ENV_FILE_VAR = "IPOD_ENV_FILE"


def parse_env_file(path: Path) -> dict[str, str]:
    """Parse a minimal ``.env`` file: ``KEY=VALUE``, ``#`` comments, quotes."""

    values: dict[str, str] = {}
    for raw_line in path.read_text("utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        if "=" not in line:
            continue
        key, _, raw_value = line.partition("=")
        key = key.strip()
        if not key:
            continue
        value = raw_value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        else:
            # Allow an inline comment after an unquoted value.
            hash_index = value.find(" #")
            if hash_index != -1:
                value = value[:hash_index].rstrip()
        values[key] = value
    return values


def find_env_file(project_root: Path | None = None) -> Path | None:
    """Locate the ``.env`` file without guessing outside the project."""

    explicit = os.environ.get(ENV_FILE_VAR, "").strip()
    if explicit:
        candidate = Path(explicit).expanduser()
        return candidate if candidate.is_file() else None
    if project_root is not None:
        candidate = project_root / ENV_FILE_NAME
        if candidate.is_file():
            return candidate
    candidate = Path.cwd() / ENV_FILE_NAME
    return candidate if candidate.is_file() else None


def load_env(project_root: Path | None = None) -> dict[str, str]:
    """Load the ``.env`` file into ``os.environ`` without overriding real env vars."""

    path = find_env_file(project_root)
    if path is None:
        return {}
    values = parse_env_file(path)
    for key, value in values.items():
        if value:
            os.environ.setdefault(key, value)
    return values


def env_value(name: str, default: str = "") -> str:
    """Read a variable, treating an empty string as absent."""

    value = os.environ.get(name, "").strip()
    return value or default


def env_path(name: str, default: Path | None = None) -> Path:
    value = env_value(name)
    if value:
        return Path(value).expanduser()
    if default is None:
        raise ValueError(f"{name} is not set and has no default")
    return default


def apply_config_overrides(config: AppConfig) -> AppConfig:
    """Let ``.env`` values win over ``config.yaml`` for machine-specific paths."""

    music_dir = env_value("IPOD_MUSIC_DIR")
    if music_dir:
        config.library.music_directory = music_dir
    archive_file = env_value("IPOD_ARCHIVE_FILE")
    if archive_file:
        config.acquisition.archive_file = archive_file
    auth_file = env_value("IPOD_AUTH_FILE")
    if auth_file:
        config.youtube_music.auth_file = auth_file
    cookies_file = env_value("IPOD_COOKIES_FILE")
    if cookies_file:
        config.acquisition.cookies_file = cookies_file
    cookies = env_value("IPOD_COOKIES_FROM_BROWSER")
    if cookies:
        config.acquisition.cookies_from_browser = cookies
    return config
