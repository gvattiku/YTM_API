from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field


class AudioConfig(BaseModel):
    final_format: str = "m4a"
    codec: str = "aac"
    target_bitrate_kbps: int = 192
    sample_rate_hz: int = 44_100
    channels: int = 2
    loudness_normalization: bool = False
    avoid_unnecessary_transcoding: bool = True


class ArtworkConfig(BaseModel):
    size_px: int = 500
    format: str = "jpeg"
    prefer_square: bool = True


class MatchingConfig(BaseModel):
    auto_approve_threshold: float = 92
    review_threshold: float = 76
    duration_tolerance_seconds: int = 8
    prefer_official_audio: bool = True
    prefer_topic_channels: bool = True
    candidate_count: int = 5
    max_concurrency: int = 3
    retries: int = 3
    backoff_seconds: float = 1.0
    reject_keywords: list[str] = Field(default_factory=list)
    substitution_min_score: float = 90
    substitution_min_margin: float = 5


class YouTubeMusicPlaylistConfig(BaseModel):
    id: str
    name: str = ""
    authorized_to_download: bool = False


class YouTubeMusicConfig(BaseModel):
    auth_file: str = ""
    language: str = "en"
    location: str = "US"
    playlists: list[YouTubeMusicPlaylistConfig] = Field(default_factory=list)


class AcquisitionConfig(BaseModel):
    enabled: bool = False
    cookies_from_browser: str = ""
    # Netscape-format cookies file, preferred over reading a live browser profile.
    cookies_file: str = ""
    retries: int = 3
    max_concurrency: int = Field(default=4, ge=1, le=8)
    archive_file: str = "~/Music/.ipod-builder/state/yt-dlp-archive.txt"


class MusicAppConfig(BaseModel):
    enabled: bool = False
    playlist_prefix: str = "Desi iPod - "


class LibraryConfig(BaseModel):
    grouping: str = "Desi"
    # Directory containing album folders. Blank keeps the legacy workspace path.
    music_directory: str = ""
    default_genre: str = "Indian"
    folder_template: str = "{language}/{album}"
    filename_template: str = "{track_number:02d} - {title}.m4a"
    # When a song leaves the YouTube Music library, delete the managed local
    # file too. library-sync --keep-removed overrides this per run.
    remove_deleted: bool = True


class AppConfig(BaseModel):
    audio: AudioConfig = Field(default_factory=AudioConfig)
    artwork: ArtworkConfig = Field(default_factory=ArtworkConfig)
    matching: MatchingConfig = Field(default_factory=MatchingConfig)
    library: LibraryConfig = Field(default_factory=LibraryConfig)
    youtube_music: YouTubeMusicConfig = Field(default_factory=YouTubeMusicConfig)
    acquisition: AcquisitionConfig = Field(default_factory=AcquisitionConfig)
    music_app: MusicAppConfig = Field(default_factory=MusicAppConfig)

    @classmethod
    def from_yaml(cls, path: Path) -> "AppConfig":
        return cls.model_validate(yaml.safe_load(path.read_text("utf-8")) or {})


class Track(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    source_row_id: str
    title: str = ""
    artist: str = ""
    album_artist: str = ""
    album: str = ""
    composer: str = ""
    language: str = ""
    genre: str = ""
    year: int | None = None
    track_number: int | None = None
    disc_number: int | None = None
    duration_seconds: float | None = None
    date_added: date | datetime | str | None = None
    source_service: str = "apple_music_csv"
    source_url: str = ""
    selected_video_id: str = ""
    selected_video_url: str = ""
    match_score: float | None = None
    match_status: Literal[
        "unresolved", "review-needed", "approved", "downloaded", "tagged", "failed"
    ] = "unresolved"
    artwork_url: str = ""
    artwork_path: str = ""
    output_path: str = ""
    notes: str = ""
    original_source_row: dict[str, Any] = Field(default_factory=dict, exclude=True)


# The original row is serialized separately as JSON for CSV interoperability.
# Writing the dictionary field directly produces a Python repr that cannot be
# reliably parsed on reload.
CANONICAL_COLUMNS = [
    field for field in Track.model_fields if field != "original_source_row"
]
