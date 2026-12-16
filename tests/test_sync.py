from __future__ import annotations

import sqlite3
import subprocess
from pathlib import Path

from ipod.models import AppConfig, YouTubeMusicPlaylistConfig
from ipod.sync import run_sync
from ipod.validator import validate_m4a
from ipod.ytmusic_catalog import ATV, OMV


class FakeAPI:
    def get_playlist(self, playlist_id: str, limit=None) -> dict:
        return {
            "id": playlist_id,
            "title": f"Playlist {playlist_id}",
            "tracks": [
                {
                    "videoId": "same-audio",
                    "setVideoId": f"set-{playlist_id}",
                    "title": "Vaarayo Vaarayo",
                    "artists": [{"name": "P. Unnikrishnan"}],
                    "album": {"name": "Aadhavan", "id": "album"},
                    "duration_seconds": 317,
                    "videoType": ATV,
                    "isAvailable": True,
                }
            ],
        }

    def get_album(self, browse_id: str) -> dict:
        return {
            "title": "Aadhavan",
            "year": "2009",
            "artists": [{"name": "Harris Jayaraj"}],
            "tracks": [
                {
                    "videoId": "same-audio",
                    "title": "Vaarayo Vaarayo",
                    "artists": [{"name": "P. Unnikrishnan"}],
                    "album": {"name": "Aadhavan", "id": "album"},
                    "duration_seconds": 317,
                    "trackNumber": 2,
                }
            ],
        }


def test_incremental_sync_deduplicates_audio_and_preserves_playlist_order(tmp_path: Path) -> None:
    config = AppConfig()
    config.youtube_music.playlists = [
        YouTubeMusicPlaylistConfig(id="one"),
        YouTubeMusicPlaylistConfig(id="two"),
    ]
    workspace = tmp_path / "workspace"
    for _ in range(2):
        summary, exceptions, report = run_sync(
            project_root=tmp_path,
            workspace=workspace,
            config=config,
            dry_run=True,
            ytmusic_api=FakeAPI(),
        )
        assert summary.playlist_entries == 2
        assert summary.resolved == 2
        assert summary.unique_tracks == 1
        assert summary.exceptions == 0
        assert exceptions.exists()
        assert report.exists()

    database = workspace / "state" / "resolution.sqlite3"
    connection = sqlite3.connect(database)
    assert connection.execute("SELECT COUNT(*) FROM sync_tracks").fetchone()[0] == 1
    assert connection.execute("SELECT COUNT(*) FROM sync_playlist_items").fetchone()[0] == 2
    assert connection.execute("SELECT COUNT(*) FROM sync_runs").fetchone()[0] == 2
    connection.close()


class DiverseIndianAPI:
    albums = {
        "telugu-album": {
            "title": "Ala Vaikunthapurramuloo",
            "year": "2020",
            "artists": [{"name": "Thaman S"}],
            "tracks": [
                {
                    "videoId": "telugu-audio",
                    "title": "Butta Bomma",
                    "artists": [{"name": "Armaan Malik"}],
                    "album": {"name": "Ala Vaikunthapurramuloo", "id": "telugu-album"},
                    "duration_seconds": 198,
                }
            ],
        },
        "hindi-album": {
            "title": "Jab We Met",
            "year": "2007",
            "artists": [{"name": "Pritam"}],
            "tracks": [
                {
                    "videoId": "hindi-audio",
                    "title": "Tum Se Hi",
                    "artists": [{"name": "Mohit Chauhan"}],
                    "album": {"name": "Jab We Met", "id": "hindi-album"},
                    "duration_seconds": 321,
                }
            ],
        },
        "tamil-album": {
            "title": "Aadhavan",
            "year": "2009",
            "artists": [{"name": "Harris Jayaraj"}],
            "tracks": [],
        },
    }

    def get_playlist(self, playlist_id: str, limit=None) -> dict:
        return {
            "id": playlist_id,
            "title": "Telugu Hindi Tamil QA",
            "tracks": [
                {
                    "videoId": "telugu-audio",
                    "setVideoId": "one",
                    "title": "Butta Bomma",
                    "artists": [{"name": "Armaan Malik"}],
                    "album": {"name": "Ala Vaikunthapurramuloo", "id": "telugu-album"},
                    "duration_seconds": 198,
                    "videoType": ATV,
                    "isAvailable": True,
                },
                {
                    "videoId": "hindi-video",
                    "setVideoId": "two",
                    "title": "Tum Se Hi",
                    "artists": [{"name": "Mohit Chauhan"}],
                    "album": {"name": "Jab We Met", "id": "hindi-album"},
                    "duration_seconds": 321,
                    "videoType": OMV,
                    "isAvailable": True,
                },
                {
                    "videoId": "tamil-cover",
                    "setVideoId": "three",
                    "title": "Vaarayo Vaarayo Cover",
                    "artists": [{"name": "Unknown uploader"}],
                    "album": {"name": "Aadhavan", "id": "tamil-album"},
                    "duration_seconds": 317,
                    "videoType": "MUSIC_VIDEO_TYPE_UGC",
                    "isAvailable": True,
                },
            ],
        }

    def get_album(self, browse_id: str) -> dict:
        return self.albums[browse_id]

    def search(self, query: str, *, filter: str, limit: int) -> list[dict]:
        return []


def test_diverse_indian_playlist_keeps_order_and_queues_bad_recording(tmp_path: Path) -> None:
    config = AppConfig()
    config.youtube_music.playlists = [YouTubeMusicPlaylistConfig(id="qa")]
    workspace = tmp_path / "workspace"
    summary, _, _ = run_sync(
        project_root=tmp_path,
        workspace=workspace,
        config=config,
        dry_run=True,
        ytmusic_api=DiverseIndianAPI(),
    )
    assert summary.resolved == 2
    assert summary.exceptions == 1
    connection = sqlite3.connect(workspace / "state" / "resolution.sqlite3")
    rows = connection.execute(
        "SELECT position, original_video_id, resolved_video_id, resolution_status "
        "FROM sync_playlist_items ORDER BY position"
    ).fetchall()
    assert rows == [
        (0, "telugu-audio", "telugu-audio", "resolved"),
        (1, "hindi-video", "hindi-audio", "resolved"),
        (2, "tamil-cover", None, "exception"),
    ]
    connection.close()


def test_end_to_end_authorized_sync_is_idempotent(tmp_path: Path) -> None:
    config = AppConfig()
    config.youtube_music.playlists = [
        YouTubeMusicPlaylistConfig(id="one", authorized_to_download=True)
    ]
    config.acquisition.enabled = True
    workspace = tmp_path / "workspace"
    download_calls = 0

    def download_runner(command, **kwargs):
        nonlocal download_calls
        download_calls += 1
        template = Path(command[command.index("-o") + 1])
        output = Path(str(template).replace("%(ext)s", "m4a"))
        output.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [
                "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i",
                "sine=frequency=440:duration=0.2", "-c:a", "aac", "-b:a", "128k",
                str(output),
            ],
            check=True,
        )
        return subprocess.CompletedProcess(command, 0, str(output) + "\n", "")

    first, _, _ = run_sync(
        project_root=tmp_path,
        workspace=workspace,
        config=config,
        ytmusic_api=FakeAPI(),
        download_runner=download_runner,
    )
    second, _, _ = run_sync(
        project_root=tmp_path,
        workspace=workspace,
        config=config,
        ytmusic_api=FakeAPI(),
        download_runner=download_runner,
    )
    assert first.new_downloads == 1
    assert second.new_downloads == 0
    assert second.reused_files == 1
    assert download_calls == 1
    outputs = list((workspace / "output" / "Music").rglob("*.m4a"))
    assert len(outputs) == 1
    assert validate_m4a(outputs[0]) == []
    playlist = workspace / "output" / "Playlists" / "Playlist one.m3u8"
    assert playlist.read_text("utf-8").splitlines() == ["#EXTM3U", str(outputs[0])]


def _authorized_config() -> AppConfig:
    config = AppConfig()
    config.youtube_music.playlists = [
        YouTubeMusicPlaylistConfig(id="one", authorized_to_download=True)
    ]
    config.acquisition.enabled = True
    return config


def test_bot_check_stops_the_run_and_defers_instead_of_failing(tmp_path: Path) -> None:
    calls = 0

    def blocked_runner(command, **kwargs):
        nonlocal calls
        calls += 1
        return subprocess.CompletedProcess(
            command, 1, "", "ERROR: Sign in to confirm you're not a bot"
        )

    workspace = tmp_path / "workspace"
    summary, _, report = run_sync(
        project_root=tmp_path, workspace=workspace, config=_authorized_config(),
        ytmusic_api=FakeAPI(), download_runner=blocked_runner,
    )
    assert summary.stopped_reason == "bot-check"
    assert summary.failed == 0 and summary.deferred == 1
    assert summary.pacing["blocked_until"]
    assert "bot-check" in report.read_text("utf-8")

    # A rerun before the backoff window ends must not touch the provider.
    again, _, _ = run_sync(
        project_root=tmp_path, workspace=workspace, config=_authorized_config(),
        ytmusic_api=FakeAPI(), download_runner=blocked_runner,
    )
    assert again.stopped_reason == "backoff-active"
    assert calls == 1


def test_run_cap_defers_remaining_tracks(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("IPOD_MAX_PER_RUN", "0")
    summary, _, _ = run_sync(
        project_root=tmp_path, workspace=tmp_path / "workspace", config=_authorized_config(),
        ytmusic_api=FakeAPI(), download_runner=lambda *a, **k: (_ for _ in ()).throw(AssertionError),
    )
    assert summary.stopped_reason == "run-cap"
    assert summary.deferred == 1 and summary.new_downloads == 0


def test_sync_logs_the_format_and_bitrate_actually_received(tmp_path: Path) -> None:
    def runner_141(command, **kwargs):
        template = Path(command[command.index("-o") + 1])
        output = Path(str(template).replace("%(ext)s", "m4a"))
        output.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "sine=frequency=440:duration=0.5",
             "-c:a", "aac", "-b:a", "128k", str(output)],
            check=True,
        )
        return subprocess.CompletedProcess(command, 0, f"{output}\nitag=140\n", "")

    workspace = tmp_path / "workspace"
    run_sync(
        project_root=tmp_path, workspace=workspace, config=_authorized_config(),
        ytmusic_api=FakeAPI(), download_runner=runner_141,
    )
    connection = sqlite3.connect(workspace / "state" / "resolution.sqlite3")
    row = connection.execute(
        "SELECT format_id, codec, bitrate_kbps, method FROM acquisition_log"
    ).fetchone()
    assert row[0] == "140" and row[1] == "aac" and row[3] == "aac-copy"
    assert 90 <= row[2] <= 160


def test_unmounted_drive_blocks_downloads_instead_of_writing_to_the_internal_disk(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("IPOD_STORE_KIND", "drive")
    config = _authorized_config()
    config.library.music_directory = str(tmp_path / "Volumes" / "Missing")
    summary, _, _ = run_sync(
        project_root=tmp_path, workspace=tmp_path / "ws", config=config, ytmusic_api=FakeAPI(),
        download_runner=lambda *a, **k: (_ for _ in ()).throw(AssertionError("must not download")),
    )
    assert summary.stopped_reason == "store-unavailable" and summary.deferred == 1
    assert not (tmp_path / "Volumes").exists()
