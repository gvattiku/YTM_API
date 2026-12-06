from pathlib import Path

from typer.testing import CliRunner

from ipod.cli import app
from ipod.library_state import LibraryState
from ipod.models import AppConfig, Track
from ipod.sync import run_sync
from ipod.ytmusic_catalog import ATV, CatalogResolver, YTMusicClient


class SongsCatalog:
    def search(self, query, *, filter, limit):
        assert filter == "songs"
        exact = {
            "videoId": "official001",
            "resultType": "song",
            "videoType": ATV,
            "title": query.removesuffix(" Film"),
            "album": {"name": "Film (Original Motion Picture Soundtrack)", "id": "album"},
            "artists": [{"name": "Singer"}],
            "duration_seconds": 180,
        }
        if query.startswith("Ambiguous"):
            return [exact, {**exact, "videoId": "official002"}]
        if query.startswith("Music Video"):
            return [{**exact, "videoType": "MUSIC_VIDEO_TYPE_OMV"}]
        return [
            {**exact, "videoId": "official002", "title": exact["title"] + " (Remix)"},
            {**exact, "videoId": "official003", "artists": [{"name": "Another Singer"}]},
            {**exact, "videoId": "official004", "duration_seconds": 205},
            exact,
        ]

    def get_album(self, _):
        return {"title": "Film", "year": "2009", "tracks": []}


def test_csv_sync_orders_rows_and_skips_uncertain_recordings(tmp_path: Path):
    source = tmp_path / "songs.csv"
    original = (
        "title,artist,album,duration\n"
        "తెలుగు,Singer,Film,3:00\n"
        "Ambiguous,Singer,Film,3:00\n"
        "Music Video,Singer,Film,3:00\n"
    )
    source.write_text(original, "utf-8")
    config = AppConfig()
    config.acquisition.enabled = True
    config.music_app.enabled = True
    with LibraryState(tmp_path / "state" / "resolution.sqlite3") as state:
        def unexpected_runner(*args, **kwargs):
            raise AssertionError("Catalog discovery should only use the injected API")

        summary, exceptions, _ = run_sync(
            project_root=tmp_path,
            workspace=tmp_path,
            config=config,
            csv_source=source,
            ytmusic_api=SongsCatalog(),
            download_runner=unexpected_runner,
            music_runner=unexpected_runner,
        )
        rows = state.connection.execute(
            "SELECT resolved_video_id FROM sync_playlist_items ORDER BY position"
        ).fetchall()
        assert [row[0] for row in rows] == ["official001", None, None]
        assert state.track("official001")["metadata"]["title"] == "తెలుగు"
    assert summary.resolved == 1
    assert summary.exceptions == 2
    assert summary.failed == 0
    assert "2 official recordings" in exceptions.read_text("utf-8")
    assert source.read_text("utf-8") == original


def test_authorized_csv_cli_works_without_configured_playlists(tmp_path: Path, monkeypatch):
    source = tmp_path / "songs.csv"
    source.touch()
    config = tmp_path / "config.yaml"
    config.write_text("{}", "utf-8")
    called = {}

    def fake_sync(**kwargs):
        from ipod.sync import SyncSummary
        called.update(kwargs)
        return SyncSummary(), source, source

    monkeypatch.setattr("ipod.cli.run_sync", fake_sync)
    command = ["sync-csv", str(source), "--config", str(config)]
    for args, expected in [(command, False), (command + ["--authorized"], True)]:
        result = CliRunner().invoke(app, args)
        assert result.exit_code == 0, result.output
        assert called["csv_source"] == source
        assert called["csv_authorized"] is expected
        assert called["dry_run"] is not expected


def test_soundtrack_single_matches_explicit_film_and_album_track_credit(tmp_path: Path):
    class SoundtrackCatalog:
        def search(self, *args, **kwargs):
            return [{
                "videoId": "official001",
                "resultType": "song",
                "videoType": ATV,
                "title": 'Song (From "Film")',
                "album": {"name": 'Song (From "Film")', "id": "album"},
                "artists": [{"name": "Composer"}],
                "duration_seconds": 180,
            }]

        def get_album(self, _):
            return {"tracks": [{"videoId": "official001", "creditsBrowseId": "credit"}]}

        def get_song_credits(self, _):
            return {"performed_by": {"data": ["Singer"]}}

    config = AppConfig()
    resolver = CatalogResolver(
        YTMusicClient(config.youtube_music, project_root=tmp_path, api=SoundtrackCatalog()),
        config.matching,
    )
    row = Track(source_row_id="row", title="Song", album="Film", artist="Singer", duration_seconds=180)
    result = resolver.resolve_csv_row(row)
    assert result.track and result.track.artists == ["Singer"]
    assert resolver.resolve_csv_row(row.model_copy(update={"album": "Another Film"})).track is None


def test_csv_fallback_requires_same_language_for_soundtrack_suffix(tmp_path: Path):
    class SoundtrackCatalog:
        def search(self, *args, **kwargs):
            return [{
                "videoId": "official001",
                "resultType": "song",
                "videoType": ATV,
                "title": 'Song [From "Film"]',
                "album": {"name": "Film (Telugu)", "id": "album"},
                "artists": [{"name": "Composer | Singer"}],
                "duration_seconds": 180,
            }]

        def get_album(self, _):
            return {"title": "Film (Telugu)", "tracks": []}

    config = AppConfig()
    resolver = CatalogResolver(
        YTMusicClient(config.youtube_music, project_root=tmp_path, api=SoundtrackCatalog()),
        config.matching,
    )
    row = Track(source_row_id="row", title="Song", album="Film", artist="Singer",
                language="Telugu", duration_seconds=180)
    result = resolver.resolve_csv_row(row)
    assert result.track and result.track.artists == ["Composer", "Singer"]
    assert resolver.resolve_csv_row(row.model_copy(update={"language": "Tamil"})).track is None


def test_csv_resolver_retries_with_full_artist_and_album_query(tmp_path: Path):
    candidate = {
        "videoId": "official001", "resultType": "song", "videoType": ATV,
        "title": "Song", "album": {"name": "Film", "id": "album"},
        "artists": [{"name": "Singer"}], "duration_seconds": 180,
    }

    class ThirdQueryCatalog:
        calls = []

        def search(self, query, *, filter, limit):
            self.calls.append(query)
            return [candidate] if len(self.calls) == 3 else []

        def get_album(self, _):
            return {"title": "Film", "tracks": []}

        def get_song_credits(self, _):
            return {}

    api = ThirdQueryCatalog()
    config = AppConfig()
    resolver = CatalogResolver(
        YTMusicClient(config.youtube_music, project_root=tmp_path, api=api), config.matching
    )
    row = Track(
        source_row_id="row", title="Song", album="Film", artist="Singer",
        duration_seconds=180,
    )
    result = resolver.resolve_csv_row(row)
    assert result.track and result.track.video_id == "official001"
    assert api.calls == ["Song Film", "Song Singer", "Song Singer Film"]
