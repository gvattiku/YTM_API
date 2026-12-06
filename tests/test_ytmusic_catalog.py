from __future__ import annotations

from pathlib import Path

from ipod.models import MatchingConfig, YouTubeMusicConfig
from ipod.ytmusic_catalog import ATV, OMV, CatalogResolver, YTMusicClient, playlist_id


def song(
    video_id: str,
    *,
    video_type: str = ATV,
    title: str = "Butta Bomma",
    duration: int = 198,
) -> dict:
    return {
        "videoId": video_id,
        "title": title,
        "artists": [{"name": "Armaan Malik", "id": "artist"}],
        "album": {"name": "Ala Vaikunthapurramuloo", "id": "album"},
        "duration_seconds": duration,
        "videoType": video_type,
        "isAvailable": True,
        "thumbnails": [{"url": "https://example/art.jpg", "width": 600, "height": 600}],
    }


class FakeAPI:
    def __init__(self, album_tracks: list[dict], search_results: list[dict] | None = None):
        self.album_tracks = album_tracks
        self.search_results = search_results or []
        self.search_calls = 0

    def get_album(self, browse_id: str) -> dict:
        assert browse_id == "album"
        return {
            "title": "Ala Vaikunthapurramuloo",
            "year": "2020",
            "artists": [{"name": "Thaman S"}],
            "thumbnails": [{"url": "https://example/album.jpg", "width": 1200, "height": 1200}],
            "tracks": self.album_tracks,
        }

    def search(self, query: str, *, filter: str, limit: int) -> list[dict]:
        self.search_calls += 1
        assert filter == "songs"
        return self.search_results

    def get_song_credits(self, browse_id: str) -> dict:
        return {"other_sections": [{"localized_title": "Music by", "data": ["Thaman S"]}]}


def resolver(api: FakeAPI) -> CatalogResolver:
    client = YTMusicClient(
        YouTubeMusicConfig(), project_root=Path.cwd(), api=api
    )
    return CatalogResolver(client, MatchingConfig())


def test_playlist_id_accepts_music_url_and_browse_id() -> None:
    assert playlist_id("https://music.youtube.com/playlist?list=PL123") == "PL123"
    assert playlist_id("VLPL123") == "PL123"


def test_atv_is_used_directly_and_enriched_from_album() -> None:
    item = song("audio")
    api = FakeAPI([{**song("audio"), "trackNumber": 4, "creditsBrowseId": "credits"}])
    result = resolver(api).resolve(item, fetch_credits=True)
    assert result.status == "resolved"
    assert result.track is not None
    assert result.track.video_id == "audio"
    assert result.track.resolution == "direct-atv"
    assert result.track.track_number == 4
    assert result.track.year == 2020
    assert result.track.album_artist == "Thaman S"
    assert result.track.composer == "Thaman S"
    assert api.search_calls == 0


def test_music_video_is_substituted_only_with_strict_album_audio() -> None:
    source = song("video", video_type=OMV)
    source["duration_seconds"] = 201
    api = FakeAPI([song("audio", duration=198)])
    result = resolver(api).resolve(source)
    assert result.status == "resolved"
    assert result.track is not None
    assert result.track.video_id == "audio"
    assert result.track.original_video_id == "video"
    assert result.track.resolution == "album-audio-substitution"
    assert api.search_calls == 0


def test_ambiguous_official_audio_is_never_auto_selected() -> None:
    source = song("video", video_type=OMV)
    api = FakeAPI([song("audio-1"), song("audio-2")])
    result = resolver(api).resolve(source)
    assert result.track is None
    assert result.status == "exception"
    assert "ambiguous" in result.reason


def test_user_generated_upload_is_rejected_without_search() -> None:
    source = song("ugc", video_type="MUSIC_VIDEO_TYPE_UGC", title="Butta Bomma Cover")
    api = FakeAPI([], [song("audio")])
    result = resolver(api).resolve(source)
    assert result.track is None
    assert "rejected non-catalog" in result.reason
    assert api.search_calls == 0


def test_duration_mismatch_goes_to_exception_queue() -> None:
    source = song("video", video_type=OMV, duration=198)
    api = FakeAPI([song("wrong", duration=240)])
    result = resolver(api).resolve(source)
    assert result.track is None
    assert result.status == "exception"


def test_unicode_metadata_is_preserved() -> None:
    source = song("telugu")
    source["title"] = "సామజవరగమన"
    source["artists"] = [{"name": "సిద్ శ్రీరామ్"}]
    api = FakeAPI([{**source, "trackNumber": 1}])
    result = resolver(api).resolve(source)
    assert result.track is not None
    assert result.track.title == "సామజవరగమన"
    assert result.track.artists == ["సిద్ శ్రీరామ్"]
