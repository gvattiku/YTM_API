from __future__ import annotations

from pathlib import Path

import pytest

from ipod.library_state import LibraryState
from ipod.library_sync import LibrarySyncError, library_item, sync_library


class FakeClient:
    """Stands in for YTMusicClient.get_library_songs."""

    def __init__(self, songs: list[dict]):
        self.songs = songs
        self.calls = 0

    def get_library_songs(self, limit=None):
        self.calls += 1
        if isinstance(self.songs, Exception):
            raise self.songs
        return list(self.songs)


def song(video_id: str, title: str = "", artist: str = "Artist") -> dict:
    return {
        "videoId": video_id,
        "title": title or video_id,
        "artists": [{"name": artist}],
        "album": {"name": "Album"},
        "duration_seconds": 200,
        "videoType": "MUSIC_VIDEO_TYPE_ATV",
    }


@pytest.fixture()
def state(tmp_path: Path) -> LibraryState:
    with LibraryState(tmp_path / "state" / "resolution.sqlite3") as opened:
        yield opened


@pytest.fixture()
def music_root(tmp_path: Path) -> Path:
    root = tmp_path / "Music" / "Desi"
    root.mkdir(parents=True)
    return root


def managed_file(state: LibraryState, music_root: Path, video_id: str, name: str) -> Path:
    folder = music_root / "Hindi" / "Album"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name}.m4a"
    path.write_bytes(b"audio")
    state.upsert_track(video_id, {"title": name}, "playlist")
    state.set_track_files(video_id, raw_path=path, output_path=path, codec="aac")
    return path


def test_library_item_skips_entries_without_video_id() -> None:
    assert library_item({"title": "no id"}, position=0) is None
    item = library_item(song("abc", "Song"), position=3)
    assert item is not None
    assert item["video_id"] == "abc"
    assert item["position"] == 3
    assert item["metadata"]["artist"] == "Artist"
    assert item["metadata"]["album"] == "Album"


def test_first_run_records_every_song_as_added(state: LibraryState, music_root: Path) -> None:
    summary = sync_library(client=FakeClient([song("a"), song("b")]), state=state, music_root=music_root)
    assert summary["total"] == 2
    assert summary["added"] == 2
    assert summary["removed"] == 0
    assert state.library_present_ids() == {"a", "b"}
    assert summary["deleted_files"] == 0


def test_second_run_is_idempotent(state: LibraryState, music_root: Path) -> None:
    client = FakeClient([song("a"), song("b")])
    sync_library(client=client, state=state, music_root=music_root)
    summary = sync_library(client=client, state=state, music_root=music_root)
    assert summary == {
        "total": 2,
        "added": 0,
        "removed": 0,
        "unchanged": 2,
        "deleted_files": 0,
        "delete_removed": True,
        "dry_run": False,
        "allow_empty": False,
        "added_ids": [],
        "removed_ids": [],
        "removed_details": [],
    }


def test_removed_song_deletes_managed_file(state: LibraryState, music_root: Path) -> None:
    path = managed_file(state, music_root, "a", "Song A")
    sync_library(client=FakeClient([song("a"), song("b")]), state=state, music_root=music_root)

    summary = sync_library(client=FakeClient([song("b")]), state=state, music_root=music_root)

    assert summary["removed"] == 1
    assert summary["removed_ids"] == ["a"]
    assert summary["deleted_files"] == 1
    assert not path.exists()
    assert not path.parent.exists(), "empty album folder should be pruned"
    assert state.library_present_ids() == {"b"}
    assert "a" in state.library_absent_ids()
    track = state.track("a")
    assert track is not None and track["status"] == "removed"
    removal = state.connection.execute(
        "SELECT * FROM library_removals WHERE video_id='a'"
    ).fetchone()
    assert removal is not None
    assert removal["deleted"] == 1
    assert removal["output_path"] == str(path)


def test_removed_song_without_a_local_file_is_still_recorded(
    state: LibraryState, music_root: Path
) -> None:
    sync_library(client=FakeClient([song("a")]), state=state, music_root=music_root)
    summary = sync_library(
        client=FakeClient([]), state=state, music_root=music_root, allow_empty=True
    )
    assert summary["removed"] == 1
    assert summary["deleted_files"] == 0


def test_keep_removed_leaves_the_file(state: LibraryState, music_root: Path) -> None:
    path = managed_file(state, music_root, "a", "Song A")
    sync_library(client=FakeClient([song("a")]), state=state, music_root=music_root)

    summary = sync_library(
        client=FakeClient([]),
        state=state,
        music_root=music_root,
        delete_removed=False,
        allow_empty=True,
    )

    assert summary["removed"] == 1
    assert summary["deleted_files"] == 0
    assert path.exists()
    removal = state.connection.execute(
        "SELECT * FROM library_removals WHERE video_id='a'"
    ).fetchone()
    assert removal["reason"] == "retained_by_request"
    assert removal["deleted"] == 0


def test_file_outside_music_root_is_never_deleted(
    state: LibraryState, music_root: Path, tmp_path: Path
) -> None:
    outside = tmp_path / "elsewhere" / "Song.m4a"
    outside.parent.mkdir(parents=True)
    outside.write_bytes(b"audio")
    state.upsert_track("a", {"title": "outside"}, "playlist")
    state.set_track_files("a", raw_path=outside, output_path=outside, codec="aac")
    sync_library(client=FakeClient([song("a")]), state=state, music_root=music_root)

    summary = sync_library(
        client=FakeClient([]), state=state, music_root=music_root, allow_empty=True
    )

    assert summary["removed"] == 1
    assert summary["deleted_files"] == 0
    assert outside.exists()


def test_dry_run_writes_nothing_and_deletes_nothing(
    state: LibraryState, music_root: Path
) -> None:
    path = managed_file(state, music_root, "a", "Song A")
    sync_library(client=FakeClient([song("a")]), state=state, music_root=music_root)

    summary = sync_library(
        client=FakeClient([]), state=state, music_root=music_root, dry_run=True
    )

    assert summary["dry_run"] is True
    assert summary["removed"] == 1
    assert summary["removed_ids"] == ["a"]
    assert summary["deleted_files"] == 0
    assert path.exists()
    assert state.library_present_ids() == {"a"}, "dry run must not write the snapshot"


def test_empty_library_with_previous_snapshot_refuses_to_run(
    state: LibraryState, music_root: Path
) -> None:
    sync_library(client=FakeClient([song("a")]), state=state, music_root=music_root)
    with pytest.raises(LibrarySyncError, match="came back empty"):
        sync_library(client=FakeClient([]), state=state, music_root=music_root)
    assert state.library_present_ids() == {"a"}


def test_client_failure_raises_library_sync_error(state: LibraryState, music_root: Path) -> None:
    with pytest.raises(LibrarySyncError, match="Could not read"):
        sync_library(
            client=FakeClient(RuntimeError("401")), state=state, music_root=music_root
        )


def test_re_added_song_returns_to_present(state: LibraryState, music_root: Path) -> None:
    sync_library(client=FakeClient([song("a")]), state=state, music_root=music_root)
    sync_library(client=FakeClient([]), state=state, music_root=music_root, allow_empty=True)
    summary = sync_library(client=FakeClient([song("a")]), state=state, music_root=music_root)
    assert summary["added"] == 1
    assert state.library_present_ids() == {"a"}


def test_allow_empty_deletes_the_whole_library(state: LibraryState, music_root: Path) -> None:
    path = managed_file(state, music_root, "a", "Song A")
    sync_library(client=FakeClient([song("a")]), state=state, music_root=music_root)

    summary = sync_library(
        client=FakeClient([]), state=state, music_root=music_root, allow_empty=True
    )

    assert summary["allow_empty"] is True
    assert summary["removed"] == 1
    assert summary["deleted_files"] == 1
    assert not path.exists()


def test_dry_run_is_allowed_on_an_empty_library(state: LibraryState, music_root: Path) -> None:
    sync_library(client=FakeClient([song("a")]), state=state, music_root=music_root)
    summary = sync_library(
        client=FakeClient([]), state=state, music_root=music_root, dry_run=True
    )
    assert summary["removed"] == 1
    assert summary["dry_run"] is True
