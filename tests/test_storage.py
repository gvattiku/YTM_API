import sqlite3
from pathlib import Path

import pytest
from typer.testing import CliRunner

from ipod.cli import app
from ipod.library_state import LibraryState
from ipod.library_sync import sync_library
from ipod.storage import (
    MARKER_NAME, StoreError, apply_move, file_sha256, init_store, is_available, plan_move, store_kind,
)
from test_library_sync import FakeClient, song  # noqa: E402

runner = CliRunner()


def track(state: LibraryState, root: Path, video_id: str, name: str = "a") -> Path:
    path = root / "Album" / f"{name}.m4a"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"audio-" + video_id.encode())
    state.upsert_track(video_id, {}, "library")
    state.set_track_files(video_id, raw_path=path, output_path=path, codec="aac")
    return path


def test_drive_needs_marker_but_local_does_not(tmp_path: Path) -> None:
    root = tmp_path / "vol"
    root.mkdir()
    assert is_available(root, "local") and is_available(tmp_path / "new", "local")
    assert not is_available(root, "drive")  # empty mount-point directory is not a drive
    init_store(root)
    assert (root / MARKER_NAME).exists() and is_available(root, "drive")
    assert not is_available(tmp_path / "missing", "drive")


def test_invalid_kind_is_rejected(monkeypatch) -> None:
    monkeypatch.setenv("IPOD_STORE_KIND", "cloud")
    with pytest.raises(StoreError):
        store_kind()


def test_move_verifies_hash_updates_ledger_and_never_redownloads(tmp_path: Path) -> None:
    src, dst = tmp_path / "local", tmp_path / "drive"
    init_store(dst)
    with LibraryState(tmp_path / "s.sqlite3") as state:
        original = track(state, src, "v1")
        digest = file_sha256(original)
        plan = plan_move(state, src, dst)
        assert len(plan["items"]) == 1 and not plan["skipped"]
        result = apply_move(state, plan["items"], "drive")
        assert result == {"moved": 1, "failed": 0}
        record = state.track("v1")
        assert record["backend"] == "drive" and record["content_sha256"] == digest
        assert Path(record["output_path"]) == dst / "Album" / "a.m4a"
        assert not original.exists() and Path(record["output_path"]).read_bytes() == b"audio-v1"
        assert [e["event"] for e in state.track_events("v1")] == ["moved"]


def test_move_skips_existing_destination_and_outside_root(tmp_path: Path) -> None:
    src, dst, elsewhere = tmp_path / "local", tmp_path / "drive", tmp_path / "other"
    init_store(dst)
    with LibraryState(tmp_path / "s.sqlite3") as state:
        track(state, src, "v1")
        track(state, elsewhere, "v2", "b")
        (dst / "Album").mkdir()
        (dst / "Album" / "a.m4a").write_bytes(b"already here")
        plan = plan_move(state, src, dst)
        reasons = {s["video_id"]: s["reason"] for s in plan["skipped"]}
        assert reasons == {"v1": "destination exists", "v2": "outside source root"}
        assert plan["items"] == []


def test_unmounted_store_defers_retirement_but_records_the_diff(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("IPOD_STORE_KIND", "drive")
    music = tmp_path / "vol" / "Music"
    init_store(music)
    with LibraryState(tmp_path / "s.sqlite3") as state:
        kept = track(state, music, "b", "b")
        sync_library(client=FakeClient([song("a"), song("b")]), state=state, music_root=music)
        gone = tmp_path / "vol" / "Music"
        gone.rename(tmp_path / "vol" / "Music-away")  # drive unplugged
        result = sync_library(client=FakeClient([song("a")]), state=state, music_root=music)
        assert result["store_available"] is False
        assert result["removed"] == 0 and result["tombstoned"] == 1
        (tmp_path / "vol" / "Music-away").rename(gone)  # drive back
        later = sync_library(client=FakeClient([song("a")]), state=state, music_root=music)
        assert later["removed"] == 1 and later["deleted_files"] == 1
        assert not kept.exists()


def test_store_move_cli_previews_by_default(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    src, dst = tmp_path / "local", tmp_path / "drive"
    init_store(dst)
    config = tmp_path / "config.yaml"
    config.write_text(f"library:\n  music_directory: {src}\n", "utf-8")
    with LibraryState(workspace / "state" / "resolution.sqlite3") as state:
        f = track(state, src, "v1")
    base = ["--workspace", str(workspace), "--config", str(config)]
    preview = runner.invoke(app, ["store", "move", str(dst), *base])
    assert preview.exit_code == 0 and "Preview only" in preview.output and f.exists()
    applied = runner.invoke(app, ["store", "move", str(dst), "--apply", *base])
    assert applied.exit_code == 0, applied.output
    assert not f.exists() and (dst / "Album" / "a.m4a").exists()
    refused = runner.invoke(app, ["store", "move", str(tmp_path / "unmounted"), *base])
    assert refused.exit_code == 1 and "not an initialised drive store" in refused.output
