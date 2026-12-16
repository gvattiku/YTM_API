from pathlib import Path

from typer.testing import CliRunner

from ipod.cli import app
from ipod.library_state import LibraryState
from ipod.reconcile import build_plan, render_plan

runner = CliRunner()


def seed(state: LibraryState, tmp_path: Path) -> None:
    state.apply_library_snapshot(
        [{"video_id": v, "metadata": {}} for v in ("new", "low", "high", "gone")], grace_runs=2
    )
    for video_id, kbps in (("low", 130), ("high", 258)):
        path = tmp_path / f"{video_id}.m4a"
        path.write_bytes(b"x")
        state.upsert_track(video_id, {}, "library")
        state.set_track_files(video_id, raw_path=path, output_path=path, codec="aac")
        state.log_acquisition(video_id, {"bitrate_kbps": kbps, "format_id": "x"}, output_path=path)
    state.apply_library_snapshot(
        [{"video_id": v, "metadata": {}} for v in ("new", "low", "high")], grace_runs=2
    )


def test_plan_separates_acquire_upgrade_and_waiting(tmp_path: Path) -> None:
    with LibraryState(tmp_path / "s.sqlite3") as state:
        seed(state, tmp_path)
        plan = build_plan(state, 256)
    assert "new" in plan["acquire"] and "low" not in plan["acquire"]
    assert plan["upgrade"] == ["low"]
    assert plan["awaiting_retirement"] == ["gone"]
    assert "acquire" in render_plan(plan)


def test_explain_shows_lifecycle(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    with LibraryState(workspace / "state" / "resolution.sqlite3") as state:
        seed(state, tmp_path)
    result = runner.invoke(app, ["explain", "gone", "--workspace", str(workspace)])
    assert result.exit_code == 0, result.output
    assert "seen" in result.output and "tombstoned" in result.output


def test_reconcile_command_changes_nothing(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    with LibraryState(workspace / "state" / "resolution.sqlite3") as state:
        seed(state, tmp_path)
    result = runner.invoke(app, ["reconcile", "--workspace", str(workspace)])
    assert result.exit_code == 0, result.output
    assert "awaiting retirement" in result.output
