import subprocess
from pathlib import Path

from typer.testing import CliRunner

from ipod.cli import app
from ipod.library_state import LibraryState
from ipod.quality import bucket, build_report, measure, render_report

runner = CliRunner()


def make_m4a(path: Path, kbps: int) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i", "sine=frequency=440:duration=1",
         "-c:a", "aac", "-b:a", f"{kbps}k", str(path)],
        check=True,
    )
    return path


def test_measure_reports_what_is_in_the_file(tmp_path: Path) -> None:
    q = measure(make_m4a(tmp_path / "a.m4a", 128), format_id="140", method="aac-copy", tier="standard")
    assert q["codec"] == "aac" and q["format_id"] == "140"
    assert 100 <= q["bitrate_kbps"] <= 160
    assert q["tier"] == "standard" and q["channels"] >= 1


def test_bucket_has_a_margin_around_the_target() -> None:
    assert bucket(258, 256) == "at-target"
    assert bucket(250, 256) == "at-target"
    assert bucket(130, 256) == "below-160"
    assert bucket(192, 256) == "160-target"
    assert bucket(0, 256) == "unknown"


def test_report_counts_candidates_and_transcodes() -> None:
    rows = [
        {"video_id": "a", "bitrate_kbps": 258, "format_id": "141", "method": "aac-copy"},
        {"video_id": "b", "bitrate_kbps": 130, "format_id": "140", "method": "aac-copy"},
        {"video_id": "c", "bitrate_kbps": 192, "format_id": "251", "method": "opus-to-aac"},
    ]
    report = build_report(rows, 256, ready_ids={"a", "b", "c", "d"})
    assert report["share_at_target"] == round(1 / 3, 3)
    assert report["transcoded"] == 1
    assert {c["video_id"] for c in report["upgrade_candidates"]} == {"b", "c"}
    assert report["tracks_without_measurement"] == 1
    assert "141" in render_report(report)


def test_acquisition_log_is_append_only_and_latest_wins(tmp_path: Path) -> None:
    with LibraryState(tmp_path / "s.sqlite3") as state:
        state.log_acquisition("v", {"bitrate_kbps": 130, "format_id": "140"}, output_path=tmp_path / "x")
        state.log_acquisition("v", {"bitrate_kbps": 258, "format_id": "141"}, output_path=tmp_path / "x")
        count = state.connection.execute("SELECT COUNT(*) FROM acquisition_log").fetchone()[0]
        assert count == 2  # history is kept for later comparison
        latest = state.latest_acquisitions()
        assert len(latest) == 1 and latest[0]["format_id"] == "141"


def test_quality_report_scan_measures_existing_files(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    audio = make_m4a(tmp_path / "music" / "a.m4a", 128)
    with LibraryState(workspace / "state" / "resolution.sqlite3") as state:
        with state.connection:
            state.connection.execute(
                "INSERT INTO sync_tracks(video_id, metadata_json, source_type, status, output_path, updated_at) "
                "VALUES('v1', '{}', 'library', 'ready', ?, 'now')", (str(audio),)
            )
    result = runner.invoke(app, ["quality-report", "--workspace", str(workspace), "--scan"])
    assert result.exit_code == 0, result.output
    assert "Measured 1 existing" in result.output
    assert (workspace / "output" / "Reports" / "quality-report.json").exists()
