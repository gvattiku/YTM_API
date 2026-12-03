from __future__ import annotations

import subprocess
from pathlib import Path

from ipod.music_app import sync_playlist


def test_music_app_uses_markers_and_returns_persistent_ids(tmp_path: Path) -> None:
    script = tmp_path / "music.applescript"
    script.write_text("on run argv\nend run\n", "utf-8")
    audio = tmp_path / "song.m4a"
    audio.write_bytes(b"audio")
    captured: list[str] = []

    def runner(command, **kwargs):
        captured.extend(command)
        return subprocess.CompletedProcess(command, 0, "desi-ipod:abc\tABC123\n", "")

    result = sync_playlist(
        "Desi iPod - Telugu",
        [("abc", audio, "KNOWN123")],
        script_path=script,
        runner=runner,
    )
    assert result == {"abc": "ABC123"}
    assert captured[-4:] == [str(audio.resolve()), "desi-ipod:abc", "KNOWN123", "0"]
