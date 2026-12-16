import subprocess
from pathlib import Path

import pytest

from ipod.downloader import download
from ipod.library_state import LibraryState
from ipod.models import AppConfig
from ipod.pacing import Pacer, PacingSettings
from ipod.tiers import TierError, resolve
from ipod.upgrade import UpgradeError, candidates, run_upgrade
from tests.test_quality import make_m4a


def test_standard_download_carries_no_credentials(tmp_path: Path) -> None:
    seen: list[list[str]] = []

    def runner(cmd, **kw):
        seen.append(cmd)
        return subprocess.CompletedProcess(cmd, 1, "", "boom")

    with pytest.raises(Exception):
        download("u", tmp_path / "x.%(ext)s", runner=runner, retries=0)
    assert "--cookies" not in seen[0] and "--cookies-from-browser" not in seen[0]
    with pytest.raises(Exception):
        download("u", tmp_path / "x.%(ext)s", runner=runner, retries=0, cookies_file="/c.txt")
    assert "--cookies" in seen[1]


def test_tier_policy(monkeypatch) -> None:
    config = AppConfig()
    assert resolve(config.acquisition).tier == "standard"
    config.acquisition.cookies_file = "/c.txt"
    assert resolve(config.acquisition).tier == "premium"
    monkeypatch.setenv("IPOD_DOWNLOAD_TIER", "standard")
    assert resolve(config.acquisition).cookies_file == ""
    monkeypatch.setenv("IPOD_DOWNLOAD_TIER", "premium")
    config.acquisition.cookies_file = ""
    with pytest.raises(TierError):
        resolve(config.acquisition)


def _seed(tmp_path: Path, kbps: int = 128, logged: int = 100) -> tuple[LibraryState, Path]:
    state = LibraryState(tmp_path / "s.sqlite3")
    state.apply_library_snapshot([{"video_id": "v1", "metadata": {}}], grace_runs=2)
    path = make_m4a(tmp_path / "music" / "v1.m4a", kbps)
    state.upsert_track("v1", {}, "library")
    state.set_track_files("v1", raw_path=path, output_path=path, codec="aac")
    state.log_acquisition("v1", {"bitrate_kbps": logged, "tier": "standard"}, output_path=path)
    return state, path


def _runner(kbps: int):
    def runner(cmd, **kw):
        template = next(a for a in cmd if "%(ext)s" in a)
        make_m4a(Path(template.replace("%(ext)s", "m4a")), kbps)
        return subprocess.CompletedProcess(cmd, 0, "itag=141\n", "")
    return runner


def _pacer(state: LibraryState) -> Pacer:
    return Pacer(PacingSettings(sleep_mean_seconds=0, sleep_sigma_seconds=0, sleep_min_seconds=0,
                                sleep_max_seconds=0, sleep_requests=0), sleep=lambda s: None)


def test_upgrade_requires_credentials(tmp_path: Path) -> None:
    state, _ = _seed(tmp_path)
    with pytest.raises(UpgradeError):
        run_upgrade(state, AppConfig(), tmp_path / "ws", _pacer(state), target_kbps=256, limit=5)


def test_upgrade_replaces_file_keeps_old_and_logs(tmp_path: Path) -> None:
    from mutagen.mp4 import MP4
    state, path = _seed(tmp_path)
    audio = MP4(path); audio["\xa9nam"] = ["Keep Me"]; audio.save()
    config = AppConfig(); config.acquisition.cookies_file = "/c.txt"
    assert [c["video_id"] for c in candidates(state, 256)] == ["v1"]
    result = run_upgrade(state, config, tmp_path / "ws", _pacer(state), target_kbps=256, limit=5,
                         download_runner=_runner(256))
    assert result.upgraded == ["v1"], result
    assert MP4(path)["\xa9nam"] == ["Keep Me"]
    assert (tmp_path / "ws" / "replaced").glob("v1-*k.m4a")
    assert list((tmp_path / "ws" / "replaced").glob("v1-*k.m4a"))
    assert state.latest_acquisitions()[0]["bitrate_kbps"] > 100
    assert not (tmp_path / "ws" / "upgrade" / "v1").exists()


def test_upgrade_leaves_file_alone_when_no_gain(tmp_path: Path) -> None:
    state, path = _seed(tmp_path, logged=128)
    before = path.read_bytes()
    config = AppConfig(); config.acquisition.cookies_file = "/c.txt"
    result = run_upgrade(state, config, tmp_path / "ws", _pacer(state), target_kbps=256, limit=5,
                         download_runner=_runner(128))
    assert result.kept == ["v1"] and path.read_bytes() == before
