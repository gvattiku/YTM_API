import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from ipod.downloader import DownloadError, download
from ipod.library_state import LibraryState
from ipod.pacing import (
    BotCheckError,
    DownloadStopped,
    Pacer,
    PacingSettings,
    PacingStore,
    backoff_minutes,
    gaussian_seconds,
    looks_like_bot_check,
)


def settings(**kw) -> PacingSettings:
    base = dict(sleep_mean_seconds=10, sleep_sigma_seconds=3, sleep_min_seconds=4, sleep_max_seconds=20)
    base.update(kw)
    return PacingSettings(**base)


def test_gaussian_sleep_is_clipped_and_not_constant():
    rng = random.Random(1)
    s = settings()
    draws = [gaussian_seconds(s, rng) for _ in range(500)]
    assert all(s.sleep_min_seconds <= d <= s.sleep_max_seconds for d in draws)
    assert len({round(d, 3) for d in draws}) > 100


def test_backoff_grows_with_attempt_and_has_a_floor():
    rng = random.Random(2)
    s = settings(backoff_base_minutes=60)
    first = [backoff_minutes(s, 0, rng) for _ in range(200)]
    second = [backoff_minutes(s, 1, rng) for _ in range(200)]
    assert min(first) >= 30
    assert min(second) >= 60
    assert sum(second) / 200 > sum(first) / 200


def test_first_download_does_not_sleep_later_ones_do():
    sleeps = []
    pacer = Pacer(settings(), sleep=sleeps.append, rng=random.Random(3))
    with pacer.slot():
        pass
    assert sleeps == []
    with pacer.slot():
        pass
    assert len(sleeps) == 1 and 4 <= sleeps[0] <= 20
    assert pacer.report()["downloads_started"] == 2


def test_run_cap_stops_further_downloads():
    pacer = Pacer(settings(max_per_run=2), sleep=lambda _: None)
    for _ in range(2):
        with pacer.slot():
            pass
    with pytest.raises(DownloadStopped) as stop:
        with pacer.slot():
            pass
    assert stop.value.reason == "run-cap"


def test_day_cap_persists_across_runs(tmp_path: Path):
    with LibraryState(tmp_path / "s.sqlite3"):
        state = PacingStore(tmp_path / "s.sqlite3")
        first = Pacer(settings(max_per_day=2), state=state, sleep=lambda _: None)
        for _ in range(2):
            with first.slot():
                pass
        second = Pacer(settings(max_per_day=2), state=state, sleep=lambda _: None)
        assert second.preflight() == "day-cap"


def test_zero_cap_disables_downloads():
    assert Pacer(settings(max_per_run=0)).preflight() == "run-cap"


def test_bot_check_blocks_until_backoff_passes(tmp_path: Path):
    now = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
    clock = [now]
    with LibraryState(tmp_path / "s.sqlite3"):
        state = PacingStore(tmp_path / "s.sqlite3")
        pacer = Pacer(settings(), state=state, rng=random.Random(4), sleep=lambda _: None,
                      clock=lambda: clock[0])
        until = pacer.trip("Sign in to confirm you're not a bot")
        assert until > now
        with pytest.raises(DownloadStopped) as stop:
            with pacer.slot():
                pass
        assert stop.value.reason == "bot-check"

        # A fresh run before the window ends is refused.
        later = Pacer(settings(), state=state, clock=lambda: clock[0])
        assert later.preflight() == "backoff-active"

        # After the window it may proceed.
        clock[0] = until + timedelta(seconds=1)
        assert Pacer(settings(), state=state, clock=lambda: clock[0]).preflight() == ""


def test_repeated_bot_checks_wait_longer(tmp_path: Path):
    now = datetime(2026, 12, 15, tzinfo=timezone.utc)
    waits = []
    with LibraryState(tmp_path / "s.sqlite3"):
        state = PacingStore(tmp_path / "s.sqlite3")
        for _ in range(3):
            pacer = Pacer(settings(backoff_sigma_fraction=0.0), state=state, clock=lambda: now)
            waits.append((pacer.trip("429") - now).total_seconds() / 60)
    assert waits == [60.0, 120.0, 240.0]


def test_success_resets_the_streak(tmp_path: Path):
    with LibraryState(tmp_path / "s.sqlite3"):
        state = PacingStore(tmp_path / "s.sqlite3")
        pacer = Pacer(settings(), state=state)
        pacer.trip("429")
        pacer.success()
        assert state.pacing_get("bot_check_streak") == "0"


def test_bot_check_text_detection():
    assert looks_like_bot_check("ERROR: Sign in to confirm you’re not a bot")
    assert looks_like_bot_check("HTTP Error 429: Too Many Requests")
    assert not looks_like_bot_check("Video unavailable")


class FakeResult:
    def __init__(self, code, err="", out=""):
        self.returncode, self.stderr, self.stdout = code, err, out


def test_downloader_raises_bot_check_distinct_from_failure(tmp_path: Path):
    template = tmp_path / "raw" / "x.%(ext)s"
    with pytest.raises(BotCheckError):
        download("u", template, runner=lambda *a, **k: FakeResult(1, "HTTP Error 429: Too Many Requests"))
    with pytest.raises(DownloadError):
        download("u", template, runner=lambda *a, **k: FakeResult(1, "Video unavailable"))


def test_downloader_passes_rate_and_sleep_flags(tmp_path: Path):
    seen = {}

    def runner(cmd, **kw):
        seen["cmd"] = cmd
        return FakeResult(1, "x")

    with pytest.raises(DownloadError):
        download("u", tmp_path / "x.%(ext)s", limit_rate="500K", sleep_requests=1.5, runner=runner)
    cmd = seen["cmd"]
    assert cmd[cmd.index("--limit-rate") + 1] == "500K"
    assert cmd[cmd.index("--sleep-requests") + 1] == "1.5"


def test_invalid_env_is_rejected(monkeypatch):
    monkeypatch.setenv("IPOD_SLEEP_MIN_SECONDS", "30")
    monkeypatch.setenv("IPOD_SLEEP_MAX_SECONDS", "10")
    with pytest.raises(ValueError):
        PacingSettings.from_env()
    monkeypatch.setenv("IPOD_SLEEP_MIN_SECONDS", "abc")
    with pytest.raises(ValueError):
        PacingSettings.from_env()
