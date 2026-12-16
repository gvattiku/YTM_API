"""Polite download pacing: Gaussian jitter, run and day caps, stop on bot-check.

One ``Pacer`` is shared by every command that downloads, so ``sync``, ``sync-csv``
and any later job follow a single policy. Values come from ``.env`` (see
``PacingSettings.from_env``) and are tuning starting points, not guarantees: the
provider does not publish its thresholds.

Design rules (ADR-009):

* Downloads are started one at a time, spaced by a Gaussian draw rather than a
  fixed interval.
* A bot-check or rate-limit response stops the run. It is a signal about the
  session, not the track, so skipping to the next track would make it worse.
* After a stop, further downloads are refused until a randomized backoff window
  has passed, even across separate runs.
"""
from __future__ import annotations

import random
import sqlite3
import threading
from contextlib import closing
from pathlib import Path
from contextlib import contextmanager
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable

from .env import env_value


class BotCheckError(RuntimeError):
    """The provider challenged or rate-limited the session."""


class DownloadStopped(RuntimeError):
    """Raised inside a worker when the run has been told to stop downloading."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


BOT_CHECK_MARKERS = (
    "confirm you're not a bot",
    "confirm you’re not a bot",
    "sign in to confirm",
    "http error 429",
    "too many requests",
    "rate-limited by youtube",
    "this content isn't available, try again later",
)


def looks_like_bot_check(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in BOT_CHECK_MARKERS)


def _float(name: str, default: float) -> float:
    raw = env_value(name)
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc


def _int(name: str, default: int) -> int:
    return int(_float(name, float(default)))


@dataclass(frozen=True)
class PacingSettings:
    sleep_mean_seconds: float = 12.0
    sleep_sigma_seconds: float = 4.0
    sleep_min_seconds: float = 5.0
    sleep_max_seconds: float = 45.0
    sleep_requests: float = 1.0
    limit_rate: str = ""
    max_per_run: int = 60
    max_per_day: int = 120
    backoff_base_minutes: float = 60.0
    backoff_sigma_fraction: float = 0.25
    retry_attempts: int = 2

    @classmethod
    def from_env(cls) -> "PacingSettings":
        base = cls()
        settings = cls(
            sleep_mean_seconds=_float("IPOD_SLEEP_MEAN_SECONDS", base.sleep_mean_seconds),
            sleep_sigma_seconds=_float("IPOD_SLEEP_SIGMA_SECONDS", base.sleep_sigma_seconds),
            sleep_min_seconds=_float("IPOD_SLEEP_MIN_SECONDS", base.sleep_min_seconds),
            sleep_max_seconds=_float("IPOD_SLEEP_MAX_SECONDS", base.sleep_max_seconds),
            sleep_requests=_float("IPOD_SLEEP_REQUESTS", base.sleep_requests),
            limit_rate=env_value("IPOD_LIMIT_RATE", base.limit_rate),
            max_per_run=_int("IPOD_MAX_PER_RUN", base.max_per_run),
            max_per_day=_int("IPOD_MAX_PER_DAY", base.max_per_day),
            backoff_base_minutes=_float("IPOD_BACKOFF_BASE_MINUTES", base.backoff_base_minutes),
            backoff_sigma_fraction=_float("IPOD_BACKOFF_SIGMA_FRACTION", base.backoff_sigma_fraction),
            retry_attempts=_int("IPOD_RETRY_ATTEMPTS", base.retry_attempts),
        )
        settings.validate()
        return settings

    def validate(self) -> None:
        if self.sleep_min_seconds < 0 or self.sleep_max_seconds < self.sleep_min_seconds:
            raise ValueError("IPOD_SLEEP_MAX_SECONDS must be >= IPOD_SLEEP_MIN_SECONDS >= 0")
        if self.sleep_sigma_seconds < 0:
            raise ValueError("IPOD_SLEEP_SIGMA_SECONDS must be >= 0")
        if self.max_per_run < 0 or self.max_per_day < 0:
            raise ValueError("IPOD_MAX_PER_RUN and IPOD_MAX_PER_DAY must be >= 0 (0 disables downloads)")
        if self.retry_attempts < 0:
            raise ValueError("IPOD_RETRY_ATTEMPTS must be >= 0")

    def as_dict(self) -> dict:
        return asdict(self)


def gaussian_seconds(settings: PacingSettings, rng: random.Random) -> float:
    """Jitter between downloads: a clipped Gaussian draw."""

    value = rng.gauss(settings.sleep_mean_seconds, settings.sleep_sigma_seconds)
    return min(settings.sleep_max_seconds, max(settings.sleep_min_seconds, value))


def backoff_minutes(settings: PacingSettings, attempt: int, rng: random.Random) -> float:
    """Wait after a bot-check: mean doubles each attempt, Gaussian around it.

    The draw is floored at half the mean so a lucky sample never retries into the
    same challenge almost immediately.
    """

    mean = settings.backoff_base_minutes * (2 ** max(0, attempt))
    sigma = mean * settings.backoff_sigma_fraction
    return max(mean / 2, rng.gauss(mean, sigma))


class PacingStore:
    """Persistent budget and backoff state, safe to call from worker threads.

    Opens a short-lived connection per call to the same SQLite file the rest of
    the state uses (WAL mode), because a connection cannot be shared across the
    download worker threads. The tables are created by ``LibraryState``.
    """

    def __init__(self, path: Path):
        self.path = Path(path)

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=30)
        connection.row_factory = sqlite3.Row
        return connection

    def downloads_on(self, day: str) -> int:
        with closing(self._connect()) as connection:
            row = connection.execute("SELECT count FROM download_budget WHERE day=?", (day,)).fetchone()
        return int(row["count"]) if row else 0

    def add_download(self, day: str) -> None:
        with closing(self._connect()) as connection, connection:
            connection.execute(
                "INSERT INTO download_budget(day, count) VALUES(?, 1) "
                "ON CONFLICT(day) DO UPDATE SET count = count + 1",
                (day,),
            )

    def pacing_get(self, key: str) -> str:
        with closing(self._connect()) as connection:
            row = connection.execute("SELECT value FROM pacing_state WHERE key=?", (key,)).fetchone()
        return str(row["value"]) if row else ""

    def pacing_set(self, key: str, value: str) -> None:
        with closing(self._connect()) as connection, connection:
            connection.execute(
                "INSERT INTO pacing_state(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )


def today_utc(now: datetime | None = None) -> str:
    return (now or datetime.now(timezone.utc)).strftime("%Y-%m-%d")


class Pacer:
    """Serializes download starts and enforces caps. Thread safe."""

    def __init__(
        self,
        settings: PacingSettings,
        *,
        state=None,
        rng: random.Random | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> None:
        self.settings = settings
        self.state = state
        self.rng = rng or random.Random()
        self._sleep = sleep
        self._clock = clock
        self._lock = threading.Lock()
        self._slot_lock = threading.Lock()
        self._started_any = False
        self.run_count = 0
        self.slept_seconds = 0.0
        self.stop_reason = ""
        self.bot_check_message = ""
        self.blocked_until_iso = ""

    # -- gate checks ---------------------------------------------------------
    def blocked_until(self) -> datetime | None:
        if self.state is None:
            return None
        raw = self.state.pacing_get("blocked_until")
        if not raw:
            return None
        until = datetime.fromisoformat(raw)
        return until if until > self._clock() else None

    def _refusal(self) -> str:
        if self.stop_reason:
            return self.stop_reason
        if self.blocked_until():
            return "backoff-active"
        if self.run_count >= self.settings.max_per_run:
            return "run-cap"
        if self.state is not None and (
            self.state.downloads_on(today_utc(self._clock())) >= self.settings.max_per_day
        ):
            return "day-cap"
        return ""

    def preflight(self) -> str:
        """Reason downloads would be refused right now, or an empty string."""

        with self._lock:
            return self._refusal()

    # -- the slot ------------------------------------------------------------
    def wait_turn(self) -> None:
        """Block until this worker may start a download, or raise DownloadStopped.

        Held under the lock so starts are strictly serialized and spaced.
        """

        with self._lock:
            reason = self._refusal()
            if reason:
                raise DownloadStopped(reason)
            if self._started_any:
                delay = gaussian_seconds(self.settings, self.rng)
                self.slept_seconds += delay
                self._sleep(delay)
            self._started_any = True
            self.run_count += 1
            if self.state is not None:
                self.state.add_download(today_utc(self._clock()))

    @contextmanager
    def slot(self):
        """Exclusive download slot: one at a time, spaced by the Gaussian delay."""

        with self._slot_lock:
            self.wait_turn()
            yield

    def success(self) -> None:
        """A download completed cleanly: the bot-check streak resets."""

        if self.state is not None and self.state.pacing_get("bot_check_streak"):
            self.state.pacing_set("bot_check_streak", "0")

    def trip(self, message: str) -> datetime:
        """Record a bot-check: stop this run and block until a backoff passes.

        Consecutive bot-checks lengthen the wait (the streak is persisted), so
        repeated challenges back off further instead of probing at the same rate.
        """

        with self._lock:
            self.stop_reason = "bot-check"
            self.bot_check_message = message[:300]
            attempt = 0
            if self.state is not None:
                attempt = int(self.state.pacing_get("bot_check_streak") or 0)
                self.state.pacing_set("bot_check_streak", str(attempt + 1))
            wait = timedelta(minutes=backoff_minutes(self.settings, attempt, self.rng))
            until = self._clock() + wait
            self.blocked_until_iso = until.isoformat()
            if self.state is not None:
                self.state.pacing_set("blocked_until", until.isoformat())
            return until

    def report(self) -> dict:
        return {
            "settings": self.settings.as_dict(),
            "downloads_started": self.run_count,
            "slept_seconds": round(self.slept_seconds, 1),
            "stop_reason": self.stop_reason,
            "bot_check_message": self.bot_check_message,
            "blocked_until": self.blocked_until_iso,
        }
