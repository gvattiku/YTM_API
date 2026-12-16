"""Opt-in upgrade job: replace standard-tier files with premium-tier ones (ADR-012).

Runs inside the same pacing budget as the daily sync, oldest acquisition first.
A replacement is accepted only when the new file measures clearly better, passes
validation, and carries every tag of the file it replaces. The old file is kept
under ``<workspace>/replaced`` unless ``IPOD_KEEP_REPLACED=false``.
"""
from __future__ import annotations

import logging
import os
import shutil
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from mutagen.mp4 import MP4

from .downloader import BotCheckError, DownloadError, download
from .env import env_value
from .library_state import LibraryState
from .models import AppConfig
from .pacing import DownloadStopped, Pacer
from .quality import measure
from .reconcile import build_plan
from .tiers import has_credentials, resolve
from .transcoder import prepare_m4a
from .validator import validate_m4a

log = logging.getLogger("ipod.upgrade")
MIN_GAIN_KBPS = 10


class UpgradeError(RuntimeError):
    pass


@dataclass
class UpgradeSummary:
    candidates: int = 0
    upgraded: list[str] = field(default_factory=list)
    kept: list[str] = field(default_factory=list)  # not better, left alone
    failed: list[str] = field(default_factory=list)
    stopped_reason: str = ""


def candidates(state: LibraryState, target_kbps: int) -> list[dict[str, Any]]:
    """Standard-tier tracks below target, oldest acquisition first."""

    plan = build_plan(state, target_kbps)
    latest = {r["video_id"]: r for r in state.latest_acquisitions()}
    ready = {t["video_id"]: t for t in state.ready_tracks()}
    rows = [
        {**latest[v], "ready_path": ready[v]["output_path"]}
        for v in plan["upgrade"]
        if latest[v].get("tier") != "premium"
    ]
    return sorted(rows, key=lambda r: (r["acquired_at"], r["video_id"]))


def copy_tags(source: Path, destination: Path) -> None:
    old, new = MP4(source), MP4(destination)
    for key, value in (old.tags or {}).items():
        new[key] = value
    new.save()


def run_upgrade(
    state: LibraryState,
    config: AppConfig,
    workspace: Path,
    pacer: Pacer,
    *,
    target_kbps: int,
    limit: int,
    download_runner: Callable[..., Any] | None = None,
) -> UpgradeSummary:
    if not has_credentials(config.acquisition):
        raise UpgradeError("Upgrading needs premium cookies: set IPOD_COOKIES_FILE or IPOD_COOKIES_FROM_BROWSER.")
    credentials = resolve(config.acquisition)
    if credentials.tier != "premium":
        raise UpgradeError("IPOD_DOWNLOAD_TIER=standard disables upgrades.")
    keep = env_value("IPOD_KEEP_REPLACED", "true").lower() != "false"
    rows = candidates(state, target_kbps)
    summary = UpgradeSummary(candidates=len(rows))
    summary.stopped_reason = pacer.preflight()
    if summary.stopped_reason:
        return summary
    for row in rows[:limit]:
        video_id, old_path = row["video_id"], Path(row["ready_path"])
        if not old_path.is_file():
            summary.failed.append(video_id)
            continue
        raw_dir = workspace / "upgrade" / video_id
        kwargs: dict[str, Any] = {
            "archive_file": None,
            **credentials.download_kwargs(),
            "retries": config.acquisition.retries,
            "limit_rate": pacer.settings.limit_rate,
            "sleep_requests": pacer.settings.sleep_requests,
        }
        if download_runner is not None:
            kwargs["runner"] = download_runner
        info: dict[str, str] = {}
        kwargs["info"] = info
        try:
            with pacer.slot():
                try:
                    raw = download(
                        f"https://music.youtube.com/watch?v={video_id}",
                        raw_dir / f"{video_id}.%(ext)s", **kwargs,
                    )
                except BotCheckError as exc:
                    pacer.trip(str(exc))
                    summary.stopped_reason = "bot-check"
                    return summary
                pacer.success()
        except DownloadStopped as exc:
            summary.stopped_reason = str(exc)
            return summary
        except DownloadError as exc:
            log.warning("Upgrade download failed for %s: %s", video_id, exc)
            summary.failed.append(video_id)
            continue
        processing = workspace / "processing" / f"{video_id}-{uuid.uuid4().hex}.m4a"
        processing.parent.mkdir(parents=True, exist_ok=True)
        try:
            method = prepare_m4a(raw, processing, config.audio)
            quality = measure(raw, format_id=info.get("format_id", ""), method=method, tier="premium")
            if int(quality.get("bitrate_kbps") or 0) < int(row["bitrate_kbps"]) + MIN_GAIN_KBPS:
                summary.kept.append(video_id)
                state.log_event(video_id, "upgrade-skipped", f"no gain: {quality.get('bitrate_kbps')} kbps")
                continue
            copy_tags(old_path, processing)
            issues = validate_m4a(processing, expected_duration=None)
            if issues:
                raise UpgradeError("; ".join(issues))
            if keep:
                backup = workspace / "replaced" / f"{video_id}-{row['bitrate_kbps']}k.m4a"
                backup.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(old_path, backup)
            os.replace(processing, old_path)
            state.log_acquisition(video_id, {**quality, "method": "upgrade"}, output_path=old_path)
            state.log_event(
                video_id, "upgraded", f"{row['bitrate_kbps']} -> {quality.get('bitrate_kbps')} kbps"
            )
            summary.upgraded.append(video_id)
        except Exception as exc:
            log.warning("Upgrade failed for %s: %s", video_id, exc)
            summary.failed.append(video_id)
        finally:
            processing.unlink(missing_ok=True)
            shutil.rmtree(raw_dir, ignore_errors=True)
    return summary
