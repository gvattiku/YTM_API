from __future__ import annotations

import csv
import hashlib
import json
import logging
import os
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock
from typing import Any, Callable

from .artwork import fetch_and_prepare, is_prepared_artwork
from .csv_loader import load_rows
from .downloader import download
from .library_state import LibraryState
from .models import AppConfig, Track
from .pacing import BotCheckError, DownloadStopped, Pacer, PacingSettings, PacingStore
from .music_app import MusicAppError, sync_playlist as sync_music_playlist
from .normalize import sanitize_filename
from .playlists import write_m3u
from .quality import measure
from .tiers import resolve as resolve_credentials
from .storage import file_sha256, is_available, store_kind
from .paths import music_root_for
from .tagger import tag_m4a
from .transcoder import prepare_m4a
from .validator import validate_m4a
from .ytmusic_catalog import (
    CatalogError,
    CatalogResolver,
    CatalogTrack,
    ResolutionResult,
    YTMusicClient,
    album_from,
    playlist_id,
)

log = logging.getLogger(__name__)
artwork_lock = Lock()

class SyncError(RuntimeError):
    pass


@dataclass
class SyncSummary:
    playlists: int = 0
    playlist_entries: int = 0
    resolved: int = 0
    exceptions: int = 0
    unique_tracks: int = 0
    new_downloads: int = 0
    reused_files: int = 0
    unauthorized: int = 0
    failed: int = 0
    deferred: int = 0
    stopped_reason: str = ""
    pacing: dict[str, Any] = field(default_factory=dict)
    music_playlists: int = 0
    failures: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "playlists": self.playlists,
            "playlist_entries": self.playlist_entries,
            "resolved": self.resolved,
            "exceptions": self.exceptions,
            "unique_tracks": self.unique_tracks,
            "new_downloads": self.new_downloads,
            "reused_files": self.reused_files,
            "unauthorized": self.unauthorized,
            "failed": self.failed,
            "deferred": self.deferred,
            "stopped_reason": self.stopped_reason,
            "pacing": self.pacing,
            "music_playlists": self.music_playlists,
            "failures": self.failures,
        }


def _item_key(item: dict[str, Any], position: int) -> str:
    return str(item.get("setVideoId") or f"{item.get('videoId') or 'missing'}:{position}")


def _archive_path(project_root: Path, configured: str) -> Path:
    path = Path(configured).expanduser()
    return path if path.is_absolute() else project_root / path


def _output_path(workspace: Path, config: AppConfig, track: CatalogTrack) -> Path:
    album = sanitize_filename(track.album or "Unknown Album")
    prefix = f"{track.track_number:02d} - " if track.track_number else ""
    filename = sanitize_filename(f"{prefix}{track.title}") + ".m4a"
    return music_root_for(workspace, config.library) / album / filename


def _as_track(track: CatalogTrack, config: AppConfig, output_path: Path) -> Track:
    return Track(
        source_row_id=f"ytmusic:{track.video_id}",
        title=track.title,
        artist=", ".join(track.artists),
        album_artist=track.album_artist or ", ".join(track.artists),
        album=track.album,
        composer=track.composer,
        genre=config.library.default_genre,
        year=track.year,
        track_number=track.track_number,
        disc_number=track.disc_number,
        duration_seconds=track.duration_seconds,
        source_service="youtube_music",
        source_url=f"https://music.youtube.com/watch?v={track.video_id}",
        selected_video_id=track.video_id,
        selected_video_url=f"https://music.youtube.com/watch?v={track.video_id}",
        match_score=track.confidence,
        match_status="tagged",
        artwork_url=track.thumbnail_url,
        output_path=str(output_path),
    )


def _write_exception_report(state: LibraryState, workspace: Path) -> Path:
    destination = workspace / "output" / "Reports" / "exceptions.csv"
    destination.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "playlist",
        "position",
        "title",
        "artist",
        "album",
        "duration_seconds",
        "original_video_id",
        "reason",
        "youtube_music_url",
    ]
    with destination.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for item in state.open_exceptions():
            metadata = item["metadata"]
            artists = metadata.get("artists") or []
            writer.writerow(
                {
                    "playlist": item.get("playlist_title") or item["playlist_id"],
                    "position": item["position"] + 1,
                    "title": metadata.get("title") or "",
                    "artist": metadata.get("artist") or ", ".join(
                        artist.get("name", "") if isinstance(artist, dict) else str(artist)
                        for artist in artists
                    ),
                    "album": album_from(metadata)[0],
                    "duration_seconds": metadata.get("duration_seconds") or "",
                    "original_video_id": item["original_video_id"],
                    "reason": item["reason"],
                    "youtube_music_url": (
                        f"https://music.youtube.com/watch?v={item['original_video_id']}"
                        if item["original_video_id"]
                        else ""
                    ),
                }
            )
    return destination


def _write_summary(workspace: Path, run_id: str, summary: SyncSummary) -> Path:
    destination = workspace / "output" / "Reports" / "last-sync.json"
    destination.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "run_id": run_id,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        **summary.as_dict(),
    }
    destination.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", "utf-8")
    return destination


def _ready_file(state: LibraryState, video_id: str) -> Path | None:
    record = state.track(video_id)
    if not record or record["status"] != "ready" or not record["output_path"]:
        return None
    path = Path(record["output_path"])
    return path if path.exists() and path.is_file() else None


@dataclass(frozen=True)
class PreparedTrack:
    raw_path: Path
    processing_path: Path
    output_path: Path
    method: str
    quality: dict = field(default_factory=dict)


def _prepare_track(
    *,
    track: CatalogTrack,
    project_root: Path,
    workspace: Path,
    config: AppConfig,
    download_runner: Callable[..., Any] | None,
    pacer: Pacer,
) -> PreparedTrack:
    credentials = resolve_credentials(config.acquisition)
    raw_dir = workspace / "raw_audio"
    destination_template = raw_dir / f"{track.video_id}.%(ext)s"
    kwargs: dict[str, Any] = {
        "archive_file": _archive_path(project_root, config.acquisition.archive_file),
        **credentials.download_kwargs(),
        "retries": config.acquisition.retries,
        "limit_rate": pacer.settings.limit_rate,
        "sleep_requests": pacer.settings.sleep_requests,
    }
    if download_runner is not None:
        kwargs["runner"] = download_runner
    # Downloads run one at a time, spaced by a Gaussian delay. Everything after
    # the download (transcode, tag, validate) still runs in parallel.
    format_info: dict[str, str] = {}
    kwargs["info"] = format_info
    with pacer.slot():
        try:
            raw_path = download(
                f"https://music.youtube.com/watch?v={track.video_id}",
                destination_template,
                **kwargs,
            )
        except BotCheckError as exc:
            pacer.trip(str(exc))
            raise
        pacer.success()
    output_path = _output_path(workspace, config, track)
    if output_path.exists():
        raise FileExistsError(f"Refusing to overwrite untracked music: {output_path}")
    processing = workspace / "processing" / f"{track.video_id}-{uuid.uuid4().hex}.m4a"
    processing.parent.mkdir(parents=True, exist_ok=True)
    method = prepare_m4a(raw_path, processing, config.audio)
    # Measure what was received, from the raw download, before any tagging.
    try:
        quality = measure(
            raw_path, format_id=format_info.get("format_id", ""), method=method,
            tier=credentials.tier,
        )
    except Exception as exc:  # measurement must never fail an otherwise good download
        log.warning("Could not measure %s: %s", track.video_id, exc)
        quality = {"format_id": format_info.get("format_id", ""), "method": method}
    artwork_path: Path | None = None
    if track.thumbnail_url:
        artwork_key = sanitize_filename(track.album_id or track.video_id)
        artwork_path = workspace / "artwork" / f"{artwork_key}.jpg"
        with artwork_lock:
            if not is_prepared_artwork(artwork_path, config.artwork):
                fetch_and_prepare(track.thumbnail_url, artwork_path, config.artwork)
    tag_m4a(
        processing,
        _as_track(track, config, output_path),
        artwork_path,
        video_id=track.video_id,
        confidence_stars=track.confidence_stars,
    )
    issues = validate_m4a(
        processing,
        expected_duration=track.duration_seconds if track.resolution == "csv-songs-catalog" else None,
    )
    if issues:
        raise SyncError("; ".join(issues))
    return PreparedTrack(raw_path, processing, output_path, method, quality)


def _acquire_tracks(
    tracks: list[CatalogTrack],
    summary: SyncSummary,
    state: LibraryState,
    project_root: Path,
    workspace: Path,
    config: AppConfig,
    download_runner: Callable[..., Any] | None,
    pacer: Pacer,
) -> None:
    refusal = pacer.preflight()
    if not refusal and not is_available(music_root_for(workspace, config.library)):
        refusal = "store-unavailable"
    if refusal:
        # Nothing is attempted: a cap or an active backoff window is not a failure.
        summary.stopped_reason = refusal
        summary.deferred = sum(1 for t in tracks if not _ready_file(state, t.video_id))
        summary.reused_files += sum(1 for t in tracks if _ready_file(state, t.video_id))
        summary.pacing = pacer.report()
        return
    executor = ThreadPoolExecutor(max_workers=config.acquisition.max_concurrency)
    try:
        pending = {}
        for track in tracks:
            if _ready_file(state, track.video_id):
                summary.reused_files += 1
                continue
            future = executor.submit(
                _prepare_track, track=track, project_root=project_root, workspace=workspace,
                config=config, download_runner=download_runner, pacer=pacer,
            )
            pending[future] = track
        for index, future in enumerate(as_completed(pending), start=1):
            track = pending[future]
            try:
                prepared = future.result()
                prepared.output_path.parent.mkdir(parents=True, exist_ok=True)
                # Publish a verified file atomically and fail if the destination exists.
                os.link(prepared.processing_path, prepared.output_path)
                state.set_track_files(
                    track.video_id, raw_path=prepared.raw_path,
                    output_path=prepared.output_path, codec=prepared.method,
                )
                state.log_acquisition(track.video_id, prepared.quality, output_path=prepared.output_path)
                state.log_event(
                    track.video_id, "acquired",
                    f"format {prepared.quality.get('format_id') or '?'} "
                    f"{prepared.quality.get('bitrate_kbps', 0)} kbps via {prepared.method}",
                )
                state.set_track_storage(track.video_id, store_kind(), file_sha256(prepared.output_path))
                prepared.processing_path.unlink(missing_ok=True)
                summary.new_downloads += 1
            except DownloadStopped as stop:
                # Not attempted: the run was told to stop. Leave the track pending.
                summary.stopped_reason = summary.stopped_reason or stop.reason
                summary.deferred += 1
            except BotCheckError:
                summary.stopped_reason = "bot-check"
                summary.deferred += 1
            except Exception as exc:
                state.set_track_error(track.video_id, str(exc))
                state.log_event(track.video_id, "failed", str(exc)[:200])
                summary.failed += 1
                summary.failures.append(f"{track.title} ({track.video_id}): {exc}")
            if index % 10 == 0:
                log.info(
                    "Processed %d/%d pending recordings (%d new, %d reused, %d failed)",
                    index, len(pending), summary.new_downloads, summary.reused_files, summary.failed,
                )
    finally:
        executor.shutdown(cancel_futures=True)
        summary.pacing = pacer.report()


def run_sync(
    *,
    project_root: Path,
    workspace: Path,
    config: AppConfig,
    dry_run: bool = False,
    csv_source: Path | None = None,
    csv_authorized: bool = False,
    csv_match_overrides: dict[str, tuple[str, int]] | None = None,
    ytmusic_api: Any | None = None,
    download_runner: Callable[..., Any] | None = None,
    pacer: Pacer | None = None,
    music_runner: Callable[..., Any] | None = None,
) -> tuple[SyncSummary, Path, Path]:
    if csv_source is None and not config.youtube_music.playlists:
        raise SyncError("No YouTube Music playlists configured in config.yaml")
    csv_rows = []
    if csv_source is not None:
        csv_rows, _ = load_rows(csv_source)
        if not csv_rows:
            raise SyncError(f"No songs found in {csv_source}")
        row_ids = {str(row.get("source_row_id") or "") for row in csv_rows}
        unknown = set(csv_match_overrides or {}) - row_ids
        if unknown:
            raise SyncError(f"Match overrides refer to source rows not in this CSV: {', '.join(sorted(unknown)[:5])}")
    acquire = (csv_authorized if csv_source is not None else config.acquisition.enabled) and not dry_run
    workspace.mkdir(parents=True, exist_ok=True)
    state_path = workspace / "state" / "resolution.sqlite3"
    summary = SyncSummary()
    with LibraryState(state_path) as state:
        run_id = state.start_run()
        try:
            client = YTMusicClient(
                config.youtube_music,
                project_root=project_root,
                cache_get=state.cache_get,
                cache_put=state.cache_put,
                api=ytmusic_api,
            )
            resolver = CatalogResolver(client, config.matching)
            tracks_by_video: dict[str, CatalogTrack] = {}
            authorized_videos: set[str] = set()
            configured_playlists: list[tuple[str, str]] = []
            sources = []
            if csv_source is not None:
                digest = hashlib.sha256(os.fsencode(csv_source.resolve())).hexdigest()[:12]
                title = f"CSV - {csv_source.stem}"
                sources.append((
                    f"csv:{digest}", title, title, csv_authorized,
                    {"source": "apple_music_csv", "filename": csv_source.name}, csv_rows,
                ))
            else:
                for playlist_config in config.youtube_music.playlists:
                    identifier = playlist_id(playlist_config.id)
                    playlist = client.get_playlist(identifier)
                    title = str(playlist.get("title") or playlist_config.name or identifier)
                    sources.append((
                        identifier, title, playlist_config.name, playlist_config.authorized_to_download,
                        {key: value for key, value in playlist.items() if key != "tracks"},
                        playlist.get("tracks") or [],
                    ))
            for identifier, title, configured_name, authorized, source_metadata, source_tracks in sources:
                configured_playlists.append((identifier, title))
                snapshot: list[dict[str, Any]] = []
                for position, item in enumerate(source_tracks):
                    summary.playlist_entries += 1
                    if csv_source is not None:
                        try:
                            source_track = Track.model_validate(item)
                            override = (csv_match_overrides or {}).get(source_track.source_row_id)
                            if override:
                                result = resolver.resolve_csv_override(
                                    source_track, override[0], override[1], fetch_credits=acquire
                                )
                            else:
                                result = resolver.resolve_csv_row(
                                    source_track, fetch_credits=acquire
                                )
                        except CatalogError as exc:
                            result = ResolutionResult(None, "exception", f"Catalog lookup failed: {exc}")
                        if (position + 1) % 25 == 0:
                            log.info("Checked %d/%d CSV rows", position + 1, len(source_tracks))
                    else:
                        result = resolver.resolve(item, fetch_credits=acquire and authorized)
                    row = {
                        "item_key": item["source_row_id"] if csv_source is not None else _item_key(item, position),
                        "position": position,
                        "original_video_id": str(item.get("videoId") or ""),
                        "resolved_video_id": result.track.video_id if result.track else None,
                        "resolution_status": result.status,
                        "reason": result.reason,
                        "authorized": authorized,
                        "metadata": item,
                    }
                    snapshot.append(row)
                    if result.track:
                        summary.resolved += 1
                        previous = tracks_by_video.get(result.track.video_id)
                        if previous and previous.confidence_stars > result.track.confidence_stars:
                            result_track = previous
                        else:
                            result_track = result.track
                        tracks_by_video[result_track.video_id] = result_track
                        state.upsert_track(
                            result_track.video_id,
                            result_track.metadata(),
                            result_track.resolution,
                        )
                        if authorized:
                            authorized_videos.add(result_track.video_id)
                    else:
                        summary.exceptions += 1
                state.save_playlist_snapshot(
                    playlist_id=identifier,
                    title=title,
                    configured_name=configured_name,
                    metadata=source_metadata,
                    items=snapshot,
                    run_id=run_id,
                )
                summary.playlists += 1

            summary.unique_tracks = len(tracks_by_video)
            summary.unauthorized = len(set(tracks_by_video) - authorized_videos)
            if acquire:
                active_pacer = pacer or Pacer(PacingSettings.from_env(), state=PacingStore(state_path))
                _acquire_tracks(
                    [track for video_id, track in tracks_by_video.items() if video_id in authorized_videos],
                    summary, state, project_root, workspace, config, download_runner, active_pacer,
                )

            for identifier, title in configured_playlists:
                ordered: list[tuple[str, Path, str, int]] = []
                for item in state.playlist_items(identifier):
                    video_id = item.get("resolved_video_id") or ""
                    path = _ready_file(state, video_id) if video_id else None
                    if path:
                        track_state = state.track(video_id) or {}
                        ordered.append(
                            (
                                video_id,
                                path,
                                str(track_state.get("music_persistent_id") or ""),
                                int((track_state.get("metadata") or {}).get("confidence_stars") or 0),
                            )
                        )
                playlist_path = workspace / "output" / "Playlists" / (
                    sanitize_filename(title) + ".m3u8"
                )
                write_m3u([path for _, path, _, _ in ordered], playlist_path)
                if config.music_app.enabled and not dry_run and ordered:
                    runner_kwargs: dict[str, Any] = {}
                    if music_runner is not None:
                        runner_kwargs["runner"] = music_runner
                    try:
                        persistent_ids = sync_music_playlist(
                            config.music_app.playlist_prefix + title,
                            ordered,
                            script_path=project_root / "scripts" / "music_sync.applescript",
                            **runner_kwargs,
                        )
                    except MusicAppError as exc:
                        raise SyncError(str(exc)) from exc
                    for video_id, persistent_id in persistent_ids.items():
                        state.set_music_persistent_id(video_id, persistent_id)
                    summary.music_playlists += 1

            exception_report = _write_exception_report(state, workspace)
            summary_path = _write_summary(workspace, run_id, summary)
            status = (
                "stopped" if summary.stopped_reason == "bot-check"
                else "partial" if summary.exceptions or summary.failed or summary.deferred
                else "complete"
            )
            state.finish_run(run_id, status, summary.as_dict())
            return summary, exception_report, summary_path
        except (Exception, KeyboardInterrupt):
            state.finish_run(run_id, "failed", summary.as_dict())
            raise
