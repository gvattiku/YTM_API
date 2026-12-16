from __future__ import annotations

import csv
from datetime import datetime, timezone
import json
import logging
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Annotated

import typer
import yaml

from .csv_loader import inspect_csv, load_rows
from .csv_overrides import load_match_overrides
from .csv_renamer import apply_csv_rename_plan, csv_rename_plan
from .artwork import fetch_and_prepare
from .artwork_library import ArtworkFinding, audit_library, embedded_cover_source, repair_file, write_report
from .downloader import yt_dlp_executable
from .env import apply_config_overrides, env_path, env_value, load_env
from .library_state import LibraryState
from .library_sync import LibrarySyncError, sync_library
from .models import AppConfig, CANONICAL_COLUMNS, YouTubeMusicPlaylistConfig
from .normalize import sanitize_filename
from .resolution import export_review as export_review_file
from .resolution import import_review as import_review_file
from .resolution import write_duplicate_report
from .playlists import write_m3u
from .paths import music_root_for
from .state import StateDB, status_counts
from .pacing import PacingSettings
from .storage import StoreError, apply_move, init_store, plan_move, store_kind
from .storage import is_available as store_is_available
from .reconcile import build_plan as build_reconcile_plan
from .reconcile import render_plan as render_reconcile_plan
from .quality import build_report as build_quality_report
from .quality import measure as measure_audio
from .quality import render_report as render_quality_report
from .pacing import Pacer, PacingStore
from .upgrade import UpgradeError, candidates as upgrade_candidates, run_upgrade
from .sync import SyncError, run_sync
from .validator import validate_m4a
from .ytmusic_catalog import CatalogError, playlist_id
from .ytmusic_catalog import YTMusicClient

app = typer.Typer(
    name="ipod",
    help="Synchronize authorized YouTube Music playlists to an iPod library.",
    no_args_is_help=True,
)
log = logging.getLogger("ipod")
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Machine-specific paths come from a gitignored .env (real env vars win).
load_env(PROJECT_ROOT)
def _default_workspace() -> Path:
    """Return the workspace directory, honouring an older install if present.

    Earlier versions wrote state to `~/Music/.desi-ipod-builder`. If that
    directory exists and the current default does not, keep using it so an
    upgrade never splits downloaded files from their resolution state.
    """

    current = Path.home() / "Music" / ".ipod-builder"
    legacy = Path.home() / "Music" / ".desi-ipod-builder"
    if not current.exists() and legacy.exists():
        return legacy
    return current


DEFAULT_WORKSPACE = env_path("IPOD_WORKSPACE", _default_workspace())
DEFAULT_CONFIG = env_path("IPOD_CONFIG", PROJECT_ROOT / "config.yaml")
DEFAULT_INPUT_CSV = env_path("IPOD_INPUT_CSV", PROJECT_ROOT / "input" / "apple-music.csv")


def _load_config(path: Path) -> AppConfig:
    """Load config.yaml and let .env override machine-specific paths."""

    settings = AppConfig.from_yaml(path) if path.exists() else AppConfig()
    return apply_config_overrides(settings)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def _configure_logging(verbose: bool) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.DEBUG if verbose else logging.INFO, handlers=[handler], force=True)
    logging.getLogger("httpx").setLevel(logging.DEBUG if verbose else logging.WARNING)


@app.callback()
def main(
    verbose: Annotated[
        bool,
        typer.Option("--verbose", "-v", help="Show diagnostic logging."),
    ] = False,
) -> None:
    _configure_logging(verbose)


@app.command()
def doctor() -> None:
    """Check required and optional local tools."""
    checks = {
        "Python >= 3.11": sys.version_info >= (3, 11),
        "ffmpeg": shutil.which("ffmpeg") is not None,
        "ffprobe": shutil.which("ffprobe") is not None,
        "yt-dlp": yt_dlp_executable() is not None,
        "osascript (Music import)": shutil.which("osascript") is not None,
    }
    try:
        import ytmusicapi  # noqa: F401
        checks["ytmusicapi"] = True
    except ImportError:
        checks["ytmusicapi"] = False
    for name, available in checks.items():
        typer.echo(f"{'✓' if available else '✗'} {name}")
    required_ok = all(
        value for key, value in checks.items()
        if "optional" not in key and "Music import" not in key
    )
    if not required_ok:
        typer.echo("Install missing media tools with: brew install ffmpeg", err=True)
        raise typer.Exit(1)


@app.command("inspect")
def inspect_command(
    input_csv: Annotated[Path, typer.Argument(exists=True, dir_okay=False, readable=True)],
) -> None:
    """Inspect a CSV without modifying it."""
    try:
        report = inspect_csv(input_csv)
    except (OSError, UnicodeError, csv.Error) as exc:
        log.error("Could not inspect %s: %s", input_csv, exc)
        raise typer.Exit(1) from exc
    typer.echo(f"Encoding: {report.encoding}")
    typer.echo(f"Delimiter: {repr(report.delimiter)}")
    typer.echo(f"Header detected: {'yes' if report.has_header else 'no'}")
    typer.echo(f"Rows: {report.row_count}")
    typer.echo(f"Columns: {', '.join(report.columns) or '(none)'}")
    mapped = ", ".join(f"{key} ← {value}" for key, value in report.column_mapping.items())
    typer.echo(f"Likely mapping: {mapped or '(none)'}")
    typer.echo(f"Missing: {json.dumps(report.missing_fields, ensure_ascii=False)}")
    typer.echo(f"Duplicates: {report.duplicate_count}")


@app.command()
def normalize(
    input_csv: Annotated[Path, typer.Argument(exists=True, dir_okay=False, readable=True)],
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
) -> None:
    """Normalize an export into workspace/normalized_library.csv."""
    try:
        rows, inspection = load_rows(input_csv)
        workspace.mkdir(parents=True, exist_ok=True)
        destination = workspace / "normalized_library.csv"
        fields = CANONICAL_COLUMNS + ["original_source_row_json"]
        with destination.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
    except (OSError, UnicodeError, csv.Error) as exc:
        log.error("Could not normalize %s: %s", input_csv, exc)
        raise typer.Exit(1) from exc
    log.info("Normalized %d rows from %s", inspection.row_count, input_csv)
    typer.echo(f"Wrote {inspection.row_count} rows to {destination}")


@app.command()
def status(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
) -> None:
    """Show pipeline counts from the normalized library."""
    counts = status_counts(workspace)
    for name, count in counts.items():
        typer.echo(f"{name.replace('-', ' ').title()}: {count}")
    database = workspace / "state" / "resolution.sqlite3"
    if database.exists():
        with LibraryState(database) as state:
            new_counts = state.status_counts()
        if any(new_counts.values()):
            typer.echo("YouTube Music sync:")
            for name, count in new_counts.items():
                typer.echo(f"  {name.replace('-', ' ').title()}: {count}")


@app.command("configure")
def configure_command(
    playlist: Annotated[str, typer.Argument(help="YouTube Music playlist URL or id.")],
    name: Annotated[str, typer.Option(help="Optional local playlist name.")] = "",
    authorized: Annotated[
        bool,
        typer.Option(
            "--authorized",
            help="Confirm you are authorized to download this playlist's tracks.",
        ),
    ] = False,
    enable_downloads: Annotated[
        bool,
        typer.Option(
            "--enable-downloads",
            help="Enable acquisition for authorized playlists.",
        ),
    ] = False,
    enable_music: Annotated[
        bool,
        typer.Option(
            "--enable-music",
            help="Enable managed Music.app playlist updates.",
        ),
    ] = False,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
) -> None:
    """Add a playlist during one-time setup without discarding existing settings."""
    try:
        identifier = playlist_id(playlist)
        settings = AppConfig.from_yaml(config) if config.exists() else AppConfig()
        existing = [
            item for item in settings.youtube_music.playlists if playlist_id(item.id) != identifier
        ]
        existing.append(
            YouTubeMusicPlaylistConfig(
                id=playlist,
                name=name,
                authorized_to_download=authorized,
            )
        )
        settings.youtube_music.playlists = existing
        if enable_downloads:
            settings.acquisition.enabled = True
        if enable_music:
            settings.music_app.enabled = True
        config.write_text(
            yaml.safe_dump(settings.model_dump(mode="json"), sort_keys=False, allow_unicode=True),
            "utf-8",
        )
    except (OSError, ValueError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    typer.echo(f"Configured playlist {identifier} in {config}")
    if enable_downloads and not authorized:
        typer.echo("Downloads are enabled, but this playlist remains discovery-only until authorized.")


@app.command("sync")
def sync_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
    dry_run: Annotated[
        bool,
        typer.Option(
            "--dry-run",
            help="Discover and validate without downloading or opening Music.app.",
        ),
    ] = False,
) -> None:
    """Run the incremental end-to-end YouTube Music workflow."""
    _sync(workspace, config, dry_run=dry_run)


@app.command("sync-csv")
def sync_csv_command(
    input_csv: Annotated[Path, typer.Argument(exists=True, dir_okay=False, readable=True)] = (
        DEFAULT_INPUT_CSV
    ),
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
    authorized: Annotated[
        bool,
        typer.Option("--authorized", help="Download only if authorized for all tracks in this CSV."),
    ] = False,
    match_overrides: Annotated[
        Path | None,
        typer.Option("--match-overrides", help="CSV of reviewed source_row_id to video_id selections."),
    ] = None,
) -> None:
    """Match an Apple Music CSV to official songs and optionally acquire them."""
    _sync(
        workspace, config, dry_run=not authorized, csv_source=input_csv,
        csv_authorized=authorized, match_overrides=match_overrides,
    )


EXIT_BOT_CHECK = 75  # EX_TEMPFAIL: retry later, do not retry now


def _seconds_until(iso: str) -> float:
    if not iso:
        return 0.0
    until = datetime.fromisoformat(iso)
    return max(0.0, (until - datetime.now(timezone.utc)).total_seconds()) + 1.0


def _wait(seconds: float) -> None:
    time.sleep(seconds)


def _sync(
    workspace: Path,
    config: Path,
    *,
    dry_run: bool,
    csv_source: Path | None = None,
    csv_authorized: bool = False,
    match_overrides: Path | None = None,
) -> None:
    if not config.exists():
        typer.echo(f"Missing {config}; copy config.example.yaml or run `ipod configure`.", err=True)
        raise typer.Exit(1)
    try:
        settings = _load_config(config)
        pacing = PacingSettings.from_env()
        attempt = 0
        while True:
            summary, exceptions, report = run_sync(
                project_root=PROJECT_ROOT,
                workspace=workspace,
                config=settings,
                dry_run=dry_run,
                csv_source=csv_source,
                csv_authorized=csv_authorized,
                csv_match_overrides=load_match_overrides(match_overrides) if match_overrides else None,
            )
            if dry_run or summary.stopped_reason != "bot-check" or attempt >= pacing.retry_attempts:
                break
            wait = _seconds_until(summary.pacing.get("blocked_until", ""))
            attempt += 1
            typer.echo(
                f"Bot-check from the provider. Waiting {wait / 60:.0f} min before retry "
                f"{attempt}/{pacing.retry_attempts}.",
                err=True,
            )
            _wait(wait)
    except (OSError, ValueError, SyncError, CatalogError) as exc:
        log.error("Sync failed: %s", exc)
        raise typer.Exit(1) from exc
    typer.echo(
        f"{summary.resolved}/{summary.playlist_entries} entries matched "
        f"({summary.unique_tracks} unique recordings). {summary.new_downloads} new, "
        f"{summary.reused_files} reused, {summary.exceptions} exceptions, "
        f"{summary.failed} failed."
    )
    typer.echo(f"Summary: {report}")
    if summary.stopped_reason:
        typer.echo(
            f"Downloads stopped: {summary.stopped_reason}; {summary.deferred} track(s) deferred "
            "to the next run.",
            err=summary.stopped_reason == "bot-check",
        )
    if summary.exceptions:
        typer.echo(f"Review exceptions: {exceptions}")
    if summary.failures:
        for failure in summary.failures:
            typer.echo(failure, err=True)
        raise typer.Exit(1)
    if summary.stopped_reason == "bot-check":
        raise typer.Exit(EXIT_BOT_CHECK)


@app.command("quality-report")
def quality_report_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    target: Annotated[
        int,
        typer.Option(help="Target bitrate in kbps to compare against (env IPOD_QUALITY_TARGET_KBPS)."),
    ] = int(env_value("IPOD_QUALITY_TARGET_KBPS", "256")),
    scan: Annotated[
        bool,
        typer.Option(
            "--scan",
            help="Measure ready files that have no recorded measurement. Local only; no network.",
        ),
    ] = False,
    as_json: Annotated[bool, typer.Option("--json", help="Print JSON and write the report file.")] = False,
) -> None:
    """Report the codec and bitrate actually obtained for each track."""

    state_path = workspace / "state" / "resolution.sqlite3"
    if not state_path.exists():
        typer.echo(f"No state at {state_path}. Run a sync first.", err=True)
        raise typer.Exit(1)
    with LibraryState(state_path) as state:
        if scan:
            measured = {row["video_id"] for row in state.latest_acquisitions()}
            added = skipped = 0
            for track in state.ready_tracks():
                if track["video_id"] in measured:
                    continue
                path = Path(track["output_path"])
                try:
                    quality = measure_audio(path, method="pre-existing", tier="unknown")
                except Exception as exc:
                    skipped += 1
                    log.warning("Could not measure %s: %s", path, exc)
                    continue
                state.log_acquisition(track["video_id"], quality, output_path=path)
                added += 1
            typer.echo(f"Measured {added} existing file(s); {skipped} unreadable.")
        rows = state.latest_acquisitions()
        ready_ids = {t["video_id"] for t in state.ready_tracks()}
    report = build_quality_report(rows, target, ready_ids)
    destination = workspace / "output" / "Reports" / "quality-report.json"
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(report, indent=2) + "\n", "utf-8")
    typer.echo(json.dumps(report, indent=2) if as_json else render_quality_report(report))
    typer.echo(f"Report: {destination}")


@app.command("library-sync")
def library_sync_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Show the diff without writing state or deleting files."),
    ] = False,
    keep_removed: Annotated[
        bool,
        typer.Option("--keep-removed", help="Record removals but keep the local files."),
    ] = False,
    allow_empty: Annotated[
        bool,
        typer.Option(
            "--allow-empty",
            help="Proceed even if the library returns zero songs; deletes every managed file.",
        ),
    ] = False,
) -> None:
    """Snapshot the YouTube Music library and prune local files for removed songs."""
    settings = _load_config(config)
    if not settings.youtube_music.auth_file:
        typer.echo(
            "The library needs YouTube Music credentials. Set IPOD_AUTH_FILE in .env "
            "(or youtube_music.auth_file in config.yaml) after running: ytmusicapi browser",
            err=True,
        )
        raise typer.Exit(2)
    database = workspace / "state" / "resolution.sqlite3"
    music_root = music_root_for(workspace, settings.library)
    delete_removed = settings.library.remove_deleted and not keep_removed
    try:
        client = YTMusicClient(settings.youtube_music, project_root=PROJECT_ROOT)
        with LibraryState(database) as state:
            summary = sync_library(
                client=client,
                state=state,
                music_root=music_root,
                delete_removed=delete_removed,
                dry_run=dry_run,
                allow_empty=allow_empty,
                grace_runs=max(1, int(env_value("IPOD_GRACE_RUNS", "2"))),
            )
    except (LibrarySyncError, CatalogError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc

    report = workspace / "output" / "Reports" / "library-sync.json"
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text(json.dumps(summary, indent=2, ensure_ascii=False), "utf-8")
    prefix = "Dry run: " if dry_run else ""
    typer.echo(
        f"{prefix}library {summary['total']} songs: {summary['added']} added, "
        f"{summary['removed']} removed, {summary['tombstoned']} awaiting grace, "
        f"{summary['unchanged']} unchanged, {summary['deleted_files']} local files deleted"
        + ("" if delete_removed else " (files retained)")
    )
    typer.echo(f"Report: {report}")
    if dry_run:
        typer.echo("No state written and no files deleted (--dry-run).")


store_app = typer.Typer(help="Where finished audio lives: local disk or a drive.", no_args_is_help=True)
app.add_typer(store_app, name="store")


def _store_root(workspace: Path, config: Path) -> Path:
    return music_root_for(workspace, _load_config(config).library)


@store_app.command("status")
def store_status_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
) -> None:
    """Show the store kind, root and whether it is available right now."""

    try:
        kind = store_kind()
        root = _store_root(workspace, config)
    except (StoreError, ValueError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    available = store_is_available(root, kind)
    typer.echo(f"kind={kind} root={root} available={'yes' if available else 'NO'}")
    if not available and kind == "drive":
        typer.echo("Mount the drive; if this is a new drive run `ipod store init`.", err=True)
        raise typer.Exit(1)


@store_app.command("init")
def store_init_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
) -> None:
    """Write the marker that proves a drive is mounted. Run with the drive attached."""

    root = _store_root(workspace, config)
    marker = init_store(root)
    typer.echo(f"Store marker written: {marker}")


@store_app.command("move")
def store_move_command(
    destination: Annotated[Path, typer.Argument(help="New root, e.g. a drive directory.")],
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
    kind: Annotated[str, typer.Option(help="Kind of the destination: local or drive.")] = "drive",
    apply: Annotated[bool, typer.Option("--apply", help="Actually move. Default is a preview.")] = False,
) -> None:
    """Move finished audio to another root without re-downloading."""

    source = _store_root(workspace, config)
    destination = destination.expanduser()
    if kind not in ("local", "drive"):
        typer.echo("--kind must be local or drive", err=True)
        raise typer.Exit(2)
    if kind == "drive" and not store_is_available(destination, "drive"):
        typer.echo(
            f"{destination} is not an initialised drive store. Mount it and run "
            "IPOD_MUSIC_DIR=<that path> ipod store init first.",
            err=True,
        )
        raise typer.Exit(1)
    state_path = workspace / "state" / "resolution.sqlite3"
    with LibraryState(state_path) as state:
        plan = plan_move(state, source, destination)
        typer.echo(f"{len(plan['items'])} file(s) to move, {len(plan['skipped'])} skipped.")
        for skip in plan["skipped"][:10]:
            typer.echo(f"  skip {skip['video_id']}: {skip['reason']}")
        if not apply:
            typer.echo("Preview only. Re-run with --apply to move.")
            return
        result = apply_move(state, plan["items"], kind)
    typer.echo(f"Moved {result['moved']}, failed {result['failed']}.")
    typer.echo(f"Now set IPOD_MUSIC_DIR={destination} and IPOD_STORE_KIND={kind} in .env.")
    if result["failed"]:
        raise typer.Exit(1)


@app.command("reconcile")
def reconcile_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    target: Annotated[int, typer.Option(help="Upgrade target in kbps.")] = int(
        env_value("IPOD_QUALITY_TARGET_KBPS", "256")
    ),
    as_json: Annotated[bool, typer.Option("--json")] = False,
) -> None:
    """Show what the next runs would do: acquire, upgrade, retire. Changes nothing."""

    state_path = workspace / "state" / "resolution.sqlite3"
    if not state_path.exists():
        typer.echo(f"No state at {state_path}. Run library-sync first.", err=True)
        raise typer.Exit(1)
    with LibraryState(state_path) as state:
        plan = build_reconcile_plan(state, target)
    if as_json:
        typer.echo(json.dumps(plan, indent=2))
        return
    typer.echo(render_reconcile_plan(plan))


@app.command("upgrade-quality")
def upgrade_quality_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
    target: Annotated[int, typer.Option(help="Upgrade target in kbps.")] = int(
        env_value("IPOD_QUALITY_TARGET_KBPS", "256")
    ),
    limit: Annotated[int, typer.Option(help="Most tracks to upgrade this run.")] = 20,
    apply: Annotated[bool, typer.Option("--apply", help="Download and replace. Default previews.")] = False,
) -> None:
    """Replace standard-tier files with premium-tier ones, oldest first, within the pacing budget."""

    settings = _load_config(config)
    state_path = workspace / "state" / "resolution.sqlite3"
    if not state_path.exists():
        typer.echo(f"No state at {state_path}. Run library-sync first.", err=True)
        raise typer.Exit(1)
    with LibraryState(state_path) as state:
        rows = upgrade_candidates(state, target)
        if not apply:
            typer.echo(f"{len(rows)} standard-tier tracks are below {target} kbps (oldest first):")
            for row in rows[:limit]:
                typer.echo(f"  {row['video_id']}  {row['bitrate_kbps']} kbps  acquired {row['acquired_at']}")
            typer.echo("Preview only. Re-run with --apply to download and replace.")
            return
        pacer = Pacer(PacingSettings.from_env(), state=PacingStore(state_path))
        try:
            result = run_upgrade(state, settings, workspace, pacer, target_kbps=target, limit=limit)
        except UpgradeError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(2)
    typer.echo(
        f"upgraded {len(result.upgraded)}, no gain {len(result.kept)}, failed {len(result.failed)}, "
        f"of {result.candidates} candidates"
        + (f"; stopped: {result.stopped_reason}" if result.stopped_reason else "")
    )
    if result.stopped_reason == "bot-check":
        raise typer.Exit(EXIT_BOT_CHECK)


@app.command("explain")
def explain_command(
    video_id: Annotated[str, typer.Argument(help="YouTube Music video ID.")],
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
) -> None:
    """Answer why a file is here: its lifecycle events and what was obtained."""

    state_path = workspace / "state" / "resolution.sqlite3"
    if not state_path.exists():
        typer.echo(f"No state at {state_path}.", err=True)
        raise typer.Exit(1)
    with LibraryState(state_path) as state:
        track = state.track(video_id)
        events = state.track_events(video_id)
        acquisitions = [r for r in state.latest_acquisitions() if r["video_id"] == video_id]
    if not track and not events:
        typer.echo(f"Nothing recorded for {video_id}.", err=True)
        raise typer.Exit(1)
    if track:
        typer.echo(f"{video_id}: status={track['status']} path={track['output_path'] or '-'}")
    for event in events:
        typer.echo(f"  {event['at']}  {event['event']:<11} {event['detail']}")
    for row in acquisitions:
        typer.echo(
            f"  obtained: format {row['format_id'] or '?'} {row['codec']} "
            f"{row['bitrate_kbps']} kbps ({row['method']})"
        )


@app.command("exceptions")
def exceptions_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
) -> None:
    """Show only current uncertain/rejected playlist entries."""
    database = workspace / "state" / "resolution.sqlite3"
    if not database.exists():
        typer.echo("No sync state found. Run `ipod sync --dry-run` first.", err=True)
        raise typer.Exit(1)
    with LibraryState(database) as state:
        items = state.open_exceptions()
    if not items:
        typer.echo("No open exceptions.")
        return
    for item in items:
        metadata = item["metadata"]
        typer.echo(
            f"{item.get('playlist_title') or item['playlist_id']} #{item['position'] + 1}: "
            f"{metadata.get('title') or '(untitled)'} — {item['reason']}"
        )
    if any(item["playlist_id"].startswith("csv:") for item in items):
        typer.echo("Review CSV entries against the intended recording's title, artist, album and duration.")
    if any(not item["playlist_id"].startswith("csv:") for item in items):
        typer.echo("Replace uncertain playlist entries with the desired Song in YouTube Music, then rerun sync.")


@app.command("verify")
def verify_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
) -> None:
    """Decode-check every managed output and verify iPod-compatible AAC limits."""
    database = workspace / "state" / "resolution.sqlite3"
    if not database.exists():
        typer.echo("No sync state found.", err=True)
        raise typer.Exit(1)
    failures: list[str] = []
    with LibraryState(database) as state:
        rows = state.connection.execute(
            "SELECT video_id, output_path FROM sync_tracks WHERE status='ready' ORDER BY video_id"
        ).fetchall()
    for row in rows:
        path = Path(row["output_path"])
        issues = validate_m4a(path)
        if issues:
            failures.append(f"{row['video_id']}: {'; '.join(issues)}")
    typer.echo(f"Verified {len(rows)} managed files; {len(failures)} failed.")
    for failure in failures:
        typer.echo(failure, err=True)
    if failures:
        raise typer.Exit(1)


@app.command("audit-artwork")
def audit_artwork_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
) -> None:
    """Audit embedded artwork in the managed music library."""
    settings = _load_config(config)
    root = music_root_for(workspace, settings.library)
    database = workspace / "state" / "resolution.sqlite3"
    if not database.exists():
        typer.echo("No sync state found; run a sync first.", err=True)
        raise typer.Exit(1)
    with LibraryState(database) as state:
        files = [Path(row[0]) for row in state.connection.execute(
            "SELECT output_path FROM sync_tracks WHERE status='ready' AND output_path != ''"
        )]
    findings = audit_library(root, settings.artwork, files)
    report = workspace / "output" / "Reports" / "artwork-audit.csv"
    write_report(report, findings)
    good = sum(item.status == "compliant" for item in findings)
    typer.echo(f"{good}/{len(findings)} tracks have compliant embedded covers. Report: {report}")


@app.command("repair-artwork")
def repair_artwork_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
    apply: Annotated[
        bool,
        typer.Option("--apply/--dry-run", help="Apply repairs or only preview (default)."),
    ] = False,
) -> None:
    """Preview or repair artwork without redownloading or re-encoding audio."""
    settings = _load_config(config)
    report_path = workspace / "output" / "Reports" / "artwork-repair.csv"
    database = workspace / "state" / "resolution.sqlite3"
    if not database.exists():
        typer.echo(f"No sync state found at {database}", err=True)
        raise typer.Exit(1)

    changed = 0
    updated: list[ArtworkFinding] = []
    with LibraryState(database) as state:
        records = state.connection.execute(
            "SELECT output_path, metadata_json FROM sync_tracks WHERE status='ready'"
        ).fetchall()
        by_path = {str(Path(row["output_path"]).resolve()): json.loads(row["metadata_json"]) for row in records}
        root = music_root_for(workspace, settings.library)
        before = audit_library(root, settings.artwork, [Path(row["output_path"]) for row in records])
        client = YTMusicClient(
            settings.youtube_music, project_root=PROJECT_ROOT,
            cache_get=state.cache_get, cache_put=state.cache_put,
        ) if apply else None
        for finding in before:
            if finding.status == "compliant":
                updated.append(finding)
                continue
            path = Path(finding.path)
            metadata = by_path.get(str(path.resolve()))
            if not apply:
                updated.append(ArtworkFinding(finding.path, "dry-run", "would repair if artwork source is available"))
                continue
            if not metadata:
                metadata = {}
            album_id = str(metadata.get("album_id") or "")
            cache_key = album_id or str(metadata.get("video_id") or "")
            cached_art = workspace / "artwork" / f"{cache_key}.jpg" if cache_key else None
            try:
                if cached_art and cached_art.exists():
                    source_art = cached_art
                else:
                    album = client.get_album(album_id) if client and album_id else {}
                    thumbs = album.get("thumbnails") or []
                    art_url = next((item.get("url") for item in reversed(thumbs) if item.get("url")), "")
                    art_url = art_url or metadata.get("thumbnail_url") or ""
                    if art_url and cached_art:
                        fetch_and_prepare(art_url, cached_art, settings.artwork)
                        source_art = cached_art
                    else:
                        source_art = embedded_cover_source(
                            path, workspace / "processing" / f"{path.stem}-cover-source.jpg"
                        )
                        if source_art is None:
                            raise ValueError("no catalog/cache artwork or decodable embedded cover")
                did_change = repair_file(path, source_art, settings.artwork)
                changed += int(did_change)
                updated.append(ArtworkFinding(finding.path, "repaired" if did_change else "compliant"))
            except Exception as exc:
                updated.append(ArtworkFinding(finding.path, "unresolved", str(exc)))
    write_report(report_path, updated)
    typer.echo(
        f"{'Repaired' if apply else 'Dry run'}: {changed} tracks changed; "
        f"{sum(item.status == 'unresolved' for item in updated)} unresolved. Report: {report_path}"
    )


@app.command("rename-from-csv")
def rename_from_csv_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    config: Annotated[Path, typer.Option(help="Configuration YAML.")] = DEFAULT_CONFIG,
    apply: Annotated[
        bool, typer.Option("--apply/--dry-run", help="Apply names from the original CSV or preview (default).")
    ] = False,
) -> None:
    """Rename managed files and album folders using the original Apple CSV fields."""
    database = workspace / "state" / "resolution.sqlite3"
    if not database.exists():
        typer.echo(f"No sync state found at {database}", err=True)
        raise typer.Exit(1)
    with LibraryState(database) as state:
        try:
            settings = _load_config(config)
            plan = csv_rename_plan(workspace, state, settings.library)
            if not apply:
                changed = sum(source != destination for _, source, destination in plan)
                typer.echo(f"Dry run: {changed} of {len(plan)} managed tracks would be renamed.")
                for _, source, destination in [x for x in plan if x[1] != x[2]][:12]:
                    typer.echo(f"{source} -> {destination}")
                return
            changed = apply_csv_rename_plan(plan, state)
            csv_playlists = state.connection.execute(
                "SELECT playlist_id, title FROM sync_playlists WHERE playlist_id LIKE 'csv:%'"
            ).fetchall()
            for playlist in csv_playlists:
                ordered: list[Path] = []
                for item in state.playlist_items(playlist["playlist_id"]):
                    if item.get("resolved_video_id"):
                        track = state.track(item["resolved_video_id"])
                        if track and track.get("output_path"):
                            ordered.append(Path(track["output_path"]))
                target = workspace / "output" / "Playlists" / f"{sanitize_filename(playlist['title'])}.m3u8"
                write_m3u(ordered, target)
        except (OSError, ValueError) as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(1) from exc
    typer.echo(f"Renamed {changed} managed files and refreshed CSV playlists.")


@app.command()
def review(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
) -> None:
    """Launch the local Streamlit candidate-review interface."""
    database = workspace / "state" / "resolution.sqlite3"
    if not database.exists():
        typer.echo("No resolution state found. Run `ipod resolve` first.", err=True)
        raise typer.Exit(1)
    command = [
        sys.executable, "-m", "streamlit", "run",
        str(Path(__file__).with_name("review_app.py")), "--",
        "--workspace", str(workspace.resolve()),
    ]
    raise typer.Exit(subprocess.run(command, check=False).returncode)


def _decision(
    source_row_id: str, candidate_id: str, decision: str, workspace: Path, note: str
) -> None:
    db = StateDB(workspace / "state" / "resolution.sqlite3")
    try:
        db.decide(source_row_id, candidate_id, decision, note)
        write_duplicate_report(db, workspace)
    except (KeyError, ValueError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1) from exc
    finally:
        db.close()
    typer.echo(f"{decision.title()} {candidate_id} for {source_row_id}")


@app.command()
def approve(
    source_row_id: str,
    candidate_id: str,
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    note: Annotated[str, typer.Option(help="Required for intentional duplicate videos.")] = "",
) -> None:
    """Approve a candidate for a source track."""
    _decision(source_row_id, candidate_id, "approved", workspace, note)


@app.command()
def reject(
    source_row_id: str,
    candidate_id: str,
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
    note: Annotated[str, typer.Option(help="Optional decision note.")] = "",
) -> None:
    """Reject a candidate for a source track."""
    _decision(source_row_id, candidate_id, "rejected", workspace, note)


@app.command("export-review")
def export_review_command(
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
) -> None:
    """Export candidates and decisions to an editable CSV."""
    db = StateDB(workspace / "state" / "resolution.sqlite3")
    destination = export_review_file(db, workspace)
    db.close()
    typer.echo(f"Wrote {destination}")


@app.command("import-review")
def import_review_command(
    file_csv: Annotated[Path, typer.Argument(exists=True, dir_okay=False, readable=True)],
    workspace: Annotated[Path, typer.Option(help="Workspace directory.")] = DEFAULT_WORKSPACE,
) -> None:
    """Import review decisions while preserving existing state."""
    db = StateDB(workspace / "state" / "resolution.sqlite3")
    applied, errors = import_review_file(db, file_csv)
    write_duplicate_report(db, workspace)
    db.close()
    typer.echo(f"Applied {applied} decisions.")
    for error in errors:
        typer.echo(error, err=True)
    if errors:
        raise typer.Exit(1)


if __name__ == "__main__":
    app()
