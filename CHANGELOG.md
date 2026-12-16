# Changelog

All notable changes to this project are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Releases before `0.2.0` were not tagged; the pre-tag lineage is described in
[Legacy history](#legacy-history-untagged) below and in
[docs/RECOVERY_AUDIT.md](docs/RECOVERY_AUDIT.md).

## [Unreleased]

### Changed

- The project is named `ipod-builder` and the command is `ipod`. The old
  `desi-ipod` entry point is gone, so an existing virtual environment needs
  `pip install -e '.[dev]'` again after pulling.
- Default state directory is `~/Music/.ipod-builder`. An existing
  `~/Music/.desi-ipod-builder` is still used automatically when the new default
  does not exist, so upgrades never split downloads from their resolution state.
  `IPOD_WORKSPACE` and `IPOD_ARCHIVE_FILE` override either path.
- README rewritten product-first; the July-build notes and legacy review history
  moved to [docs/HISTORY.md](docs/HISTORY.md), and issue/process conventions are
  documented in [docs/ISSUES.md](docs/ISSUES.md).
- Device support is described once, as iPod nano (4th/5th generation) and iPod
  classic (5th generation); other docs no longer name a single device.

### Added (feature branch `feature/polite-quality-reconcile`)

- Polite downloads (#6): Gaussian-spaced download starts, per-run and per-day caps
  (the day cap persists in SQLite), `--limit-rate` and `--sleep-requests` passed to
  yt-dlp, all configured from `.env`. A bot-check or rate-limit response stops the
  run, records a randomized backoff window that grows with consecutive challenges,
  refuses downloads until it passes (even from a later run), retries automatically
  up to `IPOD_RETRY_ATTEMPTS` times, and exits 75 if it persists. Deferred tracks are
  counted separately from failures. Pacing actually used is written to
  `last-sync.json`.

- Audio quality log (#7): every download records the yt-dlp format id, codec,
  measured bitrate, sample rate, channels and method in an append-only
  `acquisition_log` table, so a later comparison or upgrade can use history. New
  `ipod quality-report` summarizes the latest measurement per track against a
  target (`IPOD_QUALITY_TARGET_KBPS`, default 256), lists upgrade candidates, and
  `--scan` measures existing files locally without any network use. Nothing is
  transcoded to hit a number.

- Reconcile with a grace period (#14): a song missing from the library is
  tombstoned and retired only after `IPOD_GRACE_RUNS` (default 2) consecutive
  successful runs; reappearing clears the tombstone and a failed library read
  records no absence. Lifecycle events (seen, tombstoned, restored, retired,
  acquired, failed) go to an append-only `track_events` table. New
  `ipod reconcile` (read-only plan: acquire, upgrade, awaiting retirement) and
  `ipod explain VIDEO_ID` (why a file is here). `library-sync` itself keeps
  `grace_runs=1` as the function default; the CLI applies the configured value.

- Storage backends (#15): `IPOD_STORE_KIND=local|drive`. A drive is available only
  when `ipod store init` has written its marker, so an unmounted volume is never
  mistaken for an empty library. When the store is away, downloads stop
  (`store-unavailable`) and retirement is deferred while the weekly diff is still
  recorded. `ipod store status|init|move`: move previews by default, verifies a
  SHA-256 before removing the source, and never re-downloads. Each track records
  its backend and content hash.

- Download tiers (#16): `standard` (no cookies) and `premium` (cookies). Cookies
  come from `IPOD_COOKIES_FILE` or `IPOD_COOKIES_FROM_BROWSER` and reach only the
  yt-dlp download call; library reads and catalog resolution never see them.
  `IPOD_DOWNLOAD_TIER=standard` disables them even when configured.
  `ipod upgrade-quality` previews by default; `--apply` replaces standard-tier
  files oldest first inside the pacing budget. A replacement needs a measured gain
  of at least 10 kbps, carries over every tag, passes validation, and the old file
  is kept in `<workspace>/replaced`.

### Unchanged on purpose

- The Music.app import marker stays `desi-ipod:<video-id>`. It is written into
  already-imported files and compared byte-for-byte, so renaming it would orphan
  existing tracks.

### Added

- `ipod library-sync`: treats the YouTube Music library (Library → Songs)
  as the source of truth. Each run snapshots every saved song into
  `library_snapshot`, diffs it against the previous run, and reports added,
  removed and unchanged songs.
- Removed songs delete their managed local file, pruned only when the path sits
  inside the music root; every deletion is logged in `library_removals` with the
  path and outcome. `--keep-removed` records removals without deleting, and
  `library.remove_deleted` sets the default.
- A zero-song library with a non-empty snapshot aborts the run rather than
  deleting everything; `--allow-empty` opts in. This is guard against an expired
  `browser.json` looking like an empty library.
- `scripts/weekly-library-sync.sh`: path-agnostic weekly runner that loads
  `.env`; works from launchd or cron.
- Machine-specific paths now load from a gitignored `.env` (`IPOD_CONFIG`,
  `IPOD_WORKSPACE`, `IPOD_MUSIC_DIR`, `IPOD_INPUT_CSV`, `IPOD_ARCHIVE_FILE`,
  `IPOD_AUTH_FILE`, `IPOD_COOKIES_FROM_BROWSER`) instead of `config.yaml` or the
  source tree.

### Changed

- README no longer contains absolute personal paths; `docs/RECOVERY_AUDIT.md`
  drops them too.
- The deletion policy section now distinguishes playlist removal (never deletes
  audio) from library removal (deletes the managed file, with rails).

### Known limitations

- `library-sync` removes managed files but not copies already imported into
  Music.app; that needs the AppleScript path and is still manual.

## [0.2.0] - 2026-12-05

First tagged release. Consolidates the recovered July build with the CSV-driven
download workflow and lands everything on `main`.

### Added

- CSV-driven acquisition path: `ipod sync-csv` matches an Apple Music CSV
  to official songs, resolves each one against YouTube Music, and downloads
  without ever letting `yt-dlp` perform a free-text search. It runs as a
  dry-run match by default and acquires only when `--authorized` is passed.
- Exact-ID resolution pipeline in `src/ipod/resolution.py` and
  `src/ipod/resolver.py`:
  - `ytmusicapi.get_playlist(..., limit=None)` reads playlists in order with
    exact video IDs.
  - `MUSIC_VIDEO_TYPE_ATV` entries are accepted as catalog audio.
  - An official music video (`OMV`) is replaced only by a unique match from its
    YouTube Music album or the YouTube Music **Songs** catalog.
  - Title, artist, album, recording version, and duration must all pass strict
    checks before a download proceeds.
- Confidence scoring in `src/ipod/scoring.py`; anything UGC, a cover, karaoke,
  an uncertain remix, unavailable, or tied is routed to the exception queue
  instead of guessed at.
- Exception queue (`exceptions.csv`) with an interactive review flow, so
  uncertain tracks are surfaced rather than silently mangled.
- Metadata and audio policy in `src/ipod/tagger.py`, `src/ipod/transcoder.py`,
  `src/ipod/validator.py`: native AAC is preferred and copied without
  re-encoding, with a 192 kbps transcode as fallback and a validator that
  rejects files outside the accepted bitrate range.
- Artwork pipeline in `src/ipod/artwork.py` and
  `src/ipod/artwork_library.py`: square, baseline RGB JPEG at 500 × 500, with
  YouTube Music album-ID artwork cached and preferred over track thumbnails.
- Incremental state in `src/ipod/state.py` and `src/ipod/library_state.py`:
  SQLite tables for resolved video IDs, a download archive, and library state,
  added alongside the legacy tables without modifying them.
- Playlist handling in `src/ipod/playlists.py`: playlist order is preserved and
  one audio file is shared across playlists rather than duplicated.
- Optional Music.app integration (`src/ipod/music_app.py`) and an AppleScript
  helper at `scripts/music_sync.applescript`.
- CLI (`ipod` entry point) with 17 commands: `doctor`,
  `inspect`, `normalize`, `status`, `configure`, `sync`, `sync-csv`,
  `exceptions`, `verify`, `audit-artwork`, `repair-artwork`, `rename-from-csv`,
  `review`, `approve`, `reject`, `export-review`, and `import-review`.
- `--authorized` guard on both `sync` and `sync-csv`: acquisition is off unless
  the user explicitly confirms they are authorized to download the material.
  `sync-csv` without the flag only matches and reports.
- Test suite under `tests/`: 40 tests covering acquisition, artwork, CLI, CSV
  loading and sync, normalization, resolution and state, scoring, sync, and the
  YouTube Music catalog.

### Changed

- `main` is now the integration branch for the workflow. It previously held only
  `chat.py`, an unrelated PySpark CSV helper.
- The repo layout follows a `src/` layout (`src/ipod/`) with `hatchling` as the
  build backend and `pyproject.toml` as the single source of packaging config.

### Fixed

- Nothing user-facing; this is the first tagged baseline.

### Security

- `.gitignore` excludes `browser.json`, `oauth.json`, and `config.yaml`, so
  YouTube Music session credentials cannot be committed.
- `input/*` and `workspace/*` are ignored (keeping only `.gitkeep`), so CSV
  inputs, local audio, and generated reports stay out of the repo.
- Pre-release scan of tracked content found no credentials, cookies, or API
  keys.

### Moved

- `chat.py` → `archive/chat_csv_cleanup.py`. It is an unrelated Spark CSV
  cleaning script that predates this project and has no role in the workflow.
  It is kept for provenance only; see `archive/README.md`.

## Legacy history (untagged)

| Stage | What existed | Notes |
| --- | --- | --- |
| July build | Apple Music CSV ingestion, normalized metadata, resolver database, 130 prior approvals, 1,622 cached searches, review reports | Recovered and preserved; legacy SQLite tables are untouched. See [docs/RECOVERY_AUDIT.md](docs/RECOVERY_AUDIT.md). |
| first working build (since renamed `ipod-builder`) | CSV-driven YouTube Music → AAC/M4A → macOS Music workflow, exact-ID resolution, exception queue, 40 tests | Merged to `main` via PR #1. |
| `chat.py` | Standalone PySpark CSV escape-fixing helper | Unrelated to the project; now archived. |

[0.2.0]: https://github.com/gvattiku/YTM_API/releases/tag/v0.2.0
