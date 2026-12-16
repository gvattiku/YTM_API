# ipod-builder

I wanted my YouTube Music library on a 2000s iPod without hand-managing files.
This is the tool I built for that: it reads your authorized YouTube Music
library, resolves each song to an exact catalog recording, downloads native AAC,
writes clean tags and artwork, and keeps the local library in sync as you add and
remove songs online.

> **Use this only for media you own, created, uploaded, or are otherwise
> authorized to download.** It does not bypass DRM, and it does not touch Apple
> Music subscription files. Playlists that drive downloads must be enabled with
> an explicit `--authorized` flag, and a dry run is the default first step.

Built for the iPod nano (4th and 5th generation) and the iPod classic
(5th generation). Both take AAC in an M4A container, which is what this produces,
so nothing is re-encoded down to a lowest common format.

## The problem

Turning a streaming library into a curated offline library is mostly a matching
problem, not a downloading problem. Generic YouTube search finds the wrong
recording often enough that a library quietly fills with covers, karaoke
versions, and 8-minute uploads of a 4-minute song. So the tool is built around
refusing to guess:

- the library (Library → Songs) is the source of truth, not a playlist;
- every entry resolves to a specific YouTube Music catalog ID before anything is
  downloaded;
- anything ambiguous goes to a review queue instead of onto the device;
- only songs you already own the rights to are ever fetched.

The product reasoning, decision records, and roadmap are in
[docs/product/](docs/product/).

## Quick start

```bash
brew install ffmpeg yt-dlp python@3.11
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'

cp .env.example .env     # your paths stay in this gitignored file
$EDITOR .env
ipod doctor
```

`doctor` checks `ffmpeg`, `ffprobe`, `yt-dlp`, your paths, and your credentials
before anything touches the network.

## Weekly library sync

A weekly job records what is in your YouTube Music library right now, diffs it
against the previous run, and removes local files for songs you deleted online.
That keeps one source of truth instead of a list that drifts.

```bash
ipod library-sync --dry-run   # show added/removed without changing anything
ipod library-sync             # write the snapshot and prune removed files
```

What a run does:

- reads every saved song through the authenticated client (`ytmusicapi`);
- records each one in `library_snapshot` with first- and last-seen timestamps;
- diffs against the previous run: added, removed, unchanged;
- for a removed song, deletes the managed file from `sync_tracks.output_path`
  and prunes the album folder if it becomes empty;
- writes each removal to `library_removals` (path, whether the file was
  actually deleted, and why);
- writes `output/Reports/library-sync.json` and prints a one-line summary.

Deletion is deliberately narrow. A file is only removed when the song is gone
from the library, `sync_tracks` has an `output_path` for that exact video ID,
and that path resolves inside the music root. Files outside the root are skipped
and logged.

Safety rails:

- `--dry-run` writes no state and deletes nothing.
- `--keep-removed` records removals but keeps the files (`library.remove_deleted`
  in `config.yaml` sets the default).
- If the library returns zero songs while the snapshot is not empty, the run
  aborts instead of deleting everything. Use `--allow-empty` only when you truly
  removed every song. An expired `browser.json` looks exactly like an empty
  library, so this guard is what stops an auth expiry from wiping your files.

Schedule it weekly with `scripts/weekly-library-sync.sh` (it loads `.env` and
forwards arguments); the header of that script has launchd and cron lines. A slow
run is fine — politeness and rate limiting are deliberate design constraints, not
an oversight.

## Signing in

Public and unlisted playlists need no login.

For a private library, create browser authentication once and set
`youtube_music.auth_file: browser.json` in `config.yaml`:

```bash
ytmusicapi browser
```

`browser.json` holds account credentials, is gitignored, and should not be
shared. It normally stays valid until that YouTube Music browser session is
logged out.

If yt-dlp itself needs the same signed-in session for an authorized track, set
`acquisition.cookies_from_browser` to `chrome`, `edge`, or whichever browser you
use. Leave it empty for normally playable public catalog audio.

## Daily use

```bash
ipod sync
```

That one command:

- refreshes all configured playlists;
- resolves only new/current entries and reuses cached album/credit metadata;
- downloads only authorized, not-yet-managed exact video IDs;
- resumes partial yt-dlp downloads and maintains a download archive;
- copies native AAC/M4A without re-encoding;
- transcodes a non-AAC fallback once to 192 kbps AAC;
- embeds Unicode tags and normalized 500 px JPEG artwork;
- decode-checks each new file with ffmpeg;
- writes ordered M3U8 playlists;
- optionally imports files, applies confidence stars to newly imported tracks,
  and rebuilds a managed playlist in Music.app;
- prints a concise summary and writes `last-sync.json`.

Connect the iPod afterward and use Finder's normal Music sync. The application
never edits Music's internal database and never writes to the iPod filesystem.

Audit and repair embedded covers without downloading or re-encoding audio.
Repair previews by default; `--apply` makes atomic metadata-only changes:

```bash
ipod audit-artwork
ipod repair-artwork --dry-run
ipod repair-artwork --apply
```

Rename managed files and album folders from the original Apple CSV fields, with
a preview first:

```bash
ipod rename-from-csv --dry-run
ipod rename-from-csv --apply
```

## Exceptions

```bash
ipod exceptions
```

The queue is `<workspace>/output/Reports/exceptions.csv`. The usual fix is to
replace the uncertain entry in YouTube Music with the intended item from the
**Songs** results, then rerun `ipod sync`. Already-classified catalog audio needs
no approval, and no uncertain candidate is selected without a reviewed override.

## Configuration and local paths

Machine-specific paths live in a gitignored `.env` at the repo root, so nothing
about your filesystem appears in this repository. `.env` is read at startup;
real environment variables win over the file, and the file wins over
`config.yaml`.

| Key | Purpose | Default |
| --- | --- | --- |
| `IPOD_CONFIG` | `config.yaml` location | `./config.yaml` |
| `IPOD_WORKSPACE` | state, reports, artwork cache, playlists | `~/Music/.ipod-builder` |
| `IPOD_MUSIC_DIR` | root for album folders | `library.music_directory` in config |
| `IPOD_INPUT_CSV` | default CSV for `sync-csv` | `./input/apple-music.csv` |
| `IPOD_ARCHIVE_FILE` | yt-dlp download archive | `<workspace>/state/yt-dlp-archive.txt` |
| `IPOD_AUTH_FILE` | YouTube Music credentials | `youtube_music.auth_file` in config |
| `IPOD_COOKIES_FILE` | cookies file passed to the download call only (preferred) | unset |
| `IPOD_COOKIES_FROM_BROWSER` | yt-dlp browser cookies, download call only | unset |
| `IPOD_DOWNLOAD_TIER` | `auto`, `standard` (never use cookies) or `premium` | `auto` |
| `IPOD_SLEEP_MEAN_SECONDS`, `_SIGMA_`, `_MIN_`, `_MAX_` | Gaussian gap between downloads | 12 / 4 / 5 / 45 |
| `IPOD_SLEEP_REQUESTS`, `IPOD_LIMIT_RATE` | yt-dlp request sleep and bandwidth cap | 1 / unset |
| `IPOD_MAX_PER_RUN`, `IPOD_MAX_PER_DAY` | download budgets | 60 / 120 |
| `IPOD_BACKOFF_BASE_MINUTES`, `IPOD_RETRY_ATTEMPTS` | bot-check backoff and automatic retries | 60 / 2 |
| `IPOD_GRACE_RUNS` | weekly runs a song must be absent before its file is retired | 2 |
| `IPOD_QUALITY_TARGET_KBPS` | upgrade target | 256 |
| `IPOD_STORE_KIND` | `local` or `drive` (a drive needs `ipod store init`) | `local` |
| `IPOD_KEEP_REPLACED` | keep the old file under `<workspace>/replaced` after an upgrade | `true` |

`config.yaml`, `browser.json`, `oauth.json`, `.env`, `input/*` and `workspace/*`
are all ignored by Git.

### Upgrading from an earlier checkout

The project and its command were renamed: the package is `ipod-builder` and the
command is `ipod` (it used to be `desi-ipod`). After pulling, reinstall so the
entry point updates:

```bash
python -m pip install -e '.[dev]'
```

If you already had state, it lives in `~/Music/.desi-ipod-builder`. That
directory is still used automatically when it exists and the new default does
not, so downloads and their resolution state never split apart. To be explicit,
set `IPOD_WORKSPACE` and `IPOD_ARCHIVE_FILE` in `.env` to the old paths, or move
the directory and update both keys.

## Metadata and audio policy

The final M4A preserves title, artists, album artist, album/movie, track number,
disc number when supplied, year, artwork, and original Unicode. Album artist,
year, and track number are enriched from the YouTube Music album. Composer is
written only when YouTube Music returns an explicit composer/music-by credit;
`written_by` is not blindly treated as a film composer credit.

Cover art is embedded as a square, baseline RGB JPEG at 500 × 500 pixels.
YouTube Music album-ID artwork is cached and preferred over track thumbnails.

YouTube's native AAC stream is preferred and copied byte-for-byte before tags are
added. A non-AAC stream is transcoded once; lossy audio is never converted to
FLAC or assigned an inflated bitrate. The validator requires AAC, at most two
channels, at most 48 kHz, at most 320 kbps, and a clean full decode. The best
available stream is recorded in a log so a future re-acquisition can be
justified rather than guessed.

## Music.app behavior

Music integration is opt-in. It uses the installed Music AppleScript interface:

- imports by a stable file-comment marker, `desi-ipod:<video-id>`;
- reuses an existing library track by marker or exact file location;
- stores Music's persistent ID in SQLite;
- manages only playlists whose names start with a configured prefix;
- rebuilds those playlist memberships in YouTube Music order;
- applies confidence stars only to newly imported managed tracks; existing
  Music ratings are preserved;
- never deletes tracks from the Music library.

That marker string predates the project rename. It is a byte-for-byte key inside
already-imported files, so it is kept as-is; renaming it would orphan every track
imported before the change.

macOS asks for Automation permission the first time it runs. If Music import is
disabled, M3U8 playlists and finished audio are still produced normally.

## State and deletion policy

- `<workspace>/state/resolution.sqlite3`: incremental state
- `<workspace>/state/yt-dlp-archive.txt`: acquisition history
- `~/Music/<album>/`: finished M4A library
- `<workspace>/output/Playlists/`: ordered M3U8 files
- `<workspace>/output/Reports/`: summaries and review queues

Removing an entry from an online *playlist* only removes it from the next
generated playlist snapshot; playlist removal never deletes audio.

Removing a song from the *library* is different: `library-sync` treats the
library as the source of truth and deletes the managed file, subject to the rails
above. Each deletion is logged in `library_removals`, and the location is
computed from `$IPOD_MUSIC_DIR` / `$IPOD_WORKSPACE` rather than hardcoded. Run
`library-sync --dry-run` first if you are unsure what a prune would take out.

Neither path deletes the yt-dlp archive or historical run records, and existing
output paths are never overwritten; an unexpected collision is reported as a
failure.

## Useful commands

```bash
ipod status
ipod verify            # full ffmpeg decode check of every managed file
ipod sync --dry-run
ipod library-sync --dry-run
ipod quality-report [--scan]   # what was actually received, per track
ipod reconcile                 # what the next runs would acquire, upgrade or retire
ipod explain VIDEO_ID          # why a file is here: its lifecycle
ipod store status|init|move    # local or removable-drive storage; move previews first
ipod upgrade-quality [--apply] # replace standard-tier files with premium ones
pytest
```

## Download from an Apple Music CSV

```bash
ipod sync-csv input/apple-music.csv
ipod sync-csv input/apple-music.csv --authorized
ipod sync-csv input/apple-music.csv --authorized \
  --match-overrides input/csv-match-overrides.csv
```

The first command only checks catalog matches and reports exceptions. Use the
second when you are authorized to download every track in the input. Both work
before any online playlists are configured. The command matches title, artist,
album, and duration against YouTube Music's Songs catalog and puts each verified
recording in `~/Music`. Reviewed overrides must select an available official
Songs-catalog ID and include 1–3 confidence stars.

If the downloader reports errors from an outdated player integration, update it
inside the project's virtual environment with
`.venv/bin/python -m pip install --upgrade 'yt-dlp[default]'`, then rerun sync.

## Documentation map

| File | What it covers |
| --- | --- |
| [docs/product/PRODUCT_MAP.md](docs/product/PRODUCT_MAP.md) | problem, users, source model, what is shipped vs designed |
| [docs/product/DECISIONS.md](docs/product/DECISIONS.md) | decision records, including the open questions behind them |
| [docs/product/ROADMAP.md](docs/product/ROADMAP.md) | milestones and the issues behind them |
| [docs/product/ARCHITECTURE.md](docs/product/ARCHITECTURE.md) | target layout and data flow |
| [docs/runbooks/ACCOUNT_SAFETY.md](docs/runbooks/ACCOUNT_SAFETY.md) | what reduces account risk, and what does not |
| [docs/HISTORY.md](docs/HISTORY.md) | where the project came from, including the July CSV build |
| [docs/RECOVERY_AUDIT.md](docs/RECOVERY_AUDIT.md) | how the earlier code was recovered and audited |
| [docs/CONFIDENCE_STARS.md](docs/CONFIDENCE_STARS.md) | the confidence-star review model |
| [docs/ARTWORK_AND_CSV_FOLLOWUP.md](docs/ARTWORK_AND_CSV_FOLLOWUP.md) | artwork/CSV state and remaining matches |
| [docs/ISSUES.md](docs/ISSUES.md) | how work is tracked as issues with acceptance criteria |

## Status

Working end to end against a real library of several hundred tracks. The weekly
job, deletion rails, `.env` configuration, and Music.app opt-in are covered by
the test suite. Request pacing, quality measurement, reconcile,
storage backends and download tiers are implemented and tested with fakes, but
not yet proven on a real Mac: a bot-check exits with code 75 after automatic
retries so a scheduler can try later. Multi-channel union and Music.app
verification are tracked as issues rather than half-built features; the roadmap
says which are decided and which are still open.
