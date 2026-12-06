# desi-ipod-builder

A local, incremental YouTube Music → AAC/M4A → macOS Music workflow for a
fourth- or fifth-generation iPod nano. It preserves YouTube Music playlist order, shares
one audio file across playlists, and stops uncertain recordings in an exception
queue instead of guessing.

Use this only for media you own, created, uploaded, or are otherwise authorized
to download. It does not bypass DRM or extract Apple Music subscription files.

Finished files go under `~/Music`, grouped into album folders. SQLite state,
artwork cache, playlists, and reports live in `~/Music/.desi-ipod-builder/`.
The Apple CSV and reviewed override file stay in the ignored local `input/`
folder and are not committed.

Product-level documentation lives in [docs/product/](docs/product/): the problem
and source model, the multi-account union design, the decision records, and the
roadmap.

## What changed from the July build

The recovered implementation is preserved, including its Apple Music CSV,
normalized metadata, resolver database, 130 prior approvals, 1,622 cached
searches, and review reports. The new workflow adds tables to the same SQLite
file and does not modify the legacy tables.

The primary path no longer performs generic YouTube searches:

1. `ytmusicapi.get_playlist(..., limit=None)` reads the playlist and exact video
   IDs in order.
2. `MUSIC_VIDEO_TYPE_ATV` entries are accepted as catalog audio.
3. An official music video (`OMV`) is replaced only by a unique match from its
   YouTube Music album or the YouTube Music **Songs** catalog.
4. Title, artist, album, recording version, and duration must all pass strict
   checks. UGC, covers, karaoke, uncertain remixes, unavailable items, and ties
   go to `exceptions.csv`.
5. `yt-dlp` receives the chosen exact `music.youtube.com/watch?v=...` URL. It
   never searches.

See [docs/RECOVERY_AUDIT.md](docs/RECOVERY_AUDIT.md) for the detailed audit and
design rationale.

## Requirements

- macOS on Apple Silicon or Intel
- Python 3.11+
- `ffmpeg`, `ffprobe`, and `yt-dlp`
- Music.app only if `music_app.enabled` is turned on

Cover art is embedded as a square, baseline RGB JPEG at 500 × 500 pixels.
YouTube Music album-ID artwork is cached and preferred over track thumbnails.
Apple documents synced artwork in Cover Flow, the album list, and Now
Playing. [iPod nano (4th generation) User Guide](https://cdsassets.apple.com/live/6GJYWVAV/user/ma629_ipod_nano_4th_gen_userguide.pdf#page=36)

```bash
brew install ffmpeg yt-dlp python@3.11
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
desi-ipod doctor
```

## Configuration and local paths

Machine-specific paths live in a gitignored `.env` at the repo root, so nothing
about your filesystem appears in this repository:

```bash
cp .env.example .env
$EDITOR .env
```

`.env` is read at startup. Real environment variables win over the file, and the
file wins over `config.yaml`. Keys:

| Key | Purpose | Default |
| --- | --- | --- |
| `IPOD_CONFIG` | `config.yaml` location | `./config.yaml` |
| `IPOD_WORKSPACE` | state, reports, artwork cache, playlists | `~/Music/.desi-ipod-builder` |
| `IPOD_MUSIC_DIR` | root for album folders | `library.music_directory` in config |
| `IPOD_INPUT_CSV` | default CSV for `sync-csv` | `./input/apple-music.csv` |
| `IPOD_ARCHIVE_FILE` | yt-dlp download archive | `<workspace>/state/yt-dlp-archive.txt` |
| `IPOD_AUTH_FILE` | YouTube Music credentials | `youtube_music.auth_file` in config |
| `IPOD_COOKIES_FROM_BROWSER` | yt-dlp browser cookies | unset |

`config.yaml`, `browser.json`, `oauth.json`, `.env`, `input/*` and `workspace/*`
are all ignored by Git.

## One-time setup

Public and unlisted playlists need no YouTube Music login:

```bash
desi-ipod configure \
  'https://music.youtube.com/playlist?list=YOUR_PLAYLIST_ID' \
  --name 'Desi Favorites'
desi-ipod sync --dry-run
desi-ipod exceptions
```

The first command records the playlist as discovery-only. Review the dry-run
summary, then explicitly enable acquisition only when you are authorized:

```bash
desi-ipod configure \
  'https://music.youtube.com/playlist?list=YOUR_PLAYLIST_ID' \
  --name 'Desi Favorites' \
  --authorized \
  --enable-downloads \
  --enable-music
```

For a private playlist, create browser authentication once and set
`youtube_music.auth_file: browser.json` in `config.yaml`:

```bash
source .venv/bin/activate
ytmusicapi browser
```

`browser.json` contains account credentials and is ignored by Git. Do not share
it. Browser credentials normally remain valid until that YouTube Music browser
session is logged out.

If yt-dlp itself needs the same signed-in browser session for an authorized
track, set `acquisition.cookies_from_browser` to `chrome`, `edge`, or the browser
you use. Leave it empty for normally playable public catalog audio.

## Weekly library sync

The YouTube Music library (Library -> Songs) is the source of truth. A weekly
run records what is in the library right now, diffs it against the previous
snapshot, and removes the local files for songs you deleted online.

```bash
desi-ipod library-sync --dry-run   # show added/removed without changing anything
desi-ipod library-sync             # write the snapshot and prune removed files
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
forwards arguments); see the header of that script for launchd and cron lines.

Known limitation, provisional: this deletes managed files under the music root. If
Music.app is pointed at that directory it may drop the track on its own, in which
case no extra step is needed. That is an assumption being verified rather than a
fact; see the Music.app issue on the roadmap.

## Regular use

```bash
cd "$IPOD_PROJECT"   # wherever you cloned this repo
source .venv/bin/activate
desi-ipod sync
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

Audit and repair the embedded covers in the current library without downloading
or re-encoding audio. Repair previews by default; use `--apply` to make atomic
metadata-only changes:

```bash
desi-ipod audit-artwork
desi-ipod repair-artwork --dry-run
desi-ipod repair-artwork --apply
```

Rename managed files and album folders from the original Apple CSV fields with
a preview first:

```bash
desi-ipod rename-from-csv --dry-run
desi-ipod rename-from-csv --apply
```

## Exceptions

```bash
desi-ipod exceptions
```

The detailed queue is
`~/Music/.desi-ipod-builder/output/Reports/exceptions.csv`. The simplest resolution is to replace
the uncertain entry in the YouTube Music playlist with the intended item from
YouTube Music's **Songs** results, then rerun `desi-ipod sync`. No approval is
required for already-classified catalog audio, and no uncertain candidate is
selected without an explicit reviewed override.

## Metadata and audio policy

The final M4A preserves title, artists, album artist, album/movie, track number,
disc number when supplied, year, artwork, and original Unicode. Album artist,
year, and track number are enriched from the YouTube Music album. Composer is
written only when YouTube Music returns an explicit composer/music-by credit;
`written_by` is not blindly treated as an Indian film composer credit.

YouTube's native AAC stream is preferred and copied byte-for-byte before tags
are added. A non-AAC stream is transcoded once; lossy audio is never converted
to FLAC or assigned an inflated bitrate. The validator requires AAC, at most two
channels, at most 48 kHz, at most 320 kbps, and a clean full decode.

## Music.app behavior

Music integration is opt-in. It uses the installed Music AppleScript interface:

- imports by a stable `desi-ipod:<video-id>` marker;
- reuses an existing library track by marker or exact file location;
- stores Music's persistent ID in SQLite;
- manages only playlists whose names start with `Desi iPod - ` by default;
- rebuilds those playlist memberships in YouTube Music order;
- applies confidence stars only to newly imported managed tracks; existing
  Music ratings are preserved;
- never deletes tracks from the Music library.

macOS will ask for Automation permission the first time it runs. If Music import
is disabled, M3U8 playlists and finished audio are still produced normally.

## State and deletion policy

- `~/Music/.desi-ipod-builder/state/resolution.sqlite3`: incremental state
- `~/Music/.desi-ipod-builder/state/yt-dlp-archive.txt`: acquisition history
- `~/Music/<album>/`: finished M4A library
- `~/Music/.desi-ipod-builder/output/Playlists/`: ordered M3U8 files
- `~/Music/.desi-ipod-builder/output/Reports/`: summaries and review queues

Removing an entry from an online *playlist* only removes it from the next
generated playlist snapshot; playlist removal never deletes audio.

Removing a song from the *library* is different: `library-sync` treats the
library as the source of truth and deletes the managed file, subject to the
rails described above. Each deletion is logged in `library_removals`, and the
location is computed from `$IPOD_MUSIC_DIR` / `$IPOD_WORKSPACE` rather than
hardcoded. Run `library-sync --dry-run` first if you are unsure what a prune
would take out.

Neither path deletes the yt-dlp archive or historical run records, and existing
output paths are never overwritten; an unexpected collision is reported as a
failure.

## Useful commands

```bash
desi-ipod status
desi-ipod verify
desi-ipod sync --dry-run
desi-ipod library-sync --dry-run
desi-ipod library-sync
pytest
```

`verify` performs a full decode check of every managed file, so it is slower
than normal incremental sync.

## Download from an Apple Music CSV

```bash
desi-ipod sync-csv input/apple-music.csv
desi-ipod sync-csv input/apple-music.csv --authorized
desi-ipod sync-csv input/apple-music.csv --authorized \
  --match-overrides input/csv-match-overrides.csv
```

The first command checks catalog matches and reports exceptions. Use the
second command when you're authorized to download every track in the input.
Both commands work before any online playlists are configured. The command
matches title, artist, album, and duration against YouTube Music's Songs
catalog and puts each verified recording in `~/Music`. Reviewed overrides must
select an available official Songs-catalog ID and include 1–3 confidence stars.
Check `~/Music/.desi-ipod-builder/output/Reports/exceptions.csv` for unresolved rows and
`~/Music/.desi-ipod-builder/output/Reports/last-sync.json` for download failures.

If the downloader reports errors from an outdated player integration, update
it inside the project's virtual environment with
`.venv/bin/python -m pip install --upgrade 'yt-dlp[default]'`, then rerun sync.

## Legacy review history

The July CSV workflow remains available but is no longer part of normal sync:

```bash
ipod inspect input/apple-music.csv
ipod normalize input/apple-music.csv
ipod status
ipod export-review
```

The old Streamlit reviewer is available only after installing
`pip install -e '.[legacy-review]'`. It is retained for historical decisions,
not required by the YouTube Music workflow. Its generic search action is
disabled; new resolution always goes through YouTube Music catalog IDs.
