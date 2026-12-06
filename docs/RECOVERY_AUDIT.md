# Recovery audit — 2026-12-02

## Recovered locations and history

The earlier project was not stored in a Git repository under the project's
current name, `ipod-builder`. Two directories named `YTM_API` were found:

- a local `GitHub/YTM_API` working copy
- a local `VSCode/YTM_API` working copy

(Absolute paths are omitted deliberately; they were machine-specific and are
not part of the project's history.)

The GitHub copy has one unrelated committed `chat.py` Spark experiment. The
actual iPod application was an untracked `ipod/` directory, so it has no useful
commit history. The VSCode copy is an older one-file API experiment. The source
`ipod/` directory was copied intact into this recovered project before edits;
the old directories were not modified.

## Preserved local state

At recovery time:

- 415 normalized Apple Music source rows were registered in SQLite;
- 130 tracks were approved and 285 remained review-needed;
- 2,075 YouTube candidates had been stored;
- 1,622 generic search queries were cached;
- the Apple CSV, normalized CSV, SQLite database, config, and reports existed;
- there were no M4A, MP3, AAC, Opus, WebM, FLAC, or WAV files in the project;
- there was therefore no prior download archive or downloaded music to migrate.

SHA-256 hashes were taken before implementation during the audit. The working
copy retains the data files, and the v2 schema is additive: legacy `tracks`,
`candidates`, and `query_cache` tables remain present.

## What worked

- resilient Apple CSV/header/encoding normalization;
- NFC Unicode preservation and filename sanitization;
- conservative candidate scoring with duration and version checks;
- SQLite caching and resumable per-track resolution;
- artwork preparation, M4A tagging, ffprobe inspection, and AAC transcoding
  helpers;
- review export/import and duplicate reports;
- 22 legacy automated tests, all passing before the migration.

## What was incomplete

The README accurately described acquisition as a future stage. `downloader.py`,
`tagger.py`, `transcoder.py`, `validator.py`, and `playlists.py` were isolated
helpers with no end-to-end command. There was no command that downloaded an
approved track, embedded metadata/artwork, organized it, created a usable
playlist, or imported it into Music.app.

## Why it became cumbersome

Every Apple Music row generated up to four generic YouTube search queries. The
workflow then required separate normalize, resolve, export/review, approve, and
status steps. The 415 rows expanded into 2,075 candidates, yet 69% of the tracks
still required review. Random uploads and music videos were structurally hard
to avoid because identity was discarded before search. Manual Streamlit or CSV
review could approve a candidate, but there was no acquisition stage afterward.

## Current ytmusicapi assessment

The implementation targets stable `ytmusicapi` 1.12.4 (released 2026-11-17).
Its current API provides the required primitives:

- `get_playlist(id, limit=None)` returns all tracks in order, including exact
  `videoId`, structured artist/album data, duration, availability, thumbnails,
  and `videoType`;
- `MUSIC_VIDEO_TYPE_ATV` is the catalog's high-quality artist audio type;
- `get_album()` supplies official album audio IDs, album artist, year, track
  numbers, and credit browse IDs;
- `search(..., filter="songs")` limits fallback lookup to the YouTube Music
  Songs catalog rather than generic YouTube search;
- `get_song_credits()` exposes structured credits when the catalog supplies
  them.

`ytmusicapi` is an unofficial client of YouTube Music's web API, so upstream
response changes remain an operational risk. Its authenticated flows should be
treated as credentials, and private-playlist access may occasionally need auth
renewal. Primary references:

- <https://ytmusicapi.readthedocs.io/en/stable/reference/playlists.html>
- <https://ytmusicapi.readthedocs.io/en/stable/reference/browsing.html>
- <https://ytmusicapi.readthedocs.io/en/stable/reference/search.html>
- <https://ytmusicapi.readthedocs.io/en/stable/setup/browser.html>

## Smallest architectural change

The project remains a local Python CLI. The new implementation reuses the
configuration models, SQLite database, normalization, scoring concepts,
artwork, tagger, transcoder, validator, and playlist writer. It adds:

- a YouTube Music catalog adapter and strict resolver;
- additive playlist/track/exception/run/cache tables;
- an exact-ID acquisition and finalization pipeline;
- one `ipod sync` orchestrator;
- a compiled AppleScript integration using Music's supported scripting API.

No server, Docker container, cloud service, database service, frontend
framework, paid dependency, direct Music database edit, or direct iPod write is
used.

## Music.app investigation

The installed Music scripting definition exposes supported commands and
properties for adding files, creating user playlists, duplicating tracks into a
playlist, reading file locations, and reading persistent IDs. The included
script compiled successfully against the installed Music app on 2026-12-02.

The real user library was intentionally not mutated during development because
no authorized sample playlist/audio was supplied. Unit tests verify command
construction and persistent-ID handling. The first enabled run should be made
after `sync --dry-run`; macOS will request Automation permission. The script
only clears membership of its own namespaced playlist and never deletes a
library track.

## Verification performed

The current suite covers:

- Telugu, Hindi, and Tamil playlist fixtures;
- direct ATV audio and OMV-to-album-audio substitution;
- UGC/cover rejection, duration mismatch, and ambiguous-match refusal;
- exact-ID download command construction with no search;
- Unicode metadata and explicit composer credits;
- native AAC passthrough, tagging, ffprobe limits, and full ffmpeg decode;
- multiple playlist membership without duplicate audio;
- playlist order, incremental state, and rerun idempotency;
- Music.app marker/persistent-ID command handling;
- every legacy CSV/scoring/resolution test.

All 34 automated tests pass. A metadata-only live request to the public playlist
used in the ytmusicapi documentation also succeeded with ytmusicapi 1.12.4. Its
real response contained the fields the adapter expects (`videoId`, `videoType`,
artists, album, duration, availability, artwork, and credit browse ID) and
included ATV, OMV, UGC, and unclassified entries. This confirms why the strict
classification/exception branches are necessary. No audio was requested.

A live private playlist test still requires the user's playlist URL and, if it
is private, one-time authentication. No copyrighted track was downloaded merely
for development testing.
