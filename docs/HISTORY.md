# Project history

Background for anyone reading the code. Current behaviour lives in the
[README](../README.md); this file explains where the project came from and why
early decisions look the way they do.

## Timeline

| When | What happened |
| --- | --- |
| July | A CSV-driven downloader and Streamlit review app were built against an Apple Music export. They produced 394 files and a large review backlog. |
| November | The workflow was rebuilt around the YouTube Music library as the source of truth, replacing generic YouTube searching with exact catalog IDs. |
| December | Recovery audit, cleanup of the legacy chat/CSV scripts, `.env`-based paths, weekly library sync with deletion, and the product documentation set. |

## What changed from the July build

The recovered implementation is preserved, including its Apple Music CSV,
normalized metadata, resolver database, prior approvals, cached searches, and
review reports. The current workflow adds tables to the same SQLite file and
does not modify the legacy tables.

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

See [RECOVERY_AUDIT.md](RECOVERY_AUDIT.md) for the detailed audit and design
rationale.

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

## Why the default state directory kept its old name for a while

State was written to `~/Music/.desi-ipod-builder` before the project was renamed.
Rather than break an existing install, that directory is still used when it
already exists and the new default does not. Set `IPOD_WORKSPACE` in `.env` to
choose explicitly, and see the migration note in the README.
