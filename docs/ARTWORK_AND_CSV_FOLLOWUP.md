# Artwork, CSV names, and remaining matches

## Current library

The managed library contains 394 unique local M4A recordings for 396 matched
rows in the 415-row Apple Music CSV. The two extra row matches point to the
same recordings. Nineteen rows remain in the exception report. Seventy-four
new files were downloaded in this pass; 320 earlier files were reused. The
files are organized and named from the CSV's track and album fields beneath
`~/Music`.

The current reports and SQLite state live in
`~/Music/.desi-ipod-builder/`. The private source CSV and reviewed candidate
overrides are local project inputs and are excluded from Git.

## Artwork

The pipeline prefers YouTube Music album thumbnails, caches them by stable
album ID, preserves aspect ratio on a black 500 × 500 canvas, and writes a
quality-90 baseline RGB JPEG. M4A files contain one JPEG `covr` cover. The
final managed-library audit found 394/394 tracks with compliant embedded
covers; a repair dry run found no further changes. This verifies the file
artwork format, not whether every image is the correct edition or whether the
iPod's synchronized artwork database displays it correctly.

Apple's fourth-generation Nano guide says artwork can appear in Cover Flow,
the album list, and Now Playing. The device-side artwork sync option and a
physical Nano display still need to be checked during a real device sync.

## Names and remaining matches

`rename-from-csv --apply` renamed managed files and folders using the original
CSV track and album names, updated managed paths, and refreshed ordered CSV
playlists. It does not rewrite official catalog metadata inside the audio.

The remaining 19 rows have no selected candidate in the reviewed override
list. Their candidate evidence is in
`~/Music/.desi-ipod-builder/output/Reports/csv-catalog-candidates.csv`, and
their current status is in `exceptions.csv`. Resolve them by finding a
legitimate local-file source or reviewing an exact official Songs-catalog
recording before adding an override. The confidence-star rubric and how the
reviewed matches were classified are documented in
[`CONFIDENCE_STARS.md`](CONFIDENCE_STARS.md).

## Apple Music and device import

The files are ready to import into Music.app and then sync to the Nano. The
supported AppleScript integration is configured, but the Music scripting
service was unavailable during this run, so no Music library or playlist
changes were made. Once Music.app automation is available, import through the
project command and verify the managed playlist in Music before device sync.

References:

- [iPod nano (4th generation) User Guide: viewing album artwork](https://cdsassets.apple.com/live/6GJYWVAV/user/ma629_ipod_nano_4th_gen_userguide.pdf#page=36)
- [Apple Support: identify iPod models](https://support.apple.com/en-us/103823)
