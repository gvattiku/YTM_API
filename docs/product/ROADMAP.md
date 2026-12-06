# Roadmap

Sequenced by dependency, not by enthusiasm. Each item is small enough to land as
one pull request, and each one either unlocks the next or removes manual work.

## v0.2.0 — Baseline (shipped)

First tagged release: CSV-driven acquisition, exact-ID resolution, scoring,
exception queue, metadata and audio policy, artwork, incremental SQLite state,
17-command CLI, 40 tests. Merged the recovered July build with the download
workflow and landed it on `main`.

## v0.2.x — Foundation (shipped, unreleased)

- **Machine-specific paths in `.env`** — workspace, music root, config path, CSV,
  archive and credentials all come from a gitignored file. No personal paths in
  the repo. (ADR-006)
- **Weekly library sync** — the YouTube Music library is the source of truth;
  each run snapshots and diffs it, and prunes local files for removed songs with
  narrow rails and an empty-library guard. (ADR-002, ADR-003)

## v0.3.0 — Politeness and quality

Depends on nothing. Both items are about the pipeline telling the truth about
what it downloaded and how hard it leaned on the provider.

1. **Polite downloads.** Expose `sleep_requests`, `sleep_interval`,
   `max_sleep_interval`, `limit_rate`, a per-run cap and a per-day cap; add
   jitter; back off and stop on a bot-check rather than retrying into it. Record
   the pacing used in `last-sync.json` so a later failure is explainable. These
   are tuning starting points, not guarantees.
2. **Target 256 kbps.** Probe available formats, prefer the Premium AAC tier,
   fall back cleanly, and store the actual codec and bitrate per track. Add a
   quality report showing the share of tracks at target and what fell back.
3. **README rewrite for an outside reader.** Lead with the problem and a demo
   excerpt; move the July-build changelog and legacy review history into
   `docs/HISTORY.md`. A reader should understand the product in one screen
   without reading code.

Exit criteria: a quality report exists, pacing is configurable and recorded, and
a stranger can explain the project after one screen of README.

## v0.4.0 — Multi-account union

Depends on v0.3.0 pacing, because more accounts means more authenticated
sessions and the request budget must be shared rather than multiplied.

1. **Per-account snapshots and union read.** `account_id` on
   `library_snapshot`, one credential per account, isolated fetch failures,
   attribution, and a union-based deletion rule. (ADR-005)
2. **Source adapters.** Shared reader interface; Spotify export reader (ISRC
   where available); local-folder backfill so an existing library can seed
   state. (ADR-004)

Exit criteria: two accounts configured; removing from one keeps the file,
removing from both prunes it, and one account erroring changes nothing.

## Later / open

- **Canonical track key.** Same song with different video IDs across accounts or
  sources merging to one local file. Needs ISRC, else strict metadata plus
  duration. Decide alongside the Spotify adapter so it is solved once.
- **Music.app cleanup.** Pruning removes managed files but not copies already
  imported into Music.app. Needs the AppleScript path, and only matters if
  Music.app integration is on.
- **Wider release.** Credential storage, per-source consent, legal review of the
  terms-of-service position, packaging across platforms, failure isolation
  between users. The authorization and ToS questions decide whether this is a
  product at all; they are not engineering tasks and they come first.
- **Scheduling beyond one job.** Today the weekly library sync is a shell script
  with launchd/cron instructions. A generated scheduler would remove the last
  hand-edited file, but only once there is more than one job worth scheduling.

## Deliberately not planned

- DRM circumvention or subscription-file extraction.
- Cloud sync or a hosted service.
- A GUI. The CLI plus JSON reports is the interface; a review UI exists only for
  the exception queue, where the work is genuinely visual.
