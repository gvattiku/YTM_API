# Roadmap

Sequenced by dependency, not by enthusiasm. Each item is small enough to land as
one pull request, and each one either unlocks the next or removes manual work.

This roadmap is mirrored on GitHub: milestones carry the same names, and every
committed item below has an issue with acceptance criteria. The document explains
the sequencing; the issues define done.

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

1. **Polite downloads** ([#6](https://github.com/gvattiku/YTM_API/issues/6)). Expose `sleep_requests`, `sleep_interval`,
   `max_sleep_interval`, `limit_rate`, a per-run cap and a per-day cap; add
   jitter; back off and stop on a bot-check rather than retrying into it. Record
   the pacing used in `last-sync.json` so a later failure is explainable. These
   are tuning starting points, not guarantees.
2. **Audio quality: capture the best available and report it** ([#7](https://github.com/gvattiku/YTM_API/issues/7)).
   Store the actual codec and bitrate per track, add a quality report, and keep
   the one-time backfill as a separate opt-in job. Never transcode upward to hit
   a number. One format-availability measurement with real cookies is in (one track: premium AAC
   at about 258 kbps exists; anonymous tops out near 130 kbps). Still a sample of one:
   without it, the honest feature is "report what you got", not "request 256".
3. **README rewrite for an outside reader** ([#8](https://github.com/gvattiku/YTM_API/issues/8)). Lead with the problem
   and a synthetic demo excerpt; move the July-build changelog and legacy review
   history into `docs/HISTORY.md`. A reader should understand the product in one
   screen without reading code.

Exit criteria: a quality report exists, pacing is configurable and recorded, and
a stranger can explain the project after one screen of README.

## v0.4.0 — Multi-account union

Depends on v0.3.0 pacing, because more accounts means more authenticated
sessions and the request budget must be shared rather than multiplied.

1. **Union read across two channels** ([#9](https://github.com/gvattiku/YTM_API/issues/9)). `account_id` on
   `library_snapshot`, one credential per channel, isolated fetch failures,
   attribution, and a union-based deletion rule. Both channels are on one
   Premium account and are mutually exclusive today, so no staleness rule and no
   canonical-key merge yet. (ADR-005)
2. **Music.app behaviour check** ([#10](https://github.com/gvattiku/YTM_API/issues/10)). Music.app is pointed at the
   managed directory, so pruning may need no Music.app step. Verify before the
   README keeps claiming otherwise. (ADR-008)

Exit criteria: two accounts configured; removing from one keeps the file,
removing from both prunes it, and one account erroring changes nothing.

## v0.5.0 — Reconcile, storage, tiers

Depends on v0.3.0: the tiers need the daily budget, and an upgrade job is only safe
when the download stage is polite.

1. **Reconcile loop with a grace period** ([#14](https://github.com/gvattiku/YTM_API/issues/14)). Per-track states, three
   idempotent queues, tombstones, retire after N clean absences. (ADR-010)
2. **Storage backends** ([#15](https://github.com/gvattiku/YTM_API/issues/15)). Audio on a drive, ledger as the library,
   moves that never re-download. (ADR-011)
3. **Download tiers** ([#16](https://github.com/gvattiku/YTM_API/issues/16)). Credentials only on the download call;
   an upgrade job inside the budget. The #7 measurement confirmed the tier
   exists on one track. (ADR-012)
4. **Restructure the package** ([#17](https://github.com/gvattiku/YTM_API/issues/17)). Sequenced last, so the layout is
   shaped by working code. See [ARCHITECTURE.md](ARCHITECTURE.md).

Exit criteria: a partial or failed library read deletes nothing; files can move to
a drive with no re-download; credentials appear only on download calls.

## Later / open

- **Redundancy, sources, contributions and adoption** ([#11](https://github.com/gvattiku/YTM_API/issues/11)). Same
  song with different video IDs merging to one file; Spotify export reader;
  friends contributing lists (whose credentials, whose rate limits, whose
  approval); what adoption would require. Exploration, deliberately not built.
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
