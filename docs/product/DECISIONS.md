# Decisions

Short records of choices that constrain the design. Format is deliberately
lightweight: context, decision, consequences. Status is **accepted** (in the
code), **design** (decided, not built), or **open**.

---

## ADR-001: Resolve to exact video IDs, never free-text search

**Status:** accepted (shipped)

**Context.** Matching an Apple Music or Spotify export to YouTube Music means
choosing between similar recordings: album version, official video, a remaster,
a cover, karaoke, a reaction. A search that returns something plausible produces
a file that sounds right until it does not.

**Decision.** The resolver works on exact IDs. Playlist and library adapters
read video IDs directly. For list-based sources, an official music video is
replaced only by a unique match from its YouTube Music album or the Songs
catalog, and only when title, artist, album, recording version and duration all
pass strict checks. `yt-dlp` is never allowed to search; it receives an exact
`music.youtube.com/watch?v=` URL. Anything ambiguous goes to the exception queue.

**Consequences.** Coverage is lower than a search-based tool and the exception
queue is real work. In exchange, a downloaded file is traceable to one known
video ID, and "why is this file here" always has an answer. Every later source
adapter inherits this behaviour for free, which is why adapters are cheap.

---

## ADR-002: Snapshot and diff, not mirror

**Status:** accepted (shipped)

**Context.** The library changes constantly. Mirroring the remote state directly
into the local library would make an API hiccup indistinguishable from a mass
deletion.

**Decision.** Each run writes a snapshot with first- and last-seen timestamps and
a `present` flag, then diffs against the previous snapshot. Removed rows are
flagged, never dropped, so history survives.

**Consequences.** Two runs are needed to establish a baseline, and state is
durable and auditable. A failed fetch cannot silently become an empty library,
which is what makes the pruning behaviour safe enough to enable by default.

---

## ADR-003: Prune removed tracks, with rails

**Status:** accepted (shipped)

**Context.** The product promise used to be "never deletes", which meant the
local library drifted from the library the user actually curates. The user's
decision was to delete.

**Decision.** A song absent from the library deletes its managed local file, but
only when all of the following hold: it was present before, `sync_tracks` has an
`output_path` for that exact video ID, the path resolves inside the music root,
and the run is neither a dry run nor `--keep-removed`. Every removal is logged
with path and outcome. A zero-song library against a non-empty snapshot aborts
the run unless `--allow-empty` is passed, because an expired credential looks
exactly like an empty library.

**Consequences.** Playlist removal and library removal are now different
operations and the README says so. Deleting everything requires an explicit
flag, which is the one case where the tool refuses to be helpful. Music.app
copies are out of scope, so the README names that limitation instead of implying
a full cleanup.

---

## ADR-004: Sources are adapters, not code paths

**Status:** accepted for playlist/library/CSV, **design** for the rest

**Context.** Playlist, library and CSV sources already share resolution, scoring,
tagging and state. Adding Spotify or a local folder should not fork the pipeline.

**Decision.** A source is a reader that produces track candidates plus an
identity. Everything downstream operates on resolved video IDs. New sources are
readers, not rewrites.

**Consequences.** The expensive component (resolution) is invested once. The
cost moves to identity: sources without video IDs need a matching strategy,
which is exactly the Apple CSV path, so ISRC-where-available plus strict
metadata matching is the documented direction rather than a new design.

---

## ADR-005: Multi-account union is the source of truth

**Status:** **design**, deferred by decision

**Context.** The user holds several accounts. Per-account deletion would delete
files that another account still holds.

**Decision.** The source of truth becomes the union of the latest snapshot from
every configured account. A track is present if any account has it; it is pruned
only when absent from every account. This needs per-account snapshots
(`account_id` on `library_snapshot`), per-account credentials, isolated fetch
failures, attribution, and a rate-limit budget shared across accounts.

**Consequences.** This must land before a second account is attached, because the
deletion rule changes underneath. One failing account must never be read as an
empty account, or the union shrinks and files get pruned. Lapsed accounts need a
staleness rule, otherwise their tracks stay present forever.

Resolved on 2026-12-05, which shrank the scope: two channels on **one** Premium
account rather than two accounts; the channels are mutually exclusive (South Asian film music and
Western) so overlap is not expected; no playlists, so playlist union does not
exist; no lapsed accounts, so no staleness rule is needed yet; no flagging of
tracks held by only one channel, because both are wanted equally; and no
canonical-key merging, because with disjoint channels two files for one song is
not yet a real case.

Sequenced after pacing rather than built first: N channels means N authenticated
sessions, so the request budget has to exist and be shared before it is
multiplied.

---

## ADR-006: Machine-specific paths live in `.env`

**Status:** accepted (shipped)

**Context.** The repo is public and had absolute personal paths in the README and
in `cli.py`, and every user had to edit Python to change a directory.

**Decision.** Workspace, music root, config path, CSV path, archive and
credentials come from a gitignored `.env`, with real environment variables
winning over the file and the file winning over `config.yaml`.

**Consequences.** The repo contains no local layout. `configure` deliberately
ignores the overrides because it writes `config.yaml` back; inheriting env values
would bake machine paths into a file the tool then treats as source.


---

## ADR-007: Take the best available audio, record it, never transcode to hit a number

**Status:** accepted (policy); first measurement recorded 2026-12-15, implementation pending

**Context.** A "256 kbps" target invites transcoding a lower-bitrate source up to
the number, which produces a file that is not 256 and adds a second lossy
generation. Availability of the Premium tier is undocumented by the provider and
varies by client, session and track, so the tool cannot promise it.

**Decision.** Capture the best compatible native stream each track offers. Record
the codec and bitrate actually obtained per track, surface the share at target in
a report, and log fallbacks with the reason. Never fail or transcode to reach a
quality target. Replacing existing lower-bitrate files is a separate opt-in
one-time job, not part of the weekly run.

**Consequences.** Some tracks will be below target and that is visible rather than
hidden. The log is useful beyond today's device: a modded higher-bitrate player
can later be fed from the same record, and no re-download is needed on a guess.
Format preference must not be built before the availability measurement exists,
or the feature becomes "request something that may not exist".

**Measurement (2026-12-15, one track, [#7](https://github.com/gvattiku/YTM_API/issues/7)).**
Anonymous, the best AAC was itag 140 at about 130 kbps. With browser cookies from
the Premium account, itag 141 (AAC-LC, 44.1 kHz, about 258 kbps, m4a) also appeared,
alongside Opus itag 774 at about 249 kbps. So for this track the premium tier
exists, is native AAC in an M4A container, and needs no transcode for an iPod.
This is a sample of one: it shows the tier is reachable, not that every track has it.

---

## ADR-008: Music.app watches the directory; do not assume otherwise

**Status:** open — assumption to verify

**Context.** The README claims pruning leaves stale entries in Music.app because
cleanup needs the optional AppleScript path. But Music.app is pointed at the
managed directory, so a deleted file may simply disappear from Music.app with no
scripting at all.

**Decision.** Treat the current limitation as provisional. Verify what Music.app
actually does when a managed file is deleted or replaced, then correct the README
in whichever direction the observation supports. Keep `music_app.enabled` as
optional and distinct from folder-watching.

**Consequences.** A limitation written down from reasoning rather than observation
is still a claim in a public repo. Either it becomes a real limitation with a
reproduction, or it is removed.

---

## ADR-009: Gaussian backoff, stop on bot-check

**Status:** accepted (policy); implementation tracked in v0.3.0

**Context.** The downloader has no pacing at all: no sleeps, no rate limit, only
retries, archive and cookies. Automated traffic that looks nothing like listening
gets throttled or challenged, and retrying into a challenge makes it worse.

**Decision.** Pace in the orchestration loop so every downloading command shares
one policy, configured from `.env`. Use a Gaussian draw for jitter rather than a
fixed interval or plain exponential. On a bot-check, stop the run, record it, and
exit non-zero; retry later after a backoff window rather than continuing.

**Consequences.** A slow weekly run is accepted deliberately — hours are fine.
Pacing values are tuning starting points recorded in `last-sync.json`, not
guarantees. The budget becomes shared rather than per-account when
multi-account lands (ADR-005).

## ADR-010: Reconcile desired against materialized, retire after a grace period

**Status:** **design**; tracked in [#14](https://github.com/gvattiku/YTM_API/issues/14)

**Context.** `library-sync` diffs two snapshots and prunes immediately. That is
correct when the read is correct, and destructive when it is not: an expired
credential or a partial response looks like a deleted library. The empty-library
guard (ADR-003) catches the total case, not the partial one.

**Decision.** Model the library as a reconcile loop. The desired set is the latest
successful library snapshot; the materialized set is archived, validated tracks in
the ledger. The difference yields three idempotent queues: acquire, upgrade, retire.
Each track moves through seen, resolved, queued, acquired, validated, archived,
retired, and every transition is a timestamped ledger row. A song missing from the
library gets a tombstone and is retired only after it is absent from N consecutive
successful runs (default 2). A run that failed to read the library records no
absences.

**Consequences.** Disk is reclaimed a week or more late, accepted on purpose: a
wrong delete is unrecoverable and a late one is not. Every file can answer "why is
this here and when did that change." The ADR-003 rails remain as the last check.

## ADR-011: Storage is a backend; the ledger is the library

**Status:** **design**; tracked in [#15](https://github.com/gvattiku/YTM_API/issues/15)

**Context.** The owner does not need audio on the laptop; a database with logs is
enough, and files can live on a drive. Paths are currently baked into commands.

**Decision.** Put storage behind an interface with a local and a drive backend.
The ledger keys a track by video ID, content hash, codec, bitrate and itag, and
stores a location URI. Moving files updates location rows and never re-downloads.
Retirement deletes from whichever backend holds the file, with the
path-inside-root rail applied per backend.

**Consequences.** The iPod still needs the files at sync time, so the drive is the
store and the database is the index, not a replacement. An unmounted drive blocks
jobs that need files but not the weekly diff, which needs only the database.
Backups are the owner's responsibility and are documented as such.

## ADR-012: Two download tiers; credentials only where they buy quality

**Status:** **design**; tracked in [#16](https://github.com/gvattiku/YTM_API/issues/16);
the format measurement in [#7](https://github.com/gvattiku/YTM_API/issues/7)
confirmed the premium AAC tier on one track (see ADR-007)

**Context.** Premium credentials matter only for the highest-quality tier.
Resolution, metadata and the weekly diff do not need them for yt-dlp.

**Decision.** Separate a standard tier (no cookies) from a premium tier (cookies),
chosen per track. Credentials attach only to the yt-dlp download call. Each track
records the tier and format it was acquired at, so an upgrade job can replace
standard files with premium ones inside the daily budget from ADR-009. The cookie
source is a file named in `.env`, not a live read of the daily browser profile.

**Consequences.** Account exposure is bounded by the daily budget and by how many
tracks are marked for upgrade. This reduces risk; it does not remove it, and
downloading is outside the provider's terms (see the account-safety runbook). Which
formats each tier returns is confirmed for one track only (anonymous best AAC about
130 kbps, premium AAC about 258 kbps); per-track availability is recorded by the
quality report rather than assumed.
