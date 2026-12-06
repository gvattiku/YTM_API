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

Deliberately not built yet: with one account the semantics are identical, and
the schema change is better made once, alongside the second account, than
speculatively now.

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
