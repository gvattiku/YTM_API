# Product map

Where this tool is, where it is going, and the decisions that constrain both.
Written to be readable by someone who has never seen the code: what problem it
solves, what shape the product takes, and what is deliberately deferred.

Status legend: **shipped** (in `main`, tested), **design** (decided, not built),
**open** (not decided).

## The problem

A curated music library is spread across streaming accounts, and the device that
plays it best is a 20-year-old iPod. Keeping the two in sync is manual work:
export a list, match each song by hand, download, transcode, tag, rebuild
playlists, and repeat whenever the library changes. Every step is error-prone,
and the failure mode is silent — a wrong match sounds plausible until you notice
the cover version.

`desi-ipod-builder` automates that pipeline locally, and refuses to guess when a
match is uncertain.

## Who it is for

- **Primary:** one person with a curated library, an iPod or other device-bound
  player, and enough technical comfort to run a CLI once a week.
- **Secondary:** anyone whose listening is device-bound and whose library lives
  in a streaming account they do not fully control.
- **Not:** people who want a streaming downloader as such, or anyone without
  the rights to the material. The tool refuses to acquire without explicit
  authorization.

## Source model

The pipeline does not care where a track list came from. Everything downstream
of resolution works on an exact YouTube video ID, so sources are adapters that
produce track candidates, not separate code paths.

| Adapter | Status | Identity at read time | Notes |
| --- | --- | --- | --- |
| `ytmusic_playlist` | shipped | video ID | Playlist order preserved |
| `ytmusic_library` | shipped | video ID | Library → Songs; weekly snapshot + diff |
| `apple_music_csv` | shipped | title/artist/album/duration | Matched against YTM Songs catalog |
| `spotify_export` | open | title/artist/album/duration, ISRC if present | Same matching problem as the Apple CSV |
| `local_folder` | open | embedded tags | Backfill an existing library into state |

The reason adapters are worth naming now: the expensive part of this product is
not reading a list, it is resolving an ambiguous list to exact audio IDs without
guessing. That resolver is source-agnostic, so a new source is a thin reader
rather than a rewrite. The Apple CSV adapter already proved this — it reuses the
same resolution, scoring and exception queue as the playlist path.

## Multi-account union

Status: **design**. Not built. No code change has been made for it.

### Why it exists

One person can hold several accounts — a main account, an old account with
music that was never migrated, a shared family account. The user's real library
is the union of those, not any single account. A tool that only reads one
account will confidently delete local files for songs that still exist on the
other account.

### Semantics

The source of truth becomes the **union** of the latest snapshot from every
configured account:

| Situation | Result |
| --- | --- |
| Track in any account | Present. Keep local file. |
| Track in no account | Absent. Prune local file (subject to the existing rails). |
| Track in account A only, then removed from A | Still present if B has it. No deletion. |
| Track in two accounts | One local file. Deduplicated by video ID. |
| Same song, different uploads per account | Two video IDs. Resolved separately; may produce two local files unless the canonical-key step below merges them. |

Deletion therefore moves from "absent from the library" to "absent from the
union". That is the single most important behavioural change, and it is the
reason this needs to land before more accounts attach — a per-account delete rule
would delete files that another account still holds.

### What it requires

1. **Per-account snapshots.** `library_snapshot` gains an account dimension
   (`account_id`), with uniqueness on `(account_id, video_id)`. Today the video
   ID is the primary key, which silently assumes one account. Migration is
   additive, consistent with how the v2 tables were added next to the legacy
   ones.
2. **Per-account credentials.** `IPOD_AUTH_FILE` becomes a list, or a small
   `accounts:` block with one credential file per account. Credentials stay in
   ignored files and never in `config.yaml`.
3. **Union read.** One fetch per account, then a set union before diffing.
   Fetch failures must be isolated: one account failing must not be read as
   "that account is empty", or the union shrinks and files get pruned. This is
   the same failure the current empty-library guard protects against, multiplied
   by account count.
4. **Attribution.** Keep which account(s) a track came from. It is cheap now and
   answers "why is this file still here" later.
5. **Rate-limit budget.** N accounts means N authenticated sessions. Polite
   pacing has to be enforced across accounts, not per account, or the tool's
   total request rate grows with account count.

### Open questions

- Does the union include accounts the user has stopped paying for? A lapsed
  account's snapshot goes stale but does not become empty, so its tracks stay
  present forever. Options: mark snapshots stale after N days and exclude them,
  or require an explicit opt-out per account.
- Should a track that is only in a secondary account be flagged, so the user can
  decide whether to migrate it rather than silently keep it?
- Is "same song, different video ID" worth merging into one local file? That
  needs a canonical-key step (ISRC where available, otherwise strict metadata
  plus duration). Deferred until multi-account is real, because with one account
  the case is rare.

## Wider release

Status: **open**.

Requirements that would change if this stopped being a single-user local tool:

| Concern | Today | If it shipped wider |
| --- | --- | --- |
| Credentials | ignored local files | Secret storage / OS keychain, never a dotfile |
| Authorization | `--authorized` flag per run | Explicit per-source consent, audit trail |
| Terms of service | user's own risk, stated | Must be legally reviewed before distribution |
| Rate limits | user's own account | Shared budget, per-provider policy, backoff |
| Failure isolation | one library | One account failing cannot affect another |
| Support surface | one macOS version | Platform matrix, packaging, migrations |

The authorization and ToS rows are the ones that decide whether this can be a
product at all. They are not engineering problems, and they are called out here
rather than buried.

## Non-goals

- Bypassing DRM, or extracting subscription-only files (Apple Music, Spotify).
- Downloading anything the user is not authorized to download.
- Being a general-purpose streaming downloader.
- Cloud sync or any hosted service.
- Perfect match coverage. Match accuracy beats coverage, always: an exception is
  cheaper than a wrong file on the device.

## Metrics

What "working" means, and what would show up in a quality report:

| Metric | Why it matters |
| --- | --- |
| Match rate (auto-approved / total) | Core quality signal |
| Exception rate, and time to clear | Manual work the tool failed to absorb |
| Wrong-match rate found later | The metric that actually matters; the rest are proxies |
| Share of tracks at target bitrate | Quality guarantee, not just "a file exists" |
| Sync duration | Whether weekly is realistic |
| Manual interventions per week | The product's real cost |
| Prune events per week | Whether deletion behaviour matches user intent |

## Where things stand

- **Shipped:** playlist + CSV + library sources, exact-ID resolution, scoring,
  exception queue, metadata and audio policy, artwork, incremental SQLite state,
  weekly library snapshot with guarded prune, `.env`-based path config.
- **Design:** multi-account union (semantics above), source adapters as the
  extension point.
- **Open:** wider release viability, 256 kbps targeting, polite-download pacing,
  README rewrite aimed at an outside reader.

See [ROADMAP.md](ROADMAP.md) for sequencing and [DECISIONS.md](DECISIONS.md) for
the reasoning behind each choice.
