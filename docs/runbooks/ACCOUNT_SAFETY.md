# Runbook: protecting the account

There is no way to make automated downloading risk-free, and this runbook does not
claim one. Downloading with yt-dlp is outside the provider's terms even from a paid
account, and the provider does not publish its thresholds. The practices below
reduce exposure; they do not remove it. Use this only for media you are entitled to
have offline, and treat the account as one you cannot afford to lose.

## Practices

1. **Authenticate as little as possible.** Library reads use `ytmusicapi`
   (read-only). Cookies go to yt-dlp only for tracks that need the premium tier
   (ADR-012).
2. **Work to a budget.** A per-run and per-day cap, with Gaussian jitter between
   requests (ADR-009). The one-time backfill is a slow drip over weeks.
3. **Stop on a challenge.** A bot-check ends the run for the day and exits
   non-zero. Retry only after a growing, randomized wait. Never retry into it.
4. **Download once.** The archive file plus the ledger mean a quiet week costs zero
   downloads.
5. **Keep exposure small.** Export cookies from a separate browser profile into a
   file named in `.env`. Do not read the daily browser live. Both channels share one
   account, so a flag on either affects both.
6. **Stay current.** Update yt-dlp inside the venv. Repeated failures from a stale
   extractor look worse than one clean request.

## If a run stops on a bot-check

1. Do not rerun the same day.
2. Read the pacing block in `last-sync.json` to see what rate and caps were used.
3. Lower the daily cap in `.env` before the next run.
4. If it repeats, pause downloads for a week and let only `library-sync` run.

## Not covered

Techniques whose purpose is to hide automated use from the provider are out of
scope and will not be added.
