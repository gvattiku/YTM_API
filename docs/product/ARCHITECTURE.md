# Target architecture

Status: **design**, with the first slice (reconcile) tracked in
[#14](https://github.com/gvattiku/YTM_API/issues/14) and the layout move in
[#17](https://github.com/gvattiku/YTM_API/issues/17). The current code is a flat
`src/ipod/` package; this is where it is heading and why.

## Flow

```
sources  ->  ledger  ->  reconcile  ->  resolve  ->  acquire  ->  store  ->  sinks
(adapters)  (SQLite)   (desired vs     (exact IDs,   (tiers,      (local /    (Music.app,
                        materialized)   exceptions)   pacing)      drive)      M3U8, tags)
```

Every source adapter emits the same desired-track record. Nothing downstream knows
where a track came from. That is what makes the second YouTube Music channel, and
later a Spotify export, an adapter instead of a rewrite.

## Layout

```
src/ipod/
  sources/    ytm_library.py, apple_csv.py     (future: spotify.py)
  ledger/     schema, state machine, migrations, reports
  resolve/    matching, scoring, exceptions
  acquire/    yt-dlp wrapper, pacing and backoff, daily budget, tiers
  store/      local.py, drive.py, validator
  sinks/      music_app.py, m3u.py, tagging and artwork
  reconcile.py
  cli.py      thin commands only
```

## Rules that keep it honest

- The ledger is the only place state lives. Files are a cache of it.
- Every destructive step has a rail and a dry run.
- Credentials are passed to the one call that needs them.
- Moves are small PRs, one package at a time, with the suite passing throughout.
