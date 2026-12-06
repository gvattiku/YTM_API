#!/usr/bin/env bash
# Weekly YouTube Music library snapshot.
#
# Resolves the repo from this script's own location, loads .env, and runs
# library-sync. Path-agnostic on purpose: it contains no personal paths, so it
# can live in a public repo and still run from anywhere.
#
# Install with launchd (macOS) or cron:
#
#   launchd, ~/Library/LaunchAgents/com.desi-ipod.library-sync.plist:
#     ProgramArguments = <repo>/scripts/weekly-library-sync.sh
#     StartCalendarInterval = { Weekday = 0; Hour = 9; Minute = 0; }
#
#   cron, `crontab -e`:
#     0 9 * * 0 /path/to/repo/scripts/weekly-library-sync.sh
#
# Any arguments are forwarded to `desi-ipod library-sync`, so
# `weekly-library-sync.sh --dry-run` previews the diff.

set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ -f "$ROOT/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  . "$ROOT/.env"
  set +a
fi

if [[ -x "$ROOT/.venv/bin/desi-ipod" ]]; then
  CLI="$ROOT/.venv/bin/desi-ipod"
elif command -v desi-ipod >/dev/null 2>&1; then
  CLI="$(command -v desi-ipod)"
else
  echo "desi-ipod not found; create the venv first (see README)" >&2
  exit 127
fi

exec "$CLI" library-sync "$@"
