#!/usr/bin/env bash
# Probe which audio formats YouTube Music actually offers for one track.
#
# Read-only: it lists formats and downloads nothing. Use it to settle whether the
# Premium AAC tier exists for your account and a given track, before any format
# preference is built into the pipeline.
#
# Usage:
#   scripts/check-formats.sh 'https://music.youtube.com/watch?v=VIDEO_ID'
#   scripts/check-formats.sh 'https://music.youtube.com/watch?v=VIDEO_ID' chrome
#
# The second argument is optional and mirrors what the pipeline uses for
# authenticated downloads (yt-dlp --cookies-from-browser). Without it you are
# probing as an anonymous client, which is a different answer.
#
# Reference itags for audio:
#   141  AAC  256k   (Premium, m4a)   <- what "256 kbps" means here
#   774  Opus ~256k  (Premium, webm)  <- not iPod compatible without transcoding
#   140  AAC  128k
#   251  Opus ~160k

set -euo pipefail

URL="${1:-}"
BROWSER="${2:-}"

if [[ -z "$URL" ]]; then
  echo "usage: $0 'https://music.youtube.com/watch?v=VIDEO_ID' [browser]" >&2
  exit 2
fi

if ! command -v yt-dlp >/dev/null 2>&1; then
  echo "yt-dlp not found. Install it or use the project venv (.venv/bin/yt-dlp)." >&2
  exit 127
fi

args=(--no-warnings --no-playlist -F)
if [[ -n "$BROWSER" ]]; then
  args+=(--cookies-from-browser "$BROWSER")
fi

echo "Probing: $URL"
[[ -n "$BROWSER" ]] && echo "Auth: cookies from $BROWSER" || echo "Auth: anonymous (no cookies)"
echo

output="$(yt-dlp "${args[@]}" "$URL" 2>&1)" || {
  printf '%s\n' "$output"
  echo
  echo "Listing failed. If this mentions a sign-in or bot check, retry with the" >&2
  echo "browser argument so yt-dlp uses your session." >&2
  exit 1
}

printf '%s\n' "$output"
echo
echo "--- known audio itags ---"
found=0
for id in 141 774 140 251 250 139; do
  if printf '%s\n' "$output" | grep -qE "^[[:space:]]*${id}[[:space:]]"; then
    printf '%s\n' "$output" | grep -E "^[[:space:]]*${id}[[:space:]]" | sed 's/^/  /'
    found=1
  fi
done
[[ "$found" -eq 0 ]] && echo "  none of the known audio itags were listed"

echo
echo "Paste this output into the audio-quality issue. If 141 appears, the Premium"
echo "AAC tier is reachable and format preference is worth building. If it does"
echo "not, the honest feature is reporting what was received, not requesting 256."
