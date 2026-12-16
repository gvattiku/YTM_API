from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Callable

from .pacing import BotCheckError, looks_like_bot_check


class DownloadError(RuntimeError):
    pass


def yt_dlp_executable() -> str | None:
    # Honor the project's downloader even if the CLI was invoked by absolute path.
    return shutil.which("yt-dlp", path=str(Path(sys.executable).parent)) or shutil.which("yt-dlp")


def metadata(url: str) -> dict:
    result = subprocess.run(
        [yt_dlp_executable() or "yt-dlp", "--dump-single-json", "--skip-download", "--", url],
        capture_output=True, text=True, check=False,
    )
    if result.returncode:
        raise DownloadError(result.stderr.strip() or "yt-dlp metadata lookup failed")
    return json.loads(result.stdout)


def _raise_download_error(result: subprocess.CompletedProcess, fallback: str) -> None:
    message = (result.stderr or "").strip() or fallback
    if looks_like_bot_check(message):
        # Not a per-track failure: the session is being challenged or throttled.
        raise BotCheckError(message)
    raise DownloadError(message)


def download(
    url: str,
    destination_template: Path,
    *,
    archive_file: Path | None = None,
    cookies_from_browser: str = "",
    cookies_file: str = "",
    retries: int = 3,
    limit_rate: str = "",
    sleep_requests: float = 0.0,
    info: dict | None = None,
    runner: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> Path:
    """Acquire an exact URL without search, extraction, or lossy transcoding."""
    destination_template.parent.mkdir(parents=True, exist_ok=True)
    command = [
        yt_dlp_executable() or "yt-dlp",
        "--no-playlist",
        "--continue",
        "--no-overwrites",
        "--retries",
        str(retries),
        "-f",
        "bestaudio[ext=m4a]/bestaudio[acodec^=mp4a]/bestaudio",
        "--print",
        "after_move:filepath",
        "--print",
        "after_move:itag=%(format_id)s",
        "-o",
        str(destination_template),
    ]
    if archive_file:
        archive_file.parent.mkdir(parents=True, exist_ok=True)
        command.extend(["--download-archive", str(archive_file)])
    if cookies_file:
        command.extend(["--cookies", str(Path(cookies_file).expanduser())])
    elif cookies_from_browser:
        command.extend(["--cookies-from-browser", cookies_from_browser])
    if limit_rate:
        command.extend(["--limit-rate", limit_rate])
    if sleep_requests:
        command.extend(["--sleep-requests", str(sleep_requests)])
    command.extend(["--", url])
    def run_and_find(arguments: list[str]) -> tuple[subprocess.CompletedProcess, Path | None]:
        result = runner(arguments, capture_output=True, text=True, check=False)
        if result.returncode:
            return result, None
        lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
        for line in lines:
            if line.startswith("itag=") and info is not None:
                info["format_id"] = line.removeprefix("itag=")
        printed = [Path(line) for line in lines if not line.startswith("itag=")]
        for path in reversed(printed):
            if path.exists() and path.is_file():
                return result, path
        stem = destination_template.name.split("%(", 1)[0].rstrip(".")
        existing = sorted(
            path
            for path in destination_template.parent.glob(f"{stem}.*")
            if path.is_file() and not path.name.endswith((".part", ".ytdl", ".json"))
        )
        return result, existing[0] if existing else None

    result, found = run_and_find(command)
    if result.returncode:
        _raise_download_error(result, "yt-dlp download failed")
    if found:
        return found
    if archive_file:
        archive_index = command.index("--download-archive")
        retry_command = command[:archive_index] + command[archive_index + 2 :]
        result, found = run_and_find(retry_command)
        if result.returncode:
            _raise_download_error(result, "yt-dlp repair download failed")
        if found:
            return found
    raise DownloadError("yt-dlp reported success but no downloaded file was found")
