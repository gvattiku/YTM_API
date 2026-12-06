from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

from .models import AudioConfig


class TranscodeError(RuntimeError):
    pass


def probe(path: Path) -> dict:
    result = subprocess.run(
        ["ffprobe", "-v", "error", "-show_streams", "-show_format", "-of", "json", str(path)],
        capture_output=True, text=True, check=False,
    )
    if result.returncode:
        raise TranscodeError(result.stderr.strip() or f"Could not inspect {path}")
    return json.loads(result.stdout)


def transcode(source: Path, destination: Path, config: AudioConfig) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    command = [
        "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-i", str(source),
        "-vn", "-c:a", config.codec, "-b:a", f"{config.target_bitrate_kbps}k",
        "-ar", str(config.sample_rate_hz), "-ac", str(config.channels), str(destination),
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    if result.returncode:
        raise TranscodeError(result.stderr.strip() or f"Could not transcode {source}")


def prepare_m4a(source: Path, destination: Path, config: AudioConfig) -> str:
    """Copy native AAC when possible; otherwise remux or transcode once."""
    if destination.exists():
        raise FileExistsError(f"Refusing to overwrite existing music: {destination}")
    details = probe(source)
    streams = [item for item in details.get("streams", []) if item.get("codec_type") == "audio"]
    if not streams:
        raise TranscodeError(f"No audio stream in {source}")
    stream = streams[0]
    codec = str(stream.get("codec_name") or "")
    format_names = set(str(details.get("format", {}).get("format_name") or "").split(","))
    destination.parent.mkdir(parents=True, exist_ok=True)
    if codec == "aac" and format_names.intersection({"mov", "mp4", "m4a", "3gp", "3g2", "mj2"}):
        shutil.copy2(source, destination)
        return "aac-copy"
    if codec == "aac":
        command = [
            "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-i", str(source),
            "-map", "0:a:0", "-vn", "-c:a", "copy", "-movflags", "+faststart", str(destination),
        ]
        result = subprocess.run(command, capture_output=True, text=True, check=False)
        if result.returncode:
            raise TranscodeError(result.stderr.strip() or f"Could not remux {source}")
        return "aac-remux"
    transcode(source, destination, config)
    return f"{codec or 'unknown'}-to-aac"
