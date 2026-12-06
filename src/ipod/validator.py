from __future__ import annotations

from pathlib import Path
import subprocess

from .transcoder import probe


def validate_m4a(path: Path, *, expected_duration: float | None = None) -> list[str]:
    issues: list[str] = []
    if not path.exists() or not path.stat().st_size:
        return ["File is missing or empty"]
    details = probe(path)
    audio_streams = [stream for stream in details.get("streams", []) if stream.get("codec_type") == "audio"]
    if not audio_streams:
        issues.append("No audio stream")
    elif audio_streams[0].get("codec_name") != "aac":
        issues.append(f"Expected AAC, found {audio_streams[0].get('codec_name', 'unknown')}")
    else:
        stream = audio_streams[0]
        channels = int(stream.get("channels") or 0)
        sample_rate = int(stream.get("sample_rate") or 0)
        bit_rate = int(stream.get("bit_rate") or details.get("format", {}).get("bit_rate") or 0)
        if channels > 2:
            issues.append(f"Expected mono/stereo, found {channels} channels")
        if sample_rate > 48_000:
            issues.append(f"Sample rate {sample_rate} Hz exceeds iPod target")
        if bit_rate > 320_000:
            issues.append(f"Bitrate {bit_rate // 1000} kbps exceeds iPod AAC limit")
        if expected_duration is not None:
            duration = float(stream.get("duration") or details["format"].get("duration") or 0)
            if abs(duration - expected_duration) > 3:
                issues.append(f"Audio duration {duration:.1f}s differs from catalog {expected_duration:.1f}s")
    decode = subprocess.run(
        ["ffmpeg", "-nostdin", "-v", "error", "-xerror", "-i", str(path), "-f", "null", "-"],
        capture_output=True,
        text=True,
        check=False,
    )
    if decode.returncode:
        issues.append(decode.stderr.strip() or "ffmpeg integrity check failed")
    return issues
