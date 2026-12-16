"""Measure what was actually obtained, and report it honestly (ADR-007).

Nothing here changes audio. A track is described by what ffprobe finds in the
downloaded file and the yt-dlp format id, never by what was requested.
"""
from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Any

from .transcoder import TranscodeError, probe

# yt-dlp format ids (itags) for YouTube Music audio, from observed output.
KNOWN_FORMATS = {
    "141": "AAC ~256 kbps (premium)",
    "774": "Opus ~256 kbps (premium)",
    "140": "AAC ~128 kbps",
    "251": "Opus ~160 kbps",
    "250": "Opus ~70 kbps",
    "139": "AAC ~48 kbps",
}


def measure(path: Path, *, format_id: str = "", method: str = "", tier: str = "") -> dict[str, Any]:
    """Describe an audio file as received. Raises TranscodeError if unreadable."""

    details = probe(path)
    streams = [s for s in details.get("streams", []) if s.get("codec_type") == "audio"]
    if not streams:
        raise TranscodeError(f"No audio stream in {path}")
    stream = streams[0]
    bit_rate = int(stream.get("bit_rate") or details.get("format", {}).get("bit_rate") or 0)
    return {
        "format_id": format_id,
        "codec": str(stream.get("codec_name") or ""),
        "bitrate_kbps": round(bit_rate / 1000),
        "sample_rate_hz": int(stream.get("sample_rate") or 0),
        "channels": int(stream.get("channels") or 0),
        "method": method,
        "tier": tier,
    }


def bucket(bitrate_kbps: int, target_kbps: int) -> str:
    if bitrate_kbps <= 0:
        return "unknown"
    # Allow a small margin: a nominal 256 stream measures a few kbps either way.
    if bitrate_kbps >= target_kbps * 0.97:
        return "at-target"
    if bitrate_kbps >= 160:
        return "160-target"
    return "below-160"


def build_report(rows: list[dict[str, Any]], target_kbps: int, ready_ids: set[str] | None = None) -> dict[str, Any]:
    """Summarize the latest acquisition per track against a target bitrate."""

    buckets = Counter(bucket(int(r["bitrate_kbps"]), target_kbps) for r in rows)
    formats = Counter(r["format_id"] or "unknown" for r in rows)
    transcoded = [r for r in rows if r["method"].endswith("-to-aac")]
    total = len(rows)
    candidates = [
        {"video_id": r["video_id"], "bitrate_kbps": r["bitrate_kbps"], "format_id": r["format_id"]}
        for r in rows
        if bucket(int(r["bitrate_kbps"]), target_kbps) != "at-target"
    ]
    return {
        "target_kbps": target_kbps,
        "tracks_measured": total,
        "tracks_without_measurement": len(ready_ids - {r["video_id"] for r in rows}) if ready_ids is not None else None,
        "share_at_target": round(buckets["at-target"] / total, 3) if total else 0.0,
        "buckets": dict(buckets),
        "formats": {k: {"count": v, "label": KNOWN_FORMATS.get(k, "")} for k, v in formats.items()},
        "transcoded": len(transcoded),
        "upgrade_candidates": candidates,
    }


def render_report(report: dict[str, Any]) -> str:
    lines = [
        f"Measured {report['tracks_measured']} track(s); "
        f"{report['share_at_target']:.0%} at or near {report['target_kbps']} kbps.",
    ]
    if report.get("tracks_without_measurement"):
        lines.append(
            f"{report['tracks_without_measurement']} ready track(s) have no measurement yet "
            "(downloaded before quality logging)."
        )
    for name in ("at-target", "160-target", "below-160", "unknown"):
        if name in report["buckets"]:
            lines.append(f"  {name:<11} {report['buckets'][name]}")
    lines.append("Formats:")
    for format_id, item in sorted(report["formats"].items()):
        label = f" ({item['label']})" if item["label"] else ""
        lines.append(f"  {format_id:<8} {item['count']}{label}")
    if report["transcoded"]:
        lines.append(f"Transcoded: {report['transcoded']} (lossy to lossy; avoid where possible).")
    lines.append(f"Upgrade candidates: {len(report['upgrade_candidates'])}")
    return "\n".join(lines)
