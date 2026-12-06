from __future__ import annotations

from pathlib import Path

from mutagen.mp4 import MP4, MP4Cover

from .models import Track


def tag_m4a(
    path: Path, track: Track, artwork: Path | None = None, video_id: str = "",
    confidence_stars: int = 0,
) -> None:
    audio = MP4(path)
    audio["\xa9nam"] = [track.title]
    audio["\xa9ART"] = [track.artist]
    audio["aART"] = [track.album_artist or track.artist]
    audio["\xa9alb"] = [track.album]
    audio["\xa9gen"] = [track.genre]
    if track.composer:
        audio["\xa9wrt"] = [track.composer]
    if track.year:
        audio["\xa9day"] = [str(track.year)]
    if track.track_number:
        audio["trkn"] = [(track.track_number, 0)]
    if track.disc_number:
        audio["disk"] = [(track.disc_number, 0)]
    if artwork:
        audio["covr"] = [MP4Cover(artwork.read_bytes(), imageformat=MP4Cover.FORMAT_JPEG)]
    if video_id:
        # Stable on-disk marker. Older files already carry this exact string and
        # Music.app matching compares it byte-for-byte, so renaming it would orphan
        # everything imported before the project rename.
        marker = f"desi-ipod:{video_id}"
        audio["\xa9cmt"] = [marker]
        audio["----:com.apple.iTunes:YOUTUBE_VIDEO_ID"] = [video_id.encode("utf-8")]
    if confidence_stars in (1, 2, 3):
        audio["----:com.apple.iTunes:CONFIDENCE_STARS"] = [str(confidence_stars).encode("ascii")]
    audio.save()
