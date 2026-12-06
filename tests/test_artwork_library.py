from __future__ import annotations

import subprocess
from pathlib import Path

from mutagen.id3 import APIC, ID3
from mutagen.mp3 import MP3
from mutagen.mp4 import MP4, MP4Cover
from PIL import Image

from ipod.artwork_library import audit_library, repair_file
from ipod.models import ArtworkConfig


def _make_audio(path: Path, codec: str) -> None:
    encoder = "aac" if codec == "m4a" else "libmp3lame"
    subprocess.run(
        ["ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i",
         "sine=frequency=440:duration=0.3", "-c:a", encoder, str(path)],
        check=True,
    )


def test_repairs_m4a_and_mp3_art_without_reencoding_and_is_idempotent(tmp_path: Path) -> None:
    source_image = tmp_path / "cover-source.png"
    Image.new("RGBA", (600, 300), (200, 20, 40, 128)).save(source_image)
    config = ArtworkConfig()

    m4a = tmp_path / "test.m4a"
    _make_audio(m4a, "m4a")
    m4a_tags = MP4(m4a)
    m4a_tags["\xa9nam"] = ["తెలుగు పాట"]
    m4a_tags["\xa9ART"] = ["Artist"]
    m4a_tags["trkn"] = [(4, 12)]
    m4a_tags.save()
    before_codec = MP4(m4a).info.codec
    assert repair_file(m4a, source_image, config) is True
    repaired = MP4(m4a)
    assert repaired.info.codec == before_codec
    assert repaired["\xa9nam"] == ["తెలుగు పాట"]
    assert repaired["\xa9ART"] == ["Artist"]
    assert repaired["trkn"] == [(4, 12)]
    assert len(repaired["covr"]) == 1
    assert repaired["covr"][0].imageformat == MP4Cover.FORMAT_JPEG

    mp3 = tmp_path / "test.mp3"
    _make_audio(mp3, "mp3")
    tags = ID3(mp3)
    tags.add(APIC(encoding=3, mime="image/png", type=3, desc="old", data=b"bad"))
    tags.save(mp3, v2_version=3)
    before_bitrate = MP3(mp3).info.bitrate
    assert repair_file(mp3, source_image, config) is True
    repaired_mp3 = MP3(mp3)
    assert repaired_mp3.info.bitrate == before_bitrate
    covers = repaired_mp3.tags.getall("APIC")
    assert len(covers) == 1 and covers[0].type == 3 and covers[0].mime == "image/jpeg"

    for path in (m4a, mp3):
        cover = MP4(path)["covr"][0] if path.suffix == ".m4a" else MP3(path).tags.getall("APIC")[0]
        data = bytes(cover) if path.suffix == ".m4a" else cover.data
        from io import BytesIO
        with Image.open(BytesIO(data)) as image:
            assert image.format == "JPEG"
            assert image.mode == "RGB"
            assert image.size == (500, 500)
            assert not image.info.get("progressive")
        assert repair_file(path, source_image, config) is False

    findings = audit_library(tmp_path, config)
    assert len(findings) == 2
    assert all(item.status == "compliant" for item in findings)
