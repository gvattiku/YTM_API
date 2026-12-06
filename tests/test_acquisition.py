from __future__ import annotations

import subprocess
from io import BytesIO
from pathlib import Path

from PIL import Image

from ipod.artwork import fetch_and_prepare
from ipod.downloader import download
from ipod.models import AppConfig, Track
from ipod.tagger import tag_m4a
from ipod.transcoder import prepare_m4a, probe
from ipod.validator import validate_m4a


def test_downloader_uses_exact_id_and_native_m4a_selector(tmp_path: Path) -> None:
    actual = tmp_path / "raw" / "abc.m4a"
    actual.parent.mkdir()
    actual.write_bytes(b"audio")
    captured: list[str] = []

    def runner(command, **kwargs):
        captured.extend(command)
        return subprocess.CompletedProcess(command, 0, str(actual) + "\n", "")

    result = download(
        "https://music.youtube.com/watch?v=abc",
        tmp_path / "raw" / "abc.%(ext)s",
        runner=runner,
    )
    assert result == actual
    assert not any("ytsearch" in argument for argument in captured)
    assert "bestaudio[ext=m4a]/bestaudio[acodec^=mp4a]/bestaudio" in captured
    assert captured[-1] == "https://music.youtube.com/watch?v=abc"


def test_native_aac_is_copied_tagged_and_integrity_checked(tmp_path: Path) -> None:
    source = tmp_path / "source.m4a"
    subprocess.run(
        [
            "ffmpeg", "-nostdin", "-v", "error", "-f", "lavfi", "-i",
            "sine=frequency=440:duration=0.2", "-c:a", "aac", "-b:a", "128k", str(source),
        ],
        check=True,
    )
    output = tmp_path / "output.m4a"
    method = prepare_m4a(source, output, AppConfig().audio)
    assert method == "aac-copy"
    track = Track(
        source_row_id="ytmusic:abc",
        title="సామజవరగమన",
        artist="సిద్ శ్రీరామ్",
        album="అల వైకుంఠపురములో",
        composer="Thaman S",
        track_number=1,
    )
    tag_m4a(output, track, video_id="abc")
    assert validate_m4a(output) == []
    stream = [item for item in probe(output)["streams"] if item["codec_type"] == "audio"][0]
    assert stream["codec_name"] == "aac"


def test_artwork_is_square_rgb_jpeg(tmp_path: Path, monkeypatch) -> None:
    source = Image.effect_noise((1000, 1000), 100).convert("RGB")
    encoded = BytesIO()
    source.save(encoded, "PNG")

    class Response:
        content = encoded.getvalue()

        @staticmethod
        def raise_for_status() -> None:
            return None

    monkeypatch.setattr("ipod.artwork.httpx.get", lambda *args, **kwargs: Response())
    config = AppConfig().artwork
    destination = fetch_and_prepare("https://example/art.png", tmp_path / "art.jpg", config)
    with Image.open(destination) as image:
        assert image.width == image.height
        assert image.size == (500, 500)
        assert image.mode == "RGB"
        assert image.format == "JPEG"
        assert not image.info.get("progressive")
