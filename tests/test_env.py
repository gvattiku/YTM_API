from __future__ import annotations

import os
from pathlib import Path

import pytest

from ipod.env import (
    apply_config_overrides,
    env_path,
    env_value,
    find_env_file,
    load_env,
    parse_env_file,
)
from ipod.models import AppConfig


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in (
        "IPOD_CONFIG",
        "IPOD_WORKSPACE",
        "IPOD_MUSIC_DIR",
        "IPOD_INPUT_CSV",
        "IPOD_ARCHIVE_FILE",
        "IPOD_AUTH_FILE",
        "IPOD_COOKIES_FROM_BROWSER",
        "IPOD_ENV_FILE",
    ):
        monkeypatch.delenv(name, raising=False)


def test_parse_env_file_handles_comments_quotes_and_export(tmp_path: Path) -> None:
    path = tmp_path / ".env"
    path.write_text(
        """
# a comment
export IPOD_MUSIC_DIR="/Volumes/Media/Music"
IPOD_WORKSPACE='~/Library/state'
PLAIN=value
INLINE=value2 # trailing comment
EMPTY=
NO_EQUALS_LINE
""",
        "utf-8",
    )
    values = parse_env_file(path)
    assert values["IPOD_MUSIC_DIR"] == "/Volumes/Media/Music"
    assert values["IPOD_WORKSPACE"] == "~/Library/state"
    assert values["PLAIN"] == "value"
    assert values["INLINE"] == "value2"
    assert values["EMPTY"] == ""
    assert "NO_EQUALS_LINE" not in values


def test_load_env_does_not_override_real_environment(tmp_path: Path, monkeypatch) -> None:
    (tmp_path / ".env").write_text("IPOD_MUSIC_DIR=/from/file\n", "utf-8")
    monkeypatch.setenv("IPOD_MUSIC_DIR", "/from/real-env")
    load_env(tmp_path)
    assert os.environ["IPOD_MUSIC_DIR"] == "/from/real-env"


def test_load_env_sets_missing_values(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("IPOD_WORKSPACE=/tmp/ws\n", "utf-8")
    load_env(tmp_path)
    assert os.environ["IPOD_WORKSPACE"] == "/tmp/ws"


def test_find_env_file_prefers_explicit_variable(tmp_path: Path, monkeypatch) -> None:
    explicit = tmp_path / "custom.env"
    explicit.write_text("A=1\n", "utf-8")
    (tmp_path / ".env").write_text("A=2\n", "utf-8")
    monkeypatch.setenv("IPOD_ENV_FILE", str(explicit))
    assert find_env_file(tmp_path) == explicit


def test_find_env_file_returns_none_when_absent(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    assert find_env_file(tmp_path) is None


def test_env_value_treats_blank_as_absent(monkeypatch) -> None:
    monkeypatch.setenv("IPOD_MUSIC_DIR", "   ")
    assert env_value("IPOD_MUSIC_DIR", "fallback") == "fallback"


def test_env_path_expands_user(monkeypatch) -> None:
    monkeypatch.setenv("IPOD_MUSIC_DIR", "~/Music")
    assert env_path("IPOD_MUSIC_DIR") == Path.home() / "Music"


def test_env_path_uses_default_when_unset() -> None:
    assert env_path("IPOD_MUSIC_DIR", Path("/fallback")) == Path("/fallback")


def test_apply_config_overrides_wins_over_yaml_values(monkeypatch) -> None:
    monkeypatch.setenv("IPOD_MUSIC_DIR", "/env/music")
    monkeypatch.setenv("IPOD_AUTH_FILE", "/env/browser.json")
    monkeypatch.setenv("IPOD_COOKIES_FROM_BROWSER", "firefox")
    config = AppConfig()
    config.library.music_directory = "/yaml/music"
    config.youtube_music.auth_file = "/yaml/browser.json"

    apply_config_overrides(config)

    assert config.library.music_directory == "/env/music"
    assert config.youtube_music.auth_file == "/env/browser.json"
    assert config.acquisition.cookies_from_browser == "firefox"


def test_apply_config_overrides_leaves_yaml_values_when_env_absent() -> None:
    config = AppConfig()
    config.library.music_directory = "/yaml/music"
    apply_config_overrides(config)
    assert config.library.music_directory == "/yaml/music"
