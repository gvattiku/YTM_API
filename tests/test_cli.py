from pathlib import Path
import yaml

from typer.testing import CliRunner

from ipod.cli import app

runner = CliRunner()


def test_normalize_and_status(tmp_path: Path) -> None:
    source = tmp_path / "input.csv"
    source.write_text("Name,Artist,Album\nSong,Artist,Film\n", "utf-8")
    workspace = tmp_path / "workspace"
    result = runner.invoke(app, ["normalize", str(source), "--workspace", str(workspace)])
    assert result.exit_code == 0
    assert (workspace / "normalized_library.csv").exists()
    result = runner.invoke(app, ["status", "--workspace", str(workspace)])
    assert "Normalized: 1" in result.stdout
    assert "Unresolved: 1" in result.stdout


def test_configure_uses_explicit_authorization_flags(tmp_path: Path) -> None:
    config = tmp_path / "config.yaml"
    result = runner.invoke(
        app,
        [
            "configure",
            "https://music.youtube.com/playlist?list=PL123",
            "--name",
            "Desi Favorites",
            "--authorized",
            "--enable-downloads",
            "--enable-music",
            "--config",
            str(config),
        ],
    )
    assert result.exit_code == 0, result.stdout
    data = yaml.safe_load(config.read_text("utf-8"))
    assert data["youtube_music"]["playlists"][0]["authorized_to_download"] is True
    assert data["acquisition"]["enabled"] is True
    assert data["music_app"]["enabled"] is True


def test_library_sync_requires_credentials(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("IPOD_AUTH_FILE", raising=False)
    config = tmp_path / "config.yaml"
    config.write_text("{}\n", "utf-8")
    result = runner.invoke(
        app,
        ["library-sync", "--workspace", str(tmp_path / "ws"), "--config", str(config)],
    )
    assert result.exit_code == 2
    assert "IPOD_AUTH_FILE" in result.output


def test_library_sync_is_registered() -> None:
    result = runner.invoke(app, ["library-sync", "--help"])
    assert result.exit_code == 0
    for flag in ("--dry-run", "--keep-removed", "--allow-empty"):
        assert flag in result.output


def test_default_workspace_keeps_existing_legacy_directory(tmp_path: Path, monkeypatch) -> None:
    """An upgrade must not strand downloads by switching state directories."""

    from ipod import cli

    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path / "home"))
    music = tmp_path / "home" / "Music"
    music.mkdir(parents=True)

    assert cli._default_workspace() == music / ".ipod-builder"

    legacy = music / ".desi-ipod-builder"
    legacy.mkdir()
    assert cli._default_workspace() == legacy

    (music / ".ipod-builder").mkdir()
    assert cli._default_workspace() == music / ".ipod-builder"
