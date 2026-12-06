from __future__ import annotations

from pathlib import Path

from ipod.csv_loader import inspect_csv, load_rows, parse_duration, stable_source_row_id


def write_csv(tmp_path: Path, content: str) -> Path:
    path = tmp_path / "library.csv"
    path.write_text(content, encoding="utf-8")
    return path


def test_headerless_csv_recovers_first_song(tmp_path: Path) -> None:
    path = write_csv(
        tmp_path,
        "Butta Bomma,Armaan Malik,Ala Vaikunthapurramuloo,3:18\n"
        "Samajavaragamana,Sid Sriram,Ala Vaikunthapurramuloo,3:39\n",
    )
    rows, report = load_rows(path)
    assert report.has_header is False
    assert report.row_count == 2
    assert rows[0]["title"] == "Butta Bomma"
    assert rows[0]["duration_seconds"] == 198


def test_headerless_six_column_apple_export(tmp_path: Path) -> None:
    path = write_csv(
        tmp_path,
        'Vaarayo Vaarayo,"P. Unnikrishnan, Chinmayi Sripada & Megha",'
        'Aadhavan (Original Motion Picture Soundtrack),Tamil,5:17,"7/6/26, 6:51 PM"\n',
    )
    rows, report = load_rows(path)
    assert report.has_header is False
    assert report.column_mapping == {
        "title": "column_1",
        "artist": "column_2",
        "album": "column_3",
        "duration_seconds": "column_5",
        "date_added": "column_6",
        "genre": "column_4",
    }
    assert rows[0]["language"] == "Tamil"
    assert rows[0]["genre"] == "Tamil"
    assert rows[0]["duration_seconds"] == 317
    assert rows[0]["date_added"] == "7/6/26, 6:51 PM"
    assert rows[0]["album"] == "Aadhavan"


def test_bollywood_genre_derives_hindi_language(tmp_path: Path) -> None:
    path = write_csv(
        tmp_path,
        'Tum Se Hi,Pritam & Mohit Chauhan,Jab We Met,Bollywood,5:21,'
        '"6/24/26, 5:02 PM"\n',
    )
    rows, _ = load_rows(path)
    assert rows[0]["genre"] == "Bollywood"
    assert rows[0]["language"] == "Hindi"


def test_unicode_metadata_is_preserved(tmp_path: Path) -> None:
    path = write_csv(tmp_path, "Name,Artist,Album\nసామజవరగమన,సిద్ శ్రీరామ్,అల వైకుంఠపురములో\n")
    rows, _ = load_rows(path)
    assert rows[0]["title"] == "సామజవరగమన"
    assert rows[0]["artist"] == "సిద్ శ్రీరామ్"


def test_stable_ids() -> None:
    first = stable_source_row_id("  Song ", "Artist", "Album", "3:20", 4)
    second = stable_source_row_id("Song", "artist", "Album", 200, 4)
    assert first == second
    assert first != stable_source_row_id("Song", "artist", "Album", 200, 5)


def test_duplicate_detection(tmp_path: Path) -> None:
    path = write_csv(tmp_path, "Name,Artist,Album\nSong,Artist,Film\n song ,ARTIST,Film\n")
    report = inspect_csv(path)
    assert report.duplicate_count == 1


def test_malformed_durations() -> None:
    assert parse_duration("not-a-time") is None
    assert parse_duration("3:05") == 185
    assert parse_duration("185000", "Duration (ms)") == 185
    assert parse_duration("-4") is None
