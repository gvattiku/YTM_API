from __future__ import annotations

from pathlib import Path

import pytest

from ipod.models import Track
from ipod.resolver import Candidate
from ipod.state import StateDB
from ipod.state import load_normalized_tracks


def test_duplicate_video_requires_note(tmp_path: Path) -> None:
    db = StateDB(tmp_path / "state.sqlite3")
    first = Track(source_row_id="one", title="Song")
    second = Track(source_row_id="two", title="Song")
    db.register_tracks([first, second])
    for source_id in ("one", "two"):
        db.save_candidates(source_id, [
            Candidate(
                candidate_id=f"candidate-{source_id}", video_id="same-video",
                title="Song", url="https://youtube.com/watch?v=same-video",
            )
        ])
    db.decide("one", "candidate-one", "approved")
    with pytest.raises(ValueError, match="provide a note"):
        db.decide("two", "candidate-two", "approved")
    db.decide("two", "candidate-two", "approved", "Intentional duplicate")
    assert db.duplicate_video_selections()[0]["track_count"] == 2
    db.close()


def test_interrupted_state_is_resumable(tmp_path: Path) -> None:
    db = StateDB(tmp_path / "state.sqlite3")
    tracks = [
        Track(source_row_id="done", title="Done"),
        Track(source_row_id="failed", title="Failed"),
    ]
    db.register_tracks(tracks)
    db.mark_resolution("done", "review-needed")
    db.mark_resolution("failed", "failed")
    resumable = db.tracks(("unresolved", "failed"))
    assert [track.source_row_id for track in resumable] == ["failed"]
    db.close()


def test_existing_csv_python_repr_debug_column_is_ignored(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "normalized_library.csv").write_text(
        "source_row_id,title,original_source_row,original_source_row_json\n"
        'row1,Song,"{\'column_1\': \'Song\'}","{""column_1"": ""Song""}"\n',
        encoding="utf-8",
    )
    tracks = load_normalized_tracks(workspace)
    assert tracks[0].source_row_id == "row1"
    assert tracks[0].original_source_row == {}
