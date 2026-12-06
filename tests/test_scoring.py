from ipod.models import MatchingConfig, Track
from ipod.resolver import Candidate
from ipod.scoring import score_candidate


def track(**overrides) -> Track:
    values = {
        "source_row_id": "row1",
        "title": "Vaarayo Vaarayo",
        "artist": "P. Unnikrishnan, Chinmayi Sripada & Megha",
        "album": "Aadhavan",
        "composer": "Harris Jayaraj",
        "duration_seconds": 317,
    }
    values.update(overrides)
    return Track(**values)


def candidate(**overrides) -> Candidate:
    values = {
        "video_id": "abc",
        "title": "Vaarayo Vaarayo - P. Unnikrishnan - Aadhavan (Official Audio)",
        "channel": "Sony Music South",
        "duration_seconds": 317,
        "url": "https://www.youtube.com/watch?v=abc",
    }
    values.update(overrides)
    return Candidate(**values)


def test_exact_matching_scores_highly() -> None:
    result = score_candidate(track(), candidate(), MatchingConfig())
    assert result.total >= 92
    assert not result.rejection_reasons


def test_transliteration_and_punctuation_differences() -> None:
    result = score_candidate(
        track(title="Samajavaragamana"),
        candidate(title="Samaja Vara Gamana! (Official Audio)"),
        MatchingConfig(),
    )
    assert result.breakdown["title"] > 20


def test_multi_artist_and_composer_metadata() -> None:
    singer = score_candidate(track(), candidate(channel="Chinmayi Sripada - Topic"), MatchingConfig())
    composer = score_candidate(
        track(), candidate(title="Vaarayo Vaarayo Aadhavan", channel="Harris Jayaraj - Topic"),
        MatchingConfig(),
    )
    assert singer.breakdown["artist_or_composer"] > 0
    assert composer.breakdown["artist_or_composer"] > 0


def test_duration_penalties_and_rejection() -> None:
    over_30 = score_candidate(track(), candidate(duration_seconds=350), MatchingConfig())
    assert over_30.breakdown["penalty"] == -25
    over_60 = score_candidate(track(), candidate(duration_seconds=400), MatchingConfig())
    assert over_60.hard_rejected


def test_rejection_keywords_and_source_version_exception() -> None:
    rejected = score_candidate(track(), candidate(title="Vaarayo Vaarayo Slowed Reverb"), MatchingConfig())
    assert rejected.hard_rejected
    legitimate = score_candidate(
        track(title="Vaarayo Vaarayo (Remix)"),
        candidate(title="Vaarayo Vaarayo Remix", duration_seconds=317),
        MatchingConfig(),
    )
    assert not legitimate.hard_rejected


def test_short_and_jukebox_rejected() -> None:
    assert score_candidate(track(), candidate(duration_seconds=30), MatchingConfig()).hard_rejected
    assert score_candidate(track(), candidate(title="Aadhavan Full Album Jukebox"), MatchingConfig()).hard_rejected
