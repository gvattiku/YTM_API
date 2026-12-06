from ipod.normalize import normalize_text, sanitize_filename


def test_normalization_smart_quotes_whitespace_and_suffix() -> None:
    assert normalize_text("  “Naatu   Naatu”  ") == '"Naatu Naatu"'
    assert normalize_text(
        "RRR (Original Motion Picture Soundtrack)", strip_soundtrack_suffix=True
    ) == "RRR"


def test_filename_sanitization_preserves_unicode() -> None:
    assert sanitize_filename('01: పాట / "Song"?') == "01- పాట - -Song--"
    assert sanitize_filename("...") == "Untitled"
