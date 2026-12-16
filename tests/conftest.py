"""Keep tests fast: no real sleeping, generous caps."""
import pytest


@pytest.fixture(autouse=True)
def _no_pacing_delay(monkeypatch):
    for name, value in {
        "IPOD_SLEEP_MEAN_SECONDS": "0",
        "IPOD_SLEEP_SIGMA_SECONDS": "0",
        "IPOD_SLEEP_MIN_SECONDS": "0",
        "IPOD_SLEEP_MAX_SECONDS": "0",
        "IPOD_SLEEP_REQUESTS": "0",
        "IPOD_MAX_PER_RUN": "100000",
        "IPOD_MAX_PER_DAY": "100000",
    }.items():
        monkeypatch.setenv(name, value)
