"""Download tiers: credentials only where they buy quality (ADR-012).

Two tiers:

* ``standard``: no cookies. Best format available to an anonymous client.
* ``premium``: cookies attached to the yt-dlp download call. Measured on one track:
  anonymous best AAC about 130 kbps, premium AAC about 258 kbps (itag 141).

Credentials are resolved here, once, and handed only to the download call. Library
reads (ytmusicapi), catalog resolution and the weekly diff never receive them.
``IPOD_DOWNLOAD_TIER`` selects the policy: ``auto`` (premium when credentials are
configured), ``standard`` (never use cookies, even if configured) or ``premium``
(fail loudly if none are configured).
"""
from __future__ import annotations

from dataclasses import dataclass

from .env import env_value
from .models import AcquisitionConfig

TIERS = ("auto", "standard", "premium")


class TierError(RuntimeError):
    pass


@dataclass(frozen=True)
class Credentials:
    tier: str
    cookies_file: str = ""
    cookies_from_browser: str = ""

    def download_kwargs(self) -> dict[str, str]:
        return {"cookies_file": self.cookies_file, "cookies_from_browser": self.cookies_from_browser}


def has_credentials(config: AcquisitionConfig) -> bool:
    return bool(config.cookies_file or config.cookies_from_browser)


def resolve(config: AcquisitionConfig) -> Credentials:
    policy = env_value("IPOD_DOWNLOAD_TIER", "auto").lower()
    if policy not in TIERS:
        raise TierError(f"IPOD_DOWNLOAD_TIER must be one of {', '.join(TIERS)}, got {policy!r}")
    if policy == "standard":
        return Credentials("standard")
    if policy == "premium" and not has_credentials(config):
        raise TierError(
            "IPOD_DOWNLOAD_TIER=premium but no cookies are configured; set IPOD_COOKIES_FILE "
            "or IPOD_COOKIES_FROM_BROWSER"
        )
    if has_credentials(config):
        return Credentials("premium", config.cookies_file, config.cookies_from_browser)
    return Credentials("standard")
