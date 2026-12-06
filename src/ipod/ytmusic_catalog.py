from __future__ import annotations

import hashlib
import re
import time
import unicodedata
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

from rapidfuzz.fuzz import ratio, token_set_ratio

from .models import MatchingConfig, Track, YouTubeMusicConfig
from .normalize import normalize_for_id, normalize_text

ATV = "MUSIC_VIDEO_TYPE_ATV"
OMV = "MUSIC_VIDEO_TYPE_OMV"
VERSION_TERMS = (
    "acoustic",
    "cover",
    "instrumental",
    "karaoke",
    "live",
    "mashup",
    "medley",
    "reprise",
    "remix",
    "reverb",
    "slowed",
    "sped up",
    "8d",
)


class CatalogError(RuntimeError):
    pass


def playlist_id(value: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError("YouTube Music playlist id is empty")
    if "://" in value:
        parsed = urlparse(value)
        value = parse_qs(parsed.query).get("list", [""])[0]
    if value.startswith("VL"):
        value = value[2:]
    if not value:
        raise ValueError("Could not find a playlist id in the configured URL")
    return value


def artists_from(item: dict[str, Any]) -> list[str]:
    artists = item.get("artists") or []
    if isinstance(artists, str):
        return [normalize_text(artists)] if artists.strip() else []
    return [
        normalize_text(str(artist.get("name") or ""))
        for artist in artists
        if isinstance(artist, dict) and str(artist.get("name") or "").strip()
    ]


def album_from(item: dict[str, Any]) -> tuple[str, str]:
    album = item.get("album")
    if isinstance(album, dict):
        return normalize_text(str(album.get("name") or "")), str(album.get("id") or "")
    return normalize_text(str(album or "")), ""


def best_thumbnail(*groups: Any) -> str:
    thumbnails: list[dict[str, Any]] = []
    for group in groups:
        if isinstance(group, list):
            thumbnails.extend(item for item in group if isinstance(item, dict))
    if not thumbnails:
        return ""
    chosen = max(thumbnails, key=lambda item: int(item.get("width") or 0) * int(item.get("height") or 0))
    return str(chosen.get("url") or "")


def _year(value: Any) -> int | None:
    try:
        year = int(str(value)[:4])
    except (TypeError, ValueError):
        return None
    return year if 1800 <= year <= 2200 else None


@dataclass(frozen=True)
class CatalogTrack:
    video_id: str
    original_video_id: str
    title: str
    artists: list[str]
    album: str = ""
    album_id: str = ""
    album_artist: str = ""
    duration_seconds: float | None = None
    video_type: str = ""
    thumbnail_url: str = ""
    track_number: int | None = None
    disc_number: int | None = None
    year: int | None = None
    composer: str = ""
    credits_browse_id: str = ""
    resolution: str = ""
    confidence: float = 0.0
    confidence_stars: int = 0
    source_item: dict[str, Any] = field(default_factory=dict)

    def metadata(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ResolutionResult:
    track: CatalogTrack | None
    status: str
    reason: str = ""


class YTMusicClient:
    def __init__(
        self,
        config: YouTubeMusicConfig,
        *,
        project_root: Path,
        cache_get: Callable[[str], Any | None] | None = None,
        cache_put: Callable[[str, Any], None] | None = None,
        api: Any | None = None,
        retries: int = 3,
    ):
        self.cache_get = cache_get
        self.cache_put = cache_put
        self.retries = retries
        if api is not None:
            self.api = api
            return
        try:
            from ytmusicapi import YTMusic
        except ImportError as exc:  # pragma: no cover - exercised by doctor command
            raise CatalogError("ytmusicapi is not installed; run the setup command") from exc
        auth: str | None = None
        if config.auth_file:
            auth_path = Path(config.auth_file).expanduser()
            if not auth_path.is_absolute():
                auth_path = project_root / auth_path
            if not auth_path.exists():
                raise CatalogError(f"YouTube Music auth file does not exist: {auth_path}")
            auth = str(auth_path)
        self.api = YTMusic(auth, language=config.language, location=config.location)

    def _call(self, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        last_error: Exception | None = None
        for attempt in range(self.retries):
            try:
                return function(*args, **kwargs)
            except Exception as exc:  # ytmusicapi wraps several requests exceptions
                last_error = exc
                if attempt + 1 < self.retries:
                    time.sleep(2**attempt)
        raise CatalogError(str(last_error) if last_error else "YouTube Music request failed")

    def get_playlist(self, identifier: str) -> dict[str, Any]:
        return self._call(self.api.get_playlist, playlist_id(identifier), limit=None)

    def get_library_songs(self, limit: int | None = None) -> list[dict[str, Any]]:
        """Every song saved to the signed-in library.

        This is the "Library → Songs" set, not the "Liked Music" auto-playlist;
        that one is ``api.get_liked_songs``.
        """

        return self._call(self.api.get_library_songs, limit=limit)

    def _cached(self, key: str, function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        cached = self.cache_get(key) if self.cache_get else None
        if cached is not None:
            return cached
        value = self._call(function, *args, **kwargs)
        if self.cache_put:
            self.cache_put(key, value)
        return value

    def get_album(self, browse_id: str) -> dict[str, Any]:
        return self._cached(f"album:{browse_id}", self.api.get_album, browse_id)

    def search_songs(self, query: str, limit: int = 8) -> list[dict[str, Any]]:
        digest = hashlib.sha256(query.encode()).hexdigest()
        return self._cached(
            f"songs:{digest}:{limit}", self.api.search, query, filter="songs", limit=limit
        )

    def get_credits(self, browse_id: str) -> dict[str, Any]:
        return self._cached(f"credits:{browse_id}", self.api.get_song_credits, browse_id)


def _similarity(left: str, right: str) -> float:
    left_n, right_n = normalize_for_id(left), normalize_for_id(right)
    if not left_n or not right_n:
        return 0.0
    return max(ratio(left_n, right_n), token_set_ratio(left_n, right_n)) / 100


def _artist_similarity(left: list[str], right: list[str]) -> float:
    if not left or not right:
        return 0.0
    combined = _similarity(" ".join(left), " ".join(right))
    pairwise = max(_similarity(a, b) for a in left for b in right)
    return max(combined, pairwise)


def _version_mismatch(source_title: str, candidate_title: str) -> str:
    source = normalize_for_id(source_title)
    candidate = normalize_for_id(candidate_title)
    for term in VERSION_TERMS:
        in_source = term in source
        in_candidate = term in candidate
        if in_source != in_candidate:
            return term
    return ""


def _candidate_score(
    source: dict[str, Any], candidate: dict[str, Any], tolerance: int
) -> tuple[float, str]:
    source_title = str(source.get("title") or "")
    candidate_title = str(candidate.get("title") or "")
    mismatch = _version_mismatch(source_title, candidate_title)
    if mismatch:
        return 0.0, f"version mismatch: {mismatch}"
    title_score = _similarity(source_title, candidate_title)
    artist_score = _artist_similarity(artists_from(source), artists_from(candidate))
    source_album, source_album_id = album_from(source)
    candidate_album, candidate_album_id = album_from(candidate)
    album_score = 1.0
    if source_album and candidate_album:
        album_score = _similarity(source_album, candidate_album)
    if source_album_id and candidate_album_id and source_album_id == candidate_album_id:
        album_score = 1.0
    if title_score < 0.86:
        return 0.0, "title does not match closely enough"
    if artists_from(source) and artists_from(candidate) and artist_score < 0.65:
        return 0.0, "artist does not match closely enough"
    if source_album and candidate_album and album_score < 0.72:
        return 0.0, "album does not match closely enough"
    source_duration = source.get("duration_seconds")
    candidate_duration = candidate.get("duration_seconds")
    duration_score = 1.0
    if source_duration and candidate_duration:
        difference = abs(float(source_duration) - float(candidate_duration))
        if difference > tolerance:
            return 0.0, f"duration differs by {difference:.0f}s"
        duration_score = max(0.0, 1 - difference / max(tolerance, 1))
    total = 45 * title_score + 25 * artist_score + 20 * album_score + 10 * duration_score
    return round(total, 2), ""


def _composer_from_credits(credits: dict[str, Any]) -> str:
    names: list[str] = []
    for section in credits.get("other_sections") or []:
        title = normalize_for_id(str(section.get("localized_title") or ""))
        if any(label in title for label in ("composer", "composed by", "music by")):
            names.extend(str(name) for name in section.get("data") or [] if str(name).strip())
    return ", ".join(dict.fromkeys(names))


def _compact_text(text: str) -> str:
    return "".join(
        char for char in normalize_for_id(text)
        if unicodedata.category(char)[0] in {"L", "M", "N"}
    )


def _csv_recording_key(title: str, album: str) -> tuple[str, str]:
    album = re.sub(r"\s*-\s*(?:single|ep)\s*$", "", album, flags=re.IGNORECASE)
    album = re.sub(
        r"\s*\((?:original\s+)?(?:series|film) soundtrack\)$", "", album, flags=re.IGNORECASE
    )
    album_key = _compact_text(album)
    title_key = _compact_text(title)
    film = re.fullmatch(r'(.+?)\s*\(from\s+"?([^()]+?)"?\)', title, flags=re.IGNORECASE)
    if film:
        song_key, film_key = _compact_text(film[1]), _compact_text(film[2])
        if album_key in (title_key, song_key, film_key):
            return song_key, film_key
    # Some soundtrack singles put the explicit film reference on the release
    # while their track title carries only the song name.
    film = re.fullmatch(r'(.+?)\s*\(from\s+"?([^()]+?)"?\)', album, flags=re.IGNORECASE)
    if film and _compact_text(film[1]) == title_key:
        return title_key, _compact_text(film[2])
    return title_key, album_key


def _csv_soundtrack_key(title: str, album: str, language: str) -> tuple[str, str]:
    def standardize(value: str) -> str:
        value = re.sub(r"\[(From [^\[\]]+)\]$", r"(\1)", value, flags=re.IGNORECASE)
        return re.sub(r"\((Male|Female) Version\)$", r"(\1)", value, flags=re.IGNORECASE)

    title = standardize(title)
    album = re.sub(r"\s*-\s*(?:single|ep)\s*$", "", album, flags=re.IGNORECASE)
    if language and re.fullmatch(r"[A-Za-z]+", language):
        suffix = re.escape(language)
        album = re.sub(
            rf"\s*(?:\(\s*{suffix}\s*\)|-\s*{suffix})\s*$", "", album, flags=re.IGNORECASE
        )
    album = standardize(album)
    album = re.sub(
        r"\s*\(Original (?:Motion Pictures Soundtrack|Background Score)\)\s*$",
        "", album, flags=re.IGNORECASE,
    )
    album = normalize_text(album, strip_soundtrack_suffix=True)
    title_key, album_key = _csv_recording_key(title, album)
    # Single releases may join the film name and exact track title.
    if combined := re.fullmatch(r"(.+?)\s*-\s+(.+)", album):
        first, second = map(_compact_text, combined.groups())
        if first == title_key or second == title_key:
            return title_key, second if first == title_key else first
    if combined := re.fullmatch(r"(.+?)\s*\(([^()]+)\)$", album):
        separate_title, film = combined.groups()
        if not film.casefold().startswith("from ") and _compact_text(separate_title) == title_key:
            return title_key, _compact_text(film)
    return title_key, album_key


def _csv_split_catalog_artists(names: list[str]) -> list[str]:
    return [
        part.strip() for name in names for part in re.split(r"[|,]", name) if part.strip()
    ]


class CatalogResolver:
    def __init__(self, client: YTMusicClient, config: MatchingConfig):
        self.client = client
        self.config = config

    def resolve_csv_row(self, row: Track, *, fetch_credits: bool = False) -> ResolutionResult:
        source_artists = {
            _compact_text(artist) for artist in re.split(r"\s*[,;&]\s*", row.artist)
            if artist.strip()
        }
        source_title, source_album = _csv_recording_key(row.title, row.album)
        if not all((source_artists, source_album, source_title, row.duration_seconds)):
            return ResolutionResult(None, "exception", "CSV row needs title, artist, album and duration")

        artist = re.split(r"\s*[,;&]\s*", row.artist, maxsplit=1)[0]
        queries = dict.fromkeys((
            f"{row.title} {row.album}",
            f"{row.title} {artist}",
            f"{row.title} {row.artist} {row.album}",
        ))
        candidates: dict[str, tuple[dict[str, Any], str, list[str]]] = {}
        metadata_match = False
        searched = []
        for query in queries:
            songs = self.client.search_songs(query, limit=12)
            searched.extend(songs)
            other_matches, found_metadata = self._csv_candidates(
                songs,
                (source_title, source_album),
                source_artists,
                row.duration_seconds,
            )
            candidates.update(other_matches)
            metadata_match |= found_metadata
            if candidates:
                break
        if not candidates:
            def soundtrack_key(title: str, album: str) -> tuple[str, str]:
                return _csv_soundtrack_key(title, album, row.language)

            candidates, found_metadata = self._csv_candidates(
                searched, soundtrack_key(row.title, row.album), source_artists,
                row.duration_seconds, recording_key=soundtrack_key, split_artists=True,
            )
            metadata_match |= found_metadata
        if not candidates:
            reason = (
                "catalog title, album and duration match, but artist could not be verified"
                if metadata_match else
                "no ATV catalog audio passed title, album and duration checks"
            )
            return ResolutionResult(None, "exception", reason)
        if len(candidates) > 1:
            return ResolutionResult(None, "exception", f"{len(candidates)} official recordings match these fields")

        video_id, (song, album_id, verified_performers) = next(iter(candidates.items()))
        album_data = None
        album_track = None
        if album_id:
            try:
                album_data = self.client.get_album(album_id)
                album_track = self._matching_video(video_id, self._album_candidates(album_data, album_id))
            except CatalogError:
                pass  # The Songs result already established recording identity.
        chosen = {**song, **{key: value for key, value in (album_track or {}).items() if value}}
        track = self._track(
            source={"title": row.title, "artists": row.artist, "album": row.album},
            chosen=chosen,
            album_data=album_data,
            resolution="csv-songs-catalog",
            confidence=100,
            fetch_credits=fetch_credits,
            confidence_stars=3,
        )
        return ResolutionResult(
            replace(
                track,
                artists=verified_performers or track.artists,
                album_artist=track.album_artist or row.album_artist,
                composer=track.composer or row.composer,
                track_number=track.track_number or row.track_number,
                disc_number=track.disc_number or row.disc_number,
                year=track.year or row.year,
            ),
            "resolved",
        )

    def resolve_csv_override(
        self, row: Track, video_id: str, confidence_stars: int, *, fetch_credits: bool = False
    ) -> ResolutionResult:
        """Resolve a user-reviewed exact official Songs-catalog video ID."""
        if confidence_stars not in (1, 2, 3):
            return ResolutionResult(None, "exception", "manual confidence rating must be 1, 2 or 3 stars")
        first_artist = re.split(r"\s*[,;&]\s*", row.artist, maxsplit=1)[0]
        queries = dict.fromkeys((
            f"{row.title} {row.album}",
            f"{row.title} {first_artist}",
            f"{row.title} {row.artist} {row.album}",
        ))
        chosen = None
        for query in queries:
            for item in self.client.search_songs(query, limit=12):
                if (
                    str(item.get("videoId") or "") == video_id
                    and item.get("resultType") == "song"
                    and item.get("videoType") == ATV
                    and item.get("isAvailable") is not False
                ):
                    chosen = item
                    break
            if chosen:
                break
        if not chosen:
            return ResolutionResult(
                None, "exception", "reviewed video ID is not available in the official Songs catalog"
            )
        album_id = album_from(chosen)[1]
        album_data = None
        if album_id:
            try:
                album_data = self.client.get_album(album_id)
                album_track = self._matching_video(
                    video_id, self._album_candidates(album_data, album_id)
                )
                if album_track:
                    chosen = {**chosen, **{key: value for key, value in album_track.items() if value}}
            except CatalogError:
                pass
        track = self._track(
            source={"title": row.title, "artists": row.artist, "album": row.album},
            chosen=chosen,
            album_data=album_data,
            resolution=f"csv-reviewed-{confidence_stars}-star",
            confidence=round(confidence_stars * 100 / 3, 1),
            fetch_credits=fetch_credits,
            confidence_stars=confidence_stars,
        )
        return ResolutionResult(
            track, "resolved", f"user-reviewed {confidence_stars}-star catalog suggestion"
        )

    def _csv_candidates(
        self,
        songs: list[dict[str, Any]],
        source_key: tuple[str, str],
        source_artists: set[str],
        source_duration: float,
        *,
        recording_key: Callable[[str, str], tuple[str, str]] = _csv_recording_key,
        split_artists: bool = False,
    ) -> tuple[dict[str, tuple[dict[str, Any], str, list[str]]], bool]:
        candidates: dict[str, tuple[dict[str, Any], str, list[str]]] = {}
        metadata_match = False
        for song in songs:
            video_id = str(song.get("videoId") or "")
            album, album_id = album_from(song)
            title = str(song.get("title") or "")
            duration = song.get("duration_seconds")
            if (
                song.get("resultType") != "song"
                or song.get("videoType") != ATV
                or song.get("isAvailable") is False
                or not re.fullmatch(r"[\w-]{11}", video_id, re.ASCII)
                or recording_key(title, album) != source_key
                or not duration
                or abs(duration - source_duration) > self.config.duration_tolerance_seconds
            ):
                continue
            metadata_match = True
            names = artists_from(song)
            if split_artists:
                names = _csv_split_catalog_artists(names)
            song_artists = {_compact_text(name) for name in names}
            verified_performers = []
            if source_artists.isdisjoint(song_artists):
                verified_performers = self._csv_catalog_performers(song, album_id, source_artists)
                song_artists.update(_compact_text(name) for name in verified_performers)
            if source_artists & song_artists:
                candidates[video_id] = (song, album_id, verified_performers or (names if split_artists else []))
        return candidates, metadata_match

    def _csv_catalog_performers(
        self, song: dict[str, Any], album_id: str, source_artists: set[str]
    ) -> list[str]:
        credits_id = song.get("creditsBrowseId")
        try:
            if album_id:
                album = self.client.get_album(album_id)
                track = self._matching_video(song["videoId"], album.get("tracks") or [])
                if track:
                    track_artists = artists_from(track)
                    if source_artists.intersection(_compact_text(name) for name in track_artists):
                        return track_artists
                    credits_id = credits_id or track.get("creditsBrowseId")
            if credits_id:
                credits = self.client.get_credits(credits_id)
                return (credits.get("performed_by") or {}).get("data") or []
        except CatalogError:
            pass
        return []

    def resolve(self, item: dict[str, Any], *, fetch_credits: bool = False) -> ResolutionResult:
        original_id = str(item.get("videoId") or "")
        if not original_id:
            return ResolutionResult(None, "exception", "playlist item has no playable video id")
        if item.get("isAvailable") is False:
            return ResolutionResult(None, "exception", "playlist item is unavailable")
        video_type = str(item.get("videoType") or "")
        album_name, album_id = album_from(item)
        album_data: dict[str, Any] | None = None
        album_candidates: list[dict[str, Any]] = []
        if album_id:
            try:
                album_data = self.client.get_album(album_id)
                album_candidates = self._album_candidates(album_data, album_id)
            except CatalogError:
                album_data = None
                album_candidates = []

        if video_type == ATV:
            merged = self._matching_video(original_id, album_candidates) or dict(item)
            return ResolutionResult(
                self._track(
                    source=item,
                    chosen=merged,
                    album_data=album_data,
                    resolution="direct-atv",
                    confidence=100,
                    fetch_credits=fetch_credits,
                ),
                "resolved",
            )

        same_album_track = self._matching_video(original_id, album_candidates)
        if not video_type and same_album_track:
            return ResolutionResult(
                self._track(
                    source=item,
                    chosen=same_album_track,
                    album_data=album_data,
                    resolution="direct-album-catalog",
                    confidence=100,
                    fetch_credits=fetch_credits,
                ),
                "resolved",
            )

        if video_type != OMV:
            classification = video_type or "unclassified"
            return ResolutionResult(
                None,
                "exception",
                f"rejected non-catalog playlist entry ({classification})",
            )

        valid = self._rank(item, album_candidates)
        resolution = "album-audio-substitution"
        if not valid:
            query = " ".join(
                value
                for value in (
                    str(item.get("title") or ""),
                    " ".join(artists_from(item)),
                    album_name,
                )
                if value
            )
            try:
                songs = [
                    result
                    for result in self.client.search_songs(query)
                    if result.get("resultType") in (None, "song")
                ]
            except CatalogError as exc:
                return ResolutionResult(None, "exception", f"Songs catalog lookup failed: {exc}")
            valid = self._rank(item, songs)
            resolution = "songs-catalog-substitution"
        if not valid:
            return ResolutionResult(
                None,
                "exception",
                "no official Songs-catalog recording passed title/artist/album/duration checks",
            )
        top_score, _, chosen = valid[0]
        if top_score < self.config.substitution_min_score:
            return ResolutionResult(
                None,
                "exception",
                f"best official audio match scored only {top_score:.1f}",
            )
        if len(valid) > 1 and top_score - valid[1][0] < self.config.substitution_min_margin:
            return ResolutionResult(
                None,
                "exception",
                f"official audio match is ambiguous ({top_score:.1f} vs {valid[1][0]:.1f})",
            )
        chosen_album_id = album_from(chosen)[1]
        chosen_album = album_data if chosen_album_id and chosen_album_id == album_id else None
        if chosen_album is None and chosen_album_id:
            try:
                chosen_album = self.client.get_album(chosen_album_id)
            except CatalogError:
                chosen_album = None
        return ResolutionResult(
            self._track(
                source=item,
                chosen=chosen,
                album_data=chosen_album,
                resolution=resolution,
                confidence=top_score,
                fetch_credits=fetch_credits,
            ),
            "resolved",
        )

    @staticmethod
    def _matching_video(video_id: str, candidates: list[dict[str, Any]]) -> dict[str, Any] | None:
        return next((item for item in candidates if str(item.get("videoId") or "") == video_id), None)

    @staticmethod
    def _album_candidates(album: dict[str, Any], album_id: str) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for track in album.get("tracks") or []:
            item = dict(track)
            item["resultType"] = "song"
            item["videoType"] = ATV
            if not isinstance(item.get("album"), dict):
                item["album"] = {"name": album.get("title") or item.get("album") or "", "id": album_id}
            if not item.get("artists"):
                item["artists"] = album.get("artists") or []
            if not item.get("thumbnails"):
                item["thumbnails"] = album.get("thumbnails") or []
            result.append(item)
        return result

    def _rank(
        self, source: dict[str, Any], candidates: list[dict[str, Any]]
    ) -> list[tuple[float, str, dict[str, Any]]]:
        ranked = []
        seen: set[str] = set()
        for candidate in candidates:
            video_id = str(candidate.get("videoId") or "")
            if not video_id or video_id in seen or candidate.get("isAvailable") is False:
                continue
            seen.add(video_id)
            score, reason = _candidate_score(
                source, candidate, self.config.duration_tolerance_seconds
            )
            if score:
                ranked.append((score, reason, candidate))
        return sorted(ranked, key=lambda entry: entry[0], reverse=True)

    def _track(
        self,
        *,
        source: dict[str, Any],
        chosen: dict[str, Any],
        album_data: dict[str, Any] | None,
        resolution: str,
        confidence: float,
        fetch_credits: bool,
        confidence_stars: int = 0,
    ) -> CatalogTrack:
        album_name, album_id = album_from(chosen)
        album_name = album_name or album_from(source)[0]
        album_id = album_id or album_from(source)[1]
        album_artists = artists_from(album_data or {})
        credits_id = str(chosen.get("creditsBrowseId") or "")
        composer = ""
        if fetch_credits and credits_id:
            try:
                composer = _composer_from_credits(self.client.get_credits(credits_id))
            except CatalogError:
                composer = ""
        return CatalogTrack(
            video_id=str(chosen.get("videoId") or source.get("videoId") or ""),
            original_video_id=str(source.get("videoId") or ""),
            title=normalize_text(str(chosen.get("title") or source.get("title") or "")),
            artists=artists_from(chosen) or artists_from(source),
            album=album_name,
            album_id=album_id,
            album_artist=", ".join(album_artists),
            duration_seconds=chosen.get("duration_seconds") or source.get("duration_seconds"),
            video_type=ATV,
            thumbnail_url=best_thumbnail(
                (album_data or {}).get("thumbnails"),
                chosen.get("thumbnails"),
                source.get("thumbnails"),
            ),
            track_number=chosen.get("trackNumber") or chosen.get("track_number"),
            disc_number=chosen.get("discNumber") or chosen.get("disc_number"),
            year=_year((album_data or {}).get("year") or chosen.get("year")),
            composer=composer,
            credits_browse_id=credits_id,
            resolution=resolution,
            confidence=confidence,
            confidence_stars=confidence_stars,
            source_item=source,
        )
