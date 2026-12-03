from __future__ import annotations

import argparse
import subprocess
from dataclasses import replace
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import streamlit as st

from ipod.resolution import configured, scored_candidates, write_duplicate_report
from ipod.resolver import Candidate
from ipod.state import StateDB


def _video_id(url: str) -> str:
    parsed = urlparse(url)
    if parsed.hostname == "youtu.be":
        return parsed.path.strip("/")
    return parse_qs(parsed.query).get("v", [""])[0]


def _manual_candidate(url: str, query: str) -> Candidate:
    result = subprocess.run(
        ["yt-dlp", "--skip-download", "--dump-single-json", "--", url],
        capture_output=True, text=True, check=False,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "Could not inspect URL")
    import json
    item = json.loads(result.stdout)
    return Candidate(
        video_id=str(item.get("id") or _video_id(url)),
        title=str(item.get("title") or ""),
        channel=str(item.get("channel") or item.get("uploader") or ""),
        channel_id=str(item.get("channel_id") or item.get("uploader_id") or ""),
        duration_seconds=item.get("duration"),
        url=url,
        view_count=item.get("view_count"),
        upload_date=str(item.get("upload_date") or ""),
        thumbnail_url=str(item.get("thumbnail") or ""),
        description=str(item.get("description") or ""),
        query=query,
    )


def run(workspace: Path) -> None:
    st.set_page_config(page_title="ipod review", layout="wide")
    st.title("ipod candidate review")
    st.caption("Nothing autoplays. Candidate links open only when clicked.")
    db = StateDB(workspace / "state" / "resolution.sqlite3")
    config = configured(workspace)
    tracks = db.tracks()
    candidates = db.candidates()
    by_track: dict[str, list[dict]] = {}
    for item in candidates:
        by_track.setdefault(item["source_row_id"], []).append(item)

    filter_name = st.sidebar.selectbox(
        "Filter",
        ["unresolved", "ambiguous", "low confidence", "duration mismatch",
         "duplicates", "approved", "all"],
    )
    approved_videos = {
        track.selected_video_id for track in tracks if track.selected_video_id
    }

    def visible(track) -> bool:
        items = by_track.get(track.source_row_id, [])
        if filter_name == "all":
            return True
        if filter_name == "approved":
            return track.match_status == "approved"
        if filter_name == "unresolved":
            return track.match_status in {"unresolved", "review-needed", "failed"}
        if filter_name == "ambiguous":
            return len(items) > 1 and abs(items[0]["score"] - items[1]["score"]) < 5
        if filter_name == "low confidence":
            return not items or items[0]["score"] < config.matching.review_threshold
        if filter_name == "duration mismatch":
            return any(item["review_reasons"] for item in items)
        if filter_name == "duplicates":
            return bool(track.selected_video_id and sum(
                other.selected_video_id == track.selected_video_id for other in tracks
            ) > 1)
        return True

    filtered = [track for track in tracks if visible(track)]
    st.sidebar.write(f"{len(filtered)} tracks")
    if not filtered:
        st.info("No tracks match this filter.")
        return
    index = st.number_input("Track", 1, len(filtered), 1) - 1
    track = filtered[int(index)]
    st.subheader(f"{track.title} — {track.artist}")
    st.write({
        "album": track.album, "duration": track.duration_seconds,
        "language": track.language, "year": track.year, "status": track.match_status,
    })

    st.info("Generic YouTube search is disabled. Existing decisions are preserved.")
    source_url = st.text_input("Different authorized exact source URL")
    if st.button("Add exact URL", use_container_width=True, disabled=not source_url):
        try:
            item = scored_candidates(track, [_manual_candidate(source_url, "exact manual URL")], config)
            db.save_candidates(track.source_row_id, item)
            st.success("Source URL added")
            st.rerun()
        except Exception as exc:
            st.error(str(exc))

    note = st.text_input("Decision note (required for an intentional duplicate)")
    for item in by_track.get(track.source_row_id, []):
        with st.container(border=True):
            left, right = st.columns([1, 3])
            if item["thumbnail_url"]:
                left.image(item["thumbnail_url"], width=240)
            right.markdown(f"#### {item['title']}")
            right.write(f"{item['channel']} · {item['duration_seconds']}s · score {item['score']}")
            right.write(item["score_breakdown"])
            if item["rejection_reasons"]:
                right.error("; ".join(item["rejection_reasons"]))
            if item["review_reasons"]:
                right.warning("; ".join(item["review_reasons"]))
            right.link_button("Open candidate", item["video_url"])
            approve, reject, skip = right.columns(3)
            if approve.button("Approve", key=f"a-{item['candidate_id']}", use_container_width=True):
                try:
                    db.decide(track.source_row_id, item["candidate_id"], "approved", note)
                    write_duplicate_report(db, workspace)
                    st.rerun()
                except ValueError as exc:
                    st.error(str(exc))
            if reject.button("Reject", key=f"r-{item['candidate_id']}", use_container_width=True):
                db.decide(track.source_row_id, item["candidate_id"], "rejected", note)
                st.rerun()
            if skip.button("Skip", key=f"s-{item['candidate_id']}", use_container_width=True):
                db.decide(track.source_row_id, item["candidate_id"], "skipped", note)
                st.rerun()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workspace", type=Path, required=True)
    args = parser.parse_args()
    run(args.workspace.resolve())


if __name__ == "__main__":
    main()
