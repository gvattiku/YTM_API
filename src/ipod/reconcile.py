"""Desired set versus materialized set (ADR-010).

The desired set is the latest successful library snapshot. The materialized set is
tracks with a ready, validated file. The difference is three queues:

* acquire: in the library, no ready file yet;
* upgrade: ready, but the measured bitrate is below target;
* retire:  tombstoned and still inside the grace period (informational) or
  already retired.

Planning only reads. Acting on a queue stays in the commands that own the rails
(``sync`` for acquire, the upgrade job for upgrade, ``library-sync`` for retire).
"""
from __future__ import annotations

from typing import Any

from .library_state import LibraryState
from .quality import bucket


def build_plan(state: LibraryState, target_kbps: int) -> dict[str, Any]:
    present = state.library_present_ids()
    ready = {t["video_id"] for t in state.ready_tracks()}
    latest = {r["video_id"]: r for r in state.latest_acquisitions()}

    acquire = sorted(present - ready)
    upgrade = sorted(
        v for v in ready & present
        if v in latest and bucket(int(latest[v]["bitrate_kbps"]), target_kbps) != "at-target"
    )
    unmeasured = sorted((ready & present) - set(latest))
    tombstoned = sorted(
        row["video_id"]
        for row in state.connection.execute(
            "SELECT video_id FROM library_snapshot WHERE present=1 AND absent_runs > 0"
        )
    )
    retired = sorted(
        row["video_id"]
        for row in state.connection.execute("SELECT video_id FROM library_removals")
    )
    return {
        "target_kbps": target_kbps,
        "desired": len(present),
        "materialized": len(ready & present),
        "acquire": acquire,
        "upgrade": upgrade,
        "unmeasured": unmeasured,
        "awaiting_retirement": tombstoned,
        "retired": retired,
    }


def render_plan(plan: dict[str, Any]) -> str:
    lines = [
        f"Library {plan['desired']} songs; {plan['materialized']} have a ready file.",
        f"  acquire              {len(plan['acquire'])}",
        f"  upgrade (< {plan['target_kbps']} kbps)  {len(plan['upgrade'])}",
        f"  unmeasured           {len(plan['unmeasured'])}  (run: ipod quality-report --scan)",
        f"  awaiting retirement  {len(plan['awaiting_retirement'])}  (inside the grace period)",
        f"  retired              {len(plan['retired'])}",
    ]
    return "\n".join(lines)
