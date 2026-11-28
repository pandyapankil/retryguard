#!/usr/bin/env python3
"""Phase 3 non-scored local pilot runner and variability estimator.

Never touches Flagsmith Production or emits scored experiment events.
Starts/connects to local upstream (:8011) and runs:
- healthy baseline sanity check
- transient_brownout pilot episodes
- sustained_degradation pilot episodes
Verifies episode integrity, drain barriers, timing drift, and episode-level SD.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import sys
from collections import defaultdict
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from integrity import check_run_integrity_from_db
from policies import POLICY_FULL_JITTER, POLICY_RETRY_BUDGET, PolicyConfig
from runner import run_episode

PILOT_DB = ROOT_DIR / "data" / "pilot" / "pilot.db"
PILOT_CSV = ROOT_DIR / "data" / "pilot" / "csv"
PILOT_SUMMARY_OUT = ROOT_DIR / "evidence" / "pilot_phase3_summary.json"


async def execute_pilot(
    *,
    upstream_url: str,
    offered_jobs: int,
    arrival_window_s: float,
    healthy_per_arm: int,
    impairment_per_arm: int,
) -> dict:
    if PILOT_DB.exists():
        PILOT_DB.unlink()

    schedule: list[tuple[str, str, int, str]] = []
    idx = 0
    for i in range(healthy_per_arm):
        seed = 9000 + i
        for arm in (POLICY_FULL_JITTER, POLICY_RETRY_BUDGET):
            idx += 1
            schedule.append((f"pilot_healthy_{idx:03d}_{arm[:4]}", "healthy", seed, arm))

    for profile, base_seed in (("transient_brownout", 9100), ("sustained_degradation", 9200)):
        for i in range(impairment_per_arm):
            seed = base_seed + i
            for arm in (POLICY_FULL_JITTER, POLICY_RETRY_BUDGET):
                idx += 1
                schedule.append((f"pilot_{profile[:5]}_{idx:03d}_{arm[:4]}", profile, seed, arm))

    cfg = PolicyConfig()
    summaries = []
    for ep_id, profile, seed, arm in schedule:
        res = await run_episode(
            upstream_url=upstream_url,
            episode_id=ep_id,
            run_id="phase3_pilot",
            run_mode="pilot_non_scored",
            profile=profile,
            trace_seed=seed,
            offered_jobs=offered_jobs,
            arrival_window_s=arrival_window_s,
            policy_source="explicit",
            explicit_policy=arm,
            policy_config=cfg,
            db_path=PILOT_DB,
            csv_dir=PILOT_CSV,
            notes="PHASE3_PILOT_NON_SCORED",
        )
        summaries.append(res["summary"])

    audit = check_run_integrity_from_db(
        PILOT_DB,
        expected_episode_ids=[row[0] for row in schedule],
        expect_non_scored=True,
    )

    grouped: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for s in summaries:
        grouped[(s["profile"], s["assigned_policy"])].append(s)

    stats_by_group = {}
    for (profile, arm), rows in sorted(grouped.items()):
        on_time_vals = [r["on_time_completion_fraction"] for r in rows]
        load_vals = [r["upstream_requests_per_job"] for r in rows]
        rej_vals = [r["upstream_rejected_503"] for r in rows]
        dur_vals = [r["duration_ms"] for r in rows]
        stats_by_group[f"{profile}__{arm}"] = {
            "episodes": len(rows),
            "on_time_mean": round(statistics.mean(on_time_vals), 4),
            "on_time_sd": round(statistics.stdev(on_time_vals), 4) if len(rows) > 1 else 0.0,
            "on_time_min": round(min(on_time_vals), 4),
            "on_time_max": round(max(on_time_vals), 4),
            "upstream_req_per_job_mean": round(statistics.mean(load_vals), 4),
            "upstream_req_per_job_sd": round(statistics.stdev(load_vals), 4) if len(rows) > 1 else 0.0,
            "rejected_503_mean": round(statistics.mean(rej_vals), 2),
            "duration_ms_mean": round(statistics.mean(dur_vals), 1),
            "max_drift_ms": round(max(r["max_dispatch_drift_ms"] for r in rows), 3),
        }

    # Overall impairment pooled SD (Profile A + Profile B) for sample size planning
    imp_by_arm = {
        arm: [s for s in summaries if s["profile"] != "healthy" and s["assigned_policy"] == arm]
        for arm in (POLICY_FULL_JITTER, POLICY_RETRY_BUDGET)
    }
    impairment_summary = {}
    for arm, rows in imp_by_arm.items():
        on_time_vals = [r["on_time_completion_fraction"] for r in rows]
        load_vals = [r["upstream_requests_per_job"] for r in rows]
        impairment_summary[arm] = {
            "episodes": len(rows),
            "on_time_mean": round(statistics.mean(on_time_vals), 4),
            "on_time_sd": round(statistics.stdev(on_time_vals), 4) if len(rows) > 1 else 0.0,
            "upstream_req_per_job_mean": round(statistics.mean(load_vals), 4),
            "upstream_req_per_job_sd": round(statistics.stdev(load_vals), 4) if len(rows) > 1 else 0.0,
        }

    report = {
        "run_mode": "pilot_non_scored",
        "scored_events_emitted": 0,
        "offered_jobs_per_episode": offered_jobs,
        "arrival_window_s": arrival_window_s,
        "total_episodes": len(summaries),
        "integrity_audit": audit,
        "groups": stats_by_group,
        "impairment_pooled": impairment_summary,
    }
    PILOT_SUMMARY_OUT.parent.mkdir(parents=True, exist_ok=True)
    PILOT_SUMMARY_OUT.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Phase 3 non-scored RetryGuard pilot")
    parser.add_argument("--upstream-url", default=os.environ.get("RETRYGUARD_UPSTREAM_URL", "http://127.0.0.1:8011"))
    parser.add_argument("--offered-jobs", type=int, default=50)
    parser.add_argument("--arrival-window-s", type=float, default=2.0)
    parser.add_argument("--healthy-per-arm", type=int, default=3)
    parser.add_argument("--impairment-per-arm", type=int, default=6)
    args = parser.parse_args()

    out = asyncio.run(
        execute_pilot(
            upstream_url=args.upstream_url,
            offered_jobs=args.offered_jobs,
            arrival_window_s=args.arrival_window_s,
            healthy_per_arm=args.healthy_per_arm,
            impairment_per_arm=args.impairment_per_arm,
        )
    )
    print(json.dumps(out, indent=2))
    return 0 if out["integrity_audit"]["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
