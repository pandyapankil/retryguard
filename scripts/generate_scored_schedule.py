#!/usr/bin/env python3
"""Generate the frozen 160-episode scored schedule for Phase 4.

The schedule and seeds are generated deterministically before any Flagsmith
experiment or identity assignment exists, ensuring profile and arrival traces
are completely independent of arm assignment.
"""

from __future__ import annotations

import hashlib
import json
import sys
from dataclasses import asdict
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from policies import PolicyConfig
from upstream_service import DEFAULT_PROFILES

OUT_PATH = ROOT_DIR / "protocol" / "scored_schedule.json"

PROTOCOL_VERSION = "1.0.0"
OFFERED_JOBS = 50
ARRIVAL_WINDOW_S = 2.0
EPISODES_PER_PROFILE = 80  # 80 transient_brownout + 80 sustained_degradation = 160 total


def build_schedule() -> dict:
    episodes = []
    # Strictly interleaved balanced blocks (Profile A, Profile B) so temporal order
    # cannot confound profile comparisons, independent of Flagsmith 50/50 split.
    for i in range(EPISODES_PER_PROFILE):
        seq_a = 2 * i + 1
        episodes.append(
            {
                "seq": seq_a,
                "episode_id": f"rg_scored_{seq_a:03d}",
                "profile": "transient_brownout",
                "trace_seed": 10001 + i,
                "offered_jobs": OFFERED_JOBS,
                "arrival_window_s": ARRIVAL_WINDOW_S,
            }
        )
        seq_b = 2 * i + 2
        episodes.append(
            {
                "seq": seq_b,
                "episode_id": f"rg_scored_{seq_b:03d}",
                "profile": "sustained_degradation",
                "trace_seed": 20001 + i,
                "offered_jobs": OFFERED_JOBS,
                "arrival_window_s": ARRIVAL_WINDOW_S,
            }
        )

    payload = {
        "protocol_version": PROTOCOL_VERSION,
        "total_episodes": len(episodes),
        "profile_counts": {
            "transient_brownout": EPISODES_PER_PROFILE,
            "sustained_degradation": EPISODES_PER_PROFILE,
        },
        "offered_jobs_per_episode": OFFERED_JOBS,
        "arrival_window_s": ARRIVAL_WINDOW_S,
        "policy_config": asdict(PolicyConfig()),
        "upstream_profiles": {name: asdict(spec) for name, spec in DEFAULT_PROFILES.items()},
        "flagsmith_config": {
            "environment": "Production",
            "flag_name": "retry_policy",
            "control_value": "full_jitter",
            "treatment_value": "full_jitter_retry_budget",
            "treatment_variant_key": "retry_budget",
            "enrollment_percent": 100,
            "split": "50/50",
            "primary_metric": {"name": "on_time_completion_fraction", "type": "mean", "direction": "increase"},
            "guardrail_metric": {"name": "upstream_requests_per_job", "type": "mean", "direction": "should_not_increase"},
        },
        "decision_thresholds": {
            "min_identities_per_arm": 50,
            "srm_alpha": 0.001,
            "primary_min_diff_on_time": 0.02,
            "primary_min_ci95_low": 0.0,
            "primary_min_chance_to_win": 0.95,
            "guardrail_max_diff_req_per_job": 0.05,
            "guardrail_max_ci95_high": 0.10,
        },
        "episodes": episodes,
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    payload["schedule_sha256"] = hashlib.sha256(canonical).hexdigest()
    return payload


def main() -> int:
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    payload = build_schedule()
    OUT_PATH.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {
                "wrote": str(OUT_PATH.relative_to(ROOT_DIR)),
                "total_episodes": payload["total_episodes"],
                "profile_counts": payload["profile_counts"],
                "schedule_sha256": payload["schedule_sha256"],
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
