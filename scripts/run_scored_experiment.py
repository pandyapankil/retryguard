#!/usr/bin/env python3
"""Phase 4 scored experiment runner executing the frozen 160-episode schedule.

Strictly enforces EXPERIMENT_PROTOCOL.md:
- Verifies frozen protocol files match Phase 3 git revision (or records exact dirty check)
- Evaluates retry_policy once per episode_id in Production before timed traffic
- Emits exactly one numeric value per metric per episode_id after exposure & drain
- Persists every episode, job, attempt, and Flagsmith assignment to SQLite & CSV
- Never cherry-picks, switches profiles, or extends past 160 episodes
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from flagsmith import EventProcessorConfig, Flagsmith
from flagsmith.models import Flag

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from integrity import check_run_integrity_from_db
from policies import PolicyConfig, normalize_policy
from runner import PolicyResolution, load_env_file_if_present, run_episode
from storage import export_csvs

PROTOCOL_PATH = ROOT_DIR / "protocol" / "scored_schedule.json"
META_PATH = ROOT_DIR / "evidence" / "scored_experiment_meta.json"
DB_PATH = ROOT_DIR / "evidence" / "scored_data" / "retryguard_scored.db"
CSV_DIR = ROOT_DIR / "evidence" / "scored_data"
RECEIPT_OUT = ROOT_DIR / "evidence" / "scored_run_receipt.json"

FROZEN_REV = "2f16027439d8b758b3ffdd4a4627f1eb6b87321c"
FROZEN_FILES = [
    "EXPERIMENT_PROTOCOL.md",
    "protocol/scored_schedule.json",
    "policies.py",
    "upstream_service.py",
]


def verify_frozen_inputs(protocol: dict) -> str:
    body_without_hash = {k: v for k, v in protocol.items() if k != "schedule_sha256"}
    canonical = json.dumps(body_without_hash, sort_keys=True, separators=(",", ":")).encode("utf-8")
    actual_sha = hashlib.sha256(canonical).hexdigest()
    if actual_sha != protocol.get("schedule_sha256"):
        raise RuntimeError(
            f"Schedule checksum mismatch: expected {protocol.get('schedule_sha256')}, got {actual_sha}"
        )

    diff_check = subprocess.run(
        ["git", "diff", "--quiet", FROZEN_REV, "--", *FROZEN_FILES],
        cwd=ROOT_DIR,
    )
    if diff_check.returncode != 0:
        raise RuntimeError(f"Frozen protocol files modified relative to {FROZEN_REV}!")
    return actual_sha


def get_existing_episodes(db_path: Path) -> dict[str, int]:
    if not db_path.exists():
        return {}
    with sqlite3.connect(db_path) as conn:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(episodes)").fetchall()}
        if not cols:
            return {}
        return {
            r[0]: int(r[1])
            for r in conn.execute("SELECT episode_id, scored_event_emitted FROM episodes").fetchall()
        }


def mark_scored_emitted(db_path: Path, episode_id: str) -> None:
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE episodes SET scored_event_emitted = 1 WHERE episode_id = ?",
            (episode_id,),
        )
        conn.commit()


async def run_scored_schedule(upstream_url: str) -> dict:
    load_env_file_if_present(ROOT_DIR / "flagsmith" / "flagsmith.env")
    prod_key = os.environ.get("FLAGSMITH_PROD_ENV_KEY")
    if not prod_key:
        raise RuntimeError("Missing FLAGSMITH_PROD_ENV_KEY")

    protocol = json.loads(PROTOCOL_PATH.read_text(encoding="utf-8"))
    schedule_sha = verify_frozen_inputs(protocol)
    meta = json.loads(META_PATH.read_text(encoding="utf-8"))
    expected_exp_id = int(meta["experiment"]["id"])

    cfg = PolicyConfig(**{
        **protocol["policy_config"],
        "retryable_statuses": tuple(protocol["policy_config"]["retryable_statuses"]),
    })

    api_base = os.environ.get("FLAGSMITH_API_URL", "http://localhost:8000").rstrip("/")
    events_url = os.environ.get("FLAGSMITH_EVENTS_URL", f"{api_base}/api/")
    if not events_url.endswith("/"):
        events_url += "/"

    fs = Flagsmith(
        environment_key=prod_key,
        api_url=f"{api_base}/api/v1/",
        enable_events=True,
        event_processor_config=EventProcessorConfig(
            events_api_url=events_url,
            max_buffer_items=600,
            flush_interval_seconds=2.0,
        ),
    )

    existing = get_existing_episodes(DB_PATH)
    episodes = protocol["episodes"]
    started_utc = datetime.now(timezone.utc).isoformat()
    t_run_start = time.monotonic()
    arm_counts: Counter[str] = Counter()
    drift_warnings = 0

    try:
        for idx, ep in enumerate(episodes, start=1):
            ep_id = ep["episode_id"]
            if ep_id in existing:
                if existing[ep_id] == 1:
                    continue
                raise RuntimeError(
                    f"Episode {ep_id} exists locally with scored_event_emitted=0; inspect before resuming."
                )

            flag = fs.get_experiment_flag("retry_policy", identifier=ep_id)
            if not isinstance(flag, Flag) or not flag.experiment or not flag.experiment.in_experiment:
                raise RuntimeError(f"Episode {ep_id} not enrolled in active experiment: {flag!r}")
            if flag.experiment.id != expected_exp_id:
                raise RuntimeError(f"Episode {ep_id} hit unexpected experiment id={flag.experiment.id} != {expected_exp_id}")

            raw_val = str(flag.value)
            variant = str(flag.variant)
            if raw_val not in ("full_jitter", "full_jitter_retry_budget") or variant not in ("control", "retry_budget"):
                raise RuntimeError(f"Unexpected Flagsmith assignment for {ep_id}: value={raw_val!r}, variant={variant!r}")

            resolution = PolicyResolution(
                policy_source="flagsmith_prod",
                assigned_policy=normalize_policy(raw_val),
                flagsmith_variant=variant,
                scored_event_emitted=False,
                flagsmith_raw_value=raw_val,
                flagsmith_in_experiment=True,
            )

            res = await run_episode(
                upstream_url=upstream_url,
                episode_id=ep_id,
                run_id=f"scored_exp_{expected_exp_id}",
                run_mode="scored_experiment",
                profile=ep["profile"],
                trace_seed=ep["trace_seed"],
                offered_jobs=ep["offered_jobs"],
                arrival_window_s=ep["arrival_window_s"],
                policy_config=cfg,
                db_path=DB_PATH,
                csv_dir=None,  # Export full CSVs cleanly after all 160 episodes complete
                notes=f"SCORED_EXP_{expected_exp_id}_SEQ_{ep['seq']:03d}",
                policy_resolution_override=resolution,
            )
            summary = res["summary"]
            if summary["max_dispatch_drift_ms"] > 100.0 or summary["mean_dispatch_drift_ms"] > 15.0:
                drift_warnings += 1
            if summary["client_pool_or_connect_errors"] > 0:
                raise RuntimeError(f"Client pool/connect error detected on {ep_id}: {summary}")

            # Track both metrics strictly AFTER exposure & verified drain using identical episode_id
            fs.track_event("on_time_completion_fraction", identifier=ep_id, value=summary["on_time_completion_fraction"])
            fs.track_event("upstream_requests_per_job", identifier=ep_id, value=summary["upstream_requests_per_job"])
            mark_scored_emitted(DB_PATH, ep_id)
            arm_counts[variant] += 1

            if idx % 20 == 0 or idx == len(episodes):
                fs.flush_events()
                elapsed = time.monotonic() - t_run_start
                print(
                    f"[{idx:03d}/{len(episodes)}] elapsed={elapsed:.1f}s arms={dict(arm_counts)} "
                    f"last={ep_id} ({ep['profile']}, {variant}, on_time={summary['on_time_completion_fraction']}, "
                    f"req/job={summary['upstream_requests_per_job']})",
                    flush=True,
                )

        fs.flush_events()
    finally:
        fs.close(timeout_seconds=30.0)

    csv_paths = export_csvs(DB_PATH, CSV_DIR)
    audit = check_run_integrity_from_db(
        DB_PATH,
        expected_episode_ids=[e["episode_id"] for e in episodes],
        expect_non_scored=False,
    )

    receipt = {
        "frozen_protocol_git_rev": FROZEN_REV,
        "schedule_sha256": schedule_sha,
        "experiment_id": expected_exp_id,
        "started_utc": started_utc,
        "finished_utc": datetime.now(timezone.utc).isoformat(),
        "wall_seconds": round(time.monotonic() - t_run_start, 2),
        "total_scheduled": len(episodes),
        "observed_arm_counts": dict(arm_counts),
        "drift_warnings": drift_warnings,
        "integrity_audit": audit,
        "csv_exports": {k: str(v.relative_to(ROOT_DIR)) for k, v in csv_paths.items()},
    }
    RECEIPT_OUT.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    return receipt


def main() -> int:
    parser = argparse.ArgumentParser(description="Execute Phase 4 scored Flagsmith experiment schedule")
    parser.add_argument("--upstream-url", default=os.environ.get("RETRYGUARD_UPSTREAM_URL", "http://127.0.0.1:8011"))
    args = parser.parse_args()

    receipt = asyncio.run(run_scored_schedule(args.upstream_url))
    print(json.dumps(receipt, indent=2))
    return 0 if receipt["integrity_audit"]["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
