#!/usr/bin/env python3
"""Reusable Flagsmith SDK smoke & Phase 1 disposable canary command.

Always uses Development environment (or explicit FLAGSMITH_DEV_ENV_KEY / FLAGSMITH_ENV_KEY),
never prints secret environment keys, and flushes/closes the SDK event processor before exit.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import uuid
from collections import defaultdict
from pathlib import Path

from flagsmith import EventProcessorConfig, Flagsmith
from flagsmith.models import Flag

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_ENV_FILE = ROOT_DIR / "flagsmith" / "flagsmith.env"
DEFAULT_OUT = ROOT_DIR / "evidence" / "canary_phase1_local.json"


def load_env_file_if_needed(env_file: Path) -> None:
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        if "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def build_client() -> Flagsmith:
    env_key = os.environ.get("FLAGSMITH_ENV_KEY") or os.environ.get("FLAGSMITH_DEV_ENV_KEY")
    if not env_key:
        raise RuntimeError(
            "Missing FLAGSMITH_ENV_KEY or FLAGSMITH_DEV_ENV_KEY. "
            "Source flagsmith/flagsmith.env or export FLAGSMITH_ENV_KEY."
        )
    api_base = os.environ.get("FLAGSMITH_API_URL", "http://localhost:8000").rstrip("/")
    events_url = os.environ.get("FLAGSMITH_EVENTS_URL", f"{api_base}/api/")
    if not events_url.endswith("/"):
        events_url += "/"
    return Flagsmith(
        environment_key=env_key,
        api_url=f"{api_base}/api/v1/",
        enable_events=True,
        event_processor_config=EventProcessorConfig(
            events_api_url=events_url,
            max_buffer_items=200,
            flush_interval_seconds=2.0,
        ),
    )


def deterministic_score(variant_key: str, index: int) -> float:
    """Known terminal numeric values per arm for exact local-vs-native mean reconciliation."""
    if variant_key == "treatment":
        return round(0.75 + (index % 5) * 0.05, 4)
    return round(0.45 + (index % 5) * 0.05, 4)


def run_smoke(flag_name: str, count: int) -> int:
    run_id = uuid.uuid4().hex[:8]
    client = build_client()
    counts: dict[str, int] = defaultdict(int)
    try:
        for i in range(1, count + 1):
            ident = f"smoke_{run_id}_{i:03d}"
            flag = client.get_experiment_flag(flag_name, identifier=ident)
            variant = flag.variant if isinstance(flag, Flag) else None
            counts[f"{flag.value} (variant={variant})"] += 1
        client.flush_events()
    finally:
        client.close(timeout_seconds=15.0)
    print(json.dumps({"mode": "smoke", "flag": flag_name, "count": count, "observed": dict(counts)}, indent=2))
    return 0


def run_canary_full(
    flag_name: str,
    metric_event: str,
    initial_count: int,
    batch_count: int,
    out_path: Path,
) -> int:
    run_id = uuid.uuid4().hex[:8]
    client = build_client()
    records: list[dict] = []
    repeat_info: dict = {}

    try:
        # Step 1: initial 10 fresh IDs to test transport and both arms
        for i in range(1, initial_count + 1):
            ident = f"canary_{run_id}_{i:04d}"
            flag = client.get_experiment_flag(flag_name, identifier=ident)
            if not isinstance(flag, Flag) or not flag.experiment or not flag.experiment.in_experiment:
                raise RuntimeError(
                    f"Identity {ident} not enrolled in running experiment for {flag_name}: {flag!r}"
                )
            variant_key = flag.variant or "unknown"
            score = deterministic_score(variant_key, i)
            client.track_event(metric_event, identifier=ident, value=score)
            records.append(
                {
                    "phase": "initial_10",
                    "identifier": ident,
                    "value": flag.value,
                    "variant": variant_key,
                    "experiment_id": flag.experiment.id,
                    "score": score,
                }
            )

        # Deliberately repeat one same-arm evaluation with the same ID (no second metric event)
        first_rec = records[0]
        repeat_flag = client.get_experiment_flag(flag_name, identifier=first_rec["identifier"])
        repeat_variant = repeat_flag.variant if isinstance(repeat_flag, Flag) else None
        repeat_info = {
            "identifier": first_rec["identifier"],
            "initial_variant": first_rec["variant"],
            "repeat_variant": repeat_variant,
            "initial_value": first_rec["value"],
            "repeat_value": repeat_flag.value,
            "same_arm_confirmed": (repeat_variant == first_rec["variant"] and repeat_flag.value == first_rec["value"]),
        }
        client.flush_events()

        initial_arms = sorted({r["variant"] for r in records})
        print(
            json.dumps(
                {
                    "step": "initial_transport",
                    "sent_unique_ids": len(records),
                    "arms_observed": initial_arms,
                    "repeat_check": repeat_info,
                },
                indent=2,
            )
        )

        # Step 2: remaining fresh IDs in the same experiment so each arm clears >= 50 identities
        total_target = initial_count + batch_count
        for i in range(initial_count + 1, total_target + 1):
            ident = f"canary_{run_id}_{i:04d}"
            flag = client.get_experiment_flag(flag_name, identifier=ident)
            if not isinstance(flag, Flag) or not flag.experiment or not flag.experiment.in_experiment:
                raise RuntimeError(
                    f"Identity {ident} not enrolled in running experiment for {flag_name}: {flag!r}"
                )
            variant_key = flag.variant or "unknown"
            score = deterministic_score(variant_key, i)
            client.track_event(metric_event, identifier=ident, value=score)
            records.append(
                {
                    "phase": "batch",
                    "identifier": ident,
                    "value": flag.value,
                    "variant": variant_key,
                    "experiment_id": flag.experiment.id,
                    "score": score,
                }
            )

        client.flush_events()
    finally:
        client.close(timeout_seconds=20.0)

    by_variant: dict[str, list[float]] = defaultdict(list)
    for r in records:
        by_variant[r["variant"]].append(r["score"])

    summary = {
        "run_id": run_id,
        "flag_name": flag_name,
        "metric_event": metric_event,
        "total_unique_identities": len(records),
        "repeat_evaluation_check": repeat_info,
        "arms": {
            variant: {
                "count": len(scores),
                "mean": round(statistics.mean(scores), 6),
                "sum": round(sum(scores), 6),
            }
            for variant, scores in sorted(by_variant.items())
        },
        "records": records,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    # Print summary without huge records list
    printable = {k: v for k, v in summary.items() if k != "records"}
    printable["saved_to"] = str(out_path.relative_to(ROOT_DIR))
    print(json.dumps(printable, indent=2))
    return 0


def run_post_rollout(flag_name: str, expected_value: str, count: int) -> int:
    run_id = uuid.uuid4().hex[:8]
    client = build_client()
    results = []
    try:
        for i in range(1, count + 1):
            ident = f"post_canary_{run_id}_{i:03d}"
            flag = client.get_experiment_flag(flag_name, identifier=ident)
            in_exp = bool(flag.experiment and flag.experiment.in_experiment) if isinstance(flag, Flag) else False
            results.append(
                {
                    "identifier": ident,
                    "enabled": flag.enabled,
                    "value": flag.value,
                    "variant": flag.variant if isinstance(flag, Flag) else None,
                    "in_experiment": in_exp,
                }
            )
    finally:
        client.close(timeout_seconds=10.0)

    all_match = all(r["value"] == expected_value and not r["in_experiment"] for r in results)
    print(
        json.dumps(
            {
                "mode": "post-rollout",
                "flag_name": flag_name,
                "expected_value": expected_value,
                "evaluated": len(results),
                "all_matched_expected_post_completion": all_match,
                "sample": results[:5],
            },
            indent=2,
        )
    )
    return 0 if all_match else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="RetryGuard Flagsmith SDK canary / smoke runner")
    parser.add_argument(
        "--mode",
        choices=("smoke", "canary-full", "post-rollout"),
        default="smoke",
    )
    parser.add_argument("--flag", default="canary_policy")
    parser.add_argument("--metric", default="canary_score")
    parser.add_argument("--initial-count", type=int, default=10)
    parser.add_argument("--batch-count", type=int, default=140)
    parser.add_argument("--expected-value", default="canary_treatment")
    parser.add_argument("--post-count", type=int, default=10)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()

    load_env_file_if_needed(DEFAULT_ENV_FILE)

    if args.mode == "smoke":
        return run_smoke(args.flag, args.initial_count)
    if args.mode == "canary-full":
        return run_canary_full(args.flag, args.metric, args.initial_count, args.batch_count, args.out)
    return run_post_rollout(args.flag, args.expected_value, args.post_count)


if __name__ == "__main__":
    sys.exit(main())
