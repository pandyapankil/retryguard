"""RetryGuard deterministic open-loop episode runner.

Key guarantees:
- Policy resolution happens once per episode before timed traffic begins.
- Arrivals follow a deterministic pre-generated trace; each job's monotonic
  deadline starts at its scheduled arrival time.
- Client measurements are buffered in memory; Flagsmith SDK calls and SQLite/CSV
  disk writes happen strictly outside the timed request loop.
- Each episode verifies upstream drain (active_requests == 0 and queued_requests == 0)
  via /metrics/drain before reading /metrics/ingress or starting the next episode.
- Diagnostic overrides never emit scored Flagsmith events.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import statistics
import sys
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from policies import (
    POLICY_FULL_JITTER,
    POLICY_RETRY_BUDGET,
    AttemptRecord,
    JobRecord,
    PolicyConfig,
    SharedRetryBudget,
    execute_job_with_policy,
    normalize_policy,
)
from storage import export_csvs, save_episode_bundle

DEFAULT_UPSTREAM_URL = os.environ.get("RETRYGUARD_UPSTREAM_URL", "http://127.0.0.1:8011")
DEFAULT_DB_PATH = Path("data/phase2_dev/retryguard.db")
DEFAULT_CSV_DIR = Path("data/phase2_dev/csv")


@dataclass(frozen=True)
class ArrivalEvent:
    job_index: int
    job_id: str
    scheduled_offset_s: float


@dataclass(frozen=True)
class PolicyResolution:
    policy_source: str
    assigned_policy: str
    flagsmith_variant: str | None
    scored_event_emitted: bool
    flagsmith_raw_value: str | None = None
    flagsmith_in_experiment: bool | None = None
    flag_eval_ms: float | None = None


def generate_arrival_trace(
    *,
    seed: int,
    offered_jobs: int,
    arrival_window_s: float,
) -> list[ArrivalEvent]:
    """Generate a deterministic, sorted open-loop arrival schedule.

    Uses stratified jittered slots over [0, arrival_window_s) so arrivals are
    repeatable across arms while still creating realistic micro-burstiness.
    """
    if offered_jobs <= 0:
        raise ValueError("offered_jobs must be positive")
    if arrival_window_s <= 0.0:
        raise ValueError("arrival_window_s must be positive")

    rng = random.Random(seed)
    slot_width = arrival_window_s / offered_jobs
    raw_offsets: list[float] = []
    for idx in range(offered_jobs):
        # Jitter inside [idx * slot_width, (idx + 1) * slot_width)
        offset = (idx + rng.random()) * slot_width
        raw_offsets.append(offset)
    raw_offsets.sort()

    return [
        ArrivalEvent(
            job_index=idx,
            job_id=f"j{idx:04d}",
            scheduled_offset_s=round(offset, 6),
        )
        for idx, offset in enumerate(raw_offsets)
    ]


def load_env_file_if_present(env_path: Path = Path("flagsmith/flagsmith.env")) -> None:
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        if "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def resolve_episode_policy(
    *,
    episode_id: str,
    policy_source: str = "explicit",
    explicit_policy: str = POLICY_FULL_JITTER,
    flag_name: str = "retry_policy",
    allow_scored_production: bool = False,
) -> PolicyResolution:
    """Resolve the episode policy strictly before timed traffic starts."""
    if policy_source in ("explicit", "diagnostic_replay"):
        return PolicyResolution(
            policy_source=policy_source,
            assigned_policy=normalize_policy(explicit_policy),
            flagsmith_variant=None,
            scored_event_emitted=False,
        )

    if policy_source == "flagsmith_prod" and not allow_scored_production:
        raise PermissionError(
            "Refusing to evaluate/emit scored Production Flagsmith policy without allow_scored_production=True"
        )

    if policy_source not in ("flagsmith_dev", "flagsmith_prod", "flagsmith_prod_eval"):
        raise ValueError(f"Unknown policy_source: {policy_source!r}")

    load_env_file_if_present()
    env_var = "FLAGSMITH_DEV_ENV_KEY" if policy_source == "flagsmith_dev" else "FLAGSMITH_PROD_ENV_KEY"
    env_key = os.environ.get(env_var)
    if not env_key:
        raise RuntimeError(f"Missing {env_var} for policy_source={policy_source}")

    from flagsmith import Flagsmith

    api_base = os.environ.get("FLAGSMITH_API_URL", "http://localhost:8000").rstrip("/")
    # Evaluation-only client (enable_events=False) — never emits exposures or metric events
    client = Flagsmith(
        environment_key=env_key,
        api_url=f"{api_base}/api/v1/",
        enable_events=False,
    )
    try:
        t0 = time.monotonic()
        flags = client.get_identity_flags(identifier=episode_id)
        flag = flags.get_flag(flag_name)
        eval_ms = (time.monotonic() - t0) * 1000.0
        raw_value = str(flag.value)
        variant = getattr(flag, "variant", None)
        exp_obj = getattr(flag, "experiment", None)
        in_exp = bool(exp_obj and getattr(exp_obj, "in_experiment", False))
        canonical = normalize_policy(raw_value)
        return PolicyResolution(
            policy_source=policy_source,
            assigned_policy=canonical,
            flagsmith_variant=variant,
            scored_event_emitted=False,
            flagsmith_raw_value=raw_value,
            flagsmith_in_experiment=in_exp,
            flag_eval_ms=round(eval_ms, 3),
        )
    finally:
        client.close(timeout_seconds=5.0)


def build_timeline_buckets(
    *,
    duration_ms: float,
    bucket_ms: float,
    upstream_records: list[dict[str, Any]],
    jobs: list[JobRecord],
    upstream_spec: dict[str, Any],
) -> list[dict[str, Any]]:
    """Aggregate upstream ingress and cumulative on-time completions into shared time buckets."""
    total_ms = max(duration_ms, bucket_ms)
    n_buckets = max(1, int(total_ms // bucket_ms) + 1)

    base_conc = int(upstream_spec.get("base_concurrency", 6))
    fault_start_ms = float(upstream_spec.get("fault_start_s", 0.0)) * 1000.0
    fault_end_ms = fault_start_ms + float(upstream_spec.get("fault_duration_s", 0.0)) * 1000.0
    fault_conc = int(upstream_spec.get("fault_concurrency", base_conc))

    buckets: list[dict[str, Any]] = []
    for idx in range(n_buckets):
        start_ms = idx * bucket_ms
        mid_ms = start_ms + 0.5 * bucket_ms
        in_fault = fault_end_ms > fault_start_ms and fault_start_ms <= mid_ms < fault_end_ms
        buckets.append(
            {
                "bucket_index": idx,
                "t_start_s": round(start_ms / 1000.0, 3),
                "t_mid_s": round(mid_ms / 1000.0, 3),
                "capacity": fault_conc if in_fault else base_conc,
                "first_attempts": 0,
                "retries": 0,
                "rejected_503": 0,
                "on_time_completions": 0,
                "cumulative_on_time": 0,
            }
        )

    for rec in upstream_records:
        t_ms = float(rec.get("received_at_rel_ms", 0.0))
        b_idx = min(n_buckets - 1, max(0, int(t_ms // bucket_ms)))
        if rec.get("attempt_type") == "first_attempt":
            buckets[b_idx]["first_attempts"] += 1
        else:
            buckets[b_idx]["retries"] += 1
        if rec.get("status_code") == 503:
            buckets[b_idx]["rejected_503"] += 1

    for job in jobs:
        if job.completed_on_time:
            b_idx = min(n_buckets - 1, max(0, int(job.terminal_offset_ms // bucket_ms)))
            buckets[b_idx]["on_time_completions"] += 1

    running = 0
    for b in buckets:
        running += b["on_time_completions"]
        b["cumulative_on_time"] = running

    return buckets


async def _wait_for_upstream_drain(
    client: httpx.AsyncClient,
    upstream_url: str,
    timeout_s: float = 10.0,
    poll_interval_s: float = 0.02,
) -> tuple[bool, float, dict[str, Any]]:
    start_mono = time.monotonic()
    deadline_mono = start_mono + timeout_s
    last_payload: dict[str, Any] = {}
    while True:
        resp = await client.get(f"{upstream_url.rstrip('/')}/metrics/drain", timeout=2.0)
        resp.raise_for_status()
        last_payload = resp.json()
        if bool(last_payload.get("drained")):
            return True, (time.monotonic() - start_mono) * 1000.0, last_payload
        if time.monotonic() >= deadline_mono:
            return False, (time.monotonic() - start_mono) * 1000.0, last_payload
        await asyncio.sleep(poll_interval_s)


async def run_episode(
    *,
    upstream_url: str = DEFAULT_UPSTREAM_URL,
    episode_id: str | None = None,
    run_id: str | None = None,
    run_mode: str = "phase2_dev",
    profile: str = "transient_brownout",
    trace_seed: int = 101,
    offered_jobs: int = 60,
    arrival_window_s: float = 3.0,
    policy_source: str = "explicit",
    explicit_policy: str = POLICY_FULL_JITTER,
    flag_name: str = "retry_policy",
    policy_config: PolicyConfig | None = None,
    budget_tokens_override: int | None = None,
    upstream_overrides: dict[str, Any] | None = None,
    db_path: Path | None = DEFAULT_DB_PATH,
    csv_dir: Path | None = DEFAULT_CSV_DIR,
    bucket_ms: float = 200.0,
    notes: str = "",
    policy_resolution_override: PolicyResolution | None = None,
) -> dict[str, Any]:
    """Execute one isolated real-HTTP episode and verify upstream drain."""
    ep_id = episode_id or f"ep_{uuid.uuid4().hex[:10]}"
    r_id = run_id or f"run_{uuid.uuid4().hex[:8]}"
    cfg = policy_config or PolicyConfig()

    # 1. Resolve policy & generate trace strictly before timed loop
    resolution = policy_resolution_override or resolve_episode_policy(
        episode_id=ep_id,
        policy_source=policy_source,
        explicit_policy=explicit_policy,
        flag_name=flag_name,
    )
    trace = generate_arrival_trace(
        seed=trace_seed,
        offered_jobs=offered_jobs,
        arrival_window_s=arrival_window_s,
    )
    budget = (
        SharedRetryBudget.for_episode(offered_jobs, cfg, override_tokens=budget_tokens_override)
        if resolution.assigned_policy == POLICY_RETRY_BUDGET
        else None
    )

    pool_cap = max(64, offered_jobs * 2)
    limits = httpx.Limits(max_connections=pool_cap, max_keepalive_connections=pool_cap)

    async with httpx.AsyncClient(limits=limits) as client:
        # 2. Verify upstream is drained and configure episode profile
        pre_drain_ok, _, pre_drain = await _wait_for_upstream_drain(client, upstream_url, timeout_s=5.0)
        if not pre_drain_ok:
            raise RuntimeError(f"Upstream not drained before episode {ep_id}: {pre_drain}")

        config_payload: dict[str, Any] = {
            "episode_id": ep_id,
            "profile": profile,
            "force": False,
        }
        if upstream_overrides:
            config_payload.update(upstream_overrides)

        cfg_resp = await client.post(
            f"{upstream_url.rstrip('/')}/episode/configure",
            json=config_payload,
            timeout=5.0,
        )
        cfg_resp.raise_for_status()

        # 3. Timed open-loop request execution (no disk/SDK I/O inside loop)
        episode_origin_mono = time.monotonic()

        async def _run_scheduled_job(ev: ArrivalEvent) -> tuple[JobRecord, list[AttemptRecord]]:
            target_mono = episode_origin_mono + ev.scheduled_offset_s
            wait_s = target_mono - time.monotonic()
            if wait_s > 0.0:
                await asyncio.sleep(wait_s)
            return await execute_job_with_policy(
                client=client,
                upstream_url=upstream_url,
                episode_id=ep_id,
                job_id=ev.job_id,
                job_index=ev.job_index,
                policy=resolution.assigned_policy,
                config=cfg,
                budget=budget,
                episode_origin_mono=episode_origin_mono,
                scheduled_offset_s=ev.scheduled_offset_s,
                trace_seed=trace_seed,
            )

        results = await asyncio.gather(*(_run_scheduled_job(ev) for ev in trace))
        episode_end_mono = time.monotonic()

        # 4. Explicit upstream drain barrier (client completion alone is insufficient)
        drain_verified, drain_wait_ms, drain_payload = await _wait_for_upstream_drain(
            client, upstream_url, timeout_s=10.0
        )
        if not drain_verified:
            raise RuntimeError(f"Upstream failed to drain after episode {ep_id}: {drain_payload}")

        ingress_resp = await client.get(
            f"{upstream_url.rstrip('/')}/metrics/ingress",
            params={"include_records": "true"},
            timeout=5.0,
        )
        ingress_resp.raise_for_status()
        ingress = ingress_resp.json()

        # Clean reset now that drain is verified and telemetry is captured
        reset_resp = await client.post(
            f"{upstream_url.rstrip('/')}/reset",
            json={"force": False},
            timeout=5.0,
        )
        reset_resp.raise_for_status()

    # 5. Aggregate & persist outside timed loop
    jobs: list[JobRecord] = [r[0] for r in results]
    attempts: list[AttemptRecord] = [att for r in results for att in r[1]]
    jobs.sort(key=lambda j: j.job_index)
    attempts.sort(key=lambda a: (a.job_id, a.attempt_number))

    on_time_count = sum(1 for j in jobs if j.completed_on_time)
    failed_count = len(jobs) - on_time_count
    budget_exhausted_jobs = sum(1 for j in jobs if j.outcome == "budget_exhausted")
    drifts = [j.dispatch_drift_ms for j in jobs]
    max_drift_ms = max(drifts) if drifts else 0.0
    mean_drift_ms = statistics.mean(drifts) if drifts else 0.0
    pool_or_conn_errors = sum(
        1
        for a in attempts
        if a.error_kind in ("client_pool_timeout", "client_connect_timeout", "client_connect_error")
    )
    observed_upstream_client = sum(1 for a in attempts if a.observed_upstream)
    duration_ms = max((episode_end_mono - episode_origin_mono) * 1000.0, *(j.terminal_offset_ms for j in jobs))

    upstream_total_ingress = int(ingress["total_ingress"])
    on_time_fraction = on_time_count / offered_jobs
    upstream_reqs_per_job = upstream_total_ingress / offered_jobs

    summary: dict[str, Any] = {
        "episode_id": ep_id,
        "run_id": r_id,
        "run_mode": run_mode,
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "profile": profile,
        "trace_seed": trace_seed,
        "arrival_window_s": arrival_window_s,
        "policy_source": resolution.policy_source,
        "assigned_policy": resolution.assigned_policy,
        "flagsmith_variant": resolution.flagsmith_variant,
        "scored_event_emitted": int(resolution.scored_event_emitted),
        "offered_jobs": offered_jobs,
        "on_time_completions": on_time_count,
        "failed_jobs": failed_count,
        "on_time_completion_fraction": round(on_time_fraction, 6),
        "upstream_total_ingress": upstream_total_ingress,
        "upstream_first_attempts": int(ingress["first_attempts"]),
        "upstream_retries": int(ingress["retries"]),
        "upstream_accepted": int(ingress["accepted"]),
        "upstream_completed_200": int(ingress["completed_200"]),
        "upstream_rejected_503": int(ingress["rejected_503"]),
        "upstream_client_aborted": int(ingress["client_aborted"]),
        "upstream_requests_per_job": round(upstream_reqs_per_job, 6),
        "client_attempts_total": len(attempts),
        "client_observed_upstream_attempts": observed_upstream_client,
        "client_pool_or_connect_errors": pool_or_conn_errors,
        "retry_budget_limit": budget.total_tokens if budget is not None else None,
        "retry_budget_consumed": budget.consumed_tokens if budget is not None else 0,
        "retry_budget_denied": budget.denied_requests if budget is not None else 0,
        "budget_exhausted_jobs": budget_exhausted_jobs,
        "max_dispatch_drift_ms": round(max_drift_ms, 3),
        "mean_dispatch_drift_ms": round(mean_drift_ms, 3),
        "drain_verified": int(drain_verified),
        "drain_wait_ms": round(drain_wait_ms, 3),
        "duration_ms": round(duration_ms, 3),
        "notes": notes,
    }

    if db_path is not None:
        save_episode_bundle(db_path, summary, jobs, attempts)
        if csv_dir is not None:
            export_csvs(db_path, csv_dir)

    timeline = build_timeline_buckets(
        duration_ms=duration_ms,
        bucket_ms=bucket_ms,
        upstream_records=ingress.get("records", []),
        jobs=jobs,
        upstream_spec=ingress.get("spec", {}),
    )

    return {
        "summary": summary,
        "timeline": timeline,
        "upstream_ingress": {k: v for k, v in ingress.items() if k != "records"},
        "policy_resolution": asdict(resolution),
    }


async def run_diagnostic_replay(
    *,
    upstream_url: str = DEFAULT_UPSTREAM_URL,
    profile: str = "transient_brownout",
    trace_seed: int = 202,
    offered_jobs: int = 60,
    arrival_window_s: float = 3.0,
    policy_config: PolicyConfig | None = None,
    budget_tokens_override: int | None = None,
    db_path: Path | None = DEFAULT_DB_PATH,
    csv_dir: Path | None = DEFAULT_CSV_DIR,
) -> dict[str, Any]:
    """Run a non-scored like-for-like comparison on the exact same trace and profile."""
    replay_run_id = f"diag_{uuid.uuid4().hex[:8]}"
    control_res = await run_episode(
        upstream_url=upstream_url,
        episode_id=f"{replay_run_id}_control",
        run_id=replay_run_id,
        run_mode="diagnostic_replay",
        profile=profile,
        trace_seed=trace_seed,
        offered_jobs=offered_jobs,
        arrival_window_s=arrival_window_s,
        policy_source="diagnostic_replay",
        explicit_policy=POLICY_FULL_JITTER,
        policy_config=policy_config,
        db_path=db_path,
        csv_dir=csv_dir,
        notes="DIAGNOSTIC_REPLAY_NON_SCORED",
    )
    treatment_res = await run_episode(
        upstream_url=upstream_url,
        episode_id=f"{replay_run_id}_retry_budget",
        run_id=replay_run_id,
        run_mode="diagnostic_replay",
        profile=profile,
        trace_seed=trace_seed,
        offered_jobs=offered_jobs,
        arrival_window_s=arrival_window_s,
        policy_source="diagnostic_replay",
        explicit_policy=POLICY_RETRY_BUDGET,
        policy_config=policy_config,
        budget_tokens_override=budget_tokens_override,
        db_path=db_path,
        csv_dir=csv_dir,
        notes="DIAGNOSTIC_REPLAY_NON_SCORED",
    )
    return {
        "label": "DIAGNOSTIC REPLAY — NON-SCORED OVERRIDE (NOT PART OF FLAGSMITH EXPERIMENT)",
        "scored_events_emitted": False,
        "replay_run_id": replay_run_id,
        "profile": profile,
        "trace_seed": trace_seed,
        "offered_jobs": offered_jobs,
        "full_jitter": control_res,
        "full_jitter_retry_budget": treatment_res,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="RetryGuard open-loop HTTP episode runner")
    parser.add_argument("--upstream-url", default=DEFAULT_UPSTREAM_URL)
    parser.add_argument("--episode-id", default=None)
    parser.add_argument("--profile", choices=("healthy", "transient_brownout", "sustained_degradation"), default="transient_brownout")
    parser.add_argument("--seed", type=int, default=101)
    parser.add_argument("--offered-jobs", type=int, default=60)
    parser.add_argument("--arrival-window-s", type=float, default=3.0)
    parser.add_argument("--policy-source", choices=("explicit", "flagsmith_dev", "flagsmith_prod_eval"), default="explicit")
    parser.add_argument("--policy", choices=(POLICY_FULL_JITTER, POLICY_RETRY_BUDGET), default=POLICY_FULL_JITTER)
    parser.add_argument("--flag-name", default="retry_policy")
    parser.add_argument("--replay", action="store_true", help="Run like-for-like non-scored diagnostic replay for both policies")
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH)
    parser.add_argument("--csv-dir", type=Path, default=DEFAULT_CSV_DIR)
    args = parser.parse_args()

    if args.replay:
        out = asyncio.run(
            run_diagnostic_replay(
                upstream_url=args.upstream_url,
                profile=args.profile,
                trace_seed=args.seed,
                offered_jobs=args.offered_jobs,
                arrival_window_s=args.arrival_window_s,
                db_path=args.db_path,
                csv_dir=args.csv_dir,
            )
        )
        print(
            json.dumps(
                {
                    "label": out["label"],
                    "scored_events_emitted": out["scored_events_emitted"],
                    "full_jitter": out["full_jitter"]["summary"],
                    "full_jitter_retry_budget": out["full_jitter_retry_budget"]["summary"],
                },
                indent=2,
            )
        )
        return 0

    res = asyncio.run(
        run_episode(
            upstream_url=args.upstream_url,
            episode_id=args.episode_id,
            profile=args.profile,
            trace_seed=args.seed,
            offered_jobs=args.offered_jobs,
            arrival_window_s=args.arrival_window_s,
            policy_source=args.policy_source,
            explicit_policy=args.policy,
            flag_name=args.flag_name,
            db_path=args.db_path,
            csv_dir=args.csv_dir,
        )
    )
    print(json.dumps(res["summary"], indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
