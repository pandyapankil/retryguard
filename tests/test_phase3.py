"""Phase 3 tests proving integrity checks catch timing drift, missing work, failed drains, and SRM."""

from __future__ import annotations

from pathlib import Path

from integrity import check_episode_integrity, check_run_integrity_from_db, compute_srm, welch_diff_ci
from policies import POLICY_FULL_JITTER, POLICY_RETRY_BUDGET, AttemptRecord, JobRecord
from storage import save_episode_bundle


def _sample_episode(
    *,
    episode_id: str = "ep_ok",
    offered_jobs: int = 2,
    max_drift: float = 4.0,
    mean_drift: float = 2.0,
    drain_verified: int = 1,
    scored_event_emitted: int = 0,
    drop_last_job: bool = False,
    break_attempt_link: bool = False,
    upstream_first_attempts: int | None = None,
):
    jobs = [
        JobRecord(
            episode_id=episode_id,
            job_id=f"j{i:04d}",
            job_index=i,
            scheduled_offset_ms=i * 100.0,
            actual_dispatch_offset_ms=i * 100.0 + 2.0,
            dispatch_drift_ms=2.0,
            deadline_offset_ms=i * 100.0 + 1250.0,
            terminal_offset_ms=i * 100.0 + 30.0,
            latency_from_scheduled_ms=30.0,
            completed_on_time=True,
            outcome="success",
            attempts_made=1,
            retries_used=0,
            final_status_code=200,
            final_error_kind=None,
            last_attempt_id="missing_att" if (break_attempt_link and i == 0) else f"{episode_id}_j{i:04d}_a1",
        )
        for i in range(offered_jobs - (1 if drop_last_job else 0))
    ]
    attempts = [
        AttemptRecord(
            episode_id=episode_id,
            job_id=j.job_id,
            attempt_id=f"{episode_id}_{j.job_id}_a1",
            attempt_number=1,
            attempt_type="first_attempt",
            policy=POLICY_FULL_JITTER,
            budget_checked=False,
            budget_granted=None,
            scheduled_job_offset_ms=j.scheduled_offset_ms,
            start_offset_ms=j.actual_dispatch_offset_ms,
            end_offset_ms=j.terminal_offset_ms,
            duration_ms=28.0,
            backoff_before_ms=0.0,
            http_status=200,
            error_kind=None,
            observed_upstream=True,
            upstream_admitted=True,
            upstream_wait_ms=0.0,
            upstream_service_ms=25.0,
            upstream_effective_concurrency=6,
        )
        for j in jobs
    ]
    summary = {
        "episode_id": episode_id,
        "run_id": "run_test",
        "run_mode": "pilot",
        "created_utc": "2026-11-28T06:00:00+00:00",
        "profile": "healthy",
        "trace_seed": 1,
        "arrival_window_s": 1.0,
        "policy_source": "explicit",
        "assigned_policy": POLICY_FULL_JITTER,
        "flagsmith_variant": None,
        "scored_event_emitted": scored_event_emitted,
        "offered_jobs": offered_jobs,
        "on_time_completions": offered_jobs,
        "failed_jobs": 0,
        "on_time_completion_fraction": 1.0,
        "upstream_total_ingress": offered_jobs,
        "upstream_first_attempts": upstream_first_attempts if upstream_first_attempts is not None else offered_jobs,
        "upstream_retries": 0,
        "upstream_accepted": offered_jobs,
        "upstream_completed_200": offered_jobs,
        "upstream_rejected_503": 0,
        "upstream_client_aborted": 0,
        "upstream_requests_per_job": 1.0,
        "client_attempts_total": len(attempts),
        "client_observed_upstream_attempts": len(attempts),
        "client_pool_or_connect_errors": 0,
        "retry_budget_limit": None,
        "retry_budget_consumed": 0,
        "retry_budget_denied": 0,
        "budget_exhausted_jobs": 0,
        "max_dispatch_drift_ms": max_drift,
        "mean_dispatch_drift_ms": mean_drift,
        "drain_verified": drain_verified,
        "drain_wait_ms": 1.0,
        "duration_ms": 500.0,
        "notes": "",
    }
    return summary, jobs, attempts


def test_integrity_passes_on_valid_episode() -> None:
    s, j, a = _sample_episode()
    assert check_episode_integrity(s, j, a, expect_non_scored=True) == []


def test_integrity_catches_timing_drift_missing_work_and_failed_drain(tmp_path: Path) -> None:
    s_drift, j_drift, a_drift = _sample_episode(episode_id="ep_drift", max_drift=120.0, mean_drift=22.0)
    v_drift = check_episode_integrity(s_drift, j_drift, a_drift)
    assert any("excessive_max_dispatch_drift" in v for v in v_drift)
    assert any("excessive_mean_dispatch_drift" in v for v in v_drift)

    s_miss, j_miss, a_miss = _sample_episode(
        episode_id="ep_miss", drop_last_job=True, upstream_first_attempts=1
    )
    v_miss = check_episode_integrity(s_miss, j_miss, a_miss)
    assert any("job_count_mismatch" in v for v in v_miss)
    assert any("missing_first_attempts" in v for v in v_miss)

    s_link, j_link, a_link = _sample_episode(episode_id="ep_link", break_attempt_link=True)
    assert any("missing_attempt_link" in v for v in check_episode_integrity(s_link, j_link, a_link))

    s_drain, j_drain, a_drain = _sample_episode(episode_id="ep_drain", drain_verified=0, scored_event_emitted=1)
    v_drain = check_episode_integrity(s_drain, j_drain, a_drain, expect_non_scored=True)
    assert any("drain_not_verified" in v for v in v_drain)
    assert any("unexpected_scored_event" in v for v in v_drain)

    db_path = tmp_path / "integrity.db"
    save_episode_bundle(db_path, s_drift, j_drift, a_drift)
    audit = check_run_integrity_from_db(db_path, expected_episode_ids=["ep_drift", "ep_never_ran"])
    assert audit["ok"] is False
    assert any("missing_episodes" in v for v in audit["violations"])
    assert any("excessive_max_dispatch_drift" in v for v in audit["violations"])


def test_independent_srm_and_welch_ci() -> None:
    srm_ok = compute_srm(84, 66)
    assert srm_ok["chi_square_df1"] == 2.16
    assert abs(srm_ok["p_value"] - 0.141645) < 1e-4
    assert srm_ok["srm_detected"] is False

    srm_bad = compute_srm(110, 50)
    assert srm_bad["srm_detected"] is True
    assert srm_bad["p_value"] < 0.001

    ci = welch_diff_ci([0.50, 0.52, 0.48, 0.50], [0.70, 0.72, 0.68, 0.70])
    assert abs(ci["diff_treatment_minus_control"] - 0.20) < 1e-6
    assert ci["ci_95_low"] > 0.15
    assert ci["ci_95_high"] < 0.25
    assert ci["p_value_two_sided"] < 0.001
