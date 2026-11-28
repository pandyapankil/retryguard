"""Integrity, SRM, and statistical uncertainty checks for RetryGuard pilot and scored runs."""

from __future__ import annotations

import csv
import math
import sqlite3
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

from policies import POLICY_FULL_JITTER, POLICY_RETRY_BUDGET, AttemptRecord, JobRecord


def check_episode_integrity(
    summary: dict[str, Any],
    jobs: list[JobRecord] | list[dict[str, Any]],
    attempts: list[AttemptRecord] | list[dict[str, Any]],
    *,
    max_drift_ms: float = 100.0,
    max_mean_drift_ms: float = 15.0,
    expect_non_scored: bool = False,
) -> list[str]:
    """Validate single-episode invariants; return list of violation descriptions."""
    violations: list[str] = []
    ep_id = summary.get("episode_id", "unknown")
    offered = int(summary.get("offered_jobs", 0))

    if len(jobs) != offered:
        violations.append(f"{ep_id}: job_count_mismatch (len(jobs)={len(jobs)} != offered={offered})")

    on_time = int(summary.get("on_time_completions", 0))
    failed = int(summary.get("failed_jobs", 0))
    if on_time + failed != offered:
        violations.append(f"{ep_id}: outcome_sum_mismatch ({on_time} + {failed} != {offered})")

    if int(summary.get("drain_verified", 0)) != 1:
        violations.append(f"{ep_id}: drain_not_verified")

    pool_conn_errs = int(summary.get("client_pool_or_connect_errors", 0))
    if pool_conn_errs > 0:
        violations.append(f"{ep_id}: client_pool_or_connect_errors={pool_conn_errs}")

    if float(summary.get("max_dispatch_drift_ms", 0.0)) > max_drift_ms:
        violations.append(
            f"{ep_id}: excessive_max_dispatch_drift ({summary.get('max_dispatch_drift_ms')}ms > {max_drift_ms}ms)"
        )
    if float(summary.get("mean_dispatch_drift_ms", 0.0)) > max_mean_drift_ms:
        violations.append(
            f"{ep_id}: excessive_mean_dispatch_drift ({summary.get('mean_dispatch_drift_ms')}ms > {max_mean_drift_ms}ms)"
        )

    attempt_ids = {
        (a.attempt_id if isinstance(a, AttemptRecord) else a["attempt_id"]) for a in attempts
    }
    first_attempts_client = 0
    for j in jobs:
        attempts_made = j.attempts_made if isinstance(j, JobRecord) else int(j["attempts_made"])
        last_att_id = j.last_attempt_id if isinstance(j, JobRecord) else j.get("last_attempt_id")
        if attempts_made > 0:
            first_attempts_client += 1
            if not last_att_id or last_att_id not in attempt_ids:
                job_id = j.job_id if isinstance(j, JobRecord) else j["job_id"]
                violations.append(f"{ep_id}/{job_id}: missing_attempt_link ({last_att_id})")

    upstream_first = int(summary.get("upstream_first_attempts", 0))
    if upstream_first + pool_conn_errs < offered:
        violations.append(
            f"{ep_id}: missing_first_attempts (upstream_first={upstream_first} + client_err={pool_conn_errs} < offered={offered})"
        )

    if expect_non_scored and int(summary.get("scored_event_emitted", 0)) != 0:
        violations.append(f"{ep_id}: unexpected_scored_event_in_non_scored_run")

    return violations


def _audit_episode_records(
    ep_rows: list[dict[str, Any]],
    jobs_by_ep: dict[str, list[dict[str, Any]]],
    atts_by_ep: dict[str, list[dict[str, Any]]],
    *,
    expected_episode_ids: list[str] | None,
    max_drift_ms: float,
    max_mean_drift_ms: float,
    expect_non_scored: bool,
    allowed_policies: tuple[str, ...],
) -> dict[str, Any]:
    violations: list[str] = []
    ep_by_id = {r["episode_id"]: r for r in ep_rows}

    if expected_episode_ids is not None:
        expected_set = set(expected_episode_ids)
        missing = [eid for eid in expected_episode_ids if eid not in ep_by_id]
        extra = [eid for eid in ep_by_id if eid not in expected_set]
        if missing:
            violations.append(f"missing_episodes: {len(missing)} (sample={missing[:5]})")
        if extra:
            violations.append(f"unexpected_extra_episodes: {len(extra)} (sample={extra[:5]})")

    target_eps = (
        [ep_by_id[eid] for eid in expected_episode_ids if eid in ep_by_id]
        if expected_episode_ids is not None
        else ep_rows
    )

    for ep in target_eps:
        eid = ep["episode_id"]
        if ep["assigned_policy"] not in allowed_policies:
            violations.append(f"{eid}: unexpected_policy={ep['assigned_policy']}")
        violations.extend(
            check_episode_integrity(
                ep,
                jobs_by_ep.get(eid, []),
                atts_by_ep.get(eid, []),
                max_drift_ms=max_drift_ms,
                max_mean_drift_ms=max_mean_drift_ms,
                expect_non_scored=expect_non_scored,
            )
        )

    return {
        "ok": len(violations) == 0,
        "checked_episodes": len(target_eps),
        "violation_count": len(violations),
        "violations": violations,
    }


def check_run_integrity_from_db(
    db_path: Path,
    *,
    expected_episode_ids: list[str] | None = None,
    max_drift_ms: float = 100.0,
    max_mean_drift_ms: float = 15.0,
    expect_non_scored: bool = False,
    allowed_policies: tuple[str, ...] = (POLICY_FULL_JITTER, POLICY_RETRY_BUDGET),
) -> dict[str, Any]:
    """Audit episodes, jobs, attempts, missing work, drift, and drain status from SQLite."""
    if not db_path.is_file():
        raise FileNotFoundError(f"SQLite database not found: {db_path}")

    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        ep_rows = [dict(r) for r in conn.execute("SELECT * FROM episodes ORDER BY created_utc, episode_id").fetchall()]
        jobs_by_ep: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in conn.execute("SELECT * FROM jobs").fetchall():
            d = dict(r)
            jobs_by_ep[d["episode_id"]].append(d)
        atts_by_ep: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in conn.execute("SELECT * FROM attempts").fetchall():
            d = dict(r)
            atts_by_ep[d["episode_id"]].append(d)

    return _audit_episode_records(
        ep_rows,
        jobs_by_ep,
        atts_by_ep,
        expected_episode_ids=expected_episode_ids,
        max_drift_ms=max_drift_ms,
        max_mean_drift_ms=max_mean_drift_ms,
        expect_non_scored=expect_non_scored,
        allowed_policies=allowed_policies,
    )


def check_run_integrity_from_csvs(
    csv_dir: Path,
    *,
    expected_episode_ids: list[str] | None = None,
    max_drift_ms: float = 100.0,
    max_mean_drift_ms: float = 15.0,
    expect_non_scored: bool = False,
    allowed_policies: tuple[str, ...] = (POLICY_FULL_JITTER, POLICY_RETRY_BUDGET),
) -> dict[str, Any]:
    """Audit episodes, jobs, attempts, missing work, drift, and drain status from checked-in CSVs."""
    ep_csv = csv_dir / "episodes.csv"
    job_csv = csv_dir / "jobs.csv"
    att_csv = csv_dir / "attempts.csv"
    for p in (ep_csv, job_csv, att_csv):
        if not p.is_file():
            raise FileNotFoundError(f"Required telemetry CSV not found: {p}")

    with ep_csv.open(encoding="utf-8", newline="") as fh:
        ep_rows = sorted(csv.DictReader(fh), key=lambda r: (r.get("created_utc", ""), r["episode_id"]))

    jobs_by_ep: dict[str, list[dict[str, Any]]] = defaultdict(list)
    with job_csv.open(encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            jobs_by_ep[row["episode_id"]].append(row)

    atts_by_ep: dict[str, list[dict[str, Any]]] = defaultdict(list)
    with att_csv.open(encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            atts_by_ep[row["episode_id"]].append(row)

    return _audit_episode_records(
        ep_rows,
        jobs_by_ep,
        atts_by_ep,
        expected_episode_ids=expected_episode_ids,
        max_drift_ms=max_drift_ms,
        max_mean_drift_ms=max_mean_drift_ms,
        expect_non_scored=expect_non_scored,
        allowed_policies=allowed_policies,
    )


def compute_srm(
    control_n: int,
    treatment_n: int,
    *,
    expected_control_share: float = 0.5,
    alpha: float = 0.001,
) -> dict[str, Any]:
    """Independent chi-square (df=1) Sample Ratio Mismatch check."""
    total = control_n + treatment_n
    if total <= 0:
        return {
            "control_n": control_n,
            "treatment_n": treatment_n,
            "total": total,
            "expected_control_share": expected_control_share,
            "chi_square_df1": None,
            "p_value": None,
            "alpha": alpha,
            "srm_detected": True,
            "reason": "zero_total_exposures",
        }

    exp_c = total * expected_control_share
    exp_t = total * (1.0 - expected_control_share)
    chi2 = ((control_n - exp_c) ** 2) / exp_c + ((treatment_n - exp_t) ** 2) / exp_t
    p_value = math.erfc(math.sqrt(chi2 / 2.0))
    return {
        "control_n": control_n,
        "treatment_n": treatment_n,
        "total": total,
        "expected_control_share": expected_control_share,
        "chi_square_df1": round(chi2, 6),
        "p_value": round(p_value, 6),
        "alpha": alpha,
        "srm_detected": p_value < alpha,
    }


def _student_t_cdf(t_val: float, df: float) -> float:
    """Two-sided helper via numerical Simpson integration of Student-t PDF from 0 to |t|."""
    if t_val == 0.0:
        return 0.5
    x = abs(t_val)
    n_steps = 400
    h = x / n_steps
    log_norm = math.lgamma((df + 1.0) / 2.0) - math.lgamma(df / 2.0) - 0.5 * math.log(df * math.pi)

    def pdf(s: float) -> float:
        return math.exp(log_norm - ((df + 1.0) / 2.0) * math.log1p((s * s) / df))

    acc = pdf(0.0) + pdf(x)
    for i in range(1, n_steps):
        w = 4.0 if i % 2 == 1 else 2.0
        acc += w * pdf(i * h)
    half_area = (h / 3.0) * acc
    cdf = 0.5 + half_area
    return cdf if t_val >= 0.0 else (1.0 - cdf)


def _student_t_crit(df: float, alpha: float = 0.05) -> float:
    """Critical t_{1 - alpha/2, df} via bisection."""
    target = 1.0 - alpha / 2.0
    lo, hi = 0.0, 20.0
    while _student_t_cdf(hi, df) < target:
        hi *= 2.0
    for _ in range(50):
        mid = 0.5 * (lo + hi)
        if _student_t_cdf(mid, df) < target:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def welch_diff_ci(
    control_values: list[float],
    treatment_values: list[float],
    *,
    alpha: float = 0.05,
) -> dict[str, Any]:
    """Episode-level Welch confidence interval for (treatment_mean - control_mean)."""
    n_c = len(control_values)
    n_t = len(treatment_values)
    if n_c < 2 or n_t < 2:
        raise ValueError(f"Need >= 2 episodes per arm for Welch CI (got control={n_c}, treatment={n_t})")

    mean_c = statistics.mean(control_values)
    mean_t = statistics.mean(treatment_values)
    sd_c = statistics.stdev(control_values)
    sd_t = statistics.stdev(treatment_values)
    var_c = sd_c * sd_c
    var_t = sd_t * sd_t

    se_diff = math.sqrt((var_c / n_c) + (var_t / n_t))
    diff = mean_t - mean_c

    if se_diff == 0.0:
        df = float(n_c + n_t - 2)
        ci_low = diff
        ci_high = diff
        p_two_sided = 1.0 if diff == 0.0 else 0.0
    else:
        num = ((var_c / n_c) + (var_t / n_t)) ** 2
        den = ((var_c / n_c) ** 2) / (n_c - 1) + ((var_t / n_t) ** 2) / (n_t - 1)
        df = num / den
        t_crit = _student_t_crit(df, alpha=alpha)
        ci_low = diff - t_crit * se_diff
        ci_high = diff + t_crit * se_diff
        t_stat = diff / se_diff
        p_two_sided = max(0.0, min(1.0, 2.0 * (1.0 - _student_t_cdf(abs(t_stat), df))))

    return {
        "n_control": n_c,
        "n_treatment": n_t,
        "control_mean": round(mean_c, 6),
        "control_sd": round(sd_c, 6),
        "treatment_mean": round(mean_t, 6),
        "treatment_sd": round(sd_t, 6),
        "diff_treatment_minus_control": round(diff, 6),
        "se_diff": round(se_diff, 6),
        "welch_df": round(df, 2),
        "ci_95_low": round(ci_low, 6),
        "ci_95_high": round(ci_high, 6),
        "p_value_two_sided": round(p_two_sided, 6),
    }
