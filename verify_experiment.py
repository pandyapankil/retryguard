#!/usr/bin/env python3
"""Phase 4 independent reconciliation, uncertainty estimation, and pre-registered decision evaluator.

Reconciles:
1. Frozen Phase 3 protocol integrity (git diff + schedule_sha256)
2. Local CSV telemetry (plus SQLite <-> CSV 1:1 agreement when local .db is present) + run integrity audit
3. Read-only Postgres warehouse event counts (no missing/duplicate exposures or metrics)
4. Native Flagsmith exposures, exclusions, metric n/sum/mean within 1e-4 precision
5. Independent SRM chi-square check + 95% Welch CIs (overall + Profile A/B breakdowns)
6. Objective pre-registered Ship vs Hold decision from EXPERIMENT_PROTOCOL.md (v1.0.0)
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sqlite3
import statistics
import subprocess
import sys
from pathlib import Path
from typing import Any

from integrity import (
    check_run_integrity_from_csvs,
    check_run_integrity_from_db,
    compute_srm,
    welch_diff_ci,
)
from policies import POLICY_FULL_JITTER, POLICY_RETRY_BUDGET

ROOT_DIR = Path(__file__).resolve().parent
DEFAULT_PROTOCOL_PATH = ROOT_DIR / "protocol" / "scored_schedule.json"
DEFAULT_META_PATH = ROOT_DIR / "evidence" / "scored_experiment_meta.json"
DEFAULT_SNAPSHOT_PATH = ROOT_DIR / "evidence" / "scored_native_snapshot.json"
DEFAULT_RECEIPT_PATH = ROOT_DIR / "evidence" / "scored_run_receipt.json"
DEFAULT_DB_PATH = ROOT_DIR / "evidence" / "scored_data" / "retryguard_scored.db"
DEFAULT_CSV_DIR = ROOT_DIR / "evidence" / "scored_data"
DEFAULT_REPORT_OUT = ROOT_DIR / "evidence" / "scored_verification_report.json"

FROZEN_REV = "2f16027439d8b758b3ffdd4a4627f1eb6b87321c"
FROZEN_FILES = [
    "EXPERIMENT_PROTOCOL.md",
    "protocol/scored_schedule.json",
    "policies.py",
    "upstream_service.py",
]

PRIMARY_METRIC_NAME = "on_time_completion_fraction"
GUARDRAIL_METRIC_NAME = "upstream_requests_per_job"
RECON_TOL = 1e-4

# Pre-registered thresholds (EXPERIMENT_PROTOCOL.md Section 4D)
PRIMARY_MIN_DIFF = 0.020
PRIMARY_MIN_CI_LOW = 0.000
PRIMARY_MIN_CHANCE_TO_WIN = 0.95
GUARDRAIL_MAX_DIFF = 0.050
GUARDRAIL_MAX_CI_HIGH = 0.100
SRM_ALPHA = 0.001
MIN_ARM_N = 50


def _unwrap_native(node: dict[str, Any] | None, inner_key: str) -> dict[str, Any]:
    if not isinstance(node, dict):
        return {}
    inner = node.get(inner_key)
    return inner if isinstance(inner, dict) else node


def _check_frozen_protocol(protocol_path: Path, repo_root: Path) -> dict[str, Any]:
    protocol = json.loads(protocol_path.read_text(encoding="utf-8"))
    body_without_hash = {k: v for k, v in protocol.items() if k != "schedule_sha256"}
    canonical = json.dumps(body_without_hash, sort_keys=True, separators=(",", ":")).encode("utf-8")
    actual_sha = hashlib.sha256(canonical).hexdigest()
    expected_sha = str(protocol.get("schedule_sha256", ""))
    sha_ok = actual_sha == expected_sha

    diff_res = subprocess.run(
        ["git", "diff", "--quiet", FROZEN_REV, "--", *FROZEN_FILES],
        cwd=repo_root,
        capture_output=True,
        text=True,
    )
    git_clean = diff_res.returncode == 0
    head_res = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=repo_root,
        capture_output=True,
        text=True,
    )
    head_rev = head_res.stdout.strip() if head_res.returncode == 0 else "unknown"

    return {
        "frozen_rev": FROZEN_REV,
        "head_rev": head_rev,
        "frozen_files_unmodified": git_clean,
        "schedule_sha256_expected": expected_sha,
        "schedule_sha256_actual": actual_sha,
        "schedule_sha256_ok": sha_ok,
        "ok": git_clean and sha_ok,
        "protocol": protocol,
    }


def _load_csv_telemetry(csv_dir: Path) -> tuple[list[dict[str, Any]], int, int]:
    ep_csv_path = csv_dir / "episodes.csv"
    job_csv_path = csv_dir / "jobs.csv"
    att_csv_path = csv_dir / "attempts.csv"
    for p in (ep_csv_path, job_csv_path, att_csv_path):
        if not p.is_file():
            raise FileNotFoundError(f"Required telemetry CSV not found: {p}")

    with ep_csv_path.open(encoding="utf-8", newline="") as fh:
        csv_eps = sorted(csv.DictReader(fh), key=lambda r: (r.get("created_utc", ""), r["episode_id"]))
    with job_csv_path.open(encoding="utf-8", newline="") as fh:
        csv_job_count = sum(1 for _ in csv.DictReader(fh))
    with att_csv_path.open(encoding="utf-8", newline="") as fh:
        csv_att_count = sum(1 for _ in csv.DictReader(fh))
    return csv_eps, csv_job_count, csv_att_count


def _reconcile_sqlite_and_csv(db_path: Path, csv_dir: Path) -> dict[str, Any]:
    with sqlite3.connect(db_path) as conn:
        conn.row_factory = sqlite3.Row
        ep_rows = [dict(r) for r in conn.execute("SELECT * FROM episodes ORDER BY created_utc, episode_id").fetchall()]
        job_count = int(conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0])
        att_count = int(conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0])

    csv_eps, csv_job_count, csv_att_count = _load_csv_telemetry(csv_dir)

    counts_match = (
        len(csv_eps) == len(ep_rows)
        and csv_job_count == job_count
        and csv_att_count == att_count
    )

    csv_by_id = {r["episode_id"]: r for r in csv_eps}
    value_mismatches: list[str] = []
    for row in ep_rows:
        eid = row["episode_id"]
        crow = csv_by_id.get(eid)
        if not crow:
            value_mismatches.append(f"missing_in_csv:{eid}")
            continue
        if crow["assigned_policy"] != row["assigned_policy"]:
            value_mismatches.append(f"policy_mismatch:{eid}")
        if abs(float(crow["on_time_completion_fraction"]) - float(row["on_time_completion_fraction"])) > 1e-9:
            value_mismatches.append(f"primary_mismatch:{eid}")
        if abs(float(crow["upstream_requests_per_job"]) - float(row["upstream_requests_per_job"])) > 1e-9:
            value_mismatches.append(f"guardrail_mismatch:{eid}")

    return {
        "mode": "sqlite_and_csv",
        "ok": counts_match and len(value_mismatches) == 0,
        "sqlite_counts": {"episodes": len(ep_rows), "jobs": job_count, "attempts": att_count},
        "csv_counts": {"episodes": len(csv_eps), "jobs": csv_job_count, "attempts": csv_att_count},
        "counts_match": counts_match,
        "value_mismatches": value_mismatches,
        "episodes": ep_rows,
    }


def _prepare_csv_only(csv_dir: Path) -> dict[str, Any]:
    csv_eps, csv_job_count, csv_att_count = _load_csv_telemetry(csv_dir)
    return {
        "mode": "csv_only",
        "ok": True,
        "sqlite_counts": None,
        "csv_counts": {"episodes": len(csv_eps), "jobs": csv_job_count, "attempts": csv_att_count},
        "counts_match": None,
        "value_mismatches": [],
        "episodes": csv_eps,
    }


def _extract_arm_exposures(exposures_payload: dict[str, Any]) -> tuple[dict[str, int], int]:
    excluded = int(exposures_payload.get("excluded_identities", 0) or 0)
    points = exposures_payload.get("timeseries", {}).get("points", [])
    totals: dict[str, int] = {}
    for pt in points:
        for key, cnt in (pt.get("new_identities") or {}).items():
            totals[key] = totals.get(key, 0) + int(cnt)
    return totals, excluded


def _resolve_treatment_key(mapping: dict[str, Any], preferred_keys: tuple[str, ...] = ("retry_budget", "treatment")) -> str:
    for k in preferred_keys:
        if k in mapping:
            return k
    others = [k for k in mapping if k != "control"]
    if len(others) == 1:
        return others[0]
    raise KeyError(f"Cannot unambiguously identify treatment variant key from {list(mapping.keys())}")


def _compute_local_arm_stats(episodes: list[dict[str, Any]]) -> dict[str, Any]:
    ctrl_eps = [e for e in episodes if e["assigned_policy"] == POLICY_FULL_JITTER]
    trt_eps = [e for e in episodes if e["assigned_policy"] == POLICY_RETRY_BUDGET]

    ctrl_p = [float(e["on_time_completion_fraction"]) for e in ctrl_eps]
    trt_p = [float(e["on_time_completion_fraction"]) for e in trt_eps]
    ctrl_g = [float(e["upstream_requests_per_job"]) for e in ctrl_eps]
    trt_g = [float(e["upstream_requests_per_job"]) for e in trt_eps]

    return {
        "n_control": len(ctrl_eps),
        "n_treatment": len(trt_eps),
        "primary": {
            "control_sum": round(sum(ctrl_p), 8),
            "control_sum_squares": round(sum(x * x for x in ctrl_p), 8),
            "treatment_sum": round(sum(trt_p), 8),
            "treatment_sum_squares": round(sum(x * x for x in trt_p), 8),
            "welch": welch_diff_ci(ctrl_p, trt_p) if len(ctrl_p) >= 2 and len(trt_p) >= 2 else None,
        },
        "guardrail": {
            "control_sum": round(sum(ctrl_g), 8),
            "control_sum_squares": round(sum(x * x for x in ctrl_g), 8),
            "treatment_sum": round(sum(trt_g), 8),
            "treatment_sum_squares": round(sum(x * x for x in trt_g), 8),
            "welch": welch_diff_ci(ctrl_g, trt_g) if len(ctrl_g) >= 2 and len(trt_g) >= 2 else None,
        },
        "secondary_diagnostics": {
            "control_mean_503s": round(statistics.mean([int(e["upstream_rejected_503"]) for e in ctrl_eps]), 3) if ctrl_eps else None,
            "treatment_mean_503s": round(statistics.mean([int(e["upstream_rejected_503"]) for e in trt_eps]), 3) if trt_eps else None,
            "treatment_mean_budget_consumed": round(statistics.mean([int(e["retry_budget_consumed"]) for e in trt_eps]), 3) if trt_eps else None,
            "treatment_mean_budget_denied": round(statistics.mean([int(e["retry_budget_denied"]) for e in trt_eps]), 3) if trt_eps else None,
            "treatment_mean_budget_exhausted_jobs": round(statistics.mean([int(e["budget_exhausted_jobs"]) for e in trt_eps]), 3) if trt_eps else None,
        },
    }


def evaluate_experiment_evidence(
    *,
    episodes: list[dict[str, Any]],
    scheduled_episodes: list[dict[str, Any]],
    integrity_audit: dict[str, Any],
    sqlite_csv_ok: bool,
    frozen_protocol_ok: bool,
    native_snapshot: dict[str, Any],
    meta: dict[str, Any],
) -> dict[str, Any]:
    """Pure reconciliation & pre-registered decision logic (unit-testable)."""
    blockers: list[str] = []

    if not frozen_protocol_ok:
        blockers.append("frozen_protocol_or_schedule_sha_mismatch")
    if not sqlite_csv_ok:
        blockers.append("sqlite_csv_reconciliation_failed")
    if not integrity_audit.get("ok"):
        blockers.append(f"integrity_audit_failed ({integrity_audit.get('violation_count')} violations)")

    n_scheduled = len(scheduled_episodes)
    n_local = len(episodes)
    if n_local != n_scheduled:
        blockers.append(f"episode_count_mismatch (local={n_local} != scheduled={n_scheduled})")

    # Check every scheduled episode was scored once with valid Flagsmith assignment
    unscored = [e["episode_id"] for e in episodes if int(e.get("scored_event_emitted", 0)) != 1]
    bad_source = [e["episode_id"] for e in episodes if e.get("policy_source") != "flagsmith_prod"]
    if unscored:
        blockers.append(f"unscored_episodes:{len(unscored)}")
    if bad_source:
        blockers.append(f"non_prod_policy_source:{len(bad_source)}")

    local_overall = _compute_local_arm_stats(episodes)
    n_c = local_overall["n_control"]
    n_t = local_overall["n_treatment"]

    if n_c < MIN_ARM_N or n_t < MIN_ARM_N:
        blockers.append(f"arm_floor_not_met (control={n_c}, treatment={n_t}, min={MIN_ARM_N})")

    srm = compute_srm(n_c, n_t, expected_control_share=0.5, alpha=SRM_ALPHA)
    if srm["srm_detected"]:
        blockers.append(f"srm_detected (p={srm['p_value']} < {SRM_ALPHA})")

    # Warehouse read-only event cross-check
    wh = native_snapshot.get("warehouse_postgres_counts") or {}
    wh_primary = wh.get(PRIMARY_METRIC_NAME, {})
    wh_guardrail = wh.get(GUARDRAIL_METRIC_NAME, {})
    wh_exposure_rows = sum(
        int(v.get("total_rows", 0))
        for k, v in wh.items()
        if k not in (PRIMARY_METRIC_NAME, GUARDRAIL_METRIC_NAME)
    )
    wh_exposure_distinct = sum(
        int(v.get("distinct_identifiers", 0))
        for k, v in wh.items()
        if k not in (PRIMARY_METRIC_NAME, GUARDRAIL_METRIC_NAME)
    )
    wh_checks = {
        "exposure_distinct": wh_exposure_distinct,
        "exposure_total_rows": wh_exposure_rows,
        "primary_distinct": int(wh_primary.get("distinct_identifiers", 0)),
        "primary_total_rows": int(wh_primary.get("total_rows", 0)),
        "guardrail_distinct": int(wh_guardrail.get("distinct_identifiers", 0)),
        "guardrail_total_rows": int(wh_guardrail.get("total_rows", 0)),
    }
    wh_ok = all(v == n_scheduled for v in wh_checks.values())
    if not wh_ok:
        blockers.append(f"warehouse_event_count_mismatch ({wh_checks}, expected={n_scheduled})")

    # Native exposures reconciliation
    exp_node = _unwrap_native(native_snapshot.get("exposures"), "exposures")
    exp_payload = exp_node.get("payload") or {}
    exp_counts, excluded_identities = _extract_arm_exposures(exp_payload)
    if excluded_identities != 0:
        blockers.append(f"flagsmith_excluded_identities={excluded_identities} != 0")

    exp_trt_key = _resolve_treatment_key(exp_counts) if exp_counts else "retry_budget"
    native_exp_c = int(exp_counts.get("control", 0))
    native_exp_t = int(exp_counts.get(exp_trt_key, 0))
    if native_exp_c != n_c or native_exp_t != n_t:
        blockers.append(
            f"native_exposures_mismatch (native=({native_exp_c}, {native_exp_t}) vs local=({n_c}, {n_t}))"
        )

    # Native results reconciliation
    res_node = _unwrap_native(native_snapshot.get("results"), "results")
    res_payload = res_node.get("payload") or {}
    meta_metrics = {m["metric_name"]: int(m["metric"]) for m in meta["experiment"]["metrics"]}
    native_metrics_by_id = {int(m["metric_id"]): m for m in res_payload.get("metrics", [])}

    metric_reconciliation: dict[str, Any] = {}
    native_primary_inference: dict[str, Any] = {}
    native_guardrail_inference: dict[str, Any] = {}

    for metric_name, local_key in ((PRIMARY_METRIC_NAME, "primary"), (GUARDRAIL_METRIC_NAME, "guardrail")):
        mid = meta_metrics[metric_name]
        nm = native_metrics_by_id.get(mid)
        if not nm:
            blockers.append(f"missing_native_metric_id:{mid} ({metric_name})")
            continue
        variants = nm.get("variants") or {}
        t_key = _resolve_treatment_key(variants)
        nc = variants["control"]
        nt = variants[t_key]

        nc_n, nc_sum = int(nc["n"]), float(nc["sum"])
        nt_n, nt_sum = int(nt["n"]), float(nt["sum"])
        nc_mean = nc_sum / nc_n if nc_n else 0.0
        nt_mean = nt_sum / nt_n if nt_n else 0.0

        loc_c_mean = float(local_overall[local_key]["welch"]["control_mean"])
        loc_t_mean = float(local_overall[local_key]["welch"]["treatment_mean"])
        loc_c_sum = float(local_overall[local_key]["control_sum"])
        loc_t_sum = float(local_overall[local_key]["treatment_sum"])

        c_mean_diff = abs(nc_mean - loc_c_mean)
        t_mean_diff = abs(nt_mean - loc_t_mean)
        c_sum_diff = abs(nc_sum - loc_c_sum)
        t_sum_diff = abs(nt_sum - loc_t_sum)

        reconciled = (
            nc_n == n_c
            and nt_n == n_t
            and c_mean_diff <= RECON_TOL
            and t_mean_diff <= RECON_TOL
            and c_sum_diff <= RECON_TOL * max(1, n_c)
            and t_sum_diff <= RECON_TOL * max(1, n_t)
        )
        if not reconciled:
            blockers.append(
                f"metric_reconciliation_failed:{metric_name} "
                f"(n=({nc_n},{nt_n}) vs ({n_c},{n_t}), mean_diffs=({c_mean_diff:.6g},{t_mean_diff:.6g}))"
            )

        inf_map = nm.get("inference") or {}
        inf_t_key = _resolve_treatment_key(inf_map) if inf_map else t_key
        inf = inf_map.get(inf_t_key, {})
        if metric_name == PRIMARY_METRIC_NAME:
            native_primary_inference = inf
        else:
            native_guardrail_inference = inf

        metric_reconciliation[metric_name] = {
            "metric_id": mid,
            "treatment_key": t_key,
            "native_control": {"n": nc_n, "sum": nc_sum, "mean": round(nc_mean, 6)},
            "native_treatment": {"n": nt_n, "sum": nt_sum, "mean": round(nt_mean, 6)},
            "local_control": {"n": n_c, "sum": loc_c_sum, "mean": loc_c_mean},
            "local_treatment": {"n": n_t, "sum": loc_t_sum, "mean": loc_t_mean},
            "abs_control_mean_diff": round(c_mean_diff, 8),
            "abs_treatment_mean_diff": round(t_mean_diff, 8),
            "abs_control_sum_diff": round(c_sum_diff, 8),
            "abs_treatment_sum_diff": round(t_sum_diff, 8),
            "native_inference": inf,
            "reconciled_within_1e_4": reconciled,
        }

    # Profile breakdowns (labeled diagnostic subgroups)
    profiles: dict[str, Any] = {}
    for prof_name in ("transient_brownout", "sustained_degradation"):
        sub_eps = [e for e in episodes if e["profile"] == prof_name]
        profiles[prof_name] = {
            "total_episodes": len(sub_eps),
            **_compute_local_arm_stats(sub_eps),
        }

    # Apply pre-registered rollout rule ONLY if validity passes
    validity_passed = len(blockers) == 0
    pw = local_overall["primary"]["welch"]
    gw = local_overall["guardrail"]["welch"]
    chance_to_win = native_primary_inference.get("chance_to_win")

    rule_checks = {
        "validity_passed": validity_passed,
        "primary_diff_ge_0_020": bool(pw and pw["diff_treatment_minus_control"] >= PRIMARY_MIN_DIFF),
        "primary_ci95_low_ge_0_000": bool(pw and pw["ci_95_low"] >= PRIMARY_MIN_CI_LOW),
        "primary_flagsmith_chance_to_win_ge_0_95": bool(
            chance_to_win is not None and float(chance_to_win) >= PRIMARY_MIN_CHANCE_TO_WIN
        ),
        "guardrail_diff_le_0_050": bool(gw and gw["diff_treatment_minus_control"] <= GUARDRAIL_MAX_DIFF),
        "guardrail_ci95_high_le_0_100": bool(gw and gw["ci_95_high"] <= GUARDRAIL_MAX_CI_HIGH),
    }

    if not validity_passed:
        decision = "INVALID_BLOCKED"
        flagsmith_rollout_decision = None
        selected_policy = None
        selected_variant_id = None
    elif all(rule_checks.values()):
        decision = "SHIP_TREATMENT"
        flagsmith_rollout_decision = "variant"
        selected_policy = POLICY_RETRY_BUDGET
        selected_variant_id = int(meta["feature"]["multivariate_options"][0]["id"])
    else:
        decision = "HOLD_CONTROL"
        flagsmith_rollout_decision = "control"
        selected_policy = POLICY_FULL_JITTER
        selected_variant_id = None

    return {
        "decision": decision,
        "flagsmith_rollout_decision": flagsmith_rollout_decision,
        "selected_policy": selected_policy,
        "selected_variant_id": selected_variant_id,
        "validity_passed": validity_passed,
        "validity_blockers": blockers,
        "rule_checks": rule_checks,
        "thresholds": {
            "primary_min_diff": PRIMARY_MIN_DIFF,
            "primary_min_ci95_low": PRIMARY_MIN_CI_LOW,
            "primary_min_chance_to_win": PRIMARY_MIN_CHANCE_TO_WIN,
            "guardrail_max_diff": GUARDRAIL_MAX_DIFF,
            "guardrail_max_ci95_high": GUARDRAIL_MAX_CI_HIGH,
            "srm_alpha": SRM_ALPHA,
            "min_arm_n": MIN_ARM_N,
            "reconcile_tol": RECON_TOL,
        },
        "counts_reconciliation": {
            "scheduled_episodes": n_scheduled,
            "local_episodes": n_local,
            "local_arms": {"control": n_c, "treatment": n_t},
            "native_exposures": {"control": native_exp_c, exp_trt_key: native_exp_t},
            "native_excluded_identities": excluded_identities,
            "warehouse_postgres": wh_checks,
            "warehouse_ok": wh_ok,
        },
        "native_timestamps": {
            "exposures_as_of": exp_node.get("as_of"),
            "exposures_refresh_requested_at": exp_node.get("refresh_requested_at"),
            "results_as_of": res_node.get("as_of"),
            "results_refresh_requested_at": res_node.get("refresh_requested_at"),
            "native_srm_p_value": res_payload.get("srm_p_value"),
        },
        "independent_srm": srm,
        "metric_reconciliation": metric_reconciliation,
        "overall_results": local_overall,
        "profile_breakdown": profiles,
    }


def run_verification(
    *,
    protocol_path: Path = DEFAULT_PROTOCOL_PATH,
    meta_path: Path = DEFAULT_META_PATH,
    snapshot_path: Path = DEFAULT_SNAPSHOT_PATH,
    db_path: Path | None = DEFAULT_DB_PATH,
    csv_dir: Path = DEFAULT_CSV_DIR,
    report_out: Path | None = None,
    csv_only: bool = False,
) -> dict[str, Any]:
    prot_check = _check_frozen_protocol(protocol_path, ROOT_DIR)
    protocol = prot_check["protocol"]
    scheduled_episodes = protocol["episodes"]
    expected_ids = [e["episode_id"] for e in scheduled_episodes]

    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))

    use_sqlite = (not csv_only) and (db_path is not None) and db_path.is_file()
    if use_sqlite:
        assert db_path is not None
        storage_check = _reconcile_sqlite_and_csv(db_path, csv_dir)
        integrity_audit = check_run_integrity_from_db(
            db_path,
            expected_episode_ids=expected_ids,
            expect_non_scored=False,
        )
    else:
        storage_check = _prepare_csv_only(csv_dir)
        integrity_audit = check_run_integrity_from_csvs(
            csv_dir,
            expected_episode_ids=expected_ids,
            expect_non_scored=False,
        )

    eval_out = evaluate_experiment_evidence(
        episodes=storage_check["episodes"],
        scheduled_episodes=scheduled_episodes,
        integrity_audit=integrity_audit,
        sqlite_csv_ok=storage_check["ok"],
        frozen_protocol_ok=prot_check["ok"],
        native_snapshot=snapshot,
        meta=meta,
    )

    report = {
        "identifiers": {
            "frozen_protocol_git_rev": prot_check["frozen_rev"],
            "git_head_rev": prot_check["head_rev"],
            "frozen_files_unmodified": prot_check["frozen_files_unmodified"],
            "schedule_sha256": prot_check["schedule_sha256_actual"],
            "schedule_sha256_ok": prot_check["schedule_sha256_ok"],
            "project_id": meta["project"]["id"],
            "project_name": meta["project"]["name"],
            "environment_name": meta["environment"]["name"],
            "feature_id": meta["feature"]["id"],
            "feature_name": meta["feature"]["name"],
            "experiment_id": meta["experiment"]["id"],
            "experiment_name": meta["experiment"]["name"],
            "experiment_started_at": meta["experiment"]["started_at"],
        },
        "storage_and_integrity": {
            "verification_mode": storage_check["mode"],
            "sqlite_csv_ok": storage_check["ok"],
            "sqlite_counts": storage_check["sqlite_counts"],
            "csv_counts": storage_check["csv_counts"],
            "value_mismatches": storage_check["value_mismatches"],
            "integrity_audit": integrity_audit,
        },
        **eval_out,
    }
    if report_out is not None:
        report_out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


def _print_summary(report: dict[str, Any]) -> None:
    ident = report["identifiers"]
    st = report["storage_and_integrity"]
    cr = report["counts_reconciliation"]
    srm = report["independent_srm"]
    ov = report["overall_results"]
    pw = ov["primary"]["welch"]
    gw = ov["guardrail"]["welch"]
    print(
        f"=== RetryGuard Phase 4 Verification (exp_id={ident['experiment_id']}, "
        f"rev={ident['frozen_protocol_git_rev'][:10]}, mode={st['verification_mode']}) ==="
    )
    print(f"Decision: {report['decision']} | rollout={report['flagsmith_rollout_decision']} | policy={report['selected_policy']}")
    print(f"Validity passed: {report['validity_passed']} | blockers={report['validity_blockers']}")
    print(
        f"Integrity: episodes={st['csv_counts']['episodes']}, jobs={st['csv_counts']['jobs']}, "
        f"attempts={st['csv_counts']['attempts']}, violations={st['integrity_audit']['violation_count']}"
    )
    print(
        f"Counts: scheduled={cr['scheduled_episodes']} local={cr['local_arms']} "
        f"native_exp={cr['native_exposures']} excluded={cr['native_excluded_identities']} "
        f"warehouse_ok={cr['warehouse_ok']}"
    )
    print(f"SRM (50/50): chi2={srm['chi_square_df1']}, p={srm['p_value']}, detected={srm['srm_detected']} (native_srm={report['native_timestamps']['native_srm_p_value']})")
    if pw:
        print(
            f"Primary ({PRIMARY_METRIC_NAME}): ctrl={pw['control_mean']:.4f} (SD={pw['control_sd']:.4f}, n={pw['n_control']}), "
            f"trt={pw['treatment_mean']:.4f} (SD={pw['treatment_sd']:.4f}, n={pw['n_treatment']}), "
            f"diff={pw['diff_treatment_minus_control']:+.4f}, 95% CI=[{pw['ci_95_low']:+.4f}, {pw['ci_95_high']:+.4f}], "
            f"chance_to_win={report['metric_reconciliation'].get(PRIMARY_METRIC_NAME, {}).get('native_inference', {}).get('chance_to_win')}"
        )
    if gw:
        print(
            f"Guardrail ({GUARDRAIL_METRIC_NAME}): ctrl={gw['control_mean']:.4f} (SD={gw['control_sd']:.4f}), "
            f"trt={gw['treatment_mean']:.4f} (SD={gw['treatment_sd']:.4f}), "
            f"diff={gw['diff_treatment_minus_control']:+.4f}, 95% CI=[{gw['ci_95_low']:+.4f}, {gw['ci_95_high']:+.4f}]"
        )
    for prof, pdata in report["profile_breakdown"].items():
        ppw = pdata["primary"]["welch"]
        pgw = pdata["guardrail"]["welch"]
        if ppw and pgw:
            print(
                f"Profile [{prof}] (n_c={pdata['n_control']}, n_t={pdata['n_treatment']}): "
                f"on_time {ppw['control_mean']:.4f} -> {ppw['treatment_mean']:.4f} "
                f"(diff={ppw['diff_treatment_minus_control']:+.4f}, 95% CI=[{ppw['ci_95_low']:+.4f}, {ppw['ci_95_high']:+.4f}]); "
                f"req/job {pgw['control_mean']:.4f} -> {pgw['treatment_mean']:.4f} "
                f"(diff={pgw['diff_treatment_minus_control']:+.4f}, 95% CI=[{pgw['ci_95_low']:+.4f}, {pgw['ci_95_high']:+.4f}])"
            )


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Phase 4 RetryGuard Flagsmith experiment and apply frozen decision rule")
    parser.add_argument("--protocol", type=Path, default=DEFAULT_PROTOCOL_PATH)
    parser.add_argument("--meta", type=Path, default=DEFAULT_META_PATH)
    parser.add_argument("--snapshot", type=Path, default=DEFAULT_SNAPSHOT_PATH)
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH)
    parser.add_argument("--csv-dir", type=Path, default=DEFAULT_CSV_DIR)
    parser.add_argument("--csv-only", action="store_true", help="Verify offline strictly from checked-in CSVs without reading SQLite")
    parser.add_argument("--out", type=Path, default=None, help="Optional path to write verification JSON (e.g. /tmp/verify.json)")
    args = parser.parse_args()

    report = run_verification(
        protocol_path=args.protocol,
        meta_path=args.meta,
        snapshot_path=args.snapshot,
        db_path=args.db_path,
        csv_dir=args.csv_dir,
        report_out=args.out,
        csv_only=args.csv_only,
    )
    _print_summary(report)
    return 0 if report["validity_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
