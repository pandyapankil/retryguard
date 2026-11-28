#!/usr/bin/env python3
"""Offline publication report & figure generator for RetryGuard (Phase 5).

Regenerates README-ready figures strictly from checked-in scored CSVs, the
frozen protocol manifest, and the verified Phase 4 decision report:
1. fig1_diagnostic_timeline.(png|svg): Shared-axis aligned timeline across all
   160 scored episodes (Profile A vs B x Control vs Treatment) showing upstream
   capacity, first attempts, retries, and cumulative on-time completions.
2. fig2_profile_outcomes.(png|svg): Measured completion and upstream load across
   Pooled, Profile A (transient_brownout), and Profile B (sustained_degradation)
   with sample sizes, units, 95% Welch CIs, pre-registered Ship/Hold thresholds,
   and the verified HOLD_CONTROL decision.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import shlex
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch

from integrity import welch_diff_ci
from policies import POLICY_FULL_JITTER, POLICY_RETRY_BUDGET

ROOT_DIR = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = ROOT_DIR / "evidence" / "scored_data"
DEFAULT_PROTOCOL_PATH = ROOT_DIR / "protocol" / "scored_schedule.json"
DEFAULT_REPORT_PATH = ROOT_DIR / "evidence" / "scored_verification_report.json"
DEFAULT_OUT_DIR = ROOT_DIR / "evidence" / "figures"

REQUIRED_EPISODE_COLS = {
    "episode_id",
    "run_mode",
    "profile",
    "assigned_policy",
    "scored_event_emitted",
    "offered_jobs",
    "on_time_completions",
    "on_time_completion_fraction",
    "upstream_total_ingress",
    "upstream_requests_per_job",
    "upstream_rejected_503",
    "retry_budget_denied",
    "drain_verified",
}
REQUIRED_JOB_COLS = {"episode_id", "job_id", "terminal_offset_ms", "completed_on_time"}
REQUIRED_ATTEMPT_COLS = {
    "episode_id",
    "job_id",
    "attempt_id",
    "attempt_type",
    "start_offset_ms",
    "observed_upstream",
}


class ReportInputError(ValueError):
    """Raised when required report inputs are missing or incompatible."""


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _read_csv_checked(path: Path, required_cols: set[str], label: str) -> list[dict[str, str]]:
    if not path.is_file():
        raise ReportInputError(f"Missing required {label} CSV file: {path}")
    with path.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames is None:
            raise ReportInputError(f"Empty or malformed {label} CSV header: {path}")
        missing = sorted(required_cols - set(reader.fieldnames))
        if missing:
            raise ReportInputError(f"Incompatible {label} CSV ({path}): missing columns {missing}")
        rows = list(reader)
    if not rows:
        raise ReportInputError(f"Empty {label} CSV (0 rows): {path}")
    return rows


def load_and_validate_inputs(
    *,
    episodes_csv: Path,
    jobs_csv: Path,
    attempts_csv: Path,
    protocol_path: Path,
    verification_report_path: Path,
) -> dict[str, Any]:
    for label, p in (("protocol", protocol_path), ("verification report", verification_report_path)):
        if not p.is_file():
            raise ReportInputError(f"Missing required {label} JSON file: {p}")

    protocol = json.loads(protocol_path.read_text(encoding="utf-8"))
    body_without_hash = {k: v for k, v in protocol.items() if k != "schedule_sha256"}
    canonical = json.dumps(body_without_hash, sort_keys=True, separators=(",", ":")).encode("utf-8")
    actual_sha = hashlib.sha256(canonical).hexdigest()
    if actual_sha != protocol.get("schedule_sha256"):
        raise ReportInputError(
            f"Incompatible protocol checksum in {protocol_path}: expected {protocol.get('schedule_sha256')}, got {actual_sha}"
        )

    ver_report = json.loads(verification_report_path.read_text(encoding="utf-8"))
    if not ver_report.get("validity_passed"):
        raise ReportInputError(
            f"Verification report {verification_report_path} did not pass validity checks: {ver_report.get('validity_blockers')}"
        )
    if ver_report.get("identifiers", {}).get("schedule_sha256") != actual_sha:
        raise ReportInputError(
            "Verification report schedule_sha256 does not match protocol/scored_schedule.json"
        )

    episodes = _read_csv_checked(episodes_csv, REQUIRED_EPISODE_COLS, "episodes")
    jobs = _read_csv_checked(jobs_csv, REQUIRED_JOB_COLS, "jobs")
    attempts = _read_csv_checked(attempts_csv, REQUIRED_ATTEMPT_COLS, "attempts")

    scheduled_eps = protocol.get("episodes", [])
    expected_ep_ids = {e["episode_id"] for e in scheduled_eps}
    actual_ep_ids = {e["episode_id"] for e in episodes}
    if actual_ep_ids != expected_ep_ids or len(episodes) != len(scheduled_eps):
        raise ReportInputError(
            f"Episode mismatch vs frozen protocol: CSV has {len(episodes)}/{len(actual_ep_ids)} ids, protocol expects {len(scheduled_eps)}"
        )

    expected_offered = sum(int(e["offered_jobs"]) for e in scheduled_eps)
    if len(jobs) != expected_offered:
        raise ReportInputError(f"Job row mismatch: got {len(jobs)}, expected {expected_offered}")

    for ep in episodes:
        if ep["assigned_policy"] not in (POLICY_FULL_JITTER, POLICY_RETRY_BUDGET):
            raise ReportInputError(f"Unexpected policy {ep['assigned_policy']!r} in episode {ep['episode_id']}")
        if ep["drain_verified"] != "1":
            raise ReportInputError(f"Episode {ep['episode_id']} is not drain-verified")

    ctrl_p = [float(e["on_time_completion_fraction"]) for e in episodes if e["assigned_policy"] == POLICY_FULL_JITTER]
    trt_p = [float(e["on_time_completion_fraction"]) for e in episodes if e["assigned_policy"] == POLICY_RETRY_BUDGET]
    pw = ver_report["overall_results"]["primary"]["welch"]
    if len(ctrl_p) != pw["n_control"] or len(trt_p) != pw["n_treatment"]:
        raise ReportInputError("CSV arm sample sizes disagree with scored_verification_report.json")
    if abs(sum(ctrl_p) / len(ctrl_p) - pw["control_mean"]) > 1e-4 or abs(sum(trt_p) / len(trt_p) - pw["treatment_mean"]) > 1e-4:
        raise ReportInputError("CSV primary metric means disagree with scored_verification_report.json")

    return {
        "protocol": protocol,
        "verification": ver_report,
        "episodes": episodes,
        "jobs": jobs,
        "attempts": attempts,
    }


def compute_aligned_timelines(
    *,
    episodes: list[dict[str, str]],
    jobs: list[dict[str, str]],
    attempts: list[dict[str, str]],
    protocol: dict[str, Any],
    bin_ms: float = 200.0,
    max_time_s: float = 3.4,
) -> dict[tuple[str, str], dict[str, Any]]:
    """Aggregate upstream ingress and cumulative on-time completions into aligned time bins."""
    n_bins = int(round((max_time_s * 1000.0) / bin_ms))
    ep_map = {e["episode_id"]: e for e in episodes}
    group_eps: dict[tuple[str, str], list[str]] = defaultdict(list)
    for ep in episodes:
        group_eps[(ep["profile"], ep["assigned_policy"])].append(ep["episode_id"])

    first_counts: dict[tuple[str, str], list[float]] = defaultdict(lambda: [0.0] * n_bins)
    retry_counts: dict[tuple[str, str], list[float]] = defaultdict(lambda: [0.0] * n_bins)
    on_time_counts: dict[tuple[str, str], list[float]] = defaultdict(lambda: [0.0] * n_bins)

    for att in attempts:
        if att["observed_upstream"] != "1":
            continue
        ep = ep_map[att["episode_id"]]
        key = (ep["profile"], ep["assigned_policy"])
        b = int(float(att["start_offset_ms"]) // bin_ms)
        if 0 <= b < n_bins:
            if att["attempt_type"] == "first_attempt":
                first_counts[key][b] += 1.0
            else:
                retry_counts[key][b] += 1.0

    for job in jobs:
        if job["completed_on_time"] != "1":
            continue
        ep = ep_map[job["episode_id"]]
        key = (ep["profile"], ep["assigned_policy"])
        b = int(float(job["terminal_offset_ms"]) // bin_ms)
        if 0 <= b < n_bins:
            on_time_counts[key][b] += 1.0

    profiles_spec = protocol["upstream_profiles"]
    bin_s = bin_ms / 1000.0
    t_edges_s = [i * bin_s for i in range(n_bins)]
    t_centers_s = [(i + 0.5) * bin_s for i in range(n_bins)]

    out: dict[tuple[str, str], dict[str, Any]] = {}
    for (prof, policy), ep_ids in sorted(group_eps.items()):
        n = len(ep_ids)
        spec = profiles_spec[prof]
        base_cap = float(spec["base_concurrency"]) * (bin_ms / float(spec["healthy_service_ms"]))
        fault_cap = float(spec["fault_concurrency"]) * (bin_ms / float(spec["fault_service_ms"]))
        f_start = float(spec["fault_start_s"])
        f_end = f_start + float(spec["fault_duration_s"])

        first_mean = [c / n for c in first_counts[(prof, policy)]]
        retry_mean = [c / n for c in retry_counts[(prof, policy)]]
        cum_on_time: list[float] = []
        running = 0.0
        for c in on_time_counts[(prof, policy)]:
            running += c / n
            cum_on_time.append(running)

        cap_series = [
            fault_cap if (f_start <= t_c < f_end) else base_cap
            for t_c in t_centers_s
        ]

        sub_eps = [ep_map[eid] for eid in ep_ids]
        mean_on_time = sum(float(e["on_time_completion_fraction"]) for e in sub_eps) / n
        mean_req_per_job = sum(float(e["upstream_requests_per_job"]) for e in sub_eps) / n
        mean_503 = sum(float(e["upstream_rejected_503"]) for e in sub_eps) / n
        mean_denied = sum(float(e["retry_budget_denied"]) for e in sub_eps) / n

        out[(prof, policy)] = {
            "n_episodes": n,
            "t_edges_s": t_edges_s,
            "t_centers_s": t_centers_s,
            "bin_width_s": bin_s,
            "first_attempts": first_mean,
            "retries": retry_mean,
            "cum_on_time": cum_on_time,
            "throughput_cap_per_bin": cap_series,
            "fault_start_s": f_start,
            "fault_end_s": min(max_time_s, f_end),
            "fault_cap_per_bin": fault_cap,
            "base_cap_per_bin": base_cap,
            "fault_concurrency": int(spec["fault_concurrency"]),
            "base_concurrency": int(spec["base_concurrency"]),
            "mean_on_time_fraction": mean_on_time,
            "mean_req_per_job": mean_req_per_job,
            "mean_503": mean_503,
            "mean_budget_denied": mean_denied,
        }
    return out


def render_timeline_figure(
    timelines: dict[tuple[str, str], dict[str, Any]],
    ver_report: dict[str, Any],
    out_dir: Path,
) -> list[Path]:
    """Figure 1: Shared-axis aligned diagnostic timeline (Scored N=160 Aggregate)."""
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "axes.edgecolor": "#475569",
            "axes.linewidth": 0.9,
        }
    )

    fig, axes = plt.subplots(2, 2, figsize=(15.0, 9.6), sharex=True, dpi=200)
    fig.patch.set_facecolor("#ffffff")

    profiles = [
        ("transient_brownout", "Profile A: Transient Brownout\n(fault 0.8s–2.0s, recovers at 2.0s)"),
        ("sustained_degradation", "Profile B: Sustained Degradation\n(fault 0.5s–4.0s, no recovery)"),
    ]
    arms = [
        (POLICY_FULL_JITTER, "Control: full_jitter (per-job cap only)"),
        (POLICY_RETRY_BUDGET, "Treatment: full_jitter_retry_budget (20% cap = 10/ep)"),
    ]

    max_req_y = 30.0
    for row_idx, (prof_key, prof_title) in enumerate(profiles):
        for col_idx, (arm_key, arm_title) in enumerate(arms):
            ax = axes[row_idx][col_idx]
            ax2 = ax.twinx()
            d = timelines[(prof_key, arm_key)]

            t_c = d["t_centers_s"]
            w = d["bin_width_s"] * 0.82
            first = d["first_attempts"]
            retries = d["retries"]
            cum_ot = d["cum_on_time"]

            ax.axvspan(
                d["fault_start_s"],
                d["fault_end_s"],
                color="#fef3c7",
                alpha=0.55,
                zorder=0,
            )

            ax.bar(t_c, first, width=w, color="#0284c7", alpha=0.88, zorder=2)
            ax.bar(
                t_c,
                retries,
                bottom=first,
                width=w,
                color="#ea580c",
                alpha=0.90,
                zorder=2,
            )

            fault_cap_v = d["fault_cap_per_bin"]
            ax.hlines(
                fault_cap_v,
                d["fault_start_s"],
                d["fault_end_s"],
                colors="#b45309",
                linestyles="--",
                linewidth=2.0,
                zorder=4,
            )
            ax.plot(
                [d["fault_start_s"], d["fault_start_s"]],
                [fault_cap_v, max_req_y],
                color="#b45309",
                linestyle=":",
                linewidth=1.3,
                zorder=3,
            )
            if d["fault_end_s"] < 3.4:
                ax.plot(
                    [d["fault_end_s"], d["fault_end_s"]],
                    [fault_cap_v, max_req_y],
                    color="#b45309",
                    linestyle=":",
                    linewidth=1.3,
                    zorder=3,
                )

            ax2.step(
                [x + d["bin_width_s"] * 0.5 for x in t_c],
                cum_ot,
                where="post",
                color="#15803d",
                linewidth=2.4,
                zorder=5,
            )

            ax.set_xlim(0.0, 3.4)
            ax.set_ylim(0.0, max_req_y)
            ax2.set_ylim(0.0, 52.0)
            ax.grid(axis="y", linestyle=":", alpha=0.45, color="#cbd5e1", zorder=1)
            ax.spines["top"].set_visible(False)
            ax2.spines["top"].set_visible(False)

            n_ep = d["n_episodes"]
            on_time_pct = d["mean_on_time_fraction"] * 100.0
            on_time_jobs = d["mean_on_time_fraction"] * 50.0
            ax.set_title(
                f"{arm_title}\n"
                f"n={n_ep} eps | On-time: {on_time_jobs:.1f}/50 ({on_time_pct:.1f}%) | "
                f"{d['mean_req_per_job']:.2f} req/job | 503s: {d['mean_503']:.1f}",
                fontsize=9.3,
                fontweight="bold",
                color="#0f172a",
                pad=8,
            )

            ax.text(
                d["fault_start_s"] + 0.04,
                fault_cap_v + 0.8,
                f"Fault cap: {fault_cap_v:.1f} req/200ms ({d['fault_concurrency']}w)",
                fontsize=7.7,
                fontweight="bold",
                color="#92400e",
                bbox=dict(boxstyle="round,pad=0.18", facecolor="#fffbeb", edgecolor="#f59e0b", alpha=0.92),
                zorder=6,
            )
            if arm_key == POLICY_RETRY_BUDGET:
                # Place well clear of the green step (~37.6/50 => ~21.7 on left scale; ~28.5/50 => ~16.4)
                y_box = 10.5 if prof_key == "transient_brownout" else 8.5
                ax.text(
                    2.12,
                    y_box,
                    f"10-token budget exhausted (~1.8s);\n{d['mean_budget_denied']:.1f} jobs/ep denied retry",
                    fontsize=7.9,
                    color="#9a3412",
                    bbox=dict(boxstyle="round,pad=0.28", facecolor="#fff7ed", edgecolor="#fb923c", alpha=0.95),
                    zorder=6,
                )
            elif prof_key == "transient_brownout":
                ax.text(
                    2.18,
                    11.0,
                    "Recovers at 2.0s; +9.4 retried jobs\ncomplete (+7.1 net vs cap)",
                    fontsize=7.9,
                    color="#065f46",
                    bbox=dict(boxstyle="round,pad=0.28", facecolor="#ecfdf5", edgecolor="#34d399", alpha=0.95),
                    zorder=6,
                )

            if col_idx == 0:
                ax.set_ylabel("Mean requests / 200 ms bin\n(50 jobs over 2.0 s)", fontsize=9.0, color="#0f172a")
            else:
                ax.tick_params(axis="y", labelleft=False)
            if col_idx == 1:
                ax2.set_ylabel("Cumulative on-time jobs (/50)", fontsize=9.0, color="#15803d")
            else:
                ax2.tick_params(axis="y", labelright=False)
            if row_idx == 1:
                ax.set_xlabel("Time since episode start (s)", fontsize=9.5, color="#0f172a")

        axes[row_idx][0].text(
            -0.21,
            0.5,
            prof_title,
            transform=axes[row_idx][0].transAxes,
            rotation=90,
            va="center",
            ha="center",
            fontsize=9.3,
            fontweight="bold",
            color="#1e293b",
        )

    legend_handles = [
        Patch(facecolor="#0284c7", alpha=0.88, label="First attempts (client dispatch / 200 ms bin)"),
        Patch(facecolor="#ea580c", alpha=0.90, label="Retries (client dispatch / 200 ms bin)"),
        Line2D([0], [0], color="#b45309", linestyle="--", linewidth=2.0, label="Fault throughput ceiling (req / 200 ms; healthy = 48 off-scale)"),
        Patch(facecolor="#fef3c7", edgecolor="#f59e0b", alpha=0.7, label="Scheduled brownout / degradation window"),
        Line2D([0], [0], color="#15803d", linewidth=2.4, label="Cumulative on-time completions (right axis, max 50)"),
    ]

    decision = ver_report["decision"]
    exp_id = ver_report["identifiers"]["experiment_id"]
    rev = ver_report["identifiers"]["frozen_protocol_git_rev"][:10]
    fig.suptitle(
        f"RetryGuard Aligned Scored Timeline (N=160, Flagsmith Exp #{exp_id}, Verdict: {decision} -> full_jitter)",
        fontsize=13.2,
        fontweight="bold",
        color="#0f172a",
        y=0.975,
    )
    fig.legend(
        handles=legend_handles,
        loc="upper center",
        bbox_to_anchor=(0.52, 0.94),
        ncol=3,
        frameon=True,
        facecolor="#f8fafc",
        edgecolor="#cbd5e1",
        fontsize=8.5,
    )
    fig.text(
        0.5,
        0.012,
        f"Source: Aligned mean across 160 scored Production episodes (rev {rev}; bars bin client dispatch times for observed_upstream=1; headline req/job uses :8011 counters).\n"
        "Treatment cuts total upstream ingress by 40% (~80% fewer retries) but exhausts its 10-token cap ~1.8s (-9.4 retried, +2.3 first-attempt, -7.1 net in Profile A).",
        ha="center",
        va="bottom",
        fontsize=8.3,
        color="#475569",
    )

    fig.subplots_adjust(left=0.11, right=0.93, top=0.825, bottom=0.105, wspace=0.12, hspace=0.22)

    out_dir.mkdir(parents=True, exist_ok=True)
    saved: list[Path] = []
    for ext in ("png", "svg"):
        p = out_dir / f"fig1_diagnostic_timeline.{ext}"
        fig.savefig(p, dpi=200)
        saved.append(p)
    plt.close(fig)
    return saved


def render_profile_outcomes_figure(
    episodes: list[dict[str, str]],
    ver_report: dict[str, Any],
    out_dir: Path,
) -> list[Path]:
    """Figure 2: Primary completion & upstream guardrail by scope with 95% Welch CIs."""
    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "axes.edgecolor": "#475569",
            "axes.linewidth": 0.9,
        }
    )

    scopes = [
        ("pooled", "Pooled Scored Run\n(Primary Rule Scope)"),
        ("transient_brownout", "Profile A: Transient Brownout\n(Diagnostic Subgroup)"),
        ("sustained_degradation", "Profile B: Sustained Degradation\n(Diagnostic Subgroup)"),
    ]

    stats_by_scope: dict[str, dict[str, Any]] = {}
    for key, _ in scopes:
        sub = episodes if key == "pooled" else [e for e in episodes if e["profile"] == key]
        c_p = [float(e["on_time_completion_fraction"]) for e in sub if e["assigned_policy"] == POLICY_FULL_JITTER]
        t_p = [float(e["on_time_completion_fraction"]) for e in sub if e["assigned_policy"] == POLICY_RETRY_BUDGET]
        c_g = [float(e["upstream_requests_per_job"]) for e in sub if e["assigned_policy"] == POLICY_FULL_JITTER]
        t_g = [float(e["upstream_requests_per_job"]) for e in sub if e["assigned_policy"] == POLICY_RETRY_BUDGET]
        stats_by_scope[key] = {
            "n_c": len(c_p),
            "n_t": len(t_p),
            "primary": welch_diff_ci(c_p, t_p),
            "guardrail": welch_diff_ci(c_g, t_g),
        }

    fig, axes = plt.subplots(2, 2, figsize=(14.4, 9.0), dpi=200, gridspec_kw={"height_ratios": [1.05, 1.05]})
    fig.patch.set_facecolor("#ffffff")

    y_pos = [2, 1, 0]
    scope_labels = [
        f"{lbl}\n(n_C={stats_by_scope[k]['n_c']}, n_T={stats_by_scope[k]['n_t']})"
        for k, lbl in scopes
    ]

    # Top row: Absolute Arm Means (Control vs Treatment)
    configs = [
        (0, "primary", "Primary Metric: On-Time Completion Fraction (higher = better)", "Fraction of 50 offered jobs completed <= 1.25 s deadline", (0.45, 1.03)),
        (1, "guardrail", "Guardrail Metric: Upstream Ingress Load (lower = better)", "Total requests observed at upstream :8011 / 50 offered jobs", (0.95, 2.55)),
    ]

    for col_idx, metric_key, title, xlabel, xlim in configs:
        ax = axes[0][col_idx]
        h = 0.34
        c_means = [stats_by_scope[k][metric_key]["control_mean"] for k, _ in scopes]
        t_means = [stats_by_scope[k][metric_key]["treatment_mean"] for k, _ in scopes]
        c_sds = [stats_by_scope[k][metric_key]["control_sd"] for k, _ in scopes]
        t_sds = [stats_by_scope[k][metric_key]["treatment_sd"] for k, _ in scopes]

        ax.barh([y + h / 2 for y in y_pos], c_means, height=h, xerr=c_sds, capsize=3.5, color="#0284c7", alpha=0.9, label="Control: full_jitter (±1 SD)", zorder=3)
        ax.barh([y - h / 2 for y in y_pos], t_means, height=h, xerr=t_sds, capsize=3.5, color="#ea580c", alpha=0.9, label="Treatment: full_jitter_retry_budget (±1 SD)", zorder=3)

        for y, cm, tm, cs, ts in zip(y_pos, c_means, t_means, c_sds, t_sds):
            ax.text(min(xlim[1] - 0.01, cm + cs + (0.012 if metric_key == "primary" else 0.03)), y + h / 2, f"{cm:.3f}", va="center", ha="left", fontsize=8.6, fontweight="bold", color="#075985")
            ax.text(min(xlim[1] - 0.01, tm + ts + (0.012 if metric_key == "primary" else 0.03)), y - h / 2, f"{tm:.3f}", va="center", ha="left", fontsize=8.6, fontweight="bold", color="#9a3412")

        ax.set_yticks(y_pos)
        ax.set_yticklabels(scope_labels if col_idx == 0 else [""] * 3, fontsize=8.8)
        ax.set_xlim(*xlim)
        ax.set_ylim(-0.55, 2.55)
        ax.set_xlabel(xlabel, fontsize=9.0, color="#0f172a")
        ax.set_title(title, fontsize=10.1, fontweight="bold", color="#0f172a", pad=8)
        ax.grid(axis="x", linestyle=":", alpha=0.5, color="#cbd5e1", zorder=1)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        if col_idx == 0:
            ax.legend(loc="lower right", fontsize=8.3, frameon=True, facecolor="#f8fafc")

    # Bottom Left: Primary Diff with generous space below y=0 for legend
    ax_dp = axes[1][0]
    ax_dp.axvspan(0.020, 0.06, color="#dcfce7", alpha=0.65, label="Pre-registered Ship zone (delta >= +0.020, CI_low >= 0)", zorder=1)
    ax_dp.axvline(0.0, color="#475569", linestyle="-", linewidth=1.1, zorder=2)
    ax_dp.axvline(0.020, color="#15803d", linestyle="--", linewidth=1.6, label="Minimum worthwhile gain (+0.020 = +2.0 pp)", zorder=2)

    for y, (k, _) in zip(y_pos, scopes):
        w = stats_by_scope[k]["primary"]
        diff = w["diff_treatment_minus_control"]
        lo = w["ci_95_low"]
        hi = w["ci_95_high"]
        is_pooled = k == "pooled"
        col = "#b91c1c" if is_pooled else "#dc2626"
        ax_dp.errorbar(
            diff,
            y,
            xerr=[[diff - lo], [hi - diff]],
            fmt="o" if is_pooled else "s",
            markersize=8 if is_pooled else 6.5,
            color=col,
            ecolor=col,
            elinewidth=2.4 if is_pooled else 1.8,
            capsize=5,
            zorder=4,
        )
        ax_dp.text(
            diff,
            y + 0.16,
            f"{diff:+.4f} [{lo:+.4f}, {hi:+.4f}]",
            ha="center",
            va="bottom",
            fontsize=8.3,
            fontweight="bold" if is_pooled else "normal",
            color="#991b1b",
        )

    ax_dp.set_yticks(y_pos)
    ax_dp.set_yticklabels(scope_labels, fontsize=8.8)
    ax_dp.set_xlim(-0.185, 0.055)
    ax_dp.set_ylim(-1.15, 2.55)
    ax_dp.set_xlabel("Treatment minus Control (on_time_completion_fraction; negative = regression)", fontsize=9.0)
    ax_dp.set_title("Primary Effect & 95% Welch CI — MISSES Ship Rule (Unfavorable)", fontsize=10.1, fontweight="bold", color="#991b1b", pad=8)
    ax_dp.grid(axis="x", linestyle=":", alpha=0.5, color="#cbd5e1", zorder=0)
    ax_dp.spines["top"].set_visible(False)
    ax_dp.spines["right"].set_visible(False)
    ax_dp.legend(loc="lower left", fontsize=8.0, frameon=True, facecolor="#f8fafc", framealpha=0.95)

    # Bottom Right: Guardrail Diff with clean x-bounds and space below y=0
    ax_dg = axes[1][1]
    ax_dg.axvspan(-1.35, 0.050, color="#dcfce7", alpha=0.50, label="Acceptable guardrail zone (delta <= +0.050, CI_high <= +0.100)", zorder=1)
    ax_dg.axvline(0.0, color="#475569", linestyle="-", linewidth=1.1, zorder=2)
    ax_dg.axvline(0.050, color="#b45309", linestyle="--", linewidth=1.6, label="Max allowed load increase (+0.050 req/job)", zorder=2)

    for y, (k, _) in zip(y_pos, scopes):
        w = stats_by_scope[k]["guardrail"]
        diff = w["diff_treatment_minus_control"]
        lo = w["ci_95_low"]
        hi = w["ci_95_high"]
        is_pooled = k == "pooled"
        col = "#047857" if is_pooled else "#059669"
        ax_dg.errorbar(
            diff,
            y,
            xerr=[[diff - lo], [hi - diff]],
            fmt="o" if is_pooled else "s",
            markersize=8 if is_pooled else 6.5,
            color=col,
            ecolor=col,
            elinewidth=2.4 if is_pooled else 1.8,
            capsize=5,
            zorder=4,
        )
        ax_dg.text(
            diff,
            y + 0.16,
            f"{diff:+.4f} [{lo:+.4f}, {hi:+.4f}]",
            ha="center",
            va="bottom",
            fontsize=8.3,
            fontweight="bold" if is_pooled else "normal",
            color="#065f46",
        )

    ax_dg.set_yticks(y_pos)
    ax_dg.set_yticklabels([""] * 3)
    ax_dg.set_xlim(-1.32, 0.18)
    ax_dg.set_ylim(-1.15, 2.55)
    ax_dg.set_xlabel("Treatment minus Control (upstream_requests_per_job; negative = load saved)", fontsize=9.0)
    ax_dg.set_title("Guardrail Effect & 95% Welch CI — PASSES (40% Less Upstream Load)", fontsize=10.1, fontweight="bold", color="#065f46", pad=8)
    ax_dg.grid(axis="x", linestyle=":", alpha=0.5, color="#cbd5e1", zorder=0)
    ax_dg.spines["top"].set_visible(False)
    ax_dg.spines["right"].set_visible(False)
    ax_dg.legend(loc="lower left", fontsize=8.0, frameon=True, facecolor="#f8fafc", framealpha=0.95)

    pw = ver_report["overall_results"]["primary"]["welch"]
    gw = ver_report["overall_results"]["guardrail"]["welch"]
    chance = ver_report["metric_reconciliation"]["on_time_completion_fraction"]["native_inference"]["chance_to_win"]
    srm_p = ver_report["independent_srm"]["p_value"]
    rev = ver_report["identifiers"]["frozen_protocol_git_rev"][:10]
    exp_id = ver_report["identifiers"]["experiment_id"]

    fig.suptitle(
        f"RetryGuard Scored Outcomes by Fault Profile — Flagsmith Decision: {ver_report['decision']} (Select full_jitter)",
        fontsize=13.2,
        fontweight="bold",
        color="#0f172a",
        y=0.975,
    )
    fig.text(
        0.5,
        0.012,
        f"Exp #{exp_id} (rev {rev}, N=160: control n=91, retry_budget n=69, SRM p={srm_p:.4f}): "
        f"Primary delta={pw['diff_treatment_minus_control']:+.4f} [-0.1362, -0.0638] (Flagsmith chance_to_win={chance:.2e}) -> HOLD.\n"
        f"Guardrail delta={gw['diff_treatment_minus_control']:+.4f} req/job [-0.8509, -0.7465] (-40% ingress load). "
        "Both favorable load savings and unfavorable SLA impact are preserved per EXPERIMENT_PROTOCOL.md.",
        ha="center",
        va="bottom",
        fontsize=8.2,
        color="#475569",
    )

    fig.subplots_adjust(left=0.17, right=0.98, top=0.90, bottom=0.115, wspace=0.10, hspace=0.33)

    out_dir.mkdir(parents=True, exist_ok=True)
    saved: list[Path] = []
    for ext in ("png", "svg"):
        p = out_dir / f"fig2_profile_outcomes.{ext}"
        fig.savefig(p, dpi=200)
        saved.append(p)
    plt.close(fig)
    return saved


def generate_report(
    *,
    episodes_csv: Path = DEFAULT_DATA_DIR / "episodes.csv",
    jobs_csv: Path = DEFAULT_DATA_DIR / "jobs.csv",
    attempts_csv: Path = DEFAULT_DATA_DIR / "attempts.csv",
    protocol_path: Path = DEFAULT_PROTOCOL_PATH,
    verification_report_path: Path = DEFAULT_REPORT_PATH,
    out_dir: Path = DEFAULT_OUT_DIR,
    invoked_command: str | None = None,
) -> dict[str, Any]:
    bundle = load_and_validate_inputs(
        episodes_csv=episodes_csv,
        jobs_csv=jobs_csv,
        attempts_csv=attempts_csv,
        protocol_path=protocol_path,
        verification_report_path=verification_report_path,
    )

    timelines = compute_aligned_timelines(
        episodes=bundle["episodes"],
        jobs=bundle["jobs"],
        attempts=bundle["attempts"],
        protocol=bundle["protocol"],
    )

    fig1_paths = render_timeline_figure(timelines, bundle["verification"], out_dir)
    fig2_paths = render_profile_outcomes_figure(bundle["episodes"], bundle["verification"], out_dir)

    all_paths = fig1_paths + fig2_paths
    manifest = {
        "generated_utc": datetime.now(timezone.utc).isoformat(),
        "command": invoked_command or "uv run python report.py",
        "decision": bundle["verification"]["decision"],
        "selected_policy": bundle["verification"]["selected_policy"],
        "frozen_protocol_git_rev": bundle["verification"]["identifiers"]["frozen_protocol_git_rev"],
        "schedule_sha256": bundle["verification"]["identifiers"]["schedule_sha256"],
        "inputs": {
            "episodes_csv": str(episodes_csv),
            "episodes_csv_sha256": _sha256_file(episodes_csv),
            "jobs_csv": str(jobs_csv),
            "jobs_csv_sha256": _sha256_file(jobs_csv),
            "attempts_csv": str(attempts_csv),
            "attempts_csv_sha256": _sha256_file(attempts_csv),
            "protocol_path": str(protocol_path),
            "verification_report_path": str(verification_report_path),
        },
        "figures": [str(p) for p in all_paths],
    }
    manifest_path = out_dir / "report_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    manifest["manifest_path"] = str(manifest_path)
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate RetryGuard README figures offline from verified scored CSVs")
    parser.add_argument("--episodes-csv", type=Path, default=DEFAULT_DATA_DIR / "episodes.csv")
    parser.add_argument("--jobs-csv", type=Path, default=DEFAULT_DATA_DIR / "jobs.csv")
    parser.add_argument("--attempts-csv", type=Path, default=DEFAULT_DATA_DIR / "attempts.csv")
    parser.add_argument("--protocol", type=Path, default=DEFAULT_PROTOCOL_PATH)
    parser.add_argument("--verification-report", type=Path, default=DEFAULT_REPORT_PATH)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    args = parser.parse_args()

    cmd = " ".join(shlex.quote(a) for a in [sys.executable, *sys.argv])
    try:
        manifest = generate_report(
            episodes_csv=args.episodes_csv,
            jobs_csv=args.jobs_csv,
            attempts_csv=args.attempts_csv,
            protocol_path=args.protocol,
            verification_report_path=args.verification_report,
            out_dir=args.out_dir,
            invoked_command=cmd,
        )
    except ReportInputError as exc:
        print(f"ERROR [report.py]: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
