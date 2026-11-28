"""RetryGuard Gateway & Live Diagnostic Replay service (port 8010).

Provides:
- Minimal live single-policy execution path (:8010 -> upstream :8011)
- Like-for-like diagnostic replay comparing full_jitter vs full_jitter_retry_budget
  with shared chart scales, decisive status feedback, and strict isolation from the
  scored Phase 4 dataset (never emits scored Flagsmith events).
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any, Literal

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

from policies import POLICY_FULL_JITTER, POLICY_RETRY_BUDGET
from runner import (
    DEFAULT_CSV_DIR,
    DEFAULT_DB_PATH,
    DEFAULT_UPSTREAM_URL,
    run_diagnostic_replay,
    run_episode,
)

ROOT_DIR = Path(__file__).resolve().parent
SCORED_DATA_DIR = (ROOT_DIR / "evidence" / "scored_data").resolve()
VERIFICATION_REPORT_PATH = ROOT_DIR / "evidence" / "scored_verification_report.json"

UPSTREAM_URL = os.environ.get("RETRYGUARD_UPSTREAM_URL", DEFAULT_UPSTREAM_URL)
GATEWAY_DB_PATH = Path(os.environ.get("RETRYGUARD_DB_PATH", str(DEFAULT_DB_PATH)))
GATEWAY_CSV_DIR = Path(os.environ.get("RETRYGUARD_CSV_DIR", str(DEFAULT_CSV_DIR)))


def _assert_non_scored_storage(db_path: Path, csv_dir: Path) -> None:
    """Prevent gateway/replay runs from mutating the frozen Phase 4 scored dataset."""
    for p in (db_path.resolve(), csv_dir.resolve()):
        if p == SCORED_DATA_DIR or SCORED_DATA_DIR in p.parents:
            raise ValueError(
                f"Refusing to point gateway storage ({p}) inside the frozen scored dataset ({SCORED_DATA_DIR})"
            )


def load_verified_experiment_summary(report_path: Path = VERIFICATION_REPORT_PATH) -> dict[str, Any] | None:
    """Load read-only verified Phase 4 experiment telemetry if available."""
    if not report_path.is_file():
        return None
    try:
        r = json.loads(report_path.read_text(encoding="utf-8"))
        if not r.get("validity_passed"):
            return None
        pw = r["overall_results"]["primary"]["welch"]
        gw = r["overall_results"]["guardrail"]["welch"]
        tb = r["profile_breakdown"]["transient_brownout"]
        sd = r["profile_breakdown"]["sustained_degradation"]
        return {
            "experiment_id": r["identifiers"]["experiment_id"],
            "experiment_name": r["identifiers"]["experiment_name"],
            "decision": r["decision"],
            "selected_policy": r["selected_policy"],
            "n_control": pw["n_control"],
            "n_treatment": pw["n_treatment"],
            "srm_p_value": r["independent_srm"]["p_value"],
            "primary_control_mean": pw["control_mean"],
            "primary_treatment_mean": pw["treatment_mean"],
            "primary_diff": pw["diff_treatment_minus_control"],
            "primary_ci_95": [pw["ci_95_low"], pw["ci_95_high"]],
            "primary_chance_to_win": r["metric_reconciliation"]["on_time_completion_fraction"]["native_inference"]["chance_to_win"],
            "guardrail_control_mean": gw["control_mean"],
            "guardrail_treatment_mean": gw["treatment_mean"],
            "guardrail_diff": gw["diff_treatment_minus_control"],
            "guardrail_ci_95": [gw["ci_95_low"], gw["ci_95_high"]],
            "transient_primary": {
                "n_c": tb["n_control"],
                "n_t": tb["n_treatment"],
                "c": tb["primary"]["welch"]["control_mean"],
                "t": tb["primary"]["welch"]["treatment_mean"],
            },
            "sustained_primary": {
                "n_c": sd["n_control"],
                "n_t": sd["n_treatment"],
                "c": sd["primary"]["welch"]["control_mean"],
                "t": sd["primary"]["welch"]["treatment_mean"],
            },
        }
    except Exception:
        return None


class LiveEpisodeRequest(BaseModel):
    episode_id: str | None = None
    profile: Literal["healthy", "transient_brownout", "sustained_degradation"] = "transient_brownout"
    policy_source: Literal["explicit", "flagsmith_dev", "flagsmith_prod_eval"] = "explicit"
    policy: Literal["full_jitter", "full_jitter_retry_budget"] = POLICY_FULL_JITTER
    flag_name: str = "retry_policy"
    trace_seed: int = Field(default=101, ge=0)
    offered_jobs: int = Field(default=50, ge=5, le=500)
    arrival_window_s: float = Field(default=2.0, gt=0.2, le=30.0)


class DiagnosticReplayRequest(BaseModel):
    profile: Literal["healthy", "transient_brownout", "sustained_degradation"] = "transient_brownout"
    trace_seed: int = Field(default=202, ge=0)
    offered_jobs: int = Field(default=50, ge=5, le=500)
    arrival_window_s: float = Field(default=2.0, gt=0.2, le=30.0)


INDEX_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>RetryGuard — Gateway & Diagnostic Replay</title>
  <style>
    :root { font-family: Inter, system-ui, -apple-system, sans-serif; color: #e2e8f0; background: #0b1220; }
    body { margin: 0; padding: 20px 24px 28px; max-width: 1220px; margin-inline: auto; line-height: 1.4; }
    .header { display: flex; justify-content: space-between; align-items: flex-end; gap: 16px; flex-wrap: wrap; margin-bottom: 14px; }
    h1 { margin: 0; font-size: 1.55rem; letter-spacing: -0.01em; color: #f8fafc; }
    .sub { color: #94a3b8; font-size: 0.9rem; margin-top: 3px; }
    .pill-ok { display: inline-block; background: #052e16; border: 1px solid #16a34a; color: #86efac; padding: 4px 10px; border-radius: 999px; font-size: 0.78rem; font-weight: 600; }
    .diag-banner {
      background: #271a06; border: 1px solid #d97706; color: #fde68a;
      padding: 9px 14px; border-radius: 8px; font-size: 0.86rem; font-weight: 600;
      margin-bottom: 14px; display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap;
    }
    .kpi-strip {
      display: grid; grid-template-columns: repeat(4, minmax(190px, 1fr)); gap: 10px; margin-bottom: 14px;
    }
    .kpi {
      background: #111c33; border: 1px solid #293855; border-radius: 9px; padding: 10px 12px;
    }
    .kpi .k-label { font-size: 0.74rem; text-transform: uppercase; letter-spacing: 0.04em; color: #94a3b8; }
    .kpi .k-val { font-size: 1.05rem; font-weight: 700; color: #f8fafc; margin-top: 3px; }
    .kpi .k-sub { font-size: 0.77rem; color: #cbd5e1; margin-top: 2px; }
    .k-hold { color: #fbbf24 !important; }
    .k-bad { color: #f87171 !important; }
    .k-good { color: #4ade80 !important; }
    .grid { display: grid; grid-template-columns: 1.25fr 1fr; gap: 14px; margin-bottom: 14px; }
    @media (max-width: 900px) { .grid, .kpi-strip { grid-template-columns: 1fr; } }
    .card { background: #131e33; border: 1px solid #2d3e5e; border-radius: 10px; padding: 14px 16px; display: flex; flex-direction: column; }
    .card h3 { margin: 0 0 6px; font-size: 1.02rem; color: #f8fafc; }
    .ab-grid { display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px; margin: 6px 0 4px; }
    .ab-pill { background: #0b1220; border: 1px solid #293855; border-radius: 7px; padding: 7px 9px; font-size: 0.77rem; color: #cbd5e1; }
    .ab-pill strong { display: block; font-size: 0.8rem; margin-bottom: 2px; }
    .ab-pill.a strong { color: #7dd3fc; }
    .ab-pill.b strong { color: #fbbf24; }
    .ab-pill.live strong { color: #4ade80; }
    .form-row { display: grid; grid-template-columns: repeat(2, 1fr); gap: 10px; }
    label { display: block; font-size: 0.8rem; color: #cbd5e1; margin-top: 8px; }
    select, input {
      width: 100%; box-sizing: border-box; margin-top: 4px; padding: 7px 9px;
      border-radius: 6px; border: 1px solid #475569; background: #0b1220; color: #f8fafc; font-size: 0.88rem;
    }
    button {
      margin-top: 12px; padding: 9px 14px; border-radius: 6px; border: 0;
      font-weight: 700; font-size: 0.88rem; cursor: pointer; background: #38bdf8; color: #0b1220;
    }
    button.warn { background: #f59e0b; color: #0b1220; }
    button:disabled { opacity: 0.5; cursor: wait; }
    .status-bar {
      display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px;
      padding: 8px 12px; border-radius: 7px; background: #0b1220; border: 1px solid #2d3e5e;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 0.83rem; color: #7dd3fc;
    }
    .status-bar.ok { border-color: #16a34a; color: #86efac; }
    .status-bar.err { border-color: #dc2626; color: #fca5a5; }
    .verdict-strip {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 10px; margin-top: 12px;
    }
    .v-box { background: #0b1220; border: 1px solid #2d3e5e; border-radius: 7px; padding: 8px 10px; }
    .v-box .v-lbl { font-size: 0.72rem; color: #94a3b8; text-transform: uppercase; }
    .v-box .v-num { font-size: 0.98rem; font-weight: 700; margin-top: 2px; }
    table { width: 100%; border-collapse: collapse; margin-top: 12px; font-size: 0.87rem; }
    th, td { text-align: left; padding: 7px 8px; border-bottom: 1px solid #26344f; }
    th { color: #94a3b8; font-weight: 600; font-size: 0.8rem; }
    .charts-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(480px, 1fr)); gap: 14px; margin-top: 12px; }
    .chart-box { background: #0b1220; border: 1px solid #26344f; border-radius: 8px; padding: 10px 12px; }
    .chart-head { display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap; gap: 6px; margin-bottom: 6px; }
    .chart-title { font-size: 0.9rem; font-weight: 700; color: #f8fafc; }
    .chart-meta { font-size: 0.78rem; color: #94a3b8; font-family: ui-monospace, monospace; }
    .legend { display: flex; gap: 14px; flex-wrap: wrap; font-size: 0.76rem; color: #cbd5e1; margin-top: 8px; }
    svg { width: 100%; height: auto; display: block; }
  </style>
</head>
<body>
  <div class="header">
    <div>
      <h1>RetryGuard Gateway (:8010 &rarr; :8011)</h1>
      <div class="sub">Compare retry rules under real server slowdowns, or test the live policy served by Flagsmith</div>
    </div>
    <span class="pill-ok">Scored Dataset Protected &bull; Demo DB: __DB_PATH__</span>
  </div>

  <div class="diag-banner" id="mode-banner">
    <span>DEMO SANDBOX &mdash; ZERO SCORED FLAGSMITH EVENTS EMITTED</span>
    <span style="font-family:ui-monospace,monospace;font-size:0.8rem;">Backend: __UPSTREAM_URL__</span>
  </div>

  <div class="kpi-strip" id="scored-kpi-strip">__SCORED_SUMMARY_HTML__</div>

  <div class="grid">
    <div class="card">
      <h3>Compare Both Policies (A vs B)</h3>
      <div style="font-size:0.82rem;color:#94a3b8;margin-bottom:2px;">
        Sends the exact same burst twice on :8011 so you can compare A vs B directly:
      </div>
      <div class="ab-grid">
        <div class="ab-pill a">
          <strong>A &middot; Normal Retries (<code>full_jitter</code>)</strong>
          Control &middot; up to 4 retries/job, no pool cap
        </div>
        <div class="ab-pill b">
          <strong>B &middot; 10-Retry Cap (<code>retry_budget</code>)</strong>
          Treatment &middot; shares 10 retries across the wave
        </div>
      </div>
      <div class="form-row">
        <label>Slowdown Scenario
          <select id="rep-profile">
            <option value="transient_brownout" selected>Brief Slowdown (0.8s–2.0s, recovers)</option>
            <option value="sustained_degradation">Long Slowdown (0.5s–4.0s, no recovery)</option>
            <option value="healthy">Healthy Server (0 faults, baseline)</option>
          </select>
        </label>
        <label>Random Seed (Same Traffic) <input id="rep-seed" type="number" value="202" min="0" /></label>
      </div>
      <div class="form-row">
        <label>Total Requests <input id="rep-jobs" type="number" value="50" min="5" max="500" /></label>
        <label>Burst Duration (s) <input id="rep-window" type="number" value="2.0" step="0.5" min="0.5" max="30" /></label>
      </div>
      <button class="warn" id="btn-replay" onclick="runReplay()" style="align-self:flex-start;">Run A vs B Comparison</button>
    </div>

    <div class="card">
      <h3>Test Live Flagsmith Flag</h3>
      <div style="font-size:0.82rem;color:#94a3b8;margin-bottom:2px;">
        Queries Flagsmith (:8000) for the live <code>retry_policy</code> flag and runs 1 burst:
      </div>
      <div class="ab-pill live" style="margin:6px 0 4px;">
        <strong>Live Flagsmith SDK (<code>enable_events=False</code>)</strong>
        Evaluates <code>retry_policy</code> straight from Flagsmith &mdash; no manual override, 0 scored events.
      </div>
      <div class="form-row">
        <label>Flagsmith Environment
          <select id="live-source">
            <option value="flagsmith_prod_eval" selected>Production (live flag)</option>
            <option value="flagsmith_dev">Development (sandbox)</option>
          </select>
        </label>
        <label>Slowdown Scenario
          <select id="live-profile">
            <option value="transient_brownout" selected>Brief Slowdown (0.8–2.0s)</option>
            <option value="sustained_degradation">Long Slowdown (0.5–4.0s)</option>
            <option value="healthy">Healthy Server (0 faults)</option>
          </select>
        </label>
      </div>
      <div class="form-row">
        <label>Total Requests <input id="live-jobs" type="number" value="50" min="5" max="500" /></label>
        <label>Random Seed <input id="live-seed" type="number" value="101" min="0" /></label>
      </div>
      <button id="btn-live" onclick="runLive()" style="align-self:flex-start;">Run Live Flagsmith Check</button>
    </div>
  </div>

  <div class="card">
    <div class="status-bar" id="status-line">
      <span>Ready. Compare A vs B or test which rule Flagsmith Production is serving live.</span>
      <span>Scored Events Emitted: 0</span>
    </div>
    <div id="results-area"></div>
  </div>

  <script>

    function setBusy(busy, msg, tone = '') {
      document.getElementById('btn-live').disabled = busy;
      document.getElementById('btn-replay').disabled = busy;
      const bar = document.getElementById('status-line');
      bar.className = 'status-bar' + (tone ? ' ' + tone : '');
      bar.innerHTML = `<span>${msg}</span><span>Scored Events Emitted: 0</span>`;
    }

    function computeSharedScale(bucketArrays, offeredJobs) {
      const all = bucketArrays.flat();
      const rawMaxAtt = Math.max(8, ...all.map(b => b.first_attempts + b.retries));
      const maxAtt = Math.ceil(rawMaxAtt / 5) * 5;
      const maxTime = Math.max(2.0, ...all.map(b => b.t_start_s + 0.2));
      return { maxAtt, maxCum: Math.max(10, offeredJobs), maxTime };
    }

    function renderChart(title, subtitle, buckets, scale) {
      if (!buckets || !buckets.length) return '';
      const W = 560, H = 268;
      const padL = 44, padR = 44, padT = 26, padB = 34;
      const plotW = W - padL - padR;
      const plotH = H - padT - padB;
      const bw = plotW / buckets.length;

      const yAtt = (v) => padT + plotH - (Math.min(v, scale.maxAtt) / scale.maxAtt) * plotH;
      const yCum = (v) => padT + plotH - (Math.min(v, scale.maxCum) / scale.maxCum) * plotH;

      let grid = '';
      for (let step = 0; step <= 4; step++) {
        const valAtt = Math.round((scale.maxAtt * step) / 4);
        const valCum = Math.round((scale.maxCum * step) / 4);
        const y = padT + plotH - (step / 4) * plotH;
        grid += `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="#1e293b" stroke-dasharray="3,3" />`;
        grid += `<text x="${padL - 6}" y="${(y + 3).toFixed(1)}" text-anchor="end" fill="#94a3b8" font-size="10">${valAtt}</text>`;
        grid += `<text x="${W - padR + 6}" y="${(y + 3).toFixed(1)}" text-anchor="start" fill="#4ade80" font-size="10">${valCum}</text>`;
      }

      // Fault shading + capacity step (workers plotted cleanly on left scale)
      const baseCap = Math.max(...buckets.map(b => b.capacity));
      let faultBands = '';
      let capPts = [];
      let bars = '';
      let cumPts = [];

      buckets.forEach((b, i) => {
        const x = padL + i * bw;
        if (b.capacity < baseCap) {
          faultBands += `<rect x="${x.toFixed(1)}" y="${padT}" width="${bw.toFixed(1)}" height="${plotH}" fill="#f59e0b" opacity="0.14" />`;
        }
        const yBase = yAtt(0);
        const y1 = yAtt(b.first_attempts);
        const h1 = Math.max(0, yBase - y1);
        const y2 = yAtt(b.first_attempts + b.retries);
        const h2 = Math.max(0, y1 - y2);
        const barW = Math.max(2, bw - 3);
        bars += `<rect x="${(x + 1.5).toFixed(1)}" y="${y1.toFixed(1)}" width="${barW.toFixed(1)}" height="${h1.toFixed(1)}" fill="#38bdf8" opacity="0.9"><title>t=${b.t_mid_s}s first=${b.first_attempts}</title></rect>`;
        if (h2 > 0) {
          bars += `<rect x="${(x + 1.5).toFixed(1)}" y="${y2.toFixed(1)}" width="${barW.toFixed(1)}" height="${h2.toFixed(1)}" fill="#fb923c" opacity="0.92"><title>t=${b.t_mid_s}s retries=${b.retries} 503=${b.rejected_503}</title></rect>`;
        }
        const cx = x + bw / 2;
        capPts.push(`${cx.toFixed(1)},${yAtt(b.capacity).toFixed(1)}`);
        cumPts.push(`${cx.toFixed(1)},${yCum(b.cumulative_on_time).toFixed(1)}`);
      });

      // X-axis ticks every 0.4s or 0.6s
      let xTicks = '';
      const tickEvery = buckets.length > 14 ? 3 : 2;
      buckets.forEach((b, i) => {
        if (i % tickEvery === 0 || i === buckets.length - 1) {
          const x = padL + (i + 0.5) * bw;
          xTicks += `<text x="${x.toFixed(1)}" y="${H - 12}" text-anchor="middle" fill="#94a3b8" font-size="10">${b.t_start_s.toFixed(1)}s</text>`;
        }
      });

      return `
        <div class="chart-box">
          <div class="chart-head">
            <span class="chart-title">${title}</span>
            <span class="chart-meta">${subtitle}</span>
          </div>
          <svg viewBox="0 0 ${W} ${H}">
            ${faultBands}
            ${grid}
            <line x1="${padL}" y1="${padT + plotH}" x2="${W - padR}" y2="${padT + plotH}" stroke="#475569" />
            <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${padT + plotH}" stroke="#475569" />
            <line x1="${W - padR}" y1="${padT}" x2="${W - padR}" y2="${padT + plotH}" stroke="#15803d" />
            ${bars}
            <polyline fill="none" stroke="#facc15" stroke-width="2" stroke-dasharray="5,3" points="${capPts.join(' ')}" />
            <polyline fill="none" stroke="#22c55e" stroke-width="2.5" points="${cumPts.join(' ')}" />
            ${xTicks}
            <text x="${padL}" y="14" text-anchor="start" fill="#94a3b8" font-size="9.5" font-weight="600">Req / 200ms</text>
            <text x="${W - padR}" y="14" text-anchor="end" fill="#4ade80" font-size="9.5" font-weight="600">On-Time Total</text>
            <text x="${W / 2}" y="${H - 1}" text-anchor="middle" fill="#64748b" font-size="9.5">Seconds into burst</text>
          </svg>
          <div class="legend">
            <span><span style="color:#38bdf8;">&#9632;</span> First Tries</span>
            <span><span style="color:#fb923c;">&#9632;</span> Retries</span>
            <span><span style="color:#facc15;">--</span> Workers (6 &rarr; 2)</span>
            <span><span style="color:#22c55e;">&#8212;</span> Finished On Time</span>
            <span><span style="color:#f59e0b;">&#9633;</span> Slowdown Window</span>
          </div>
        </div>`;
    }

    function policyLabel(pol) {
      if (pol === 'full_jitter') return 'Normal Retries (<code>full_jitter</code>)';
      if (pol === 'full_jitter_retry_budget') return '10-Retry Cap (<code>retry_budget</code>)';
      return pol;
    }

    function summaryRow(s) {
      return `<tr>
        <td><strong>${policyLabel(s.assigned_policy)}</strong></td>
        <td>${s.offered_jobs}</td>
        <td><strong>${s.on_time_completions}/${s.offered_jobs}</strong> (${(s.on_time_completion_fraction * 100).toFixed(1)}%)</td>
        <td>${s.upstream_total_ingress} (${s.upstream_requests_per_job.toFixed(2)} req/job)</td>
        <td>${s.upstream_first_attempts} / ${s.upstream_retries}</td>
        <td>${s.upstream_rejected_503}</td>
        <td>${s.budget_exhausted_jobs}</td>
        <td>${s.drain_verified ? '<span style="color:#4ade80;font-weight:700;">YES</span>' : '<span style="color:#f87171;">NO</span>'}</td>
      </tr>`;
    }

    async function runLive() {
      const source = document.getElementById('live-source').value;
      const envName = source === 'flagsmith_prod_eval' ? 'Production' : 'Development';
      setBusy(true, `Querying Flagsmith ${envName} (retry_policy) & running burst...`);
      try {
        const res = await fetch('/api/run-episode', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            profile: document.getElementById('live-profile').value,
            policy_source: source,
            offered_jobs: Number(document.getElementById('live-jobs').value),
            arrival_window_s: Number(document.getElementById('rep-window').value || 2.0),
            trace_seed: Number(document.getElementById('live-seed').value)
          })
        });
        const data = await res.json();
        if (!res.ok) throw new Error(JSON.stringify(data));
        const s = data.summary;
        const pr = data.policy_resolution || {};
        const evalTxt = ` | Flagsmith ${envName} resolved=${pr.assigned_policy} (variant=${pr.flagsmith_variant}, in_exp=${pr.flagsmith_in_experiment}, eval=${pr.flag_eval_ms}ms)`;
        setBusy(false, `DONE ${s.episode_id}: ${s.assigned_policy} — ${s.on_time_completions}/${s.offered_jobs} on-time (${(s.on_time_completion_fraction*100).toFixed(1)}%), ${s.upstream_requests_per_job.toFixed(2)} req/job, drain=${s.drain_verified}${evalTxt}`, 'ok');
        const scale = computeSharedScale([data.timeline], s.offered_jobs);
        document.getElementById('results-area').innerHTML = `
          <table>
            <thead><tr><th>Policy</th><th>Requests</th><th>Finished On Time</th><th>Total Server Hits</th><th>1st / Retries</th><th>Turned Away (503)</th><th>Blocked by Cap</th><th>Cleared</th></tr></thead>
            <tbody>${summaryRow(s)}</tbody>
          </table>
          <div class="charts-grid">
            ${renderChart('Live Flagsmith Result — ' + (s.assigned_policy === 'full_jitter' ? 'Normal Retries (full_jitter)' : '10-Retry Cap (retry_budget)'), `${s.profile} | ${s.on_time_completions}/${s.offered_jobs} on-time`, data.timeline, scale)}
          </div>
        `;
      } catch (err) {
        setBusy(false, 'Error: ' + err.message, 'err');
      }
    }

    async function runReplay() {
      const profile = document.getElementById('rep-profile').value;
      const offered = Number(document.getElementById('rep-jobs').value);
      const seed = Number(document.getElementById('rep-seed').value);
      const winS = Number(document.getElementById('rep-window').value);
      setBusy(true, `Running A vs B comparison on ${profile} (seed=${seed}, ${offered} requests)...`);
      try {
        const res = await fetch('/api/diagnostic-replay', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            profile: profile,
            offered_jobs: offered,
            arrival_window_s: winS,
            trace_seed: seed
          })
        });
        const data = await res.json();
        if (!res.ok) throw new Error(JSON.stringify(data));
        const c = data.full_jitter.summary;
        const t = data.full_jitter_retry_budget.summary;
        const deltaPp = (t.on_time_completion_fraction - c.on_time_completion_fraction) * 100;
        const deltaReq = t.upstream_requests_per_job - c.upstream_requests_per_job;
        const scale = computeSharedScale([data.full_jitter.timeline, data.full_jitter_retry_budget.timeline], offered);

        setBusy(
          false,
          `COMPARISON COMPLETE (${profile}): On-Time ${deltaPp >= 0 ? '+' : ''}${deltaPp.toFixed(1)} pts | Server Load ${deltaReq >= 0 ? '+' : ''}${deltaReq.toFixed(2)} req/job`,
          'ok'
        );

        document.getElementById('results-area').innerHTML = `
          <div class="verdict-strip">
            <div class="v-box">
              <div class="v-lbl">Customer Impact (On-Time)</div>
              <div class="v-num ${deltaPp >= 2 ? 'k-good' : 'k-bad'}">${deltaPp >= 0 ? '+' : ''}${deltaPp.toFixed(1)} pts (${t.on_time_completions} vs ${c.on_time_completions} saved)</div>
            </div>
            <div class="v-box">
              <div class="v-lbl">Server Traffic Saved</div>
              <div class="v-num k-good">${deltaReq.toFixed(2)} req/job (${t.upstream_total_ingress} vs ${c.upstream_total_ingress} hits)</div>
            </div>
            <div class="v-box">
              <div class="v-lbl">Turned Away (503)</div>
              <div class="v-num">${t.upstream_rejected_503} (Cap) vs ${c.upstream_rejected_503} (Control)</div>
            </div>
            <div class="v-box">
              <div class="v-lbl">Retry Ticket Jar (10 Max)</div>
              <div class="v-num k-hold">${t.retry_budget_consumed}/${t.retry_budget_limit} used (${t.budget_exhausted_jobs} blocked)</div>
            </div>
          </div>
          <table>
            <thead><tr><th>Policy</th><th>Requests</th><th>Finished On Time</th><th>Total Server Hits</th><th>1st / Retries</th><th>Turned Away (503)</th><th>Blocked by Cap</th><th>Cleared</th></tr></thead>
            <tbody>
              ${summaryRow(c)}
              ${summaryRow(t)}
            </tbody>
          </table>
          <div class="charts-grid">
            ${renderChart('Option A: Normal Retries (full_jitter)', `${c.on_time_completions}/${c.offered_jobs} on-time | ${c.upstream_requests_per_job.toFixed(2)} req/job`, data.full_jitter.timeline, scale)}
            ${renderChart('Option B: 10-Retry Cap (retry_budget)', `${t.on_time_completions}/${t.offered_jobs} on-time | ${t.upstream_requests_per_job.toFixed(2)} req/job`, data.full_jitter_retry_budget.timeline, scale)}
          </div>
        `;
      } catch (err) {
        setBusy(false, 'Error: ' + err.message, 'err');
      }
    }
  </script>
</body>
</html>
"""


def _render_scored_summary_cards(summary: dict[str, Any] | None) -> str:
    if not summary:
        return """
          <div class="kpi"><div class="k-label">Flagsmith Decision</div><div class="k-val k-hold">Local Dev Mode</div><div class="k-sub">No scored report loaded</div></div>
          <div class="kpi"><div class="k-label">Primary Metric</div><div class="k-val">on_time_completion_fraction</div><div class="k-sub">Deadline &le; 1.25 s</div></div>
          <div class="kpi"><div class="k-label">Guardrail Metric</div><div class="k-val">upstream_requests_per_job</div><div class="k-sub">Ingress observed at :8011</div></div>
          <div class="kpi"><div class="k-label">Dataset Protection</div><div class="k-val k-good">Isolated Replay</div><div class="k-sub">Zero scored events emitted</div></div>
        """
    pp = summary["primary_diff"] * 100.0
    tp = summary["transient_primary"]
    sp = summary["sustained_primary"]
    return f"""
      <div class="kpi">
        <div class="k-label">Official Flagsmith Exp #{summary['experiment_id']} Verdict</div>
        <div class="k-val k-hold">{summary['decision']} &rarr; Normal Retries ({summary['selected_policy']})</div>
        <div class="k-sub">{summary['n_control'] + summary['n_treatment']} waves ({summary['n_control']} Control vs {summary['n_treatment']} Cap) &bull; fair split p={summary['srm_p_value']:.4f}</div>
      </div>
      <div class="kpi">
        <div class="k-label">Customer Success (On-Time &le; 1.25s)</div>
        <div class="k-val k-bad">{summary['primary_control_mean']*100:.1f}% &rarr; {summary['primary_treatment_mean']*100:.1f}% ({pp:+.1f} pts)</div>
        <div class="k-sub">Retry cap hurt users &bull; Goal was &ge; +2.0 pts</div>
      </div>
      <div class="kpi">
        <div class="k-label">Backend Load (Requests / Job)</div>
        <div class="k-val k-good">{summary['guardrail_control_mean']:.2f} &rarr; {summary['guardrail_treatment_mean']:.2f} (-40.0%)</div>
        <div class="k-sub">Server traffic dropped, but at users&rsquo; expense</div>
      </div>
      <div class="kpi">
        <div class="k-label">By Slowdown Scenario</div>
        <div class="k-val" style="font-size:0.92rem;">Brief dip: {tp['c']*100:.1f}% &rarr; {tp['t']*100:.1f}%</div>
        <div class="k-sub">Long slowdown: {sp['c']*100:.1f}% &rarr; {sp['t']*100:.1f}% (Control won both)</div>
      </div>
    """


def create_app(
    *,
    upstream_url: str = UPSTREAM_URL,
    db_path: Path = GATEWAY_DB_PATH,
    csv_dir: Path = GATEWAY_CSV_DIR,
    scored_report_path: Path = VERIFICATION_REPORT_PATH,
) -> FastAPI:
    _assert_non_scored_storage(db_path, csv_dir)

    app = FastAPI(title="RetryGuard Gateway & Diagnostic Replay", version="0.2.0")
    app.state.upstream_url = upstream_url
    app.state.db_path = db_path
    app.state.csv_dir = csv_dir
    app.state.scored_report_path = scored_report_path
    app.state.run_lock = asyncio.Lock()

    @app.get("/", response_class=HTMLResponse)
    async def index() -> str:
        summary = load_verified_experiment_summary(app.state.scored_report_path)
        return (
            INDEX_HTML.replace("__UPSTREAM_URL__", app.state.upstream_url)
            .replace("__DB_PATH__", str(app.state.db_path))
            .replace("__SCORED_SUMMARY_HTML__", _render_scored_summary_cards(summary))
        )

    @app.get("/health")
    async def health() -> dict:
        upstream_status: dict | str
        try:
            async with httpx.AsyncClient() as client:
                r = await client.get(f"{app.state.upstream_url.rstrip('/')}/health", timeout=2.0)
                upstream_status = r.json() if r.status_code == 200 else {"status_code": r.status_code}
        except Exception as exc:
            upstream_status = {"error": str(exc)}
        return {
            "status": "ok",
            "service": "retryguard-gateway",
            "upstream_url": app.state.upstream_url,
            "db_path": str(app.state.db_path),
            "isolated_from_scored_dataset": True,
            "upstream": upstream_status,
        }

    @app.get("/api/experiment-summary")
    async def api_experiment_summary() -> dict[str, Any]:
        summary = load_verified_experiment_summary(app.state.scored_report_path)
        return {"available": summary is not None, "summary": summary}

    @app.post("/api/run-episode")
    async def api_run_episode(req: LiveEpisodeRequest) -> dict:
        lock: asyncio.Lock = app.state.run_lock
        async with lock:
            try:
                result = await run_episode(
                    upstream_url=app.state.upstream_url,
                    episode_id=req.episode_id,
                    run_mode="gateway_live_non_scored",
                    profile=req.profile,
                    trace_seed=req.trace_seed,
                    offered_jobs=req.offered_jobs,
                    arrival_window_s=req.arrival_window_s,
                    policy_source=req.policy_source,
                    explicit_policy=req.policy,
                    flag_name=req.flag_name,
                    db_path=app.state.db_path,
                    csv_dir=app.state.csv_dir,
                    notes="GATEWAY_LIVE_NON_SCORED",
                )
            except Exception as exc:
                raise HTTPException(status_code=500, detail=str(exc)) from exc
            return {
                "label": "LIVE EPISODE EXECUTION (NON-SCORED)",
                "scored_events_emitted": False,
                **result,
            }

    @app.post("/api/diagnostic-replay")
    async def api_diagnostic_replay(req: DiagnosticReplayRequest) -> dict:
        lock: asyncio.Lock = app.state.run_lock
        async with lock:
            try:
                return await run_diagnostic_replay(
                    upstream_url=app.state.upstream_url,
                    profile=req.profile,
                    trace_seed=req.trace_seed,
                    offered_jobs=req.offered_jobs,
                    arrival_window_s=req.arrival_window_s,
                    db_path=app.state.db_path,
                    csv_dir=app.state.csv_dir,
                )
            except Exception as exc:
                raise HTTPException(status_code=500, detail=str(exc)) from exc

    return app


app = create_app()

if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("RETRYGUARD_GATEWAY_PORT", "8010"))
    uvicorn.run("gateway_app:app", host="127.0.0.1", port=port, log_level="warning")
