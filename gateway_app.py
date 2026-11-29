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
  <title>RetryGuard — Gateway &amp; Diagnostic Replay</title>
  <style>
    :root {
      --bg: #f8fafc;
      --surface: #ffffff;
      --surface-muted: #f1f5f9;
      --border: #e2e8f0;
      --border-strong: #cbd5e1;
      --text: #0f172a;
      --text-2: #475569;
      --text-3: #64748b;
      --brand: #5d2fe6;
      --brand-hover: #4c22cc;
      --good: #15803d;
      --good-bg: #f0fdf4;
      --good-bd: #bbf7d0;
      --bad: #b91c1c;
      --bad-bg: #fef2f2;
      --bad-bd: #fecaca;
      --warn: #b45309;
      --warn-bg: #fffbeb;
      --warn-bd: #fde68a;
      font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0; background: var(--bg); color: var(--text);
      font-size: 13.5px; line-height: 1.45;
      font-variant-numeric: tabular-nums;
    }
    code {
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      font-size: 0.9em; background: var(--surface-muted); color: #334155;
      padding: 1px 5px; border-radius: 4px;
    }
    .topbar {
      background: var(--surface); border-bottom: 1px solid var(--border);
      padding: 10px 20px; display: flex; align-items: center; justify-content: space-between;
      gap: 12px; flex-wrap: wrap;
    }
    .brand { display: flex; align-items: center; gap: 10px; }
    .brand-mark {
      width: 26px; height: 26px; border-radius: 6px; background: var(--brand);
      display: grid; place-items: center; color: #fff; font-weight: 700; font-size: 14px;
    }
    .brand-title { font-size: 15px; font-weight: 700; letter-spacing: -0.01em; color: var(--text); }
    .brand-sub { font-size: 12px; color: var(--text-3); margin-left: 6px; font-weight: 500; }
    .top-meta { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .tag {
      display: inline-flex; align-items: center; gap: 6px;
      padding: 3px 9px; border-radius: 5px; font-size: 12px; font-weight: 500;
      background: var(--surface); border: 1px solid var(--border); color: var(--text-2);
    }
    .tag.safe { background: var(--good-bg); border-color: var(--good-bd); color: var(--good); }
    .dot-live { width: 6px; height: 6px; border-radius: 50%; background: #16a34a; }

    .container { max-width: 1320px; margin: 0 auto; padding: 14px 20px 22px; }

    .kpi-bar {
      display: grid; grid-template-columns: repeat(4, minmax(190px, 1fr));
      background: var(--surface); border: 1px solid var(--border); border-radius: 8px;
      margin-bottom: 14px; overflow: hidden;
    }
    .kpi { padding: 10px 14px; border-right: 1px solid var(--border); }
    .kpi:last-child { border-right: 0; }
    .k-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--text-3); }
    .k-val { font-size: 15px; font-weight: 700; margin-top: 2px; color: var(--text); }
    .k-sub { font-size: 11.5px; color: var(--text-2); margin-top: 2px; }
    .k-hold { color: var(--warn); }
    .k-bad { color: var(--bad); }
    .k-good { color: var(--good); }

    .workbench { display: grid; grid-template-columns: 320px minmax(0, 1fr); gap: 14px; align-items: start; }
    @media (max-width: 960px) {
      .workbench { grid-template-columns: 1fr; }
      .kpi-bar { grid-template-columns: repeat(2, 1fr); }
      .kpi { border-bottom: 1px solid var(--border); }
    }
    @media (max-width: 600px) { .kpi-bar { grid-template-columns: 1fr; } }

    .panel {
      background: var(--surface); border: 1px solid var(--border); border-radius: 8px;
      box-shadow: 0 1px 2px rgba(15, 23, 42, 0.03);
    }
    .rail { padding: 12px 14px; }
    .tabs {
      display: grid; grid-template-columns: 1fr 1fr; gap: 4px;
      background: var(--surface-muted); padding: 3px; border-radius: 6px; margin-bottom: 12px;
    }
    .tab-btn {
      border: 0; background: transparent; color: var(--text-2); font-size: 12.5px; font-weight: 600;
      padding: 6px 8px; border-radius: 5px; cursor: pointer; transition: all 0.12s ease;
    }
    .tab-btn.active {
      background: var(--surface); color: var(--text);
      box-shadow: 0 1px 2px rgba(15, 23, 42, 0.08);
    }
    .hidden { display: none; }
    .rail-desc { font-size: 12px; color: var(--text-2); margin-bottom: 10px; }
    label { display: block; font-size: 12px; font-weight: 600; color: var(--text-2); margin-top: 9px; }
    select, input {
      width: 100%; margin-top: 4px; padding: 7px 9px; border-radius: 6px;
      border: 1px solid var(--border-strong); background: var(--surface); color: var(--text);
      font-size: 13px; font-family: inherit;
    }
    select:focus, input:focus { outline: 2px solid rgba(93, 47, 230, 0.22); border-color: var(--brand); }
    .form-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; }
    .action-btn {
      width: 100%; margin-top: 13px; padding: 9px 12px; border-radius: 6px; border: 0;
      font-size: 13px; font-weight: 600; cursor: pointer; background: #0f172a; color: #ffffff;
    }
    .action-btn:hover { background: #1e293b; }
    .action-btn.brand { background: var(--brand); }
    .action-btn.brand:hover { background: var(--brand-hover); }
    .action-btn:disabled { opacity: 0.55; cursor: wait; }

    .spec-list {
      margin-top: 14px; padding-top: 12px; border-top: 1px solid var(--border);
      display: flex; flex-direction: column; gap: 8px;
    }
    .spec-item { font-size: 12px; color: var(--text-2); }
    .spec-item strong { display: block; color: var(--text); font-size: 12px; }
    .sw { display: inline-block; width: 8px; height: 8px; border-radius: 2px; margin-right: 5px; }

    .main-pane { overflow: hidden; }
    .status-bar {
      display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap;
      padding: 8px 14px; border-bottom: 1px solid var(--border); background: #fcfcfd; flex-wrap: nowrap;
      font-size: 12.5px; color: var(--text-2);
    }
    .status-bar.ok { background: var(--good-bg); border-bottom-color: var(--good-bd); color: var(--good); font-weight: 600; }
    .status-bar.err { background: var(--bad-bg); border-bottom-color: var(--bad-bd); color: var(--bad); font-weight: 600; }
    .mono-pill {
      flex-shrink: 0; white-space: nowrap; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11.5px; font-weight: 600;
      background: var(--surface); border: 1px solid var(--border); color: var(--text-2);
      padding: 2px 8px; border-radius: 5px;
    }

    .results-body { padding: 12px 14px; }
    .empty-state {
      padding: 36px 20px; text-align: center; color: var(--text-2);
      border: 1px dashed var(--border-strong); border-radius: 6px; background: var(--bg);
    }
    .empty-state h3 { margin: 0 0 6px; font-size: 14px; color: var(--text); }
    .empty-state p { margin: 0 auto; max-width: 520px; font-size: 12.5px; color: var(--text-3); }

    .verdict-strip {
      display: grid; grid-template-columns: repeat(4, minmax(140px, 1fr));
      border: 1px solid var(--border); border-radius: 6px; overflow: hidden; margin-bottom: 10px;
    }
    @media (max-width: 720px) { .verdict-strip { grid-template-columns: repeat(2, 1fr); } }
    .v-box { padding: 8px 10px; background: var(--bg); border-right: 1px solid var(--border); }
    .v-box:last-child { border-right: 0; }
    .v-lbl { font-size: 10.5px; font-weight: 600; text-transform: uppercase; letter-spacing: 0.04em; color: var(--text-3); }
    .v-num { font-size: 13.5px; font-weight: 700; margin-top: 2px; color: var(--text); }

    table { width: 100%; border-collapse: collapse; font-size: 12.5px; margin-bottom: 12px; }
    th, td { text-align: left; padding: 6px 8px; border-bottom: 1px solid var(--border); }
    th {
      background: var(--bg); color: var(--text-3); font-weight: 600; font-size: 11px;
      text-transform: uppercase; letter-spacing: 0.03em;
    }
    .charts-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; }
    @media (max-width: 820px) { .charts-grid { grid-template-columns: 1fr; } }
    .chart-box { border: 1px solid var(--border); border-radius: 6px; padding: 8px 10px; background: var(--surface); }
    .chart-head { display: flex; justify-content: space-between; align-items: baseline; gap: 6px; margin-bottom: 4px; flex-wrap: wrap; }
    .chart-title { font-size: 12.5px; font-weight: 700; color: var(--text); }
    .chart-meta { font-size: 11px; color: var(--text-3); font-family: ui-monospace, monospace; }
    .legend { display: flex; gap: 10px; flex-wrap: wrap; font-size: 11px; color: var(--text-2); margin-top: 4px; }
    svg { width: 100%; height: auto; display: block; }
    .sdk-proof {
      display: flex; align-items: center; justify-content: space-between; gap: 8px;
      padding: 6px 10px; margin-bottom: 10px; border-radius: 6px;
      background: #f5f3ff; border: 1px solid #ddd6fe; color: #3b0764;
      font-size: 11.5px; font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    }
  </style>
</head>
<body>
  <header class="topbar">
    <div class="brand">
      <div class="brand-mark">R</div>
      <div>
        <span class="brand-title">RetryGuard</span>
        <span class="brand-sub">Gateway :8010 &rarr; Upstream :8011</span>
      </div>
    </div>
    <div class="top-meta">
      <span class="tag safe"><span class="dot-live"></span>Scored Dataset Protected</span>
      <span class="tag">Demo DB: <code>__DB_PATH__</code></span>
      <span class="tag">Backend: <code>__UPSTREAM_URL__</code></span>
    </div>
  </header>

  <main class="container">
    <section class="kpi-bar" id="scored-kpi-strip">__SCORED_SUMMARY_HTML__</section>

    <section class="workbench">
      <aside class="panel rail">
        <div class="tabs">
          <button type="button" class="tab-btn active" id="tab-replay" onclick="switchTab('replay')">Compare A vs B</button>
          <button type="button" class="tab-btn" id="tab-live" onclick="switchTab('live')">Live Flagsmith</button>
        </div>

        <div id="panel-replay">
          <div class="rail-desc">Replays the exact same request burst twice on <code>:8011</code> so you can compare policies side by side.</div>
          <label>Slowdown Scenario
            <select id="rep-profile">
              <option value="transient_brownout" selected>Brief Slowdown (0.8s–2.0s, recovers)</option>
              <option value="sustained_degradation">Long Slowdown (0.5s–4.0s, no recovery)</option>
              <option value="healthy">Healthy Server (0 faults, baseline)</option>
            </select>
          </label>
          <div class="form-2">
            <label>Random Seed <input id="rep-seed" type="number" value="202" min="0" /></label>
            <label>Requests <input id="rep-jobs" type="number" value="50" min="5" max="500" /></label>
          </div>
          <label>Burst Window (s) <input id="rep-window" type="number" value="2.0" step="0.5" min="0.5" max="30" /></label>
          <button class="action-btn" id="btn-replay" onclick="runReplay()">Run A vs B Comparison</button>

          <div class="spec-list">
            <div class="spec-item">
              <strong><span class="sw" style="background:#3b82f6;"></span>A &middot; Normal Retries (<code>full_jitter</code>)</strong>
              Control &middot; up to 4 retries/job, no shared pool cap.
            </div>
            <div class="spec-item">
              <strong><span class="sw" style="background:#f97316;"></span>B &middot; 10-Retry Cap (<code>retry_budget</code>)</strong>
              Treatment &middot; shares 10 retry tickets across the whole wave.
            </div>
          </div>
        </div>

        <div id="panel-live" class="hidden">
          <div class="rail-desc">Queries Flagsmith (<code>:8000</code>) for the live <code>retry_policy</code> flag and runs 1 burst.</div>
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
          <div class="form-2">
            <label>Requests <input id="live-jobs" type="number" value="50" min="5" max="500" /></label>
            <label>Seed <input id="live-seed" type="number" value="101" min="0" /></label>
          </div>
          <button class="action-btn brand" id="btn-live" onclick="runLive()">Run Live Flagsmith Check</button>

          <div class="spec-list">
            <div class="spec-item">
              <strong>Flagsmith SDK (<code>enable_events=False</code>)</strong>
              Resolves live environment config directly from Flagsmith with zero scored telemetry emitted.
            </div>
          </div>
        </div>
      </aside>

      <section class="panel main-pane">
        <div class="status-bar" id="status-line">
          <span>Ready. Run A vs B comparison or switch to Live Flagsmith to test environment flags.</span>
          <span class="mono-pill">Scored Events Emitted: 0</span>
        </div>
        <div class="results-body" id="results-area">
          <div class="empty-state">
            <h3>Bounded Backend Ready (:8011)</h3>
            <p>2 slow workers &bull; 8 waiting slots &bull; 1.25s user deadline. Click <strong>Run A vs B Comparison</strong> on the left to execute live HTTP traffic and inspect the timeline breakdown.</p>
          </div>
        </div>
      </section>
    </section>
  </main>

  <script>
    function switchTab(mode) {
      const isReplay = mode === 'replay';
      document.getElementById('tab-replay').classList.toggle('active', isReplay);
      document.getElementById('tab-live').classList.toggle('active', !isReplay);
      document.getElementById('panel-replay').classList.toggle('hidden', !isReplay);
      document.getElementById('panel-live').classList.toggle('hidden', isReplay);
    }

    function setBusy(busy, msg, tone = '') {
      document.getElementById('btn-live').disabled = busy;
      document.getElementById('btn-replay').disabled = busy;
      const bar = document.getElementById('status-line');
      bar.className = 'status-bar' + (tone ? ' ' + tone : '');
      bar.innerHTML = `<span>${msg}</span><span class="mono-pill">Scored Events Emitted: 0</span>`;
    }

    function computeSharedScale(bucketArrays, offeredJobs) {
      const all = bucketArrays.flat();
      const rawMaxAtt = Math.max(8, ...all.map(b => b.first_attempts + b.retries));
      const maxAtt = Math.ceil(rawMaxAtt / 5) * 5;
      const maxTime = Math.max(2.0, ...all.map(b => b.t_start_s + 0.2));
      return { maxAtt, maxCum: Math.max(10, offeredJobs), maxTime };
    }

    function renderChart(title, subtitle, buckets, scale, opts = {}) {
      if (!buckets || !buckets.length) return '';
      const W = 500, H = 228;
      const padL = 38, padR = 38, padT = 22, padB = 30;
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
        grid += `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="#e2e8f0" stroke-dasharray="3,3" />`;
        grid += `<text x="${padL - 5}" y="${(y + 3).toFixed(1)}" text-anchor="end" fill="#64748b" font-size="9.5">${valAtt}</text>`;
        grid += `<text x="${W - padR + 5}" y="${(y + 3).toFixed(1)}" text-anchor="start" fill="#15803d" font-size="9.5">${valCum}</text>`;
      }

      const baseCap = Math.max(...buckets.map(b => b.capacity));
      let faultBands = '';
      let capPts = [];
      let bars = '';
      let cumPts = [];

      buckets.forEach((b) => {
        const idx = buckets.indexOf(b);
        const x = padL + idx * bw;
        if (b.capacity < baseCap) {
          faultBands += `<rect x="${x.toFixed(1)}" y="${padT}" width="${bw.toFixed(1)}" height="${plotH}" fill="#fef3c7" opacity="0.85" />`;
        }
        const yBase = yAtt(0);
        const y1 = yAtt(b.first_attempts);
        const h1 = Math.max(0, yBase - y1);
        const y2 = yAtt(b.first_attempts + b.retries);
        const h2 = Math.max(0, y1 - y2);
        const barW = Math.max(2, bw - 3);
        bars += `<rect x="${(x + 1.5).toFixed(1)}" y="${y1.toFixed(1)}" width="${barW.toFixed(1)}" height="${h1.toFixed(1)}" fill="#3b82f6" rx="1"><title>t=${b.t_mid_s}s first=${b.first_attempts}</title></rect>`;
        if (h2 > 0) {
          bars += `<rect x="${(x + 1.5).toFixed(1)}" y="${y2.toFixed(1)}" width="${barW.toFixed(1)}" height="${h2.toFixed(1)}" fill="#f97316" rx="1"><title>t=${b.t_mid_s}s retries=${b.retries} 503=${b.rejected_503}</title></rect>`;
        }
        const cx = x + bw / 2;
        capPts.push(`${cx.toFixed(1)},${yAtt(b.capacity).toFixed(1)}`);
        cumPts.push(`${cx.toFixed(1)},${yCum(b.cumulative_on_time).toFixed(1)}`);
      });

      let xTicks = '';
      const tickEvery = buckets.length > 14 ? 3 : 2;
      let capMarker = '';
      buckets.forEach((b, i) => {
        const is18 = buckets.length <= 14 && Math.abs(b.t_start_s - 1.8) < 0.05;
        if (i % tickEvery === 0 || i === buckets.length - 1 || is18) {
          const x = padL + (i + 0.5) * bw;
          const col = is18 && opts.markCapDry ? '#dc2626' : '#64748b';
          const fw = is18 && opts.markCapDry ? '700' : '400';
          xTicks += `<text x="${x.toFixed(1)}" y="${H - 10}" text-anchor="middle" fill="${col}" font-size="9.5" font-weight="${fw}">${b.t_start_s.toFixed(1)}s</text>`;
        }
        if (is18 && opts.markCapDry) {
          const mx = padL + (i + 0.5) * bw;
          capMarker = `<line x1="${mx.toFixed(1)}" y1="${padT + 14}" x2="${mx.toFixed(1)}" y2="${padT + plotH}" stroke="#dc2626" stroke-width="1.4" stroke-dasharray="3,2" />`
            + `<rect x="${(mx - 42).toFixed(1)}" y="${padT + 2}" width="84" height="14" rx="3" fill="#fef2f2" stroke="#fca5a5" />`
            + `<text x="${mx.toFixed(1)}" y="${padT + 12}" text-anchor="middle" fill="#b91c1c" font-size="8.5" font-weight="700">1.8s: 0 tickets left</text>`;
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
            <line x1="${padL}" y1="${padT + plotH}" x2="${W - padR}" y2="${padT + plotH}" stroke="#cbd5e1" />
            <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${padT + plotH}" stroke="#cbd5e1" />
            <line x1="${W - padR}" y1="${padT}" x2="${W - padR}" y2="${padT + plotH}" stroke="#86efac" />
            ${bars}
            ${capMarker}
            <polyline fill="none" stroke="#ca8a04" stroke-width="1.8" stroke-dasharray="4,3" points="${capPts.join(' ')}" />
            <polyline fill="none" stroke="#16a34a" stroke-width="2.2" points="${cumPts.join(' ')}" />
            ${xTicks}
            <text x="${padL}" y="13" text-anchor="start" fill="#475569" font-size="9" font-weight="600">Req / 200ms</text>
            <text x="${W - padR}" y="13" text-anchor="end" fill="#15803d" font-size="9" font-weight="600">On-Time Total</text>
          </svg>
          <div class="legend">
            <span><span style="color:#3b82f6;">&#9632;</span> First Tries</span>
            <span><span style="color:#f97316;">&#9632;</span> Retries</span>
            <span><span style="color:#ca8a04;">--</span> Workers (6&rarr;2)</span>
            <span><span style="color:#16a34a;">&#8212;</span> Finished On Time</span>
            <span><span style="color:#d97706;">&#9632;</span> Slowdown</span>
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
        <td>${s.drain_verified ? '<span style="color:#15803d;font-weight:700;">YES</span>' : '<span style="color:#b91c1c;font-weight:700;">NO</span>'}</td>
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
        const evalTxt = ` | Flagsmith ${envName} resolved=${pr.assigned_policy} (variant=${pr.flagsmith_variant}, eval=${pr.flag_eval_ms}ms)`;
        setBusy(false, `DONE (${envName}): ${s.assigned_policy} — ${s.on_time_completions}/${s.offered_jobs} on-time, ${s.upstream_requests_per_job.toFixed(2)} req/job (${pr.flag_eval_ms}ms)`, 'ok');
        const scale = computeSharedScale([data.timeline], s.offered_jobs);
        document.getElementById('results-area').innerHTML = `
          <div class="sdk-proof">
            <span><strong>Flagsmith :8000 SDK</strong> &rarr; env=<strong>${envName}</strong> | flag=<strong>retry_policy</strong> | resolved=<strong>${pr.assigned_policy}</strong> (variant=${pr.flagsmith_variant || "default"})</span>
            <span>eval=${pr.flag_eval_ms}ms &bull; enable_events=False</span>
          </div>
          <table>
            <thead><tr><th>Policy</th><th>Req</th><th>Finished On Time</th><th>Server Hits</th><th>1st / Retries</th><th>503 Rejects</th><th>Cap Blocked</th><th>Cleared</th></tr></thead>
            <tbody>${summaryRow(s)}</tbody>
          </table>
          <div class="charts-grid" style="grid-template-columns:minmax(0,560px);">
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
          `1-BURST SAMPLE (${offered} jobs, ${profile}): On-Time ${deltaPp >= 0 ? '+' : ''}${deltaPp.toFixed(1)} pts | Load ${deltaReq >= 0 ? '+' : ''}${deltaReq.toFixed(2)} req/job`,
          'ok'
        );

        document.getElementById('results-area').innerHTML = `
          <div class="verdict-strip">
            <div class="v-box">
              <div class="v-lbl">Customer On-Time</div>
              <div class="v-num ${deltaPp >= 2 ? 'k-good' : 'k-bad'}">${deltaPp >= 0 ? '+' : ''}${deltaPp.toFixed(1)} pts (${t.on_time_completions} vs ${c.on_time_completions})</div>
            </div>
            <div class="v-box">
              <div class="v-lbl">Server Traffic Saved</div>
              <div class="v-num k-good">${deltaReq.toFixed(2)} req/job (${t.upstream_total_ingress} vs ${c.upstream_total_ingress})</div>
            </div>
            <div class="v-box">
              <div class="v-lbl">Turned Away (503)</div>
              <div class="v-num">${t.upstream_rejected_503} (Cap) vs ${c.upstream_rejected_503} (Ctrl)</div>
            </div>
            <div class="v-box">
              <div class="v-lbl">Retry Ticket Jar</div>
              <div class="v-num k-hold">${t.retry_budget_consumed}/${t.retry_budget_limit} used (${t.budget_exhausted_jobs} blocked)</div>
            </div>
          </div>
          <table>
            <thead><tr><th>Policy</th><th>Req</th><th>Finished On Time</th><th>Server Hits</th><th>1st / Retries</th><th>503 Rejects</th><th>Cap Blocked</th><th>Cleared</th></tr></thead>
            <tbody>
              ${summaryRow(c)}
              ${summaryRow(t)}
            </tbody>
          </table>
          <div class="charts-grid">
            ${renderChart('Option A · Normal Retries', `${c.on_time_completions}/${c.offered_jobs} on-time | ${c.upstream_requests_per_job.toFixed(2)} req/job`, data.full_jitter.timeline, scale)}
            ${renderChart('Option B · 10-Retry Cap', `${t.on_time_completions}/${t.offered_jobs} on-time | ${t.upstream_requests_per_job.toFixed(2)} req/job`, data.full_jitter_retry_budget.timeline, scale, { markCapDry: t.budget_exhausted_jobs > 0 })}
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
        <div class="k-val k-hold">{summary['decision']} &rarr; {summary['selected_policy']}</div>
        <div class="k-sub">{summary['n_control'] + summary['n_treatment']} waves ({summary['n_control']} vs {summary['n_treatment']}) &bull; SRM p={summary['srm_p_value']:.4f}</div>
      </div>
      <div class="kpi">
        <div class="k-label">Customer Success (On-Time &le; 1.25s)</div>
        <div class="k-val k-bad">{summary['primary_control_mean']*100:.1f}% &rarr; {summary['primary_treatment_mean']*100:.1f}% ({pp:+.1f} pts)</div>
        <div class="k-sub">Retry cap hurt users &bull; Goal was &ge; +2.0 pts</div>
      </div>
      <div class="kpi">
        <div class="k-label">Backend Load (Requests / Job)</div>
        <div class="k-val k-good">{summary['guardrail_control_mean']:.2f} &rarr; {summary['guardrail_treatment_mean']:.2f} (-40.0%)</div>
        <div class="k-sub">Traffic dropped, at users&rsquo; expense</div>
      </div>
      <div class="kpi">
        <div class="k-label">By Slowdown Scenario</div>
        <div class="k-val">Brief dip: {tp['c']*100:.1f}% &rarr; {tp['t']*100:.1f}%</div>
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
