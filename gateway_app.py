"""RetryGuard Gateway & Live Diagnostic Replay service (port 8010).

Provides:
- Minimal live single-policy execution path (:8010 -> upstream :8011)
- Like-for-like diagnostic replay comparing full_jitter vs full_jitter_retry_budget
  with a visibly distinct non-scored diagnostic label (never emits scored Flagsmith events).
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Literal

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

UPSTREAM_URL = os.environ.get("RETRYGUARD_UPSTREAM_URL", DEFAULT_UPSTREAM_URL)
GATEWAY_DB_PATH = Path(os.environ.get("RETRYGUARD_DB_PATH", str(DEFAULT_DB_PATH)))
GATEWAY_CSV_DIR = Path(os.environ.get("RETRYGUARD_CSV_DIR", str(DEFAULT_CSV_DIR)))


class LiveEpisodeRequest(BaseModel):
    episode_id: str | None = None
    profile: Literal["healthy", "transient_brownout", "sustained_degradation"] = "transient_brownout"
    policy_source: Literal["explicit", "flagsmith_dev", "flagsmith_prod_eval"] = "explicit"
    policy: Literal["full_jitter", "full_jitter_retry_budget"] = POLICY_FULL_JITTER
    flag_name: str = "retry_policy"
    trace_seed: int = Field(default=101, ge=0)
    offered_jobs: int = Field(default=60, ge=5, le=500)
    arrival_window_s: float = Field(default=3.0, gt=0.2, le=30.0)


class DiagnosticReplayRequest(BaseModel):
    profile: Literal["healthy", "transient_brownout", "sustained_degradation"] = "transient_brownout"
    trace_seed: int = Field(default=202, ge=0)
    offered_jobs: int = Field(default=60, ge=5, le=500)
    arrival_window_s: float = Field(default=3.0, gt=0.2, le=30.0)


INDEX_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>RetryGuard — Gateway & Diagnostic Replay</title>
  <style>
    :root { font-family: system-ui, -apple-system, sans-serif; color: #e2e8f0; background: #0f172a; }
    body { margin: 0; padding: 24px; max-width: 1100px; margin-inline: auto; line-height: 1.45; }
    h1 { margin: 0 0 6px; font-size: 1.5rem; }
    .sub { color: #94a3b8; margin-bottom: 16px; font-size: 0.95rem; }
    .diag-banner {
      background: #422006; border: 1px solid #f59e0b; color: #fde68a;
      padding: 10px 14px; border-radius: 8px; font-weight: 600; margin-bottom: 18px;
    }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 16px; margin-bottom: 18px; }
    .card { background: #1e293b; border: 1px solid #334155; border-radius: 10px; padding: 16px; }
    label { display: block; font-size: 0.85rem; color: #cbd5e1; margin-top: 8px; }
    select, input { width: 100%; box-sizing: border-box; margin-top: 4px; padding: 7px 10px; border-radius: 6px; border: 1px solid #475569; background: #0f172a; color: #f8fafc; }
    button { margin-top: 14px; padding: 9px 14px; border-radius: 6px; border: 0; font-weight: 600; cursor: pointer; background: #38bdf8; color: #0f172a; }
    button.warn { background: #f59e0b; color: #0f172a; }
    button:disabled { opacity: 0.5; cursor: wait; }
    .status { font-family: ui-monospace, monospace; font-size: 0.85rem; color: #7dd3fc; margin-top: 10px; }
    table { width: 100%; border-collapse: collapse; margin-top: 10px; font-size: 0.9rem; }
    th, td { text-align: left; padding: 7px 8px; border-bottom: 1px solid #334155; }
    th { color: #94a3b8; }
    svg { width: 100%; height: 220px; background: #0b1220; border: 1px solid #334155; border-radius: 8px; margin-top: 10px; }
  </style>
</head>
<body>
  <h1>RetryGuard Gateway (:8010 &rarr; :8011)</h1>
  <div class="sub">Phase 2 Local HTTP Runner &amp; Like-for-Like Trace Replay</div>

  <div class="diag-banner" id="mode-banner">
    NON-SCORED LOCAL VERIFICATION / DIAGNOSTIC REPLAY — ZERO SCORED PRODUCTION FLAGSMITH EVENTS EMITTED
  </div>

  <div class="grid">
    <div class="card">
      <h3>Live Single-Policy Episode</h3>
      <label>Fault Profile
        <select id="live-profile">
          <option value="healthy">healthy</option>
          <option value="transient_brownout" selected>transient_brownout</option>
          <option value="sustained_degradation">sustained_degradation</option>
        </select>
      </label>
      <label>Policy (Local Explicit / Dev Check)
        <select id="live-policy">
          <option value="full_jitter">full_jitter (control)</option>
          <option value="full_jitter_retry_budget">full_jitter_retry_budget (retry_budget)</option>
        </select>
      </label>
      <label>Offered Jobs <input id="live-jobs" type="number" value="60" min="5" max="500" /></label>
      <label>Trace Seed <input id="live-seed" type="number" value="101" /></label>
      <button id="btn-live" onclick="runLive()">Run Live Episode</button>
    </div>

    <div class="card">
      <h3>Like-for-Like Diagnostic Replay</h3>
      <p style="font-size:0.85rem;color:#cbd5e1;margin:0 0 8px;">
        Replays the exact same arrival schedule and fault window for both policies sequentially with explicit drain between runs.
      </p>
      <label>Fault Profile
        <select id="rep-profile">
          <option value="healthy">healthy</option>
          <option value="transient_brownout" selected>transient_brownout</option>
          <option value="sustained_degradation">sustained_degradation</option>
        </select>
      </label>
      <label>Offered Jobs <input id="rep-jobs" type="number" value="60" min="5" max="500" /></label>
      <label>Trace Seed <input id="rep-seed" type="number" value="202" /></label>
      <button class="warn" id="btn-replay" onclick="runReplay()">Run Diagnostic Replay</button>
    </div>
  </div>

  <div class="card">
    <div class="status" id="status-line">Ready. Upstream target: __UPSTREAM_URL__</div>
    <div id="results-area"></div>
  </div>

  <script>
    function setBusy(busy, msg) {
      document.getElementById('btn-live').disabled = busy;
      document.getElementById('btn-replay').disabled = busy;
      document.getElementById('status-line').textContent = msg;
    }

    function renderChart(title, buckets) {
      if (!buckets || !buckets.length) return '';
      const W = 500, H = 190, pad = 28;
      const maxAtt = Math.max(1, ...buckets.map(b => b.first_attempts + b.retries));
      const maxCum = Math.max(1, ...buckets.map(b => b.cumulative_on_time));
      const bw = (W - 2 * pad) / buckets.length;
      let bars = '';
      let cumPts = [];
      let capPts = [];
      const maxCap = Math.max(1, ...buckets.map(b => b.capacity));

      buckets.forEach((b, i) => {
        const x = pad + i * bw;
        const h1 = (b.first_attempts / maxAtt) * (H - 2 * pad);
        const h2 = (b.retries / maxAtt) * (H - 2 * pad);
        bars += `<rect x="${x.toFixed(1)}" y="${(H - pad - h1).toFixed(1)}" width="${Math.max(2, bw - 2).toFixed(1)}" height="${h1.toFixed(1)}" fill="#38bdf8" opacity="0.85"><title>t=${b.t_mid_s}s first=${b.first_attempts}</title></rect>`;
        if (h2 > 0) {
          bars += `<rect x="${x.toFixed(1)}" y="${(H - pad - h1 - h2).toFixed(1)}" width="${Math.max(2, bw - 2).toFixed(1)}" height="${h2.toFixed(1)}" fill="#f97316" opacity="0.85"><title>t=${b.t_mid_s}s retries=${b.retries}</title></rect>`;
        }
        const cx = x + bw / 2;
        const cyCum = H - pad - (b.cumulative_on_time / maxCum) * (H - 2 * pad);
        const cyCap = H - pad - (b.capacity / maxCap) * (H - 2 * pad);
        cumPts.push(`${cx.toFixed(1)},${cyCum.toFixed(1)}`);
        capPts.push(`${cx.toFixed(1)},${cyCap.toFixed(1)}`);
      });

      return `
        <div style="margin-top:12px;">
          <div style="font-size:0.85rem;font-weight:600;">${title}
            <span style="color:#38bdf8;margin-left:8px;">&#9632; First Attempts</span>
            <span style="color:#f97316;margin-left:8px;">&#9632; Retries</span>
            <span style="color:#22c55e;margin-left:8px;">&#8212; Cumulative On-Time</span>
            <span style="color:#eab308;margin-left:8px;">-- Capacity</span>
          </div>
          <svg viewBox="0 0 ${W} ${H}">
            ${bars}
            <polyline fill="none" stroke="#eab308" stroke-width="2" stroke-dasharray="4,3" points="${capPts.join(' ')}" />
            <polyline fill="none" stroke="#22c55e" stroke-width="2.2" points="${cumPts.join(' ')}" />
          </svg>
        </div>`;
    }

    function summaryRow(s) {
      return `<tr>
        <td>${s.assigned_policy}</td>
        <td>${s.offered_jobs}</td>
        <td>${s.on_time_completions} (${(s.on_time_completion_fraction * 100).toFixed(1)}%)</td>
        <td>${s.upstream_total_ingress} (${s.upstream_requests_per_job.toFixed(2)}/job)</td>
        <td>${s.upstream_first_attempts} / ${s.upstream_retries}</td>
        <td>${s.upstream_rejected_503}</td>
        <td>${s.budget_exhausted_jobs}</td>
        <td>${s.drain_verified ? 'YES' : 'NO'}</td>
      </tr>`;
    }

    async function runLive() {
      setBusy(true, 'Running live single-policy HTTP episode...');
      try {
        const res = await fetch('/api/run-episode', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            profile: document.getElementById('live-profile').value,
            policy_source: 'explicit',
            policy: document.getElementById('live-policy').value,
            offered_jobs: Number(document.getElementById('live-jobs').value),
            trace_seed: Number(document.getElementById('live-seed').value)
          })
        });
        const data = await res.json();
        if (!res.ok) throw new Error(JSON.stringify(data));
        setBusy(false, `Completed ${data.summary.episode_id} (${data.summary.assigned_policy}) — scored_events_emitted=${data.scored_events_emitted}`);
        document.getElementById('results-area').innerHTML = `
          <table>
            <thead><tr><th>Policy</th><th>Offered</th><th>On-Time</th><th>Upstream Req</th><th>1st / Retry</th><th>503</th><th>Budget Exhausted</th><th>Drained</th></tr></thead>
            <tbody>${summaryRow(data.summary)}</tbody>
          </table>
          ${renderChart('Live Episode Timeline — ' + data.summary.assigned_policy, data.timeline)}
        `;
      } catch (err) {
        setBusy(false, 'Error: ' + err.message);
      }
    }

    async function runReplay() {
      setBusy(true, 'Running like-for-like diagnostic replay (both policies)...');
      try {
        const res = await fetch('/api/diagnostic-replay', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            profile: document.getElementById('rep-profile').value,
            offered_jobs: Number(document.getElementById('rep-jobs').value),
            trace_seed: Number(document.getElementById('rep-seed').value)
          })
        });
        const data = await res.json();
        if (!res.ok) throw new Error(JSON.stringify(data));
        setBusy(false, `${data.label} — replay_run_id=${data.replay_run_id}`);
        document.getElementById('results-area').innerHTML = `
          <div class="diag-banner" style="margin-top:8px;">${data.label}</div>
          <table>
            <thead><tr><th>Policy</th><th>Offered</th><th>On-Time</th><th>Upstream Req</th><th>1st / Retry</th><th>503</th><th>Budget Exhausted</th><th>Drained</th></tr></thead>
            <tbody>
              ${summaryRow(data.full_jitter.summary)}
              ${summaryRow(data.full_jitter_retry_budget.summary)}
            </tbody>
          </table>
          <div class="grid">
            ${renderChart('Control: full_jitter', data.full_jitter.timeline)}
            ${renderChart('Treatment: full_jitter_retry_budget', data.full_jitter_retry_budget.timeline)}
          </div>
        `;
      } catch (err) {
        setBusy(false, 'Error: ' + err.message);
      }
    }
  </script>
</body>
</html>
"""


def create_app(
    *,
    upstream_url: str = UPSTREAM_URL,
    db_path: Path = GATEWAY_DB_PATH,
    csv_dir: Path = GATEWAY_CSV_DIR,
) -> FastAPI:
    app = FastAPI(title="RetryGuard Gateway & Diagnostic Replay", version="0.1.0")
    app.state.upstream_url = upstream_url
    app.state.db_path = db_path
    app.state.csv_dir = csv_dir
    app.state.run_lock = asyncio.Lock()

    @app.get("/", response_class=HTMLResponse)
    async def index() -> str:
        return INDEX_HTML.replace("__UPSTREAM_URL__", app.state.upstream_url)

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
            "upstream": upstream_status,
        }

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
                    notes="GATEWAY_LIVE_PHASE2_NON_SCORED",
                )
            except Exception as exc:
                raise HTTPException(status_code=500, detail=str(exc)) from exc
            return {
                "label": "LIVE EPISODE EXECUTION (NON-SCORED PHASE 2)",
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
