# RetryGuard

> **Stop guessing retry & timeout configs in production—A/B test them over real HTTP load behind Flagsmith first.**
>
> Every backend service uses retries, yet teams rarely know if a "load-saving" retry cap silently breaks user deadlines. **RetryGuard** wires a FastAPI Gateway (`gateway_app.py` `:8010`) and a capacity-bounded Upstream Service (`upstream_service.py` `:8011`) to **Flagsmith Experimentation** (`retry_policy`) across **160 real HTTP traffic waves** (`8,000` jobs, `13,234` requests over loopback TCP—real sockets, queues, and timeouts, zero mocked outcomes).
>
> **What Flagsmith Proved (`HOLD_CONTROL`):** Adding a **20% retry budget** (`full_jitter_retry_budget`) cut upstream requests by **40.0%** (`2.00 → 1.20 req/job`; `~80%` fewer retries)—**but made `10` more jobs out of every `100` miss their deadline** (`76.0% → 66.0%`, Flagsmith `chance_to_win = 1.43e-9`) because the 10-retry cap ran out ~0.2 s before the backend recovered. Following our pre-registered rule, Flagsmith ended Experiment `#2` on **`control`** and automatically serves **`full_jitter`** live.

[![Frozen Protocol](https://img.shields.io/badge/Protocol-v1.0.0_(2f16027)-1f2937)](EXPERIMENT_PROTOCOL.md)
[![Experiment Verdict](https://img.shields.io/badge/Verdict-HOLD__CONTROL_(full__jitter)-d97706)](evidence/scored_verification_report.json)
[![Reproducibility](https://img.shields.io/badge/Offline_Verifier-verify__experiment.py-2563eb)](verify_experiment.py)

---

## 1. How Flagsmith Is Load-Bearing

RetryGuard was run against a **local self-hosted Flagsmith `Production` environment** (`http://localhost:8000`), where Flagsmith acted as the end-to-end experimentation control plane:

| Stage | Flagsmith Feature / API Used | Artifact / Proof |
| :--- | :--- | :--- |
| **1. Isolated Wave Assignment (SUTVA)** | Multivariate feature `retry_policy` (`control` → `full_jitter`, `retry_budget` → `full_jitter_retry_budget`) evaluated **once per isolated `episode_id`** via `get_experiment_flag("retry_policy", identifier=episode_id)` | [`runner.py`](runner.py), [`EXPERIMENT_PROTOCOL.md`](EXPERIMENT_PROTOCOL.md) |
| **2. Real Event Ingestion** | Python SDK `flagsmith==6.7.0` with explicit `events_api_url` and `flush_events()`/`close()` **strictly outside the timed HTTP loop**, logging `$flag_exposure` and two episode metrics (`160 / 160 / 160` Postgres rows) | [`scripts/run_scored_experiment.py`](scripts/run_scored_experiment.py), [`evidence/scored_run_receipt.json`](evidence/scored_run_receipt.json) |
| **3. Native Bayesian Analysis** | Flagsmith `results/refresh/` + Bayesian `lift`, `95% CrI`, and `chance_to_win` on Experiment `#2` (`retry_policy_budget_eval`) | [`evidence/scored_native_snapshot.json`](evidence/scored_native_snapshot.json), [`evidence/screenshots/flagsmith_experiment_results.png`](evidence/screenshots/flagsmith_experiment_results.png) |
| **4. Rollout Decision & Serving** | Ended Experiment `#2` with `{"rollout_decision": "control"}` at `2026-11-28T06:43:15Z`; verified 3 consecutive live `Production` evaluations return `full_jitter` (`in_experiment: false`) | [`scripts/complete_and_check_propagation.py`](scripts/complete_and_check_propagation.py), [`evidence/post_decision_propagation.json`](evidence/post_decision_propagation.json) |

### Diagnostic Replay vs. Scored Experimentation

| Mode | Purpose | Policy Source | Emits Flagsmith Scored Events? | Storage Guard |
| :--- | :--- | :--- | :---: | :--- |
| **Scored Experiment (`N = 160`)** | Pre-registered inference in local Flagsmith `Production` (Experiment `#2`, completed) | `flagsmith_prod` (`get_experiment_flag`) | **Yes (`160/160`)** | [`evidence/scored_data/`](evidence/scored_data/) (frozen) |
| **A vs B Comparison (Diagnostic Replay)** | Repeatable side-by-side HTTP physics inspection on shared seed (CLI or `:8010` UI) | Fixed A vs B (`full_jitter` vs `retry_budget`) | **No (`0`)** | Refuses `evidence/scored_data/` (`_assert_non_scored_storage`) |
| **Live Flagsmith Check** | Inspect active Flagsmith `Production` or `Development` flag serving without mutating experiment history | `flagsmith_prod_eval` / `flagsmith_dev` (`enable_events=False`) | **No (`0`)** | Local scratch DB/CSV |

---

## 2. The Retry-Budget Question & Experimental Design

Retry budgets cap retries across a client pool so failing callers do not amplify an overload ("retry storm"). Under per-job deadlines and transient brownouts, however, a shared budget that exhausts early can **starve recoverable first-attempt failures right before upstream capacity recovers**.

**Workload & Policies (Real TCP Contention, Scripted Repeatability):**
160 isolated episodes execute real HTTP/1.1 bursts (`50` scheduled jobs over `2.0 s` = `25 req/s`) against a concurrency- and queue-bounded FastAPI upstream (`base = 6` workers, `max_queue = 8`, `fault = 2` workers, real `asyncio` FIFO admission queue, real socket connections and timeouts, draining `active == 0 && queued == 0` via `/metrics/drain` between episodes). Traffic is scripted so both arms face deterministic micro-bursts and the causal mechanism is reproducible:

- **Control (`full_jitter`, per-job cap only):** AWS-style full-jitter exponential backoff (`max_attempts = 4`, `base_backoff_s = 0.04`, `max_backoff_s = 0.32`, `connect/pool/write = 0.25s`, `read = 0.40s`, `job_deadline_s = 1.25`).
- **Treatment (`full_jitter_retry_budget`, key `retry_budget`):** Identical timeouts, jitter, attempt cap, and `1.25s` deadline — plus a **shared per-episode token cap** of `round(50 × 0.20) = 10` retries (`1.20` max requests/job). First attempts bypass the budget; once `0` tokens remain, retries fail immediately (`budget_exhausted`).

**Frozen Protocol & Pre-Registered Rule ([`2f16027`](EXPERIMENT_PROTOCOL.md), [`scored_schedule.json`](protocol/scored_schedule.json), `schedule_sha256: 610f670f76c006e1fd0fce36bc4fbc5adc438a07bd52e11b4a507642d138bb40`):**
- **Metrics (1 row per `episode_id`):**
  1. **Primary (`on_time_completion_fraction`, `increase`):** fraction `[0.0, 1.0]` (`pp = 100 × Δ`) finishing `HTTP 200` within `1.25 s` of scheduled arrival.
  2. **Guardrail (`upstream_requests_per_job`, `should_not_increase`):** total requests observed at `:8011` ingress divided by `50` (`requests/job`).
- **Ship `retry_budget` ONLY IF ALL pass on the `160`-episode pooled aggregate:**
  - Validity gates (`n_control >= 50`, `n_treatment >= 50`, `0` excluded identities, independent SRM `p >= 0.001`, native/local reconciliation `<= 1e-4`), **AND**
  - Pooled $\Delta_{\text{on\_time}} \ge +0.020$ (`+2.0 pp`), Welch lower 95% CI $\ge 0.000$, Flagsmith `chance_to_win >= 0.95`, **AND**
  - Guardrail $\Delta_{\text{req/job}} \le +0.050$ with Welch upper 95% CI $\le +0.100$ req/job.
- **Otherwise:** **`HOLD_CONTROL`** (keep `full_jitter`).

---

## 3. Measured Results & Honest Verdict (`HOLD_CONTROL`)

![Measured Profile Outcomes and Decision Criteria](evidence/figures/fig2_profile_outcomes.png)

Executed all `160` frozen episodes against Flagsmith `Production` (`control = 91`, `retry_budget = 69`; Postgres warehouse `160 / 160 / 160` distinct IDs; max local-vs-native mean diff `3.2e-7`):

> **Sample Ratio Check (`91` vs `69`):** Self-hosted Flagsmith (`v2.295.2`) reports `srm_p_value: null` ([issue #9128](https://github.com/Flagsmith/flagsmith/issues/9128)), so [`integrity.py`](integrity.py) independently runs a two-sided $\chi^2_1$ test against the 50/50 split: $\chi^2_1 = 3.025, p = 0.08199 \ge 0.001$ (within expected Bernoulli sampling variance for `N = 160`). Arm allocation is also balanced across both pre-scheduled fault profiles (`Control`: `46` transient / `45` sustained; `Treatment`: `34` transient / `35` sustained), avoiding profile confounding.

### Pooled Primary Verdict (`N = 160`, `n_C = 91`, `n_T = 69`)

| Metric (Unit) | `full_jitter` Mean (SD) | `retry_budget` Mean (SD) | $\Delta$ (`T − C`) [95% Welch CI] | Flagsmith Native (`Lift` / `CrI` / `P(win)`) | Rule Check |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`on_time_completion_fraction`** (`[0,1]`) | `0.7600` (`0.1381`) | `0.6600` (`0.0931`) | **`-0.1000`** (`-10.0 pp`)<br>`[-0.1362, -0.0638]` | `-13.16%` (`[-17.50%, -8.82%]`)<br>`chance_to_win = 1.43e-9` | **FAILS** ($\ge +0.020$, CI $\ge 0$, $P \ge 0.95$) |
| **`upstream_requests_per_job`** (`req/job`) | `1.9987` (`0.2506`) | `1.2000` (`0.0000`) | **`-0.7987`** (`-40.0%` total ingress; `~80%` fewer retries)<br>`[-0.8509, -0.7465]` | `-39.96%` (`[-41.51%, -38.41%]`)<br>`chance_to_win = 1.000` | **PASSES** ($\le +0.050$, CI $\le +0.100$) |

### Predefined Fault-Profile Diagnostic Breakdown

| Fault Profile (`N` per schedule) | Arm (`n`) | On-Time Fraction Mean (SD) | On-Time $\Delta$ [95% Welch CI] | Upstream Req/Job Mean (SD) | Load $\Delta$ [95% Welch CI] | Mean 503s / Ep | Budget-Denied Jobs / Ep |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Profile A: `transient_brownout`** (`0.8–2.0 s` dip) | `full_jitter` (`46`)<br>`retry_budget` (`34`) | `0.8930` (`0.0243`)<br>`0.7518` (`0.0215`) | **`-0.1413`** (`-14.1 pp`)<br>`[-0.1515, -0.1310]` | `1.7617` (`0.0733`)<br>`1.2000` (`0.0000`) | `-0.5617`<br>`[-0.5835, -0.5400]` | `34.0`<br>`12.9` | `0.0`<br>`11.53` |
| **Profile B: `sustained_degradation`** (`0.5–4.0 s` dip) | `full_jitter` (`45`)<br>`retry_budget` (`35`) | `0.6240` (`0.0312`)<br>`0.5709` (`0.0163`) | **`-0.0531`** (`-5.3 pp`)<br>`[-0.0639, -0.0423]` | `2.2409` (`0.0652`)<br>`1.2000` (`0.0000`) | **`-1.0409`** (`-46.4%`)<br>`[-1.0605, -1.0213]` | `53.1`<br>`12.9` | `0.0`<br>`20.26` |

### Why `full_jitter` Won Here — Mechanism, Scope & Modeling Boundaries

![Aligned Scored Timeline Across Profiles and Arms](evidence/figures/fig1_diagnostic_timeline.png)

1. **Starving recovery & tail capacity:** Under `transient_brownout`, `retry_budget` gains `+2.3` first-attempt on-time completions per `50` jobs (`33.3 → 35.6`), **but loses `9.4` retried on-time completions (`11.4 → 2.0`)**, netting **`-7.1` fewer jobs on time (`44.7 → 37.6`)** because all `10` retry tokens exhaust around `1.8 s` right before workers recover `2 → 6` at `2.0 s`. Under `sustained_degradation`, `retry_budget` eliminates `75.7%` of HTTP 503s (`53.1 → 12.9`) and `46.4%` of total ingress (`2.24 → 1.20 req/job`, `62.0 → 10.0` retries/ep), yet still loses `-5.3 pp` because `20.26` denied jobs forfeit open `2.0–3.2 s` tail worker slots after new arrivals stop. *(Note: bars in `fig1` bin client-side dispatch timestamps for `observed_upstream = 1`, whereas headline `upstream_requests_per_job` uses upstream `:8011` ingress counters.)*
2. **Zero-cost `503` load shedding in [`upstream_service.py`](upstream_service.py):** Rejecting excess requests with `HTTP 503` returns immediately before acquiring a worker slot (`~0 ms` upstream work cost), so extra retries (`full_jitter` holds a per-job cap of `4` attempts and `1.25 s` deadline) never reduced upstream goodput. Under real admission CPU/lock contention or DB pool thrashing, excess ingress can flip that trade-off.
3. **Static cap vs. sliding retry budgets in [`policies.py`](policies.py):** `SharedRetryBudget` models a non-replenishing `10`-token per-episode cap (`20%` of `50` jobs) rather than an Envoy/Google-SRE success-replenished sliding ratio. Testing a replenishing `retry_budget_sliding` arm and non-zero `503` admission cost is the clear next `Protocol v2` step—not extrapolated from this `HOLD_CONTROL` verdict.

---

## 4. Evidence & Artifact Index

- **Pre-Registered Protocol & Schedule:** [`EXPERIMENT_PROTOCOL.md`](EXPERIMENT_PROTOCOL.md) · [`protocol/scored_schedule.json`](protocol/scored_schedule.json)
- **Verification Report & Receipts:** [`evidence/scored_verification_report.json`](evidence/scored_verification_report.json) · [`evidence/scored_native_snapshot.json`](evidence/scored_native_snapshot.json) · [`evidence/scored_run_receipt.json`](evidence/scored_run_receipt.json) · [`evidence/post_decision_propagation.json`](evidence/post_decision_propagation.json)
- **Raw Scored Telemetry (160 episodes / 8,000 jobs / 13,234 attempts):** [`episodes.csv`](evidence/scored_data/episodes.csv) · [`jobs.csv`](evidence/scored_data/jobs.csv) · [`attempts.csv`](evidence/scored_data/attempts.csv)
- **Regenerated Figures & Manifest:** [`fig1_diagnostic_timeline.png`](evidence/figures/fig1_diagnostic_timeline.png) · [`fig2_profile_outcomes.png`](evidence/figures/fig2_profile_outcomes.png) · [`report_manifest.json`](evidence/figures/report_manifest.json)

<details>
<summary>View Flagsmith Native Experiment #2 Results (Pre-Completion Snapshot while Running) & Gateway Diagnostic Replay</summary>

| Flagsmith Native Experiment `#2` Results (Pre-Completion `Running` Snapshot at `06:37 UTC`, Prior to Ending on `Control`) | Gateway Diagnostic Replay (`:8010`) |
| :---: | :---: |
| ![Flagsmith Native Results](evidence/screenshots/flagsmith_experiment_results.png) | ![Gateway Diagnostic Replay](evidence/screenshots/gateway_diagnostic_replay_demo.png) |

</details>

---

## 5. Reproduce From a Clean Checkout

### Prerequisites & Sample Environment

- **Required for offline verification, report regeneration, tests, and local HTTP replay:** Python `>=3.12` and [`uv`](https://docs.astral.sh/uv/).
- **Required only to spin up a fresh local Flagsmith instance:** Docker + Docker Compose v2 and [Flagsmith CLI v2](https://docs.flagsmith.com/clients/cli). Note that a fresh Compose volume starts empty without Experiment `#2`; historical Flagsmith outputs are preserved in [`evidence/scored_native_snapshot.json`](evidence/scored_native_snapshot.json) and [`evidence/scored_data/`](evidence/scored_data/).
- Sample configuration templates (no real secrets stored in git): [`.env.example`](.env.example) and [`flagsmith/flagsmith.env.example`](flagsmith/flagsmith.env.example).

Install locked Python dependencies (`pyproject.toml` + `uv.lock`):

```bash
uv sync --dev
```

### Quick Start: Single-Command Full Stack (Docker Compose)

Boot **self-hosted Flagsmith (`:8000`)**, **RetryGuard Upstream (`:8011`)**, **RetryGuard Gateway UI (`:8010`)**, and automatic `retry_policy` bootstrapping in one command:

```bash
docker compose up -d --build
```

Then open **`http://localhost:8010`** (RetryGuard UI) and **`http://localhost:8000`** (Flagsmith Dashboard). Stop with `docker compose down` (preserves Postgres data volume).

### A. Offline Independent Verification, Figures & Tests (Zero Docker / Zero Secrets)

Independently recompute all `160`-episode / `8,000`-job / `13,234`-attempt integrity checks, arm counts (`91` vs `69`), SRM ($\chi^2_1 = 3.025, p = 0.08199$), Welch 95% CIs, Flagsmith snapshot reconciliation (`<= 1e-4`), and **`HOLD_CONTROL`** directly from the checked-in CSVs (`mode=csv_only`), regenerate both PNG/SVG figures, and run the test suite:

```bash
uv run python verify_experiment.py --csv-only
rm -rf evidence/figures
uv run python report.py
uv run pytest -v
```

Expected: `verify_experiment.py --csv-only` prints `Validity passed: True | blockers=[]` and `Decision: HOLD_CONTROL | rollout=control | policy=full_jitter` cleanly without modifying checked-in files; `report.py` writes 5 files to `evidence/figures/`; `uv run pytest -v` passes **17/17** tests.

### B. Local Upstream + Gateway & Repeatable Diagnostic Replay (`:8011` / `:8010`)

Runs real HTTP contention and side-by-side replay **without touching Flagsmith `Production` or `evidence/scored_data/`**:

```bash
# Terminal 1 — Upstream fault-injection service (:8011)
uv run uvicorn upstream_service:app --host 127.0.0.1 --port 8011

# Terminal 2 — Gateway & interactive replay UI (:8010)
uv run uvicorn gateway_app:app --host 127.0.0.1 --port 8010

# Terminal 3 — CLI like-for-like replay (same seed=202, transient_brownout, N=50)
uv run python runner.py --replay \
  --profile transient_brownout --seed 202 --offered-jobs 50 --arrival-window-s 2.0 \
  --db-path /tmp/retryguard_replay/dev.db --csv-dir /tmp/retryguard_replay/csv
```

Or open `http://127.0.0.1:8010` in a browser and click **Run A vs B Comparison** (side-by-side Control vs Retry Budget) or **Run Live Flagsmith Check** (reads active `Production` flag; status banner confirms `Scored Events Emitted: 0`).

### C. Optional: Fresh Local Flagsmith Stack + Non-Scored Flagsmith Smoke Check

To boot self-hosted Flagsmith (`:8000` / `:8001`), seed the `retry_policy` flag, and run an isolated Flagsmith-backed HTTP smoke episode against `:8011` (`enable_events=False`, zero scored events):

```bash
./scripts/setup_flagsmith.sh
set -a && source flagsmith/flagsmith.env && set +a

# Evaluates live Flagsmith `retry_policy` in Development against :8011 without emitting scored events
uv run python runner.py \
  --profile healthy --policy-source flagsmith_dev \
  --seed 101 --offered-jobs 20 --arrival-window-s 1.0 \
  --db-path /tmp/retryguard_smoke/dev.db --csv-dir /tmp/retryguard_smoke/csv
```

*(Swap `--policy-source flagsmith_prod_eval` when running against an initialized `Production` environment to verify read-only `Production` serving with `enable_events=False`.)*
Expected smoke JSON output includes `"profile": "healthy"`, `"policy_source": "flagsmith_dev"`, `"assigned_policy": "full_jitter"`, `"offered_jobs": 20`, `"on_time_completion_fraction": 1.0`, `"upstream_requests_per_job": 1.0`, `"scored_event_emitted": 0`, `"drain_verified": 1`.
