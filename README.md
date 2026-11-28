# RetryGuard

> **When an upstream dependency slows down, did retries save jobs or crowd out new work?**
>
> A pre-registered **Flagsmith Experimentation** study over real constrained HTTP traffic (`N = 160` isolated episodes, `8,000` jobs, `13,234` HTTP attempts): adding a shared **20% per-episode retry budget** (`full_jitter_retry_budget`) to AWS-style full-jitter exponential backoff (`full_jitter`) cut upstream ingress load by **40.0%** (`-0.799 req/job`) **but reduced on-time completion by `10.0 pp`** (`0.7600 → 0.6600`, Welch 95% CI `[-0.1362, -0.0638]`, Flagsmith `chance_to_win = 1.43e-9`). Following the pre-registered decision rule, Flagsmith ended Experiment `#2` with **`HOLD_CONTROL`** and served **`full_jitter` (`control`)** in `Production`.

[![Frozen Protocol](https://img.shields.io/badge/Protocol-v1.0.0_(2f16027)-1f2937)](EXPERIMENT_PROTOCOL.md)
[![Experiment Verdict](https://img.shields.io/badge/Verdict-HOLD__CONTROL_(full__jitter)-d97706)](evidence/scored_verification_report.json)
[![Reproducibility](https://img.shields.io/badge/Offline_Report-report.py-2563eb)](report.py)

![Measured Profile Outcomes and Decision Criteria](evidence/figures/fig2_profile_outcomes.png)

---

## 1. The Retry-Budget Question & Hypothesis

Retry budgets limit total retries across a client pool so failing clients do not amplify an overload ("retry storm"). However, under fixed per-job deadlines and transient brownouts, a shared budget that exhausts early can **starve recoverable first-attempt failures right before upstream capacity recovers**.

**RetryGuard** isolates this trade-off with real HTTP/1.1 requests between a FastAPI gateway (`gateway_app.py`, `:8010`) and a concurrency- and queue-bounded FastAPI upstream (`upstream_service.py`, `:8011`):

- **Control (`full_jitter`):** AWS-style full-jitter exponential backoff (`max_attempts = 4`, `base_backoff_s = 0.04`, `max_backoff_s = 0.32`, `job_deadline_s = 1.25`).
- **Treatment (`full_jitter_retry_budget`, Flagsmith key `retry_budget`):** Identical backoff, timeouts (`connect/pool/write = 0.25s`, `read = 0.40s`), attempt cap, and `1.25s` deadline — plus a **shared per-episode token bucket** of `round(50 × 0.20) = 10` retries (`1.20` max requests/job). First attempts bypass the budget; retries fail immediately (`budget_exhausted`) once tokens reach `0`.

**Measured Scope:** Conclusions apply to open-loop bursts (`50` jobs / `2.0 s` = `25 req/s`) hitting a bounded upstream (`base = 6` workers, `max_queue = 8`, `fault = 2` workers) with a `20%` shared retry budget. They do not imply retry budgets fail under catastrophic deadlocks (`> 200%` sustained overload with zero recovery) or higher budget ratios without running an additional protocol.

---

## 2. How Flagsmith Is Load-Bearing

Flagsmith (`flagsmith:2.295.2` + built-in PostgreSQL warehouse on `:8000`) is the experimentation control plane throughout the lifecycle:

| Stage | Flagsmith Feature / API Used | Artifact / Proof |
| :--- | :--- | :--- |
| **1. Policy Assignment (SUTVA-Safe)** | Multivariate feature `retry_policy` (`control` → `full_jitter`, `retry_budget` → `full_jitter_retry_budget`) evaluated **once per isolated episode** via `get_experiment_flag("retry_policy", identifier=episode_id)` | [`runner.py`](runner.py), [`EXPERIMENT_PROTOCOL.md`](EXPERIMENT_PROTOCOL.md) |
| **2. Event Ingestion** | Python SDK `flagsmith==6.7.0` with explicit `events_api_url` and `flush_events()`/`close()` **outside the timed HTTP loop**, logging `$flag_exposure` and two episode metrics | [`scripts/run_scored_experiment.py`](scripts/run_scored_experiment.py), [`evidence/scored_run_receipt.json`](evidence/scored_run_receipt.json) |
| **3. Native Analysis** | Flagsmith `results/refresh/` + Bayesian inference (`lift`, `95% CrI`, `chance_to_win`) on Experiment `#2` (`retry_policy_budget_eval`) | [`evidence/scored_native_snapshot.json`](evidence/scored_native_snapshot.json), [`evidence/screenshots/flagsmith_experiment_results.png`](evidence/screenshots/flagsmith_experiment_results.png) |
| **4. Decision & Live Serving** | Ended Experiment `#2` with `{"rollout_decision": "control"}` at `2026-11-28T06:43:15Z`; verified 3 consecutive live `Production` evaluations return `full_jitter` (`in_experiment: false`) | [`scripts/complete_and_check_propagation.py`](scripts/complete_and_check_propagation.py), [`evidence/post_decision_propagation.json`](evidence/post_decision_propagation.json) |

### Diagnostic Replay vs. Scored Experimentation

| Mode | Purpose | Policy Source | Emits Flagsmith Scored Events? | Storage Guard |
| :--- | :--- | :--- | :---: | :--- |
| **Scored Experiment (`N = 160`)** | Pre-registered inference in Flagsmith `Production` (Experiment `#2`, now completed) | `flagsmith_prod` (`get_experiment_flag`) | **Yes (`160/160`)** | [`evidence/scored_data/`](evidence/scored_data/) (frozen) |
| **Like-for-Like Diagnostic Replay** | Deterministic side-by-side physics inspection on shared arrival seed (CLI or `:8010` UI) | Explicit override (`full_jitter` vs `retry_budget`) | **No (`0`)** | Refuses `evidence/scored_data/` (`_assert_non_scored_storage`) |
| **Post-Decision Live Check** | Verify live `Production` rollout value without mutating experiment history | `flagsmith_prod_eval` (`enable_events=False`) | **No (`0`)** | Local scratch DB/CSV |

---

## 3. Experimental Design, Metrics & Decision Rule

All workload parameters, arrival seeds, upstream impairment windows, and ship criteria were **frozen in git before any Flagsmith `Production` event was sent** ([commit `2f16027`](EXPERIMENT_PROTOCOL.md), [`protocol/scored_schedule.json`](protocol/scored_schedule.json), `schedule_sha256: 610f670f76c006e1fd0fce36bc4fbc5adc438a07bd52e11b4a507642d138bb40`):

- **Unit of Randomization:** Isolated **episode** (`rg_scored_001`..`rg_scored_160`), alternating strictly `transient_brownout` (`80` eps) and `sustained_degradation` (`80` eps), each draining upstream (`active == 0 && queued == 0` via `/metrics/drain`) before resetting upstream state.
- **Metrics & Units (1 row per `episode_id`):**
  1. **Primary (`on_time_completion_fraction`, direction `increase`):** fraction `[0.0, 1.0]` (`pp = 100 × Δ`) of the `50` offered jobs finishing `HTTP 200` within `1.25 s` of their scheduled arrival.
  2. **Guardrail (`upstream_requests_per_job`, direction `should_not_increase`):** total requests arriving at `:8011` ingress divided by `50` (`requests/job`).
- **Pre-Registered Rollout Rule (evaluated on the `160`-episode pooled aggregate):**
  - **Validity gates:** `n_control >= 50`, `n_treatment >= 50`, `0` excluded identities, independent $\chi^2_1$ SRM check `p >= 0.001` (self-hosted Flagsmith reports `srm_p_value: null`), local-vs-native metric reconciliation `<= 1e-4`, `0` integrity violations.
  - **Ship `retry_budget` ONLY IF ALL pass:**
    1. Pooled $\Delta_{\text{on\_time}} \ge +0.020$ (`+2.0 pp`), **AND**
    2. Lower 95% Welch CI bound $\ge +0.000$, **AND**
    3. Flagsmith native `chance_to_win >= 0.95`, **AND**
    4. Guardrail $\Delta_{\text{req/job}} \le +0.050$ with upper 95% Welch CI bound $\le +0.100$ req/job.
  - **Otherwise:** **`HOLD_CONTROL`** (keep `full_jitter`).

---

## 4. Measured Results & Honest Verdict (`HOLD_CONTROL`)

Executed all `160` frozen episodes against Flagsmith `Production` (`control = 91`, `retry_budget = 69`; Postgres warehouse `160 / 160 / 160` distinct IDs; independent SRM $\chi^2_1 = 3.025, p = 0.08199$; max local-vs-native mean diff `3.2e-7`):

### Pooled Primary Verdict (`N = 160`, `n_C = 91`, `n_T = 69`)

| Metric (Unit) | `full_jitter` Mean (SD) | `retry_budget` Mean (SD) | $\Delta$ (`T − C`) [95% Welch CI] | Flagsmith Native (`Lift` / `CrI` / `P(win)`) | Rule Check |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`on_time_completion_fraction`** (`[0,1]`) | `0.7600` (`0.1381`) | `0.6600` (`0.0931`) | **`-0.1000`** (`-10.0 pp`)<br>`[-0.1362, -0.0638]` | `-13.16%` (`[-17.50%, -8.82%]`)<br>`chance_to_win = 1.43e-9` | **FAILS** ($\ge +0.020$, CI $\ge 0$, $P \ge 0.95$) |
| **`upstream_requests_per_job`** (`req/job`) | `1.9987` (`0.2506`) | `1.2000` (`0.0000`) | **`-0.7987`** (`-40.0%`)<br>`[-0.8509, -0.7465]` | `-39.96%` (`[-41.51%, -38.41%]`)<br>`chance_to_win = 1.000` | **PASSES** ($\le +0.050$, CI $\le +0.100$) |

### Predefined Fault-Profile Diagnostic Breakdown

| Fault Profile (`N` per schedule) | Arm (`n`) | On-Time Fraction Mean (SD) | On-Time $\Delta$ [95% Welch CI] | Upstream Req/Job Mean (SD) | Load $\Delta$ [95% Welch CI] | Mean 503s / Ep | Budget-Denied Jobs / Ep |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Profile A: `transient_brownout`** (`0.8–2.0 s` dip) | `full_jitter` (`46`)<br>`retry_budget` (`34`) | `0.8930` (`0.0243`)<br>`0.7518` (`0.0215`) | **`-0.1413`** (`-14.1 pp`)<br>`[-0.1515, -0.1310]` | `1.7617` (`0.0733`)<br>`1.2000` (`0.0000`) | `-0.5617`<br>`[-0.5835, -0.5400]` | `34.0`<br>`12.9` | `0.0`<br>`11.53` |
| **Profile B: `sustained_degradation`** (`0.5–4.0 s` dip) | `full_jitter` (`45`)<br>`retry_budget` (`35`) | `0.6240` (`0.0312`)<br>`0.5709` (`0.0163`) | **`-0.0531`** (`-5.3 pp`)<br>`[-0.0639, -0.0423]` | `2.2409` (`0.0652`)<br>`1.2000` (`0.0000`) | **`-1.0409`** (`-46.4%`)<br>`[-1.0605, -1.0213]` | `53.1`<br>`12.9` | `0.0`<br>`20.26` |

### Why Retry Budgets Lost on SLA Despite Cutting Load by 40%

![Aligned Scored Timeline Across Profiles and Arms](evidence/figures/fig1_diagnostic_timeline.png)

- **Profile A (`transient_brownout`):** Queue saturation hits around `1.4–1.6 s`. `retry_budget` spends all `10` retry tokens by `~1.8 s`, leaving **`0.00` retries after `2.0 s`** right when capacity restores to `6` workers. `full_jitter` retries `~7.0` jobs during `2.0–2.2 s` recovery and wins by **`+14.1 pp`** (`89.3%` vs `75.2%`).
- **Profile B (`sustained_degradation`):** `retry_budget` eliminates **`75.7%` of HTTP 503s** (`53.1 → 12.9`) and **`46.4%` of upstream ingress** (`2.24 → 1.20 req/job`), yet still trails by **`-5.3 pp`** because denying retries to `20.26` jobs/episode throws away available `2.0–3.2 s` tail capacity (`max_queue + 2 workers`) once new arrivals stop at `2.0 s`.

---

## 5. Evidence & Artifact Index

- **Pre-Registered Protocol & Schedule:** [`EXPERIMENT_PROTOCOL.md`](EXPERIMENT_PROTOCOL.md) · [`protocol/scored_schedule.json`](protocol/scored_schedule.json)
- **Verification Report & Receipts:** [`evidence/scored_verification_report.json`](evidence/scored_verification_report.json) · [`evidence/scored_native_snapshot.json`](evidence/scored_native_snapshot.json) · [`evidence/scored_run_receipt.json`](evidence/scored_run_receipt.json) · [`evidence/post_decision_propagation.json`](evidence/post_decision_propagation.json)
- **Raw Scored Telemetry (160 episodes / 8,000 jobs / 13,234 attempts):** [`episodes.csv`](evidence/scored_data/episodes.csv) · [`jobs.csv`](evidence/scored_data/jobs.csv) · [`attempts.csv`](evidence/scored_data/attempts.csv)
- **Regenerated Figures & Manifest:** [`fig1_diagnostic_timeline.png`](evidence/figures/fig1_diagnostic_timeline.png) · [`fig2_profile_outcomes.png`](evidence/figures/fig2_profile_outcomes.png) · [`report_manifest.json`](evidence/figures/report_manifest.json)
- **Captured Dashboard & Gateway Screens:**

<details>
<summary>View Flagsmith Native Experiment Dashboard & Gateway Replay Screenshots</summary>

| Flagsmith Native Experiment `#2` Results | Gateway Diagnostic Replay (`:8010`) |
| :---: | :---: |
| ![Flagsmith Native Results](evidence/screenshots/flagsmith_experiment_results.png) | ![Gateway Diagnostic Replay](evidence/screenshots/gateway_diagnostic_replay_demo.png) |

</details>

---

## 6. Reproduce From a Clean Checkout

### Prerequisites & Sample Environment

- **Required for offline report, tests, and local HTTP replay:** Python `>=3.12` and [`uv`](https://docs.astral.sh/uv/).
- **Required only for live local Flagsmith stack:** Docker + Docker Compose v2 and [Flagsmith CLI v2](https://docs.flagsmith.com/clients/cli).
- Sample configuration templates (no real secrets stored in git): [`.env.example`](.env.example) and [`flagsmith/flagsmith.env.example`](flagsmith/flagsmith.env.example).

Install locked Python dependencies (`pyproject.toml` + `uv.lock`):

```bash
uv sync --dev
```

### A. Offline Report Regeneration & Automated Tests (Zero Docker / Zero Secrets)

Regenerate both PNG/SVG figures and `report_manifest.json` cleanly from the checked-in `evidence/scored_data/*.csv`, frozen protocol, and verification report, and run all Phase 2–5 tests:

```bash
rm -rf evidence/figures
uv run python report.py
uv run pytest -v
```

Expected: `report.py` exits `0` writing 5 files to `evidence/figures/` (`"decision": "HOLD_CONTROL"`, `"selected_policy": "full_jitter"`); `uv run pytest -v` passes **15/15** tests.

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

Or open `http://127.0.0.1:8010` in a browser and click **Run Like-for-Like Replay** (status banner confirms `Scored Events Emitted: 0`).

### C. Optional: Full Local Flagsmith Stack + Non-Scored Smoke Check (`Development` Only)

To boot self-hosted Flagsmith (`:8000` / `:8001`), connect its Postgres warehouse, and verify SDK transport cleanly against the **`Development`** environment (keeping any `Production` scored run strictly separate):

```bash
./scripts/setup_flagsmith.sh
set -a && source flagsmith/flagsmith.env && set +a

# Run an isolated non-scored explicit smoke episode via HTTP (:8011)
uv run python runner.py \
  --profile healthy --policy-source explicit --policy full_jitter \
  --seed 101 --offered-jobs 20 --arrival-window-s 1.0 \
  --db-path /tmp/retryguard_smoke/dev.db --csv-dir /tmp/retryguard_smoke/csv
```

Expected smoke JSON output includes `"profile": "healthy"`, `"offered_jobs": 20`, `"on_time_completion_fraction": 1.0`, `"upstream_requests_per_job": 1.0`, `"scored_event_emitted": 0`, `"drain_verified": 1`. If you also create the disposable Phase 1 canary flag (`canary_policy`) in `Development`, `uv run python scripts/canary_smoke.py --mode smoke --flag canary_policy --initial-count 4` verifies SDK evaluation against `Development` (`FLAGSMITH_DEV_ENV_KEY`).
