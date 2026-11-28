# RetryGuard v2 — Build-Ready Track 01 Plan (Post-Review Revision)

> **Status:** Revised after ruthless SRE & Hackathon Judge critique ([`RETRYGUARD_REVIEW_HANDOFF.md`](file:///home/user/personal/togglewars/RETRYGUARD_REVIEW_HANDOFF.md)).
> **Epistemic Hygiene:** Everything below specifies **planned architecture, pre-registered rules, and verification checks to run**—nothing is claimed as observed until executed and logged.

---

## 1. Hackathon Constraints & Judging Alignment

- **Target Track:** **Track 01 — "Test Something Real" (\$2,000 cash)** (Toggle Wars: Nov 26 – **Nov 29, 2026, 8:00 PM IST hard cutoff**).
- **Builder & Time:** Solo Python developer; **~33 hours remaining** as of Saturday morning.
- **Official Scorecard Focus ([WeMakeDevs Judging Guide](https://www.wemakedevs.org/blogs/how-to-win-toggle-wars)):**
  1. **Use of Flagsmith:** Flag must be the core mechanism (delete Flagsmith → behavior stops changing).
  2. **Impact & Creativity:** Real engineering question, honest scope, no overselling inconclusive or cherry-picked numbers.
  3. **Track 01 Specifics:** Clear hypothesis, multivariate flag variations (`control` + keyed challenger), real app events, and statistical explanation of credible intervals + guardrails.
  4. **Demo Video (~2 min, 25% of score):** Hook in 15s, working product + Flagsmith dashboard, honest rollout decision.

---

## 2. The Upgraded Experiment (Why This Moved From 3/10 → 9.5/10 Architecture)

### What We Changed Based on Critique
1. **Fixed Interference (SUTVA) via Episode-Level Randomization:**
   - *Old flaw:* Per-job randomization hitting one shared upstream caused control and challenger traffic to pollute each other's queue, making 100%-rollout claims invalid.
   - *Fix:* **One isolated brownout episode = one `episode_id` = one Flagsmith identity.** Flagsmith assigns the entire episode 50/50 to either `control` or `retry_budget`. All upstream work drains completely between episodes so every episode reflects a clean whole-workload rollout.
2. **Upgraded Baseline & Challenger to a Real SRE Decision:**
   - *Old flaw:* Testing fixed exponential backoff vs. jitter re-proves AWS's 2015 blog post, and an async deferred circuit-breaker queue cheats by waiting out short brownouts.
   - *Fix:* Test **two policies an SRE would actually debate shipping**, with identical attempt caps, per-attempt timeouts, retryable errors, and end-to-end job deadlines:
     - **`control` (`full_jitter`):** Full-jitter exponential backoff (`sleep ~ Uniform(0, min(cap, base * 2^attempt))`), per-job max attempts, shared end-to-end deadline.
     - **`challenger` (key: `full_jitter_retry_budget`):** The exact same full-jitter policy **plus a shared upstream retry budget** (Google SRE pattern). First attempts bypass the budget; retries draw from a shared token/ratio budget; once exhausted, subsequent retries are skipped (and those failed jobs remain in the offered-job denominator).
3. **Removed All Artificial Engineering:**
   - Deleted the artificial 10% hard-failure injection and deleted any grid search for "≥20% separation."
   - Use a small pilot only to verify healthy baseline capacity and verify that two pre-frozen fault profiles behave cleanly:
     - **Profile A (Brief Transient):** Short impairment where retries can recover jobs before the deadline.
     - **Profile B (Sustained Capacity Drop):** Longer/deeper capacity drop where excess retries can crowd out fresh first attempts.
   - **Publish both profiles honestly**—even if the challenger wins in one and hurts or holds in the other.
4. **Statistical & Measurement Rigor:**
   - Measure **actual upstream ingress** (separating `first_attempt` vs. `retry` vs. capacity rejections) outside client connection-pool waits.
   - Replay fixed pre-scheduled arrival traces with synchronous Flagsmith calls and logging kept strictly **outside** the request-timing loop.
   - Keep `jobs_raw` / `episodes_raw` local CSV/SQLite logs so any judge can recompute every number in Flagsmith.

---

## 3. Exact Flagsmith Configuration & Pre-Registered Decision Rule

### A. Multivariate Flag Setup
- **Flag Name:** `retry_policy` (start multivariate from day one; 100% experiment enrollment; 50/50 split)
  - Base / Control value: `full_jitter` *(Flagsmith reserved exposure key: `control`)*
  - Variation 1 value: `full_jitter_retry_budget` *(Explicit key required: `retry_budget`)*
- **SDK Wiring (`flagsmith >= 6.3.0`):**
  - Initialize with `enable_events=True` and `EventProcessorConfig(max_buffer_items=1)` (plus explicit flush/close before exit).
  - If using local Docker instead of Cloud: run our upstream on `:8001` (avoiding `:8000` conflict with Flagsmith) and set both `api_url="http://localhost:8000/api/v1/"` and `events_api_url="http://localhost:8000/api/"`.
  - Per episode: call `flag = flagsmith.get_experiment_flag("retry_policy", identifier=episode_id)` before starting the episode, dispatch strictly on `flag.value`, and log `flag.variant` locally alongside `episode_id`.

### B. Metrics (One Numeric Value per `episode_id` per Metric)
| Role | Metric Name (exact, case-sensitive) | Aggregation | Expected Direction | Formula Logged Per Episode |
| :--- | :--- | :--- | :--- | :--- |
| **Primary** | `on_time_completion_fraction` | `mean` | `increase` | `(jobs completed <= shared_deadline) / total_offered_jobs` |
| **Guardrail** | `upstream_requests_per_job` | `mean` | `should not increase` | `(all requests observed at upstream ingress) / total_offered_jobs` |

*(Note: Flagsmith Experimentation Beta supports `occurrence`, `count`, `sum`, and `mean`—no p95/p99. Client-side terminal latency is kept in local diagnostics rather than used as a Flagsmith metric, because failing fast can artificially flatter mean latency.)*

### C. Sample Sizing & Pre-Registered Rollout Rule (Written Before Scored Run)
- **Target Sample Size:** Pilot episode-level variance first; aim for **~150–180 pre-scheduled episodes** (~75–90 per arm in expectation), comfortably clearing Flagsmith's **50-identity per arm** display minimum while preventing early-peeking bias.
- **Pre-Registered Decision Criteria (Example Thresholds to Lock Before Scored Run):**
  - **Minimum Worthwhile Gain:** Lower bound of 95% credible interval (or pre-specified absolute/relative lift threshold) for `on_time_completion_fraction` clears our pre-registered minimum worthwhile improvement (e.g., `+3 percentage points` / positive clear-of-zero interval), **and**
  - **Maximum Guardrail Tolerance:** `upstream_requests_per_job` does not exceed control beyond our pre-registered tolerance (and ideally decreases).
  - **Honest Rollout / Hold:** If either criterion misses—or if Profile A vs. Profile B reveals a context-dependent trade-off—**do not force a win**. Keep control or ship only if the pre-registered criteria pass, and explain the exact trade-off in the demo and README.

---

## 4. Lean 33-Hour Scope (What We Keep vs. What We Cut)

**KEEP (Critical Path Only):**
1. `upstream_service.py` (**Port `8001`**): Constrained FastAPI + Uvicorn HTTP dependency with fixed concurrency slots, bounded queue, deterministic fault-profile controller (healthy / transient / sustained brownout), and an **ingress metrics endpoint** recording exact capacity, `first_attempt` arrivals, `retry` arrivals, and rejections.
2. `runner.py`: Reproducible Python `asyncio` + `httpx` episode runner executing pre-generated deterministic arrival traces against `:8001`, enforcing identical attempt caps/timeouts/deadlines across arms, draining upstream cleanly between episodes, writing per-episode + per-job CSV/SQLite logs, and reporting `episode_id` outcomes to Flagsmith.
3. `report.py`: Generates clean publication-grade timeline charts (Upstream Capacity + First Attempts + Retries + On-Time Completions on shared axes) comparing like-for-like trace replays and aggregate episode results, plus independent **Sample Ratio Check** (guarding against [Flagsmith issue #9128](https://github.com/Flagsmith/flagsmith/issues/9128)) and local-vs-Flagsmith reconciliation.
4. Native Flagsmith Experimentation results + verified post-decision fresh-episode rollout check.

**CUT (Time Sinks That Add Zero Score):**
- `@flagsmith_retry` generic library packaging
- Deferred circuit-breaker queue / 3rd arm
- Live SSE/HTMX/Chart.js dashboard & live SQLite web inspector
- Track 04 `SKILL.md` double-dip (unless Track 01 video, README, and fresh-clone test are 100% done early)

---

## 5. Mandatory Pre-Flight & Execution Order

### Phase 1 — Flagsmith Warehouse & Disposable Canary (IMMEDIATE PRIORITY)
*Warning: Flagsmith notes first Cloud warehouse events can take time to materialize.*
1. Connect Flagsmith Cloud managed warehouse (or verify local Docker Postgres warehouse immediately).
2. Create a **disposable canary experiment** (`canary_flag`, multivariate with explicit keys, 50/50 split, `mean` metric).
3. Fire test episodes via `flagsmith>=6.3.0` (`max_buffer_items=1`), flush/close, refresh results, and **verify independently**:
   - Both arms show expected ~50/50 exposures (no missing key / no SRM).
   - Exact `mean` metric values in Flagsmith match local CSV logs.
   - Rehearse ending the canary experiment and verifying fresh `get_experiment_flag()` calls receive the rolled-out value.
   - *Keep all canary/smoke data strictly out of the scored experiment.*

### Phase 2 — Build & Pilot (Saturday Afternoon)
1. Implement `upstream_service.py` (:8001) + `runner.py` with fixed trace generator and clean drain barrier between episodes.
2. Run a small **pilot** to verify healthy capacity, confirm `httpx` pool/timeout separation (timeouts don't happen before leaving client pool), and inspect episode-level variance under both Profile A (Brief Transient) and Profile B (Sustained Capacity Drop).
3. Freeze arrival traces, fault schedules, policy parameters, episode count, and rollout criteria in config/README **before** starting the scored run.

### Phase 3 — Scored Experiment & Verification (Saturday Evening)
1. Start the real `retry_policy` experiment in Flagsmith.
2. Execute the full pre-registered episode schedule (~150–180 episodes).
3. Wait for warehouse ingestion, call refresh (respecting 5-minute rate limit), verify **As of** timestamp, run local SRM + reconciliation check against CSV logs, screenshot results, and execute the pre-registered decision (roll out winner OR hold control).
4. Verify a fresh episode through the running app receives the post-decision flag value.

### Phase 4 — Visual Report, README & Demo Video (Sunday Morning – 18:30 IST)
1. Run `report.py` to generate the timeline figure (Capacity + First Attempts + Retries + On-Time Completions) and episode summary tables.
2. Write `README.md` with exact env vars, single-command reproduction from saved logs + live rerun instructions, hypothesis, pre-registered rules, and honest Flagsmith interpretation.
3. Record **2-minute Demo Video**:
   - **0:00–0:15 Hook:** *"When this dependency slowed down, did retries save jobs or crowd out new work?"* Show same arrival trace, deadline, and capacity drop -> actual on-time completions by 0:10 -> Flagsmith decision by 0:15.
   - **0:15–1:15 Proof:** Show timeline chart (first attempts vs retries vs capacity), transient vs sustained profile results, and local raw-log reconciliation.
   - **1:15–2:00 Flagsmith Live:** Show native Flagsmith exposures, `on_time_completion_fraction` & `upstream_calls` guardrail, credible intervals, and ending the experiment + fresh episode verification.
4. Dry-run fresh clone setup and submit before **Sunday 18:30 IST** (90-minute safety buffer).
