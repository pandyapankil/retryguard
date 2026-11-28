# `RetryGuard` Execution Roadmap — Track 01 (\$2,000)

- **Start:** Saturday, Nov 28, 2026 — 10:45 AM IST
- **Hard Deadline:** Sunday, Nov 29, 2026 — 8:00 PM IST (**Target submit: 6:30 PM IST**, 90-min buffer)
- **Environment Verified:** Docker + Compose v2.29.7 ready; Python 3.14 + `uv` ready; ports `8000, 8001, 8010, 8011` free.

---

## Port & Service Map (No Collisions)
- **Flagsmith Local Stack (Docker Compose):** `:8000` (API/UI) & `:8001` (Flagsmith compose service)
  - SDK `api_url`: `http://localhost:8000/api/v1/`
  - SDK `events_api_url`: `http://localhost:8000/api/` *(required for `flagsmith_database` Postgres event storage)*
- **RetryGuard Upstream Dependency (`upstream_service.py`):** `:8011`
- **RetryGuard Gateway & Live Replay App (`gateway_app.py`):** `:8010`

---

## Phase 0 — Local Flagsmith Stack & CLI Setup (Sat 10:45 – 11:30 IST)
**Goal:** Boot self-hosted Flagsmith with Experimentation enabled and store secrets safely outside git.
1. Create `flagsmith/` directory (gitignored for env secrets), download official `docker-compose.yml`, and run `docker compose up -d`.
2. Wait for `http://localhost:8000/health/liveness/` = `200` and `migrate-db` exit code `0`. Verify `/version/` reports `experimentation_enabled: true`.
3. Bootstrap admin user (`POST /api/v1/auth/users/`), org, project (`retryguard`), and environments (`Development`, `Production`).
4. Connect `Development` environment to Flagsmith's built-in PostgreSQL warehouse (`warehouse_type: "postgres", config: {"source": "flagsmith_database"}`) and verify `"status": "connected"`.
5. Install Flagsmith CLI v2 (`flagsmith --version`), create an org master API key, save host-scoped credentials to `flagsmith/flagsmith.env` (`chmod 600`), and verify `flagsmith project list`.
6. Create `.gitignore` immediately so `flagsmith.env`, `.env`, and SQLite/temp artifacts never leak keys.

**Exit Gate:** `flagsmith auth status` passes and Dashboard loads at `http://localhost:8000`.

---

## Phase 1 — Disposable Canary Experiment (Sat 11:30 – 12:15 IST)
**Goal:** Prove end-to-end Python SDK (`flagsmith>=6.3.0`) ingestion, exposure deduplication, `mean` metric calculation, and rollout propagation before writing app logic.
1. Initialize Python project with `uv` (`fastapi`, `uvicorn`, `httpx`, `flagsmith>=6.3.0`, `matplotlib`, `pytest`).
2. Create a disposable flag `canary_policy` (`control` + variation with explicit `--key`), one `mean` metric `canary_score`, and start a canary experiment.
3. Run a 10-episode test script (`EventProcessorConfig(max_buffer_items=1)` + explicit flush/close) sending 1 exposure + 1 numeric value per `episode_id`.
4. Refresh results in Flagsmith and verify:
   - Exposures appear for **both** arms (~50/50, 0 quarantined).
   - Mean values in Flagsmith match local numbers exactly.
   - End the canary experiment, select a winner, and verify a fresh `get_experiment_flag()` call receives the rolled-out value.

**Exit Gate:** Zero silent-drop bugs; canary archived/isolated cleanly from the real experiment.

---

## Phase 2 — Build Core App & Physics Engine (Sat 12:15 – 15:00 IST)
**Goal:** Real HTTP contention + isolated episode execution + lightweight visual app.
1. **`upstream_service.py` (`:8011`):**
   - FastAPI + Uvicorn with explicit worker concurrency semaphore + bounded request queue (`HTTP 503` when saturated).
   - Fault controller supporting scheduled/triggered impairments: `healthy`, `transient_brownout`, `sustained_degradation`.
   - Ingress telemetry endpoint (`/metrics/ingress`, `/reset`) counting `first_attempts`, `retries`, `accepted`, and `rejected_503` separately at **upstream ingress**.
2. **`policies.py`:**
   - Identical attempt cap, per-attempt `httpx` timeout (explicitly separating connect/pool vs. read timeout), retryable status codes, and shared end-to-end deadline for both arms:
     - `full_jitter` (`control`): Exponential backoff with full jitter.
     - `full_jitter_retry_budget` (key: `retry_budget`): Same full jitter + shared token/ratio retry budget (first attempts bypass budget; retries consume budget; exhausted retries skip retry and fail immediately, still counted in offered-job denominator).
3. **`runner.py`:**
   - Pre-generated deterministic arrival trace executor.
   - Runs isolated `4–6 second` compressed real-HTTP episodes (keeping 150+ episodes under ~15–20 min total runtime) with a strict drain barrier between episodes.
   - Keeps Flagsmith SDK calls and SQLite/CSV logging strictly **outside** the request-timing loop.
   - Logs full `episodes_raw` and `jobs_raw` / `attempts_raw` to SQLite + CSV.
4. **`gateway_app.py` (`:8010`):**
   - Lightweight FastAPI gateway + clean 1-page visual replay dashboard (`/`):
     - Triggers a live like-for-like comparison replay or single-episode live run using Flagsmith's active `retry_policy` flag.
     - Renders an interactive timeline chart (Upstream Capacity, First Attempts, Retries, On-Time Completions) so the demo video looks crisp and undeniably "app-like."

**Exit Gate:** `pytest` passes on budget accounting + trace determinism; single episode completes cleanly via HTTP `:8010 → :8011`.

---

## Phase 3 — Pilot Calibration & Protocol Freeze (Sat 15:00 – 16:30 IST)
**Goal:** Verify real HTTP contention physics and lock all experimental parameters *before* Flagsmith scored traffic starts.
1. Run local pilot (no Flagsmith scored events) across:
   - **Profile A (Brief Transient):** Short impairment where jittered retries can recover jobs before deadline.
   - **Profile B (Sustained Capacity Drop):** Longer/deeper drop where unbounded retries risk crowding out fresh first attempts.
2. Verify healthy baseline (~99%+ on-time), confirm realistic queueing during brownout without artificial failure floors, and measure episode-level standard deviation.
3. Lock and commit **`EXPERIMENT_PROTOCOL.md`** before Phase 4:
   - Exact frozen arrival traces, fault profiles, attempt/budget parameters, and total episode count (target **~160 episodes**, ~80 per arm, well above Flagsmith's 50/arm floor).
   - **Pre-registered rollout rule:** Minimum worthwhile gain on `on_time_completion_fraction` + maximum acceptable `upstream_requests_per_job` tolerance.

**Exit Gate:** Protocol frozen in git before a single scored Flagsmith event is sent.

---

## Phase 4 — Scored Experiment Run & Verification (Sat 16:30 – 18:30 IST)
**Goal:** Execute the pre-registered Flagsmith Experimentation run and verify statistical integrity.
1. Create production flag `retry_policy` (`full_jitter` base + explicit key `retry_budget`), create metrics `on_time_completion_fraction` (`mean`, `increase`) and `upstream_requests_per_job` (`mean`, `should not increase`), and start the experiment.
2. Execute the full pre-registered episode schedule (~160 episodes across Profile A & Profile B), logging everything locally to SQLite/CSV.
3. Wait for warehouse flush, trigger Flagsmith `results/refresh/` (max once per 5 min), and record the **As of** timestamp.
4. Run `verify_experiment.py` to independently check:
   - Observed arm split vs. 50/50 (manual SRM guard against Flagsmith issue #9128).
   - Exact reconciliation between Flagsmith `mean` values and local SQLite/CSV totals.
5. Apply the pre-registered decision rule honestly (roll out `retry_budget` if cleared, or hold `full_jitter` if guardrails/intervals fail), end the experiment in Flagsmith, and run a fresh episode through `gateway_app.py` to verify live flag propagation.

**Exit Gate:** Native Flagsmith screenshots + reconciled CSV/SQLite dataset + verified post-decision behavior saved.

---

## Phase 5 — Publication Charts & Video-Ready UI Polish (Sat 19:30 – 22:00 IST)
**Goal:** Make the evidence visually effortless to understand in a 40-second skim.
1. Build `report.py` generating crisp dark/light PNG/SVG figures for `README.md`:
   - **Timeline Figure:** Upstream capacity, first attempts, retries, and cumulative on-time completions on one shared timeline (like-for-like replay).
   - **Profile Split Figure:** Profile A (Brief Transient) vs. Profile B (Sustained Drop) showing *when* retry budgets help vs. cost.
2. Polish `gateway_app.py` (`:8010`) UI layout so live demo runs and saved experiment figures look clean on screen.

**Exit Gate:** All figures generated cleanly from committed raw data (`python report.py`).

---

## Phase 6 — Documentation & Fresh-Clone Dry Run (Sun 09:30 – 13:30 IST)
**Goal:** Zero setup friction for judges.
1. Write `README.md` covering:
   - Problem statement, hypothesis, and pre-registered rollout rule.
   - How Flagsmith is load-bearing (`retry_policy` assignment + Bayesian engine + post-experiment rollout).
   - Exact 1-command local Flagsmith + Python setup, required env vars, and expected outputs.
   - Full results summary (credible intervals, guardrails, Profile A vs. B breakdown, honest verdict).
2. Audit `git status` / `git diff` to guarantee **zero API keys or secrets** are committed.
3. Test `report.py` and the smoke test from a clean environment.

**Exit Gate:** Clean public GitHub repo ready for anyone to clone and reproduce.

---

## Phase 7 — 2-Minute Demo Video & Submission (Sun 13:30 – 18:30 IST)
**Goal:** Crisp, high-energy 2-minute video + early submission before 8:00 PM IST cutoff.
1. **0:00–0:15 (Hook):** *"When a dependency slows down, did retries save jobs or crowd out new work?"* Show same arrival trace + capacity drop → completion counts by 0:10 → Flagsmith decision by 0:15.
2. **0:15–1:05 (Live App & Physics Proof):** Show `gateway_app.py` running a like-for-like replay + timeline chart (capacity, first attempts, retries, on-time completions) across transient vs. sustained brownouts.
3. **1:05–1:45 (Flagsmith Live & Verification):** Show native Flagsmith exposures, `on_time_completion_fraction` + `upstream_requests_per_job` credible intervals, local SQLite reconciliation, and ending/rolling out the flag + fresh episode check.
4. **1:45–2:00 (Close):** Public GitHub repo + reproducible command.
5. Submit on WeMakeDevs by **18:30 IST** (90-minute buffer before 20:00 IST hard cutoff).
