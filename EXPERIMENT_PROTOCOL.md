# RetryGuard Pre-Registered Experiment Protocol (`v1.0.0`)

> **Freeze Gate:** This protocol, [`protocol/scored_schedule.json`](protocol/scored_schedule.json), and [`evidence/pilot_phase3_summary.json`](evidence/pilot_phase3_summary.json) are frozen in git **before** any scored experiment, metric, or event is created in Flagsmith `Production`.
>
> **Schedule Integrity Checksum (`schedule_sha256`):** `610f670f76c006e1fd0fce36bc4fbc5adc438a07bd52e11b4a507642d138bb40`

---

## 1. Experimental Question & Unit of Randomization

- **Question:** Under realistic upstream capacity brownouts, does adding a shared per-episode 20% retry budget (`full_jitter_retry_budget`) to AWS-style full-jitter exponential backoff (`full_jitter`) improve end-to-end on-time job completion without increasing upstream ingress load?
- **Unit of Randomization & Interference (SUTVA) Control:** One isolated workload **episode** (`episode_id`), NOT individual jobs. Each episode sends `50` pre-scheduled HTTP jobs over `2.0 s`, waits for all client jobs to terminate, and verifies full upstream drain (`active_requests == 0` and `queued_requests == 0` via `GET /metrics/drain`) before resetting upstream state and starting the next episode.

---

## 2. Pilot Calibration Evidence (Non-Scored, Phase 3)

Run via [`scripts/run_pilot.py`](scripts/run_pilot.py) against [`upstream_service.py`](upstream_service.py) (`:8011`) with `scored_events_emitted = 0` (`Production` untouched):

| Profile | Arm | Episodes | On-Time Mean (SD) | Upstream Req/Job Mean (SD) | Mean 503s | Mean Duration (ms) | Max Drift (ms) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `healthy` (baseline) | `full_jitter` | 2 | `1.000` (`0.000`) | `1.000` (`0.000`) | `0.0` | `2009.9` | `7.006` |
| `healthy` (baseline) | `full_jitter_retry_budget` | 2 | `1.000` (`0.000`) | `1.000` (`0.000`) | `0.0` | `2011.1` | `13.339` |
| `transient_brownout` | `full_jitter` | 5 | `0.916` (`0.0358`) | `1.768` (`0.1101`) | `33.2` | `2164.9` | `15.236` |
| `transient_brownout` | `full_jitter_retry_budget` | 5 | `0.752` (`0.0335`) | `1.200` (`0.0000`) | `13.0` | `2100.1` | `8.613` |
| `sustained_degradation` | `full_jitter` | 5 | `0.644` (`0.0297`) | `2.216` (`0.0684`) | `52.2` | `2929.3` | `13.302` |
| `sustained_degradation` | `full_jitter_retry_budget` | 5 | `0.576` (`0.0219`) | `1.200` (`0.0000`) | `12.6` | `2392.8` | `16.082` |
| **Impairment Pooled** | **`full_jitter`** | **10** | **`0.780` (`0.1467`)** | **`1.992` (`0.2514`)** | — | — | — |
| **Impairment Pooled** | **`full_jitter_retry_budget`** | **10** | **`0.664` (`0.0965`)** | **`1.200` (`0.0000`)** | — | — | — |

**Pilot Checks Verified (`integrity_audit.ok == true`, `violation_count == 0`):**
1. **Healthy baseline:** `100%` (`50/50`) on-time completion for both arms with `0` HTTP `503`s and `1.000` req/job.
2. **Observable upstream pressure:** Both impairment profiles saturate the bounded queue (`12.6–52.2` HTTP `503`s per episode) while allowing both arms to complete substantial work (`56%–96%`). Notice Profile B was calibrated purely from capacity utilization (`2 workers / 115 ms = 17.4 req/s` vs `25.0 req/s` offered rate, ~144% sustained overload) after observing an initial `1-worker / 170 ms` setting (`425%` overload) had `SD = 0.000` deadlock.
3. **Timing & drain integrity:** Max dispatch drift stayed `<= 16.082 ms`; every episode passed `drain_verified == 1`; synthetic drift/missing-work/drain/SRM faults are verified caught by [`tests/test_phase3.py`](tests/test_phase3.py).
4. **Runtime budget & precision at `N = 160`:** At `~2.1–2.9 s/episode` (`~2.5 s` mean + drain), `160` episodes take `~7–8 minutes`. With `n ~ 80/arm` pooled (`SE_on_time ~ 0.0195`, 95% CI half-width `~ ±3.8 pp`) and `n ~ 40/arm` per profile (`SE_on_time ~ 0.0075`, 95% CI half-width `~ ±1.5 pp`), `N = 160` comfortably clears Flagsmith's `50`-identity-per-arm threshold while providing tight confidence intervals.

---

## 3. Frozen Parameters & Schedule

### A. Fixed Workload & Trace Manifest ([`protocol/scored_schedule.json`](protocol/scored_schedule.json))
- **Total Scored Episodes:** `160` (`rg_scored_001` through `rg_scored_160`), fixed before any Flagsmith exposure.
- **Profile Mix (Strict Interleaved `A, B, A, B` Schedule Independent of Arm Assignment):**
  - **Profile A (`transient_brownout`):** `80` episodes (odd sequences `rg_scored_001`, `003`, …, `159`; `trace_seed` `10001..10080`).
  - **Profile B (`sustained_degradation`):** `80` episodes (even sequences `rg_scored_002`, `004`, …, `160`; `trace_seed` `20001..20080`).
  - `healthy` episodes are excluded from scored Flagsmith traffic (used only as pre/post-run sanity checks outside `Production` experiment events).
- **Per-Episode Arrival Schedule (`generate_arrival_trace`):** `offered_jobs = 50`, `arrival_window_s = 2.0` (`25.0 jobs/s` offered rate), stratified jittered slots deterministically seeded by `trace_seed`.

### B. Upstream Fault Profiles ([`upstream_service.py`](upstream_service.py))
- Shared baseline: `base_concurrency = 6`, `max_queue = 8`, `healthy_service_ms = 25.0` (`240 req/s` healthy throughput).
- **Profile A (`transient_brownout`):** `fault_start_s = 0.8`, `fault_duration_s = 1.2` (`[0.8s, 2.0s)`), `fault_concurrency = 2`, `fault_service_ms = 130.0` (`15.4 req/s` fault throughput, recovering cleanly at `2.0s`).
- **Profile B (`sustained_degradation`):** `fault_start_s = 0.5`, `fault_duration_s = 3.5` (`[0.5s, 4.0s)`), `fault_concurrency = 2`, `fault_service_ms = 115.0` (`17.4 req/s` fault throughput covering arrival + retry tail).

### C. Client Policy Parity & Budget Configuration ([`policies.py`](policies.py))
Shared identically across both arms (`PolicyConfig`):
- `max_attempts = 4` (1 first attempt + up to 3 retries)
- `base_backoff_s = 0.04`, `max_backoff_s = 0.32` (AWS full jitter `Uniform(0, min(max_backoff_s, base_backoff_s * 2^retry_index))` deterministically seeded per `(trace_seed, job_index, job_id)`)
- `connect_timeout_s = 0.25`, `pool_timeout_s = 0.25`, `read_timeout_s = 0.40`, `write_timeout_s = 0.25`
- `job_deadline_s = 1.25` (monotonic end-to-end deadline anchored at each job's **scheduled** arrival time)
- `retryable_statuses = (429, 500, 502, 503, 504)` plus retryable transport exceptions (`PoolTimeout`, `ConnectTimeout`, `ConnectError`, `WriteTimeout`, `ReadTimeout`, `RemoteProtocolError`, `ReadError`).
- **Treatment-Only Mechanism (`full_jitter_retry_budget`, key `retry_budget`):**
  - `retry_budget_ratio = 0.20` (`total_tokens = max(1, round(50 * 0.20)) = 10` retries per episode).
  - First attempts (`attempt_number == 1`) **always bypass** the shared retry budget.
  - Each retry (`attempt_number >= 2`) must consume 1 token after deadline/backoff eligibility passes; once `0` tokens remain, further retries are denied (`outcome = "budget_exhausted"`) and the failed job remains in the `50`-job offered denominator.

### D. Flagsmith Experiment Configuration (`Production` Environment)
- **Eligibility & Enrollment:** 100% of the `160` scheduled `episode_id`s evaluated via `flagsmith.get_experiment_flag("retry_policy", identifier=episode_id)` once per episode before traffic starts; `50/50` split.
- **Multivariate Flag `retry_policy`:**
  - Base / Control value: `full_jitter` (Flagsmith reserved key: `control`)
  - Variation value: `full_jitter_retry_budget` (explicit Flagsmith key: `retry_budget`)
- **Stopping Rule:** Fixed-horizon `N = 160` episodes (`rg_scored_001`..`rg_scored_160`). No early peeking termination and no extending past `160` episodes. Flagsmith's `50`-identity-per-arm minimum is a **reporting validity floor** (`n_control >= 50` and `n_treatment >= 50`).

---

## 4. Metrics, Uncertainty & Pre-Registered Rollout Rule

### A. Flagsmith Metrics (Logged Once per `episode_id` After Exposure & Drain)
1. **Primary (`on_time_completion_fraction`, `mean`, direction `increase`):**
   $$\text{on\_time\_completion\_fraction} = \frac{\text{jobs completed with HTTP } 200 \text{ at } t \le t_{\text{scheduled}} + 1.25\text{ s}}{50}$$
   - **Units:** Fraction in `[0.0, 1.0]` (equivalently percentage points `pp = 100 * delta`).
2. **Guardrail (`upstream_requests_per_job`, `mean`, direction `should_not_increase`):**
   $$\text{upstream\_requests\_per\_job} = \frac{\text{total requests observed at upstream ingress } (:8011)}{50}$$
   - **Units:** `requests/job` (`>= 1.0` unless client connect/pool errors prevented first attempts).

### B. Episode-Level Uncertainty Estimation
- For both metrics on the `160`-episode aggregate (and on each profile diagnostic subgroup), compute episode-level sample means `\bar{x}_C, \bar{x}_T`, sample standard deviations `s_C, s_T` (`ddof=1`), difference `\Delta = \bar{x}_T - \bar{x}_C`, Welch standard error `SE = \sqrt{s_T^2 / n_T + s_C^2 / n_C}`, Welch–Satterthwaite `df`, and two-sided **95% Welch confidence interval** `[\text{CI}_{95,\text{low}}, \text{CI}_{95,\text{high}}]` in [`integrity.py`](integrity.py).
- Report alongside Flagsmith's native Bayesian `lift`, 95% credible interval, and `chance_to_win`.

### C. Profile-Level Predefinition
- **Primary Decision Scope:** The rollout decision rule below applies to the **160-episode aggregate** across both scheduled impairment profiles (`80` `transient_brownout` + `80` `sustained_degradation`), matching the two Flagsmith metrics directly.
- **Diagnostic Subgroups:** `transient_brownout` (`N_scheduled = 80`) and `sustained_degradation` (`N_scheduled = 80`) are predefined **diagnostic breakdowns**, always reported with their exact observed sample sizes `(n_control, n_treatment)` and 95% Welch CIs to explain regime-dependent trade-offs honestly. They will not be cherry-picked post-hoc to override the primary rule.

### D. Pre-Registered Rollout / Hold Criteria
**Ship `full_jitter_retry_budget` (select key `retry_budget` when ending experiment) ONLY IF ALL of the following pass:**
1. **Validity & Integrity Pass:** Run is not invalidated under Section 5 (`n_control >= 50`, `n_treatment >= 50`, SRM `p >= 0.001`, native/local metrics reconcile within `1e-4`).
2. **Primary Minimum Worthwhile Gain:**
   - Observed `\Delta_{\text{on\_time}} = \bar{x}_T - \bar{x}_C \ge +0.020` (`+2.0 percentage points`), **AND**
   - Lower 95% Welch CI bound `\text{CI}_{95,\text{low}} \ge +0.000` (`> 0.0 pp`), **AND**
   - Flagsmith native `chance_to_win >= 0.95`.
3. **Guardrail Maximum Load Tolerance:**
   - Observed `\Delta_{\text{req/job}} = \bar{x}_T - \bar{x}_C \le +0.050\text{ requests/job}`, **AND**
   - Upper 95% Welch CI bound `\text{CI}_{95,\text{high}} \le +0.100\text{ requests/job}`.

**Otherwise:** Record **HOLD** and select **`full_jitter` (`control`)** in Flagsmith, documenting both any upstream load reduction achieved and why the primary completion criterion held/missed across Profiles A & B.

---

## 5. Run Integrity, Failure Handling & Invalidation Rules

1. **Missing Terminal Events & Interrupted Runs:**
   - Each episode writes to local SQLite immediately after drain and flushes/tracks whether its Flagsmith events were emitted (`scored_event_emitted`).
   - If the runner is interrupted cleanly *before* emitting Flagsmith events for remaining `episode_id`s, resuming skips already-completed `episode_id`s and never replays or double-submits an already-emitted `episode_id`.
   - If an episode fails after exposure with uncertain event delivery, record `uncertain_event = True` and do **not** manually re-submit duplicate numeric events.
   - `>= 3` missing terminal events or `> 0` duplicate/uncertain events **invalidates** the run.
2. **Timing Drift:**
   - Thresholds: `mean_dispatch_drift_ms <= 15.0 ms` and `max_dispatch_drift_ms <= 100.0 ms`, `client_pool_or_connect_errors == 0`.
   - More than `2` episodes exceeding timing drift thresholds or any episode with `client_pool_or_connect_errors > 0` **invalidates** the run.
3. **Failed Drains:**
   - Any episode returning `drain_verified != 1` halts the runner immediately (`RuntimeError`) to prevent inter-episode queue contamination. Any failed drain **invalidates** that episode and blocks continuing.
4. **Unexpected Assignment & Independent Sample Ratio Check (SRM):**
   - Any identity returning `in_experiment != True` (during scored run) or an unrecognized `flag.value`, or any `excluded_identities > 0` reported by Flagsmith **invalidates** the run.
   - Because self-hosted Flagsmith can report `srm_p_value: null` (issue #9128), [`integrity.py`](integrity.py) independently computes `chi_square(df=1)` against a `50/50` split (`compute_srm`). **SRM `p < 0.001` invalidates the run.**
5. **Reconciliation & Auditability:**
   - `verify_experiment.py` (Phase 4) must reconcile local SQLite/CSV episode counts and arm means against Flagsmith native `exposures` and `results` snapshots within `1e-4`.
   - Any post-freeze edit to schedule, profile parameters, policy config, or decision bounds requires incrementing `protocol_version`, re-freezing in git, and disclosing the change before scored events are sent.
