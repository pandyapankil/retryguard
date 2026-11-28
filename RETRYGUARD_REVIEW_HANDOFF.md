# RetryGuard review handoff

This document contains the original validation brief and the review conversation in chronological order. The brief describes the initial three-arm proposal. The first review recommends episode-level randomization and a smaller build. The follow-up proposes a full-jitter baseline against full jitter plus a shared retry budget.

If you authored the original brief, use the conversation to revise it into a build-ready Track 01 plan. Treat the scores as qualitative judgments and keep proposed checks distinct from observed results.

---

## User’s initial request

The user attached `RETRYGUARD_VALIDATION_BRIEF.md` and asked:

> Check this file and tear apart anything which you don't think works. Be as hard as possible. DON'T HAVE MERCY.

## Original attached brief

# Toggle Wars Hackathon — Master Context & `RetryGuard` Validation Brief

> **Purpose of this document:** Self-contained context for external AI reviewers (Claude, ChatGPT, Gemini, etc.) to ruthlessly stress-test, critique, and validate our **Track 01 (\$2,000)** winning project plan before we build it.

---

## 1. Hackathon Facts & Rules (Verified from Official Pages)

- **Hackathon:** Toggle Wars: The Flagsmith Experimentation Hackathon (WeMakeDevs + Flagsmith)
- **Official URL:** https://www.wemakedevs.org/hackathons/flagsmith
- **Window:** Nov 26, 2026 (8:00 AM IST) – **Nov 29, 2026 (8:00 PM IST)** — hard cutoff, **no late submissions**.
- **Current Time at Brief Creation:** Saturday, Nov 28, 2026, 10:21 AM IST (**~33.5 hours remaining**).
- **Builder Profile:** **Solo developer**. Primary stack: **Python** (`FastAPI`, `asyncio`, `httpx`, `SQLite`, `Jinja2` + `HTMX`/`Chart.js` CDN). Wants zero contrived UI/marketing A/B tests and wants Flagsmith to be genuinely load-bearing.
- **Tracks & Prizes (4 total tracks):**
  - **Track 01 — Test Something Real (\$2,000 cash):** Build an app and run a real A/B test using Flagsmith Experimentation. *"The experiment is what counts, not the size of the app. You don't need real users: simulated traffic is fine."*
  - **Track 02 — AI Agents and Feature Flags (\$1,000 cash):** Agent/tool driving Flagsmith via CLI, API, or MCP with human-in-the-loop approval.
  - **Track 03 — Build on Open Source Flagsmith (PS5 + GTA 6 bundle):** Self-host Flagsmith and build reusable tooling/plugins/templates around it.
  - **Track 04 — Flagsmith Agent Skills (\$500 cash + merged into official Flagsmith skills repo):** `SKILL.md` (`agentskills.io/specification`) built on Flagsmith CLI v2, judged on completing a whole job, token efficiency (`--json --jq`), creativity, and production safety.
  - **Multi-track rule (Rule #5):** *"You can enter more than one track, and your project is judged in each track you enter."*
- **Required Submission Deliverables:**
  1. Public GitHub repository
  2. `README.md` with reproducible setup steps and clear explanation of how Flagsmith was used
  3. Short demo video of the **working** project

---

## 2. Official Judging Criteria

**Global Scorecard (all tracks):**
1. **Use of Flagsmith:** Is Flagsmith a core mechanism? Litmus test: if you delete Flagsmith, does the project behave identically? Flags/experiments must do real work.
2. **Impact:** Does it solve a real problem? Would a developer or team actually use it?
3. **Creativity:** Is the idea new, or does it take a familiar idea somewhere genuinely new?
4. **Demo Video:** Clearly shows the problem, what was built, live working product, and how Flagsmith fits in.

**Track 01 Specific Criteria:**
- One experiment done well beats many features
- A clear hypothesis to test
- Versions behind a multivariate flag
- A metric from real (or realistically simulated) app events
- Results you can statistically explain

---

## 3. Verified Technical Mechanics of Flagsmith Experimentation (Beta)

Any design must comply strictly with Flagsmith's actual Experimentation implementation:

1. **Multivariate Flag & Keys:**
   - An experiment runs on a **multivariate feature flag** (`control` is the flag's base value; variations hold experimental values).
   - **Critical rule:** Every variation **must** have an explicit `key` assigned (`flagsmith feature variant add ... --key ...`). Without a key, **zero exposures are recorded**. (Note: `flagsmith feature create --variants` cannot set keys.)
   - **Locking:** Once an experiment starts, the flag and its variations are **locked** until the experiment ends.
2. **Python SDK (`flagsmith >= 6.3.0`):**
   - Must initialize with `enable_events=True`.
   - Must pass `EventProcessorConfig(max_buffer_items=1)` for scripts/short-lived jobs so buffered events aren't dropped on exit.
   - **Local Docker self-hosting trap:** Must set **both** `api_url="http://localhost:8000/api/v1/"` **and** `event_processor_config=EventProcessorConfig(events_api_url="http://localhost:8000/api/")` (or use Flagsmith Cloud free tier with managed ClickHouse warehouse).
   - Recording exposures: `flag = flagsmith.get_experiment_flag("retry_policy", identifier=job_id)` records the exposure at evaluation time (deduplicated per identity).
   - Recording events: `flagsmith.track_event("event_name", identifier=job_id, value=...)`. Event names are **case-sensitive**, must match the metric definition exactly, and are attributed **post-exposure** on the exact same `identifier`.
3. **Metrics & Directions (Important Limitations):**
   - Supported aggregations: `occurrence` (binary conversion rate per identity), `count`, `sum` (numeric `value`), `mean` (numeric `value`).
   - **No percentile metrics (no p95/p99)** in Flagsmith Experimentation Beta—latency metrics must use `mean`.
   - Supported expected directions when attaching metrics to an experiment: `increase`, `decrease`, `should not increase`, `should not decrease` (enabling Primary + Guardrail metrics).
4. **Bayesian Engine & Operational Constraints:**
   - Computes **Delta (%)**, **95% Credible Interval**, and **Win Probability (Chance to be Best)**.
   - Minimum sample to exit `"Collecting data"`: **>= 50 identities (and >= 5 conversions for occurrence metrics)** per variation.
   - Displays rollout recommendation banner at **>= 95% chance to beat control**.
   - Checks for **Sample Ratio Mismatch (SRM)** and quarantines identities exposed to >1 variation.
   - **Results refresh rate limit:** `POST .../results/refresh/` is allowed **at most once every 5 minutes**.
   - **Ending experiment:** Choose winning value (becomes environment default on the same flag), freezes results, unlocks flag.

---

## 4. Why We Rejected Other Ideas & Selected `RetryGuard`

Other common Track 01 ideas (signup forms, AI search click-through, prompt routers, alert triage) suffer from **simulated-user circularity**: when a script simulates *both* the feature variant and whether a fake user "clicked" or "liked" the result, judges immediately ask *"didn't you just hardcode which variant wins?"*

**`RetryGuard` eliminates circularity by using real HTTP contention physics:**
- Every backend engineer writes retry logic, yet naive fixed exponential backoff causes **thundering-herd retry storms** under concurrent load—turning a brief upstream slowdown into cascading outage.
- Instead of faking user preferences, we run **two real HTTP microservices** over localhost TCP/HTTP (`httpx.AsyncClient` calling a capacity-constrained FastAPI upstream) and let **Flagsmith Experimentation** pick the winning retry architecture using live completion rates and latency/call-amplification guardrails.

---

## 5. Complete `RetryGuard` Architecture (Track 01 Primary)

### A. System Components (100% Python, 2 Services + Reusable Decorator)
1. **Reusable Library Module (`retryguard.py`):**
   - Exposes a clean, production-usable decorator `@flagsmith_retry(flag_name="retry_policy", client=...)` so any Python `httpx` service can adopt Flagsmith-controlled resilience policies (**Impact** criterion).
2. **Real Constrained Upstream Microservice (`upstream_service.py` — Port `8001`):**
   - FastAPI + Uvicorn server with a **fixed concurrency semaphore / worker pool** (e.g., 12–15 concurrent slots + bounded queue).
   - Supports an interactive **"Inject Brownout"** trigger (and periodic micro-brownouts during load cohorts) where downstream processing slows down, causing real queue saturation, HTTP `503 Service Unavailable`, and real `httpx.TimeoutException`s when traffic surges.
   - Includes a **~10% hard-unserviceable job rate** (permanent 422/500 failure bucket) so **no variant can hit a suspicious 100% completion rate**—producing realistic Bayesian credible intervals.
3. **Worker & Chaos Arena Web Service (`worker_service.py` — Port `8000`):**
   - Exposes a clean dark-mode **FastAPI + HTMX + SSE + Chart.js (CDN) "Chaos Arena" Dashboard**:
     - Live **Upstream RPS & Latency Wave Graph** showing synchronized red spike waves (`control`) vs. smoothed throughput (`variant_a` / `variant_b`).
     - Live **Circuit Breaker State Indicator** (`CLOSED` → `OPEN` → `HALF-OPEN`) and **Deferred Retry Queue Depth**.
     - Interactive buttons: **"Run 300-Job Experiment Cohort"**, **"Inject 3s Brownout"**, and **"Single-Policy Stress Test"** (for proving post-rollout survival after Flagsmith flips the winner).
4. **Raw Audit Trail & Physics Proof:**
   - Every job writes its exact telemetry (`job_id`, `flag_variant`, `attempt_count`, `total_latency_ms`, `outcome`, `timestamps`) to a local **`jobs_raw` SQLite table**.
   - **`verify_herd.py`** reads `jobs_raw` / upstream request logs and generates time-bucket RPS histograms + Peak-to-Mean Burst Ratio charts embedded in `README.md`, proving mathematically that `control`'s retry storm is emergent physics, not rigged probabilities.

### B. Exact Flagsmith Configuration
- **Multivariate Flag:** `retry_policy` (split 33% / 33% / 34% during experiment; 1 identity = 1 unique `job_id`)
  - `control` (key: `exponential_fixed`): Fixed exponential backoff (`0.1s`, `0.2s`, `0.4s`, max 3 retries). Synchronized workers align into thundering-herd waves.
  - `variant_a` (key: `exponential_full_jitter`): Full jitter (`random.uniform(0, base * 2^attempt)`). Decorrelates collisions.
  - `variant_b` (key: `adaptive_circuit_breaker`): Sliding-window error-rate circuit breaker. When upstream trips `OPEN`, new retries do **not** fast-fail and give up—they enter an **in-process deferred cooldown queue** and execute cleanly once `HALF-OPEN` probe succeeds (with a bounded end-to-end SLA deadline).
- **Hypothesis:**
  *"Under intermittent upstream brownouts and concurrent load, replacing fixed exponential backoff (`control`) with full jitter (`variant_a`) or an adaptive circuit breaker with deferred retry queueing (`variant_b`) will increase `job_succeeded` rate by ≥15 percentage points without increasing `upstream_calls_per_job` or `job_latency_ms`."*
- **Metrics (Case-Sensitive):**
  1. `job_succeeded` — Aggregation: `occurrence` | Direction: `increase` (**Primary**)
  2. `upstream_calls_per_job` — Aggregation: `mean` (`value = total_http_attempts`) | Direction: `should not increase` (**Guardrail 1: Retry Amplification**)
  3. `job_latency_ms` — Aggregation: `mean` (`value = end_to_end_ms`) | Direction: `should not increase` (**Guardrail 2: End-to-End Latency**)

### C. Why This Passes the "Delete Flagsmith" Litmus Test
- Each incoming job gets its retry policy dynamically via `flagsmith.get_experiment_flag("retry_policy", identifier=job_id)`.
- Flagsmith handles deterministic identity bucketing, event ingestion, and Bayesian winner selection.
- When Flagsmith reaches **>= 95% win probability**, clicking **End Experiment → Roll Out Winner** inside Flagsmith immediately shifts 100% of live workers to the winning retry strategy—and clicking **"Inject 3s Brownout"** right afterward proves live in the demo video that the service now survives without a single code change or redeploy.

### D. Optional Track 04 Double-Dip (Only After Track 01 Is 100% Solid)
- Under Rule #5, we can also package the Flagsmith CLI v2 setup, key/warehouse preflight check, and post-experiment safe rollout workflow into a `<100`-line `SKILL.md` (`agentskills.io` spec) + `jq` helper scripts with a side-by-side **token-efficiency benchmark** (e.g., 90%+ token reduction vs raw CLI JSON dumps) for **Track 04 (\$500 + official repo merge)**.

---

## 6. Execution Schedule (33.5 Hours Remaining)

1. **Sat 10:30 – 12:00 IST (Smoke Test First):**
   - Set up Flagsmith (Cloud free tier with managed warehouse recommended, or local Docker).
   - Create `retry_policy` flag (with explicit variation keys!) + 3 metrics + start test/smoke verification.
   - Fire 50 test jobs via Python (`flagsmith>=6.3.0`, `EventProcessorConfig(max_buffer_items=1)`) and verify **exposures > 0 and conversions > 0** appear in Flagsmith before writing any UI.
2. **Sat 12:00 – 15:30 IST (Real HTTP Services + Chaos-Tuning Grid):**
   - Build `upstream_service.py` (:8001) + `@flagsmith_retry` decorator (`retryguard.py`).
   - Run parameter tuning grid (`concurrency × upstream_slots × brownout_duration`) to confirm emergent thundering-herd separation (≥20% spread without tuning per-arm outcomes).
3. **Sat 16:00 – 18:30 IST (Full Experiment Run):**
   - Run 600–900 real HTTP jobs (`~200–300` per arm) through Flagsmith Experimentation; record `jobs_raw` SQLite table; verify Bayesian results & guardrails.
4. **Sat 19:30 – 23:00 IST (Live Chaos Arena UI):**
   - Build FastAPI + HTMX/SSE + Chart.js live dashboard showing real-time RPS waves, circuit breaker state, brownout injection button, and live SQLite inspector.
5. **Sun 09:30 – 12:30 IST (Diagnostics, Docs & Optional Track 04 Skill):**
   - Run `verify_herd.py` to generate wave/burst plots for `README.md`.
   - Polish `README.md` with clear hypothesis, architecture, setup steps, and statistical explanation.
   - *(If ahead of schedule)* Build & benchmark Track 04 `SKILL.md`.
6. **Sun 13:30 – 17:30 IST (Video & Dry Run):**
   - Record crisp **2-minute demo video**: (0:00–0:20 problem, 0:20–0:55 live Chaos Arena brownout crash vs survival, 0:55–1:30 Flagsmith Bayesian dashboard + guardrails + Roll Out Winner, 1:30–2:00 post-rollout brownout survival + `jobs_raw` proof).
   - Test cloning the repo fresh and following `README.md` from scratch.
7. **Sun 18:30 IST:** Final submission (**90-minute buffer** before the 8:00 PM IST hard cutoff).

---

## 7. Prompt to Paste Into Other AIs for Validation

```markdown
Read the Master Context & `RetryGuard` Validation Brief above. Act as a ruthless Toggle Wars Hackathon Judge, ex-Google SRE, and YC Partner reviewing 10,000+ submissions.

Please stress-test this plan brutally:
1. **Judge Skepticism:** Where could a skeptical judge still claim `RetryGuard` looks artificial, rigged, or unconvincing in a 40-second demo skim? How do we close that gap completely?
2. **Technical & Flagsmith Landmines:** Are there any subtle flaws in the Flagsmith Experimentation setup (flags, keys, metrics, `mean` vs `occurrence`, identity attribution, deferred circuit-breaker latency accounting, or Bayesian sample size)?
3. **Scope vs. 33-Hour Clock:** For a solo Python developer finishing by Sunday 8:00 PM IST, is there any part of this architecture that is over-engineered or risky—and what should we cut or simplify without hurting win probability?
4. **2-Minute Demo Hook:** What exact 15-second opening visual or live action in the video will make a tired judge immediately put this in the Top 1% for Track 01 ($2,000)?
5. **Go / No-Go Verdict:** Rate this project's Track 01 win probability (1–10) against typical hackathon entries, and tell me the single highest-leverage improvement you'd make before writing line 1 of code.
```


---

## Assistant’s initial review

> I’ll review the brief as a skeptical judge, verify the Flagsmith mechanics against primary sources, and identify what I’d cut before building.
>
> The shared upstream is the biggest flaw I’ve found. Each arm changes the queue the other arms depend on, so the proposed test cannot answer what happens at 100% rollout. I’m checking how to fix the assignment in Flagsmith without adding services.

**No-go on the current plan. Go on RetryGuard after redesigning the experiment.** I’d score the [brief](#original-attached-brief) **3/10 as a Track 01 submission plan and 7/10 with the redesign below**. Those are competitive judgments. The current plan could deliver a beautiful dashboard and a green Flagsmith banner while failing to answer the question it claims to answer.

### What a skeptical judge will tear apart

1. **Your control and treatment interfere with each other.** All three policies hit the same constrained upstream. Fixed retries can fill the queue and sink the jitter arm. Jitter can free capacity and rescue control. The experiment estimates performance under that particular traffic mix. It cannot tell you what happens when every worker runs the selected policy. And 900 job IDs sharing a handful of brownouts do not give you 900 independent observations. This is the fatal flaw.

2. **The breaker can win by being allowed to wait longer.** The fixed schedule gives four attempts with **700 ms of total backoff**. Full jitter with those caps averages **350 ms** and tops out at **700 ms**. If the upstream returns `503` quickly throughout a three-second impairment, both can exhaust their attempts before recovery. A breaker with a deferred queue can simply wait them out. Even the fixed-versus-full-jitter comparison changes average wait time as well as synchronization. Use equal-mean jitter if you want to isolate the effect of spreading retries. Give both arms the same attempt cap, per-attempt timeout, retryable errors, and end-to-end deadline.

3. **Two lines in the brief make the result look engineered.** The spec adds 10% permanent failures so completion rates look believable, then searches a tuning grid for at least 20% separation. Delete both. Use the pilot to verify healthy capacity and find an impairment that produces real queueing and leaves room for recovery. Freeze the arrival traces, fault schedule, policy parameters, and stopping rule before collecting scored data. Publish the whole run, including scenarios where the challenger loses. Real TCP makes the measurements real. The workload and stopping rules determine what those measurements support.

4. **The graph you want to show is easy to produce and easy to misread.** An all-request RPS spike can come from the load generator. A client-side timeout can happen waiting for a connection pool slot before a request reaches the upstream. Measure original attempts and retries separately at **upstream ingress**, mark the capacity drop, and plot both policies on the same axes. Replay scheduled arrivals independently of job completions, and keep synchronous Flagsmith calls and logging out of that timing loop. AWS already published the fixed-backoff versus jitter comparison in 2015. The contribution here is a defensible rollout decision for a defined workload. [HTTPX timeout semantics](https://www.python-httpx.org/advanced/timeouts/) · [AWS’s original jitter analysis](https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/)

### The experiment I’d build

**Randomize the entire brownout episode.** Give each episode one fresh `episode_id`, have Flagsmith assign it 50/50, and run every job in that episode under the returned policy. Finish or drain all upstream work before the next episode. Use equal-sized episodes from a schedule fixed in advance. Compare fixed backoff with equal-mean jitter and cut the breaker. Now each episode measures a whole-workload policy, which matches the rollout decision you want to make.

Send Flagsmith **one numeric value per episode per metric**. Keep the job and attempt records locally so a judge can recompute both.

| Metric | What to send |
|---|---|
| Primary | `on_time_completion_fraction` using `mean`. Divide jobs successfully completed by the shared deadline by all jobs offered. Late, failed, and dropped jobs stay in the denominator. |
| Guardrail | `upstream_requests_per_job` using `mean`. Divide requests observed at upstream ingress, including rejected requests and retries, by all jobs offered. |

An `occurrence` metric on the episode ID would answer whether *any* job succeeded. Mean terminal latency can reward a policy that fails fast, so make deadline completion the primary metric and keep latency as a diagnostic. Size the run from **episode-level** pilot variability. Roughly 150 episodes gives you about 75 per arm in expectation and room above Flagsmith’s 50-per-arm display floor. Whether that is enough to make a decision depends on the variability and the effect you care about. [Flagsmith metric definitions](https://docs.flagsmith.com/experimentation/create-metrics) · [Flagsmith collection thresholds](https://docs.flagsmith.com/experimentation/statistics)

**Write the rollout rule before you run it.** Choose the smallest completion gain worth shipping and the maximum extra upstream load you can tolerate. Require the uncertainty bounds to clear both. A 95% chance to beat control answers a weaker question than your `+15 percentage points` hypothesis, and the `should not increase` label supplies no tolerance or proof that the guardrail passed. Also, 70% → 85% is **+15 percentage points**, while Flagsmith’s relative lift is **+21.4%**. If either bound misses, keep control and say which result drove the decision. The organizer explicitly advises against stopping at the first favorable reading. [Flagsmith results and rollout](https://docs.flagsmith.com/experimentation/analyse-an-experiment) · [WeMakeDevs judging guidance](https://www.wemakedevs.org/blogs/how-to-win-toggle-wars)

### Flagsmith checks that can kill the submission

- **Start warehouse setup immediately.** Flagsmith says the first Cloud event can take hours to process. Run a disposable experiment first and verify **both arms** have exposures and the exact numeric outcomes reconcile with your local log. Fifty total smoke jobs can exercise ingestion, but they cannot clear the reporting floor. Keep smoke traffic out of the scored experiment. If you fall back to local Docker, the worker and Flagsmith both claim `:8000` in the brief. Move one. The embedded PostgreSQL setup uses `/api/v1/` for flags and `/api/` for events. [Warehouse setup](https://docs.flagsmith.com/experimentation/connect-a-warehouse) · [Self-hosted experimentation](https://docs.flagsmith.com/experimentation/self-hosting)
- **Fix the flag configuration.** `exponential_fixed` is the control **value**. `control` is the reserved exposure key for the base value. Explicitly key the challenger, set experiment enrollment to 100%, and then set the 50/50 split. Dispatch from `flag.value` and log `flag.variant` alongside it. Use the same episode ID for exposure and outcomes, and pin a rehearsed SDK version with an explicit flush or close path. [Flagsmith setup and key conventions](https://docs.flagsmith.com/experimentation/set-up-with-a-coding-agent) · [Python SDK event handling](https://github.com/Flagsmith/flagsmith-python-client/blob/c0bd2e9dd65cb95fc93ac046d0b2909e2cd057af/flagsmith/flagsmith.py)
- **Verify the result and rollout independently.** An open Flagsmith report documents a missing sample-ratio check with zero default variant weights, including a Cloud reproduction. Compare observed allocation to the configured split yourself and reconcile exposures and metrics with the raw data. Refresh after the last episode is ingested, check the **As of** timestamp, and save the result before ending the experiment. Rehearse completion in the disposable experiment and verify what fresh identities actually receive through the running app. The dashboard click alone does not demonstrate propagation. [Reported sample-ratio issue](https://github.com/Flagsmith/flagsmith/issues/9128) · [Refresh and completion behavior](https://docs.flagsmith.com/experimentation/analyse-an-experiment)

### What to ship in 33 hours

Keep **one constrained FastAPI upstream, one Python load runner, two policies, CSV logs, one generated chart, and the native Flagsmith results page**. Cut the production decorator, deferred queue, breaker-state UI, SSE, live SQLite inspector, and Track 04. The critical path is **verified canary → reproducible HTTP run → scored experiment → README and video**. The official cutoff is **Sunday, November 29 at 8:00 PM IST**, and the submission needs the public repo, setup README, and working demo video. [Official rules](https://www.wemakedevs.org/hackathons/flagsmith/rules)

**The first 15 seconds of the video**

- **0–3s** — Show the same arrival trace, deadline, and capacity drop. Say, “Both runs get the same work and the same brownout.”
- **3–10s** — Overlay actual retry arrivals from a labeled like-for-like replay. Put on-time completions and upstream requests per job on screen.
- **10–15s** — Cut to native Flagsmith results. Show the randomized episode count and say what you decided. “We kept the current policy because the extra upstream load exceeded our limit” is a credible ending if that’s what the data says.

**The highest-leverage change before writing code is to make one isolated brownout episode the unit of assignment, measurement, and analysis.** That single change lets the experiment support the rollout decision your demo is built around.

---

## User’s follow-up

> Say 3 out of 10 and 7 out of 10. Can we make it at least 9.5 out of 10?

## Assistant’s follow-up review

> I’ll turn the 7/10 redesign into a concrete submission plan and identify what would actually earn the higher score.

**Yes. The path to 9.5/10 is to ask a harder question: can refusing some retries get more jobs done on time?** I’d keep RetryGuard, replace the fixed-backoff baseline with full jitter, and test one change against it. A shared retry budget makes some failed jobs give up sooner to preserve capacity for everyone else. Whether that trade pays off during recovery is worth measuring.

### The experiment I’d bet on

| | Policy |
|---|---|
| **Control** | Full-jitter exponential backoff with a per-job attempt cap and deadline |
| **Challenger** | The same policy plus a shared retry budget for the upstream. First attempts bypass the budget. When the budget runs out, subsequent retries are skipped and those jobs still count. |

Use **on-time completions per offered job** as the primary metric and **actual upstream requests per offered job** as the guardrail. Have Flagsmith assign one policy to each isolated brownout episode. Freeze two fault profiles before the scored run: a brief transient where retries can help, and a sustained capacity drop where retries can crowd out fresh work. Publish both profiles, even if the pooled result looks better. Google already recommends retry budgets. Your contribution is showing **when one earns a rollout and what it costs**. [Google SRE guidance on retries](https://sre.google/sre-book/addressing-cascading-failures/#retries)

### What earns the extra 2.5 points

1. **A fair test the challenger can lose.** Use the same offered traffic, capacity, deadline, and retry rules. Set the minimum worthwhile completion gain and acceptable upstream load before the scored run. If the budget saves calls but costs too many completions, keep control and show where it hurt.
2. **An explanation visible in the requests.** Put upstream capacity, first attempts, and retries on one timeline. Beneath it, show how many jobs finished on time. If the challenger wins, the trace should help explain whether it preserved capacity for first attempts. Use an aggregate across episodes or a replay chosen in advance.
3. **A rollout decision a judge can verify.** A fresh clone can run the smoke test and regenerate the report from the shipped data. Show native Flagsmith assignment and results, then the actual policy served to a fresh episode after the decision. If the evidence says hold, show the hold. The organizer explicitly values an explainable result and reproducible setup. [WeMakeDevs judging guidance](https://www.wemakedevs.org/blogs/how-to-win-toggle-wars)

**Open the video with “When this dependency slowed down, did retries save jobs or crowd out new work?”** Put the actual deadline-completion counts on screen by second 10 and the Flagsmith decision by second 15. Spend the rest showing how you know.

I’d spend the remaining build time on **the end-to-end Flagsmith canary, the two-arm experiment, and the reproducible report**, in that order. A 9.5 is something the finished evidence can earn. The biggest upgrade you can make now is to **test a retry budget against a baseline an SRE would actually ship**.

---

## User’s export request

> Can you put all this chat in a Markdown file so that I can directly pass that to another AI who has built the Markdown file you just reviewed?
