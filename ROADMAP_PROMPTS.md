# RetryGuard execution prompts

Copy one prompt at a time into a coding-agent session opened on the Toggle Wars workspace. Each prompt uses [ROADMAP.md](ROADMAP.md) for scope and depends on the previous phase’s verified output. The [review handoff](RETRYGUARD_REVIEW_HANDOFF.md) explains the experimental design.

The prompts use Development for the disposable canary and Production for scored data. Both are environments inside the local Flagsmith project, and each needs its own warehouse connection. The roadmap’s ten-episode canary checks ingestion. A larger disposable run checks native numeric results.

## Phase 0 — Local Flagsmith and CLI

```text
Execute Phase 0 of ROADMAP.md in this workspace. Inspect the existing project, running services, and tool versions before changing anything. Reuse working setup where possible. Stop at the end of Phase 0.

- Create or update .gitignore before generating credentials. Ignore private .env files, local secrets, databases, and temporary artifacts. Keep pinned Compose configuration, sample configuration with placeholders, and intentionally published evidence eligible for version control. Check whether the workspace is a git repository and flag any setup needed for the Phase 3 commit.
- Set up the official Flagsmith Docker Compose stack with a pinned, Experimentation-capable release. Inspect the actual port bindings. Keep the dashboard and API on localhost:8000, reserve 8010 and 8011 for RetryGuard, and check whether the chosen Compose stack uses 8001.
- Verify liveness, completed migrations, and Experimentation availability. If the pinned release exposes Experimentation status differently from the roadmap, verify the equivalent behavior and document how.
- Create or reuse the local retryguard project with Development for the canary and Production for the scored experiment. Connect both to the built-in PostgreSQL warehouse and verify each connection. Treat Production as the name of a local environment.
- Install or verify Flagsmith CLI v2. Configure it against the local instance and verify authentication and project listing. Store private credentials in flagsmith/flagsmith.env with mode 600. Keep credential values out of command output and the handoff.
- Leave repeatable setup instructions or a setup command. Record the tested image, CLI version, service URLs, and recovery steps in plain text.

Exit gate. The dashboard loads at localhost:8000, migrations succeeded, Experimentation is available, both warehouses are connected, and the CLI authenticates against the local project. Report the commands that passed, reusable files, and remaining blockers. Stop before creating any experiment.
```

## Phase 1 — Disposable SDK canary

```text
Execute Phase 1 of ROADMAP.md. Verify the local Flagsmith setup from Phase 0. Use Development and keep all canary artifacts and events out of the eventual scored experiment. Stop at the end of Phase 1.

- Initialize or complete the uv project. Pin the tested Python SDK and dependencies. Confirm the installed SDK's event-flush and close behavior. Set enable_events and use localhost:8000/api/v1/ for flags and localhost:8000/api/ for events.
- Create a disposable canary_policy flag with a base control value and an explicitly keyed treatment. Run it at 100% experiment enrollment with a 50/50 split. Attach a numeric mean metric named canary_score.
- Build a reusable smoke command. Send ten fresh episode identities first to check transport and both arms. Use known terminal numeric values, sent once per identity after exposure. Intentionally repeat one same-arm evaluation with the same ID and verify it counts as one exposure.
- To check native means, continue with a disposable test of roughly 150 fresh episode IDs total and verify at least 50 observed in each arm. Include the first ten in the expected counts and means if they belong to that experiment. Compare counts, quarantine status, and arm means to local expectations within the API's reported precision. Respect the five-minute results refresh limit.
- Capture the native result before completing the canary. Select the treatment, then evaluate several fresh identities through the same SDK path and confirm the returned flag.value reflects the selected policy. Retain the smoke command and keep the completed canary identifiable as disposable.

Exit gate. Both arms have verified exposures, there are zero quarantined identities, the deliberate repeat is counted once, native means reconcile, and fresh post-completion evaluations serve the selected value. Report the evidence, dependency versions, and any unresolved discrepancy. Stop before building the core app.
```

## Phase 2 — Real HTTP runner and basic replay

```text
Execute Phase 2 of ROADMAP.md. Verify the Phase 1 canary evidence first. Build the smallest working end-to-end path and leave final styling for Phase 5. Stop at the end of Phase 2.

- Implement upstream_service.py on port 8011 with bounded concurrency and a bounded queue. Return 503 when admission saturates. Support healthy, transient_brownout, and sustained_degradation profiles. Record real ingress, original or retry attempt, admission, and rejection with episode, job, and attempt IDs.
- Implement policies.py with full_jitter and full_jitter_retry_budget. Share the same attempt cap, retryable statuses and errors, jitter logic, per-attempt timeout, and monotonic end-to-end deadline. First attempts bypass the shared retry budget. Budget-exhausted jobs terminate and stay in the offered-job denominator. Distinguish client pool or connect failures from requests observed upstream.
- Implement runner.py with predetermined open-loop arrivals. Resolve the policy once per episode before the timed traffic starts. Start each job's deadline at its scheduled arrival. Buffer measurements in memory and keep SDK calls and disk writes out of the timed loop. Drain queued and active upstream work before resetting state or starting the next episode. A client timeout alone is insufficient evidence of drain.
- Use SQLite as the durable source and export matching CSV files for episodes, jobs, and attempts. Keep every offered job and link its terminal outcome to the corresponding attempt records. Capture scheduled and actual timings so timing drift can be checked.
- Implement the gateway on port 8010. Provide a minimal live single-policy path and a like-for-like diagnostic replay with a visibly distinct label. Diagnostic policy overrides must never emit scored experiment events. Use a disposable environment or explicit local policy for Phase 2 verification.
- Use pytest to verify budget accounting and deterministic trace generation. Start both app services and exercise a request through gateway:8010 to upstream:8011. Demonstrate the ingress counters and a drain between consecutive episodes.

Exit gate. Tests pass, the gateway completes a real HTTP episode, raw rows and CSV exports agree, and the runner proves the upstream is drained between episodes. Report commands, evidence, and the app entry points. Stop before calibration or scored traffic.
```

## Phase 3 — Pilot and freeze the protocol

```text
Execute Phase 3 of ROADMAP.md. Use the Phase 2 harness for a local pilot with scored event emission disabled. Stop after the protocol is frozen.

- Run the healthy sanity check and both impairment profiles. Verify that either arm can complete jobs, that the impairment creates observable upstream pressure, and that the integrity checks catch timing drift or missing work. Use the pilot to calibrate plausible load and measure episode-level variability. Avoid selecting conditions based on how far ahead the treatment finishes.
- Write EXPERIMENT_PROTOCOL.md with the exact arrival traces or seeds, fixed schedule and profile mix independent of arm assignment, fault timing, retry settings, budget, eligibility, total episode count, and stopping rule. Target about 160 episodes if supported by the pilot and runtime. Treat Flagsmith's 50-per-arm floor as a reporting threshold. Label profile-level results with their sample sizes and predefine whether they inform the rollout rule or serve as diagnostics.
- Define the primary as on-time completions divided by all offered jobs per episode. Define the guardrail as all requests observed at upstream ingress divided by all offered jobs per episode. Specify how to estimate episode-level uncertainty and the absolute minimum gain and maximum load increase, with units and the bounds the rollout requires.
- Define handling for missing terminal events, timing drift, failed drains, unexpected assignment, and interrupted runs. Specify the independent sample ratio check and what evidence invalidates the scored run. Keep protocol and configuration changes auditable.
- Freeze the protocol and input artifacts in git before any scored event. Report the exact revision and paths. If git is unavailable or the protocol cannot be frozen, report that blocker without starting scored traffic.

Exit gate. The local pilot has measured evidence, the scored configuration and decision rules are reproducible from the frozen revision, and the scored environment has received no pilot events.
```

## Phase 4 — Run, reconcile, and decide

```text
Execute Phase 4 of ROADMAP.md using the frozen Phase 3 revision exactly. Verify Production is the intended environment in the local retryguard project and its warehouse is connected. This prompt authorizes starting and completing only this local scored experiment, subject to the evidence gates below. Stop at the end of Phase 4.

- Set up retry_policy with full_jitter as the base value and full_jitter_retry_budget as the treatment value with key retry_budget. Enroll 100% of scheduled identities into a 50/50 experiment. Attach on_time_completion_fraction as a mean with direction increase and upstream_requests_per_job as a mean with direction should not increase. Verify the active metric and split configuration.
- Drive the full frozen schedule with unique episode IDs. Log the actual SDK value, exposure variant, and complete job and ingress records. Emit exactly one numeric event for each metric per episode after exposure, using the same identifier. Flush and drain. Follow the frozen recovery rules on failure. Avoid cherry-picking episodes, resubmitting uncertain events, switching profiles, or extending the run based on the result.
- Wait for ingestion and refresh no more than once per five minutes. Record the native As of timestamp. Save a sanitized native results snapshot and screenshots before completing the experiment.
- Build and run verify_experiment.py. Recompute metrics using episode-level means, reconcile scheduled and observed exposures, exclusions, terminal metrics, and reported means within the API's precision, and independently check sample ratio against the configured split. Use a read-only warehouse check when the results response lacks the needed event counts. Compute the frozen uncertainty bounds and display profile-level counts and results. Record the revision and experiment identifiers without leaking credentials.
- Apply the frozen rule. If valid evidence fails either threshold, record a hold and select full_jitter. If valid evidence passes both, select the treatment. Missing or inconsistent evidence blocks a verified decision. Preserve the artifacts and diagnose before completing.
- After a verified decision, complete the local experiment and check propagation by running a fresh non-scored episode through the gateway's actual flag-evaluation path. Capture the observed policy and any propagation delay.

Exit gate. The frozen run is complete, native and local evidence reconcile, and the verified policy after completion is saved. Hand off the actual decision, metrics with uncertainty, saved paths, and any data limitations. Stop before chart or UI polish.
```

## Phase 5 — Report figures and replay polish

```text
Execute Phase 5 of ROADMAP.md from the verified Phase 4 artifacts. Use the app and measured evidence already in the workspace. Stop at the end of Phase 5.

- Build report.py so a clean run regenerates README-ready figures from the identified raw data and the frozen protocol. Fail clearly on missing or incompatible inputs. Save the exact command and output paths.
- Draw the diagnostic timeline on shared axes with upstream capacity, first attempts, retries, and cumulative on-time completions. Use a replay selected by the protocol or an aligned aggregate. Label the diagnostic replay and the scored results clearly.
- Plot measured completion and load by fault profile with units and sample sizes. Draw predeclared uncertainty where it is supported. Preserve unfavorable, null, and inconclusive results in the figure and its caption.
- Polish the existing gateway page enough for the recording. Prioritize readable axes and decisive status feedback. Make labels and scales consistent across policy replays. Use existing valid telemetry and verify the replay stays outside the scored dataset.
- Regenerate the charts from a clean output directory, inspect the rendered figures, and run the end-to-end demo route once. If time is tight, finish the reproducible plots and keep the gateway simple.

Exit gate. Both figures regenerate from the published inputs, the replay works in the app, and the axes, labels, and verdict match the experiment. Report the command, figure paths, and any scope cuts.
```

## Phase 6 — README and clean-room verification

```text
Execute Phase 6 of ROADMAP.md. Prepare the repository for a judge starting from a clean checkout. Stop at the end of Phase 6.

- Write README.md using the frozen protocol, native Flagsmith snapshot, verification output, data, and report figures. Explain the retry-budget question, episode assignment, metrics and units, decision rule, primary result with uncertainty, both profiles, and the actual ship or hold verdict. Link to the matching data and protocol revision.
- Explain Flagsmith's role in policy assignment, event ingestion, native analysis, and serving the selected policy. Distinguish repeatable diagnostic replays from scored experimentation and the measured scope of the conclusion.
- Provide a tested setup command and prerequisites, sample environment variables with placeholders, the expected smoke output, and commands to regenerate the report and run the local replay. Keep the smoke check separate from the frozen scored run. Give an offline report path using the checked-in evidence.
- Inspect tracked files, staged changes, and publishable history for credentials and unintended private artifacts. Report findings with paths and values redacted. Keep sanitized sample config and evidence available to reproduce the report.
- Use a fresh clone or clean checkout with isolated environment state to run the documented setup or smoke check, report generation, and replay. Verify the instructions do not depend on ignored files or your working directory setup.

Exit gate. A clean checkout reproduces the documented checks and evidence. Report the exact commands, tested revision, and any remaining publishing blockers. Leave external publication for explicit authorization.
```

## Phase 7 — Demo and submission

```text
Execute Phase 7 of ROADMAP.md. Use the verified results, figures, gateway replay, and clean-checkout commands from earlier phases. The target is Sunday, November 29 at 18:30 IST, ahead of the 20:00 IST submission cutoff.

- Draft a two-minute spoken script and shot list using only verified numbers or names from the run. By 0:15 show the same offered trace and capacity drop, actual completion counts, and the Flagsmith decision. Open with “When a dependency slows down, did retries save jobs or crowd out new work?”
- From 0:15 to 1:05, run the labeled diagnostic replay and show the capacity, original requests, retries, and on-time completions. Explain the measured difference across the two profiles and any meaningful downside.
- From 1:05 to 1:45, show native scored results and uncertainty, the reconciliation check, and observed post-decision policy. Use the saved pre-completion snapshot or recording if Phase 4 already ended the scored experiment. If you need a fresh rollout rehearsal, use the disposable canary and label it. Keep the original scored evidence intact.
- In the closing 15 seconds, show the repo and the exact reproducible command. Record the working flow when capture is available, verify the output and duration, and check that no credentials appear. If capture is unavailable, prepare the exact commands, source screens, and timestamped narration and mark the video itself pending.
- Prepare the submission fields, repo URL, README, and demo link. Check external links and public visibility when available. Publish or submit only if I have explicitly authorized that external action. After authorized submission, verify the confirmation and save the receipt or submission URL.

Exit gate. The public repo, README, and working demo video are verified, and authorized submission has a receipt. If any external action is pending, hand off the ready materials and name the exact remaining action and why it is pending.
```
