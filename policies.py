"""RetryGuard retry policies and shared HTTP job execution engine.

Both policies share identical:
- max attempt cap
- retryable HTTP status codes and transport exceptions
- full-jitter exponential backoff formula
- per-attempt httpx timeouts (separating connect/pool/write vs read)
- monotonic end-to-end job deadline anchored at scheduled arrival time

Differences are strictly limited to the Flagsmith-controlled treatment mechanism:
- `full_jitter` (control): unbounded per-job retries within max_attempts & deadline
- `full_jitter_retry_budget` (variant key `retry_budget`): shares an episode retry
  budget; first attempts bypass the budget, retries consume 1 token, and jobs whose
  retry cannot acquire a token terminate immediately while remaining in offered_jobs.
"""

from __future__ import annotations

import asyncio
import random
import threading
import time
from dataclasses import dataclass, field

import httpx

POLICY_FULL_JITTER = "full_jitter"
POLICY_RETRY_BUDGET = "full_jitter_retry_budget"
VALID_POLICIES = (POLICY_FULL_JITTER, POLICY_RETRY_BUDGET)

POLICY_ALIASES = {
    "full_jitter": POLICY_FULL_JITTER,
    "control": POLICY_FULL_JITTER,
    "full_jitter_retry_budget": POLICY_RETRY_BUDGET,
    "retry_budget": POLICY_RETRY_BUDGET,
}


def normalize_policy(raw_policy: str) -> str:
    key = (raw_policy or "").strip()
    if key in POLICY_ALIASES:
        return POLICY_ALIASES[key]
    raise ValueError(f"Unsupported RetryGuard policy: {raw_policy!r}")


@dataclass(frozen=True)
class PolicyConfig:
    max_attempts: int = 4
    base_backoff_s: float = 0.04
    max_backoff_s: float = 0.32
    connect_timeout_s: float = 0.25
    pool_timeout_s: float = 0.25
    read_timeout_s: float = 0.40
    write_timeout_s: float = 0.25
    job_deadline_s: float = 1.25
    retryable_statuses: tuple[int, ...] = (429, 500, 502, 503, 504)
    retry_budget_ratio: float = 0.20
    retry_budget_min_tokens: int = 1


@dataclass
class SharedRetryBudget:
    """Thread/async-safe episode retry budget.

    First attempts must NEVER call `try_consume()`.
    """

    total_tokens: int
    remaining_tokens: int = field(init=False)
    consumed_tokens: int = 0
    denied_requests: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self.total_tokens < 0:
            raise ValueError("total_tokens must be non-negative")
        self.remaining_tokens = self.total_tokens

    @classmethod
    def for_episode(cls, offered_jobs: int, config: PolicyConfig, override_tokens: int | None = None) -> SharedRetryBudget:
        if override_tokens is not None:
            return cls(total_tokens=override_tokens)
        tokens = max(config.retry_budget_min_tokens, int(round(offered_jobs * config.retry_budget_ratio)))
        return cls(total_tokens=tokens)

    def try_consume(self) -> bool:
        with self._lock:
            if self.remaining_tokens > 0:
                self.remaining_tokens -= 1
                self.consumed_tokens += 1
                return True
            self.denied_requests += 1
            return False


def compute_full_jitter_delay(
    retry_attempt_number: int,
    base_backoff_s: float,
    max_backoff_s: float,
    rng: random.Random,
) -> float:
    """AWS-style full jitter: Uniform(0, min(cap, base * 2^retry_index)).

    `retry_attempt_number` is >= 2 (2 = first retry, retry_index = 0).
    """
    if retry_attempt_number < 2:
        return 0.0
    retry_index = retry_attempt_number - 2
    cap = min(max_backoff_s, base_backoff_s * (2**retry_index))
    return rng.uniform(0.0, cap)


def classify_httpx_exception(exc: Exception) -> tuple[str, bool, bool]:
    """Classify client vs upstream-observed transport errors.

    Returns (error_kind, observed_upstream, retryable).
    """
    if isinstance(exc, httpx.PoolTimeout):
        return "client_pool_timeout", False, True
    if isinstance(exc, httpx.ConnectTimeout):
        return "client_connect_timeout", False, True
    if isinstance(exc, httpx.ConnectError):
        return "client_connect_error", False, True
    if isinstance(exc, httpx.WriteTimeout):
        return "client_write_timeout", False, True
    if isinstance(exc, httpx.ReadTimeout):
        return "upstream_read_timeout", True, True
    if isinstance(exc, (httpx.RemoteProtocolError, httpx.ReadError)):
        return "transport_protocol_error", True, True
    if isinstance(exc, httpx.TimeoutException):
        return "client_timeout_other", False, True
    if isinstance(exc, httpx.HTTPError):
        return "client_http_error", False, False
    return f"unexpected_{type(exc).__name__}", False, False


@dataclass
class AttemptRecord:
    episode_id: str
    job_id: str
    attempt_id: str
    attempt_number: int
    attempt_type: str
    policy: str
    budget_checked: bool
    budget_granted: bool | None
    scheduled_job_offset_ms: float
    start_offset_ms: float
    end_offset_ms: float
    duration_ms: float
    backoff_before_ms: float
    http_status: int | None
    error_kind: str | None
    observed_upstream: bool
    upstream_admitted: bool | None
    upstream_wait_ms: float | None
    upstream_service_ms: float | None
    upstream_effective_concurrency: int | None


@dataclass
class JobRecord:
    episode_id: str
    job_id: str
    job_index: int
    scheduled_offset_ms: float
    actual_dispatch_offset_ms: float
    dispatch_drift_ms: float
    deadline_offset_ms: float
    terminal_offset_ms: float
    latency_from_scheduled_ms: float
    completed_on_time: bool
    outcome: str
    attempts_made: int
    retries_used: int
    final_status_code: int | None
    final_error_kind: str | None
    last_attempt_id: str | None


async def execute_job_with_policy(
    *,
    client: httpx.AsyncClient,
    upstream_url: str,
    episode_id: str,
    job_id: str,
    job_index: int,
    policy: str,
    config: PolicyConfig,
    budget: SharedRetryBudget | None,
    episode_origin_mono: float,
    scheduled_offset_s: float,
    trace_seed: int,
) -> tuple[JobRecord, list[AttemptRecord]]:
    """Execute one logical job under either full_jitter or full_jitter_retry_budget."""
    canonical_policy = normalize_policy(policy)
    if canonical_policy == POLICY_RETRY_BUDGET and budget is None:
        raise ValueError("SharedRetryBudget is required for full_jitter_retry_budget")

    scheduled_mono = episode_origin_mono + scheduled_offset_s
    deadline_mono = scheduled_mono + config.job_deadline_s
    scheduled_offset_ms = scheduled_offset_s * 1000.0
    deadline_offset_ms = (deadline_mono - episode_origin_mono) * 1000.0

    dispatch_now_mono = time.monotonic()
    actual_dispatch_offset_ms = (dispatch_now_mono - episode_origin_mono) * 1000.0
    dispatch_drift_ms = actual_dispatch_offset_ms - scheduled_offset_ms

    # Deterministic per-(trace_seed, job) jitter sequence shared across arms.
    rng = random.Random(f"{trace_seed}:{job_index}:{job_id}")
    attempts: list[AttemptRecord] = []

    outcome = "max_attempts_exhausted"
    completed_on_time = False
    final_status_code: int | None = None
    final_error_kind: str | None = None
    last_attempt_id: str | None = None
    retries_used = 0

    for attempt_number in range(1, config.max_attempts + 1):
        attempt_type = "first_attempt" if attempt_number == 1 else "retry"
        backoff_before_ms = 0.0
        budget_checked = False
        budget_granted: bool | None = None

        if attempt_number > 1:
            remaining_s = deadline_mono - time.monotonic()
            if remaining_s <= 0.0:
                outcome = "deadline_exceeded"
                break

            sleep_s = compute_full_jitter_delay(
                retry_attempt_number=attempt_number,
                base_backoff_s=config.base_backoff_s,
                max_backoff_s=config.max_backoff_s,
                rng=rng,
            )
            remaining_s = deadline_mono - time.monotonic()
            if sleep_s >= remaining_s or remaining_s <= 0.0:
                outcome = "deadline_exceeded"
                break

            if canonical_policy == POLICY_RETRY_BUDGET:
                budget_checked = True
                assert budget is not None
                budget_granted = budget.try_consume()
                if not budget_granted:
                    outcome = "budget_exhausted"
                    final_error_kind = "retry_budget_exhausted"
                    break

            backoff_before_ms = sleep_s * 1000.0
            await asyncio.sleep(sleep_s)

            if deadline_mono - time.monotonic() <= 0.0:
                outcome = "deadline_exceeded"
                break
            retries_used += 1

        remaining_s = deadline_mono - time.monotonic()
        if remaining_s <= 0.0:
            outcome = "deadline_exceeded"
            break

        attempt_id = f"{episode_id}_{job_id}_a{attempt_number}"
        last_attempt_id = attempt_id
        start_mono = time.monotonic()
        start_offset_ms = (start_mono - episode_origin_mono) * 1000.0

        effective_read_timeout = min(config.read_timeout_s, max(0.005, remaining_s))
        timeout = httpx.Timeout(
            connect=min(config.connect_timeout_s, max(0.005, remaining_s)),
            pool=min(config.pool_timeout_s, max(0.005, remaining_s)),
            read=effective_read_timeout,
            write=min(config.write_timeout_s, max(0.005, remaining_s)),
        )

        http_status: int | None = None
        error_kind: str | None = None
        observed_upstream = False
        upstream_admitted: bool | None = None
        upstream_wait_ms: float | None = None
        upstream_service_ms: float | None = None
        upstream_eff_conc: int | None = None
        retryable = False

        try:
            resp = await client.post(
                f"{upstream_url.rstrip('/')}/work",
                json={
                    "episode_id": episode_id,
                    "job_id": job_id,
                    "attempt_id": attempt_id,
                    "attempt_number": attempt_number,
                },
                timeout=timeout,
            )
            http_status = resp.status_code
            observed_upstream = True
            final_status_code = http_status
            if resp.status_code == 200:
                payload = resp.json()
                upstream_admitted = True
                upstream_wait_ms = float(payload.get("wait_ms", 0.0))
                upstream_service_ms = float(payload.get("service_ms", 0.0))
                upstream_eff_conc = int(payload.get("effective_concurrency", 0))
                error_kind = None
                final_error_kind = None
            else:
                error_kind = f"http_{resp.status_code}"
                final_error_kind = error_kind
                if resp.status_code == 503:
                    upstream_admitted = False
                retryable = resp.status_code in config.retryable_statuses
        except Exception as exc:
            error_kind, observed_upstream, retryable = classify_httpx_exception(exc)
            final_error_kind = error_kind

        end_mono = time.monotonic()
        end_offset_ms = (end_mono - episode_origin_mono) * 1000.0
        duration_ms = (end_mono - start_mono) * 1000.0

        attempts.append(
            AttemptRecord(
                episode_id=episode_id,
                job_id=job_id,
                attempt_id=attempt_id,
                attempt_number=attempt_number,
                attempt_type=attempt_type,
                policy=canonical_policy,
                budget_checked=budget_checked,
                budget_granted=budget_granted,
                scheduled_job_offset_ms=round(scheduled_offset_ms, 3),
                start_offset_ms=round(start_offset_ms, 3),
                end_offset_ms=round(end_offset_ms, 3),
                duration_ms=round(duration_ms, 3),
                backoff_before_ms=round(backoff_before_ms, 3),
                http_status=http_status,
                error_kind=error_kind,
                observed_upstream=observed_upstream,
                upstream_admitted=upstream_admitted,
                upstream_wait_ms=upstream_wait_ms,
                upstream_service_ms=upstream_service_ms,
                upstream_effective_concurrency=upstream_eff_conc,
            )
        )

        if http_status == 200:
            if end_mono <= deadline_mono:
                outcome = "success"
                completed_on_time = True
            else:
                outcome = "deadline_exceeded"
                completed_on_time = False
            break

        if not retryable:
            outcome = "error"
            break

        if attempt_number >= config.max_attempts:
            outcome = "deadline_exceeded" if time.monotonic() >= deadline_mono else "max_attempts_exhausted"
            break

    terminal_mono = time.monotonic()
    terminal_offset_ms = (terminal_mono - episode_origin_mono) * 1000.0
    latency_from_scheduled_ms = terminal_offset_ms - scheduled_offset_ms

    job_record = JobRecord(
        episode_id=episode_id,
        job_id=job_id,
        job_index=job_index,
        scheduled_offset_ms=round(scheduled_offset_ms, 3),
        actual_dispatch_offset_ms=round(actual_dispatch_offset_ms, 3),
        dispatch_drift_ms=round(dispatch_drift_ms, 3),
        deadline_offset_ms=round(deadline_offset_ms, 3),
        terminal_offset_ms=round(terminal_offset_ms, 3),
        latency_from_scheduled_ms=round(latency_from_scheduled_ms, 3),
        completed_on_time=completed_on_time,
        outcome=outcome,
        attempts_made=len(attempts),
        retries_used=retries_used,
        final_status_code=final_status_code,
        final_error_kind=final_error_kind,
        last_attempt_id=last_attempt_id,
    )
    return job_record, attempts
