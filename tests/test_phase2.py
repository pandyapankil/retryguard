"""Phase 2 tests for RetryGuard:
- Shared retry budget accounting (first attempts bypass; retries consume; exhausted stops & counts in denominator)
- Policy parity (identical attempt caps, jitter formula, timeouts, error classification, monotonic deadlines)
- Deterministic arrival trace generation
- Diagnostic / non-scored safety guards
- Real HTTP upstream contention (503 on queue saturation), ingress telemetry, drain barrier, and SQLite<->CSV 1:1 reconciliation
"""

from __future__ import annotations

import asyncio
import csv
import random
import socket
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path

import httpx
import pytest
import uvicorn

import gateway_app
import upstream_service
from policies import (
    POLICY_FULL_JITTER,
    POLICY_RETRY_BUDGET,
    PolicyConfig,
    SharedRetryBudget,
    classify_httpx_exception,
    compute_full_jitter_delay,
    execute_job_with_policy,
    normalize_policy,
)
from runner import generate_arrival_trace, resolve_episode_policy, run_diagnostic_replay, run_episode


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@contextmanager
def _run_uvicorn(app, host: str = "127.0.0.1"):
    port = _free_port()
    config = uvicorn.Config(app, host=host, port=port, log_level="error")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    url = f"http://{host}:{port}"
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        try:
            r = httpx.get(f"{url}/health", timeout=0.5)
            if r.status_code == 200:
                break
        except Exception:
            pass
        time.sleep(0.03)
    else:
        server.should_exit = True
        raise RuntimeError(f"Timed out waiting for test server at {url}")
    try:
        yield url
    finally:
        server.should_exit = True
        thread.join(timeout=3.0)


def test_deterministic_trace_generation() -> None:
    t1 = generate_arrival_trace(seed=42, offered_jobs=30, arrival_window_s=2.5)
    t2 = generate_arrival_trace(seed=42, offered_jobs=30, arrival_window_s=2.5)
    t3 = generate_arrival_trace(seed=99, offered_jobs=30, arrival_window_s=2.5)

    assert t1 == t2
    assert t1 != t3
    assert len(t1) == 30
    assert [e.job_index for e in t1] == list(range(30))
    offsets = [e.scheduled_offset_s for e in t1]
    assert offsets == sorted(offsets)
    assert all(0.0 <= off < 2.5 for off in offsets)


def test_policy_normalization_and_parity_jitter() -> None:
    assert normalize_policy("full_jitter") == POLICY_FULL_JITTER
    assert normalize_policy("control") == POLICY_FULL_JITTER
    assert normalize_policy("full_jitter_retry_budget") == POLICY_RETRY_BUDGET
    assert normalize_policy("retry_budget") == POLICY_RETRY_BUDGET
    with pytest.raises(ValueError):
        normalize_policy("unknown_arm")

    r1 = random.Random(123)
    r2 = random.Random(123)
    d1 = [compute_full_jitter_delay(a, 0.04, 0.32, r1) for a in (2, 3, 4, 5)]
    d2 = [compute_full_jitter_delay(a, 0.04, 0.32, r2) for a in (2, 3, 4, 5)]
    assert d1 == d2
    assert 0.0 <= d1[0] <= 0.04
    assert 0.0 <= d1[1] <= 0.08
    assert 0.0 <= d1[2] <= 0.16
    assert 0.0 <= d1[3] <= 0.32


def test_error_classification_client_vs_upstream() -> None:
    req = httpx.Request("POST", "http://127.0.0.1:8011/work")
    assert classify_httpx_exception(httpx.PoolTimeout("pool", request=req)) == ("client_pool_timeout", False, True)
    assert classify_httpx_exception(httpx.ConnectTimeout("conn", request=req)) == ("client_connect_timeout", False, True)
    assert classify_httpx_exception(httpx.ConnectError("err", request=req)) == ("client_connect_error", False, True)
    assert classify_httpx_exception(httpx.WriteTimeout("w", request=req)) == ("client_write_timeout", False, True)
    assert classify_httpx_exception(httpx.ReadTimeout("r", request=req)) == ("upstream_read_timeout", True, True)
    assert classify_httpx_exception(httpx.RemoteProtocolError("p", request=req)) == ("transport_protocol_error", True, True)


def test_shared_retry_budget_first_attempt_bypass_and_exhaustion() -> None:
    seen_attempts: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        body = json.loads(request.content.decode("utf-8"))
        seen_attempts.append(body["attempt_number"])
        return httpx.Response(503, json={"status": "rejected_503"})

    async def _run() -> None:
        transport = httpx.MockTransport(handler)
        cfg = PolicyConfig(
            max_attempts=4,
            base_backoff_s=0.005,
            max_backoff_s=0.01,
            job_deadline_s=2.0,
        )
        # Budget of 1 token total: first attempts must bypass it even when exhausted later.
        budget = SharedRetryBudget(total_tokens=1)
        async with httpx.AsyncClient(transport=transport) as client:
            origin = time.monotonic()
            # Job 0: 1st attempt fails (503, bypasses budget), consumes the ONLY retry token for attempt 2,
            # attempt 2 fails (503), attempt 3 denied -> budget_exhausted.
            job0, atts0 = await execute_job_with_policy(
                client=client,
                upstream_url="http://mock",
                episode_id="ep_test",
                job_id="j0",
                job_index=0,
                policy=POLICY_RETRY_BUDGET,
                config=cfg,
                budget=budget,
                episode_origin_mono=origin,
                scheduled_offset_s=0.0,
                trace_seed=1,
            )
            # Job 1: 1st attempt STILL executes (bypasses empty budget!), gets 503, then retry denied immediately.
            job1, atts1 = await execute_job_with_policy(
                client=client,
                upstream_url="http://mock",
                episode_id="ep_test",
                job_id="j1",
                job_index=1,
                policy=POLICY_RETRY_BUDGET,
                config=cfg,
                budget=budget,
                episode_origin_mono=origin,
                scheduled_offset_s=0.0,
                trace_seed=1,
            )

        assert job0.outcome == "budget_exhausted"
        assert job0.completed_on_time is False
        assert job0.attempts_made == 2
        assert job0.retries_used == 1
        assert atts0[0].budget_checked is False and atts0[0].budget_granted is None
        assert atts0[1].budget_checked is True and atts0[1].budget_granted is True

        assert job1.outcome == "budget_exhausted"
        assert job1.completed_on_time is False
        assert job1.attempts_made == 1  # First attempt STILL bypassed the exhausted budget!
        assert job1.retries_used == 0
        assert atts1[0].attempt_type == "first_attempt"
        assert atts1[0].budget_checked is False

        assert budget.total_tokens == 1
        assert budget.remaining_tokens == 0
        assert budget.consumed_tokens == 1
        assert budget.denied_requests == 2
        assert seen_attempts == [1, 2, 1]

    asyncio.run(_run())


def test_scored_production_guard() -> None:
    with pytest.raises(PermissionError):
        resolve_episode_policy(episode_id="ep_guard", policy_source="flagsmith_prod")


def test_real_http_episode_drain_and_sqlite_csv_reconciliation(tmp_path: Path) -> None:
    up_app = upstream_service.create_app()
    with _run_uvicorn(up_app) as up_url:
        db_path = tmp_path / "phase2_test.db"
        csv_dir = tmp_path / "csv"
        gw_app = gateway_app.create_app(upstream_url=up_url, db_path=db_path, csv_dir=csv_dir)

        with _run_uvicorn(gw_app) as gw_url:
            # 1. Verify gateway health -> upstream health
            h = httpx.get(f"{gw_url}/health", timeout=3.0)
            assert h.status_code == 200
            assert h.json()["upstream"]["service"] == "retryguard-upstream"

            # 2. Run a constrained transient_brownout live episode via gateway:8010 -> upstream
            live = httpx.post(
                f"{gw_url}/api/run-episode",
                json={
                    "episode_id": "ep_phase2_live_01",
                    "profile": "transient_brownout",
                    "policy_source": "explicit",
                    "policy": "full_jitter",
                    "trace_seed": 77,
                    "offered_jobs": 35,
                    "arrival_window_s": 1.6,
                },
                timeout=20.0,
            )
            assert live.status_code == 200, live.text
            live_data = live.json()
            assert live_data["scored_events_emitted"] is False
            s = live_data["summary"]
            assert s["offered_jobs"] == 35
            assert s["drain_verified"] == 1
            assert s["client_pool_or_connect_errors"] == 0
            assert s["upstream_total_ingress"] == s["upstream_first_attempts"] + s["upstream_retries"]
            assert s["upstream_first_attempts"] == 35  # All offered jobs issued first attempt!

            # 3. Run a consecutive episode with saturated queue to prove 503 + drain + budget behavior
            replay = httpx.post(
                f"{gw_url}/api/diagnostic-replay",
                json={
                    "profile": "sustained_degradation",
                    "trace_seed": 88,
                    "offered_jobs": 45,
                    "arrival_window_s": 1.4,
                },
                timeout=30.0,
            )
            assert replay.status_code == 200, replay.text
            rep_data = replay.json()
            assert "DIAGNOSTIC REPLAY" in rep_data["label"]
            assert rep_data["scored_events_emitted"] is False
            ctrl = rep_data["full_jitter"]["summary"]
            trt = rep_data["full_jitter_retry_budget"]["summary"]
            assert ctrl["drain_verified"] == 1
            assert trt["drain_verified"] == 1
            assert ctrl["upstream_rejected_503"] > 0 or trt["upstream_rejected_503"] > 0
            assert trt["retry_budget_consumed"] <= trt["retry_budget_limit"]
            assert trt["upstream_retries"] <= trt["retry_budget_limit"]

            # 4. Verify SQLite raw rows and CSV exports agree 1:1
            with sqlite3.connect(db_path) as conn:
                ep_count = conn.execute("SELECT COUNT(*) FROM episodes").fetchone()[0]
                job_count = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
                att_count = conn.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]
                unlinked_jobs = conn.execute(
                    """
                    SELECT COUNT(*) FROM jobs j
                    LEFT JOIN attempts a ON j.last_attempt_id = a.attempt_id
                    WHERE j.attempts_made > 0 AND a.attempt_id IS NULL
                    """
                ).fetchone()[0]

            assert ep_count == 3  # 1 live + 2 diagnostic replay episodes
            assert job_count == 35 + 45 + 45
            assert unlinked_jobs == 0

            with (csv_dir / "episodes.csv").open(encoding="utf-8") as fh:
                csv_eps = list(csv.DictReader(fh))
            with (csv_dir / "jobs.csv").open(encoding="utf-8") as fh:
                csv_jobs = list(csv.DictReader(fh))
            with (csv_dir / "attempts.csv").open(encoding="utf-8") as fh:
                csv_atts = list(csv.DictReader(fh))

            assert len(csv_eps) == ep_count
            assert len(csv_jobs) == job_count
            assert len(csv_atts) == att_count
            assert all(row["drain_verified"] == "1" for row in csv_eps)
            assert all(row["scored_event_emitted"] == "0" for row in csv_eps)
