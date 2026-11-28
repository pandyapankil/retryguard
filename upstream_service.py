"""RetryGuard constrained upstream HTTP dependency (port 8011).

Simulates a real HTTP service with:
- Bounded worker concurrency and a bounded FIFO admission queue (HTTP 503 on saturation)
- Scheduled/triggered fault profiles: healthy, transient_brownout, sustained_degradation
- Ground-truth upstream ingress telemetry separating first_attempt vs retry and accepted vs 503
- Explicit drain verification (active == 0 and queued == 0) between isolated episodes
"""

from __future__ import annotations

import asyncio
import os
import time
from collections import deque
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Literal

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

FaultProfileName = Literal["healthy", "transient_brownout", "sustained_degradation"]


@dataclass(frozen=True)
class ProfileSpec:
    name: FaultProfileName
    base_concurrency: int = 6
    max_queue: int = 10
    healthy_service_ms: float = 25.0
    fault_start_s: float = 0.0
    fault_duration_s: float = 0.0
    fault_concurrency: int = 6
    fault_service_ms: float = 25.0


DEFAULT_PROFILES: dict[FaultProfileName, ProfileSpec] = {
    "healthy": ProfileSpec(
        name="healthy",
        base_concurrency=6,
        max_queue=10,
        healthy_service_ms=25.0,
        fault_start_s=0.0,
        fault_duration_s=0.0,
        fault_concurrency=6,
        fault_service_ms=25.0,
    ),
    "transient_brownout": ProfileSpec(
        name="transient_brownout",
        base_concurrency=6,
        max_queue=8,
        healthy_service_ms=25.0,
        fault_start_s=0.8,
        fault_duration_s=1.2,
        fault_concurrency=2,
        fault_service_ms=130.0,
    ),
    "sustained_degradation": ProfileSpec(
        name="sustained_degradation",
        base_concurrency=6,
        max_queue=8,
        healthy_service_ms=25.0,
        fault_start_s=0.5,
        fault_duration_s=3.5,
        fault_concurrency=2,
        fault_service_ms=115.0,
    ),
}


class EpisodeConfigureRequest(BaseModel):
    episode_id: str
    profile: FaultProfileName = "healthy"
    base_concurrency: int | None = Field(default=None, ge=1, le=256)
    max_queue: int | None = Field(default=None, ge=0, le=1024)
    healthy_service_ms: float | None = Field(default=None, ge=1.0, le=10000.0)
    fault_start_s: float | None = Field(default=None, ge=0.0, le=120.0)
    fault_duration_s: float | None = Field(default=None, ge=0.0, le=120.0)
    fault_concurrency: int | None = Field(default=None, ge=1, le=256)
    fault_service_ms: float | None = Field(default=None, ge=1.0, le=10000.0)
    force: bool = False


class ResetRequest(BaseModel):
    force: bool = False


class WorkRequest(BaseModel):
    episode_id: str
    job_id: str
    attempt_id: str
    attempt_number: int = Field(ge=1)
    payload_size: int = Field(default=1, ge=0)


@dataclass
class IngressRecord:
    episode_id: str
    job_id: str
    attempt_id: str
    attempt_number: int
    attempt_type: str
    admitted: bool
    status_code: int
    received_at_rel_ms: float
    started_at_rel_ms: float | None
    finished_at_rel_ms: float
    wait_ms: float
    service_ms: float
    effective_concurrency: int

    def to_dict(self) -> dict:
        return {
            "episode_id": self.episode_id,
            "job_id": self.job_id,
            "attempt_id": self.attempt_id,
            "attempt_number": self.attempt_number,
            "attempt_type": self.attempt_type,
            "admitted": self.admitted,
            "status_code": self.status_code,
            "received_at_rel_ms": round(self.received_at_rel_ms, 3),
            "started_at_rel_ms": round(self.started_at_rel_ms, 3) if self.started_at_rel_ms is not None else None,
            "finished_at_rel_ms": round(self.finished_at_rel_ms, 3),
            "wait_ms": round(self.wait_ms, 3),
            "service_ms": round(self.service_ms, 3),
            "effective_concurrency": self.effective_concurrency,
        }


@dataclass
class UpstreamState:
    episode_id: str = "unconfigured"
    spec: ProfileSpec = field(default_factory=lambda: DEFAULT_PROFILES["healthy"])
    episode_started_mono: float = field(default_factory=time.monotonic)
    active_requests: int = 0
    queued_requests: int = 0
    total_ingress: int = 0
    first_attempts: int = 0
    retries: int = 0
    accepted: int = 0
    completed_200: int = 0
    rejected_503: int = 0
    client_aborted: int = 0
    wait_seq: int = 0
    waiters: deque[int] = field(default_factory=deque)
    records: list[IngressRecord] = field(default_factory=list)
    cond: asyncio.Condition = field(default_factory=asyncio.Condition)

    def current_window(self, now_mono: float | None = None) -> tuple[int, float, bool]:
        now = time.monotonic() if now_mono is None else now_mono
        rel_s = max(0.0, now - self.episode_started_mono)
        in_fault = (
            self.spec.fault_duration_s > 0.0
            and self.spec.fault_start_s <= rel_s < (self.spec.fault_start_s + self.spec.fault_duration_s)
        )
        if in_fault:
            return self.spec.fault_concurrency, self.spec.fault_service_ms, True
        return self.spec.base_concurrency, self.spec.healthy_service_ms, False

    def is_drained(self) -> bool:
        return self.active_requests == 0 and self.queued_requests == 0

    def reset_for_episode(self, episode_id: str, spec: ProfileSpec) -> None:
        self.episode_id = episode_id
        self.spec = spec
        self.episode_started_mono = time.monotonic()
        self.active_requests = 0
        self.queued_requests = 0
        self.total_ingress = 0
        self.first_attempts = 0
        self.retries = 0
        self.accepted = 0
        self.completed_200 = 0
        self.rejected_503 = 0
        self.client_aborted = 0
        self.wait_seq = 0
        self.waiters.clear()
        self.records.clear()


def create_app() -> FastAPI:
    app = FastAPI(title="RetryGuard Upstream Dependency", version="0.1.0")
    app.state.upstream = UpstreamState()

    @app.get("/health")
    async def health() -> dict:
        st: UpstreamState = app.state.upstream
        eff_conc, svc_ms, in_fault = st.current_window()
        return {
            "status": "ok",
            "service": "retryguard-upstream",
            "episode_id": st.episode_id,
            "profile": st.spec.name,
            "active_requests": st.active_requests,
            "queued_requests": st.queued_requests,
            "drained": st.is_drained(),
            "effective_concurrency": eff_conc,
            "current_service_ms": svc_ms,
            "in_fault_window": in_fault,
        }

    @app.post("/episode/configure")
    async def configure_episode(req: EpisodeConfigureRequest) -> dict:
        st: UpstreamState = app.state.upstream
        async with st.cond:
            if not req.force and not st.is_drained():
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail={
                        "error": "upstream_not_drained",
                        "active_requests": st.active_requests,
                        "queued_requests": st.queued_requests,
                    },
                )
            base = DEFAULT_PROFILES[req.profile]
            spec = ProfileSpec(
                name=req.profile,
                base_concurrency=req.base_concurrency if req.base_concurrency is not None else base.base_concurrency,
                max_queue=req.max_queue if req.max_queue is not None else base.max_queue,
                healthy_service_ms=(
                    req.healthy_service_ms if req.healthy_service_ms is not None else base.healthy_service_ms
                ),
                fault_start_s=req.fault_start_s if req.fault_start_s is not None else base.fault_start_s,
                fault_duration_s=(
                    req.fault_duration_s if req.fault_duration_s is not None else base.fault_duration_s
                ),
                fault_concurrency=(
                    req.fault_concurrency if req.fault_concurrency is not None else base.fault_concurrency
                ),
                fault_service_ms=(
                    req.fault_service_ms if req.fault_service_ms is not None else base.fault_service_ms
                ),
            )
            st.reset_for_episode(req.episode_id, spec)
            st.cond.notify_all()
        return {
            "configured": True,
            "episode_id": st.episode_id,
            "profile": st.spec.name,
            "spec": {
                "base_concurrency": st.spec.base_concurrency,
                "max_queue": st.spec.max_queue,
                "healthy_service_ms": st.spec.healthy_service_ms,
                "fault_start_s": st.spec.fault_start_s,
                "fault_duration_s": st.spec.fault_duration_s,
                "fault_concurrency": st.spec.fault_concurrency,
                "fault_service_ms": st.spec.fault_service_ms,
            },
        }

    @app.post("/reset")
    async def reset_upstream(req: ResetRequest | None = None) -> dict:
        force = req.force if req is not None else False
        st: UpstreamState = app.state.upstream
        async with st.cond:
            if not force and not st.is_drained():
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail={
                        "error": "upstream_not_drained",
                        "active_requests": st.active_requests,
                        "queued_requests": st.queued_requests,
                    },
                )
            st.reset_for_episode("unconfigured", DEFAULT_PROFILES["healthy"])
            st.cond.notify_all()
        return {"reset": True, "drained": True}

    @app.get("/metrics/drain")
    async def drain_status() -> dict:
        st: UpstreamState = app.state.upstream
        async with st.cond:
            return {
                "episode_id": st.episode_id,
                "active_requests": st.active_requests,
                "queued_requests": st.queued_requests,
                "in_flight": st.active_requests + st.queued_requests,
                "drained": st.is_drained(),
                "total_ingress": st.total_ingress,
            }

    @app.get("/metrics/ingress")
    async def ingress_metrics(include_records: bool = True) -> dict:
        st: UpstreamState = app.state.upstream
        async with st.cond:
            eff_conc, svc_ms, in_fault = st.current_window()
            payload = {
                "episode_id": st.episode_id,
                "profile": st.spec.name,
                "spec": {
                    "base_concurrency": st.spec.base_concurrency,
                    "max_queue": st.spec.max_queue,
                    "healthy_service_ms": st.spec.healthy_service_ms,
                    "fault_start_s": st.spec.fault_start_s,
                    "fault_duration_s": st.spec.fault_duration_s,
                    "fault_concurrency": st.spec.fault_concurrency,
                    "fault_service_ms": st.spec.fault_service_ms,
                },
                "active_requests": st.active_requests,
                "queued_requests": st.queued_requests,
                "drained": st.is_drained(),
                "effective_concurrency": eff_conc,
                "current_service_ms": svc_ms,
                "in_fault_window": in_fault,
                "total_ingress": st.total_ingress,
                "first_attempts": st.first_attempts,
                "retries": st.retries,
                "accepted": st.accepted,
                "completed_200": st.completed_200,
                "rejected_503": st.rejected_503,
                "client_aborted": st.client_aborted,
            }
            if include_records:
                payload["records"] = [r.to_dict() for r in st.records]
            return payload

    @app.post("/work")
    async def process_work(body: WorkRequest, request: Request) -> JSONResponse:
        st: UpstreamState = app.state.upstream
        attempt_type = "first_attempt" if body.attempt_number == 1 else "retry"
        received_mono = time.monotonic()

        my_token: int | None = None
        acquired_active = False
        recorded = False
        received_rel_ms = max(0.0, (received_mono - st.episode_started_mono) * 1000.0)
        started_rel_ms: float | None = None
        eff_conc_at_arrival = st.spec.base_concurrency

        try:
            async with st.cond:
                eff_conc, svc_ms, _ = st.current_window(received_mono)
                eff_conc_at_arrival = eff_conc
                st.total_ingress += 1
                if attempt_type == "first_attempt":
                    st.first_attempts += 1
                else:
                    st.retries += 1

                if not st.waiters and st.active_requests < eff_conc:
                    st.accepted += 1
                    st.active_requests += 1
                    acquired_active = True
                    started_rel_ms = max(0.0, (time.monotonic() - st.episode_started_mono) * 1000.0)
                elif st.queued_requests < st.spec.max_queue:
                    st.accepted += 1
                    st.wait_seq += 1
                    my_token = st.wait_seq
                    st.waiters.append(my_token)
                    st.queued_requests += 1

                    while True:
                        if await request.is_disconnected():
                            with suppress(ValueError):
                                st.waiters.remove(my_token)
                            st.queued_requests = max(0, st.queued_requests - 1)
                            my_token = None
                            st.client_aborted += 1
                            finished_rel_ms = max(0.0, (time.monotonic() - st.episode_started_mono) * 1000.0)
                            st.records.append(
                                IngressRecord(
                                    episode_id=body.episode_id,
                                    job_id=body.job_id,
                                    attempt_id=body.attempt_id,
                                    attempt_number=body.attempt_number,
                                    attempt_type=attempt_type,
                                    admitted=True,
                                    status_code=499,
                                    received_at_rel_ms=received_rel_ms,
                                    started_at_rel_ms=None,
                                    finished_at_rel_ms=finished_rel_ms,
                                    wait_ms=max(0.0, finished_rel_ms - received_rel_ms),
                                    service_ms=0.0,
                                    effective_concurrency=eff_conc_at_arrival,
                                )
                            )
                            recorded = True
                            st.cond.notify_all()
                            return JSONResponse(
                                status_code=499,
                                content={"status": "client_disconnected"},
                            )
                        cur_conc, cur_svc_ms, _ = st.current_window()
                        if st.waiters and st.waiters[0] == my_token and st.active_requests < cur_conc:
                            st.waiters.popleft()
                            st.queued_requests -= 1
                            st.active_requests += 1
                            my_token = None
                            acquired_active = True
                            svc_ms = cur_svc_ms
                            eff_conc = cur_conc
                            started_rel_ms = max(0.0, (time.monotonic() - st.episode_started_mono) * 1000.0)
                            break
                        with suppress(TimeoutError):
                            await asyncio.wait_for(st.cond.wait(), timeout=0.02)
                else:
                    st.rejected_503 += 1
                    finished_rel_ms = max(0.0, (time.monotonic() - st.episode_started_mono) * 1000.0)
                    st.records.append(
                        IngressRecord(
                            episode_id=body.episode_id,
                            job_id=body.job_id,
                            attempt_id=body.attempt_id,
                            attempt_number=body.attempt_number,
                            attempt_type=attempt_type,
                            admitted=False,
                            status_code=503,
                            received_at_rel_ms=received_rel_ms,
                            started_at_rel_ms=None,
                            finished_at_rel_ms=finished_rel_ms,
                            wait_ms=0.0,
                            service_ms=0.0,
                            effective_concurrency=eff_conc,
                        )
                    )
                    recorded = True
                    return JSONResponse(
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                        content={
                            "status": "rejected_503",
                            "episode_id": body.episode_id,
                            "job_id": body.job_id,
                            "attempt_id": body.attempt_id,
                            "attempt_type": attempt_type,
                            "queued_requests": st.queued_requests,
                            "active_requests": st.active_requests,
                            "effective_concurrency": eff_conc,
                        },
                    )

            # Outside lock: execute bounded service duration
            wait_ms = max(0.0, (started_rel_ms - received_rel_ms)) if started_rel_ms is not None else 0.0
            await asyncio.sleep(svc_ms / 1000.0)
            finished_mono = time.monotonic()
            finished_rel_ms = max(0.0, (finished_mono - st.episode_started_mono) * 1000.0)

            async with st.cond:
                st.active_requests -= 1
                acquired_active = False
                st.completed_200 += 1
                st.records.append(
                    IngressRecord(
                        episode_id=body.episode_id,
                        job_id=body.job_id,
                        attempt_id=body.attempt_id,
                        attempt_number=body.attempt_number,
                        attempt_type=attempt_type,
                        admitted=True,
                        status_code=200,
                        received_at_rel_ms=received_rel_ms,
                        started_at_rel_ms=started_rel_ms,
                        finished_at_rel_ms=finished_rel_ms,
                        wait_ms=wait_ms,
                        service_ms=svc_ms,
                        effective_concurrency=eff_conc,
                    )
                )
                recorded = True
                st.cond.notify_all()

            return JSONResponse(
                status_code=status.HTTP_200_OK,
                content={
                    "status": "ok",
                    "episode_id": body.episode_id,
                    "job_id": body.job_id,
                    "attempt_id": body.attempt_id,
                    "attempt_type": attempt_type,
                    "wait_ms": round(wait_ms, 3),
                    "service_ms": round(svc_ms, 3),
                    "effective_concurrency": eff_conc,
                },
            )
        except asyncio.CancelledError:
            async with st.cond:
                if my_token is not None:
                    with suppress(ValueError):
                        st.waiters.remove(my_token)
                    st.queued_requests = max(0, st.queued_requests - 1)
                    my_token = None
                if acquired_active:
                    st.active_requests = max(0, st.active_requests - 1)
                    acquired_active = False
                if not recorded:
                    st.client_aborted += 1
                    finished_rel_ms = max(0.0, (time.monotonic() - st.episode_started_mono) * 1000.0)
                    st.records.append(
                        IngressRecord(
                            episode_id=body.episode_id,
                            job_id=body.job_id,
                            attempt_id=body.attempt_id,
                            attempt_number=body.attempt_number,
                            attempt_type=attempt_type,
                            admitted=True,
                            status_code=499,
                            received_at_rel_ms=received_rel_ms,
                            started_at_rel_ms=started_rel_ms,
                            finished_at_rel_ms=finished_rel_ms,
                            wait_ms=(
                                max(0.0, started_rel_ms - received_rel_ms)
                                if started_rel_ms is not None
                                else max(0.0, finished_rel_ms - received_rel_ms)
                            ),
                            service_ms=0.0,
                            effective_concurrency=eff_conc_at_arrival,
                        )
                    )
                    recorded = True
                st.cond.notify_all()
            raise
        finally:
            if acquired_active or my_token is not None:
                async with st.cond:
                    if my_token is not None:
                        with suppress(ValueError):
                            st.waiters.remove(my_token)
                        st.queued_requests = max(0, st.queued_requests - 1)
                    if acquired_active:
                        st.active_requests = max(0, st.active_requests - 1)
                    st.cond.notify_all()

    return app


app = create_app()

if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("RETRYGUARD_UPSTREAM_PORT", "8011"))
    uvicorn.run("upstream_service:app", host="127.0.0.1", port=port, log_level="warning")
