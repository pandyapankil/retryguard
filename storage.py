"""SQLite durable storage and matching CSV exporter for RetryGuard."""

from __future__ import annotations

import csv
import sqlite3
from dataclasses import asdict
from pathlib import Path
from typing import Any

from policies import AttemptRecord, JobRecord

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS episodes (
    episode_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    run_mode TEXT NOT NULL,
    created_utc TEXT NOT NULL,
    profile TEXT NOT NULL,
    trace_seed INTEGER NOT NULL,
    arrival_window_s REAL NOT NULL,
    policy_source TEXT NOT NULL,
    assigned_policy TEXT NOT NULL,
    flagsmith_variant TEXT,
    scored_event_emitted INTEGER NOT NULL,
    offered_jobs INTEGER NOT NULL,
    on_time_completions INTEGER NOT NULL,
    failed_jobs INTEGER NOT NULL,
    on_time_completion_fraction REAL NOT NULL,
    upstream_total_ingress INTEGER NOT NULL,
    upstream_first_attempts INTEGER NOT NULL,
    upstream_retries INTEGER NOT NULL,
    upstream_accepted INTEGER NOT NULL,
    upstream_completed_200 INTEGER NOT NULL,
    upstream_rejected_503 INTEGER NOT NULL,
    upstream_client_aborted INTEGER NOT NULL,
    upstream_requests_per_job REAL NOT NULL,
    client_attempts_total INTEGER NOT NULL,
    client_observed_upstream_attempts INTEGER NOT NULL,
    client_pool_or_connect_errors INTEGER NOT NULL,
    retry_budget_limit INTEGER,
    retry_budget_consumed INTEGER NOT NULL,
    retry_budget_denied INTEGER NOT NULL,
    budget_exhausted_jobs INTEGER NOT NULL,
    max_dispatch_drift_ms REAL NOT NULL,
    mean_dispatch_drift_ms REAL NOT NULL,
    drain_verified INTEGER NOT NULL,
    drain_wait_ms REAL NOT NULL,
    duration_ms REAL NOT NULL,
    notes TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    episode_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    job_index INTEGER NOT NULL,
    scheduled_offset_ms REAL NOT NULL,
    actual_dispatch_offset_ms REAL NOT NULL,
    dispatch_drift_ms REAL NOT NULL,
    deadline_offset_ms REAL NOT NULL,
    terminal_offset_ms REAL NOT NULL,
    latency_from_scheduled_ms REAL NOT NULL,
    completed_on_time INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    attempts_made INTEGER NOT NULL,
    retries_used INTEGER NOT NULL,
    final_status_code INTEGER,
    final_error_kind TEXT,
    last_attempt_id TEXT,
    PRIMARY KEY (episode_id, job_id),
    FOREIGN KEY (episode_id) REFERENCES episodes(episode_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS attempts (
    episode_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    attempt_id TEXT PRIMARY KEY,
    attempt_number INTEGER NOT NULL,
    attempt_type TEXT NOT NULL,
    policy TEXT NOT NULL,
    budget_checked INTEGER NOT NULL,
    budget_granted INTEGER,
    scheduled_job_offset_ms REAL NOT NULL,
    start_offset_ms REAL NOT NULL,
    end_offset_ms REAL NOT NULL,
    duration_ms REAL NOT NULL,
    backoff_before_ms REAL NOT NULL,
    http_status INTEGER,
    error_kind TEXT,
    observed_upstream INTEGER NOT NULL,
    upstream_admitted INTEGER,
    upstream_wait_ms REAL,
    upstream_service_ms REAL,
    upstream_effective_concurrency INTEGER,
    FOREIGN KEY (episode_id, job_id) REFERENCES jobs(episode_id, job_id) ON DELETE CASCADE
);
"""

EPISODE_COLUMNS = [
    "episode_id",
    "run_id",
    "run_mode",
    "created_utc",
    "profile",
    "trace_seed",
    "arrival_window_s",
    "policy_source",
    "assigned_policy",
    "flagsmith_variant",
    "scored_event_emitted",
    "offered_jobs",
    "on_time_completions",
    "failed_jobs",
    "on_time_completion_fraction",
    "upstream_total_ingress",
    "upstream_first_attempts",
    "upstream_retries",
    "upstream_accepted",
    "upstream_completed_200",
    "upstream_rejected_503",
    "upstream_client_aborted",
    "upstream_requests_per_job",
    "client_attempts_total",
    "client_observed_upstream_attempts",
    "client_pool_or_connect_errors",
    "retry_budget_limit",
    "retry_budget_consumed",
    "retry_budget_denied",
    "budget_exhausted_jobs",
    "max_dispatch_drift_ms",
    "mean_dispatch_drift_ms",
    "drain_verified",
    "drain_wait_ms",
    "duration_ms",
    "notes",
]

JOB_COLUMNS = [
    "episode_id",
    "job_id",
    "job_index",
    "scheduled_offset_ms",
    "actual_dispatch_offset_ms",
    "dispatch_drift_ms",
    "deadline_offset_ms",
    "terminal_offset_ms",
    "latency_from_scheduled_ms",
    "completed_on_time",
    "outcome",
    "attempts_made",
    "retries_used",
    "final_status_code",
    "final_error_kind",
    "last_attempt_id",
]

ATTEMPT_COLUMNS = [
    "episode_id",
    "job_id",
    "attempt_id",
    "attempt_number",
    "attempt_type",
    "policy",
    "budget_checked",
    "budget_granted",
    "scheduled_job_offset_ms",
    "start_offset_ms",
    "end_offset_ms",
    "duration_ms",
    "backoff_before_ms",
    "http_status",
    "error_kind",
    "observed_upstream",
    "upstream_admitted",
    "upstream_wait_ms",
    "upstream_service_ms",
    "upstream_effective_concurrency",
]


def _connect(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.row_factory = sqlite3.Row
    return conn


def init_db(db_path: Path) -> None:
    with _connect(db_path) as conn:
        conn.executescript(SCHEMA_SQL)
        conn.commit()


def save_episode_bundle(
    db_path: Path,
    episode_summary: dict[str, Any],
    jobs: list[JobRecord],
    attempts: list[AttemptRecord],
) -> None:
    """Persist one episode and all offered jobs + attempt records atomically."""
    init_db(db_path)
    with _connect(db_path) as conn:
        ep_row = [episode_summary[col] for col in EPISODE_COLUMNS]
        placeholders = ", ".join(["?"] * len(EPISODE_COLUMNS))
        cols_sql = ", ".join(EPISODE_COLUMNS)
        conn.execute(
            f"INSERT OR REPLACE INTO episodes ({cols_sql}) VALUES ({placeholders})",
            ep_row,
        )

        # Remove prior child rows on idempotent replace so joins remain 1:1
        conn.execute("DELETE FROM attempts WHERE episode_id = ?", (episode_summary["episode_id"],))
        conn.execute("DELETE FROM jobs WHERE episode_id = ?", (episode_summary["episode_id"],))

        job_placeholders = ", ".join(["?"] * len(JOB_COLUMNS))
        job_cols_sql = ", ".join(JOB_COLUMNS)
        job_rows = []
        for job in jobs:
            d = asdict(job)
            d["completed_on_time"] = int(bool(d["completed_on_time"]))
            job_rows.append([d[c] for c in JOB_COLUMNS])
        conn.executemany(
            f"INSERT INTO jobs ({job_cols_sql}) VALUES ({job_placeholders})",
            job_rows,
        )

        att_placeholders = ", ".join(["?"] * len(ATTEMPT_COLUMNS))
        att_cols_sql = ", ".join(ATTEMPT_COLUMNS)
        att_rows = []
        for att in attempts:
            d = asdict(att)
            d["budget_checked"] = int(bool(d["budget_checked"]))
            if d["budget_granted"] is not None:
                d["budget_granted"] = int(bool(d["budget_granted"]))
            d["observed_upstream"] = int(bool(d["observed_upstream"]))
            if d["upstream_admitted"] is not None:
                d["upstream_admitted"] = int(bool(d["upstream_admitted"]))
            att_rows.append([d[c] for c in ATTEMPT_COLUMNS])
        conn.executemany(
            f"INSERT INTO attempts ({att_cols_sql}) VALUES ({att_placeholders})",
            att_rows,
        )
        conn.commit()


def export_csvs(db_path: Path, out_dir: Path) -> dict[str, Path]:
    """Export episodes, jobs, and attempts directly from SQLite in deterministic order."""
    out_dir.mkdir(parents=True, exist_ok=True)
    outputs = {
        "episodes": out_dir / "episodes.csv",
        "jobs": out_dir / "jobs.csv",
        "attempts": out_dir / "attempts.csv",
    }
    queries = {
        "episodes": (EPISODE_COLUMNS, "SELECT * FROM episodes ORDER BY created_utc, episode_id"),
        "jobs": (JOB_COLUMNS, "SELECT * FROM jobs ORDER BY episode_id, job_index"),
        "attempts": (ATTEMPT_COLUMNS, "SELECT * FROM attempts ORDER BY episode_id, job_id, attempt_number"),
    }
    with _connect(db_path) as conn:
        for name, (cols, sql) in queries.items():
            rows = conn.execute(sql).fetchall()
            with outputs[name].open("w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(cols)
                for row in rows:
                    writer.writerow([row[col] for col in cols])
    return outputs
