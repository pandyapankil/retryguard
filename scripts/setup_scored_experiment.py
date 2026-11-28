#!/usr/bin/env python3
"""Set up and start the Phase 4 Production Flagsmith experiment for RetryGuard.

Verifies:
- Production environment in retryguard project
- Warehouse connection is active ('connected')
- Creates multivariate feature retry_policy (control: full_jitter, key retry_budget: full_jitter_retry_budget)
- Creates metrics on_time_completion_fraction (mean, up/increase) and upstream_requests_per_job (mean, down/not_increase)
- Creates and starts the 100% enrollment, 50/50 split experiment
- Saves sanitized configuration metadata to evidence/scored_experiment_meta.json
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT_DIR / "flagsmith" / "flagsmith.env"
PROTOCOL_PATH = ROOT_DIR / "protocol" / "scored_schedule.json"
META_OUT = ROOT_DIR / "evidence" / "scored_experiment_meta.json"


def load_env_file() -> None:
    if not ENV_FILE.exists():
        raise RuntimeError(f"Missing {ENV_FILE}; run Phase 0 setup first.")
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        if "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def api_json(method: str, path: str, payload: dict | None = None) -> tuple[int, dict | list | None]:
    base = os.environ["FLAGSMITH_API_URL"].rstrip("/")
    tok = os.environ["FLAGSMITH_API_KEY_localhost_8000"]
    url = f"{base}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {
        "Accept": "application/json",
        "Authorization": f"Api-Key {tok}",
    }
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode("utf-8").strip()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace").strip()
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = {"raw": raw}
        return exc.code, body


def list_results(body: dict | list | None) -> list[dict]:
    if isinstance(body, list):
        return body
    if isinstance(body, dict) and isinstance(body.get("results"), list):
        return body["results"]
    return []


def main() -> int:
    load_env_file()
    prod_key = os.environ["FLAGSMITH_PROD_ENV_KEY"]
    protocol = json.loads(PROTOCOL_PATH.read_text(encoding="utf-8"))

    # 1. Verify Production environment & warehouse
    st, env_info = api_json("GET", f"/api/v1/environments/{prod_key}/")
    if st != 200 or not isinstance(env_info, dict):
        raise RuntimeError(f"Failed inspecting Production environment (status={st})")
    if env_info.get("name") != "Production":
        raise RuntimeError(f"Expected Production environment, got {env_info.get('name')!r}")
    project_id = int(env_info["project"])

    st, proj_info = api_json("GET", f"/api/v1/projects/{project_id}/")
    if st != 200 or not isinstance(proj_info, dict) or proj_info.get("name") != "retryguard":
        raise RuntimeError(f"Expected project retryguard, got {proj_info!r}")

    st, wh_body = api_json("GET", f"/api/v1/environments/{prod_key}/warehouse-connections/")
    whs = list_results(wh_body)
    if st != 200 or not whs or str(whs[0].get("status", "")).lower() != "connected":
        raise RuntimeError(f"Production warehouse not connected: status={st}, body={wh_body!r}")

    # Verify clean start (no pre-existing scored experiment)
    st, exps_body = api_json("GET", f"/api/v1/environments/{prod_key}/experiments/")
    if list_results(exps_body):
        raise RuntimeError("Production already has experiments; refusing to mutate existing scored state.")

    # 2. Create or reuse multivariate feature `retry_policy`
    st, feat_list = api_json("GET", f"/api/v1/projects/{project_id}/features/")
    features = {f["name"]: f for f in list_results(feat_list)}
    if "retry_policy" in features:
        feature = features["retry_policy"]
    else:
        st, feature = api_json(
            "POST",
            f"/api/v1/projects/{project_id}/features/",
            {
                "name": "retry_policy",
                "type": "MULTIVARIATE",
                "default_enabled": True,
                "initial_value": "full_jitter",
                "description": "RetryGuard policy arm: full_jitter (control) vs full_jitter_retry_budget (retry_budget)",
                "multivariate_options": [
                    {
                        "type": "unicode",
                        "string_value": "full_jitter_retry_budget",
                        "default_percentage_allocation": 0.0,
                        "key": "retry_budget",
                    }
                ],
            },
        )
        if st not in (200, 201) or not isinstance(feature, dict):
            raise RuntimeError(f"Failed creating retry_policy feature (status={st}): {feature}")

    mv_opts = feature.get("multivariate_options") or []
    for opt in mv_opts:
        if opt.get("string_value") == "full_jitter_retry_budget" and opt.get("key") != "retry_budget":
            st, patched = api_json(
                "PATCH",
                f"/api/v1/projects/{project_id}/features/{feature["id"]}/mv-options/{opt["id"]}/",
                {
                    "feature": feature["id"],
                    "type": "unicode",
                    "string_value": "full_jitter_retry_budget",
                    "default_percentage_allocation": 0.0,
                    "key": "retry_budget",
                },
            )
            if st not in (200, 201) or not isinstance(patched, dict) or patched.get("key") != "retry_budget":
                raise RuntimeError(f"Failed setting key=retry_budget on mv-option (status={st}): {patched}")
    st, feature = api_json("GET", f"/api/v1/projects/{project_id}/features/{feature["id"]}/")
    if st != 200 or not isinstance(feature, dict):
        raise RuntimeError(f"Failed re-fetching feature {feature!r}")
    mv_opts = feature.get("multivariate_options") or []
    retry_budget_opts = [o for o in mv_opts if o.get("key") == "retry_budget"]
    if len(retry_budget_opts) != 1:
        raise RuntimeError(f"Expected single retry_budget variant option, got: {mv_opts!r}")
    variant_id = int(retry_budget_opts[0]["id"])

    # 3. Create both metrics in Production
    st, existing_metrics = api_json("GET", f"/api/v1/environments/{prod_key}/experiment-metrics/")
    metrics_by_name = {m["name"]: m for m in list_results(existing_metrics)}

    metric_specs = [
        (
            "on_time_completion_fraction",
            "up",
            "Primary: fraction of offered jobs completed within 1.25s deadline per episode",
        ),
        (
            "upstream_requests_per_job",
            "down",
            "Guardrail: total upstream ingress requests observed divided by offered jobs per episode",
        ),
    ]
    for m_name, m_dir, m_desc in metric_specs:
        if m_name not in metrics_by_name:
            st, created_m = api_json(
                "POST",
                f"/api/v1/environments/{prod_key}/experiment-metrics/",
                {
                    "name": m_name,
                    "description": m_desc,
                    "aggregation": "mean",
                    "direction": m_dir,
                    "definition": {"event": m_name, "version": 1},
                },
            )
            if st not in (200, 201) or not isinstance(created_m, dict):
                raise RuntimeError(f"Failed creating metric {m_name} (status={st}): {created_m}")
            metrics_by_name[m_name] = created_m

    m_primary_id = int(metrics_by_name["on_time_completion_fraction"]["id"])
    m_guard_id = int(metrics_by_name["upstream_requests_per_job"]["id"])

    # 4. Create & Start Experiment (100% enrollment, 50/50 split)
    exp_payload = {
        "feature": int(feature["id"]),
        "name": "retry_policy_budget_eval",
        "hypothesis": (
            "Adding a shared 20% episode retry budget (full_jitter_retry_budget) to full-jitter "
            "backoff changes on_time_completion_fraction while not increasing upstream_requests_per_job."
        ),
        "metrics": [
            {"metric": m_primary_id, "expected_direction": "increase"},
            {"metric": m_guard_id, "expected_direction": "not_increase"},
        ],
        "experiment_rollout": {
            "enabled": True,
            "rollout_percentage": 100.0,
            "feature_state_value": {"type": "string", "value": "full_jitter"},
            "multivariate_feature_state_values": [
                {"multivariate_feature_option": variant_id, "percentage_allocation": 50.0}
            ],
            "audience": {"match": "any", "segment_ids": []},
        },
    }
    st, exp = api_json("POST", f"/api/v1/environments/{prod_key}/experiments/", exp_payload)
    if st not in (200, 201) or not isinstance(exp, dict):
        raise RuntimeError(f"Failed creating Production experiment (status={st}): {exp}")
    exp_id = int(exp["id"])

    st, started_exp = api_json("POST", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/start/", {})
    if st not in (200, 201) or not isinstance(started_exp, dict) or started_exp.get("status") != "running":
        raise RuntimeError(f"Failed starting experiment {exp_id} (status={st}): {started_exp}")

    # Verify rollout endpoint metadata (percentage / audience / 50-50 split)
    st, rollout_view = api_json("GET", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/rollout/")
    if st != 200 or not isinstance(rollout_view, dict):
        rollout_view = {"status_code": st, "detail": rollout_view}

    git_rev = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT_DIR, text=True).strip()

    sanitized_meta = {
        "frozen_protocol_git_rev": git_rev,
        "schedule_sha256": protocol["schedule_sha256"],
        "project": {"id": project_id, "name": proj_info["name"]},
        "environment": {"id": env_info["id"], "name": env_info["name"]},
        "warehouse": {"id": whs[0]["id"], "warehouse_type": whs[0]["warehouse_type"], "status": whs[0]["status"]},
        "feature": {
            "id": feature["id"],
            "name": feature["name"],
            "type": feature["type"],
            "initial_value": feature["initial_value"],
            "multivariate_options": [
                {
                    "id": o["id"],
                    "key": o["key"],
                    "string_value": o["string_value"],
                    "default_percentage_allocation": o["default_percentage_allocation"],
                }
                for o in mv_opts
            ],
        },
        "experiment": {
            "id": started_exp["id"],
            "name": started_exp["name"],
            "status": started_exp["status"],
            "started_at": started_exp.get("started_at"),
            "metrics": started_exp.get("metrics"),
        },
        "experiment_rollout_verified": rollout_view,
    }
    META_OUT.parent.mkdir(parents=True, exist_ok=True)
    META_OUT.write_text(json.dumps(sanitized_meta, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(sanitized_meta, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
