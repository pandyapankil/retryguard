#!/usr/bin/env python3
"""Complete the verified Flagsmith experiment with the pre-registered decision
and verify live post-completion policy propagation through gateway_app (:8010 -> :8011).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT_DIR / "flagsmith" / "flagsmith.env"
META_PATH = ROOT_DIR / "evidence" / "scored_experiment_meta.json"
REPORT_PATH = ROOT_DIR / "evidence" / "scored_verification_report.json"
OUT_PATH = ROOT_DIR / "evidence" / "post_decision_propagation.json"


def load_env_file() -> None:
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        if "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def api_json(method: str, path: str, payload: dict[str, Any] | None = None) -> tuple[int, Any]:
    base = os.environ["FLAGSMITH_API_URL"].rstrip("/")
    tok = os.environ["FLAGSMITH_API_KEY_localhost_8000"]
    url = f"{base}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json", "Authorization": f"Api-Key {tok}"}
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


def http_json(method: str, url: str, payload: dict[str, Any] | None = None, timeout: float = 30.0) -> tuple[int, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def main() -> int:
    parser = argparse.ArgumentParser(description="Complete Flagsmith experiment and verify gateway propagation")
    parser.add_argument("--gateway-url", default="http://127.0.0.1:8010")
    args = parser.parse_args()

    load_env_file()
    prod_key = os.environ["FLAGSMITH_PROD_ENV_KEY"]
    meta = json.loads(META_PATH.read_text(encoding="utf-8"))
    report = json.loads(REPORT_PATH.read_text(encoding="utf-8"))

    if not report.get("validity_passed") or report.get("decision") not in ("HOLD_CONTROL", "SHIP_TREATMENT"):
        raise RuntimeError(
            f"Refusing to complete experiment: verification not passed ({report.get('decision')}, blockers={report.get('validity_blockers')})"
        )

    exp_id = int(meta["experiment"]["id"])
    expected_policy = str(report["selected_policy"])
    rollout_decision = str(report["flagsmith_rollout_decision"])
    complete_payload: dict[str, Any] = {"rollout_decision": rollout_decision}
    if rollout_decision == "variant":
        complete_payload["rollout_variant"] = int(report["selected_variant_id"])

    gw_status, gw_health = http_json("GET", f"{args.gateway_url.rstrip('/')}/health", timeout=5.0)
    if gw_status != 200 or gw_health.get("upstream", {}).get("service") != "retryguard-upstream":
        raise RuntimeError(f"Gateway/upstream unhealthy before completion check: {gw_status} {gw_health}")

    _, exp_before = api_json("GET", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/")
    if exp_before.get("status") != "completed":
        status, complete_resp = api_json(
            "POST",
            f"/api/v1/environments/{prod_key}/experiments/{exp_id}/complete/",
            complete_payload,
        )
        if status not in (200, 201):
            raise RuntimeError(f"Experiment completion failed ({status}): {complete_resp}")

    _, exp_after = api_json("GET", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/")
    if exp_after.get("status") != "completed":
        raise RuntimeError(f"Experiment status after complete is {exp_after.get('status')!r}")

    ended_at_dt = datetime.fromisoformat(str(exp_after["ended_at"]).replace("Z", "+00:00"))

    feat_id = int(meta["feature"]["id"])
    _, feature_states = api_json("GET", f"/api/v1/environments/{prod_key}/featurestates/?feature={feat_id}")

    tag = int(time.time())
    checks: list[dict[str, Any]] = []
    for idx in range(1, 6):
        ep_id = f"rg_post_decision_{tag}_{idx:02d}"
        req_payload = {
            "episode_id": ep_id,
            "profile": "transient_brownout",
            "policy_source": "flagsmith_prod_eval",
            "flag_name": "retry_policy",
            "trace_seed": 90000 + idx,
            "offered_jobs": 50,
            "arrival_window_s": 2.0,
        }
        code, body = http_json("POST", f"{args.gateway_url.rstrip('/')}/api/run-episode", req_payload, timeout=30.0)
        if code != 200:
            raise RuntimeError(f"Gateway post-decision check failed ({code}): {body}")
        now_dt = datetime.now(timezone.utc)
        pol_res = body["policy_resolution"]
        summary = body["summary"]
        entry = {
            "attempt_index": idx,
            "episode_id": ep_id,
            "timestamp_utc": now_dt.isoformat(),
            "elapsed_since_ended_at_s": round((now_dt - ended_at_dt).total_seconds(), 3),
            "scored_events_emitted": body["scored_events_emitted"],
            "assigned_policy": pol_res["assigned_policy"],
            "flagsmith_raw_value": pol_res["flagsmith_raw_value"],
            "flagsmith_variant": pol_res["flagsmith_variant"],
            "flagsmith_in_experiment": pol_res["flagsmith_in_experiment"],
            "flag_eval_ms": pol_res["flag_eval_ms"],
            "on_time_completion_fraction": summary["on_time_completion_fraction"],
            "upstream_requests_per_job": summary["upstream_requests_per_job"],
            "drain_verified": summary["drain_verified"],
        }
        checks.append(entry)
        if idx >= 3 and all(
            c["assigned_policy"] == expected_policy and c["flagsmith_in_experiment"] is False
            for c in checks[-3:]
        ):
            break
        time.sleep(0.5)

    all_recent_match = len(checks) >= 3 and all(
        c["assigned_policy"] == expected_policy and c["flagsmith_in_experiment"] is False
        for c in checks[-3:]
    )
    if not all_recent_match:
        raise RuntimeError(f"Post-completion Flagsmith propagation check did not converge to {expected_policy}: {checks}")

    out = {
        "experiment_id": exp_id,
        "experiment_name": meta["experiment"]["name"],
        "verified_decision": report["decision"],
        "rollout_payload": complete_payload,
        "expected_policy": expected_policy,
        "experiment_after_complete": {
            "status": exp_after.get("status"),
            "started_at": exp_after.get("started_at"),
            "ended_at": exp_after.get("ended_at"),
        },
        "feature_states_after_complete": feature_states,
        "propagation_verified": all_recent_match,
        "first_observed_match_delay_from_ended_at_s": next(
            (
                c["elapsed_since_ended_at_s"]
                for c in checks
                if c["assigned_policy"] == expected_policy and not c["flagsmith_in_experiment"]
            ),
            None,
        ),
        "gateway_post_decision_episodes": checks,
    }
    OUT_PATH.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
