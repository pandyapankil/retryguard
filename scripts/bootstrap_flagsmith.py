#!/usr/bin/env python3
"""Idempotent local Flagsmith bootstrapper for Toggle Wars / RetryGuard.

Never prints private credentials or API keys to stdout/stderr.
Writes private configuration to flagsmith/flagsmith.env with mode 0600.
"""

from __future__ import annotations

import json
import os
import secrets
import stat
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE_URL = os.environ.get("FLAGSMITH_API_URL", "http://localhost:8000").rstrip("/")
ROOT_DIR = Path(__file__).resolve().parent.parent
ENV_FILE = Path(os.environ.get("FLAGSMITH_ENV_OUT") or (ROOT_DIR / "flagsmith" / "flagsmith.env"))
EXISTING_ENV_FILE = Path(os.environ.get("FLAGSMITH_EXISTING_ENV") or ENV_FILE)

ORG_NAME = "RetryGuard"
PROJECT_NAME = "retryguard"
TARGET_ENVS = ("Development", "Production")
DEFAULT_ADMIN_EMAIL = "admin@retryguard.local"


def http_json(
    method: str,
    path: str,
    payload: dict | None = None,
    token: str | None = None,
    timeout: float = 10.0,
) -> tuple[int, dict | list | None]:
    url = f"{BASE_URL}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Token {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8").strip()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace").strip()
        try:
            body = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            body = {"raw": raw}
        return exc.code, body


def wait_for_liveness(max_wait_s: int = 300) -> dict:
    deadline = time.monotonic() + max_wait_s
    while time.monotonic() < deadline:
        try:
            status, _ = http_json("GET", "/health/liveness/", timeout=3.0)
            if status == 200:
                v_status, version_data = http_json("GET", "/version/", timeout=5.0)
                if v_status == 200 and isinstance(version_data, dict):
                    return version_data
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError(f"Flagsmith at {BASE_URL} did not become live within {max_wait_s}s")


def parse_existing_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        if "=" in line:
            k, v = line.split("=", 1)
            values[k.strip()] = v.strip().strip('"').strip("'")
    return values


def ensure_auth_token(version_data: dict, existing_env: dict[str, str]) -> tuple[str, str, str]:
    has_users = bool(version_data.get("self_hosted_data", {}).get("has_users", False))
    email = existing_env.get("FLAGSMITH_ADMIN_EMAIL") or DEFAULT_ADMIN_EMAIL
    password = existing_env.get("FLAGSMITH_ADMIN_PASSWORD")

    if not has_users:
        password = password or secrets.token_urlsafe(18)
        status, body = http_json(
            "POST",
            "/api/v1/auth/users/",
            {
                "email": email,
                "password": password,
                "re_password": password,
                "first_name": "Admin",
                "last_name": "User",
                "superuser": True,
            },
        )
        if status not in (200, 201) or not isinstance(body, dict) or "key" not in body:
            raise RuntimeError(f"Failed creating admin user (status={status}): {body}")
        return body["key"], email, password

    if not password:
        raise RuntimeError(
            "Existing users detected in Flagsmith, but FLAGSMITH_ADMIN_PASSWORD is not in flagsmith/flagsmith.env."
        )
    status, body = http_json(
        "POST",
        "/api/v1/auth/login/",
        {"email": email, "password": password},
    )
    if status != 200 or not isinstance(body, dict) or "key" not in body:
        raise RuntimeError(f"Failed logging into existing Flagsmith user (status={status})")
    return body["key"], email, password


def get_results(body: dict | list | None) -> list[dict]:
    if isinstance(body, list):
        return body
    if isinstance(body, dict) and isinstance(body.get("results"), list):
        return body["results"]
    return []


def ensure_org(token: str) -> dict:
    status, body = http_json("GET", "/api/v1/organisations/", token=token)
    if status != 200:
        raise RuntimeError(f"Failed listing organisations (status={status})")
    for org in get_results(body):
        if org.get("name") == ORG_NAME:
            return org
    status, created = http_json("POST", "/api/v1/organisations/", {"name": ORG_NAME}, token=token)
    if status not in (200, 201) or not isinstance(created, dict):
        raise RuntimeError(f"Failed creating organisation (status={status}): {created}")
    return created


def ensure_project(token: str, org_id: int) -> dict:
    status, body = http_json("GET", f"/api/v1/projects/?organisation={org_id}", token=token)
    if status != 200:
        raise RuntimeError(f"Failed listing projects (status={status})")
    for proj in get_results(body):
        if proj.get("name") == PROJECT_NAME:
            return proj
    status, created = http_json(
        "POST",
        "/api/v1/projects/",
        {"name": PROJECT_NAME, "organisation": org_id},
        token=token,
    )
    if status not in (200, 201) or not isinstance(created, dict):
        raise RuntimeError(f"Failed creating project (status={status}): {created}")
    return created


def ensure_environment(token: str, project_id: int, env_name: str) -> dict:
    status, body = http_json("GET", f"/api/v1/environments/?project={project_id}", token=token)
    if status != 200:
        raise RuntimeError(f"Failed listing environments (status={status})")
    for env in get_results(body):
        if env.get("name") == env_name:
            return env
    status, created = http_json(
        "POST",
        "/api/v1/environments/",
        {"name": env_name, "project": project_id},
        token=token,
    )
    if status not in (200, 201) or not isinstance(created, dict):
        raise RuntimeError(f"Failed creating environment {env_name} (status={status}): {created}")
    return created


def ensure_warehouse(token: str, env_api_key: str, env_name: str) -> str:
    status, body = http_json(
        "GET",
        f"/api/v1/environments/{env_api_key}/warehouse-connections/",
        token=token,
    )
    if status == 200:
        existing = get_results(body)
        if existing:
            conn_status = str(existing[0].get("status", "unknown")).lower()
            if conn_status == "connected":
                return conn_status
    status, created = http_json(
        "POST",
        f"/api/v1/environments/{env_api_key}/warehouse-connections/",
        {"warehouse_type": "postgres", "config": {"source": "flagsmith_database"}},
        token=token,
    )
    if status not in (200, 201) or not isinstance(created, dict):
        raise RuntimeError(
            f"Failed connecting warehouse for {env_name} (status={status}): {created}"
        )
    return str(created.get("status", "unknown")).lower()


def ensure_retry_policy_feature(token: str, project_id: int) -> str:
    status, feat_body = http_json("GET", f"/api/v1/projects/{project_id}/features/", token=token)
    if status != 200:
        raise RuntimeError(f"Failed listing features (status={status}): {feat_body}")
    features = {f.get("name"): f for f in get_results(feat_body)}
    if "retry_policy" in features:
        return "existing"
    status, created = http_json(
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
        token=token,
    )
    if status not in (200, 201) or not isinstance(created, dict):
        raise RuntimeError(f"Failed creating retry_policy feature (status={status}): {created}")
    return "created"


def ensure_master_api_key(token: str, org_id: int, existing_env: dict[str, str]) -> str:
    existing_key = existing_env.get("FLAGSMITH_API_KEY_localhost_8000", "")
    if existing_key and not existing_key.startswith("REPLACE_"):
        return existing_key
    status, created = http_json(
        "POST",
        f"/api/v1/organisations/{org_id}/master-api-keys/",
        {"name": "Flagsmith CLI", "is_admin": True},
        token=token,
    )
    if status not in (200, 201) or not isinstance(created, dict) or "key" not in created:
        raise RuntimeError(f"Failed creating master API key (status={status}): {created}")
    return created["key"]


def write_env_file(
    master_key: str,
    dev_key: str,
    prod_key: str,
    admin_email: str,
    admin_password: str,
) -> None:
    ENV_FILE.parent.mkdir(parents=True, exist_ok=True)
    content = "\n".join(
        [
            "# Private local Flagsmith credentials (chmod 600, gitignored)",
            f"export FLAGSMITH_API_URL={BASE_URL}",
            f"export FLAGSMITH_API_KEY_localhost_8000={master_key}",
            f"export FLAGSMITH_DEV_ENV_KEY={dev_key}",
            f"export FLAGSMITH_PROD_ENV_KEY={prod_key}",
            f"export FLAGSMITH_EVENTS_URL={BASE_URL}/api/",
            f"export FLAGSMITH_ADMIN_EMAIL={admin_email}",
            f"export FLAGSMITH_ADMIN_PASSWORD={admin_password}",
            "",
        ]
    )
    ENV_FILE.write_text(content, encoding="utf-8")
    os.chmod(ENV_FILE, stat.S_IRUSR | stat.S_IWUSR)


def main() -> int:
    version_data = wait_for_liveness()
    existing_env = parse_existing_env(EXISTING_ENV_FILE)
    if not existing_env and ENV_FILE != EXISTING_ENV_FILE:
        existing_env = parse_existing_env(ENV_FILE)

    exp_enabled = version_data.get("experimentation_enabled")
    if exp_enabled is None:
        exp_enabled = version_data.get("self_hosted_data", {}).get("experimentation_enabled")
    image_version = version_data.get("image_tag") or version_data.get("ci_commit_sha") or "unknown"
    print(f"Flagsmith live at {BASE_URL}")
    print(f"version_payload={json.dumps(version_data)}")

    token, email, password = ensure_auth_token(version_data, existing_env)
    org = ensure_org(token)
    project = ensure_project(token, org["id"])

    env_records: dict[str, dict] = {}
    warehouse_statuses: dict[str, str] = {}
    for env_name in TARGET_ENVS:
        env = ensure_environment(token, project["id"], env_name)
        env_records[env_name] = env
        if exp_enabled is False:
            warehouse_statuses[env_name] = "skipped_experimentation_disabled"
        else:
            warehouse_statuses[env_name] = ensure_warehouse(token, env["api_key"], env_name)

    if os.environ.get("BOOTSTRAP_ENSURE_FLAG") == "1":
        ensure_retry_policy_feature(token, project["id"])

    master_key = ensure_master_api_key(token, org["id"], existing_env)
    write_env_file(
        master_key=master_key,
        dev_key=env_records["Development"]["api_key"],
        prod_key=env_records["Production"]["api_key"],
        admin_email=email,
        admin_password=password,
    )

    print(
        json.dumps(
            {
                "organisation": {"id": org["id"], "name": org["name"]},
                "project": {"id": project["id"], "name": project["name"]},
                "environments": {
                    name: {
                        "id": rec["id"],
                        "name": rec["name"],
                        "warehouse_status": warehouse_statuses[name],
                    }
                    for name, rec in env_records.items()
                },
                "env_file": str(ENV_FILE),
                "env_file_mode": oct(ENV_FILE.stat().st_mode & 0o777),
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
