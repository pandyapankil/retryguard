#!/usr/bin/env python3
"""Wait for Postgres event ingestion, refresh Flagsmith native results ONCE
(respecting the 5-minute refresh cooldown), save sanitized snapshot, and
capture headless Chromium screenshots of Flagsmith UI.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT_DIR / "flagsmith" / "flagsmith.env"
META_PATH = ROOT_DIR / "evidence" / "scored_experiment_meta.json"
SNAPSHOT_OUT = ROOT_DIR / "evidence" / "scored_native_snapshot.json"
SCREENSHOT_DIR = ROOT_DIR / "evidence" / "screenshots"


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


def api_json(method: str, path: str, payload: dict | None = None) -> tuple[int, dict | list | None]:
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


def query_warehouse_event_counts(prod_key: str) -> dict[str, dict[str, int]]:
    sql = (
        "SELECT event, COUNT(*) AS total_rows, COUNT(DISTINCT identifier) AS distinct_ids "
        "FROM experimentation_sdkexperimentationevent "
        "WHERE environment_key = :k "
        "GROUP BY event ORDER BY event;"
    ).replace(":k", "'" + prod_key.replace("'", "''") + "'")
    out = subprocess.check_output(
        [
            "docker",
            "exec",
            "flagsmith_postgres",
            "psql",
            "-U",
            "postgres",
            "-d",
            "flagsmith",
            "-t",
            "-A",
            "-F",
            "|",
            "-c",
            sql,
        ],
        text=True,
    )
    counts: dict[str, dict[str, int]] = {}
    for line in out.splitlines():
        line = line.strip()
        if not line:
            continue
        event, total, distinct = line.split("|", 2)
        counts[event] = {"total_rows": int(total), "distinct_identifiers": int(distinct)}
    return counts


def wait_for_warehouse_events(prod_key: str, expected_episodes: int = 160, timeout_s: float = 45.0) -> dict:
    deadline = time.monotonic() + timeout_s
    last = {}
    while time.monotonic() < deadline:
        last = query_warehouse_event_counts(prod_key)
        p_cnt = last.get("on_time_completion_fraction", {}).get("distinct_identifiers", 0)
        g_cnt = last.get("upstream_requests_per_job", {}).get("distinct_identifiers", 0)
        exp_cnt = sum(
            v["distinct_identifiers"]
            for k, v in last.items()
            if k not in ("on_time_completion_fraction", "upstream_requests_per_job")
        )
        if p_cnt >= expected_episodes and g_cnt >= expected_episodes and exp_cnt >= expected_episodes:
            return last
        time.sleep(1.5)
    return last


class _SimpleCDP:
    def __init__(self, ws_url: str) -> None:
        assert ws_url.startswith("ws://")
        rest = ws_url[len("ws://") :]
        host_port, path = rest.split("/", 1)
        host, port_s = host_port.split(":", 1)
        self.sock = socket.create_connection((host, int(port_s)), timeout=20)
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET /{path} HTTP/1.1\r\n"
            f"Host: {host_port}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n\r\n"
        )
        self.sock.sendall(req.encode("ascii"))
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("CDP WebSocket handshake closed")
            buf += chunk
        self._extra = buf.split(b"\r\n\r\n", 1)[1]
        self._msg_id = 0

    def _send_text(self, text: str) -> None:
        data = text.encode("utf-8")
        header = bytearray([0x81])
        mask = os.urandom(4)
        n = len(data)
        if n < 126:
            header.append(0x80 | n)
        elif n < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", n))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", n))
        header.extend(mask)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        self.sock.sendall(bytes(header) + masked)

    def _recv_exact(self, n: int) -> bytes:
        while len(self._extra) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise RuntimeError("CDP socket closed")
            self._extra += chunk
        out = self._extra[:n]
        self._extra = self._extra[n:]
        return out

    def _recv_frame(self) -> str:
        while True:
            b1, b2 = self._recv_exact(2)
            opcode = b1 & 0x0F
            masked = (b2 & 0x80) != 0
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._recv_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._recv_exact(8))[0]
            mask_key = self._recv_exact(4) if masked else b""
            payload = self._recv_exact(length)
            if masked:
                payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))
            if opcode == 0x8:
                raise RuntimeError("CDP closed")
            if opcode == 0x9:
                continue
            if opcode in (0x1, 0x0):
                return payload.decode("utf-8", errors="replace")

    def call(self, method: str, params: dict | None = None) -> dict:
        self._msg_id += 1
        cid = self._msg_id
        self._send_text(json.dumps({"id": cid, "method": method, "params": params or {}}))
        while True:
            msg = json.loads(self._recv_frame())
            if msg.get("id") == cid:
                if "error" in msg:
                    raise RuntimeError(f"CDP error for {method}: {msg['error']}")
                return msg.get("result", {})

    def close(self) -> None:
        self.sock.close()


def _wait_ui_settled(cdp: _SimpleCDP, timeout_s: float = 10.0) -> str:
    deadline = time.monotonic() + timeout_s
    last_text = ""
    while time.monotonic() < deadline:
        res = cdp.call(
            "Runtime.evaluate",
            {
                "expression": "JSON.stringify({ready: document.readyState, w: document.documentElement ? document.documentElement.scrollWidth : 0, text: document.body ? document.body.innerText.slice(0, 600) : ''})",
                "returnByValue": True,
            },
        )
        raw = res.get("result", {}).get("value", "{}")
        info = json.loads(raw)
        last_text = info.get("text", "")
        if info.get("ready") == "complete" and int(info.get("w", 0)) > 0 and len(last_text.strip()) > 30:
            time.sleep(1.5)
            return last_text
        time.sleep(0.4)
    return last_text


def _take_png(cdp: _SimpleCDP, out_path: Path, width: int = 1440, height: int = 1100) -> None:
    metrics = cdp.call(
        "Runtime.evaluate",
        {
            "expression": "Math.max(1100, document.documentElement ? document.documentElement.scrollHeight : 1100)",
            "returnByValue": True,
        },
    )
    full_h = min(5000, int(metrics.get("result", {}).get("value", height) or height))
    cdp.call(
        "Emulation.setDeviceMetricsOverride",
        {"width": width, "height": full_h, "deviceScaleFactor": 1, "mobile": False},
    )
    time.sleep(0.5)
    res = cdp.call("Page.captureScreenshot", {"format": "png"})
    out_path.write_bytes(base64.b64decode(res["data"]))


def capture_flagsmith_screenshots(prod_key: str, exp_id: int) -> list[str]:
    chrome = shutil.which("chromium") or shutil.which("chromium-browser") or shutil.which("google-chrome")
    if not chrome:
        return []

    base_url = os.environ.get("FLAGSMITH_API_URL", "http://localhost:8000").rstrip("/")
    email = os.environ["FLAGSMITH_ADMIN_EMAIL"]
    password = os.environ["FLAGSMITH_ADMIN_PASSWORD"]

    req = urllib.request.Request(
        f"{base_url}/api/v1/auth/login/",
        data=json.dumps({"email": email, "password": password}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as r:
        login_token = json.loads(r.read())["key"]

    SCREENSHOT_DIR.mkdir(parents=True, exist_ok=True)
    tmp_dir = tempfile.mkdtemp(prefix="rg_chrome_")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        cdp_port = s.getsockname()[1]

    proc = subprocess.Popen(
        [
            chrome,
            "--headless=new",
            "--no-sandbox",
            "--disable-gpu",
            f"--remote-debugging-port={cdp_port}",
            f"--user-data-dir={tmp_dir}",
            "--window-size=1440,1100",
            f"{base_url}/login",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    saved_paths: list[str] = []
    try:
        ws_url = None
        for _ in range(50):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{cdp_port}/json/list", timeout=1) as r:
                    pages = [p for p in json.loads(r.read()) if p.get("type") == "page"]
                    if pages:
                        ws_url = pages[0]["webSocketDebuggerUrl"]
                        break
            except Exception:
                time.sleep(0.2)
        if not ws_url:
            return []

        cdp = _SimpleCDP(ws_url)
        try:
            cdp.call("Page.enable")
            cdp.call("Runtime.enable")
            cdp.call("Emulation.setDeviceMetricsOverride", {"width": 1440, "height": 1100, "deviceScaleFactor": 1, "mobile": False})
            _wait_ui_settled(cdp, timeout_s=10.0)

            target_url = f"{base_url}/project/1/environment/{prod_key}/experiments/{exp_id}"
            cdp.call(
                "Runtime.evaluate",
                {
                    "expression": (
                        f"localStorage.setItem('t', {json.dumps(login_token)}); "
                        f"window.location.href = {json.dumps(target_url)};"
                    )
                },
            )
            body_text = _wait_ui_settled(cdp, timeout_s=12.0)

            if "Sign In" in body_text or "Log in" in body_text or "Password" in body_text:
                cdp.call(
                    "Runtime.evaluate",
                    {
                        "expression": f"""
                        (() => {{
                          const inputs = document.querySelectorAll('input');
                          const setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
                          for (const inp of inputs) {{
                            if (inp.type === 'email' || inp.name === 'email') {{
                              setter.call(inp, {json.dumps(email)});
                              inp.dispatchEvent(new Event('input', {{ bubbles: true }}));
                            }}
                            if (inp.type === 'password' || inp.name === 'password') {{
                              setter.call(inp, {json.dumps(password)});
                              inp.dispatchEvent(new Event('input', {{ bubbles: true }}));
                            }}
                          }}
                          const btn = document.querySelector('button[type="submit"]');
                          if (btn) btn.click();
                        }})();
                        """
                    },
                )
                time.sleep(3.5)
                cdp.call("Page.navigate", {"url": target_url})
                body_text = _wait_ui_settled(cdp, timeout_s=12.0)

            shot1 = SCREENSHOT_DIR / "flagsmith_experiment_results.png"
            _take_png(cdp, shot1)
            saved_paths.append(str(shot1.relative_to(ROOT_DIR)))

            # Also select the secondary guardrail metric in the Analysis dropdown if present
            switched = cdp.call(
                "Runtime.evaluate",
                {
                    "expression": """
                    (() => {
                      const btns = [...document.querySelectorAll('button, [role="button"], .Select__control, select, div')];
                      const metricBtn = btns.find(el => el.innerText && el.innerText.includes('on_time_completion_fraction') && el.innerText.length < 80 && el.tagName !== 'P');
                      if (metricBtn) { metricBtn.click(); return 'clicked_metric_selector'; }
                      return 'none';
                    })();
                    """,
                    "returnByValue": True,
                },
            )
            if switched.get("result", {}).get("value") == "clicked_metric_selector":
                time.sleep(0.5)
                cdp.call(
                    "Runtime.evaluate",
                    {
                        "expression": """
                        (() => {
                          const opts = [...document.querySelectorAll('[role="option"], [role="menuitem"], div, span, button')];
                          const target = opts.find(el => el.innerText && el.innerText.trim() === 'upstream_requests_per_job');
                          if (target) { target.click(); return true; }
                          return false;
                        })();
                        """,
                        "returnByValue": True,
                    },
                )
                time.sleep(1.5)
                shot_g = SCREENSHOT_DIR / "flagsmith_experiment_guardrail.png"
                _take_png(cdp, shot_g)
                saved_paths.append(str(shot_g.relative_to(ROOT_DIR)))
        finally:
            cdp.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except Exception:
            proc.kill()
        shutil.rmtree(tmp_dir, ignore_errors=True)
    return saved_paths


def _unwrap(wrapper: dict | None, key: str) -> dict | None:
    if not isinstance(wrapper, dict):
        return None
    if key in wrapper and isinstance(wrapper[key], dict):
        return wrapper[key]
    return wrapper


def _recently_refreshed(wrapper: dict | None, key: str, cooldown_s: float = 305.0) -> bool:
    payload = _unwrap(wrapper, key)
    if not isinstance(payload, dict):
        return False
    ts = payload.get("refresh_requested_at") or payload.get("as_of")
    if not ts:
        return False
    dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
    age_s = (datetime.now(timezone.utc) - dt).total_seconds()
    return age_s < cooldown_s


def main() -> int:
    parser = argparse.ArgumentParser(description="Capture sanitized Flagsmith native snapshot & screenshots")
    parser.add_argument("--skip-refresh", action="store_true", help="Do not call Flagsmith /refresh/ endpoints")
    args = parser.parse_args()

    load_env_file()
    prod_key = os.environ["FLAGSMITH_PROD_ENV_KEY"]
    meta = json.loads(META_PATH.read_text(encoding="utf-8"))
    exp_id = int(meta["experiment"]["id"])

    warehouse_counts = wait_for_warehouse_events(prod_key, expected_episodes=160, timeout_s=45.0)

    _, exp_before = api_json("GET", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/exposures/")
    _, res_before = api_json("GET", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/results/")

    if args.skip_refresh or _recently_refreshed(exp_before, "exposures"):
        exp_refresh_status = "skipped_cooldown"
    else:
        exp_refresh_status, _ = api_json("POST", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/exposures/refresh/", {})

    if args.skip_refresh or _recently_refreshed(res_before, "results"):
        res_refresh_status = "skipped_cooldown"
    else:
        res_refresh_status, _ = api_json("POST", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/results/refresh/", {})

    exposures = exp_before
    results = res_before
    deadline = time.monotonic() + 60.0
    while time.monotonic() < deadline:
        _, exposures = api_json("GET", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/exposures/")
        _, results = api_json("GET", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/results/")
        exp_inner = _unwrap(exposures, "exposures")
        res_inner = _unwrap(results, "results")
        exp_ready = isinstance(exp_inner, dict) and exp_inner.get("as_of") and exp_inner.get("payload")
        res_ready = isinstance(res_inner, dict) and res_inner.get("as_of") and res_inner.get("payload")
        exp_req = exp_inner.get("refresh_requested_at") if isinstance(exp_inner, dict) else None
        res_req = res_inner.get("refresh_requested_at") if isinstance(res_inner, dict) else None
        if exp_ready and res_ready:
            if (not exp_req or exp_inner["as_of"] >= exp_req) and (not res_req or res_inner["as_of"] >= res_req):
                break
        time.sleep(2.0)

    _, exp_meta = api_json("GET", f"/api/v1/environments/{prod_key}/experiments/{exp_id}/")
    screenshots = capture_flagsmith_screenshots(prod_key, exp_id)

    snapshot = {
        "experiment_id": exp_id,
        "experiment_name": meta["experiment"]["name"],
        "environment": "Production",
        "status_before_complete": exp_meta.get("status") if isinstance(exp_meta, dict) else "unknown",
        "refresh_calls": {
            "exposures_refresh_status": exp_refresh_status,
            "results_refresh_status": res_refresh_status,
        },
        "warehouse_postgres_counts": warehouse_counts,
        "exposures": exposures,
        "results": results,
        "screenshots": screenshots,
    }
    SNAPSHOT_OUT.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(snapshot, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
