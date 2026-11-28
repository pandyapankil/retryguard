"""Phase 5 tests for offline report generation, failure diagnostics, and gateway isolation."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import gateway_app
from report import ReportInputError, generate_report


def test_report_regenerates_cleanly_in_temp_dir(tmp_path: Path) -> None:
    out_dir = tmp_path / "clean_figs"
    manifest = generate_report(out_dir=out_dir)

    assert manifest["decision"] == "HOLD_CONTROL"
    assert manifest["selected_policy"] == "full_jitter"
    expected_files = [
        out_dir / "fig1_diagnostic_timeline.png",
        out_dir / "fig1_diagnostic_timeline.svg",
        out_dir / "fig2_profile_outcomes.png",
        out_dir / "fig2_profile_outcomes.svg",
        out_dir / "report_manifest.json",
    ]
    for p in expected_files:
        assert p.is_file(), f"Missing generated artifact: {p}"
        assert p.stat().st_size > 1000


def test_report_fails_clearly_on_missing_or_incompatible_inputs(tmp_path: Path) -> None:
    # 1. Missing CSV
    with pytest.raises(ReportInputError, match="Missing required episodes CSV"):
        generate_report(episodes_csv=tmp_path / "does_not_exist.csv", out_dir=tmp_path / "out1")

    # 2. Missing required column in episodes CSV
    bad_csv = tmp_path / "bad_episodes.csv"
    with bad_csv.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["episode_id", "assigned_policy"])
        w.writerow(["rg_scored_001", "full_jitter"])

    with pytest.raises(ReportInputError, match="missing columns"):
        generate_report(episodes_csv=bad_csv, out_dir=tmp_path / "out2")

    # 3. Corrupted protocol checksum
    bad_prot = tmp_path / "bad_protocol.json"
    prot = json.loads((gateway_app.ROOT_DIR / "protocol" / "scored_schedule.json").read_text(encoding="utf-8"))
    prot["schedule_sha256"] = "0" * 64
    bad_prot.write_text(json.dumps(prot), encoding="utf-8")

    with pytest.raises(ReportInputError, match="Incompatible protocol checksum"):
        generate_report(protocol_path=bad_prot, out_dir=tmp_path / "out3")


def test_gateway_refuses_scored_data_dir_and_serves_verified_summary(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Refusing to point gateway storage"):
        gateway_app.create_app(
            db_path=gateway_app.SCORED_DATA_DIR / "retryguard_scored.db",
            csv_dir=tmp_path / "csv",
        )

    with pytest.raises(ValueError, match="Refusing to point gateway storage"):
        gateway_app.create_app(
            db_path=tmp_path / "dev.db",
            csv_dir=gateway_app.SCORED_DATA_DIR,
        )

    app = gateway_app.create_app(db_path=tmp_path / "dev.db", csv_dir=tmp_path / "csv")
    client = TestClient(app)

    idx = client.get("/")
    assert idx.status_code == 200
    assert "HOLD_CONTROL" in idx.text
    assert "Scored Dataset Protected" in idx.text

    summary = client.get("/api/experiment-summary")
    assert summary.status_code == 200
    body = summary.json()
    assert body["available"] is True
    assert body["summary"]["decision"] == "HOLD_CONTROL"
    assert body["summary"]["n_control"] + body["summary"]["n_treatment"] == 160
