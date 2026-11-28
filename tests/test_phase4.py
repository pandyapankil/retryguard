"""Phase 4 unit tests for verify_experiment decision logic, reconciliation, and SRM/validity blockers."""

from __future__ import annotations

from policies import POLICY_FULL_JITTER, POLICY_RETRY_BUDGET
from verify_experiment import GUARDRAIL_METRIC_NAME, PRIMARY_METRIC_NAME, evaluate_experiment_evidence


def _make_episodes(
    n_c: int,
    n_t: int,
    c_primary: float,
    t_primary: float,
    c_guard: float,
    t_guard: float,
) -> tuple[list[dict], list[dict]]:
    episodes: list[dict] = []
    scheduled: list[dict] = []
    idx = 0
    for i in range(n_c):
        idx += 1
        eid = f"rg_scored_{idx:03d}"
        prof = "transient_brownout" if i % 2 == 0 else "sustained_degradation"
        val_p = c_primary + (0.01 if i % 2 == 0 else -0.01)
        val_g = c_guard + (0.02 if i % 2 == 0 else -0.02)
        episodes.append(
            {
                "episode_id": eid,
                "profile": prof,
                "policy_source": "flagsmith_prod",
                "assigned_policy": POLICY_FULL_JITTER,
                "scored_event_emitted": 1,
                "on_time_completion_fraction": val_p,
                "upstream_requests_per_job": val_g,
                "upstream_rejected_503": 20,
                "retry_budget_consumed": 0,
                "retry_budget_denied": 0,
                "budget_exhausted_jobs": 0,
            }
        )
        scheduled.append({"episode_id": eid, "profile": prof})

    for i in range(n_t):
        idx += 1
        eid = f"rg_scored_{idx:03d}"
        prof = "transient_brownout" if i % 2 == 0 else "sustained_degradation"
        val_p = t_primary + (0.01 if i % 2 == 0 else -0.01)
        val_g = t_guard + (0.02 if i % 2 == 0 else -0.02)
        episodes.append(
            {
                "episode_id": eid,
                "profile": prof,
                "policy_source": "flagsmith_prod",
                "assigned_policy": POLICY_RETRY_BUDGET,
                "scored_event_emitted": 1,
                "on_time_completion_fraction": val_p,
                "upstream_requests_per_job": val_g,
                "upstream_rejected_503": 10,
                "retry_budget_consumed": 10,
                "retry_budget_denied": 15,
                "budget_exhausted_jobs": 8,
            }
        )
        scheduled.append({"episode_id": eid, "profile": prof})

    return episodes, scheduled


def _build_native(episodes: list[dict], chance_to_win: float, excluded: int = 0) -> tuple[dict, dict]:
    ctrl = [e for e in episodes if e["assigned_policy"] == POLICY_FULL_JITTER]
    trt = [e for e in episodes if e["assigned_policy"] == POLICY_RETRY_BUDGET]
    total = len(episodes)

    snapshot = {
        "warehouse_postgres_counts": {
            "retry_policy": {"total_rows": total, "distinct_identifiers": total},
            PRIMARY_METRIC_NAME: {"total_rows": total, "distinct_identifiers": total},
            GUARDRAIL_METRIC_NAME: {"total_rows": total, "distinct_identifiers": total},
        },
        "exposures": {
            "as_of": "2026-11-28T07:00:00Z",
            "refresh_requested_at": "2026-11-28T06:59:59Z",
            "payload": {
                "excluded_identities": excluded,
                "timeseries": {
                    "points": [
                        {
                            "bucket": "2026-11-28T07:00:00+00:00",
                            "new_identities": {"control": len(ctrl), "retry_budget": len(trt)},
                        }
                    ]
                },
            },
        },
        "results": {
            "as_of": "2026-11-28T07:00:01Z",
            "refresh_requested_at": "2026-11-28T06:59:59Z",
            "payload": {
                "srm_p_value": None,
                "metrics": [
                    {
                        "metric_id": 2,
                        "variants": {
                            "control": {"n": len(ctrl), "sum": sum(e[PRIMARY_METRIC_NAME] for e in ctrl)},
                            "retry_budget": {"n": len(trt), "sum": sum(e[PRIMARY_METRIC_NAME] for e in trt)},
                        },
                        "inference": {"retry_budget": {"chance_to_win": chance_to_win}},
                    },
                    {
                        "metric_id": 3,
                        "variants": {
                            "control": {"n": len(ctrl), "sum": sum(e[GUARDRAIL_METRIC_NAME] for e in ctrl)},
                            "retry_budget": {"n": len(trt), "sum": sum(e[GUARDRAIL_METRIC_NAME] for e in trt)},
                        },
                        "inference": {"retry_budget": {"chance_to_win": 0.99}},
                    },
                ],
            },
        },
    }
    meta = {
        "feature": {"multivariate_options": [{"id": 2, "key": "retry_budget"}]},
        "experiment": {
            "metrics": [
                {"metric": 2, "metric_name": PRIMARY_METRIC_NAME},
                {"metric": 3, "metric_name": GUARDRAIL_METRIC_NAME},
            ]
        },
    }
    return snapshot, meta


def test_verify_decision_hold_when_primary_negative_even_if_guardrail_improves() -> None:
    episodes, scheduled = _make_episodes(80, 80, 0.78, 0.66, 2.00, 1.20)
    snapshot, meta = _build_native(episodes, chance_to_win=0.0)
    res = evaluate_experiment_evidence(
        episodes=episodes,
        scheduled_episodes=scheduled,
        integrity_audit={"ok": True, "violation_count": 0, "violations": []},
        sqlite_csv_ok=True,
        frozen_protocol_ok=True,
        native_snapshot=snapshot,
        meta=meta,
    )
    assert res["validity_passed"] is True
    assert res["decision"] == "HOLD_CONTROL"
    assert res["flagsmith_rollout_decision"] == "control"
    assert res["selected_policy"] == POLICY_FULL_JITTER
    assert res["rule_checks"]["guardrail_diff_le_0_050"] is True
    assert res["rule_checks"]["primary_diff_ge_0_020"] is False


def test_verify_decision_ship_when_all_thresholds_pass() -> None:
    episodes, scheduled = _make_episodes(80, 80, 0.70, 0.76, 1.80, 1.20)
    snapshot, meta = _build_native(episodes, chance_to_win=0.995)
    res = evaluate_experiment_evidence(
        episodes=episodes,
        scheduled_episodes=scheduled,
        integrity_audit={"ok": True, "violation_count": 0, "violations": []},
        sqlite_csv_ok=True,
        frozen_protocol_ok=True,
        native_snapshot=snapshot,
        meta=meta,
    )
    assert res["validity_passed"] is True
    assert res["decision"] == "SHIP_TREATMENT"
    assert res["flagsmith_rollout_decision"] == "variant"
    assert res["selected_policy"] == POLICY_RETRY_BUDGET
    assert res["selected_variant_id"] == 2


def test_verify_blocks_on_srm_or_native_reconciliation_mismatch() -> None:
    # 110 vs 50 triggers SRM p < 0.001
    episodes, scheduled = _make_episodes(110, 50, 0.70, 0.76, 1.80, 1.20)
    snapshot, meta = _build_native(episodes, chance_to_win=0.995)
    # Also simulate an excluded identity + mismatched native sum
    snapshot["exposures"]["payload"]["excluded_identities"] = 1
    snapshot["results"]["payload"]["metrics"][0]["variants"]["control"]["sum"] += 2.0

    res = evaluate_experiment_evidence(
        episodes=episodes,
        scheduled_episodes=scheduled,
        integrity_audit={"ok": True, "violation_count": 0, "violations": []},
        sqlite_csv_ok=True,
        frozen_protocol_ok=True,
        native_snapshot=snapshot,
        meta=meta,
    )
    assert res["validity_passed"] is False
    assert res["decision"] == "INVALID_BLOCKED"
    assert res["flagsmith_rollout_decision"] is None
    assert any("srm_detected" in b for b in res["validity_blockers"])
    assert any("excluded_identities" in b for b in res["validity_blockers"])
    assert any("metric_reconciliation_failed" in b for b in res["validity_blockers"])
