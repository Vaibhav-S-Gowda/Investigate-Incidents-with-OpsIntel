from datetime import datetime, timedelta, timezone

from opsintel.core import action_hash, approval_matches, calculate_rca


def event(event_id, metric, value, phase, minute):
    return {
        "event_id": event_id,
        "metric_name": metric,
        "metric_value": value,
        "event_ts": datetime.now(timezone.utc) + timedelta(minutes=minute),
        "metadata": {"phase": phase},
    }


def test_upstream_bearing_vibration_wins_rca():
    rows = []
    baseline = {
        "vibration_mm_s": [2.1, 2.3, 2.2, 2.4],
        "temperature_c": [71, 72, 72.5, 71.5],
        "defect_rate_pct": [1.1, 1.4, 1.2, 1.3],
        "throughput_units_min": [99, 101, 100, 98],
    }
    for metric, values in baseline.items():
        rows.extend(event(f"base-{metric}-{i}", metric, value, "baseline", -20 + i) for i, value in enumerate(values))
    rows.extend([
        event("anomaly-vibration", "vibration_mm_s", 9.8, "anomaly", -4),
        event("anomaly-temperature", "temperature_c", 94, "anomaly", -3),
        event("anomaly-defects", "defect_rate_pct", 18, "anomaly", -2),
        event("anomaly-throughput", "throughput_units_min", 43, "anomaly", -1),
    ])
    result = calculate_rca(rows)
    assert result["selected_cause"] == "bearing_vibration"
    assert result["evidence"][0]["event_id"] == "anomaly-vibration"


def test_action_hash_changes_when_parameters_change():
    first = action_hash("inspect", "LINE-BLR-01", {"minutes": 30})
    second = action_hash("inspect", "LINE-BLR-01", {"minutes": 45})
    assert first != second


def test_mismatched_approval_hash_fails_closed():
    parameters = {"minutes": 30}
    digest = action_hash("inspect", "LINE-BLR-01", parameters)
    action = {
        "status": "APPROVED",
        "action_type": "inspect",
        "target": "LINE-BLR-01",
        "parameters": parameters,
        "action_hash": digest,
    }
    approval = {"decision": "APPROVED", "action_hash": "tampered"}
    assert approval_matches(action, approval) is False