"""Host unit tests for spark/jobs/speed/rules.py: .venv/bin/python -m pytest tests/speed -q"""
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "spark" / "jobs"))

from speed import rules  # noqa: E402

UTC = dt.timezone.utc
WS = dt.datetime(2026, 12, 13, 8, 0, tzinfo=UTC)
WE = dt.datetime(2026, 12, 13, 8, 5, tzinfo=UTC)
NOW = dt.datetime(2026, 12, 13, 8, 5, 12, tzinfo=UTC)
GOOD_BASE = {"mean_pm25": 52.3, "std_pm25": 18.4, "sample_count": 90}


def window(**kw):
    w = {"station_id": "VN-HN-001", "country": "VN", "city": "Hanoi", "lat": 21.0285, "lon": 105.8542,
         "window_start": WS, "window_end": WE, "is_simulated": False,
         "pm25": 20.0, "pm25_min": 10.0, "pm25_max": 30.0, "n_pm25": 10}
    w.update(kw)
    w.setdefault("aqi", rules.window_aqi(w["pm25"], None))
    return w


def types(alerts):
    return sorted(a["alert_type"] for a in alerts)


def test_aqi_matches_contract_examples():
    assert rules.aqi_from_pm25(82.4) == 170
    assert rules.aqi_from_pm25(245.0) == 340
    assert rules.aqi_from_pm25(9.0) == 50
    assert rules.aqi_from_pm25(12.0) == 56
    assert rules.aqi_from_pm25(55.5) == 151
    assert rules.aqi_from_pm25(-5) is None
    assert rules.aqi_from_pm25(1200) is None
    assert rules.aqi_from_pm25(800) == 500


def test_same_table_as_ingestion():
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from ingestion.normalizer import pm25_to_us_epa_aqi
    for tenth in range(0, 10001):
        value = tenth / 10 + 0.04
        if value <= 1000:
            assert rules.aqi_from_pm25(value) == pm25_to_us_epa_aqi(value)[0], value


def test_ids_follow_contract():
    assert rules.build_alert_id("VN-HN-001", WE, "ZSCORE_SPIKE", False) == "VN-HN-001_20261213T080500Z_ZSCORE_SPIKE"
    assert rules.build_alert_id("VN-HN-001", WE, "ZSCORE_SPIKE", True) == "VN-HN-001_20261213T080500Z_ZSCORE_SPIKE_SIM"
    assert rules.build_alert_id("VN-HN-001", WE, "ZSCORE_SPIKE", True, "") == "VN-HN-001_20261213T080500Z_ZSCORE_SPIKE"
    assert rules.window_doc_id("VN-HN-001", WS, False) == "VN-HN-001_2026-12-13T08:00:00Z"


def test_normal_window_no_alert():
    assert rules.evaluate_window(window(), GOOD_BASE, NOW) == []


def test_contract_example_spike():
    alerts = rules.evaluate_window(window(pm25=198.5, pm25_min=150, pm25_max=240), GOOD_BASE, NOW)
    assert types(alerts) == ["THRESHOLD_EXCEEDED", "ZSCORE_SPIKE"]
    z = next(a for a in alerts if a["alert_type"] == "ZSCORE_SPIKE")
    assert z["z_score"] == 7.95 and z["severity"] == "HIGH" and z["aqi"] == 273
    assert z["location"] == {"lat": 21.0285, "lon": 105.8542}
    assert z["window_start"] == "2026-12-13T08:00:00Z" and z["detected_at"] == "2026-12-13T08:05:12Z"


def test_threshold_boundaries_and_severity():
    assert rules.evaluate_window(window(pm25=55.4), None, NOW) == []
    t = rules.evaluate_window(window(pm25=55.5), None, NOW)
    assert types(t) == ["THRESHOLD_EXCEEDED"] and t[0]["severity"] == "MEDIUM"
    assert rules.evaluate_window(window(pm25=200.0), None, NOW)[0]["severity"] == "HIGH"
    assert rules.evaluate_window(window(pm25=300.0), None, NOW)[0]["severity"] == "CRITICAL"
    # WAQI window: pm25 null, AQI only
    w = window(pm25=None, pm25_min=None, pm25_max=None, n_pm25=0, aqi=160)
    a = rules.evaluate_window(w, GOOD_BASE, NOW)
    assert types(a) == ["THRESHOLD_EXCEEDED"] and a[0]["metric"] == "aqi" and a[0]["observed_value"] == 160


def test_zscore_guard_requires_samples_and_std():
    w = window(pm25=50.0, pm25_min=40, pm25_max=60)  # z would be (50-10)/2 = 20
    assert "ZSCORE_SPIKE" in types(rules.evaluate_window(w, {"mean_pm25": 10, "std_pm25": 2, "sample_count": 30}, NOW))
    assert rules.evaluate_window(w, {"mean_pm25": 10, "std_pm25": 2, "sample_count": 29}, NOW) == []
    assert rules.evaluate_window(w, {"mean_pm25": 10, "std_pm25": 0.5, "sample_count": 90}, NOW) == []
    assert rules.evaluate_window(w, None, NOW) == []
    # exactly 3.0 is not a spike (contract: z > 3.0)
    assert rules.evaluate_window(window(pm25=16.0), {"mean_pm25": 10, "std_pm25": 2, "sample_count": 90}, NOW) == []


def test_stuck_sensor():
    stuck = window(pm25=18.0, pm25_min=18.0, pm25_max=18.0, n_pm25=6)
    a = rules.evaluate_window(stuck, GOOD_BASE, NOW)
    assert types(a) == ["SENSOR_FAULT"] and "kẹt số" in a[0]["message"]
    assert rules.evaluate_window(window(pm25=18.0, pm25_min=18.0, pm25_max=18.0, n_pm25=4), GOOD_BASE, NOW) == []
    # constant 245 from --inject-spike is a pollution alert, not a stuck sensor
    spike = window(pm25=245.0, pm25_min=245.0, pm25_max=245.0, n_pm25=12)
    assert types(rules.evaluate_window(spike, GOOD_BASE, NOW)) == ["THRESHOLD_EXCEEDED", "ZSCORE_SPIKE"]


def hourly(pm25=18.0, **kw):
    return window(pm25=pm25, pm25_min=pm25, pm25_max=pm25, n_pm25=1, **kw)


def earlier(values):
    return {rules.window_doc_id("VN-HN-001", WS - dt.timedelta(hours=n), False):
            {"pm25": v, "pm25_min": v, "pm25_max": v} for n, v in enumerate(values, start=1)}


def test_stuck_for_hours():
    a = rules.stuck_hours_alert(hourly(), earlier([18.0] * 7), NOW)
    assert a["alert_type"] == "SENSOR_FAULT" and a["severity"] == "MEDIUM" and a["observed_value"] == 18.0
    assert a["alert_id"] == "VN-HN-001_20261213T080500Z_SENSOR_FAULT" and "8 giờ liên tiếp" in a["message"]


def test_not_stuck_for_hours():
    assert rules.stuck_hours_alert(hourly(), earlier([18.0] * 6), NOW) is None
    assert rules.stuck_hours_alert(hourly(), earlier([18.0] * 6 + [18.1]), NOW) is None
    assert rules.stuck_hours_alert(hourly(), {}, NOW) is None
    gap = earlier([18.0] * 9)
    del gap[rules.window_doc_id("VN-HN-001", WS - dt.timedelta(hours=3), False)]
    assert rules.stuck_hours_alert(hourly(), gap, NOW) is None
    missing = earlier([18.0] * 6 + [None])
    assert rules.stuck_hours_alert(hourly(), missing, NOW) is None
    varied = earlier([18.0] * 7)
    varied[rules.window_doc_id("VN-HN-001", WS - dt.timedelta(hours=2), False)]["pm25_max"] = 20.0
    assert rules.stuck_hours_alert(hourly(), varied, NOW) is None


def test_hours_rule_ignores_simulated_polluted_and_missing_values():
    assert len(rules.previous_hour_ids(hourly())) == 7
    assert rules.previous_hour_ids(hourly(is_simulated=True)) == []
    assert rules.previous_hour_ids(hourly(pm25=55.5)) == []
    assert rules.previous_hour_ids(hourly(pm25=None)) == []
    assert rules.previous_hour_ids(window()) == []


def test_fault_alert_out_of_range():
    f = {"station_id": "VN-DN-001", "country": "VN", "city": "Da Nang", "lat": 16.05, "lon": 108.2,
         "window_start": WS, "window_end": WE, "is_simulated": True, "n_bad": 3, "bad_min": -5.0, "bad_max": -5.0}
    a = rules.fault_alert(f, NOW)
    assert a["alert_type"] == "SENSOR_FAULT" and a["observed_value"] == -5.0 and a["is_simulated"] is True
    assert a["alert_id"] == "VN-DN-001_20261213T080500Z_SENSOR_FAULT_SIM"


def test_merge_keeps_first_detection_and_publishes_only_new_or_escalated():
    a1 = rules.evaluate_window(window(pm25=100.0), None, NOW)[0]   # MEDIUM
    a2 = rules.evaluate_window(window(pm25=100.0), None, NOW)[0]
    a3 = rules.evaluate_window(window(pm25=220.0), None, NOW)[0]   # HIGH, same id
    existing = {a1["alert_id"]: {"detected_at": "2026-12-13T08:01:00Z", "severity": "MEDIUM"}}
    up, pub = rules.merge_with_existing([a2], existing)
    assert pub == [] and up[0]["detected_at"] == "2026-12-13T08:01:00Z"
    up, pub = rules.merge_with_existing([a3], existing)
    assert len(pub) == 1 and pub[0]["severity"] == "HIGH"
    up, pub = rules.merge_with_existing([a1], {})
    assert len(pub) == 1


def test_pg_row_is_flattened():
    a = rules.evaluate_window(window(pm25=100.0), None, NOW)[0]
    row = rules.to_pg_row(a)
    assert len(row) == 19 and row[4] == 21.0285 and row[5] == 105.8542 and row[17] is False
