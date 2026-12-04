"""Unit tests for wire/API serialization helpers."""

from __future__ import annotations

import json
import random
from datetime import UTC, datetime, timedelta, timezone

import pytest

from anomaly_detector.application.ports import AnomalyEvent, SeriesSnapshot, TickEvent
from anomaly_detector.application.serialization import (
    anomaly_from_payload,
    anomaly_to_api,
    anomaly_to_payload,
    base_value,
    ensure_utc,
    parse_iso_utc,
    series_to_api,
    synthetic_value,
    tick_from_payload,
    tick_to_payload,
    to_iso_utc,
)

NOW = datetime(2026, 12, 5, 12, 0, 0, tzinfo=UTC)


# ----------------------------------------------------------------- ensure_utc / to_iso_utc / parse_iso_utc


def test_ensure_utc_wraps_naive_datetime():
    naive = datetime(2026, 1, 1, 12, 0, 0)
    aware = ensure_utc(naive)
    assert aware.tzinfo == UTC


def test_ensure_utc_converts_positive_offset():
    dt = datetime(2026, 1, 1, 9, 0, 0, tzinfo=timezone(timedelta(hours=-3)))
    utc = ensure_utc(dt)
    assert utc.hour == 12


def test_ensure_utc_preserves_utc():
    dt = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    assert ensure_utc(dt) == dt


def test_to_iso_utc_produces_z_suffix():
    result = to_iso_utc(NOW)
    assert result.endswith("Z")
    assert "+00:00" not in result


def test_to_iso_utc_normalizes_already_aware():
    dt = datetime(2026, 1, 1, 9, 0, 0, tzinfo=timezone(timedelta(hours=-3)))
    result = to_iso_utc(dt)
    assert result == "2026-01-01T12:00:00Z"


def test_parse_iso_utc_roundtrip():
    parsed = parse_iso_utc(to_iso_utc(NOW))
    assert parsed == NOW
    assert parsed.tzinfo == UTC


def test_parse_iso_utc_handles_z_suffix():
    parsed = parse_iso_utc("2026-01-01T12:00:00Z")
    assert parsed.tzinfo == UTC


# ----------------------------------------------------------------------- Tick payload


def test_tick_to_payload_roundtrip():
    tick = TickEvent("BRLUSD", NOW, 5.5, "synthetic")
    payload = tick_to_payload(tick)
    restored = tick_from_payload(payload)
    assert restored == tick


def test_tick_to_payload_omits_source_when_none():
    tick = TickEvent("BRLUSD", NOW, 5.5, None)  # type: ignore[arg-type]
    payload = tick_to_payload(tick)
    assert "source" not in payload


def test_tick_to_payload_json_serializable():
    tick = TickEvent("BRLUSD", NOW, 5.5, "synthetic")
    payload_json = json.dumps(tick_to_payload(tick))
    parsed = json.loads(payload_json)
    assert parsed["series_id"] == "BRLUSD"
    assert parsed["value"] == 5.5


def test_tick_from_payload_accepts_json_string():
    json_str = json.dumps(
        {"series_id": "EURUSD", "ts": "2026-01-01T12:00:00Z", "value": 3.14, "source": "api"}
    )
    tick = tick_from_payload(json_str)
    assert tick == TickEvent("EURUSD", datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC), 3.14, "api")


def test_tick_from_payload_malformed_json_raises():
    with pytest.raises(ValueError):
        tick_from_payload("{not valid json}")


def test_tick_from_payload_missing_field_raises():
    with pytest.raises(KeyError):
        tick_from_payload(json.dumps({"series_id": "A"}))


# -------------------------------------------------------------------- Anomaly payload


def test_anomaly_to_payload_roundtrip():
    anomaly = AnomalyEvent(
        series_id="BRLUSD",
        ts=NOW,
        value=5.5,
        score=4.2,
        severity="high",
        detectors=("zscore", "ewma"),
        stats={"zscore.z": 4.2, "ewma.a": 0.25},
        model_version="0.1.0",
    )
    payload = anomaly_to_payload(anomaly)
    restored = anomaly_from_payload(payload)
    assert restored == anomaly


def test_anomaly_to_payload_detectors_as_list():
    anomaly = AnomalyEvent("A", NOW, 1.0, 3.5, "medium", ("x", "y", "z"), {}, "0.1.0")
    payload = anomaly_to_payload(anomaly)
    assert payload["detectors"] == ["x", "y", "z"]


def test_anomaly_to_api_shape():
    anomaly = AnomalyEvent(
        "BRLUSD", NOW, 5.5, 4.2, "high", ("zscore", "ewma"), {"zscore.z": 4.2}, "0.1.0"
    )
    result = anomaly_to_api(anomaly)
    expected_keys = {
        "series_id",
        "ts",
        "value",
        "score",
        "severity",
        "detectors",
        "stats",
        "model_version",
    }
    assert set(result.keys()) == expected_keys
    assert result["ts"] == "2026-12-05T12:00:00Z"
    assert result["detectors"] == ["zscore", "ewma"]


def test_anomaly_from_payload_accepts_json_string():
    json_str = json.dumps(
        {
            "series_id": "EURUSD",
            "ts": "2026-01-01T12:00:00Z",
            "value": 5.0,
            "score": 5.0,
            "severity": "high",
            "detectors": ["z"],
            "stats": {},
            "model_version": "0.1.0",
        }
    )
    anomaly = anomaly_from_payload(json_str)
    assert anomaly.series_id == "EURUSD"
    assert anomaly.score == 5.0


def test_anomaly_to_payload_roundtrip_json():
    anomaly = AnomalyEvent("A", NOW, 1.0, 3.5, "medium", ("zscore",), {"zscore.z": 3.5}, "0.1.0")
    json_str = json.dumps(anomaly_to_payload(anomaly))
    parsed = json.loads(json_str)
    assert parsed["detectors"] == ["zscore"]
    assert parsed["score"] == 3.5


# ---------------------------------------------------------------- Series snapshots


def test_series_to_api_shape():
    snapshot = SeriesSnapshot("BRLUSD", 5.5, NOW)
    result = series_to_api(snapshot)
    assert result == {"series_id": "BRLUSD", "last_value": 5.5, "last_ts": "2026-12-05T12:00:00Z"}


# -------------------------------------------------------------- synthetic value


def test_base_value_periodic():
    assert 4.0 <= base_value(0) <= 6.0
    assert 4.0 <= base_value(60) <= 6.0  # same point in period
    assert abs(base_value(0) - base_value(120)) < 0.01


def test_synthetic_value_with_no_anomaly():
    rng = random.Random(42)
    for i in range(100):
        val = synthetic_value(i, rng=rng, anomaly_every=0)
        assert val > 3.0 and val < 7.0  # within noise band of base 5.0


def test_synthetic_value_with_anomalies():
    rng = random.Random(42)
    anomaly_indices = [i for i in range(250) if i > 0 and i % 50 == 0]
    for i in range(250):
        val = synthetic_value(i, rng=rng, anomaly_every=50)
        base = base_value(i)
        if i in anomaly_indices:
            # anomaly is base + magnitude + noise
            assert abs(val - base) > 4.0
        else:
            assert abs(val - base) < 0.5


def test_synthetic_value_deterministic_per_seed():
    a = [synthetic_value(i, rng=random.Random(42), anomaly_every=0) for i in range(50)]
    b = [synthetic_value(i, rng=random.Random(42), anomaly_every=0) for i in range(50)]
    assert a == b


def test_synthetic_value_default_parameters():
    assert synthetic_value(0, rng=random.Random(), anomaly_every=0) == pytest.approx(5.0, rel=0.1)
