"""Serialization between wire payloads, API DTOs and application events."""

from __future__ import annotations

import json
import math
import random as py_random
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from anomaly_detector.application.ports import AnomalyEvent, SeriesSnapshot, TickEvent

# Default constants for synthetic load generation
BASE = 5.0
AMPLITUDE = 1.0
PERIOD = 120.0
NOISE_STD = 0.05
ANOMALY_MAGNITUDE = 8.0


def ensure_utc(ts: datetime) -> datetime:
    """Ensure a datetime is timezone-aware in UTC."""
    if ts.tzinfo is None:
        return ts.replace(tzinfo=UTC)
    return ts.astimezone(UTC)


def to_iso_utc(ts: datetime) -> str:
    """Convert a datetime to ISO 8601 UTC string with Z suffix."""
    return ensure_utc(ts).isoformat().replace("+00:00", "Z")


def parse_iso_utc(raw: str) -> datetime:
    """Parse an ISO 8601 UTC string (with or without Z) to a timezone-aware datetime."""
    # Python 3.11+ handles "Z" directly, but we replace for safety
    dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    return ensure_utc(dt)


# ---------------------------------------------------------------- Tick serialization


def tick_to_payload(tick: TickEvent) -> dict[str, Any]:
    """Convert a TickEvent to a dict for JSON serialization."""
    payload: dict[str, Any] = {
        "series_id": tick.series_id,
        "ts": to_iso_utc(tick.ts),
        "value": float(tick.value),
    }
    if tick.source is not None:
        payload["source"] = tick.source
    return payload


def tick_from_payload(payload: str | Mapping[str, Any]) -> TickEvent:
    """Deserialize a tick from JSON string or dict payload."""
    data = json.loads(payload) if isinstance(payload, str) else dict(payload)
    return TickEvent(
        series_id=str(data["series_id"]),
        ts=parse_iso_utc(data["ts"]),
        value=float(data["value"]),
        source=data.get("source"),
    )


# ---------------------------------------------------------------- Anomaly serialization


def anomaly_to_payload(anomaly: AnomalyEvent) -> dict[str, Any]:
    """Convert an AnomalyEvent to a dict for JSON/Redis payload."""
    return {
        "series_id": anomaly.series_id,
        "ts": to_iso_utc(anomaly.ts),
        "value": float(anomaly.value),
        "score": float(anomaly.score),
        "severity": anomaly.severity,
        "detectors": list(anomaly.detectors),
        "stats": dict(anomaly.stats),
        "model_version": anomaly.model_version,
    }


def anomaly_from_payload(payload: str | Mapping[str, Any]) -> AnomalyEvent:
    """Deserialize an AnomalyEvent from JSON string or dict payload."""
    data = json.loads(payload) if isinstance(payload, str) else dict(payload)
    return AnomalyEvent(
        series_id=str(data["series_id"]),
        ts=parse_iso_utc(data["ts"]),
        value=float(data["value"]),
        score=float(data["score"]),
        severity=str(data["severity"]),
        detectors=tuple(data["detectors"]),
        stats={k: float(v) for k, v in data["stats"].items()},
        model_version=str(data["model_version"]),
    )


def anomaly_to_api(anomaly: AnomalyEvent) -> dict[str, Any]:
    """Convert an AnomalyEvent to the API response DTO."""
    return {
        "series_id": anomaly.series_id,
        "ts": to_iso_utc(anomaly.ts),
        "value": float(anomaly.value),
        "score": float(anomaly.score),
        "severity": anomaly.severity,
        "detectors": list(anomaly.detectors),
        "stats": dict(anomaly.stats),
        "model_version": anomaly.model_version,
    }


# ---------------------------------------------------------------- Series serialization


def series_to_api(snapshot: SeriesSnapshot) -> dict[str, Any]:
    """Convert a SeriesSnapshot to the API response DTO."""
    return {
        "series_id": snapshot.series_id,
        "last_value": float(snapshot.last_value),
        "last_ts": to_iso_utc(snapshot.last_ts),
    }


# ---------------------------------------------------------------- Synthetic load generation


def base_value(
    i: int, *, base: float = BASE, amplitude: float = AMPLITUDE, period: float = PERIOD
) -> float:
    """Base sinusoidal value at index i."""
    return base + amplitude * math.sin(2 * math.pi * i / period)


def synthetic_value(
    i: int,
    *,
    rng: py_random.Random,
    anomaly_every: int = 0,
    base: float = BASE,
    amplitude: float = AMPLITUDE,
    period: float = PERIOD,
    noise_std: float = NOISE_STD,
    anomaly_magnitude: float = ANOMALY_MAGNITUDE,
) -> float:
    """Generate a synthetic tick value: sinusoid + noise, with injected anomalies."""
    value = base_value(i, base=base, amplitude=amplitude, period=period) + rng.gauss(0.0, noise_std)
    if anomaly_every > 0 and i > 0 and i % anomaly_every == 0:
        value += anomaly_magnitude + rng.gauss(0.0, noise_std)
    return value
