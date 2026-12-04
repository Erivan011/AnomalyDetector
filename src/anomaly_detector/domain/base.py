"""Domain base module for anomaly detection.

This module contains the core domain objects:
- DetectorResult: immutable dataclass representing a detection result
- Detector: Protocol defining the detector interface
- severity_from_score: helper function to convert score to severity level
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, runtime_checkable


@dataclass(frozen=True)
class DetectorResult:
    """Immutable result from a detector.

    Attributes:
        detector: Name of the detector that produced this result
        score: Standardized score (z-like; >= 3.0 = anomaly)
        severity: "medium" (>=3) | "high" (>=4) | "critical" (>=6) | None
        stats: Additional statistics from the detector
    """

    detector: str
    score: float
    severity: str | None
    stats: Mapping[str, float]


@runtime_checkable
class Detector(Protocol):
    """Protocol for anomaly detectors."""

    name: str
    window: int

    def observe(self, value: float, ts: datetime) -> DetectorResult | None:
        """Observe a value and return a detection result if an anomaly is found.

        Returns None until the detector is warmed up (minimum observations).

        Args:
            value: The value to observe
            ts: Timestamp of the observation

        Returns:
            DetectorResult if anomaly detected, None otherwise
        """
        ...


def severity_from_score(score: float) -> str | None:
    """Convert a score to a severity level.

    Thresholds:
        - score < 3.0: None (no severity)
        - 3.0 <= score < 4.0: "medium"
        - 4.0 <= score < 6.0: "high"
        - score >= 6.0: "critical"

    Args:
        score: The anomaly score

    Returns:
        Severity string or None
    """
    if score >= 6.0:
        return "critical"
    if score >= 4.0:
        return "high"
    if score >= 3.0:
        return "medium"
    return None
