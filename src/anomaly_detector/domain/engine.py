"""Detection engine module.

Manages multiple anomaly detectors and evaluates values against them.
"""

from __future__ import annotations

from datetime import datetime

from anomaly_detector.domain.base import Detector, DetectorResult


class DetectionEngine:
    """Engine that manages multiple anomaly detectors.

    Collects detection results from all registered detectors.
    """

    def __init__(self):
        """Initialize an empty detection engine."""
        self._detectors: list[Detector] = []

    def register(self, detector: Detector) -> None:
        """Register a detector with the engine.

        Args:
            detector: The detector to register
        """
        self._detectors.append(detector)

    def evaluate(self, value: float, ts: datetime) -> list[DetectorResult]:
        """Evaluate a value against all registered detectors.

        Args:
            value: The value to evaluate
            ts: Timestamp of the value

        Returns:
            List of DetectorResult from all detectors that detected anomalies
        """
        results: list[DetectorResult] = []
        for detector in self._detectors:
            result = detector.observe(value, ts)
            if result is not None:
                results.append(result)
        return results

    def clear(self) -> None:
        """Remove all registered detectors."""
        self._detectors.clear()

    @property
    def detectors(self) -> tuple[Detector, ...]:
        """Get a tuple of registered detectors."""
        return tuple(self._detectors)

    def __len__(self) -> int:
        """Return the number of registered detectors."""
        return len(self._detectors)
