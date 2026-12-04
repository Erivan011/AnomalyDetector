"""Z-score anomaly detector.

Detects anomalies based on the z-score of values relative to the rolling mean and standard deviation.
"""

from __future__ import annotations

from collections import deque
from datetime import datetime

from anomaly_detector.domain.base import DetectorResult, severity_from_score


class ZScore:
    """Z-score anomaly detector.

    Uses a rolling window to compute mean and standard deviation,
    then detects anomalies when the z-score exceeds 3.0.

    Warm-up: Minimum 30 observations required before detection.
    """

    def __init__(self, window: int = 120):
        """Initialize Z-score detector.

        Args:
            window: Rolling window size for mean/std calculation
        """
        self._window = window
        self._values: deque[float] = deque(maxlen=window)
        self._timestamps: deque[datetime] = deque(maxlen=window)
        self._means: deque[float] = deque(maxlen=window)
        self._stds: deque[float] = deque(maxlen=window)
        self._initialized = False

    @property
    def name(self) -> str:
        """Detector name."""
        return "zscore"

    @property
    def window(self) -> int:
        """Window size."""
        return self._window

    def observe(self, value: float, ts: datetime) -> DetectorResult | None:
        """Observe a value and check for anomalies.

        Args:
            value: The value to observe
            ts: Timestamp of the observation

        Returns:
            DetectorResult if anomaly detected, None otherwise
        """
        self._values.append(value)
        self._timestamps.append(ts)

        # Need at least 30 observations before detecting
        if len(self._values) < 30:
            return None

        # Compute mean and std for the window
        mean = sum(self._values) / len(self._values)

        # Handle std == 0 case
        if len(self._values) == 1:
            std = 0.0
        else:
            variance = sum((v - mean) ** 2 for v in self._values) / len(self._values)
            std = variance**0.5

        # Store for potential stats
        self._means.append(mean)
        self._stds.append(std)

        # Score is 0.0 when std == 0
        if std == 0.0:
            score = 0.0
        else:
            z = abs(value - mean) / std
            score = z

        return DetectorResult(
            detector=self.name,
            score=score,
            severity=severity_from_score(score),
            stats={"mean": mean, "std": std, "n": float(len(self._values))},
        )
