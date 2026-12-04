"""Exponential Weighted Moving Average (EWMA) anomaly detector.

Detects anomalies based on the difference between the observed value and the EWMA.
"""

from __future__ import annotations

from collections import deque
from datetime import datetime

from anomaly_detector.domain.base import DetectorResult, severity_from_score


class Ewma:
    """EWMA anomaly detector.

    Uses exponential weighted moving average to detect anomalies.
    The EWMA gives more weight to recent observations.

    Warm-up: Minimum 30 observations required before detection.
    """

    def __init__(self, alpha: float = 0.2, window: int = 30):
        """Initialize EWMA detector.

        Args:
            alpha: Smoothing factor (0 < alpha <= 1)
            window: Window size (used for std calculation, default 30)
        """
        if not 0 < alpha <= 1:
            raise ValueError("alpha must be between 0 and 1 (exclusive of 0, inclusive of 1)")

        self._alpha = alpha
        self._window = window
        self._values: deque[float] = deque(maxlen=window)
        self._timestamps: deque[datetime] = deque(maxlen=window)
        self._ewma: float | None = None
        self._stds: deque[float] = deque(maxlen=window)

    @property
    def name(self) -> str:
        """Detector name."""
        return "ewma"

    @property
    def window(self) -> int:
        """Window size."""
        return self._window

    @property
    def alpha(self) -> float:
        """Alpha (smoothing factor)."""
        return self._alpha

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

        # Initialize EWMA on first observation after warmup
        if self._ewma is None:
            self._ewma = value
            return None

        # Update EWMA
        self._ewma = self._alpha * value + (1 - self._alpha) * self._ewma

        # Compute standard deviation of recent values
        if len(self._values) > 1:
            mean = sum(self._values) / len(self._values)
            variance = sum((v - mean) ** 2 for v in self._values) / len(self._values)
            std = variance**0.5
        else:
            std = 0.0

        self._stds.append(std)

        # Score is 0.0 when std == 0
        if std == 0.0:
            score = 0.0
        else:
            # Use absolute deviation from EWMA scaled by std
            deviation = abs(value - self._ewma)
            score = deviation / std if self._ewma != 0 else deviation

        return DetectorResult(
            detector=self.name,
            score=score,
            severity=severity_from_score(score),
            stats={"ewma": self._ewma, "std": std, "n": float(len(self._values))},
        )
