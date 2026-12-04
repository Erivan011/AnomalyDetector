"""Volatility Break anomaly detector.

Detects anomalies based on the ratio or difference between short-term and long-term volatility.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Sequence
from datetime import datetime

from anomaly_detector.domain.base import DetectorResult, severity_from_score


class VolatilityBreak:
    """Volatility break anomaly detector.

    Compares short-term volatility (standard deviation) with long-term volatility
    to detect sudden changes in market conditions.

    An anomaly is detected when short-term volatility deviates significantly
    from long-term volatility.

    Warm-up: Minimum 30 observations required before detection.
    """

    def __init__(self, short: int = 20, long: int = 120):
        """Initialize VolatilityBreak detector.

        Args:
            short: Short-term window size (default 20)
            long: Long-term window size (default 120)
        """
        if short >= long:
            raise ValueError("short window must be smaller than long window")

        self._short_window = short
        self._long_window = long
        self._values: deque[float] = deque(maxlen=long)
        self._timestamps: deque[datetime] = deque(maxlen=long)

    @property
    def name(self) -> str:
        """Detector name."""
        return "volatility"

    @property
    def window(self) -> int:
        """Window size (long window)."""
        return self._long_window

    @property
    def short_window(self) -> int:
        """Short window size."""
        return self._short_window

    def _compute_std(self, values: Sequence[float]) -> float:
        """Compute standard deviation."""
        if len(values) < 2:
            return 0.0
        mean = sum(values) / len(values)
        variance = sum((v - mean) ** 2 for v in values) / len(values)
        return variance**0.5

    def observe(self, value: float, ts: datetime) -> DetectorResult | None:
        """Observe a value and check for volatility break.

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

        # Compute short-term and long-term std
        short_values = list(self._values)[-self._short_window :]
        long_values = list(self._values)

        short_std = self._compute_std(short_values)
        long_std = self._compute_std(deque(long_values, maxlen=self._long_window))

        # Score based on ratio of short to long volatility
        # Higher ratio = more volatility break
        if long_std == 0.0:
            score = 0.0 if short_std == 0.0 else 3.5
        else:
            ratio = short_std / long_std
            # Convert ratio to z-score-like metric
            # Ratio of 1.0 is expected, higher values indicate break
            score = max(0.0, ratio * 3.0)

        return DetectorResult(
            detector=self.name,
            score=score,
            severity=severity_from_score(score),
            stats={
                "short_std": short_std,
                "long_std": long_std,
                "ratio": short_std / long_std if long_std > 0 else 0.0,
                "n": float(len(self._values)),
            },
        )
