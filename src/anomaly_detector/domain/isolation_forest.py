"""Isolation Forest anomaly detector.

Detects anomalies using the Isolation Forest algorithm from sklearn.
Uses lazy import for sklearn - if unavailable, this detector is disabled.
"""

from __future__ import annotations

from collections import deque
from datetime import datetime

from anomaly_detector.domain.base import DetectorResult, severity_from_score


class IsolationForest:
    """Isolation Forest anomaly detector.

    Uses sklearn's IsolationForest to detect anomalies based on
    the concept that anomalies are easier to isolate (shorter path).

    Warm-up: Minimum 256 observations required before detection.
    """

    def __init__(self, batch: int = 256, contamination: float = 0.02):
        """Initialize Isolation Forest detector.

        Args:
            batch: Number of observations before detecting (default 256)
            contamination: Expected proportion of outliers (default 0.02)
        """
        if not 0 < contamination < 1:
            raise ValueError("contamination must be between 0 and 1 (exclusive)")

        self._batch = batch
        self._contamination = contamination
        self._values: deque[float] = deque(maxlen=batch)
        self._timestamps: deque[datetime] = deque(maxlen=batch)
        self._model = None
        self._sklearn_available = self._check_sklearn()

    def _check_sklearn(self) -> bool:
        """Check if sklearn is available."""
        try:
            from sklearn.ensemble import IsolationForest as SklearnIsolationForest  # noqa: F401

            return True
        except ImportError:
            return False

    @property
    def name(self) -> str:
        """Detector name."""
        return "isolation_forest"

    @property
    def window(self) -> int:
        """Window size (batch size)."""
        return self._batch

    @property
    def batch(self) -> int:
        """Batch size (same as window)."""
        return self._batch

    @property
    def contamination(self) -> float:
        """Contamination rate."""
        return self._contamination

    @property
    def sklearn_available(self) -> bool:
        """Whether sklearn is available for Isolation Forest."""
        return self._sklearn_available

    def _fit_model(self) -> None:
        """Fit the Isolation Forest model."""
        if not self._sklearn_available:
            return

        from sklearn.ensemble import IsolationForest as SklearnIsolationForest

        X = [[v] for v in self._values]
        self._model = SklearnIsolationForest(
            n_estimators=100,
            contamination=self._contamination,
            random_state=42,
        )
        self._model.fit(X)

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

        # Need at least 256 observations before detecting
        if len(self._values) < self._batch:
            return None

        # If sklearn not available, return None (detectors list won't include this)
        if not self._sklearn_available:
            return None

        # Fit model if not yet fitted
        if self._model is None:
            self._fit_model()

        # Predict anomaly score
        X = [[value]]
        # IsolationForest returns anomaly scores (lower = more anomalous)
        # We convert to a positive score where higher = more anomalous
        anomaly_scores = self._model.decision_function(X)
        # The score from decision_function is already oriented correctly
        # Negative values indicate anomalies, but we want positive scores
        score = abs(anomaly_scores[0])

        # Scale to be comparable with other detectors
        # The raw scores from IsolationForest are typically in range [-0.5, 0.5]
        # We scale to get scores in a similar range as z-score
        score = max(0.0, score * 2.0)

        return DetectorResult(
            detector=self.name,
            score=score,
            severity=severity_from_score(score),
            stats={"contamination": self._contamination, "n": float(len(self._values))},
        )
