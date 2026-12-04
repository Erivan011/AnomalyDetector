"""Tests for anomaly_detector.domain.base module."""

from datetime import datetime

import pytest

from anomaly_detector.domain.base import (
    DetectorResult,
    severity_from_score,
)


class TestSeverityFromScore:
    """Tests for severity_from_score function."""

    def test_returns_none_for_score_below_3(self):
        """Score < 3.0 should return None (no severity)."""
        assert severity_from_score(0.0) is None
        assert severity_from_score(1.5) is None
        assert severity_from_score(2.99) is None

    def test_returns_medium_for_score_3_or_above(self):
        """Score >= 3.0 but < 4.0 should return 'medium'."""
        assert severity_from_score(3.0) == "medium"
        assert severity_from_score(3.5) == "medium"

    def test_returns_high_for_score_4_or_above(self):
        """Score >= 4.0 but < 6.0 should return 'high'."""
        assert severity_from_score(4.0) == "high"
        assert severity_from_score(5.0) == "high"
        assert severity_from_score(5.99) == "high"

    def test_returns_critical_for_score_6_or_above(self):
        """Score >= 6.0 should return 'critical'."""
        assert severity_from_score(6.0) == "critical"
        assert severity_from_score(7.5) == "critical"
        assert severity_from_score(10.0) == "critical"


class TestDetectorResult:
    """Tests for DetectorResult dataclass."""

    def test_is_immutable(self):
        """DetectorResult should be frozen (immutable)."""
        result = DetectorResult(
            detector="zscore",
            score=5.0,
            severity="high",
            stats={"mean": 1.5, "std": 2.0},
        )
        with pytest.raises(AttributeError):
            result.score = 10.0

    def test_can_create_with_none_severity(self):
        """DetectorResult should allow None for severity."""
        result = DetectorResult(
            detector="test",
            score=1.0,
            severity=None,
            stats={},
        )
        assert result.severity is None

    def test_has_expected_attributes(self):
        """DetectorResult should have all expected attributes."""
        result = DetectorResult(
            detector="zscore",
            score=4.5,
            severity="high",
            stats={"mean": 10.0, "std": 5.0, "n": 100},
        )
        assert result.detector == "zscore"
        assert result.score == 4.5
        assert result.severity == "high"
        assert result.stats["mean"] == 10.0
        assert result.stats["std"] == 5.0
        assert result.stats["n"] == 100


class TestDetectorProtocol:
    """Tests for Detector protocol."""

    def test_zscore_implementer_is_valid_detector(self):
        """ZScore detector should satisfy the Detector protocol."""
        from anomaly_detector.domain.zscore import ZScore

        zscore = ZScore(window=120)
        assert zscore.name == "zscore"
        assert zscore.window == 120

        # Should be able to observe values
        result = zscore.observe(5.0, datetime(2026, 1, 1, 12, 0, 0))
        # Before window is warmed, should return None
        assert result is None

    def test_ewma_implementer_is_valid_detector(self):
        """Ewma detector should satisfy the Detector protocol."""
        from anomaly_detector.domain.ewma import Ewma

        ewma = Ewma(alpha=0.2)
        assert ewma.name == "ewma"
        assert ewma.window == 30  # Default window

        result = ewma.observe(5.0, datetime(2026, 1, 1, 12, 0, 0))
        # Before 30 observations, should return None
        assert result is None

    def test_volatility_implementer_is_valid_detector(self):
        """VolatilityBreak detector should satisfy the Detector protocol."""
        from anomaly_detector.domain.volatility import VolatilityBreak

        vol = VolatilityBreak(short=20, long=100)
        assert vol.name == "volatility"
        assert vol.window == 100

        result = vol.observe(5.0, datetime(2026, 1, 1, 12, 0, 0))
        assert result is None

    def test_isolation_forest_implementer_is_valid_detector(self):
        """IsolationForest detector should satisfy the Detector protocol."""
        from anomaly_detector.domain.isolation_forest import IsolationForest

        iforest = IsolationForest(batch=256, contamination=0.02)
        assert iforest.name == "isolation_forest"
        assert iforest.window == 256

        result = iforest.observe(5.0, datetime(2026, 1, 1, 12, 0, 0))
        # Before 256 observations, should return None
        assert result is None
