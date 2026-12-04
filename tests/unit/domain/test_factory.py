"""Tests for the factory module."""

from anomaly_detector.domain.base import Detector
from anomaly_detector.domain.factory import build_default_engine


class TestBuildDefaultEngine:
    """Tests for build_default_engine factory function."""

    def test_import_build_default_engine(self):
        """Should be able to import build_default_engine."""
        from anomaly_detector.domain.factory import build_default_engine

        assert build_default_engine is not None

    def test_build_default_engine_returns_engine(self):
        """build_default_engine should return a DetectionEngine."""
        engine = build_default_engine()
        assert engine is not None

    def test_build_default_engine_registers_zscore(self):
        """Default engine should register ZScore detector."""
        engine = build_default_engine()
        detectors = [d for d in engine.detectors if d.name == "zscore"]
        assert len(detectors) == 1
        assert detectors[0].window == 120

    def test_build_default_engine_registers_ewma(self):
        """Default engine should register Ewma detector."""
        engine = build_default_engine()
        detectors = [d for d in engine.detectors if d.name == "ewma"]
        assert len(detectors) == 1

    def test_build_default_engine_registers_volatility(self):
        """Default engine should register VolatilityBreak detector."""
        engine = build_default_engine()
        detectors = [d for d in engine.detectors if d.name == "volatility"]
        assert len(detectors) == 1
        assert detectors[0].window == 120

    def test_build_default_engine_registers_isolation_forest(self):
        """Default engine should register IsolationForest detector."""
        engine = build_default_engine()
        detectors = [d for d in engine.detectors if d.name == "isolation_forest"]
        assert len(detectors) == 1
        assert detectors[0].batch == 256

    def test_build_default_engine_with_custom_window(self):
        """build_default_engine should accept custom window size."""
        engine = build_default_engine(window=60)
        assert engine is not None

    def test_all_detectors_are_valid(self):
        """All registered detectors should satisfy the Detector protocol."""
        engine = build_default_engine()
        for detector in engine.detectors:
            assert isinstance(detector, Detector)
            assert hasattr(detector, "name")
            assert hasattr(detector, "window")
            assert hasattr(detector, "observe")
