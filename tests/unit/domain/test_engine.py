"""Tests for the DetectionEngine module."""

from datetime import datetime

from anomaly_detector.domain.base import DetectorResult


class TestDetectionEngine:
    """Tests for DetectionEngine."""

    def test_import_engine(self):
        """Should be able to import DetectionEngine."""
        from anomaly_detector.domain.engine import DetectionEngine

        assert DetectionEngine is not None

    def test_register_and_evaluate(self):
        """DetectionEngine should register detectors and evaluate values."""
        from anomaly_detector.domain.engine import DetectionEngine

        engine = DetectionEngine()

        # Create a mock detector
        class MockDetector:
            name = "mock"
            window = 30

            def observe(self, value: float, ts: datetime) -> DetectorResult | None:
                if value > 100:
                    return DetectorResult(
                        detector="mock",
                        score=5.0,
                        severity="high",
                        stats={},
                    )
                return None

        detector = MockDetector()
        engine.register(detector)

        # Evaluate with normal value (no anomaly)
        results = engine.evaluate(50.0, datetime(2026, 1, 1, 12, 0, 0))
        assert results == []

        # Evaluate with anomaly
        results = engine.evaluate(150.0, datetime(2026, 1, 1, 12, 1, 0))
        assert len(results) == 1
        assert results[0].detector == "mock"
        assert results[0].score == 5.0

    def test_multiple_detectors(self):
        """DetectionEngine should handle multiple detectors."""
        from anomaly_detector.domain.engine import DetectionEngine

        engine = DetectionEngine()

        class Detector1:
            name = "detector1"
            window = 30

            def observe(self, value: float, ts: datetime) -> DetectorResult | None:
                return DetectorResult(
                    detector="detector1",
                    score=4.0,
                    severity="high",
                    stats={},
                )

        class Detector2:
            name = "detector2"
            window = 30

            def observe(self, value: float, ts: datetime) -> DetectorResult | None:
                return DetectorResult(
                    detector="detector2",
                    score=2.0,
                    severity=None,
                    stats={},
                )

        engine.register(Detector1())
        engine.register(Detector2())

        results = engine.evaluate(100.0, datetime(2026, 1, 1, 12, 0, 0))
        assert len(results) == 2
        detectors = [r.detector for r in results]
        assert "detector1" in detectors
        assert "detector2" in detectors

    def test_no_detectors_registered(self):
        """DetectionEngine should work with no detectors."""
        from anomaly_detector.domain.engine import DetectionEngine

        engine = DetectionEngine()
        results = engine.evaluate(100.0, datetime(2026, 1, 1, 12, 0, 0))
        assert results == []
