"""Factory module for creating default DetectionEngine with standard detectors."""

from anomaly_detector.domain.engine import DetectionEngine


def build_default_engine(window: int = 120) -> DetectionEngine:
    """Build a DetectionEngine with default detectors registered.

    Registers the following detectors:
    - ZScore(window)
    - Ewma(alpha=0.2)
    - VolatilityBreak(short=20, long=window)
    - IsolationForest(batch=256, contamination=0.02) - only if sklearn is available

    Args:
        window: Default window size for some detectors (default 120)

    Returns:
        DetectionEngine with all available detectors registered
    """
    engine = DetectionEngine()

    # Import detectors locally to handle lazy sklearn import
    from anomaly_detector.domain.ewma import Ewma
    from anomaly_detector.domain.isolation_forest import IsolationForest
    from anomaly_detector.domain.volatility import VolatilityBreak
    from anomaly_detector.domain.zscore import ZScore

    # Register ZScore detector
    engine.register(ZScore(window=window))

    # Register Ewma detector with alpha=0.2
    engine.register(Ewma(alpha=0.2))

    # Register VolatilityBreak detector
    engine.register(VolatilityBreak(short=20, long=window))

    # Register IsolationForest detector (lazy import - only if sklearn available)
    iforest = IsolationForest(batch=256, contamination=0.02)
    if iforest.sklearn_available:
        engine.register(iforest)

    return engine
