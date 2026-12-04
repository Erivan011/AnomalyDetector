"""Anomaly detector domain module.

This module contains the core domain objects for anomaly detection:
- base: DetectorResult, Detector protocol, severity_from_score
- engine: DetectionEngine
- factory: build_default_engine
- zscore: ZScore detector
- ewma: Ewma detector
- volatility: VolatilityBreak detector
- isolation_forest: IsolationForest detector
"""

from anomaly_detector.domain.base import (
    Detector,
    DetectorResult,
    severity_from_score,
)
from anomaly_detector.domain.engine import DetectionEngine
from anomaly_detector.domain.ewma import Ewma
from anomaly_detector.domain.factory import build_default_engine
from anomaly_detector.domain.isolation_forest import IsolationForest
from anomaly_detector.domain.volatility import VolatilityBreak
from anomaly_detector.domain.zscore import ZScore

__all__ = [
    "Detector",
    "DetectorResult",
    "DetectionEngine",
    "Ewma",
    "IsolationForest",
    "VolatilityBreak",
    "ZScore",
    "build_default_engine",
    "severity_from_score",
]
