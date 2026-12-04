"""Application use cases (orchestration layer, pure business logic).

All I/O is delegated to ports (TickBroker, AnomalyRepository, SeriesStateStore).
No framework code; can be tested with in-memory fakes.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable, Iterable

from anomaly_detector.application.ports import (
    AnomalyEvent,
    AnomalyRepository,
    ReceivedTick,
    SeriesSnapshot,
    SeriesStateStore,
    TickBroker,
    TickEvent,
)
from anomaly_detector.domain.base import DetectorResult, severity_from_score
from anomaly_detector.domain.engine import DetectionEngine

logger = logging.getLogger(__name__)

MODEL_VERSION = "0.1.0"


# ------------------------------------------------------------------ IngestTick / IngestBatch


class IngestTick:
    """Publish a single tick to the stream."""

    def __init__(self, broker: TickBroker) -> None:
        self._broker = broker

    async def execute(self, tick: TickEvent) -> None:
        await self._broker.publish_tick(tick)


class IngestBatch:
    """Publish a batch of ticks as a list."""

    def __init__(self, broker: TickBroker) -> None:
        self._broker = broker

    async def execute(self, ticks: Iterable[TickEvent]) -> int:
        count = 0
        for tick in ticks:
            await self._broker.publish_tick(tick)
            count += 1
        return count


# ----------------------------------------------------------------- ProcessTick


class EngineRegistry:
    """One DetectionEngine per series (window state is per-series)."""

    def __init__(self, factory: Callable[[], DetectionEngine]) -> None:
        self._factory = factory
        self._engines: dict[str, DetectionEngine] = {}

    def get(self, series_id: str) -> DetectionEngine:
        if series_id not in self._engines:
            self._engines[series_id] = self._factory()
        return self._engines[series_id]

    def __len__(self) -> int:
        return len(self._engines)


class ProcessTick:
    """Consume a tick, evaluate against detectors, and persist anomalies."""

    def __init__(
        self,
        broker: TickBroker,
        anomaly_repo: AnomalyRepository,
        series_store: SeriesStateStore,
        engine_factory: Callable[[], DetectionEngine],
    ) -> None:
        self._broker = broker
        self._anomaly_repo = anomaly_repo
        self._series_store = series_store
        self._registry = EngineRegistry(engine_factory)

    async def execute(self, tick: TickEvent) -> AnomalyEvent | None:
        # Record series state (always, even without anomaly)
        await self._series_store.record(tick.series_id, tick.ts, tick.value)

        # Evaluate with the per-series engine
        engine = self._registry.get(tick.series_id)
        results: list[DetectorResult] = engine.evaluate(tick.value, tick.ts)

        if not results:
            return None

        # Aggregate: max score, combined detectors, merged stats
        score = max(r.score for r in results)
        severity = severity_from_score(score) or "medium"
        detectors = tuple(r.detector for r in results)
        stats: dict[str, float] = {}
        for r in results:
            for k, v in r.stats.items():
                stats[f"{r.detector}.{k}"] = float(v)

        anomaly = AnomalyEvent(
            series_id=tick.series_id,
            ts=tick.ts,
            value=tick.value,
            score=score,
            severity=severity,
            detectors=detectors,
            stats=stats,
            model_version=MODEL_VERSION,
        )

        # Publish to stream+pubsub (for WS bridge) then persist to DB
        await self._broker.publish_anomaly(anomaly)
        try:
            await self._anomaly_repo.insert(anomaly)
        except Exception:
            logger.exception("failed to persist anomaly for tick %s", tick)

        return anomaly


# ------------------------------------------------------------------ Queries


class QueryAnomalies:
    """Query recent anomalies, optionally filtered by series."""

    def __init__(self, repo: AnomalyRepository) -> None:
        self._repo = repo

    async def execute(self, series_id: str | None = None, limit: int = 100) -> list[AnomalyEvent]:
        return await self._repo.list_recent(series_id=series_id, limit=limit)


class QuerySeries:
    """Query all series with their latest values."""

    def __init__(self, store: SeriesStateStore) -> None:
        self._store = store

    async def execute(self) -> list[SeriesSnapshot]:
        return await self._store.list_series()


# ---------------------------------------------------------------- HealthCheck


class HealthCheck:
    """Check health of dependencies (Redis, DB)."""

    def __init__(self, broker: TickBroker, repo: AnomalyRepository) -> None:
        self._broker = broker
        self._repo = repo

    async def execute(self) -> dict[str, bool | str]:
        results = await asyncio.gather(
            self._broker.ping(),
            self._repo.ping(),
            return_exceptions=True,
        )
        redis_ok = results[0] is True
        db_ok = results[1] is True
        status = "ok" if redis_ok and db_ok else "degraded"
        return {"status": status, "redis": redis_ok, "db": db_ok}


# ---------------------------------------------------------------- Worker


async def run_worker(
    *,
    broker: TickBroker,
    anomaly_repo: AnomalyRepository,
    series_store: SeriesStateStore,
    engine_factory: Callable[[], DetectionEngine],
    stop_event: asyncio.Event | None = None,
) -> int:
    """Consume ticks, process them, and return the count processed."""
    stop = stop_event or asyncio.Event()
    await broker.ensure_consumer_group()

    processor = ProcessTick(
        broker=broker,
        anomaly_repo=anomaly_repo,
        series_store=series_store,
        engine_factory=engine_factory,
    )

    processed = 0
    iterator = broker.consume_ticks()

    try:
        while not stop.is_set():
            try:
                received: ReceivedTick = await iterator.__anext__()
            except StopAsyncIteration:
                break

            try:
                await processor.execute(received.tick)
            except Exception:
                logger.exception("failed to process tick %s", received.delivery_tag)
            finally:
                await broker.ack(received.delivery_tag)
                processed += 1
    finally:
        with contextlib.suppress(Exception):
            if hasattr(iterator, "aclose"):
                await iterator.aclose()

    return processed
